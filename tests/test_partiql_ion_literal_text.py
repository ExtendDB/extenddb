# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for how the text of a backtick Ion literal is read:
comments, escapes, raw control characters, lobs, symbol ids and system
values, decimal exponents, the backtick that closes the literal, bag members,
signs and an unmatched parameter written before the literal.

The same text reads, or fails to lex, in every clause, so each literal is
sent as an INSERT value, a SET value, a WHERE literal and a DELETE condition,
and in a batch and a transaction.

Dual-target: EXTENDDB_TEST_ENDPOINT selects an extenddb server; unset, the
tests run against the live service with the default credential chain. The
assertions are identical on both.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

WF = "Statement wasn't well formed, can't be processed: "
BAG = "Unsupported data type in Bag. DynamoDB only supports either numbers or strings in bags"
COUNT = "Number of parameters in request and statement don't match."

# Literal texts (between the backticks) and their Ion type, or None where the
# text does not lex.
READ = [
    # Comments are space, also right after a value.
    ("1/*c*/", "INT"),
    ("[1/*c*/,2]", "LIST"),
    ("{a:1/*c*/}", "STRUCT"),
    ("[1, // c\n 2]", "LIST"),
    ("(a // c\r b)", "SEXP"),
    ("1//c\n", "INT"),
    ("1 // c", None),
    ("/* ' */ 1", "INT"),
    ("/* ` */ 1", "INT"),
    ("1 // a`b\n", "INT"),
    ("(1/2)", None),
    ("(1a)", None),
    # Space is a blank, a tab, a line feed or a carriage return.
    ("\x0c1", None),
    ("\x0b1", None),
    # Escapes.
    ('"a\\\r\nb"', "STRING"),
    ("'a\\\nb'", "SYMBOL"),
    ('"\\uD83D\\uDE00"', "STRING"),
    ('"\\x41\\0\\/\\?"', "STRING"),
    ('"\\q"', None),
    ('"\\uD800"', None),
    ('"\\U00110000"', None),
    ("'\\q'", None),
    ('{{"\\x41"}}', "CLOB"),
    ('{{"\\u0041"}}', None),
    ('{{"a\\\nb"}}', None),
    ("{{'''a\\\nb'''}}", "CLOB"),
    # A backslash only skips the quote after it.
    ('"\\\\"', None),
    ('"a\\\\b"', "STRING"),
    ('"a\\"b"', "STRING"),
    # Raw control characters.
    ('"a\x01b"', None),
    ('"a\x0cb"', "STRING"),
    ("'''a\x0eb'''", None),
    ("'a\x01b'", "SYMBOL"),
    ('{"a\x01":1}', None),
    ('{{"a\x01"}}', "CLOB"),
    ("{{'''a\x01'''}}", None),
    # Lobs: base64 padding and the scan to the first `}}`.
    ("{{a=b=}}", "BLOB"),
    ("{{a===}}", "BLOB"),
    ("{{====}}", None),
    ("{{aa//}}", "BLOB"),
    ('{{"a`b"}}', "CLOB"),
    ('{{"a}}b"}}', None),
    # Symbol ids and system values.
    ("$9", "SYMBOL"),
    ("$10", None),
    ("[$10]", None),
    ("$ion_1_0", None),
    ("$ion_1_0 1", "INT"),
    ("$ion_1_1 1", None),
    ("1 $ion_symbol_table::{}", "INT"),
    ('$ion_symbol_table::{symbols:["x"]} $10', "SYMBOL"),
    ('$ion_symbol_table::{symbols:["x"]} $11', None),
    ('$ion_symbol_table::{symbols:["x"]} $ion_symbol_table::{imports:$ion_symbol_table, symbols:["y"]} $11', "SYMBOL"),
    ('$ion_symbol_table::{symbols:["x"]} $ion_1_0 $10', None),
    # Keywords are not field names.
    ("{null:1}", None),
    ("{nan:1}", None),
    ("{Null:1}", "STRUCT"),
    # A decimal's exponent and scale are 32-bit.
    ("1d2147483647", "DECIMAL"),
    ("1d2147483648", None),
    ("1d-2147483648", None),
    ("1.5d-2147483646", "DECIMAL"),
    ("1.5d-2147483647", None),
    ("1e99999999999", "FLOAT"),
]


@pytest.fixture(scope="module")
def stable(dynamodb_client):
    """A table keyed on a string pk."""
    with scoped_table(dynamodb_client) as name:
        yield name


def _message(client, statement, **kwargs):
    with pytest.raises(ClientError) as e:
        client.execute_statement(Statement=statement, **kwargs)
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException", err["Message"]
    return err["Message"]


def _want(statement, text, ion_type):
    if ion_type is None:
        return WF
    # The literal starts on the first line; its width counts every
    # character in it.
    column = statement.index(f"`{text}`") + 1
    return f"Ion Literals are not supported: {ion_type} under key root at 1:{column}:{len(text) + 2}"


def _statements(table, text):
    literal = f"`{text}`"
    return [
        f"INSERT INTO \"{table}\" VALUE {{'pk': 'ion', 'n': {literal}}}",
        f"UPDATE \"{table}\" SET n = {literal} WHERE pk = 'ion'",
        f"SELECT * FROM \"{table}\" WHERE pk = 'ion' AND n = {literal}",
        f"DELETE FROM \"{table}\" WHERE pk = 'ion' AND n = {literal}",
    ]


@pytest.mark.parametrize(("text", "ion_type"), READ)
def test_the_literal_text_reads_alike_in_every_clause(dynamodb_client, stable, text, ion_type):
    for statement in _statements(stable, text):
        assert _message(dynamodb_client, statement) == _want(statement, text, ion_type), statement


@pytest.mark.parametrize(("text", "ion_type"), [("1/*c*/", "INT"), ('"\\q"', None), ("$10", None)])
def test_a_batch_and_a_transaction_read_the_text_alike(dynamodb_client, stable, text, ion_type):
    statements = _statements(stable, text)
    good = f"INSERT INTO \"{stable}\" VALUE {{'pk': 'ion-batch-{text.encode().hex()}'}}"
    response = dynamodb_client.batch_execute_statement(
        Statements=[{"Statement": s} for s in statements] + [{"Statement": good}]
    )["Responses"]
    for statement, answer in zip(statements, response):
        assert answer["Error"]["Code"] == "ValidationError", answer
        assert answer["Error"]["Message"] == _want(statement, text, ion_type), statement
    assert "Error" not in response[-1], response[-1]
    for n, statement in enumerate(statements):
        with pytest.raises(ClientError) as e:
            dynamodb_client.execute_transaction(
                TransactStatements=[{"Statement": f"INSERT INTO \"{stable}\" VALUE {{'pk': 'ion-t{n}'}}"},
                                    {"Statement": statement}]
            )
        err = e.value.response["Error"]
        assert err["Code"] == "ValidationException", err
        assert err["Message"] == f"Validation failed in TransactStatements[1]: {_want(statement, text, ion_type)}"


@pytest.mark.parametrize(
    ("bag", "want"),
    [
        ("<<`[1]`, 1>>", (BAG, 5)),
        ("<<`2020T`>>", (BAG, 7)),
        ("<<-`\"a\"`>>", (BAG, 1)),
        ("<<`1e0`>>", "FLOAT"),
        ("<<`null.int`>>", "INT"),
        ("<<1, `[1]`>>", "LIST"),
        ("<<`\"a\"`, `[1]`>>", "STRING"),
    ],
)
def test_a_bag_names_its_first_member_that_is_not_a_number_or_a_string(dynamodb_client, stable, bag, want):
    for statement in (
        f"INSERT INTO \"{stable}\" VALUE {{'pk': 'ion', 'n': {bag}}}",
        f"UPDATE \"{stable}\" SET n = {bag} WHERE pk = 'ion'",
    ):
        message = _message(dynamodb_client, statement)
        if isinstance(want, tuple):
            # The first member starts after the `<<`.
            assert message == f"{BAG} at 1:{statement.index(bag) + 3}:{want[1]}", message
        else:
            assert message.startswith(f"Ion Literals are not supported: {want} under key root at 1:"), message


@pytest.mark.parametrize(
    ("value", "want"),
    [("-`1`", "INT"), ("+`1`", "INT"), ("- -`1.5`", "DECIMAL"), ("-`1e0`", "FLOAT"), ("[-`1`]", "INT")],
)
def test_a_sign_before_a_number_in_backticks_is_read(dynamodb_client, stable, value, want):
    statement = f"INSERT INTO \"{stable}\" VALUE {{'pk': 'ion', 'n': {value}}}"
    literal = value[value.index("`"): value.rindex("`") + 1]
    path = "root[0]" if value.startswith("[") else "root"
    column = statement.index(literal) + 1
    assert _message(dynamodb_client, statement) == (
        f"Ion Literals are not supported: {want} under key {path} at 1:{column}:{len(literal)}"
    )


@pytest.mark.parametrize(
    ("value", "want"),
    [
        ("{'pk': ?, 'n': `1`}", COUNT),
        ("{'pk': ?, 'n': [`1`]}", COUNT),
        ("{'pk': ?, 'n': <<`[1]`>>}", COUNT),
        ("{'pk': ?, 'pk': `1`}", COUNT),
        ("{'n': `1`, 'pk': ?}", "ion"),
    ],
)
def test_an_unmatched_parameter_before_the_literal_comes_first(dynamodb_client, stable, value, want):
    statement = f"INSERT INTO \"{stable}\" VALUE {value}"
    message = _message(dynamodb_client, statement)
    if want == "ion":
        assert message.startswith("Ion Literals are not supported: INT under key root at 1:"), message
    else:
        assert message == want
