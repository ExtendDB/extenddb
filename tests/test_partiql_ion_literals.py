# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for backtick Ion literals and the DATE, TIME and
STRUCT keyword forms inside a PartiQL literal: the Ion type and the path the
refusal names, the text that does not read as Ion, the order against the
other refusals of an INSERT value, and the syntax errors of the keyword
forms.

Dual-target: EXTENDDB_TEST_ENDPOINT selects an extenddb server; unset, the
tests run against the live service with the default credential chain. The
assertions are identical on both.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

WF = "Statement wasn't well formed, can't be processed: "
DATE = WF + "Expected date string followed by the keyword DATE, found "
TIME = WF + "Expected time string followed by the keyword TIME OR TIME WITH TIME ZONE, found "
PRECISION = WF + "Expected integer value between 0 and 9 for precision"
KEYWORD = WF + "Unexpected keyword"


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


def _ion(ion_type, statement, literal):
    column = statement.index(literal) + 1
    return f"Ion Literals are not supported: {ion_type} under key root at 1:{column}:{len(literal)}"


@pytest.mark.parametrize(
    ("literal", "ion_type"),
    [
        ("`1`", "INT"),
        ("`0x1F`", "INT"),
        ("`0b1010`", "INT"),
        ("`1_000`", "INT"),
        ("`1.5e0`", "FLOAT"),
        ("`+inf`", "FLOAT"),
        ("`nan`", "FLOAT"),
        ("`1.5d0`", "DECIMAL"),
        ("`1.`", "DECIMAL"),
        ("`null`", "NULL"),
        ("`null.int`", "INT"),
        ("`null.list`", "LIST"),
        ("`true`", "BOOL"),
        ("`\"text\"`", "STRING"),
        ("`'''a''' '''b'''`", "STRING"),
        ("`\"a`b\"`", "STRING"),
        ("`'quoted'`", "SYMBOL"),
        ("`NaN`", "SYMBOL"),
        ("`a::b::1`", "INT"),
        ("`2020T`", "TIMESTAMP"),
        ("`2020-01-02T03:04:05.6+01:00`", "TIMESTAMP"),
        ("`{{aGk=}}`", "BLOB"),
        ("`{{\"text\"}}`", "CLOB"),
        ("`[1,]`", "LIST"),
        ("`(a-b)`", "SEXP"),
        ("`{a: 1}`", "STRUCT"),
    ],
)
def test_an_insert_value_is_refused_by_its_ion_type(dynamodb_client, stable, literal, ion_type):
    statement = f"INSERT INTO \"{stable}\" VALUE {{'pk': 'ion', 'n': {literal}}}"
    assert _message(dynamodb_client, statement) == _ion(ion_type, statement, literal)


@pytest.mark.parametrize("literal", ["`1`", "`null.string`", "`2020-01-02`"])
def test_a_set_value_and_a_condition_name_the_same_type(dynamodb_client, stable, literal):
    ion_type = {"`1`": "INT", "`null.string`": "STRING", "`2020-01-02`": "TIMESTAMP"}[literal]
    for statement in (
        f"UPDATE \"{stable}\" SET n = {literal} WHERE pk = 'ion'",
        f"SELECT * FROM \"{stable}\" WHERE pk = 'ion' AND n = {literal}",
    ):
        assert _message(dynamodb_client, statement) == _ion(ion_type, statement, literal)


@pytest.mark.parametrize(
    "literal",
    ["``", "`a-b`", "`\u00fcn\u00efcode`", "`1 2`", "`[1`", "`+1`", "`01`", "`1e`", "`2020-13-01T`",
     "`{{ab}}`", "`{a}`", "`(1, 2)`", "`\"s\"::1`", "`1 // c`", "`/*x*/`"],
)
def test_text_that_is_not_one_ion_value_does_not_lex(dynamodb_client, stable, literal):
    for statement in (
        f"INSERT INTO \"{stable}\" VALUE {{'pk': 'ion', 'n': {literal}}}",
        f"UPDATE \"{stable}\" SET n = {literal} WHERE pk = 'ion'",
        # The lexing failure comes ahead of a syntax error after it.
        f"INSERT INTO \"{stable}\" VALUE {{'pk': 'ion', 'n': {literal} 'x'}}",
    ):
        assert _message(dynamodb_client, statement) == WF


@pytest.mark.parametrize(
    ("value", "path"),
    [
        ("{'inner': `1`}", "root.inner"),
        ("{'a': {'b': `1`}}", "root.a.b"),
        ("[`1`]", "root[0]"),
        ("[1, `1`]", "root[1]"),
        ("[{'x': `1`}]", "root[0].x"),
        ("[[`1`]]", "root[0][0]"),
        ("<<1, `1`>>", "root"),
        ("(`1`)", "root"),
        ("(`1`, 2)", "root[0]"),
    ],
)
def test_the_refusal_names_the_path_in_the_value(dynamodb_client, stable, value, path):
    statement = f"INSERT INTO \"{stable}\" VALUE {{'pk': 'ion', 'm': {value}}}"
    column = statement.index("`") + 1
    assert _message(dynamodb_client, statement) == (
        f"Ion Literals are not supported: INT under key {path} at 1:{column}:3"
    )


def test_the_place_counts_lines_and_characters(dynamodb_client, stable):
    statement = f"INSERT INTO \"{stable}\"\nVALUE {{'pk': '\u00fc\u00fc', 'n': `[1,\n2]`, 'm': `1`}}"
    column = statement.split("\n")[1].index("`") + 1
    assert _message(dynamodb_client, statement) == (
        f"Ion Literals are not supported: LIST under key root at 2:{column}:8"
    )


@pytest.mark.parametrize(
    ("rest", "first"),
    [
        ("'n': `1` 'x'}", WF + "Expected RIGHT_CURLY"),
        ("'n': `1`, 'm': [?]}", "ion"),
        ("'m': [?], 'n': `1`}", "Unsupported data type: Parameter under key root[0]"),
        ("'n': `1`, 'm': x}", "ion"),
        ("'m': x, 'n': `1`}", "Unsupported data type: x under key root"),
        ("'n': `1`, 'b': <<>>}", "ion"),
        ("'b': <<>>, 'n': `1`}", "Empty bags are not supported"),
        ("'n': 2, 'n': `1`}", "ion"),
        ("'n': 2, 'n': [?]}", "Unsupported data type: Parameter under key root[0]"),
        ("'n': 2, 'n': 3, 'm': `1`}", "Duplicate keys in tuple. Key: n under root"),
        ("'m': {'a': 1, 'a': `1`}}", "ion"),
    ],
)
def test_the_ion_refusal_takes_its_turn(dynamodb_client, stable, rest, first):
    statement = f"INSERT INTO \"{stable}\" VALUE {{'pk': 'ion', {rest}"
    message = _message(dynamodb_client, statement)
    if first == WF + "Expected RIGHT_CURLY":
        # The service names the token it expected; ExtendDB words this
        # syntax error its own way, so only the class is pinned.
        assert message.startswith(WF) and "Ion" not in message
    elif first == "ion":
        assert message.startswith("Ion Literals are not supported: INT under key root"), message
    else:
        assert message == first or message.startswith(first + " at "), message


@pytest.mark.parametrize(
    ("value", "message"),
    [
        ("date ?", DATE + "INT"),
        ("time ?", TIME + "INT"),
        ("struct(1)", KEYWORD),
        ("time(1)", TIME + "SYMBOL"),
        ("tuple()", KEYWORD),
        ("timestamp(?)", KEYWORD),
        ("[struct(1)]", KEYWORD),
        ("{'a': time ?}", TIME + "INT"),
        ("<<date ?>>", DATE + "INT"),
        ("date 1.5", DATE + "DECIMAL"),
        ("date 1e0", DATE + "DECIMAL"),
        ("date true", DATE + "BOOL"),
        ("date missing", DATE + "NULL"),
        ("date `[1]`", DATE + "LIST"),
        ("date \"x\"", DATE + "SYMBOL"),
        ("date select", DATE + "SYMBOL"),
        ("time(9) ?", TIME + "INT"),
        ("time(10) ?", PRECISION),
        ("time(?) ?", PRECISION),
        ("time()", PRECISION),
        ("time(1 2)", WF + "Expected RIGHT_PAREN"),
        ("time with ?", WF + "Expected TIME keyword"),
        ("time with time ?", WF + "Expected ZONE keyword"),
        ("time(1) with time zone ?", TIME + "INT"),
        ("time date", WF + "Expected WITH keyword"),
        ("time with time zone(1) ?", TIME + "SYMBOL"),
        ("date `a-b`", WF),
    ],
)
def test_a_keyword_form_as_an_insert_value(dynamodb_client, stable, value, message):
    statement = f"INSERT INTO \"{stable}\" VALUE {{'pk': 'kw', 'n': `1`, 'v': {value}}}"
    kwargs = {"Parameters": [{"S": "k"}]} if "?" in value else {}
    assert _message(dynamodb_client, statement, **kwargs) == message


@pytest.mark.parametrize(
    ("value", "message"),
    [("date ?", DATE + "INT"), ("time(1) ?", TIME + "INT"), ("time(10) ?", PRECISION), ("date `[1]`", DATE + "LIST")],
)
def test_a_keyword_form_in_a_set_value_and_a_condition(dynamodb_client, stable, value, message):
    kwargs = {"Parameters": [{"S": "k"}]} if "?" in value else {}
    for statement in (
        f"UPDATE \"{stable}\" SET v = {value} WHERE pk = 'kw'",
        f"SELECT * FROM \"{stable}\" WHERE pk = 'kw' AND v = {value}",
    ):
        assert _message(dynamodb_client, statement, **kwargs) == message
