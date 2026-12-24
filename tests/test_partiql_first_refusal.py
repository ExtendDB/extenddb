# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the refusal ExecuteStatement reports when a
PartiQL statement holds two faults.

The service reports an empty bag, or a call in a SET value, ahead of a sign
before a path, a negative zero decimal, an IS test, a map literal with a key
twice, a ``?`` inside a literal and the refusals of a bag or a call written
after it, whichever order they are written in for a sign. In a WHERE
condition it reports an empty bag written before a number that breaks an
item number rule, an arithmetic operator or an unknown function. The
expected values were measured on the service (2026-11-06, us-east-1); the
repeated number sets, the call as an INSERT value and the bad RETURNING
clauses came from reviews of 2026-12-10 and 2026-12-22. Rows whose comment
says "head answers" or "not measured" are the head's own answers. The
repeated-number-set rows are also sent through BatchExecuteStatement and
ExecuteTransaction, which answer the same (reviewed 2026-12-10).

EXTENDDB_TEST_ENDPOINT selects an extenddb server; unset, the tests run
against the live service with the default credential chain.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

EMPTY_BAG = "Empty bags are not supported"
SIZE = "The function is not allowed in an update expression; function: size"
KEY = "WHERE pk = 'h' AND sk = 's'"
ONE = [{"N": "1"}]


def repeated(members, path="root"):
    return (
        "One or more parameter values were invalid: Input collection "
        f"[{members}] contains duplicates! under {path}"
    )


REPEATED_150 = repeated("1.50, 1.5")


@pytest.fixture(scope="module")
def ctable(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    ) as name:
        dynamodb_client.put_item(
            TableName=name,
            Item={
                "pk": {"S": "h"},
                "sk": {"S": "s"},
                "a": {"N": "1"},
                "x": {"N": "0"},
                "m": {"M": {"k": {"N": "1"}}},
                "l": {"L": [{"N": "1"}, {"N": "2"}]},
                "ss": {"SS": ["a"]},
            },
        )
        yield name


def _upper_at(statement: str, name: str) -> str:
    """The service's position for the call `name`: line 1, its column."""
    return f"{statement.index(name + '(') + 1}:{len(name)}"


# (statement after `UPDATE "<t>" SET `, parameters, expected). `{k}` is the
# key condition `WHERE pk = 'h' AND sk = 's'`.
CASES = [
    ("a = size(m), w = -0.0 {k}", None, SIZE),
    ("a = size(m), w = -b {k}", None, SIZE),
    ("w = -b, a = size(m) {k}", None, SIZE),
    ("a = size(m), w = b IS NULL {k}", None, SIZE),
    ("a = size(m), w = <<'a','a'>> {k}", None, SIZE),
    ("v = {{'x': <<>>, 'x': 1}} {k}", None, EMPTY_BAG),
    ("v = <<>>, w = [?] {k}", ONE, EMPTY_BAG),
    ("v = <<>>, w = -b {k}", None, EMPTY_BAG),
    ("w = -b, v = <<>> {k}", None, EMPTY_BAG),
    ("v = <<>>, w = -0.0 {k}", None, EMPTY_BAG),
    ("a = 1 {k} AND v = <<>> AND x = 1e126", None, EMPTY_BAG),
    ("a = 1 {k} AND v = <<>> AND a + 1 = 2", None, EMPTY_BAG),
    ("a = 1 {k} AND v = <<>> AND lower(x) = 1", None, EMPTY_BAG),
    # A number set with a member twice in value, written ahead of the bag.
    ("a = 1 {k} AND v = <<1.50, 1.5>> AND w = <<>>", None, REPEATED_150),
    ("a = 1 {k} AND v = <<1, 1.0>> AND w = <<>>", None, repeated("1, 1.0")),
    ("a = 1 {k} AND v = [<<1, 1.0>>, <<>>]", None, repeated("1, 1.0", "root[0]")),
    # ... and in a SET value, listed as written, ahead of a sign.
    ("a = <<1.50, 1.5>>, w = -b {k}", None, REPEATED_150),
    ("a = <<-1e2, -100>>, w = -b {k}", None, repeated("-1E+2, -100")),
    ("a = list_append(l, <<2, 2.0, 1>>), w = -b {k}", None, repeated("2, 2.0, 1")),
    # A negative zero written before the bag stays first.
    ("w = -b, x = -0.0, v = <<>> {k}", None, "NEGATIVE_ZERO"),
    # The operand type of an arithmetic literal stays after the others.
    ("a = 'x' + 1, b = size(m) {k}", None, SIZE),
    ("a = 'x' + 1, b = <<>> {k}", None, EMPTY_BAG),
]


@pytest.mark.parametrize("body, parameters, expected", CASES)
def test_an_update_reports_the_first_refusal_written(
    dynamodb_client, ctable, body, parameters, expected
):
    statement = f'UPDATE "{ctable}" SET ' + body.format(k=KEY)
    if expected == "NEGATIVE_ZERO":
        # The service names the digits after the sign: `0.0` is 3 long.
        column = statement.index("-0.0") + 2
        expected = f"Negative zero decimal is not supported under key root at 1:{column}:3"
    _refused(dynamodb_client, statement, parameters, expected)


@pytest.mark.parametrize("sign", ["-b"])
def test_an_unknown_function_is_reported_ahead_of_a_sign(dynamodb_client, ctable, sign):
    for body in (f"a = upper(m), w = {sign} {KEY}", f"w = {sign}, a = upper(m) {KEY}"):
        statement = f'UPDATE "{ctable}" SET ' + body
        expected = f"Unrecognized function: upper at 1:{_upper_at(statement, 'upper')}"
        _refused(dynamodb_client, statement, None, expected)


INSERT_CASES = [
    ("'w': [?]", ONE),
    ("'w': -0.0", None),
    ("'w': size(m)", None),
    ("'v': 1", None),
    ("'w': <<'a','a'>>", None),
    ("'w': <<'a',1>>", None),
]

INSERT_REPEATED_CASES = [
    ("'w': <<>>, 'x': [?]", ONE),
    ("'w': <<>>, 'v': 1", None),
]


@pytest.mark.parametrize("tail, parameters", INSERT_REPEATED_CASES)
def test_an_insert_reports_a_repeated_number_set_written_before_an_empty_bag(
    dynamodb_client, ctable, tail, parameters
):
    statement = (
        f"INSERT INTO \"{ctable}\" VALUE "
        f"{{'pk': 'i', 'sk': 's', 'v': <<1.50, 1.5>>, {tail}}}"
    )
    _refused(dynamodb_client, statement, parameters, REPEATED_150)


@pytest.mark.parametrize("call", ["size", "upper", "attribute_exists"])
def test_an_insert_value_call_is_refused_ahead_of_an_empty_bag_in_its_arguments(
    dynamodb_client, ctable, call
):
    statement = (
        f"INSERT INTO \"{ctable}\" VALUE {{'pk': 'i', 'sk': 's', 'v': {call}(<<>>)}}"
    )
    column = statement.index(call) + 1
    expected = f"Unsupported data type: {call} under key root at 1:{column}:{len(call)}"
    _refused(dynamodb_client, statement, None, expected)


@pytest.mark.parametrize("second", ["<<'a','a'>>", "<<1,'a'>>"])
def test_an_insert_call_is_refused_when_a_refusal_follows_an_empty_bag_in_its_arguments(
    dynamodb_client, ctable, second
):
    statement = (
        f"INSERT INTO \"{ctable}\" VALUE "
        f"{{'pk': 'i', 'sk': 's', 'v': size(<<>>, {second})}}"
    )
    column = statement.index("size") + 1
    _refused(
        dynamodb_client,
        statement,
        None,
        f"Unsupported data type: size under key root at 1:{column}:4",
    )


RETURNING_ELEMENT = (
    "Statement wasn't well formed, can't be processed: Expected "
    "( MODIFIED | ALL ) ( NEW | OLD ) in each returning element."
)
# The head's answers, not measured on the service: an UPDATE `RETURNING ALL`
# after a bag, and a DELETE `RETURNING MODIFIED ALL OLD *` after a bag.
RETURNING_HEAD_CASES = [
    ("UPDATE", "SET a = <<>> {k} RETURNING ALL"),
    ("DELETE FROM", "{k} AND w = <<>> RETURNING MODIFIED ALL OLD *"),
]
RETURNING_CASES = [
    ("UPDATE", "SET a = <<>> {k} RETURNING BOGUS"),
    ("UPDATE", "SET a = <<>> {k} RETURNING ALL NEWX *"),
    ("UPDATE", "SET a = <<>> {k} RETURNING MODIFIED"),
    ("UPDATE", "SET a = <<>> {k} RETURNING MODIFIED ALL NEW *"),
    ("UPDATE", "SET a = size(m) {k} RETURNING BOGUS"),
    ("UPDATE", "SET a = <<1, 1.0>> {k} RETURNING BOGUS"),
    ("UPDATE", "SET a = -b {k} AND w = <<>> RETURNING BOGUS"),
    ("DELETE FROM", "{k} AND w = <<>> RETURNING BOGUS"),
]


@pytest.mark.parametrize("verb, body", RETURNING_CASES)
def test_a_bad_returning_clause_is_a_syntax_error_ahead_of_the_first_value_refusal(
    dynamodb_client, ctable, verb, body
):
    statement = f'{verb} "{ctable}" ' + body.format(k=KEY)
    _refused(dynamodb_client, statement, None, RETURNING_ELEMENT)
    # A batch member reports the text in its own Error.
    batch = dynamodb_client.batch_execute_statement(Statements=[{"Statement": statement}])
    assert batch["Responses"][0]["Error"]["Message"] == RETURNING_ELEMENT


@pytest.mark.parametrize("verb, body", RETURNING_HEAD_CASES)
def test_a_bad_returning_clause_after_a_bag_head_answers(
    dynamodb_client, ctable, verb, body
):
    statement = f'{verb} "{ctable}" ' + body.format(k=KEY)
    _refused(dynamodb_client, statement, None, RETURNING_ELEMENT)


def test_returning_modified_all_new_is_refused_and_writes_nothing(
    dynamodb_client, ctable
):
    # Before #886 this statement ran and wrote y. The refusal without a bag is
    # the head's answer; the service's was measured with a bag written first.
    statement = f'UPDATE "{ctable}" SET y = 1 {KEY} RETURNING MODIFIED ALL NEW *'
    _refused(dynamodb_client, statement, None, RETURNING_ELEMENT)
    item = dynamodb_client.get_item(
        TableName=ctable, Key={"pk": {"S": "h"}, "sk": {"S": "s"}}
    )["Item"]
    assert "y" not in item


def test_a_bad_returning_clause_through_execute_transaction_head_answers(
    dynamodb_client, ctable
):
    # Not measured on the service: the head prefixes the member's index.
    statement = f'UPDATE "{ctable}" SET a = <<>> {KEY} RETURNING BOGUS'
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(TransactStatements=[{"Statement": statement}])
    assert e.value.response["Error"]["Message"].endswith(RETURNING_ELEMENT)


@pytest.mark.parametrize("args", ["<<'a','a'>>", "<<1,'a'>>"])
def test_an_insert_call_without_a_bag_keeps_the_refusal_of_its_arguments(
    dynamodb_client, ctable, args
):
    # Not measured on the service: only the head and main are known, and the
    # answer is not the call's.
    statement = (
        f"INSERT INTO \"{ctable}\" VALUE {{'pk': 'i', 'sk': 's', 'v': size({args})}}"
    )
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_statement(Statement=statement)
    assert not e.value.response["Error"]["Message"].startswith(
        "Unsupported data type: size"
    )


@pytest.mark.parametrize(
    "where, expected",
    [
        ("v = <<1.50, 1.5>> AND w = <<>>", REPEATED_150),
        ("v = <<1, 1.0>> AND w = <<>>", repeated("1, 1.0")),
    ],
)
def test_a_repeated_number_set_before_an_empty_bag_is_reported_in_every_form(
    dynamodb_client, ctable, where, expected
):
    select = f"SELECT * FROM \"{ctable}\" {KEY} AND {where}"
    _refused(dynamodb_client, select, None, expected)
    _refused(
        dynamodb_client, f"DELETE FROM \"{ctable}\" {KEY} AND {where}", None, expected
    )
    batch = dynamodb_client.batch_execute_statement(Statements=[{"Statement": select}])
    assert batch["Responses"][0]["Error"]["Message"] == expected
    with pytest.raises(ClientError) as e:
        dynamodb_client.execute_transaction(TransactStatements=[{"Statement": select}])
    # A transaction prefixes the failing statement's index to the text.
    assert e.value.response["Error"]["Message"].endswith(expected)


@pytest.mark.parametrize("tail, parameters", INSERT_CASES)
def test_an_insert_reports_an_empty_bag_written_before_another_fault(
    dynamodb_client, ctable, tail, parameters
):
    statement = f"INSERT INTO \"{ctable}\" VALUE {{'pk': 'i', 'sk': 's', 'v': <<>>, {tail}}}"
    _refused(dynamodb_client, statement, parameters, EMPTY_BAG)


def _refused(client, statement, parameters, expected):
    kwargs = {"Statement": statement}
    if parameters:
        kwargs["Parameters"] = parameters
    with pytest.raises(ClientError) as e:
        client.execute_statement(**kwargs)
    err = e.value.response["Error"]
    assert err["Code"] == "ValidationException", err["Message"]
    assert err["Message"] == expected
