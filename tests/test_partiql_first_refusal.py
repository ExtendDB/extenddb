# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the refusal ExecuteStatement reports when a
PartiQL statement holds two faults.

The service reports an empty bag, or a call in a SET value, ahead of a sign
before a path, a negative zero decimal, an IS test, a map literal with a key
twice, a ``?`` inside a literal and the refusals of a bag or a call written
after it, whichever order they are written in for a sign. In a WHERE
condition it reports an empty bag written before a number that breaks an
item number rule, an arithmetic operator or an unknown function. Every
expected value was measured on the service (2026-11-06, us-east-1).
BatchExecuteStatement and ExecuteTransaction were not measured for these.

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


# (statement after `UPDATE "<t>" SET `, parameters, expected). `{u}` is the
# UPDATE prefix, `{i}` the INSERT prefix.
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
    # The operand type of an arithmetic literal stays after the others.
    ("a = 'x' + 1, b = size(m) {k}", None, SIZE),
    ("a = 'x' + 1, b = <<>> {k}", None, EMPTY_BAG),
]


@pytest.mark.parametrize("body, parameters, expected", CASES)
def test_an_update_reports_the_first_refusal_written(
    dynamodb_client, ctable, body, parameters, expected
):
    statement = f'UPDATE "{ctable}" SET ' + body.format(k=KEY)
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
