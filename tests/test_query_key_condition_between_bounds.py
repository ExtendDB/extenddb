# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the BETWEEN bounds of a KeyConditionExpression.

Amazon DynamoDB refuses two value bounds of two types, bounds out of order, and
a BOOL or NULL bound with ``Invalid KeyConditionExpression: ``. It does so
where the clause is written among the other faults of the expression: before
the table lookup, the one-condition-per-key check, an unused value and the
shape rules of a key condition (OR, NOT, IN, other functions), after an
undefined value or a ``begins_with`` operand type written before the clause.
Measured in us-east-1 on 2026-12-28, each request twice, on a table with pk (S)
HASH and sk (N) RANGE. The parametrized rows also run on a table that does not
exist; the ``#name`` and dotted operand rows and the in-order ranges run on the
existing table only.

Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

KCE = "Invalid KeyConditionExpression: "
ORDER = (
    KCE + "The BETWEEN operator requires upper bound to be greater than or equal to "
    "lower bound; lower bound operand: AttributeValue: {N:9}, upper bound "
    "operand: AttributeValue: {N:1}"
)
ORDER_10_9 = (
    KCE + "The BETWEEN operator requires upper bound to be greater than or equal to "
    "lower bound; lower bound operand: AttributeValue: {N:10}, upper bound "
    "operand: AttributeValue: {N:9}"
)
ORDER_STR = (
    KCE + "The BETWEEN operator requires upper bound to be greater than or equal to "
    "lower bound; lower bound operand: AttributeValue: {S:z}, upper bound "
    "operand: AttributeValue: {S:a}"
)
TYPES = (
    KCE + "The BETWEEN operator requires same data type for lower and upper bounds; "
    "lower bound operand: AttributeValue: {N:3}, upper bound operand: "
    "AttributeValue: {S:3}"
)
OPERAND = (
    KCE + "Incorrect operand type for operator or function; operator or function: "
    "BETWEEN, operand type: {}"
)
BOOL = OPERAND.format("BOOL")
NULL = OPERAND.format("NULL")
BEGINS_N = (
    KCE + "Incorrect operand type for operator or function; operator or function: "
    "begins_with, operand type: N"
)
BEGINS_BOOL = BEGINS_N.replace("type: N", "type: BOOL")
DISTINCT = (
    KCE + "The first operand must be distinct from the remaining operands for this "
    "operator or function; operator: BETWEEN, first operand: [sk]"
)
UNDEFINED = (
    KCE + "An expression attribute value used in expression is not defined; "
    "attribute value: :nope"
)
KEY = {":k": {"S": "k"}}
HL = {":hi": {"N": "9"}, ":lo": {"N": "1"}}
AB = {":a": {"N": "3"}, ":b": {"S": "3"}}
SZ = {":hi": {"S": "z"}, ":lo": {"S": "a"}}
NUM = {":n": {"N": "1"}}
BOOLS = {":hi": {"BOOL": True}, ":lo": {"BOOL": False}}
NULLS = {":hi": {"NULL": True}, ":lo": {"NULL": True}}
LO1 = {":lo": {"N": "1"}}

ROWS = [
    ("pk = :k AND sk BETWEEN :hi AND :lo", HL, ORDER),
    ("pk = :k AND sk BETWEEN :a AND :b", AB, TYPES),
    ("pk = :k AND sk BETWEEN :hi AND :lo", SZ, ORDER_STR),
    ("pk = :k AND sk BETWEEN :hi AND :lo", BOOLS, BOOL),
    ("pk = :k AND sk BETWEEN :hi AND :lo", NULLS, NULL),
    ("pk BETWEEN :a AND :b", AB, TYPES),
    ("pk BETWEEN :hi AND :lo", SZ, ORDER_STR),
    ("pk BETWEEN :a AND :b AND sk BETWEEN :hi AND :lo", {**AB, **HL}, TYPES),
    ("pk BETWEEN :hi AND :lo AND sk BETWEEN :a AND :b", {**AB, **SZ}, ORDER_STR),
    # Faults written after the clause lose to it.
    ("pk = :k AND sk BETWEEN :hi AND :lo AND sk = :lo", HL, ORDER),
    ("pk = :k AND sk BETWEEN :hi AND :lo AND sk <> :lo", HL, ORDER),
    ("pk = :k AND sk BETWEEN :hi AND :lo AND sk = :nope", HL, ORDER),
    ("pk = :k AND sk BETWEEN :hi AND :lo AND begins_with(sk, :n)", {**HL, **NUM}, ORDER),
    ("pk = :k AND sk BETWEEN :hi AND :lo", {**HL, ":unused": {"N": "1"}}, ORDER),
    # Faults written before the clause win.
    ("pk = :k AND sk = :nope AND sk BETWEEN :hi AND :lo", HL, UNDEFINED),
    ("pk = :k AND sk BETWEEN :hi AND :nope", {":hi": {"N": "9"}}, UNDEFINED),
    ("pk = :k AND sk BETWEEN :nope AND :hi", {":hi": {"N": "9"}}, UNDEFINED),
    ("pk = :k AND begins_with(sk, :n) AND sk BETWEEN :hi AND :lo", {**HL, **NUM}, BEGINS_N),
    # A begins_with operand type is refused where the call is written, ahead of
    # an undefined value after it.
    ("pk = :k AND begins_with(sk, :n) AND zz = :nope", NUM, BEGINS_N),
    ("pk = :k AND zz = :nope AND begins_with(sk, :n)", NUM, UNDEFINED),
    ("pk = :k AND begins_with(sk, :n)", {":n": {"BOOL": True}}, BEGINS_BOOL),
    # A begins_with whose first operand is a value or a size call.
    ("pk = :k AND begins_with(:n, sk) AND sk BETWEEN :hi AND :lo", {**HL, **NUM}, BEGINS_N),
    (
        "pk = :k AND begins_with(size(sk), :s) AND sk BETWEEN :hi AND :lo",
        {**HL, ":s": {"S": "a"}},
        BEGINS_N,
    ),
    ("begins_with(:n, pk) AND sk BETWEEN :hi AND :lo", {**HL, **NUM}, BEGINS_N),
    ("pk = :k AND begins_with(:n, sk) AND zz = :nope", NUM, BEGINS_N),
    # The bounds are refused ahead of a refusal of the key condition's shape.
    ("pk = :k AND sk BETWEEN :hi AND :lo OR pk = :k", HL, ORDER),
    ("pk = :k OR sk BETWEEN :hi AND :lo", HL, ORDER),
    ("pk = :k AND NOT sk BETWEEN :hi AND :lo", HL, ORDER),
    ("pk = :k AND attribute_exists(sk) AND sk BETWEEN :hi AND :lo", HL, ORDER),
    ("pk = :k AND sk IN (:lo) AND sk BETWEEN :hi AND :lo", HL, ORDER),
    ("pk = :k AND (sk BETWEEN :hi AND :lo OR sk = :lo)", HL, ORDER),
    # Other operand and bound shapes.
    ("pk = :k AND :x BETWEEN :hi AND :lo", {**HL, ":x": {"N": "5"}}, ORDER),
    ("pk = :k AND :x BETWEEN :hi AND :lo", {**BOOLS, ":x": {"N": "5"}}, BOOL),
    ("pk = :k AND sk BETWEEN sk AND :lo", LO1, DISTINCT),
    ("pk = :k AND sk = :lo AND sk BETWEEN :hi AND :lo", HL, ORDER),
    ("pk = :k AND sk BETWEEN :hi AND :lo", {":hi": {"N": "10"}, ":lo": {"N": "9"}}, ORDER_10_9),
    ("pk = :k AND sk BETWEEN :hi AND :lo", {":hi": {"L": []}, **LO1}, OPERAND.format("L")),
    ("pk = :k AND sk BETWEEN :hi AND :lo", {":hi": {"SS": ["a"]}, **LO1}, OPERAND.format("SS")),
    ("pk = :k AND sk BETWEEN :hi AND :lo", {":hi": {"M": {}}, **LO1}, OPERAND.format("M")),
    ("pk = :k AND sk BETWEEN :hi AND :lo", {":hi": {"BOOL": True}, **LO1}, BOOL),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "N"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    ) as name:
        for sk in ("-2", "1", "9", "10", "100"):
            dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "k"}, "sk": {"N": sk}})
        yield name


@pytest.mark.parametrize("on_missing_table", [False, True], ids=["table", "no_table"])
@pytest.mark.parametrize("expression,values,message", ROWS)
def test_between_bounds_are_refused_where_written(
    dynamodb_client, table, on_missing_table, expression, values, message
):
    name = "extenddb-test-1512-no-such-table" if on_missing_table else table
    with pytest.raises(ClientError) as exc:
        dynamodb_client.query(
            TableName=name,
            KeyConditionExpression=expression,
            ExpressionAttributeValues={**KEY, **values},
        )
    error = exc.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == message


@pytest.mark.parametrize(
    "expression,names",
    [
        ("pk = :k AND #s BETWEEN :hi AND :lo", {"#s": "sk"}),
        ("pk = :k AND sk.a BETWEEN :hi AND :lo", None),
    ],
)
def test_name_reference_and_nested_operand_are_refused(dynamodb_client, table, expression, names):
    kwargs = {"ExpressionAttributeNames": names} if names else {}
    with pytest.raises(ClientError) as exc:
        dynamodb_client.query(
            TableName=table,
            KeyConditionExpression=expression,
            ExpressionAttributeValues={**KEY, **HL},
            **kwargs,
        )
    error = exc.value.response["Error"]
    assert error["Code"] == "ValidationException"
    assert error["Message"] == ORDER


@pytest.mark.parametrize(
    "low,high,want",
    [
        ("1", "1", ["1"]),
        ("9", "10", ["9", "10"]),
        ("-5", "-1", ["-2"]),
        ("0", "1E1", ["1", "9", "10"]),
    ],
)
def test_bounds_in_order_return_the_range_numerically(dynamodb_client, table, low, high, want):
    response = dynamodb_client.query(
        TableName=table,
        KeyConditionExpression="pk = :k AND sk BETWEEN :lo AND :hi",
        ExpressionAttributeValues={**KEY, ":lo": {"N": low}, ":hi": {"N": high}},
    )
    assert [item["sk"]["N"] for item in response["Items"]] == want
