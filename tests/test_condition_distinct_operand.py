# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for a condition or filter whose first operand is a
document path repeated among the other operands of a comparison, BETWEEN, IN,
begins_with, contains or attribute_type.

The service resolves each ``#name`` and refuses the request with
ValidationException before it reads or writes an item. The text names the
operator and the path's steps (``[m, child, [1]]``). A Scan or Query filter
gets ``Invalid FilterExpression:``, PutItem, DeleteItem and UpdateItem
``1 validation error detected: Invalid ConditionExpression:`` and
TransactWriteItems ``Invalid ConditionExpression:``. The first fault in the
written order is the one reported. An undefined value or an operand type of
the same node comes first, and so does the position of a function used as an
operand. A value or a call is never compared, and neither are the other
operands with each other. Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT
unset, AWS credentials) and against an extenddb server (EXTENDDB_TEST_ENDPOINT
set) with identical assertions. The expected values were measured on the
service in us-east-1 on 2026-12-12, each request twice.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

ITEM = {
    "pk": {"S": "k1"},
    "a": {"S": "x"},
    "b": {"S": "y"},
    "score": {"N": "5"},
    "m": {"M": {"child": {"L": [{"S": "c0"}, {"S": "c1"}]}, "leaf": {"S": "x"}}},
}
KEY = {"pk": {"S": "k1"}}

TEXT = (
    "The first operand must be distinct from the remaining operands for this "
    "operator or function; operator: {op}, first operand: {path}"
)
FILTER = "Invalid FilterExpression: "
CONDITION = "Invalid ConditionExpression: "
WRITE = "1 validation error detected: " + CONDITION
UNDEFINED = (
    FILTER + "An expression attribute value used in expression is not defined; "
    "attribute value: :zz"
)


def repeat(prefix: str, op: str, path: str = "[a]") -> str:
    return prefix + TEXT.format(op=op, path=path)


def scan(expr: str, names=None, values=None) -> tuple[str, dict]:
    params: dict = {"FilterExpression": expr}
    if names:
        params["ExpressionAttributeNames"] = names
    if values:
        params["ExpressionAttributeValues"] = values
    return ("scan", params)


Z = {":v": {"S": "z"}}

REFUSED = [
    (*scan("a = a"), repeat(FILTER, "=")),
    (*scan("a <> a"), repeat(FILTER, "<>")),
    (*scan("a < a"), repeat(FILTER, "<")),
    (*scan("a <= a"), repeat(FILTER, "<=")),
    (*scan("a > a"), repeat(FILTER, ">")),
    (*scan("a >= a"), repeat(FILTER, ">=")),
    (*scan("a BETWEEN a AND :v", values=Z), repeat(FILTER, "BETWEEN")),
    (*scan("a BETWEEN :v AND a", values=Z), repeat(FILTER, "BETWEEN")),
    (*scan("a IN (:v, a)", values=Z), repeat(FILTER, "IN")),
    (*scan("begins_with(a, a)"), repeat(FILTER, "begins_with")),
    (*scan("contains(a, a)"), repeat(FILTER, "contains")),
    (*scan("(contains(a, a))"), repeat(FILTER, "contains")),
    (*scan("contains(a, #b)", names={"#b": "a"}), repeat(FILTER, "contains")),
    (*scan("contains(m.leaf, m.leaf)"), repeat(FILTER, "contains", "[m, leaf]")),
    (*scan("attribute_type(a, a)"), repeat(FILTER, "attribute_type")),
    (
        *scan("attribute_type(m.leaf, m.leaf)"),
        repeat(FILTER, "attribute_type", "[m, leaf]"),
    ),
    (*scan("m.child[1] = m.child[1]"), repeat(FILTER, "=", "[m, child, [1]]")),
    (*scan("#one = #two", names={"#one": "a", "#two": "a"}), repeat(FILTER, "=")),
    (
        *scan("m.#l = #m.leaf", names={"#l": "leaf", "#m": "m"}),
        repeat(FILTER, "=", "[m, leaf]"),
    ),
    (*scan("NOT a = a"), repeat(FILTER, "=")),
    (*scan("a = a AND b = :zz"), repeat(FILTER, "=")),
    (*scan("b = :zz AND a = a"), UNDEFINED),
    (*scan("a IN (a, :zz)"), UNDEFINED),
    (*scan("a BETWEEN a AND :zz"), UNDEFINED),
    (
        *scan("b = contains(a, a)"),
        FILTER + "The function is not allowed to be used this way in an "
        "expression; function: contains",
    ),
    (
        *scan("a BETWEEN a AND :t", values={":t": {"BOOL": True}}),
        FILTER + "Incorrect operand type for operator or function; operator or "
        "function: BETWEEN, operand type: BOOL",
    ),
    (
        "query",
        {
            "KeyConditionExpression": "pk = :k",
            "FilterExpression": "a = a",
            "ExpressionAttributeValues": {":k": {"S": "k1"}},
        },
        repeat(FILTER, "="),
    ),
    (
        "put_item",
        {
            "Item": ITEM,
            "ConditionExpression": "score BETWEEN score AND :hi",
            "ExpressionAttributeValues": {":hi": {"N": "9"}},
        },
        repeat(WRITE, "BETWEEN", "[score]"),
    ),
    (
        "put_item",
        {
            "Item": KEY,
            "ConditionExpression": "contains(#one, #two)",
            "ExpressionAttributeNames": {"#one": "a", "#two": "a"},
        },
        repeat(WRITE, "contains"),
    ),
    (
        "put_item",
        {
            "Item": KEY,
            "ConditionExpression": "contains(#a, #a)",
            "ExpressionAttributeNames": {"#a": "a"},
        },
        repeat(WRITE, "contains"),
    ),
    (
        "delete_item",
        {"Key": KEY, "ConditionExpression": "begins_with(a, a)"},
        repeat(WRITE, "begins_with"),
    ),
    (
        "delete_item",
        {
            "Key": KEY,
            "ConditionExpression": "attribute_type(#a.#b, #a.#b)",
            "ExpressionAttributeNames": {"#a": "m", "#b": "leaf"},
        },
        repeat(WRITE, "attribute_type", "[m, leaf]"),
    ),
    (
        "update_item",
        {
            "Key": KEY,
            "UpdateExpression": "SET b = :v",
            "ConditionExpression": "a = a",
            "ExpressionAttributeValues": {":v": {"S": "y"}},
        },
        repeat(WRITE, "="),
    ),
    (
        "transact_write_items",
        {"Key": KEY, "ConditionExpression": "a = a"},
        repeat(CONDITION, "="),
    ),
    (
        "transact_write_items",
        {"Key": KEY, "ConditionExpression": "contains(x, x) AND y = :missing"},
        repeat(CONDITION, "contains", "[x]"),
    ),
]


def _request(operation: str, table: str, params: dict) -> dict:
    if operation == "transact_write_items":
        check = {"TableName": table, **params}
        return {"TransactItems": [{"ConditionCheck": check}]}
    return {"TableName": table, **params}


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        dynamodb_client.put_item(TableName=name, Item=ITEM)
        yield name


@pytest.mark.parametrize(("operation", "params", "message"), REFUSED)
def test_a_repeated_first_operand_is_refused(
    dynamodb_client, table, operation, params, message
):
    with pytest.raises(ClientError) as exc:
        getattr(dynamodb_client, operation)(**_request(operation, table, params))
    response = exc.value.response
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert response["Error"]["Code"] == "ValidationException"
    assert response["Error"]["Message"] == message
    stored = dynamodb_client.get_item(TableName=table, Key=KEY, ConsistentRead=True)
    assert stored["Item"] == ITEM


@pytest.mark.parametrize(
    ("expr", "values", "count"),
    [
        ("a = b", None, 0),
        ("m.child[0] = m.child[1]", None, 0),
        ("size(a) = size(a)", None, 1),
        ("contains(:v, :v)", {":v": {"S": "x"}}, 1),
        ("b BETWEEN a AND a", None, 0),
        ("b IN (a, a)", None, 0),
        ("m = m.leaf", None, 0),
    ],
)
def test_other_operands_are_evaluated(dynamodb_client, table, expr, values, count):
    dynamodb_client.put_item(TableName=table, Item=ITEM)
    _, params = scan(expr, values=values)
    response = dynamodb_client.scan(TableName=table, ConsistentRead=True, **params)
    assert (response["Count"], response["ScannedCount"]) == (count, 1)
