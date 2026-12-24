# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Value and name refusals of the request read, by operation.

PutItem, UpdateItem and DeleteItem send a NULL of false, an empty set and a
set with duplicates after ``1 validation error detected: `` wherever the
value sits, unless the request also holds an empty value, a value with two
type descriptors or a null SS member. Beside such a value an
ExpressionAttributeValues fault is named with its key on every operation,
and a fault other than an empty value is named first. An empty name in
ExpressionAttributeNames gets the prefix on the three writes unless a name
is null.

Measured on Amazon DynamoDB in us-east-1 on 2026-12-24, each body sent twice
with the same answer. Dual-target.
"""

from __future__ import annotations

import pytest

from conftest import scoped_table
from raw_signed_request import client_post

NULL = (
    "One or more parameter values were invalid: "
    "Null attribute value types must have the value of true"
)
SS_EMPTY = "One or more parameter values were invalid: An string set  may not be empty"
NS_EMPTY = "One or more parameter values were invalid: An number set  may not be empty"
BS_EMPTY = "One or more parameter values were invalid: Binary sets should not be empty"
EMPTY = "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
EMPTY_NAME = "ExpressionAttributeNames contains invalid value: Empty attribute name for key #c"
PREFIX = "1 validation error detected: "
NF = {"NULL": False}
K = {"pk": {"S": "k1160"}}


def keyed(text: str, key: str) -> str:
    return f"ExpressionAttributeValues contains invalid value: {text} for key {key}"


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def send(client, table, op, body):
    """Send ``body`` as written (boto3 cannot build a JSON null value) and
    return the message of the ValidationException it must get."""
    body = {"TableName": table, **body}
    if op == "TransactWriteItems":
        body = {"TransactItems": [{"Update": body}]}
    elif op == "BatchWriteItem":
        body = {"RequestItems": {table: [{"PutRequest": {"Item": body["Item"]}}]}}
    status, doc = client_post(client, op, body)
    assert (status, doc.get("__type", "").split("#")[-1]) == (400, "ValidationException"), doc
    return doc.get("message") or doc.get("Message")


def update_with(values):
    sets = ", ".join(f"a{i} = {key}" for i, key in enumerate(values))
    return {"Key": K, "UpdateExpression": f"SET {sets}", "ExpressionAttributeValues": values}


def condition_with(values):
    cond = " AND ".join(f"pk <> {key}" for key in values)
    return {"ConditionExpression": cond, "ExpressionAttributeValues": values}


@pytest.mark.parametrize("fault,text", [(NF, NULL), ({"SS": []}, SS_EMPTY),
                                        ({"NS": []}, NS_EMPTY), ({"BS": []}, BS_EMPTY)])
@pytest.mark.parametrize(
    "op,body",
    [
        ("PutItem", lambda f: {"Item": {**K, "a": f}}),
        ("PutItem", lambda f: {"Item": {**K, "a": {"L": [f]}}}),
        ("PutItem", lambda f: {"Item": K, "Expected": {"a": {"Value": f}}}),
        ("PutItem", lambda f: {"Item": K, **condition_with({":v": f})}),
        ("UpdateItem", lambda f: {**update_with({":x": {"S": "x"}}), "Key": {"pk": f}}),
        ("UpdateItem", lambda f: {"Key": K, "AttributeUpdates": {"c": {"Action": "PUT", "Value": f}}}),
        ("UpdateItem", lambda f: {"Key": K,
                                  "AttributeUpdates": {"c": {"Action": "PUT", "Value": {"S": "z"}}},
                                  "Expected": {"a": {"ComparisonOperator": "EQ",
                                                     "AttributeValueList": [f]}}}),
        ("UpdateItem", lambda f: update_with({":v": f})),
        ("DeleteItem", lambda f: {"Key": {"pk": f}}),
        ("DeleteItem", lambda f: {"Key": K, **condition_with({":v": f})}),
    ],
)
def test_the_writes_prefix_a_value_refusal(dynamodb_client_no_validation, table, op, body, fault, text):
    assert send(dynamodb_client_no_validation, table, op, body(fault)) == PREFIX + text


@pytest.mark.parametrize(
    "op,body",
    [
        ("GetItem", {"Key": {"pk": NF}}),
        ("BatchWriteItem", {"Item": {**K, "a": NF}}),
        ("PutItem", {"Item": {**K, "a": NF, "b": {}}}),
        ("Scan", {"FilterExpression": "pk <> :b", "ExpressionAttributeValues": {":b": NF}}),
        ("TransactWriteItems", update_with({":b": NF})),
        ("PutItem", {"Item": {**K, "a": NF}, "Expected": {"x": {"Value": {}}}}),
        ("PutItem", {"Item": {**K, "a": NF}, **condition_with({":e": {}})}),
        ("UpdateItem", {"Key": {"pk": NF}, "AttributeUpdates": {"c": {"Action": "PUT", "Value": {}}}}),
        ("UpdateItem", {"Key": K, "AttributeUpdates": {"c": {"Action": "PUT", "Value": NF}},
                        "Expected": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}}}),
    ],
)
def test_the_value_refusal_stays_bare(dynamodb_client_no_validation, table, op, body):
    assert send(dynamodb_client_no_validation, table, op, body) == NULL


@pytest.mark.parametrize("op", ["UpdateItem", "PutItem", "DeleteItem", "TransactWriteItems"])
@pytest.mark.parametrize(
    "values,refusal",
    [
        ({":b": NF, ":a": {}}, keyed(NULL, ":b")),
        ({":a": {}, ":b": NF}, keyed(NULL, ":b")),
        ({":v": {"M": {"b": {}, "e": NF}}}, keyed(NULL, ":v")),
        ({":v": {"M": {"e": NF, "b": {}}}}, keyed(NULL, ":v")),
        ({":b": {"SS": []}, ":a": {}}, keyed(SS_EMPTY, ":b")),
        ({":a": {}}, keyed(EMPTY, ":a")),
        ({":v": {"M": {"b": {}}}}, keyed(EMPTY, ":v")),
        ({":v": {"L": [{}, NF]}}, keyed(EMPTY, ":v")),
        ({":a": {"M": {"x": {}}}, ":b": NF}, keyed(NULL, ":b")),
        ({":a": {"S": "x", "N": "1"}, ":b": NF}, keyed(NULL, ":b")),
        ({":a": {}, ":b": {"N": "abc"}},
         keyed("The parameter cannot be converted to a numeric value: abc", ":b")),
        ({":a": None, ":b": NF}, keyed(NULL, ":b")),
        ({":b": NF, ":a": {"S": None}}, keyed(NULL, ":b")),
        ({":b": NF, ":a": {"S": "x", "X": "1"}}, keyed(NULL, ":b")),
        ({":a": {"NS": ["1", None]}, ":b": NF}, keyed(NULL, ":b")),
        ({":b": NF, ":a": {"M": {"q": None}}}, keyed(NULL, ":b")),
        ({":v": {"SS": ["a", None]}},
         keyed("One or more parameter values were invalid: "
               "An string set may not have a null string as a member", ":v")),
    ],
)
def test_beside_an_unreadable_value_the_fault_is_named_with_its_key(
    dynamodb_client_no_validation, table, op, values, refusal
):
    if op in ("PutItem", "DeleteItem"):
        body = {"Item" if op == "PutItem" else "Key": K, **condition_with(values)}
    else:
        body = update_with(values)
    assert send(dynamodb_client_no_validation, table, op, body) == refusal


@pytest.mark.parametrize(
    "op,names,expected",
    [
        ("UpdateItem", {"#c": ""}, PREFIX + EMPTY_NAME),
        ("PutItem", {"#b": "x", "#c": ""}, PREFIX + EMPTY_NAME),
        ("DeleteItem", {"#c": "", "#b": "x"}, PREFIX + EMPTY_NAME),
        ("UpdateItem", {"#c": "", "#b": None}, EMPTY_NAME),
        ("PutItem", {"#b": None, "#c": ""}, EMPTY_NAME),
        ("GetItem", {"#c": ""}, EMPTY_NAME),
        ("TransactWriteItems", {"#c": ""}, EMPTY_NAME),
    ],
)
def test_an_empty_name(dynamodb_client_no_validation, table, op, names, expected):
    used = [key for key in names]
    if op == "GetItem":
        body = {"Key": K, "ProjectionExpression": ", ".join(used)}
    elif op in ("UpdateItem", "TransactWriteItems"):
        body = {"Key": K, "UpdateExpression": "SET " + ", ".join(f"{n} = pk" for n in used)}
    else:
        cond = " AND ".join(f"attribute_exists({n})" for n in used)
        body = {"Item" if op == "PutItem" else "Key": K, "ConditionExpression": cond}
    body["ExpressionAttributeNames"] = names
    assert send(dynamodb_client_no_validation, table, op, body) == expected
