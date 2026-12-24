# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A value of the wrong JSON type in a GetItem, PutItem, UpdateItem or
DeleteItem comes before the table name checks.

DynamoDB reads the body before it checks the TableName, so a string or a
number in place of a map or a string, at the top level or in an attribute
value, and a B text that does not decode get SerializationException. That
answer comes ahead of a TableName that is absent, null, of a bad length or
outside the pattern, and ahead of a table ARN of another account. A null
attribute value, an unknown or second type descriptor, an enum value outside
its set, an unknown member, a ConsistentRead text that reads as a boolean and
a B text without its = padding are no type fault: the name check answers
them. Measured in us-east-1 on 24 Dec 2026, each request twice. Only the
error type is checked for a SerializationException, whose text is ExtendDB's
own (#1012).
"""

from __future__ import annotations

import pytest

from raw_signed_request import client_post

KEY = {"pk": {"S": "a"}}
OTHER_ACCOUNT = "arn:aws:dynamodb:us-east-1:111122223333:table/t"

# The names the service refuses, and the member each operation reads as items.
NAMES = ["ab", "a" * 256, "", "a" * 1025, "a*b"]
VALUES = {"GetItem": "Key", "PutItem": "Item", "UpdateItem": "Key", "DeleteItem": "Key"}

TYPE_FAULTS = [
    ("PutItem", {"Item": "x"}),
    ("PutItem", {"Item": {"pk": "a"}}),
    ("PutItem", {"Item": {"pk": {"S": 5}}}),
    ("PutItem", {"Item": {"pk": {"B": "!!"}}}),
    ("PutItem", {"Item": KEY, "ConditionExpression": 5}),
    ("PutItem", {"Item": KEY, "ReturnValues": 5}),
    ("PutItem", {"Item": KEY, "ExpressionAttributeValues": "x"}),
    ("PutItem", {"Item": KEY, "Expected": "x"}),
    ("PutItem", {"Item": "x", "ReturnValues": "BOGUS"}),
    ("PutItem", {"Item": KEY, "ConditionExpression": "#a = :v",
                 "ExpressionAttributeNames": {"#a": 5},
                 "ExpressionAttributeValues": {":v": {"S": "x"}}}),
    ("GetItem", {"Key": "x"}),
    ("GetItem", {"Key": KEY, "ConsistentRead": "x"}),
    ("GetItem", {"Key": KEY, "ProjectionExpression": 5}),
    ("DeleteItem", {"Key": "x"}),
    ("DeleteItem", {"Key": {"pk": "a"}}),
    ("DeleteItem", {"Key": KEY, "ConditionExpression": 5}),
    ("UpdateItem", {"Key": "x"}),
    ("UpdateItem", {"Key": KEY, "UpdateExpression": 5}),
]

NO_TYPE_FAULT = [
    {"Item": {"pk": {"B": "YQ"}}},
    {"Item": {"pk": {"X": "1"}}},
    {"Item": {"pk": {"S": "a", "N": "1"}}},
    {"Item": {"pk": {}}},
    {"Item": {"pk": None}},
    {"Item": KEY, "ExpressionAttributeNames": {"a": "b"}},
    {"Item": KEY, "ConditionalOperator": "XOR"},
    {"Item": KEY, "Bogus": 5},
]


def kind(client, operation: str, body: dict) -> str:
    status, doc = client_post(client, operation, body)
    assert status == 400, doc
    return doc.get("__type", "").split("#")[-1]


@pytest.mark.parametrize("name", NAMES, ids=["ab", "256", "empty", "1025", "pattern"])
@pytest.mark.parametrize("operation,members", TYPE_FAULTS)
def test_a_type_fault_comes_before_a_refused_name(dynamodb_client, operation, members, name):
    body = {"TableName": name, **members}
    assert kind(dynamodb_client, operation, body) == "SerializationException"


@pytest.mark.parametrize("operation", list(VALUES))
@pytest.mark.parametrize("table_name", ["absent", None, OTHER_ACCOUNT])
def test_a_type_fault_comes_before_a_missing_name_and_another_account(
        dynamodb_client, operation, table_name):
    body = {VALUES[operation]: "x"}
    if table_name != "absent":
        body["TableName"] = table_name
    assert kind(dynamodb_client, operation, body) == "SerializationException"


@pytest.mark.parametrize("members", NO_TYPE_FAULT)
def test_other_faults_leave_the_name_first(dynamodb_client, members):
    status, doc = client_post(dynamodb_client, "PutItem", {"TableName": "ab", **members})
    assert status == 400, doc
    assert doc["message"] == (
        "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy "
        "constraint: Member must have length greater than or equal to 3")


def test_a_boolean_text_in_consistent_read_leaves_the_pattern_first(dynamodb_client):
    status, doc = client_post(dynamodb_client, "GetItem",
                              {"TableName": "a*b", "Key": KEY, "ConsistentRead": "true"})
    assert status == 400, doc
    assert doc["message"] == (
        "1 validation error detected: Value 'a*b' at 'tableName' failed to satisfy "
        "constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")
