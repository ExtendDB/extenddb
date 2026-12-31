# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The answer of the item operations to a bad table name, by request shape.

A name outside the pattern and of a bad length gets the length clause alone
(the pattern clause first on UpdateItem) only when the `Key` or `Item` is an
object and every AttributeValue in the members the operation reads has
exactly one known type descriptor with a payload of its JSON kind. A
malformed one, or a member of another JSON kind, brings back both clauses,
length first. Of each condition entry, `AttributeUpdates` reads only `Value`,
the three filters read only `AttributeValueList` and `Expected` reads both. Over 1024 characters the one clause answer names the member's bound.
Measured on DynamoDB in us-east-1 on 2026-12-24 and 2026-12-31 (#1129).
"""

from __future__ import annotations

import pytest

from raw_signed_request import client_post

SHORT = "Member must have length greater than or equal to 3"
LONG = "Member must have length less than or equal to 255"
PATTERN = "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+"
K = {"pk": {"S": "a"}}
Z = {"Z": "a"}
COND = {"x": {"ComparisonOperator": "EQ", "AttributeValueList": [Z]}}


def clause(name: str, constraint: str) -> str:
    return f"Value '{name}' at 'tableName' failed to satisfy constraint: {constraint}"


def both(name: str, length: str) -> str:
    return f"2 validation errors detected: {clause(name, length)}; {clause(name, PATTERN)}"


def answer(client, operation: str, body: dict) -> str:
    status, out = client_post(client, operation, body)
    assert status == 400, out
    assert out["__type"].endswith("ValidationException"), out
    return out["message"]


@pytest.mark.parametrize(
    ("operation", "body"),
    [
        pytest.param("GetItem", {"Key": {"pk": Z}}, id="get-unknown-descriptor"),
        pytest.param("GetItem", {"Key": {"pk": {}}}, id="get-empty-value"),
        pytest.param("GetItem", {"Key": {"pk": None}}, id="get-null-value"),
        pytest.param("PutItem", {"Item": {"pk": {"S": None}}}, id="put-null-payload"),
        pytest.param("DeleteItem", {"Key": {"pk": {"S": "a", "N": "1"}}}, id="delete-two"),
        pytest.param("UpdateItem", {"Key": {"pk": {"L": [Z]}}}, id="update-nested-list"),
        pytest.param("GetItem", {"Key": {"pk": {"M": {"x": Z}}}}, id="get-nested-map"),
        pytest.param("GetItem", {"Key": {"pk": {"SS": [None]}}}, id="get-null-set-element"),
        pytest.param("GetItem", {"Key": {"pk": {"Value": {"S": "a"}}}}, id="get-value-keyed"),
        pytest.param("Scan", {"ExpressionAttributeValues": {":v": Z}}, id="scan-values"),
        pytest.param("Query", {"ExclusiveStartKey": {"pk": Z}}, id="query-start-key"),
        pytest.param("Query", {"KeyConditions": COND}, id="query-key-conditions"),
        pytest.param("Scan", {"ScanFilter": COND}, id="scan-filter"),
        pytest.param("PutItem", {"Item": K, "Expected": {"x": {"Value": Z}}}, id="put-expected"),
        pytest.param(
            "UpdateItem", {"Key": K, "AttributeUpdates": {"x": {"Value": Z}}}, id="update-updates"
        ),
    ],
)
def test_a_malformed_attribute_value_keeps_both_clauses(dynamodb_client, operation, body):
    assert answer(dynamodb_client, operation, {"TableName": "a!", **body}) == both("a!", SHORT)


@pytest.mark.parametrize(
    ("operation", "body"),
    [
        pytest.param("Scan", {"ExpressionAttributeValues": []}, id="scan-values-array"),
        pytest.param("Query", {"ExclusiveStartKey": []}, id="query-start-key-array"),
        pytest.param(
            "Query",
            {"KeyConditions": {"x": {"AttributeValueList": {"S": "a"}}}},
            id="query-list-not-array",
        ),
    ],
)
def test_a_member_of_another_json_kind_keeps_both_clauses(dynamodb_client, operation, body):
    # Pins a choice for ExtendDB: the service answers a serialization error
    # for these three, with a different message for each.
    assert answer(dynamodb_client, operation, {"TableName": "a!", **body}) == both("a!", SHORT)


def test_a_wrong_payload_kind_in_a_key_is_a_serialization_error(dynamodb_client):
    status, out = client_post(
        dynamodb_client, "GetItem", {"TableName": "a!", "Key": {"pk": {"S": 5}}}
    )
    assert status == 400, out
    assert out["__type"].endswith("SerializationException"), out


@pytest.mark.parametrize(
    ("operation", "body"),
    [
        pytest.param(
            "UpdateItem",
            {"Key": K, "AttributeUpdates": {"x": {"Action": "PUT", "Value": {"S": "a"}, "AttributeValueList": "x"}}},
            id="update-ignores-list",
        ),
        pytest.param(
            "Scan", {"ScanFilter": {"x": {"Value": Z, "AttributeValueList": [{"S": "a"}]}}}, id="scan-ignores-value"
        ),
        pytest.param(
            "Query", {"KeyConditions": {"x": {"Value": Z}}, "QueryFilter": {"x": {"Value": Z}}}, id="query-ignores-value"
        ),
    ],
)
def test_a_condition_member_reads_only_its_own_values(dynamodb_client, operation, body):
    got = answer(dynamodb_client, operation, {"TableName": "a!", **body})
    if operation == "UpdateItem":
        assert got == f"2 validation errors detected: {clause('a!', PATTERN)}; {clause('a!', SHORT)}"
    else:
        assert got == f"1 validation error detected: {clause('a!', SHORT)}"


@pytest.mark.parametrize(
    ("operation", "body"),
    [
        pytest.param("PutItem", {"Item": K, "Expected": {"x": {"Exists": False}}}, id="put-exists"),
        pytest.param("PutItem", {"Item": K, "Expected": {"x": {"Value": None}}}, id="put-null-value"),
        pytest.param(
            "DeleteItem",
            {"Key": K, "Expected": {"x": {"ComparisonOperator": "NOT_NULL"}}},
            id="delete-not-null",
        ),
        pytest.param(
            "UpdateItem", {"Key": K, "AttributeUpdates": {"x": {"Action": "DELETE"}}}, id="update-delete"
        ),
        pytest.param("Scan", {"ScanFilter": {"x": {"ComparisonOperator": "NULL"}}}, id="scan-null"),
        pytest.param("Scan", {"Key": {"pk": Z}}, id="scan-foreign-key"),
        pytest.param("GetItem", {"Key": K, "Item": {"pk": Z}}, id="get-foreign-item"),
    ],
)
def test_entries_without_values_and_foreign_members_give_one_clause(dynamodb_client, operation, body):
    got = answer(dynamodb_client, operation, {"TableName": "a!", **body})
    if operation == "UpdateItem":
        assert got == f"2 validation errors detected: {clause('a!', PATTERN)}; {clause('a!', SHORT)}"
    else:
        assert got == f"1 validation error detected: {clause('a!', SHORT)}"


@pytest.mark.parametrize(
    "value",
    [{"N": "x"}, {"S": ""}, {"NULL": False}, {"SS": []}],
    ids=["bad-number", "empty-string", "null-false", "empty-set"],
)
def test_a_bad_payload_keeps_the_length_clause_alone(dynamodb_client, value):
    body = {"TableName": "a!", "Key": {"pk": value}}
    assert answer(dynamodb_client, "GetItem", body) == f"1 validation error detected: {clause('a!', SHORT)}"


@pytest.mark.parametrize(
    ("operation", "member"),
    [("GetItem", "Key"), ("PutItem", "Item"), ("DeleteItem", "Key"), ("UpdateItem", "Key"),
     ("Query", None), ("Scan", None)],
)
def test_over_1024_characters_the_member_bound(dynamodb_client, operation, member):
    body = {"TableName": "a" * 1024 + "!", **({member: K} if member else {})}
    assert answer(dynamodb_client, operation, body) == (
        "1 validation error detected: Value at 'TableName' failed to satisfy constraint: "
        "Member must have length less than or equal to 1024"
    )
    body["TableName"] = "a" * 1023 + "!"
    expected = clause(body["TableName"], LONG)
    if operation == "UpdateItem":
        expected = f"2 validation errors detected: {clause(body['TableName'], PATTERN)}; {expected}"
    else:
        expected = f"1 validation error detected: {expected}"
    assert answer(dynamodb_client, operation, body) == expected
