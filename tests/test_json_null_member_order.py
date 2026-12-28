# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Where a JSON null member is refused beside other faults of the request.

Each row went to DynamoDB in us-east-1 on 2026-12-28, twice, with the same
answer both times, on a table keyed on ``pk`` (S) HASH and ``sk`` (S) RANGE.
A shape fault (a value of the wrong JSON type, a ``B`` text that does not
decode) is answered ahead of a null. A null start key member is named ahead
of every other start key fault, the first null in the order of a Java
``HashMap``. A null ``AttributesToGet`` element comes after the enums and the
``Limit``, and an empty or null name comes after a short table name.
"""

from __future__ import annotations

import json

import pytest

from conftest import scoped_table
from raw_signed_request import client_post

NULL = "The supplied Item contains a null AttributeValue"
EMPTY_NAME = "Empty attribute name"
SHORT_NAME = (
    "1 validation error detected: Value 'a' at 'tableName' failed to satisfy constraint: "
    "Member must have length greater than or equal to 3"
)
SELECT_NOPE = (
    "1 validation error detected: Value 'NOPE' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: "
    "[SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]"
)
MIX = (
    "Can not use both expression and non-expression parameters in the same request: "
    "Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}"
)
# The service quotes its own rendering of the whole map, so the rows check the start.
MAP_KEYS = "1 validation error detected: Value "
ABSENT = "extenddb-absent-null-member-order"
S = {"S": "k"}
KEY = {"pk": S, "sk": S}
KEY_CONDITIONS = {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}}
ORDER = {"KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": {"S": "ord"}}}


def start_key(name: str) -> str:
    return f"The provided starting key is invalid: {NULL}: {name} is null"


def value(placeholder: str) -> str:
    return f"ExpressionAttributeValues contains invalid value: {NULL} for key {placeholder}"


@pytest.fixture(scope="module")
def table(dynamodb_client):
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
        for sk in ("1", "2", "3"):
            dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "ord"}, "sk": {"S": sk}})
        yield name


def answer(client, operation: str, body: dict) -> tuple:
    status, reply = client_post(client, operation, body)
    return status, reply.get("__type", "").split("#")[-1], reply.get("message", reply.get("Message"))


# (id, operation, body with "@T" for the table, error type, message or None for any)
ROWS = [
    ("b-text-beside-null-item", "PutItem", {"Item": {**KEY, "a": None, "b": {"B": "!!!"}}}, "SerializationException", None),
    ("unpadded-b-beside-null-item", "PutItem", {"Item": {**KEY, "a": None, "b": {"B": "YQ"}}}, "SerializationException", None),
    ("unpadded-bs-beside-null-item", "PutItem", {"Item": {**KEY, "a": None, "b": {"BS": ["YQ"]}}}, "SerializationException", None),
    ("b-text-beside-null-key", "GetItem", {"Key": {"pk": None, "sk": {"B": "!!!"}}}, "SerializationException", None),
    ("unpadded-b-beside-null-key", "GetItem", {"Key": {"sk": {"B": "YQ"}, "pk": None}}, "SerializationException", None),
    ("start-key-null-ahead-of-wrong-type", "Scan", {"ExclusiveStartKey": {"zz": None, "pk": {"S": 1}}}, "SerializationException", None),
    ("start-key-null-ahead-of-unpadded-b", "Scan", {"ExclusiveStartKey": {"zz": None, "pk": {"B": "YQ"}}}, "SerializationException", None),
    ("start-key-nulls-hash-order", "Scan", {"ExclusiveStartKey": {"a": None, "p": None}}, "ValidationException", start_key("p")),
    ("start-key-null-after-empty-value", "Scan", {"ExclusiveStartKey": {"pk": {}, "zz": None}}, "ValidationException", start_key("zz")),
    ("start-key-null-after-two-types", "Scan", {"ExclusiveStartKey": {"pk": {"S": "a", "N": "1"}, "zz": None}}, "ValidationException", start_key("zz")),
    ("start-key-null-after-bad-number", "Query", {**ORDER, "ExclusiveStartKey": {"pk": {"N": "bob"}, "zz": None}}, "ValidationException", start_key("zz")),
    ("start-key-null-range-key", "Query", {**ORDER, "ExclusiveStartKey": {"pk": {"S": "ord"}, "sk": None}}, "ValidationException", start_key("sk")),
    ("query-null-name-after-select", "Query", {"KeyConditions": KEY_CONDITIONS, "AttributesToGet": [None], "Select": "NOPE"}, "ValidationException", SELECT_NOPE),
    ("scan-null-name-after-select", "Scan", {"AttributesToGet": [None], "Select": "NOPE"}, "ValidationException", SELECT_NOPE),
    ("query-empty-name-ahead-of-select", "Query", {"KeyConditions": KEY_CONDITIONS, "AttributesToGet": [""], "Select": "NOPE"}, "ValidationException", EMPTY_NAME),
    ("scan-null-name-after-mix", "Scan", {"AttributesToGet": [None], "ProjectionExpression": "a"}, "ValidationException", MIX),
    ("get-null-name-after-mix", "GetItem", {"Key": KEY, "AttributesToGet": [None], "ProjectionExpression": "a"}, "ValidationException", MIX),
    ("scan-null-name-ahead-of-null-start-key", "Scan", {"AttributesToGet": [None], "ExclusiveStartKey": {"pk": None}}, "ValidationException", EMPTY_NAME),
    ("get-short-table-name-ahead-of-empty-name", "GetItem", {"TableName": "a", "Key": KEY, "AttributesToGet": [""]}, "ValidationException", SHORT_NAME),
    ("get-short-table-name-ahead-of-null-name", "GetItem", {"TableName": "a", "Key": KEY, "AttributesToGet": [None]}, "ValidationException", SHORT_NAME),
    ("batch-get-short-table-name-ahead-of-empty-name", "BatchGetItem", {"RequestItems": {"a": {"Keys": [KEY], "AttributesToGet": [""]}}}, "ValidationException", MAP_KEYS),
    ("get-null-name-missing-table", "GetItem", {"TableName": ABSENT, "Key": KEY, "AttributesToGet": [None]}, "ValidationException", EMPTY_NAME),
    ("query-null-name-missing-table", "Query", {"TableName": ABSENT, "KeyConditions": KEY_CONDITIONS, "AttributesToGet": [None]}, "ValidationException", EMPTY_NAME),
    ("scan-null-name-missing-table", "Scan", {"TableName": ABSENT, "AttributesToGet": [None]}, "ValidationException", EMPTY_NAME),
    ("batch-get-null-name-missing-table", "BatchGetItem", {"RequestItems": {ABSENT: {"Keys": [KEY], "AttributesToGet": [None]}}}, "ValidationException", EMPTY_NAME),
    ("get-null-key-missing-table", "GetItem", {"TableName": ABSENT, "Key": {"pk": None, "sk": S}}, "ValidationException", f"{NULL}: pk is null"),
    ("put-null-key-missing-table", "PutItem", {"TableName": ABSENT, "Item": {"pk": None, "sk": S}}, "ValidationException", f"{NULL}: pk is null"),
    ("update-null-key-missing-table", "UpdateItem", {"TableName": ABSENT, "Key": {"pk": None, "sk": S}}, "ValidationException", f"{NULL}: pk is null"),
    ("batch-get-empty-name", "BatchGetItem", {"RequestItems": {"@T": {"Keys": [KEY], "AttributesToGet": [""]}}}, "ValidationException", EMPTY_NAME),
    ("batch-get-second-name-null", "BatchGetItem", {"RequestItems": {"@T": {"Keys": [KEY], "AttributesToGet": ["a", None]}}}, "ValidationException", EMPTY_NAME),
    ("get-null-name-ahead-of-duplicate", "GetItem", {"Key": KEY, "AttributesToGet": [None, "a", "a"]}, "ValidationException", EMPTY_NAME),
    ("transact-put-value", "TransactWriteItems", {"TransactItems": [{"Put": {"TableName": "@T", "Item": KEY, "ConditionExpression": "a = :v", "ExpressionAttributeValues": {":v": None}}}]}, "ValidationException", value(":v")),
    ("transact-update-value", "TransactWriteItems", {"TransactItems": [{"Update": {"TableName": "@T", "Key": KEY, "UpdateExpression": "SET a = :v", "ExpressionAttributeValues": {":v": None}}}]}, "ValidationException", value(":v")),
    ("transact-delete-value", "TransactWriteItems", {"TransactItems": [{"Delete": {"TableName": "@T", "Key": KEY, "ConditionExpression": "a = :v", "ExpressionAttributeValues": {":v": None}}}]}, "ValidationException", value(":v")),
    ("batch-write-second-put-null", "BatchWriteItem", {"RequestItems": {"@T": [{"PutRequest": {"Item": KEY}}, {"PutRequest": {"Item": {"pk": None, "sk": {"S": "2"}}}}]}}, "ValidationException", f"{NULL}: pk is null"),
    ("transact-get-second-null", "TransactGetItems", {"TransactItems": [{"Get": {"TableName": "@T", "Key": KEY}}, {"Get": {"TableName": "@T", "Key": {"pk": S, "sk": None}}}]}, "ValidationException", f"{NULL}: sk is null"),
    ("put-three-nulls-hash-order", "PutItem", {"Item": {**KEY, "aa": None, "zz": None, "m": None}}, "ValidationException", f"{NULL}: aa is null"),
    ("update-two-null-values-hash-order", "UpdateItem", {"Key": KEY, "UpdateExpression": "SET a = :a, b = :p", "ExpressionAttributeValues": {":a": None, ":p": None}}, "ValidationException", value(":p")),
    ("get-null-range-key", "GetItem", {"Key": {"pk": S, "sk": None}}, "ValidationException", f"{NULL}: sk is null"),
]


def build(table: str, operation: str, body: dict) -> dict:
    body = json.loads(json.dumps(body).replace('"@T"', json.dumps(table)))
    if operation in ("BatchGetItem", "BatchWriteItem", "TransactWriteItems", "TransactGetItems") or "TableName" in body:
        return body
    return {"TableName": table, **body}


@pytest.mark.parametrize("operation,body,error,message", [row[1:] for row in ROWS], ids=[row[0] for row in ROWS])
def test_null_member_order(dynamodb_client, table, operation, body, error, message):
    status, kind, text = answer(dynamodb_client, operation, build(table, operation, body))
    assert (status, kind) == (400, error), text
    if message == MAP_KEYS:
        assert text.startswith(MAP_KEYS) and "at 'requestItems'" in text, text
    elif message is not None:
        assert text == message


@pytest.mark.parametrize("forward,order", [(None, ["1", "2", "3"]), (False, ["3", "2", "1"])])
def test_scan_index_forward_null_reads_forward(dynamodb_client, table, forward, order):
    status, reply = client_post(dynamodb_client, "Query", {"TableName": table, **ORDER, "ScanIndexForward": forward})
    assert (status, [item["sk"]["S"] for item in reply["Items"]]) == (200, order)
