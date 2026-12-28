# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A JSON null in a key, an item, an ExpressionAttributeValues entry, an
ExclusiveStartKey or an AttributesToGet list is refused as DynamoDB refuses it.

DynamoDB answers each request below with ``ValidationException``. The
ExtendDB answer used to be ``SerializationException``. A ``ScanIndexForward``
of null reads as a missing member. Every row went to DynamoDB in us-east-1 on
2026-12-28, twice, with the same answer both times. The table is keyed on
``pk`` (S).
"""

from __future__ import annotations

import pytest

from conftest import scoped_table
from raw_signed_request import client_post

NULL = "The supplied Item contains a null AttributeValue"
EMPTY_NAME = "Empty attribute name"
KEY = {"pk": {"S": "k"}}
KEY_CONDITIONS = {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}}


def value_null(placeholder: str) -> str:
    return f"ExpressionAttributeValues contains invalid value: {NULL} for key {placeholder}"


def start_key_null(name: str) -> str:
    return f"The provided starting key is invalid: {NULL}: {name} is null"


# (id, operation, body without TableName, message)
ROWS = [
    ("get-atg", "GetItem", {"Key": KEY, "AttributesToGet": [None]}, EMPTY_NAME),
    ("get-atg-second", "GetItem", {"Key": KEY, "AttributesToGet": ["a", None]}, EMPTY_NAME),
    ("get-atg-empty", "GetItem", {"Key": KEY, "AttributesToGet": [""]}, EMPTY_NAME),
    ("query-atg", "Query", {"KeyConditions": KEY_CONDITIONS, "AttributesToGet": [None]}, EMPTY_NAME),
    ("query-atg-empty", "Query", {"KeyConditions": KEY_CONDITIONS, "AttributesToGet": [""]}, EMPTY_NAME),
    ("scan-atg", "Scan", {"AttributesToGet": [None]}, EMPTY_NAME),
    ("scan-atg-empty", "Scan", {"AttributesToGet": [""]}, EMPTY_NAME),
    ("batch-get-atg", "BatchGetItem", {"@items": {"Keys": [KEY], "AttributesToGet": [None]}}, EMPTY_NAME),
    ("get-key", "GetItem", {"Key": {"pk": None}}, f"{NULL}: pk is null"),
    ("delete-key", "DeleteItem", {"Key": {"pk": None}}, f"{NULL}: pk is null"),
    ("update-key", "UpdateItem", {"Key": {"pk": None}}, f"{NULL}: pk is null"),
    ("batch-get-key", "BatchGetItem", {"@items": {"Keys": [{"pk": None}]}}, f"{NULL}: pk is null"),
    ("batch-get-second-key", "BatchGetItem", {"@items": {"Keys": [KEY, {"pk": None}]}}, f"{NULL}: pk is null"),
    ("batch-delete-key", "BatchWriteItem", {"@items": [{"DeleteRequest": {"Key": {"pk": None}}}]}, f"{NULL}: pk is null"),
    ("transact-delete-key", "TransactWriteItems", {"@transact": ("Delete", {"Key": {"pk": None}})}, f"{NULL}: pk is null"),
    ("transact-update-key", "TransactWriteItems", {"@transact": ("Update", {"Key": {"pk": None}, "UpdateExpression": "SET a = :v", "ExpressionAttributeValues": {":v": {"S": "x"}}})}, f"{NULL}: pk is null"),
    ("transact-check-key", "TransactWriteItems", {"@transact": ("ConditionCheck", {"Key": {"pk": None}, "ConditionExpression": "attribute_exists(pk)"})}, f"{NULL}: pk is null"),
    ("transact-get-key", "TransactGetItems", {"@transact": ("Get", {"Key": {"pk": None}})}, f"{NULL}: pk is null"),
    ("put-item-key", "PutItem", {"Item": {"pk": None}}, f"{NULL}: pk is null"),
    ("put-item-attr", "PutItem", {"Item": {"pk": {"S": "k1"}, "a": None}}, f"{NULL}: a is null"),
    ("put-item-hash-order", "PutItem", {"Item": {"pk": {"S": "k1"}, "a": None, "p": None}}, f"{NULL}: p is null"),
    ("put-item-null-a-beside-empty-set-b", "PutItem", {"Item": {"pk": {"S": "k1"}, "a": None, "b": {"SS": []}}}, f"{NULL}: a is null"),
    ("batch-put-key", "BatchWriteItem", {"@items": [{"PutRequest": {"Item": {"pk": None}}}]}, f"{NULL}: pk is null"),
    ("batch-put-attr", "BatchWriteItem", {"@items": [{"PutRequest": {"Item": {"pk": {"S": "k1"}, "a": None}}}]}, f"{NULL}: a is null"),
    ("transact-put-key", "TransactWriteItems", {"@transact": ("Put", {"Item": {"pk": None}})}, f"{NULL}: pk is null"),
    ("transact-put-attr", "TransactWriteItems", {"@transact": ("Put", {"Item": {"pk": {"S": "k1"}, "a": None}})}, f"{NULL}: a is null"),
    ("put-condition-value", "PutItem", {"Item": KEY, "ConditionExpression": "a = :v", "ExpressionAttributeValues": {":v": None}}, value_null(":v")),
    ("update-value", "UpdateItem", {"Key": KEY, "UpdateExpression": "SET a = :v", "ExpressionAttributeValues": {":v": None}}, value_null(":v")),
    ("delete-condition-value", "DeleteItem", {"Key": KEY, "ConditionExpression": "a = :v", "ExpressionAttributeValues": {":v": None}}, value_null(":v")),
    ("transact-check-value", "TransactWriteItems", {"@transact": ("ConditionCheck", {"Key": KEY, "ConditionExpression": "a = :v", "ExpressionAttributeValues": {":v": None}})}, value_null(":v")),
    ("update-values-null-b-beside-empty-a", "UpdateItem", {"Key": KEY, "UpdateExpression": "SET a = :a", "ExpressionAttributeValues": {":a": {}, ":b": None}}, value_null(":b")),
    ("update-values-empty-b-beside-null-a", "UpdateItem", {"Key": KEY, "UpdateExpression": "SET a = :a", "ExpressionAttributeValues": {":a": None, ":b": {}}}, "ExpressionAttributeValues contains invalid value: Supplied AttributeValue is empty, must contain exactly one of the supported datatypes for key :b"),
    ("query-start-key", "Query", {"KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": {"S": "x"}}, "ExclusiveStartKey": {"pk": None}}, start_key_null("pk")),
    ("scan-start-key", "Scan", {"ExclusiveStartKey": {"pk": None}}, start_key_null("pk")),
    ("scan-start-key-second", "Scan", {"ExclusiveStartKey": {"zz": None, "pk": {"S": "k"}}}, start_key_null("zz")),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def build(table: str, operation: str, body: dict) -> dict:
    """Put the table name where the operation reads it."""
    body = dict(body)
    items = body.pop("@items", None)
    transact = body.pop("@transact", None)
    if transact is not None:
        kind, member = transact
        return {"TransactItems": [{kind: {"TableName": table, **member}}]}
    if items is not None:
        return {"RequestItems": {table: items}}
    return {"TableName": table, **body}


@pytest.mark.parametrize("operation,body,message", [row[1:] for row in ROWS], ids=[row[0] for row in ROWS])
def test_null_member_is_a_validation_error(dynamodb_client, table, operation, body, message):
    status, answer = client_post(dynamodb_client, operation, build(table, operation, body))
    assert (status, answer.get("__type", "").split("#")[-1], answer.get("message")) == (
        400,
        "ValidationException",
        message,
    )


@pytest.mark.parametrize("body", [
    {"Key": {"pk": {"S": 1}, "b": None}},
    {"Key": {"b": None, "pk": {"S": 1}}},
])
def test_a_value_of_the_wrong_json_type_is_refused_ahead_of_a_null(dynamodb_client, table, body):
    status, answer = client_post(dynamodb_client, "GetItem", {"TableName": table, **body})
    assert (status, answer.get("__type", "").split("#")[-1]) == (400, "SerializationException")


def test_scan_index_forward_null_reads_as_forward(dynamodb_client, table):
    for number in ("1", "2"):
        dynamodb_client.put_item(TableName=table, Item={"pk": {"S": f"order-{number}"}})
    body = {
        "TableName": table,
        "KeyConditionExpression": "pk = :p",
        "ExpressionAttributeValues": {":p": {"S": "order-1"}},
        "ScanIndexForward": None,
    }
    status, answer = client_post(dynamodb_client, "Query", body)
    assert (status, answer["Count"]) == (200, 1)


def test_scan_index_forward_null_on_a_missing_table_is_not_found(dynamodb_client):
    body = {
        "TableName": "extenddb-absent-null-order",
        "KeyConditionExpression": "pk = :p",
        "ExpressionAttributeValues": {":p": {"S": "x"}},
        "ScanIndexForward": None,
    }
    status, answer = client_post(dynamodb_client, "Query", body)
    assert (status, answer.get("__type", "").split("#")[-1]) == (400, "ResourceNotFoundException")
