# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Where a JSON null member is refused beside other faults of the request.

Each row went to DynamoDB in us-east-1 on 2026-12-28 or 2026-12-31, twice, with
the same answer both times, on a table keyed on ``pk`` (S) HASH and ``sk`` (S) RANGE.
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
EMPTY_START_KEY = (
    "The provided starting key is invalid: Supplied AttributeValue is empty, "
    "must contain exactly one of the supported datatypes"
)
EMPTY_VALUE = "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
DUPLICATES = "One or more parameter values were invalid: Input collection [a, a] contains duplicates."
NUMBER = "The parameter cannot be converted to a numeric value: "
DIGITS = "Attempting to store more than 38 significant digits in a Number"
LIMIT_ZERO = (
    "1 validation error detected: Value '0' at 'limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
CONDITIONAL_OPERATOR = (
    "1 validation error detected: Value 'NOPE' at 'conditionalOperator' failed to satisfy "
    "constraint: Member must satisfy enum value set: [OR, AND]"
)
COMPARISON_OPERATOR = (
    "1 validation error detected: Value 'NOPE' at 'scanFilter.pk.member.comparisonOperator' "
    "failed to satisfy constraint: Member must satisfy enum value set: [IN, NULL, BETWEEN, LT, "
    "NOT_CONTAINS, EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]"
)
TOTAL_SEGMENTS = (
    "1 validation error detected: Value '0' at 'totalSegments' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
# The service quotes its own rendering of the whole map, so the rows check the start.
MAP_KEYS = "1 validation error detected: Value "
ABSENT = "extenddb-absent-null-member-order"
S = {"S": "k"}
KEY = {"pk": S, "sk": S}
NULL_VALUE = {":v": None}
NULL_ITEM = {"pk": S, "sk": None}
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
    # A walk names the first member in hash order that is null or refused: a value fault or a bad number counts.
    ("start-key-empty-value-ahead-of-null", "Scan", {"ExclusiveStartKey": {"a": {}, "b": None}}, "ValidationException", EMPTY_START_KEY),
    ("start-key-empty-range-value-ahead-of-null", "Scan", {"ExclusiveStartKey": {"sk": {}, "zz": None}}, "ValidationException", EMPTY_START_KEY),
    ("start-key-duplicates-ahead-of-null", "Scan", {"ExclusiveStartKey": {"z": {"SS": ["a", "a"]}, "k": None}}, "ValidationException", DUPLICATES),
    ("start-key-bad-number-ahead-of-null", "Query", {**ORDER, "ExclusiveStartKey": {"pk": S, "sk": {"N": "x"}, "zz": None}}, "ValidationException", NUMBER + "x"),
    ("item-bad-number-ahead-of-null", "PutItem", {"Item": {"k": None, "z": {"N": "bob"}}}, "ValidationException", NUMBER + "bob"),
    ("key-bad-number-ahead-of-null", "GetItem", {"Key": {"k": None, "z": {"N": "bob"}}}, "ValidationException", NUMBER + "bob"),
    ("item-long-number-ahead-of-null", "PutItem", {"Item": {"k": None, "z": {"N": "1" * 50}}}, "ValidationException", DIGITS),
    ("item-bad-number-in-list-ahead-of-null", "PutItem", {"Item": {"a": None, "zz": {"L": [{"N": "x"}]}}}, "ValidationException", NUMBER + "x"),
    ("item-bad-number-set-after-null", "PutItem", {"Item": {"zz": None, "a": {"NS": ["x"]}}}, "ValidationException", f"{NULL}: zz is null"),
    ("key-bad-number-after-null", "GetItem", {"Key": {"pk": {"N": "bob"}, "zz": None}}, "ValidationException", f"{NULL}: zz is null"),
    ("value-bad-number-ahead-of-null", "PutItem", {"Item": KEY, "ConditionExpression": "pk = :z AND pk = :k", "ExpressionAttributeValues": {":z": {"N": "bob"}, ":k": None}}, "ValidationException", f"ExpressionAttributeValues contains invalid value: {NUMBER}bob for key :z"),
    ("item-empty-value-ahead-of-null", "PutItem", {"Item": {**KEY, "a": {}, "b": None}}, "ValidationException", EMPTY_VALUE),
    ("key-empty-value-ahead-of-null", "GetItem", {"Key": {**KEY, "a": {}, "b": None}}, "ValidationException", EMPTY_VALUE),
    # A value of the wrong JSON type anywhere in the body is a shape fault ahead of a null.
    ("batch-write-wrong-type-after-null", "BatchWriteItem", {"RequestItems": {"@T": [{"PutRequest": {"Item": {"a": None}}}, {"PutRequest": {"Item": {"pk": {"S": 1}}}}]}}, "SerializationException", None),
    ("transact-write-wrong-type-after-null", "TransactWriteItems", {"TransactItems": [{"Put": {"TableName": "@T", "Item": {"a": None}}}, {"Put": {"TableName": "@T", "Item": {"pk": {"S": 1}}}}]}, "SerializationException", None),
    ("item-null-ahead-of-wrong-return-values", "PutItem", {"Item": {"a": None}, "ReturnValues": 5}, "SerializationException", None),
    ("key-null-ahead-of-wrong-table-name", "GetItem", {"Key": {"pk": None}, "TableName": 5}, "SerializationException", None),
    ("item-null-ahead-of-wrong-value-type", "PutItem", {"Item": {"pk": None}, "ExpressionAttributeValues": {":a": {"S": 1}}, "ConditionExpression": "pk = :a"}, "SerializationException", None),
    ("value-wrong-type-ahead-of-item-null", "PutItem", {"ExpressionAttributeValues": {":a": {"S": 1}}, "ConditionExpression": "pk = :a", "Item": {"pk": None}}, "SerializationException", None),
    ("start-key-null-ahead-of-wrong-limit", "Scan", {"ExclusiveStartKey": {"pk": None}, "Limit": "x"}, "SerializationException", None),
    ("value-null-beside-unpadded-b", "PutItem", {"Item": KEY, "ConditionExpression": "pk = :a AND pk = :b", "ExpressionAttributeValues": {":a": None, ":b": {"B": "YQ"}}}, "SerializationException", None),
    ("value-unpadded-b-beside-null", "PutItem", {"Item": KEY, "ConditionExpression": "pk = :a AND pk = :b", "ExpressionAttributeValues": {":b": {"B": "YQ"}, ":a": None}}, "SerializationException", None),
    # Between two members, the answer does not depend on the order they are written in.
    ("update-value-null-written-ahead-of-key-null", "UpdateItem", {"ExpressionAttributeValues": NULL_VALUE, "UpdateExpression": "SET a = :v", "Key": {"pk": None}}, "ValidationException", f"{NULL}: pk is null"),
    ("put-value-null-written-ahead-of-item-null", "PutItem", {"ExpressionAttributeValues": NULL_VALUE, "ConditionExpression": "pk = :v", "Item": {"pk": None}}, "ValidationException", f"{NULL}: pk is null"),
    ("put-empty-value-written-ahead-of-item-null", "PutItem", {"ExpressionAttributeValues": {":v": {}}, "ConditionExpression": "pk = :v", "Item": {"pk": None}}, "ValidationException", f"{NULL}: pk is null"),
    ("scan-value-null-ahead-of-start-key-null", "Scan", {"FilterExpression": "pk = :v", "ExpressionAttributeValues": NULL_VALUE, "ExclusiveStartKey": {"pk": None}}, "ValidationException", start_key("pk")),
    ("scan-start-key-null-ahead-of-value-null", "Scan", {"ExclusiveStartKey": {"pk": None}, "FilterExpression": "pk = :v", "ExpressionAttributeValues": NULL_VALUE}, "ValidationException", start_key("pk")),
    ("query-value-null-ahead-of-start-key-null", "Query", {"KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": NULL_VALUE, "ExclusiveStartKey": {"pk": None}}, "ValidationException", start_key("pk")),
    ("batch-get-empty-name-ahead-of-key-null", "BatchGetItem", {"RequestItems": {"@T": {"Keys": [{"pk": None}], "AttributesToGet": [""]}}}, "ValidationException", EMPTY_NAME),
    ("batch-get-null-name-written-ahead-of-key-null", "BatchGetItem", {"RequestItems": {"@T": {"AttributesToGet": [None], "Keys": [{"pk": None}]}}}, "ValidationException", EMPTY_NAME),
    ("batch-get-key-null", "BatchGetItem", {"RequestItems": {"@T": {"Keys": [{"pk": None}]}}}, "ValidationException", f"{NULL}: pk is null"),
    ("transact-put-both-nulls", "TransactWriteItems", {"TransactItems": [{"Put": {"TableName": "@T", "Item": NULL_ITEM, "ConditionExpression": "pk <> :v", "ExpressionAttributeValues": NULL_VALUE}}]}, "ValidationException", value(":v")),
    ("transact-put-both-nulls-values-first", "TransactWriteItems", {"TransactItems": [{"Put": {"TableName": "@T", "ConditionExpression": "pk <> :v", "ExpressionAttributeValues": NULL_VALUE, "Item": NULL_ITEM}}]}, "ValidationException", value(":v")),
    ("transact-update-both-nulls", "TransactWriteItems", {"TransactItems": [{"Update": {"TableName": "@T", "Key": NULL_ITEM, "UpdateExpression": "SET a = :v", "ExpressionAttributeValues": NULL_VALUE}}]}, "ValidationException", value(":v")),
    ("transact-delete-both-nulls", "TransactWriteItems", {"TransactItems": [{"Delete": {"TableName": "@T", "Key": NULL_ITEM, "ConditionExpression": "pk <> :v", "ExpressionAttributeValues": NULL_VALUE}}]}, "ValidationException", value(":v")),
    ("transact-condition-check-both-nulls", "TransactWriteItems", {"TransactItems": [{"ConditionCheck": {"TableName": "@T", "Key": NULL_ITEM, "ConditionExpression": "attribute_exists(pk)", "ExpressionAttributeValues": NULL_VALUE}}]}, "ValidationException", value(":v")),
    ("transact-first-member-item-null-ahead-of-second-value-null", "TransactWriteItems", {"TransactItems": [{"Put": {"TableName": "@T", "Item": NULL_ITEM}}, {"Put": {"TableName": "@T", "Item": KEY, "ConditionExpression": "pk <> :v", "ExpressionAttributeValues": NULL_VALUE}}]}, "ValidationException", f"{NULL}: sk is null"),
    ("transact-first-member-value-null-ahead-of-second-item-null", "TransactWriteItems", {"TransactItems": [{"Put": {"TableName": "@T", "Item": KEY, "ConditionExpression": "pk <> :v", "ExpressionAttributeValues": NULL_VALUE}}, {"Put": {"TableName": "@T", "Item": NULL_ITEM}}]}, "ValidationException", value(":v")),
    # A null AttributesToGet name makes a Scan read its other members in another form.
    ("scan-null-name-limit-zero", "Scan", {"AttributesToGet": [None], "Limit": 0}, "ValidationException", LIMIT_ZERO),
    ("scan-null-name-conditional-operator", "Scan", {"AttributesToGet": [None], "ConditionalOperator": "NOPE", "ScanFilter": KEY_CONDITIONS}, "ValidationException", CONDITIONAL_OPERATOR),
    ("scan-null-name-comparison-operator", "Scan", {"AttributesToGet": [None], "ScanFilter": {"pk": {"ComparisonOperator": "NOPE", "AttributeValueList": [S]}}}, "ValidationException", COMPARISON_OPERATOR),
    ("scan-null-name-total-segments-zero", "Scan", {"AttributesToGet": [None], "TotalSegments": 0}, "ValidationException", TOTAL_SEGMENTS),
    ("scan-null-name-segment", "Scan", {"AttributesToGet": [None], "TotalSegments": 2, "Segment": 5}, "ValidationException", EMPTY_NAME),
    ("query-null-name-limit-zero", "Query", {"KeyConditions": KEY_CONDITIONS, "AttributesToGet": [None], "Limit": 0}, "ValidationException", LIMIT_ZERO),
    # An empty name comes ahead of an unused ExpressionAttributeNames, and a Scan's `Select`.
    ("get-empty-name-ahead-of-unused-names", "GetItem", {"Key": KEY, "AttributesToGet": [""], "ExpressionAttributeNames": {"#a": "a"}}, "ValidationException", EMPTY_NAME),
    ("scan-empty-name-ahead-of-select", "Scan", {"AttributesToGet": [""], "Select": "NOPE"}, "ValidationException", EMPTY_NAME),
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
