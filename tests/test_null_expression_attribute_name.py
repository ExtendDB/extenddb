# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A JSON null as an ExpressionAttributeNames value. The service reads it as
an empty name and checks a map that holds one later than other maps: after
"can only be specified when using expressions", the parameter mix and the
ExpressionAttributeValues checks, and, in a transaction, only for a member
with an expression. Every row below was measured against the service on
2026-12-29, two sends each, with the same answer both times. boto3 refuses a
null name, so the bodies go out as written.

Dual-target: runs against the service and against extenddb with the same
assertions.

Run:
  EXTENDDB_TEST_ENDPOINT=https://localhost:18443 \\
  EXTENDDB_ADMIN_USER=admin EXTENDDB_ADMIN_PASSWORD=<password> \\
  pytest tests/test_null_expression_attribute_name.py -v
"""

from __future__ import annotations

import uuid

import pytest

from conftest import scoped_table
from raw_signed_request import client_post

KEY = {"pk": {"S": "x"}, "sk": {"N": "1"}}
EMPTY = "ExpressionAttributeNames contains invalid value: Empty attribute name for key "
EMPTY_A = EMPTY + "#a"
BAD_KEY = 'ExpressionAttributeNames contains invalid key: Syntax error; key: "b"'
ONLY = "ExpressionAttributeNames can only be specified when using expressions"
BOB = ("ExpressionAttributeValues contains invalid value: The parameter cannot be converted "
       "to a numeric value: bob for key :v")
NULL_A = {"#a": None}
NULL_B = {"#a": None, "b": "x"}
VALIDATION = "ValidationException"
SERIALIZATION = "SerializationException"
SCHEMA = {
    "attribute_definitions": [
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "sk", "AttributeType": "N"},
    ],
    "key_schema": [
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "RANGE"},
    ],
}


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client, **SCHEMA) as name:
        yield name


def java_bucket(name: str) -> int:
    """The bucket of `name` in a Java HashMap of 16 buckets."""
    h = 0
    for unit in name.encode("utf-16-be").hex(" ", 2).split():
        h = (31 * h + int(unit, 16)) & 0xFFFFFFFF
    return (h ^ (h >> 16)) & 15


@pytest.fixture(scope="module")
def table_pair(dynamodb_client):
    """Two tables; the second one sits in a lower bucket of a 16 bucket Java
    HashMap than the first, so the service checks its names map first."""
    while True:
        first, second = (f"extenddb-test-{uuid.uuid4().hex[:12]}" for _ in range(2))
        if java_bucket(second) < java_bucket(first):
            break
    with scoped_table(dynamodb_client, TableName=first, **SCHEMA), \
            scoped_table(dynamodb_client, TableName=second, **SCHEMA):
        yield first, second


def rows(t: str) -> list[tuple[str, str, dict, str, str | None]]:
    """(row name, operation, body, error type, message). A message ending in
    "..." is a prefix."""
    get = {"TableName": t, "Key": KEY, "ProjectionExpression": "#a", "ExpressionAttributeNames": NULL_A}
    update = {"TableName": t, "Key": KEY, "UpdateExpression": "SET #a = :v",
              "ExpressionAttributeNames": NULL_A, "ExpressionAttributeValues": {":v": {"S": "y"}}}
    put = {"TableName": t, "Item": KEY, "ConditionExpression": "attribute_not_exists(#a)",
           "ExpressionAttributeNames": NULL_A}
    check = {"TableName": t, "Key": KEY, "ConditionExpression": "attribute_exists(#a)",
             "ExpressionAttributeNames": NULL_A}
    bob = {":v": {"N": "bob"}}

    def get_with(names: dict, projection: str = "#a") -> dict:
        return {**get, "ProjectionExpression": projection, "ExpressionAttributeNames": names}

    def no_expression(body: dict, *members: str) -> dict:
        return {k: v for k, v in body.items() if k not in members}

    return [
        ("GetItem", "GetItem", get, VALIDATION, EMPTY_A),
        ("UpdateItem", "UpdateItem", update, VALIDATION, EMPTY_A),
        ("DeleteItem", "DeleteItem", {**check, "TableName": t}, VALIDATION, EMPTY_A),
        ("PutItem", "PutItem", put, VALIDATION, EMPTY_A),
        ("BatchGetItem", "BatchGetItem",
         {"RequestItems": {t: {"Keys": [KEY], "ProjectionExpression": "#a",
                               "ExpressionAttributeNames": NULL_A}}}, VALIDATION, EMPTY_A),
        ("TransactGetItems", "TransactGetItems",
         {"TransactItems": [{"Get": get}]}, VALIDATION, EMPTY_A),
        ("TransactGetItems second item", "TransactGetItems",
         {"TransactItems": [{"Get": {"TableName": t, "Key": KEY, "ProjectionExpression": "pk"}},
                            {"Get": {**get, "Key": {"pk": {"S": "x"}, "sk": {"N": "2"}}}}]},
         VALIDATION, EMPTY_A),
        ("TransactWriteItems Put", "TransactWriteItems",
         {"TransactItems": [{"Put": put}]}, VALIDATION, EMPTY_A),
        ("TransactWriteItems Update", "TransactWriteItems",
         {"TransactItems": [{"Update": update}]}, VALIDATION, EMPTY_A),
        ("TransactWriteItems Delete", "TransactWriteItems",
         {"TransactItems": [{"Delete": check}]}, VALIDATION, EMPTY_A),
        ("TransactWriteItems ConditionCheck", "TransactWriteItems",
         {"TransactItems": [{"ConditionCheck": check}]}, VALIDATION, EMPTY_A),
        ("TransactWriteItems first member first", "TransactWriteItems",
         {"TransactItems": [{"ConditionCheck": check},
                            {"ConditionCheck": {**check, "Key": {"pk": {"S": "y"}, "sk": {"N": "1"}},
                                                "ConditionExpression": "attribute_exists(#b)",
                                                "ExpressionAttributeNames": {"#b": ""}}}]},
         VALIDATION, EMPTY_A),
        ("TransactGetItems first member first", "TransactGetItems",
         {"TransactItems": [{"Get": get},
                            {"Get": {**get, "Key": {"pk": {"S": "y"}, "sk": {"N": "1"}},
                                     "ProjectionExpression": "#b", "ExpressionAttributeNames": {"#b": ""}}}]},
         VALIDATION, EMPTY_A),
        ("TransactWriteItems earlier syntax error", "TransactWriteItems",
         {"TransactItems": [{"Update": {"TableName": t, "Key": {"pk": {"S": "x"}, "sk": {"N": "2"}},
                                        "UpdateExpression": "SET"}},
                            {"ConditionCheck": check}]},
         VALIDATION, 'Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "SET"'),
        ("Scan", "Scan",
         {"TableName": t, "FilterExpression": "#a = :v", "ExpressionAttributeNames": NULL_A,
          "ExpressionAttributeValues": {":v": {"S": "y"}}}, VALIDATION, EMPTY_A),
        ("Query", "Query",
         {"TableName": t, "KeyConditionExpression": "pk = :v", "ProjectionExpression": "#a",
          "ExpressionAttributeNames": NULL_A, "ExpressionAttributeValues": {":v": {"S": "y"}}},
         VALIDATION, EMPTY_A),
        # Checks the service makes ahead of a null name.
        ("GetItem without expression", "GetItem",
         no_expression(get, "ProjectionExpression"), VALIDATION, ONLY),
        ("GetItem bad key without expression", "GetItem",
         no_expression(get_with(NULL_B), "ProjectionExpression"), VALIDATION, ONLY),
        ("PutItem without expression", "PutItem",
         no_expression(put, "ConditionExpression"), VALIDATION, ONLY),
        ("UpdateItem with AttributeUpdates", "UpdateItem",
         {**no_expression(update, "UpdateExpression", "ExpressionAttributeValues"),
          "AttributeUpdates": {"b": {"Action": "PUT", "Value": {"S": "1"}}}}, VALIDATION, ONLY),
        ("UpdateItem bad key with AttributeUpdates", "UpdateItem",
         {**no_expression(update, "UpdateExpression", "ExpressionAttributeValues"),
          "ExpressionAttributeNames": NULL_B,
          "AttributeUpdates": {"b": {"Action": "PUT", "Value": {"S": "1"}}}}, VALIDATION, ONLY),
        ("PutItem bad key without expression", "PutItem",
         {**no_expression(put, "ConditionExpression"), "ExpressionAttributeNames": NULL_B},
         VALIDATION, ONLY),
        ("DeleteItem without expression", "DeleteItem",
         no_expression(check, "ConditionExpression"), VALIDATION, ONLY),
        ("BatchGetItem without expression", "BatchGetItem",
         {"RequestItems": {t: {"Keys": [KEY], "ExpressionAttributeNames": NULL_A}}}, VALIDATION, ONLY),
        ("Scan without expression", "Scan",
         {"TableName": t, "ExpressionAttributeNames": NULL_A}, VALIDATION, ONLY),
        ("GetItem parameter mix", "GetItem", {**get, "AttributesToGet": ["b"]}, VALIDATION,
         "Can not use both expression and non-expression parameters in the same request: "
         "Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}"),
        ("Scan Segment without TotalSegments", "Scan",
         {"TableName": t, "ProjectionExpression": "pk", "Segment": 0,
          "ExpressionAttributeNames": {"#a": None, "b": "x"}}, VALIDATION,
         "The TotalSegments parameter is required but was not present in the request when Segment parameter is present"),
        ("Scan TotalSegments without Segment", "Scan",
         {"TableName": t, "FilterExpression": "#a = :v", "TotalSegments": 2,
          "ExpressionAttributeNames": NULL_A, "ExpressionAttributeValues": bob}, VALIDATION,
         "The Segment parameter is required but was not present in the request when parameter TotalSegments is present"),
        ("Scan invalid Select", "Scan", {"TableName": t, "Select": "BAD", "ExpressionAttributeNames": NULL_A},
         VALIDATION, "1 validation error detected: Value 'BAD' at 'select' failed to satisfy constraint..."),
        ("Scan bad number", "Scan",
         {"TableName": t, "FilterExpression": "#a = :v", "ExpressionAttributeNames": NULL_A,
          "ExpressionAttributeValues": bob}, VALIDATION, BOB),
        ("UpdateItem bad number", "UpdateItem", {**update, "ExpressionAttributeValues": bob}, VALIDATION, BOB),
        ("UpdateItem empty values", "UpdateItem", {**update, "ExpressionAttributeValues": {}},
         VALIDATION, "ExpressionAttributeValues must not be empty"),
        # A malformed key beside a null comes ahead of the values.
        ("UpdateItem bad key and bad number", "UpdateItem",
         {**update, "ExpressionAttributeNames": NULL_B, "ExpressionAttributeValues": bob},
         VALIDATION, BAD_KEY),
        ("PutItem bad key and bad number", "PutItem",
         {**put, "ConditionExpression": "#a = :v", "ExpressionAttributeNames": NULL_B,
          "ExpressionAttributeValues": bob}, VALIDATION, BAD_KEY),
        ("Scan bad key and bad number", "Scan",
         {"TableName": t, "FilterExpression": "#a = :v", "ExpressionAttributeNames": NULL_B,
          "ExpressionAttributeValues": bob}, VALIDATION, BAD_KEY),
        ("TransactWriteItems bad key and bad number", "TransactWriteItems",
         {"TransactItems": [{"Update": {**update, "ExpressionAttributeNames": NULL_B,
                                        "ExpressionAttributeValues": bob}}]}, VALIDATION, BAD_KEY),
        # A member of the wrong JSON type anywhere in the body comes first.
        ("GetItem string ConsistentRead after", "GetItem", {**get, "ConsistentRead": "x"},
         SERIALIZATION, None),
        ("GetItem key of the wrong type after", "GetItem",
         {"TableName": t, "ProjectionExpression": "#a", "ExpressionAttributeNames": NULL_A,
          "Key": {"pk": {"S": 5}}}, SERIALIZATION, None),
        ("UpdateItem value of the wrong type", "UpdateItem",
         {**update, "ExpressionAttributeValues": {":v": {"S": 5}}}, SERIALIZATION, None),
        # The map itself.
        ("name not used", "GetItem", get_with(NULL_A, "sk"), VALIDATION, EMPTY_A),
        ("two nulls", "GetItem", get_with({"#a": None, "#b": None}, "#a, #b"), VALIDATION, EMPTY_A),
        ("null then empty", "GetItem", get_with({"#a": None, "#b": ""}), VALIDATION, EMPTY_A),
        ("empty then null", "GetItem", get_with({"#a": "", "#b": None}), VALIDATION, EMPTY_A),
        ("four names", "GetItem",
         get_with({"#p": None, "#q": "", "#r": None, "#s": ""}, "#p"), VALIDATION, EMPTY + "#s"),
        ("four names, other kinds", "GetItem",
         get_with({"#p": "", "#q": None, "#r": "", "#s": None}, "#p"), VALIDATION, EMPTY + "#s"),
        ("thirteen names", "GetItem",
         get_with({f"#n{i:02}": None if i in (3, 7, 11) else "" if i == 9 else "x" for i in range(13)}),
         VALIDATION, EMPTY + "#n07"),
        ("bad key beside null", "GetItem", get_with(NULL_B), VALIDATION, BAD_KEY),
        ("bad key beside empty and null", "GetItem",
         get_with({"#a": "", "#c": None, "b": "x"}), VALIDATION, BAD_KEY),
        ("bad key beside empty then null", "GetItem",
         get_with({"#a": "", "#b": None, "b": "x"}), VALIDATION, BAD_KEY),
        ("bad key beside empty", "GetItem", get_with({"#a": "", "b": "x"}), VALIDATION, EMPTY_A),
        ("key with a space", "GetItem", get_with({" #a": None}, "pk"), VALIDATION, EMPTY + " #a"),
        ("key with a tab", "GetItem", get_with({"#a\t": "x", "#c": None}, "pk"), VALIDATION, EMPTY + "#c"),
        ("key with a vertical tab", "GetItem", get_with({"#a\u000b": None}, "pk"), VALIDATION,
         'ExpressionAttributeNames contains invalid key: Syntax error; key: "#a\u000b"'),
        ("empty key", "GetItem", get_with({"#a": "", "": "x", "#c": None}), VALIDATION,
         "ExpressionAttributeNames contains invalid key: The expression attribute map contains an empty key;"),
        # The service's text is "NUMBER_VALUE cannot be converted to String";
        # extenddb sends serde_json's text for a member of the wrong JSON type (#1012).
        ("number beside null", "GetItem", get_with({"#a": None, "#b": 5}), SERIALIZATION, None),
    ]


@pytest.mark.parametrize("row", [r[0] for r in rows("t")])
def test_a_null_name_is_checked_where_the_service_checks_it(dynamodb_client, table, row):
    name, op, body, error, message = next(r for r in rows(table) if r[0] == row)
    status, got = client_post(dynamodb_client, op, body)
    assert status == 400, (name, got)
    assert got["__type"].rsplit("#", 1)[-1] == error, (name, got)
    text = got.get("message") or got.get("Message")
    if message is not None and message.endswith("..."):
        assert text.startswith(message[:-3]), (name, got)
    elif message is not None:
        assert text == message, (name, got)


def test_a_transaction_member_without_expression_does_not_read_a_null_name(dynamodb_client, table):
    key = {"pk": {"S": "null-name-member"}, "sk": {"N": "1"}}
    status, got = client_post(dynamodb_client, "TransactWriteItems", {
        "TransactItems": [{"Put": {"TableName": table, "Item": key, "ExpressionAttributeNames": NULL_B}}]})
    assert (status, got) == (200, {}), got
    status, got = client_post(dynamodb_client, "TransactGetItems", {
        "TransactItems": [{"Get": {"TableName": table, "Key": key, "ExpressionAttributeNames": NULL_A}}]})
    assert (status, got) == (200, {"Responses": [{"Item": key}]}), got
    status, got = client_post(dynamodb_client, "TransactWriteItems", {
        "TransactItems": [{"Delete": {"TableName": table, "Key": key, "ExpressionAttributeNames": NULL_A}}]})
    assert (status, got) == (200, {}), got


def test_batch_get_checks_null_names_in_the_service_table_order(dynamodb_client, table_pair):
    first, second = table_pair
    status, got = client_post(dynamodb_client, "BatchGetItem", {"RequestItems": {
        first: {"Keys": [KEY], "ProjectionExpression": "#a", "ExpressionAttributeNames": NULL_A},
        second: {"Keys": [KEY], "ProjectionExpression": "#b", "ExpressionAttributeNames": {"#b": None}},
    }})
    assert status == 400, got
    assert got["message"] == EMPTY + "#b", got
    status, got = client_post(dynamodb_client, "BatchGetItem", {"RequestItems": {
        first: {"Keys": [KEY], "ProjectionExpression": "pk", "ExpressionAttributeNames": {"b": "x"}},
        second: {"Keys": [KEY], "ProjectionExpression": "#b", "ExpressionAttributeNames": {"#b": None}},
    }})
    assert status == 400, got
    assert got["message"] == EMPTY + "#b", got
