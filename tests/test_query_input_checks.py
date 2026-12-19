# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""How Query reads Limit, an empty AttributesToGet, a deep ExpressionAttributeValues
value and the numbers of an ExclusiveStartKey, as Amazon DynamoDB answered in
us-east-1 on 2026-12-18, each request twice.
The SDK cannot send a fractional Limit or a malformed number, so the bodies go
out as raw signed JSON. GetItem and BatchGetItem carry the empty
AttributesToGet rows.
"""

from __future__ import annotations

import uuid

import pytest

from conftest import wait_for_active
import json

from raw_signed_request import client_post

MIN_ONE = "Member must have value greater than or equal to 1"
ATG_SHORT = "Member must have length greater than or equal to 1"
NESTING = (
    "Nesting Levels have exceeded supported limits: "
    "Attributes in the item have nested levels beyond supported limit"
)
SELECT_BAD = (
    "Value 'NOPE' at 'select' failed to satisfy constraint: Member must satisfy "
    "enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]"
)


def raw_post(client, operation: str, body: bytes) -> tuple[int, dict]:
    """POST the bytes as written, signed with `client`'s credentials."""
    from botocore.awsrequest import AWSRequest

    req = AWSRequest(method="POST", url=client.meta.endpoint_url, data=body,
                     headers={"Content-Type": "application/x-amz-json-1.0",
                              "X-Amz-Target": f"DynamoDB_20120810.{operation}"})
    client._request_signer.sign(operation, req)
    resp = client._endpoint.http_session.send(req.prepare())
    return resp.status_code, json.loads(resp.content.decode("utf-8", "replace") or "{}")


def one(clause: str) -> str:
    return f"1 validation error detected: {clause}"


def nested(levels: int, kind: str = "L") -> dict:
    value = {"N": "1"}
    for _ in range(levels):
        value = {"L": [value]} if kind == "L" else {"M": {"k": value}}
    return value


@pytest.fixture(scope="module")
def table(dynamodb_client):
    name = f"query-input-checks-{uuid.uuid4().hex[:8]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "tag", "AttributeType": "S"},
            {"AttributeName": "rank", "AttributeType": "N"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        LocalSecondaryIndexes=[{
            "IndexName": "ByRank",
            "KeySchema": [
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "rank", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
        GlobalSecondaryIndexes=[{
            "IndexName": "ByTag",
            "KeySchema": [
                {"AttributeName": "tag", "KeyType": "HASH"},
                {"AttributeName": "rank", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
    )
    wait_for_active(dynamodb_client, name)
    for sk, n in (("s1", 1), ("s2", 2)):
        dynamodb_client.put_item(TableName=name, Item={
            "pk": {"S": "p0"}, "sk": {"S": sk}, "a": {"N": str(n)},
            "tag": {"S": "t"}, "rank": {"N": str(n)},
        })
    yield name
    dynamodb_client.delete_table(TableName=name)


def query(client, table: str, **extra) -> tuple[int, dict]:
    body = {
        "TableName": table,
        "KeyConditionExpression": "pk = :p",
        "ExpressionAttributeValues": {":p": {"S": "p0"}},
    }
    values = extra.pop("values", {})
    body["ExpressionAttributeValues"].update(values)
    body.update(extra)
    return client_post(client, "Query", body)


def refused(answer: tuple[int, dict], message: str) -> None:
    status, body = answer
    assert status == 400, body
    assert body["__type"].endswith("#ValidationException"), body
    assert body["message"] == message, body


@pytest.mark.parametrize("limit, read", [(0.0, 0), (0.9, 0), (-0.5, 0), (1e-5, 0)])
def test_fractional_limit_below_one_names_the_truncated_value(dynamodb_client, table, limit, read):
    refused(
        query(dynamodb_client, table, Limit=limit),
        one(f"Value '{read}' at 'limit' failed to satisfy constraint: {MIN_ONE}"),
    )


@pytest.mark.parametrize("limit", [-2147483649, -2147483649.5, -1e10])
def test_limit_beyond_int32_is_saturated(dynamodb_client, table, limit):
    refused(
        query(dynamodb_client, table, Limit=limit),
        one(f"Value '-2147483648' at 'limit' failed to satisfy constraint: {MIN_ONE}"),
    )


@pytest.mark.parametrize("limit", [0, -1, -2147483648])
def test_integer_limit_below_one_keeps_the_handler_text(dynamodb_client, table, limit):
    refused(
        query(dynamodb_client, table, Limit=limit),
        one(f"Value at 'Limit' failed to satisfy constraint: {MIN_ONE}"),
    )


@pytest.mark.parametrize("limit, count", [(1.5, 1), (2.0, 2), (3.7, 2), (1e10, 2), (2147483648, 2)])
def test_fractional_limit_reads_as_its_integer_part(dynamodb_client, table, limit, count):
    status, body = query(dynamodb_client, table, Limit=limit)
    assert status == 200, body
    assert body["Count"] == count


def test_fractional_limit_reports_the_enums_with_it(dynamodb_client, table):
    refused(
        query(dynamodb_client, table, Limit=0.5, Select="NOPE", ReturnConsumedCapacity="NOPE",
              ConditionalOperator="NOPE", IndexName="x"),
        "5 validation errors detected: "
        f"{SELECT_BAD}; "
        "Value 'x' at 'indexName' failed to satisfy constraint: Member must have length "
        "greater than or equal to 3; "
        "Value 'NOPE' at 'returnConsumedCapacity' failed to satisfy constraint: Member must "
        "satisfy enum value set: [INDEXES, TOTAL, NONE]; "
        "Value 'NOPE' at 'conditionalOperator' failed to satisfy constraint: Member must "
        "satisfy enum value set: [OR, AND]; "
        f"Value '0' at 'limit' failed to satisfy constraint: {MIN_ONE}",
    )


def test_fractional_limit_with_an_empty_attributes_to_get_reports_both(dynamodb_client, table):
    status, body = query(dynamodb_client, table, Limit=0.5, AttributesToGet=[])
    assert status == 400, body
    clauses = {
        f"Value '0' at 'limit' failed to satisfy constraint: {MIN_ONE}",
        f"Value '[]' at 'attributesToGet' failed to satisfy constraint: {ATG_SHORT}",
    }
    # The service lists these two in either order.
    assert body["message"] in {
        f"2 validation errors detected: {a}; {b}" for a in clauses for b in clauses if a != b
    }, body


def test_integer_limit_reports_no_enum(dynamodb_client, table):
    refused(
        query(dynamodb_client, table, Limit=0, Select="NOPE", AttributesToGet=[], IndexName="x"),
        "3 validation errors detected: "
        f"Value at 'AttributesToGet' failed to satisfy constraint: {ATG_SHORT}; "
        "Value at 'IndexName' failed to satisfy constraint: Member must have length "
        "greater than or equal to 3; "
        f"Value at 'Limit' failed to satisfy constraint: {MIN_ONE}",
    )


def test_a_value_fault_beside_a_fractional_limit_names_its_key(dynamodb_client, table):
    refused(
        query(dynamodb_client, table, Limit=1.5, values={":x": {"N": "bob"}}),
        "ExpressionAttributeValues contains invalid value: The parameter cannot be "
        "converted to a numeric value: bob for key :x",
    )
    refused(
        query(dynamodb_client, table, Limit=1.5, values={":z": nested(33)}),
        "ExpressionAttributeValues contains invalid value: " + NESTING + " for key :z",
    )


@pytest.mark.parametrize("limit, read", [
    (b"0.99999999999999999999", 0),
    (b"-0.99999999999999999999", 0),
])
def test_a_long_decimal_limit_keeps_only_its_whole_part(dynamodb_client, table, limit, read):
    body = (b'{"TableName":"' + table.encode() + b'","Limit":' + limit +
            b',"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"p0"}}}')
    status, answer = raw_post(dynamodb_client, "Query", body)
    assert status == 400, answer
    assert answer["message"] == one(
        f"Value '{read}' at 'limit' failed to satisfy constraint: {MIN_ONE}")


def test_a_long_decimal_limit_reads_one_item(dynamodb_client, table):
    body = (b'{"TableName":"' + table.encode() + b'","Limit":1.99999999999999999999,'
            b'"KeyConditionExpression":"pk = :p","ExpressionAttributeValues":{":p":{"S":"p0"}}}')
    status, answer = raw_post(dynamodb_client, "Query", body)
    assert status == 200, answer
    assert answer["Count"] == 1


@pytest.mark.parametrize("extra", [
    {},
    {"ProjectionExpression": "a"},
    {"FilterExpression": "a > :z", "values": {":z": {"N": "0"}}},
    {"Select": "NOPE"},
    {"ReturnConsumedCapacity": "NOPE"},
    {"values": {":u": {"S": "x"}}},
    {"KeyConditionExpression": "sk = :p"},
    {"IndexName": "ByTag", "KeyConditionExpression": "tag = :p", "values": {":p": {"S": "t"}}},
])
def test_empty_attributes_to_get_comes_before_the_other_checks(dynamodb_client, table, extra):
    refused(
        query(dynamodb_client, table, AttributesToGet=[], **extra),
        one(f"Value at 'AttributesToGet' failed to satisfy constraint: {ATG_SHORT}"),
    )


def test_empty_attributes_to_get_comes_before_the_table_lookup(dynamodb_client, table):
    refused(
        query(dynamodb_client, table + "-missing", AttributesToGet=[]),
        one(f"Value at 'AttributesToGet' failed to satisfy constraint: {ATG_SHORT}"),
    )


def test_get_item_refuses_an_empty_attributes_to_get(dynamodb_client, table):
    key = {"pk": {"S": "p0"}, "sk": {"S": "s1"}}
    for extra in ({}, {"ProjectionExpression": "a"}):
        refused(
            client_post(dynamodb_client, "GetItem",
                        {"TableName": table, "Key": key, "AttributesToGet": [], **extra}),
            one(f"Value at 'AttributesToGet' failed to satisfy constraint: {ATG_SHORT}"),
        )


def test_get_item_empty_attributes_to_get_comes_before_the_deserializer(dynamodb_client, table):
    key = {"pk": {"S": "p0"}, "sk": {"S": "s1"}}
    for extra in ({"ReturnConsumedCapacity": "NOPE"}, {"TableName": table + "-missing"}):
        refused(
            client_post(dynamodb_client, "GetItem",
                        {"TableName": table, "Key": key, "AttributesToGet": [], **extra}),
            one(f"Value at 'AttributesToGet' failed to satisfy constraint: {ATG_SHORT}"),
        )


def test_batch_get_item_joins_every_table_and_the_key_clauses(dynamodb_client, table):
    path = "Value at 'RequestItems.{}.member.{}' failed to satisfy constraint: {}"
    keys = [{"pk": {"S": "p0"}, "sk": {"S": "s1"}}]
    status, body = client_post(dynamodb_client, "BatchGetItem", {"RequestItems": {
        table: {"Keys": keys, "AttributesToGet": []},
        table + "-b": {"Keys": keys, "AttributesToGet": []},
    }, "ReturnConsumedCapacity": "NOPE"})
    assert status == 400, body
    # The service lists the tables in either order.
    first = path.format(table, "AttributesToGet", ATG_SHORT)
    second = path.format(table + "-b", "AttributesToGet", ATG_SHORT)
    assert body["message"] in {
        f"2 validation errors detected: {first}; {second}",
        f"2 validation errors detected: {second}; {first}",
    }, body
    refused(
        client_post(dynamodb_client, "BatchGetItem", {"RequestItems": {
            table: {"Keys": [], "AttributesToGet": []}}}),
        "2 validation errors detected: "
        + path.format(table, "AttributesToGet", ATG_SHORT) + "; "
        + path.format(table, "Keys", "Member must have length greater than or equal to 1"),
    )


def test_batch_get_item_names_the_table_in_the_path(dynamodb_client, table):
    request = {"Keys": [{"pk": {"S": "p0"}, "sk": {"S": "s1"}}], "AttributesToGet": []}
    refused(
        client_post(dynamodb_client, "BatchGetItem", {"RequestItems": {table: request}}),
        one(
            f"Value at 'RequestItems.{table}.member.AttributesToGet' failed to "
            f"satisfy constraint: {ATG_SHORT}"
        ),
    )


@pytest.mark.parametrize("kind", ["L", "M"])
def test_value_nested_33_levels_is_refused_even_if_unused(dynamodb_client, table, kind):
    refused(query(dynamodb_client, table, values={":d": nested(33, kind)}), NESTING)


@pytest.mark.parametrize("kind", ["L", "M"])
def test_value_nested_32_levels_reaches_the_unused_check(dynamodb_client, table, kind):
    refused(
        query(dynamodb_client, table, values={":d": nested(32, kind)}),
        "Value provided in ExpressionAttributeValues unused in expressions: keys: {:d}",
    )


@pytest.mark.parametrize("extra", [
    {"FilterExpression": "a ="},
    {"KeyConditionExpression": "pk ="},
    {"Select": "NOPE"},
    {"ProjectionExpression": "a,"},
])
def test_nesting_comes_before_the_expression_checks(dynamodb_client, table, extra):
    refused(query(dynamodb_client, table, values={":d": nested(33)}, **extra), NESTING)


def test_nesting_after_empty_attributes_to_get(dynamodb_client, table):
    refused(
        query(dynamodb_client, table, AttributesToGet=[], values={":d": nested(33)}),
        one(f"Value at 'AttributesToGet' failed to satisfy constraint: {ATG_SHORT}"),
    )


NOT_A_NUMBER = "The parameter cannot be converted to a numeric value: "
OVERFLOW = "Number overflow. Attempting to store a number with magnitude larger than supported range"
UNDERFLOW = "Number underflow. Attempting to store a number with magnitude smaller than supported range"
DIGITS = "Attempting to store more than 38 significant digits in a Number"


def start_key(client, table: str, key: dict, **extra) -> tuple[int, dict]:
    return query(client, table, ExclusiveStartKey=key, **extra)


@pytest.mark.parametrize("text, message", [
    ("bob", NOT_A_NUMBER + "bob"),
    ("", NOT_A_NUMBER),
    ("1.2.3", NOT_A_NUMBER + "1.2.3"),
    ("1e", NOT_A_NUMBER + "1e"),
    (" 1", NOT_A_NUMBER + " 1"),
    ("1e126", OVERFLOW),
    ("-1e126", OVERFLOW),
    ("1e-131", UNDERFLOW),
    ("9" * 39, DIGITS),
])
def test_malformed_number_in_a_string_key_start_key(dynamodb_client, table, text, message):
    refused(start_key(dynamodb_client, table, {"pk": {"S": "p0"}, "sk": {"N": text}}), message)


def test_malformed_number_in_a_value_that_is_not_a_key(dynamodb_client, table):
    refused(
        start_key(dynamodb_client, table, {"pk": {"S": "p0"}, "sk": {"S": "s1"}, "zz": {"NS": ["bob"]}}),
        NOT_A_NUMBER + "bob",
    )


def test_malformed_number_in_an_index_key(dynamodb_client, table):
    refused(
        query(dynamodb_client, table, IndexName="ByTag", KeyConditionExpression="tag = :p",
              values={":p": {"S": "t"}},
              ExclusiveStartKey={"tag": {"S": "t"}, "rank": {"N": "nope"},
                                 "pk": {"S": "p0"}, "sk": {"S": "s1"}}),
        NOT_A_NUMBER + "nope",
    )


def test_malformed_number_in_a_local_index_key(dynamodb_client, table):
    refused(
        query(dynamodb_client, table, IndexName="ByRank",
              ExclusiveStartKey={"pk": {"S": "p0"}, "rank": {"N": "1.2.3"}, "sk": {"S": "s1"}}),
        NOT_A_NUMBER + "1.2.3",
    )


def test_a_number_fault_comes_ahead_of_other_faults_in_the_start_key(dynamodb_client, table):
    for key in (
        {"pk": {"S": "p0"}, "sk": {"S": "s1"}, "x": {"N": "bob"}, "y": {"NULL": False}},
        {"pk": {"S": "p0"}, "sk": {"S": "s1"}, "x": {"N": "bob", "S": "a"}},
        {"pk": {"S": "p0"}, "sk": {"S": "s1"}, "x": {"M": {"n": {"N": "bob"}}}},
        {"pk": {"S": "p0"}, "sk": {"S": "s1"}, "x": {"L": [{"N": "bob"}]}},
    ):
        refused(start_key(dynamodb_client, table, key), NOT_A_NUMBER + "bob")


def test_start_key_number_comes_after_the_expression_checks_and_before_the_table(dynamodb_client, table):
    key = {"pk": {"S": "p0"}, "sk": {"N": "bob"}}
    refused(start_key(dynamodb_client, table, key, FilterExpression="a >"),
            'Invalid FilterExpression: Syntax error; token: "<EOF>", near: ">"')
    refused(start_key(dynamodb_client, table, key, values={":u": {"S": "x"}}),
            "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}")
    refused(start_key(dynamodb_client, table, key, Select="NOPE"), one(SELECT_BAD))
    refused(start_key(dynamodb_client, table + "-missing", key), NOT_A_NUMBER + "bob")
    refused(start_key(dynamodb_client, table, key, KeyConditionExpression="a = :p"), NOT_A_NUMBER + "bob")
    refused(start_key(dynamodb_client, table, key, IndexName="Nope"), NOT_A_NUMBER + "bob")
