# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""BatchGetItem and BatchWriteItem: a RequestItems key outside the table name
pattern is refused with the whole RequestItems value quoted as compact JSON.

DynamoDB, measured 2026-12-24 in us-east-1 with two sends per row, writes the
members of each entry in name order, leaves out null and unknown members, and
escapes a string as JSON does (a control character as \\u0001, a quote and a
backslash with a backslash, `/`, `<`, `&` and non-ASCII characters as sent).
"""

from __future__ import annotations

import json

import pytest
from botocore import xform_name
from botocore.exceptions import ClientError

MAP_KEYS = (
    "Map keys must satisfy constraint: [Member must have length less than or equal to 255, "
    "Member must have length greater than or equal to 3, "
    "Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"
)


def _sent(client, operation: str, body: dict):
    """`operation` with `body` sent as written: botocore cannot serialize an
    unknown member or an unpadded blob, so the JSON is put in place before the
    request is signed."""
    payload = json.dumps(body).encode()

    def swap(params, **_kwargs):
        params["body"] = payload

    event = f"before-call.dynamodb.{operation}"
    client.meta.events.register(event, swap, unique_id="map-key-quote")
    try:
        return getattr(client, xform_name(operation))(RequestItems={})
    finally:
        client.meta.events.unregister(event, unique_id="map-key-quote")


def _message(call) -> str:
    with pytest.raises(ClientError) as exc:
        call()
    error = exc.value.response["Error"]
    assert error["Code"] == "ValidationException"
    return error["Message"]


def _quoted(value: str) -> str:
    return (
        f"1 validation error detected: Value '{value}' at 'requestItems' "
        f"failed to satisfy constraint: {MAP_KEYS}"
    )


@pytest.mark.parametrize(
    ("entry", "quoted"),
    [
        pytest.param(
            {"Keys": [{"pk": {"S": "a"}}]},
            '{"bad name":{"Keys":[{"pk":{"S":"a"}}]}}',
            id="keys",
        ),
        pytest.param(
            {
                "ProjectionExpression": "pk",
                "ConsistentRead": True,
                "ExpressionAttributeNames": {"#a": "pk"},
                "Keys": [{"pk": {"S": "a"}}],
            },
            '{"bad name":{"ConsistentRead":true,"ExpressionAttributeNames":{"#a":"pk"},'
            '"Keys":[{"pk":{"S":"a"}}],"ProjectionExpression":"pk"}}',
            id="member_order",
        ),
        pytest.param(
            {"Keys": [{"pk": {"S": 'q"\\/<&>\u0001\u00e9'}}]},
            '{"bad name":{"Keys":[{"pk":{"S":"q\\"\\\\/<&>\\u0001\u00e9"}}]}}',
            id="escapes",
        ),
    ],
)
def test_batch_get_item_quotes_the_whole_request_items(raw_client, entry, quoted):
    message = _message(lambda: raw_client.batch_get_item(RequestItems={"bad name": entry}))
    assert message == _quoted(quoted)


def test_batch_write_item_quotes_the_whole_request_items(raw_client):
    request_items = {
        "bad name": [
            {"PutRequest": {"Item": {"pk": {"S": "a"}}}},
            {
                "PutRequest": {"Item": {"pk": {"S": "a"}}},
                "DeleteRequest": {"Key": {"pk": {"S": "b"}}},
            },
        ]
    }
    message = _message(lambda: raw_client.batch_write_item(RequestItems=request_items))
    assert message == _quoted(
        '{"bad name":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}},'
        '{"DeleteRequest":{"Key":{"pk":{"S":"b"}}},"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}'
    )


def test_batch_get_item_keeps_attributes_to_get_in_request_order(raw_client):
    entry = {"AttributesToGet": ["b", "a"], "Keys": [{"pk": {"S": "a"}}]}
    message = _message(lambda: raw_client.batch_get_item(RequestItems={"bad name": entry}))
    assert message == _quoted('{"bad name":{"AttributesToGet":["b","a"],"Keys":[{"pk":{"S":"a"}}]}}')


def test_batch_write_item_drops_unknown_and_null_members_inside_a_request(raw_client):
    item = {"pk": {"S": "a"}}
    body = {
        "RequestItems": {
            "bad name": [
                {"PutRequest": {"Item": item, "Foo": 1}},
                {"DeleteRequest": {"Key": item, "Foo": 1, "Bar": None}, "Foo": None},
            ]
        }
    }
    message = _message(lambda: _sent(raw_client, "BatchWriteItem", body))
    assert message == _quoted(
        '{"bad name":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}},'
        '{"DeleteRequest":{"Key":{"pk":{"S":"a"}}}}]}'
    )


def test_a_binary_value_is_quoted_with_its_padding(raw_client):
    body = {"RequestItems": {"bad name": {"Keys": [{"pk": {"B": "AAE"}}]}}}
    message = _message(lambda: _sent(raw_client, "BatchGetItem", body))
    assert message == _quoted('{"bad name":{"Keys":[{"pk":{"B":"AAE="}}]}}')


_CAPACITY = (
    "Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
)
_METRICS = "Member must satisfy enum value set: [SIZE, NONE]"


def _enum(value, location, clause):
    return f"Value '{value}' at '{location}' failed to satisfy constraint: {clause}"


def test_enum_faults_are_listed_after_the_key_fault(raw_client):
    get = {"bad name": {"Keys": [{"pk": {"S": "a"}}]}}
    body = {"RequestItems": get, "ReturnConsumedCapacity": "BOGUS"}
    message = _message(lambda: _sent(raw_client, "BatchGetItem", body))
    assert message == (
        "2 validation errors detected: "
        + _quoted('{"bad name":{"Keys":[{"pk":{"S":"a"}}]}}').split(": ", 1)[1]
        + "; "
        + _enum("BOGUS", "returnConsumedCapacity", _CAPACITY)
    )
    write = {"bad name": [{"PutRequest": {"Item": {"pk": {"S": "a"}}}}]}
    body = {
        "RequestItems": write,
        "ReturnItemCollectionMetrics": "BOGUS2",
        "ReturnConsumedCapacity": "BOGUS",
    }
    message = _message(lambda: _sent(raw_client, "BatchWriteItem", body))
    assert message == (
        "3 validation errors detected: "
        + _quoted('{"bad name":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}').split(": ", 1)[1]
        + "; "
        + _enum("BOGUS", "returnConsumedCapacity", _CAPACITY)
        + "; "
        + _enum("BOGUS2", "returnItemCollectionMetrics", _METRICS)
    )
    body = {"RequestItems": get, "ReturnConsumedCapacity": "TOTAL"}
    body["ReturnItemCollectionMetrics"] = "BOGUS"
    message = _message(lambda: _sent(raw_client, "BatchGetItem", body))
    assert message.startswith("1 validation error detected: ")


MAP_KEYS_ARN = (
    "Map keys must satisfy constraint: [Valid resource name or resource arn must be given. "
    "Valid resource arn format is "
    "'arn:<awsPartition>:<vendor>:<region>:<subscriber>:resourceType/resourceName', "
    "where Resource name must have length less than or equal to 255, "
    "Resource name must have length greater than or equal to 3, "
    "Resource name must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]"
)


@pytest.mark.parametrize("operation", ["BatchGetItem", "BatchWriteItem"])
def test_an_arn_key_is_quoted_with_the_whole_request_items(raw_client, operation):
    key = "arn:aws:dynamodb:us-east-1:123456789012:backup/t1118name"
    if operation == "BatchGetItem":
        items = {key: {"Keys": [{"pk": {"S": "a"}}]}}
        quoted = f'{{"{key}":{{"Keys":[{{"pk":{{"S":"a"}}}}]}}}}'
    else:
        items = {key: [{"PutRequest": {"Item": {"pk": {"S": "a"}}}}]}
        quoted = f'{{"{key}":[{{"PutRequest":{{"Item":{{"pk":{{"S":"a"}}}}}}}}]}}'
    message = _message(lambda: _sent(raw_client, operation, {"RequestItems": items}))
    assert message == (
        f"1 validation error detected: Value '{quoted}' at 'requestItems' "
        f"failed to satisfy constraint: {MAP_KEYS_ARN}"
    )


def test_unknown_and_null_members_beside_an_enum_fault(raw_client):
    entry = {
        "ProjectionExpression": "pk",
        "Foo": 1,
        "AttributesToGet": None,
        "ConsistentRead": True,
        "Keys": [{"pk": {"S": "a"}}],
    }
    body = {"RequestItems": {"bad name": entry}, "ReturnConsumedCapacity": "BOGUS"}
    message = _message(lambda: _sent(raw_client, "BatchGetItem", body))
    assert message == (
        "2 validation errors detected: "
        + _quoted(
            '{"bad name":{"ConsistentRead":true,"Keys":[{"pk":{"S":"a"}}],"ProjectionExpression":"pk"}}'
        ).split(": ", 1)[1]
        + "; "
        + _enum("BOGUS", "returnConsumedCapacity", _CAPACITY)
    )
