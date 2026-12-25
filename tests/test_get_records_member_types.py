# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""GetRecords with a ShardIterator or a Limit of the wrong JSON type.

Every expected value here was measured on DynamoDB Streams (us-east-1,
2026-12-25, raw signed requests, each request twice with the same answer).
The service reads the body member by member in the order it is written, and
the first ShardIterator or Limit of a JSON type it cannot read gets a
SerializationException with the deserializer's text, before the iterator is
decoded and before the Limit bounds. A ShardIterator that is a number, a
boolean, an object or an array is such a member; a Limit that is a string, a
boolean, an object or an array is too. A decimal Limit beside a valid
iterator is read and served.

The bodies are signed and sent as written, so the members and the number
tokens reach the server exactly as listed.

Dual-target: with EXTENDDB_TEST_ENDPOINT set, both clients use that endpoint;
without it, the streams client goes to the service's Streams endpoint of the
region. Table names start with EXTENDDB_TEST_TABLE_PREFIX when it is set.
"""

from __future__ import annotations

import json
import os
import uuid

import boto3
import pytest
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from conftest import wait_for_active, wait_for_deleted

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
STRUCTURE = "Start of structure or map found where not expected"
TO_STRING = "{} cannot be converted to String"
TO_INTEGER = "{} cannot be converted to Integer"


def _client(service: str, endpoint_url: str | None):
    kwargs: dict = dict(
        service_name=service,
        region_name=REGION,
        config=Config(retries={"max_attempts": 1}),
    )
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


@pytest.fixture(scope="module")
def streams_client(endpoint_url: str):
    return _client("dynamodbstreams", endpoint_url)


def _post(streams_client, operation: str, body: str) -> tuple[int, dict]:
    """POST a body as written, signed with the client's signer."""
    req = AWSRequest(
        method="POST",
        url=streams_client.meta.endpoint_url,
        data=body,
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": f"DynamoDBStreams_20120810.{operation}",
        },
    )
    streams_client._request_signer.sign(operation, req)
    resp = streams_client._endpoint.http_session.send(req.prepare())
    return resp.status_code, json.loads(resp.content.decode("utf-8", "replace") or "{}")


def _error(answer: tuple[int, dict]) -> tuple[int, str, str | None]:
    status, doc = answer
    return status, doc.get("__type", "").split("#")[-1], doc.get("Message", doc.get("message"))


@pytest.fixture(scope="module")
def iterator(dynamodb_client, streams_client):
    """A TRIM_HORIZON iterator of a new stream, as a JSON string token."""
    prefix = os.environ.get("EXTENDDB_TEST_TABLE_PREFIX", "").strip() or "extenddb-"
    name = f"{prefix}records-types-{uuid.uuid4().hex[:8]}"
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"},
    )
    try:
        wait_for_active(dynamodb_client, name)
        arn = dynamodb_client.describe_table(TableName=name)["Table"]["LatestStreamArn"]
        shard = streams_client.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"][0]
        it = streams_client.get_shard_iterator(
            StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
        )["ShardIterator"]
        yield json.dumps(it)
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ('{"ShardIterator": 5}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": 0}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": -0}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": 18446744073709551616}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": -9223372036854775809}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": 5.5}', TO_STRING.format("DECIMAL_VALUE")),
        ('{"ShardIterator": 1e2}', TO_STRING.format("DECIMAL_VALUE")),
        ('{"ShardIterator": 1.}', TO_STRING.format("DECIMAL_VALUE")),
        ('{"ShardIterator": -0.0}', TO_STRING.format("DECIMAL_VALUE")),
        ('{"ShardIterator": true}', TO_STRING.format("TRUE_VALUE")),
        ('{"ShardIterator": false}', TO_STRING.format("FALSE_VALUE")),
        ('{"ShardIterator": {}}', STRUCTURE),
        ('{"ShardIterator": {"a": "b"}}', STRUCTURE),
        ('{"ShardIterator": []}', None),
        ('{"ShardIterator": ["a"]}', None),
        ('{"Foo": 5, "ShardIterator": 5}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": 5, "Limit": 0}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": 5, "Limit": 5000}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": 5, "Limit": 5.5}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": 5, "Limit": null}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": 5, "Limit": "x"}', TO_STRING.format("NUMBER_VALUE")),
        ('{"Limit": "x", "ShardIterator": 5}', TO_INTEGER.format("STRING_VALUE")),
        ('{"ShardIterator": true, "Limit": {}}', TO_STRING.format("TRUE_VALUE")),
        ('{"Limit": [], "ShardIterator": {}}', None),
    ],
)
def test_the_first_member_of_the_wrong_type_is_refused(streams_client, body, message):
    status, kind, text = _error(_post(streams_client, "GetRecords", body))
    assert (status, kind, text) == (400, "SerializationException", message), body


@pytest.mark.parametrize(
    ("limit", "message"),
    [
        ('"x"', TO_INTEGER.format("STRING_VALUE")),
        ('"1"', TO_INTEGER.format("STRING_VALUE")),
        ("true", TO_INTEGER.format("TRUE_VALUE")),
        ("false", TO_INTEGER.format("FALSE_VALUE")),
        ("{}", STRUCTURE),
        ("[]", None),
    ],
)
def test_a_limit_of_the_wrong_type_beside_a_valid_iterator(
    streams_client, iterator, limit, message
):
    body = f'{{"ShardIterator": {iterator}, "Limit": {limit}}}'
    status, kind, text = _error(_post(streams_client, "GetRecords", body))
    assert (status, kind, text) == (400, "SerializationException", message), body


@pytest.mark.parametrize("limit", ["5.5", "1e2", "null", "1"])
def test_a_numeric_or_null_limit_beside_a_valid_iterator_is_served(
    streams_client, iterator, limit
):
    body = f'{{"ShardIterator": {iterator}, "Limit": {limit}}}'
    status, doc = _post(streams_client, "GetRecords", body)
    assert status == 200, doc
    assert "Records" in doc and "NextShardIterator" in doc


@pytest.mark.parametrize("body", ['{"ShardIterator": ""}', '{"ShardIterator": "abc"}'])
def test_a_string_iterator_that_does_not_decode_is_invalid(streams_client, body):
    assert _error(_post(streams_client, "GetRecords", body)) == (
        400,
        "ValidationException",
        "Invalid ShardIterator",
    )
