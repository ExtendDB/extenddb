# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""GetRecords with a ShardIterator or a Limit of the wrong JSON type.

Every expected value here was measured on DynamoDB Streams (us-east-1,
2026-12-25 and 2026-12-28, raw signed requests, each request twice with the same answer).
The service reads the body member by member in the order it is written, and
the first ShardIterator or Limit of a JSON type it cannot read gets a
SerializationException with the deserializer's text, before the iterator is
decoded and before the Limit bounds. A ShardIterator that is a number, a
boolean, an object or an array is such a member; a Limit that is a string, a
boolean, an object or an array is too. A numeric Limit is truncated toward
zero and saturated to the int32 range before its bounds are checked. A
stream in another account is denied only after the type checks.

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


@pytest.fixture(scope="module")
def at_first_record(dynamodb_client, streams_client):
    """A function that returns a new AT_SEQUENCE_NUMBER iterator, as a JSON
    string token, on the first of six records that one item's puts write."""
    prefix = os.environ.get("EXTENDDB_TEST_TABLE_PREFIX", "").strip() or "extenddb-"
    name = f"{prefix}records-limit-{uuid.uuid4().hex[:8]}"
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
        for v in range(6):
            dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "p"}, "v": {"N": str(v)}})
        found = None
        for shard in streams_client.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]:
            it = streams_client.get_shard_iterator(
                StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
            )["ShardIterator"]
            # The service can answer empty pages before the first record.
            for _ in range(10):
                page = streams_client.get_records(ShardIterator=it)
                if page["Records"] or "NextShardIterator" not in page:
                    break
                it = page["NextShardIterator"]
            if page["Records"]:
                found = shard["ShardId"], page["Records"][0]["dynamodb"]["SequenceNumber"]
                break
        assert found, "no shard holds the records"

        def make() -> str:
            return json.dumps(
                streams_client.get_shard_iterator(
                    StreamArn=arn,
                    ShardId=found[0],
                    ShardIteratorType="AT_SEQUENCE_NUMBER",
                    SequenceNumber=found[1],
                )["ShardIterator"]
            )

        yield make
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ('{"ShardIterator": 5}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": 0}', TO_STRING.format("NUMBER_VALUE")),
        ('{"ShardIterator": -1}', TO_STRING.format("NUMBER_VALUE")),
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
        ('{"Limit": 5, "ShardIterator": 5}', TO_STRING.format("NUMBER_VALUE")),
        ('{"Limit": 0, "ShardIterator": 5}', TO_STRING.format("NUMBER_VALUE")),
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


GE_1 = (
    "1 validation error detected: Value at 'limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
LE_1000 = "One or more parameter values were invalid: Limit should be less than or equal to 1000"


@pytest.mark.parametrize(
    ("limit", "answer"),
    [
        ("2.9", "2"),
        ("1000.9", "1000"),
        ("0.9", GE_1),
        ("-0.5", GE_1),
        ("-2147483649", GE_1),
        ("4294967301", LE_1000),
        ("2147483648.5", LE_1000),
    ],
)
def test_a_numeric_limit_is_truncated_and_saturated(streams_client, at_first_record, limit, answer):
    """A served decimal Limit returns as many records as its integer part does
    on the same iterator: the service can return fewer records than the Limit
    (#2875), so the count is compared, not fixed."""
    body = f'{{"ShardIterator": {at_first_record()}, "Limit": {limit}}}'
    status, doc = _post(streams_client, "GetRecords", body)
    if answer in {"2", "1000"}:
        assert status == 200, doc
        whole = f'{{"ShardIterator": {at_first_record()}, "Limit": {answer}}}'
        status, expected = _post(streams_client, "GetRecords", whole)
        assert status == 200, expected
        assert len(doc["Records"]) == len(expected["Records"]), body
    else:
        assert _error((status, doc)) == (400, "ValidationException", answer), body


def _foreign(iterator: str) -> str:
    """The iterator with its stream ARN moved to another account."""
    arn, rest = json.loads(iterator).split("|", 1)
    fields = arn.split(":")
    fields[4] = "111122223333"
    return json.dumps(":".join(fields) + "|" + rest)


DENIED = ("AccessDeniedException", "Access is denied")
STRING_LIMIT = ("SerializationException", TO_INTEGER.format("STRING_VALUE"))


@pytest.mark.parametrize(
    ("template", "answer"),
    [
        ('{{"ShardIterator": {it}}}', DENIED),
        ('{{"ShardIterator": {it}, "Limit": 0}}', DENIED),
        ('{{"ShardIterator": {it}, "Limit": "x"}}', STRING_LIMIT),
        ('{{"Limit": "x", "ShardIterator": {it}}}', STRING_LIMIT),
        ('{{"ShardIterator": {it}, "Limit": []}}', ("SerializationException", None)),
    ],
)
def test_a_wrong_type_limit_comes_before_the_account_check(
    streams_client, at_first_record, template, answer
):
    body = template.format(it=_foreign(at_first_record()))
    assert _error(_post(streams_client, "GetRecords", body)) == (400, *answer), body
