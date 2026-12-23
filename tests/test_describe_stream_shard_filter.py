# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""DescribeStream with a ShardFilter.

Every expected value here was measured on the service (us-east-1,
2026-12-12, two samples per request) on an on-demand table keyed on pk
with a NEW_AND_OLD_IMAGES stream of four shards, none with a parent. A
CHILD_SHARDS filter lists the shards whose ParentShardId is the named
shard, so it lists none for any shard of that stream, also with Limit 1
and with Limit 101 (which the request without a filter refuses). A filter
beside ExclusiveStartShardId is refused, a filter naming a shard the stream
does not have is ResourceNotFoundException, and the member constraints on
the filter join the others in one message. A filter without ShardId is
HTTP 500 InternalServerError, one without Type HTTP 500 InternalFailure
with no message. An empty StreamArn is refused before any member
constraint, and a ShardFilter that is a JSON array is a
SerializationException with no message.

The requests are signed and sent as written, so the members reach the
server exactly as listed.

Dual-target: with EXTENDDB_TEST_ENDPOINT set, both clients use that endpoint;
without it, the streams client goes to the service's Streams endpoint of the
region. Table names start with EXTENDDB_TEST_TABLE_PREFIX when it is set.
"""

from __future__ import annotations

import json
import os
import time
import uuid

import boto3
import pytest
from botocore.awsrequest import AWSRequest
from botocore.config import Config
from conftest import configured_backend, wait_for_active, wait_for_deleted

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
WITH_EXCLUSIVE_START = (
    "ShardFilter and ExclusiveStartShardId both should not be specified in the request."
)
SHARD_NOT_FOUND = "Requested resource not found: Shard does not exist"
UNKNOWN_ID = "shardId-00000001797083276211-00000000"
# The service throttles DescribeStream at a few requests a second.
PACE = 0.0 if os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip() else 0.3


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


def _describe(streams_client, body: dict) -> tuple[int, dict]:
    """POST a DescribeStream body as written, signed with the client's signer."""
    time.sleep(PACE)
    req = AWSRequest(
        method="POST",
        url=streams_client.meta.endpoint_url,
        data=json.dumps(body),
        headers={
            "Content-Type": "application/x-amz-json-1.0",
            "X-Amz-Target": "DynamoDBStreams_20120810.DescribeStream",
        },
    )
    streams_client._request_signer.sign("DescribeStream", req)
    resp = streams_client._endpoint.http_session.send(req.prepare())
    return resp.status_code, json.loads(resp.content.decode("utf-8", "replace") or "{}")


def _error(answer: tuple[int, dict]) -> tuple[int, str, str]:
    status, doc = answer
    return status, doc.get("__type", "").split("#")[-1], doc.get("message", "")


def _shards(answer: tuple[int, dict]) -> tuple[list[str], str | None]:
    status, doc = answer
    assert status == 200, doc
    desc = doc["StreamDescription"]
    return [s["ShardId"] for s in desc["Shards"]], desc.get("LastEvaluatedShardId")


@pytest.fixture(scope="module")
def stream(dynamodb_client, streams_client):
    """A table with a stream: (stream ARN, its shard ids in order)."""
    prefix = os.environ.get("EXTENDDB_TEST_TABLE_PREFIX", "").strip() or "extenddb-"
    name = f"{prefix}shard-filter-{uuid.uuid4().hex[:8]}"
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    try:
        wait_for_active(dynamodb_client, name)
        arn = dynamodb_client.describe_table(TableName=name)["Table"]["LatestStreamArn"]
        ids, last = _shards(_describe(streams_client, {"StreamArn": arn}))
        assert ids and last is None
        yield arn, ids
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)


def _child_shards(shard_id: str) -> dict:
    return {"Type": "CHILD_SHARDS", "ShardId": shard_id}


def test_child_shards_of_a_shard_without_children_lists_none(streams_client, stream):
    arn, ids = stream
    for shard in (ids[0], ids[-1]):
        for extra in ({}, {"Limit": 1}, {"Limit": 100}, {"Limit": 101}):
            body = {"StreamArn": arn, "ShardFilter": _child_shards(shard), **extra}
            assert _shards(_describe(streams_client, body)) == ([], None), body


@pytest.mark.xfail(
    configured_backend() == "couchbase",
    strict=True,
    reason="the Couchbase backend gives a stream one shard, and this test needs more than one",
)
def test_no_filter_or_a_null_filter_lists_every_shard(streams_client, stream):
    arn, ids = stream
    assert _shards(_describe(streams_client, {"StreamArn": arn})) == (ids, None)
    body = {"StreamArn": arn, "ShardFilter": None}
    assert _shards(_describe(streams_client, body)) == (ids, None)
    body = {"StreamArn": arn, "ShardFilter": None, "ExclusiveStartShardId": ids[0]}
    assert _shards(_describe(streams_client, body)) == (ids[1:], None)


def test_a_filter_beside_exclusive_start_shard_id_is_refused(streams_client, stream):
    arn, ids = stream
    for body in (
        {"StreamArn": arn, "ExclusiveStartShardId": ids[0], "ShardFilter": _child_shards(ids[0])},
        {
            "StreamArn": arn,
            "Limit": 1,
            "ExclusiveStartShardId": ids[0],
            "ShardFilter": _child_shards(ids[-1]),
        },
        {
            "StreamArn": arn,
            "ExclusiveStartShardId": ids[0],
            "ShardFilter": {"Type": "CHILD_SHARDS"},
        },
    ):
        assert _error(_describe(streams_client, body)) == (
            400,
            "ValidationException",
            WITH_EXCLUSIVE_START,
        ), body


def test_a_shard_the_stream_does_not_have_is_not_found(streams_client, stream):
    arn, _ = stream
    for shard in (UNKNOWN_ID, "x" * 28, "s" * 65):
        for extra in ({}, {"Limit": 101}):
            body = {"StreamArn": arn, "ShardFilter": _child_shards(shard), **extra}
            assert _error(_describe(streams_client, body)) == (
                400,
                "ResourceNotFoundException",
                SHARD_NOT_FOUND,
            ), body


def test_the_filter_members_are_checked_with_the_other_constraints(streams_client, stream):
    arn, ids = stream
    short = (
        "Value at 'shardFilter.shardId' failed to satisfy constraint: "
        "Member must have length greater than or equal to 28"
    )
    long = (
        "Value at 'shardFilter.shardId' failed to satisfy constraint: "
        "Member must have length less than or equal to 65"
    )
    enum = (
        "Value at 'shardFilter.type' failed to satisfy constraint: "
        "Member must satisfy enum value set: [CHILD_SHARDS]"
    )
    start = (
        "Value at 'exclusiveStartShardId' failed to satisfy constraint: "
        "Member must have length greater than or equal to 28"
    )
    limit = (
        "Value at 'limit' failed to satisfy constraint: "
        "Member must have value greater than or equal to 1"
    )
    rows = [
        ({"ShardFilter": _child_shards("abc")}, [short]),
        ({"ShardFilter": _child_shards("s" * 66)}, [long]),
        ({"ShardFilter": {"Type": "PARENT_SHARDS", "ShardId": ids[0]}}, [enum]),
        ({"ShardFilter": {"Type": "child_shards", "ShardId": ids[0]}}, [enum]),
        ({"Limit": 0, "ShardFilter": _child_shards("abc")}, [short, limit]),
        (
            {
                "Limit": 0,
                "ExclusiveStartShardId": "abc",
                "ShardFilter": {"Type": "X", "ShardId": "abc"},
            },
            [start, short, enum, limit],
        ),
    ]
    for extra, clauses in rows:
        body = {"StreamArn": arn, **extra}
        n = len(clauses)
        head = f"{n} validation error{'s' if n > 1 else ''} detected: "
        assert _error(_describe(streams_client, body)) == (
            400,
            "ValidationException",
            head + "; ".join(clauses),
        ), body


def test_a_filter_without_a_member_is_a_server_error(streams_client, stream):
    arn, ids = stream
    missing_shard = {"StreamArn": arn, "ShardFilter": {"Type": "CHILD_SHARDS"}}
    assert _error(_describe(streams_client, missing_shard)) == (
        500,
        "InternalServerError",
        "Internal server error",
    )
    for body in (
        {"StreamArn": arn, "ShardFilter": {"ShardId": ids[0]}},
        {"StreamArn": arn, "ShardFilter": {}},
        {"StreamArn": arn, "ExclusiveStartShardId": ids[0], "ShardFilter": {"ShardId": ids[0]}},
    ):
        answer = _describe(streams_client, body)
        assert answer == (500, {"__type": "com.amazon.coral.service#InternalFailure"}), (
            body,
            answer,
        )


def test_an_empty_stream_arn_is_refused_before_the_member_constraints(streams_client, stream):
    _, ids = stream
    for extra in (
        {"ShardFilter": _child_shards("abc")},
        {"ShardFilter": {"Type": "X", "ShardId": ids[0]}},
        {"ShardFilter": _child_shards(ids[0]), "Limit": 0},
        {"Limit": 0},
        {"ExclusiveStartShardId": "short"},
    ):
        body = {"StreamArn": "", **extra}
        assert _error(_describe(streams_client, body)) == (
            400,
            "ValidationException",
            "Invalid StreamArn",
        ), body


def test_a_shard_filter_that_is_an_array_is_unreadable(streams_client, stream):
    arn, ids = stream
    for body in (
        {"StreamArn": arn, "ShardFilter": ["CHILD_SHARDS", ids[0]]},
        {"StreamArn": arn, "ShardFilter": []},
        {"StreamArn": "", "ShardFilter": []},
    ):
        answer = _describe(streams_client, body)
        assert answer == (400, {"__type": "com.amazon.coral.service#SerializationException"}), (
            body,
            answer,
        )
