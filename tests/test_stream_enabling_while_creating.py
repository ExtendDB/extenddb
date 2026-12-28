# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The stream of a table that CreateTable is still creating.

Measured on the service in us-east-1 on 28 Dec 2026, on two on-demand tables
keyed on pk (S) with a NEW_IMAGE stream, each request sent while DescribeTable
read the table CREATING. DescribeStream answered StreamStatus ENABLING with
Shards [] and no LastEvaluatedShardId, also with Limit 1 and with an
ExclusiveStartShardId. GetShardIterator TRIM_HORIZON with a well-formed shard
id answered ResourceNotFoundException "Requested resource not found: Stream
does not exist". ListStreams listed the stream. Once the table was ACTIVE,
DescribeStream answered ENABLED with four shards, and the same
GetShardIterator answered "Requested resource not found: Shard does not
exist".

On ExtendDB the module holds the table CREATING for ``HELD_DELAY_S`` seconds
through the control_plane_delay_seconds setting, which needs
EXTENDDB_ADMIN_PASSWORD. Dual-target: without EXTENDDB_TEST_ENDPOINT the
requests go to the service.
"""

from __future__ import annotations

import contextlib
import os
import uuid

import boto3
import pytest
from botocore.config import Config
from botocore.exceptions import ClientError
from conftest import wait_for_active, wait_for_deleted
from search_vectors_wire import ENDPOINT_VAR, get_setting, put_setting

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
UNKNOWN_SHARD = "shardId-00000001700000000000-00000000"
STREAM_NOT_FOUND = "Requested resource not found: Stream does not exist"
SHARD_NOT_FOUND = "Requested resource not found: Shard does not exist"
# The CREATING window on ExtendDB, in seconds, and the value a server uses when
# the setting was never written (the settings API has no delete).
HELD_DELAY_S = "5"
SERVER_DEFAULT_DELAY_S = "0.25"


@pytest.fixture(scope="module")
def streams_client(endpoint_url: str | None):
    kwargs: dict = dict(
        service_name="dynamodbstreams",
        region_name=REGION,
        config=Config(retries={"max_attempts": 1}),
    )
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


@contextlib.contextmanager
def creating_held():
    """On ExtendDB, a CreateTable sent in the block leaves its table CREATING
    for ``HELD_DELAY_S`` seconds; the block writes the setting back at its end."""
    if not ENDPOINT_VAR:
        yield
        return
    key = "control_plane_delay_seconds"
    before = get_setting(key)
    put_setting(key, HELD_DELAY_S)
    try:
        yield
    finally:
        put_setting(key, SERVER_DEFAULT_DELAY_S if before is None else before)


def _table_name() -> str:
    prefix = os.environ.get("EXTENDDB_TEST_TABLE_PREFIX", "").strip() or "extenddb-test"
    return f"{prefix}-{uuid.uuid4().hex[:12]}"


def _error(call) -> tuple[str, str]:
    with pytest.raises(ClientError) as exc:
        call()
    error = exc.value.response["Error"]
    return error["Code"], error["Message"]


def _while_creating(dynamodb_client, streams_client, name: str) -> dict:
    """Create ``name`` with a stream and read the stream at once. Returns the
    answers and the DescribeTable sent after them."""
    with creating_held():
        created = dynamodb_client.create_table(
            TableName=name,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
            StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"},
        )
    arn = created["TableDescription"]["LatestStreamArn"]
    return {
        "arn": arn,
        "plain": streams_client.describe_stream(StreamArn=arn)["StreamDescription"],
        "limit": streams_client.describe_stream(StreamArn=arn, Limit=1)["StreamDescription"],
        "start": streams_client.describe_stream(
            StreamArn=arn, ExclusiveStartShardId=UNKNOWN_SHARD
        )["StreamDescription"],
        "iterator": _error(
            lambda: streams_client.get_shard_iterator(
                StreamArn=arn, ShardId=UNKNOWN_SHARD, ShardIteratorType="TRIM_HORIZON"
            )
        ),
        "listed": [s["StreamArn"] for s in streams_client.list_streams(TableName=name)["Streams"]],
        "table": dynamodb_client.describe_table(TableName=name)["Table"]["TableStatus"],
    }


def test_the_stream_of_a_creating_table_is_enabling_with_no_shards(
    dynamodb_client, streams_client
):
    made: list[str] = []
    try:
        # A slow CreateTable can use up the window, so a second table is
        # created when the DescribeTable after the reads no longer says CREATING.
        for _ in range(2):
            made.append(_table_name())
            seen = _while_creating(dynamodb_client, streams_client, made[-1])
            if seen["table"] == "CREATING":
                break
        assert seen["table"] == "CREATING", seen
        for key in ("plain", "limit", "start"):
            desc = seen[key]
            assert (desc["StreamStatus"], desc["Shards"]) == ("ENABLING", []), (key, desc)
            assert "LastEvaluatedShardId" not in desc, (key, desc)
            assert desc["StreamViewType"] == "NEW_IMAGE"
        assert seen["iterator"] == ("ResourceNotFoundException", STREAM_NOT_FOUND)
        assert seen["listed"] == [seen["arn"]]

        wait_for_active(dynamodb_client, made[-1])
        desc = streams_client.describe_stream(StreamArn=seen["arn"])["StreamDescription"]
        assert desc["StreamStatus"] == "ENABLED", desc
        assert desc["Shards"], desc
        assert _error(
            lambda: streams_client.get_shard_iterator(
                StreamArn=seen["arn"], ShardId=UNKNOWN_SHARD, ShardIteratorType="TRIM_HORIZON"
            )
        ) == ("ResourceNotFoundException", SHARD_NOT_FOUND)
    finally:
        for name in made:
            try:
                wait_for_active(dynamodb_client, name)
                dynamodb_client.delete_table(TableName=name)
                wait_for_deleted(dynamodb_client, name)
            except (ClientError, TimeoutError):
                pass
