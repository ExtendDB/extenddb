# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A deleted table's stream stays describable, listed and readable.

Measured on the service 2026-12-04 (us-east-1), two samples per case: once
DescribeTable answers ResourceNotFoundException, DescribeStream on the
table's stream ARN answers `DISABLED` with the table's name and key schema
and every shard closed, ListStreams lists the stream with and without
`TableName`, and GetShardIterator and GetRecords read the records written
before the delete. That holds for a stream disabled before the delete and
for one still enabled. After the name is used again, ListStreams lists the
new stream first and then the deleted table's, and the old ARN still
describes the deleted table's stream.

Runs against ExtendDB and the service.
"""

from __future__ import annotations

import os
import time
import uuid

import boto3
import pytest

from conftest import _poll_interval, wait_for_active, wait_for_deleted

KEY_SCHEMA = [{"AttributeName": "pk", "KeyType": "HASH"}]
STREAM_SPEC = {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"}


@pytest.fixture(scope="module")
def streams(endpoint_url):
    kwargs: dict = {
        "service_name": "dynamodbstreams",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


def _create(client, name: str) -> str:
    client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=KEY_SCHEMA,
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification=STREAM_SPEC,
    )
    wait_for_active(client, name)
    return client.describe_table(TableName=name)["Table"]["LatestStreamArn"]


def _delete(client, name: str) -> None:
    try:
        client.delete_table(TableName=name)
    except client.exceptions.ResourceNotFoundException:
        return
    wait_for_deleted(client, name)


def _pks(streams, arn: str, expected: list[str], timeout: float = 60.0) -> list[str]:
    """Partition keys of the stream's records, all shards, from the start,
    read until as many as `expected` are read or `timeout` seconds pass.

    The service can answer many empty pages before a closed shard's records
    (a record came on page 2, 51 and 102) and deliver an enabled stream's
    records late (all of them only after 20 s), so the shards are read again
    from the start until the deadline.
    """
    shards = streams.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]
    deadline = time.monotonic() + timeout
    while True:
        pks: list[str] = []
        iterators = [
            streams.get_shard_iterator(
                StreamArn=arn, ShardId=s["ShardId"], ShardIteratorType="TRIM_HORIZON"
            )["ShardIterator"]
            for s in shards
        ]
        while True:
            for i, it in enumerate(iterators):
                if it:
                    page = streams.get_records(ShardIterator=it)
                    pks += [r["dynamodb"]["Keys"]["pk"]["S"] for r in page["Records"]]
                    iterators[i] = page.get("NextShardIterator")
            if len(pks) >= len(expected) or time.monotonic() > deadline:
                return sorted(pks)
            time.sleep(_poll_interval())
            if not any(iterators):
                break


def _listed(streams, **kwargs) -> list[str]:
    arns: list[str] = []
    while True:
        page = streams.list_streams(**kwargs)
        arns += [s["StreamArn"] for s in page["Streams"]]
        if "LastEvaluatedStreamArn" not in page:
            return arns
        kwargs["ExclusiveStartStreamArn"] = page["LastEvaluatedStreamArn"]


def _assert_deleted_stream(streams, name: str, arn: str) -> None:
    desc = streams.describe_stream(StreamArn=arn)["StreamDescription"]
    assert desc["StreamStatus"] == "DISABLED"
    assert desc["TableName"] == name
    assert desc["StreamArn"] == arn
    assert desc["StreamViewType"] == "NEW_AND_OLD_IMAGES"
    assert desc["KeySchema"] == KEY_SCHEMA
    assert desc["Shards"]
    for shard in desc["Shards"]:
        assert "EndingSequenceNumber" in shard["SequenceNumberRange"], shard
    assert _listed(streams, TableName=name) == [arn]
    assert arn in _listed(streams)


@pytest.mark.parametrize("disable_first", [True, False], ids=["disabled", "enabled"])
def test_deleted_table_stream_stays_readable(dynamodb_client, streams, disable_first):
    name = f"stream-deleted-{uuid.uuid4().hex[:8]}"
    try:
        arn = _create(dynamodb_client, name)
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "a"}})
        if disable_first:
            dynamodb_client.update_table(
                TableName=name, StreamSpecification={"StreamEnabled": False}
            )
            wait_for_active(dynamodb_client, name)
        _delete(dynamodb_client, name)

        _assert_deleted_stream(streams, name, arn)
        assert _pks(streams, arn, ["a"]) == ["a"]
        for shard in streams.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]:
            latest = streams.get_shard_iterator(
                StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="LATEST"
            )
            assert latest["ShardIterator"]
    finally:
        _delete(dynamodb_client, name)


def test_deleted_table_stream_after_the_name_is_reused(dynamodb_client, streams):
    name = f"stream-reused-{uuid.uuid4().hex[:8]}"
    try:
        old_arn = _create(dynamodb_client, name)
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "old"}})
        _delete(dynamodb_client, name)
        new_arn = _create(dynamodb_client, name)
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "new"}})

        assert _listed(streams, TableName=name) == [new_arn, old_arn]
        first = streams.list_streams(TableName=name, Limit=1)
        assert [s["StreamArn"] for s in first["Streams"]] == [new_arn]
        assert "LastEvaluatedStreamArn" in first
        second = streams.list_streams(
            TableName=name, Limit=1, ExclusiveStartStreamArn=first["LastEvaluatedStreamArn"]
        )
        assert [s["StreamArn"] for s in second["Streams"]] == [old_arn]
        old = streams.describe_stream(StreamArn=old_arn)["StreamDescription"]
        assert old["StreamStatus"] == "DISABLED"
        assert old["TableName"] == name
        new = streams.describe_stream(StreamArn=new_arn)["StreamDescription"]
        assert new["StreamStatus"] == "ENABLED"
        assert _pks(streams, old_arn, ["old"]) == ["old"]
        assert _pks(streams, new_arn, ["new"]) == ["new"]
    finally:
        _delete(dynamodb_client, name)
