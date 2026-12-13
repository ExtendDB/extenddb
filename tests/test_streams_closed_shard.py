# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""DynamoDB Streams AT_SEQUENCE_NUMBER on a closed shard.

Every expected value here was measured on the service (us-east-1,
2026-12-04, two samples per request): a closed shard's
EndingSequenceNumber is its last record's number, and AT_SEQUENCE_NUMBER
with the ending number plus 1 or plus 10^15 returns that last record. The
same holds for the old shard of a table whose stream was disabled and
enabled again. An empty closed shard returns nothing, and a bad ShardId is
refused before the number is read.

Dual-target: with EXTENDDB_TEST_ENDPOINT set, both clients use that endpoint;
without it, the streams client goes to the service's Streams endpoint of the
region.
"""

from __future__ import annotations

import os
import time
import uuid

import boto3
import pytest
from botocore.config import Config
from conftest import _poll_interval, wait_for_active, wait_for_deleted

REGION = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")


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


def _read(streams_client, iterator: str) -> list[str]:
    """Sequence numbers from a few GetRecords calls on one iterator chain."""
    seqs: list[str] = []
    for _ in range(4):
        page = streams_client.get_records(ShardIterator=iterator)
        seqs += [r["dynamodb"]["SequenceNumber"] for r in page["Records"]]
        iterator = page.get("NextShardIterator")
        if not iterator:
            break
    return seqs


def _at(streams_client, arn: str, shard: str, kind: str, number: str) -> list[str]:
    it = streams_client.get_shard_iterator(
        StreamArn=arn, ShardId=shard, ShardIteratorType=kind, SequenceNumber=number
    )["ShardIterator"]
    return _read(streams_client, it)


@pytest.fixture(scope="module")
def closed_shard(dynamodb_client, streams_client):
    """A closed shard holding three records: (stream ARN, shard, records, ending)."""
    name = f"extenddb-closed-{uuid.uuid4().hex[:8]}"
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"},
    )
    try:
        wait_for_active(dynamodb_client, name)
        arn = dynamodb_client.describe_table(TableName=name)["Table"]["LatestStreamArn"]
        for sk in ("1", "2", "3"):
            dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "p"}, "sk": {"S": sk}})
        dynamodb_client.update_table(TableName=name, StreamSpecification={"StreamEnabled": False})
        wait_for_active(dynamodb_client, name)
        deadline = time.monotonic() + 120
        while True:
            shards = streams_client.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]
            held = [
                (s, _at(streams_client, arn, s["ShardId"], "AT_SEQUENCE_NUMBER",
                        s["SequenceNumberRange"]["StartingSequenceNumber"]))
                for s in shards
                if "EndingSequenceNumber" in s["SequenceNumberRange"]
            ]
            held = [(s, r) for s, r in held if r]
            if len(held) == 1 and len(held[0][1]) == 3:
                break
            assert time.monotonic() < deadline, f"closed shard with 3 records not seen: {shards}"
            time.sleep(_poll_interval())
        shard, records = held[0]
        yield arn, shard["ShardId"], records, shard["SequenceNumberRange"]["EndingSequenceNumber"]
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)


def _plus(number: str, n: int) -> str:
    return str(int(number) + n).zfill(len(number))


def test_ending_sequence_number_is_the_last_record(closed_shard):
    _, _, records, ending = closed_shard
    assert ending == records[-1]


@pytest.mark.parametrize("offset", [1, 10**15])
def test_at_past_the_ending_number_returns_the_last_record(streams_client, closed_shard, offset):
    arn, shard, records, ending = closed_shard
    got = _at(streams_client, arn, shard, "AT_SEQUENCE_NUMBER", _plus(ending, offset))
    assert got == [records[-1]]


def test_at_a_record_number_is_unchanged(streams_client, closed_shard):
    arn, shard, records, _ = closed_shard
    assert _at(streams_client, arn, shard, "AT_SEQUENCE_NUMBER", records[-1]) == [records[-1]]
    assert _at(streams_client, arn, shard, "AT_SEQUENCE_NUMBER", records[0]) == records


@pytest.mark.parametrize("offset", [0, 1])
def test_after_the_ending_number_returns_nothing(streams_client, closed_shard, offset):
    arn, shard, _, ending = closed_shard
    assert _at(streams_client, arn, shard, "AFTER_SEQUENCE_NUMBER", _plus(ending, offset)) == []


def test_a_bad_shard_id_is_refused_before_the_number(streams_client, closed_shard):
    arn, shard, _, ending = closed_shard
    # Same length and shape; position 12 is in the table or time part, not the shard index.
    bad = shard[:12] + ("7" if shard[12] != "7" else "8") + shard[13:]
    with pytest.raises(streams_client.exceptions.ResourceNotFoundException) as exc:
        streams_client.get_shard_iterator(
            StreamArn=arn, ShardId=bad, ShardIteratorType="AT_SEQUENCE_NUMBER",
            SequenceNumber=_plus(ending, 1),
        )
    assert exc.value.response["Error"]["Message"] == (
        "Requested resource not found: Shard does not exist"
    )


def _key_table(dynamodb_client, name: str) -> str:
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"},
    )
    wait_for_active(dynamodb_client, name)
    return dynamodb_client.describe_table(TableName=name)["Table"]["LatestStreamArn"]


def _disable(dynamodb_client, name: str) -> None:
    dynamodb_client.update_table(TableName=name, StreamSpecification={"StreamEnabled": False})
    wait_for_active(dynamodb_client, name)


def _closed_shards(streams_client, arn: str) -> list[dict]:
    deadline = time.monotonic() + 120
    while True:
        shards = streams_client.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]
        closed = [s for s in shards if "EndingSequenceNumber" in s["SequenceNumberRange"]]
        if closed and len(closed) == len(shards):
            return closed
        assert time.monotonic() < deadline, f"stream not closed: {shards}"
        time.sleep(_poll_interval())


def test_an_empty_closed_shard_returns_nothing_past_its_end(dynamodb_client, streams_client):
    name = f"extenddb-closed-empty-{uuid.uuid4().hex[:8]}"
    try:
        arn = _key_table(dynamodb_client, name)
        _disable(dynamodb_client, name)
        for s in _closed_shards(streams_client, arn):
            rng = s["SequenceNumberRange"]
            for number in (rng["StartingSequenceNumber"], _plus(rng["EndingSequenceNumber"], 1)):
                assert _at(streams_client, arn, s["ShardId"], "AT_SEQUENCE_NUMBER", number) == []
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)


def test_an_old_shard_of_a_reenabled_table_keeps_its_last_record(
    dynamodb_client, streams_client
):
    name = f"extenddb-closed-reenable-{uuid.uuid4().hex[:8]}"
    try:
        old_arn = _key_table(dynamodb_client, name)
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "old"}})
        _disable(dynamodb_client, name)
        dynamodb_client.update_table(
            TableName=name,
            StreamSpecification={"StreamEnabled": True, "StreamViewType": "KEYS_ONLY"},
        )
        wait_for_active(dynamodb_client, name)
        for pk in ("new1", "new2"):
            dynamodb_client.put_item(TableName=name, Item={"pk": {"S": pk}})
        deadline = time.monotonic() + 120
        while True:
            held = []
            for s in _closed_shards(streams_client, old_arn):
                rng = s["SequenceNumberRange"]
                got = _at(streams_client, old_arn, s["ShardId"], "AT_SEQUENCE_NUMBER",
                          rng["StartingSequenceNumber"])
                if got:
                    held.append((s, got))
            if held:
                break
            assert time.monotonic() < deadline, "old stream record not seen"
            time.sleep(_poll_interval())
        assert len(held) == 1 and len(held[0][1]) == 1
        shard, records = held[0]
        ending = shard["SequenceNumberRange"]["EndingSequenceNumber"]
        assert _at(streams_client, old_arn, shard["ShardId"], "AT_SEQUENCE_NUMBER",
                   _plus(ending, 1)) == records
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)
