# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""SizeBytes of a stream record is the size of Keys plus each image it carries.

Measured on Amazon DynamoDB Streams in us-east-1 on 2026-12-18, twice for every
view type, with one item written, changed three times and deleted. A record
with no image (KEYS_ONLY, or the side a view type leaves out) counts Keys alone.
"""

from __future__ import annotations

import time

import pytest

from helpers import unique_name, wait_for_active, wait_for_deleted

# (view type, has a sort key) -> SizeBytes of the INSERT, three MODIFY and REMOVE records.
CASES = {
    ("KEYS_ONLY", True): [7, 7, 7, 7, 7],
    ("NEW_IMAGE", True): [20, 28, 33, 31, 7],
    ("OLD_IMAGE", True): [7, 20, 28, 33, 31],
    ("NEW_AND_OLD_IMAGES", True): [20, 41, 54, 57, 31],
    ("NEW_AND_OLD_IMAGES", False): [12, 29, 42, 45, 23],
}


def _records(streams, arn, count):
    deadline = time.monotonic() + 15
    while True:
        found = []
        for shard in streams.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]:
            it = streams.get_shard_iterator(
                StreamArn=arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
            )["ShardIterator"]
            found += streams.get_records(ShardIterator=it)["Records"]
        if len(found) >= count or time.monotonic() > deadline:
            return sorted(found, key=lambda r: r["dynamodb"]["SequenceNumber"])
        time.sleep(0.3)


@pytest.mark.parametrize(
    "view,ranged", list(CASES), ids=[f"{v}-{'pksk' if r else 'pk'}" for v, r in CASES]
)
def test_size_bytes_counts_keys_and_images(raw_client, raw_streams_client, view, ranged):
    name = unique_name("strsize")
    schema = [{"AttributeName": "pk", "KeyType": "HASH"}]
    attrs = [{"AttributeName": "pk", "AttributeType": "S"}]
    key = {"pk": {"S": "a"}}
    if ranged:
        schema.append({"AttributeName": "sk", "KeyType": "RANGE"})
        attrs.append({"AttributeName": "sk", "AttributeType": "N"})
        key["sk"] = {"N": "12"}
    raw_client.create_table(
        TableName=name,
        KeySchema=schema,
        AttributeDefinitions=attrs,
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": view},
    )
    try:
        wait_for_active(raw_client, name)
        arn = raw_client.describe_table(TableName=name)["Table"]["LatestStreamArn"]
        raw_client.put_item(TableName=name, Item={**key, "v": {"S": "hello"}})
        raw_client.put_item(
            TableName=name, Item={**key, "v": {"S": "hello world"}, "w": {"BOOL": True}}
        )
        raw_client.update_item(
            TableName=name,
            Key=key,
            UpdateExpression="SET z = :z",
            ExpressionAttributeValues={":z": {"N": "123456"}},
        )
        raw_client.update_item(TableName=name, Key=key, UpdateExpression="REMOVE w")
        raw_client.delete_item(TableName=name, Key=key)
        recs = _records(raw_streams_client, arn, 5)
        assert [r["eventName"] for r in recs] == ["INSERT", "MODIFY", "MODIFY", "MODIFY", "REMOVE"]
        assert [r["dynamodb"]["SizeBytes"] for r in recs] == CASES[(view, ranged)]
        assert all("PageBytes" not in r["dynamodb"] for r in recs)
    finally:
        raw_client.delete_table(TableName=name)
        wait_for_deleted(raw_client, name)
