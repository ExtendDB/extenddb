# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A large item is stored with its index entries and its stream records.

On Amazon DynamoDB an item up to the item size limit is accepted on a table
with any mix of a GSI, an LSI, a stream and TTL, and GetItem, a Query on each
index and the stream all return it. An LSI entry counts toward the limit of
409,600 bytes, so with an LSI projecting every attribute the largest item is
204,800 bytes, with a KEYS_ONLY LSI it is 409,600 less the size of the
partition key and LSI sort key attributes, and with no LSI it is 409,600
(measured in us-east-1 on 2026-12-08, twice for each shape). The tests
write items of 20,000, 60,000 and 100,000 bytes and the largest the shape
allows (409,000 with a KEYS_ONLY LSI), move the index keys of one with
UpdateItem, read every write back, and delete every item. The LSI is read with ConsistentRead; the GSI and the
stream are polled because they are eventually consistent on Amazon DynamoDB.

`EXTENDDB_TEST_TABLE_PREFIX` sets the prefix of the tables' names
(default `extenddb-test-`).
"""

from __future__ import annotations

import math
import os
import time
import uuid

import boto3
import pytest

from conftest import wait_for_active

PREFIX = os.environ.get("EXTENDDB_TEST_TABLE_PREFIX", "extenddb-test-")
EXPIRY = str(int(time.time()) + 30 * 86400)

# name: (LSI projection or None, TTL enabled, sizes)
SHAPES = {
    "lsi-all-ttl": ("ALL", True, [20_000, 60_000, 100_000, 204_800]),
    "lsi-keys-ttl": ("KEYS_ONLY", True, [20_000, 60_000, 100_000, 409_000]),
    "no-lsi": (None, False, [20_000, 60_000, 100_000, 409_600]),
}


def _number_size(number: str) -> int:
    digits = number.lstrip("-")
    whole, _, fraction = digits.partition(".")
    whole, fraction = whole.lstrip("0"), fraction.rstrip("0")
    sign = 1 if number.startswith("-") else 0
    return 1 + math.ceil(len(whole) / 2) + math.ceil(len(fraction) / 2) + sign


def _item(pk: str, size: int, lsi: bool) -> dict:
    """An item of exactly `size` bytes as the service counts them."""
    item = {"pk": {"S": pk}, "sk": {"N": "1"}, "g": {"S": f"g-{pk}"}, "ttl": {"N": EXPIRY}}
    if lsi:
        item["lk"] = {"S": f"l-{pk}"}
    used = 0
    for name, value in item.items():
        (kind, text), = value.items()
        used += len(name) + (len(text.encode()) if kind == "S" else _number_size(text))
    item["data"] = {"S": "x" * (size - used - len("data"))}
    return item


def _streams_client(endpoint_url):
    kwargs: dict = {
        "service_name": "dynamodbstreams",
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    }
    if endpoint_url:
        kwargs["endpoint_url"] = endpoint_url
        if endpoint_url.startswith("https://"):
            kwargs["verify"] = False
    return boto3.client(**kwargs)


@pytest.fixture(scope="module")
def streams_client(endpoint_url):
    return _streams_client(endpoint_url)


@pytest.fixture(scope="module", params=list(SHAPES))
def table(request, dynamodb_client):
    """A table of one shape: pk S and sk N, GSI gsi1 on g (ALL), the LSI
    lsi1 on lk when the shape has one, a NEW_AND_OLD_IMAGES stream, and TTL
    on ttl when the shape has it."""
    projection, ttl, sizes = SHAPES[request.param]
    name = f"{PREFIX}{request.param}-{uuid.uuid4().hex[:8]}"
    definitions = [("pk", "S"), ("sk", "N"), ("g", "S")] + ([("lk", "S")] if projection else [])
    kwargs: dict = {
        "TableName": name,
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [{"AttributeName": a, "AttributeType": t} for a, t in definitions],
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        "GlobalSecondaryIndexes": [
            {
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
        "StreamSpecification": {"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    }
    if projection:
        kwargs["LocalSecondaryIndexes"] = [
            {
                "IndexName": "lsi1",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "lk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": projection},
            }
        ]
    dynamodb_client.create_table(**kwargs)
    try:
        wait_for_active(dynamodb_client, name)
        if ttl:
            dynamodb_client.update_time_to_live(
                TableName=name,
                TimeToLiveSpecification={"Enabled": True, "AttributeName": "ttl"},
            )
        yield name, projection, sizes
    finally:
        dynamodb_client.delete_table(TableName=name)


def _key(item: dict) -> dict:
    return {"pk": item["pk"], "sk": item["sk"]}


def _lsi_image(item: dict, projection: str) -> dict:
    if projection == "ALL":
        return item
    return {name: item[name] for name in ("pk", "sk", "lk")}


def _poll(read, want, timeout: float = 30.0):
    deadline = time.monotonic() + timeout
    while (got := read()) != want and time.monotonic() < deadline:
        time.sleep(0.25)
    return got


def _gsi(client, table: str, g: str) -> list[dict]:
    return client.query(
        TableName=table,
        IndexName="gsi1",
        KeyConditionExpression="g = :g",
        ExpressionAttributeValues={":g": {"S": g}},
    )["Items"]


def _lsi(client, table: str, pk: str) -> list[dict]:
    return client.query(
        TableName=table,
        IndexName="lsi1",
        ConsistentRead=True,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues={":p": {"S": pk}},
    )["Items"]


def _records(streams_client, stream_arn: str) -> list[dict]:
    records = []
    shards = streams_client.describe_stream(StreamArn=stream_arn)["StreamDescription"]["Shards"]
    for shard in shards:
        iterator = streams_client.get_shard_iterator(
            StreamArn=stream_arn, ShardId=shard["ShardId"], ShardIteratorType="TRIM_HORIZON"
        )["ShardIterator"]
        for _ in range(50):
            page = streams_client.get_records(ShardIterator=iterator, Limit=100)
            records += page["Records"]
            iterator = page.get("NextShardIterator")
            if not iterator or not page["Records"]:
                break
    return records


def _events(streams_client, stream_arn: str) -> dict[str, list[tuple]]:
    """Per pk, the (event, new image, old image) of each record in order."""
    by_key: dict[str, list[tuple]] = {}
    for record in _records(streams_client, stream_arn):
        data = record["dynamodb"]
        by_key.setdefault(data["Keys"]["pk"]["S"], []).append(
            (record["eventName"], data.get("NewImage"), data.get("OldImage"))
        )
    return by_key


def test_large_items_are_read_back_from_the_table_its_indexes_and_its_stream(
    dynamodb_client, streams_client, table
):
    name, projection, sizes = table
    expected: dict[str, list[tuple]] = {}
    for size in sizes:
        item = _item(f"p{size}", size, projection is not None)
        dynamodb_client.put_item(TableName=name, Item=item)
        expected[item["pk"]["S"]] = [("INSERT", item, None)]

        got = dynamodb_client.get_item(TableName=name, Key=_key(item), ConsistentRead=True)
        assert got.get("Item") == item, f"GetItem of the {size}-byte item"
        if projection:
            assert _lsi(dynamodb_client, name, item["pk"]["S"]) == [
                _lsi_image(item, projection)
            ], f"lsi1 holds the {size}-byte item"
        found = _poll(lambda: _gsi(dynamodb_client, name, item["g"]["S"]), [item])
        assert found == [item], f"gsi1 holds the {size}-byte item"

    # UpdateItem moves both index keys of the 100,000-byte item.
    old = _item("p100000", 100_000, projection is not None)
    moved = dict(old, g={"S": "g-moved"})
    names = {"#g": "g"}
    values = {":g": {"S": "g-moved"}}
    expression = "SET #g = :g"
    if projection:
        moved["lk"] = {"S": "l-moved"}
        names["#l"] = "lk"
        values[":l"] = {"S": "l-moved"}
        expression += ", #l = :l"
    attributes = dynamodb_client.update_item(
        TableName=name,
        Key=_key(old),
        UpdateExpression=expression,
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=values,
        ReturnValues="ALL_NEW",
    )["Attributes"]
    assert attributes == moved
    expected["p100000"].append(("MODIFY", moved, old))
    assert _poll(lambda: _gsi(dynamodb_client, name, "g-moved"), [moved]) == [moved]
    assert _poll(lambda: _gsi(dynamodb_client, name, old["g"]["S"]), []) == []
    if projection:
        assert _lsi(dynamodb_client, name, "p100000") == [_lsi_image(moved, projection)]

    # DeleteItem of every item removes it from the table and both indexes.
    for size in sizes:
        pk = f"p{size}"
        current = moved if pk == "p100000" else _item(pk, size, projection is not None)
        old_image = dynamodb_client.delete_item(
            TableName=name, Key=_key(current), ReturnValues="ALL_OLD"
        )["Attributes"]
        assert old_image == current, f"DeleteItem of the {size}-byte item"
        expected[pk].append(("REMOVE", None, current))
        got = dynamodb_client.get_item(TableName=name, Key=_key(current), ConsistentRead=True)
        assert "Item" not in got, f"GetItem of the deleted {size}-byte item"
        if projection:
            assert _lsi(dynamodb_client, name, pk) == [], f"lsi1 after the delete of {pk}"
        assert _poll(lambda: _gsi(dynamodb_client, name, current["g"]["S"]), []) == []

    stream_arn = dynamodb_client.describe_table(TableName=name)["Table"]["LatestStreamArn"]
    events = _poll(lambda: _events(streams_client, stream_arn), expected)
    assert sorted(events) == sorted(expected), "a record for every item"
    for pk, want in expected.items():
        assert events[pk] == want, f"the records of {pk}"
