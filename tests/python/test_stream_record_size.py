# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""SizeBytes of a stream record is the size of Keys plus each image it carries.

Measured on Amazon DynamoDB Streams in us-east-1 on 2026-12-18, twice for every
view type, with one item written, changed three times and deleted. A record
with no image (KEYS_ONLY, or the side a view type leaves out) counts Keys alone.
The value shapes, key types and write operations after them were measured the
same day, each twice with the same result, on a NEW_AND_OLD_IMAGES stream.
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
    finally:
        raw_client.delete_table(TableName=name)
        wait_for_deleted(raw_client, name)


S = lambda v: {"S": v}
N = lambda v: {"N": v}
# (key number, item members, SizeBytes of the INSERT and of the REMOVE after it).
# The key is "k<number>\u00e9", so the number is part of the size.
SHAPES = [
    (1, {"a": S("h\u00e9llo\u4e16\u754c\U0001F600")}, 29),
    (2, {"a": S("")}, 13),
    (4, {"a": N("-1.5")}, 17),
    (8, {"a": N("12345678901234567890123456789012345678")}, 33),
    (10, {"a": N("9.9999999999999999999999999999999999999E+125")}, 35),
    (13, {"a": {"B": b"\x00\x01\x02\x03\x04\x05"}}, 21),
    (15, {"a": {"BOOL": True}}, 16),
    (16, {"a": {"NULL": True}}, 16),
    (18, {"a": {"L": [S("ab"), N("5"), {"BOOL": False}, {"NULL": True}, {"L": [S("z")]}]}}, 34),
    (19, {"a": {"M": {}}}, 18),
    (20, {"a": {"M": {"k": S("v"), "m2": {"M": {"q": N("42")}}, "l": {"L": [N("1")]}}}}, 39),
    (21, {"a": {"SS": ["a", "bcd"]}}, 19),
    (22, {"a": {"NS": ["1", "22.5", "-3"]}}, 23),
    (23, {"a": {"BS": [b"\x00\x01", b"\x02\x03\x04\x05"]}}, 21),
    (24, {"\u00e9\u4e16": S("v")}, 20),
    (26, {"a": S("x"), "b": N("1"), "c": {"BOOL": True}, "d": {"SS": ["p"]}}, 23),
]


def _new_stream_table(raw_client, key_type, ranged=False):
    name = unique_name("strsize")
    schema = [{"AttributeName": "pk", "KeyType": "HASH"}]
    attrs = [{"AttributeName": "pk", "AttributeType": key_type}]
    if ranged:
        schema.append({"AttributeName": "sk", "KeyType": "RANGE"})
        attrs.append({"AttributeName": "sk", "AttributeType": "S"})
    raw_client.create_table(
        TableName=name,
        KeySchema=schema,
        AttributeDefinitions=attrs,
        BillingMode="PAY_PER_REQUEST",
        StreamSpecification={"StreamEnabled": True, "StreamViewType": "NEW_AND_OLD_IMAGES"},
    )
    wait_for_active(raw_client, name)
    return name, raw_client.describe_table(TableName=name)["Table"]["LatestStreamArn"]


def _drop(raw_client, name):
    raw_client.delete_table(TableName=name)
    wait_for_deleted(raw_client, name)


def _sizes_by_key(streams, arn, count):
    by_key = {}
    for r in _records(streams, arn, count):
        k = r["dynamodb"]["Keys"]["pk"]
        by_key.setdefault(next(iter(k.values())), []).append((r["eventName"], r["dynamodb"]["SizeBytes"]))
    return by_key


def test_size_bytes_of_each_value_shape(raw_client, raw_streams_client):
    name, arn = _new_stream_table(raw_client, "S")
    try:
        for number, item, _ in SHAPES:
            key = {"pk": S(f"k{number}\u00e9")}
            raw_client.put_item(TableName=name, Item={**item, **key})
            raw_client.delete_item(TableName=name, Key=key)
        got = _sizes_by_key(raw_streams_client, arn, 2 * len(SHAPES))
        for number, _, size in SHAPES:
            assert got[f"k{number}\u00e9"] == [("INSERT", size), ("REMOVE", size)], number
    finally:
        _drop(raw_client, name)


def test_size_bytes_of_each_write_operation(raw_client, raw_streams_client):
    name, arn = _new_stream_table(raw_client, "S")
    q = f'"{name}"'
    try:
        def key(n):
            return {"pk": S(f"k{n}\u00e9")}

        raw_client.update_item(TableName=name, Key=key(28), UpdateExpression="SET a = :v",
                               ExpressionAttributeValues={":v": N("1")})
        raw_client.update_item(
            TableName=name, Key=key(28),
            UpdateExpression="ADD a :v SET l = list_append(if_not_exists(l, :e), :l)",
            ExpressionAttributeValues={":v": N("100"), ":e": {"L": []}, ":l": {"L": [S("q")]}})
        raw_client.update_item(TableName=name, Key=key(28), UpdateExpression="REMOVE a")
        raw_client.delete_item(TableName=name, Key=key(28))
        raw_client.batch_write_item(RequestItems={name: [
            {"PutRequest": {"Item": {**key(31), "a": S("b1")}}},
            {"PutRequest": {"Item": {**key(32), "a": N("7")}}}]})
        raw_client.batch_write_item(RequestItems={name: [{"DeleteRequest": {"Key": key(31)}}]})
        raw_client.transact_write_items(TransactItems=[
            {"Put": {"TableName": name, "Item": {**key(33), "a": S("t1")}}},
            {"Update": {"TableName": name, "Key": key(32), "UpdateExpression": "SET a = :v",
                        "ExpressionAttributeValues": {":v": S("t2")}}}])
        raw_client.transact_write_items(TransactItems=[
            {"Delete": {"TableName": name, "Key": key(32)}}, {"Delete": {"TableName": name, "Key": key(33)}}])
        raw_client.execute_statement(Statement=f"INSERT INTO {q} VALUE {{'pk': 'k34\u00e9', 'a': 'pq'}}")
        raw_client.execute_statement(Statement=f"UPDATE {q} SET a = 'pq2' WHERE pk = 'k34\u00e9'")
        raw_client.execute_statement(Statement=f"DELETE FROM {q} WHERE pk = 'k34\u00e9'")
        got = _sizes_by_key(raw_streams_client, arn, 15)
        assert got["k28\u00e9"] == [("INSERT", 17), ("MODIFY", 34), ("MODIFY", 37), ("REMOVE", 20)]
        assert got["k31\u00e9"] == [("INSERT", 17), ("REMOVE", 17)]
        assert got["k32\u00e9"] == [("INSERT", 17), ("MODIFY", 27), ("REMOVE", 17)]
        assert got["k33\u00e9"] == [("INSERT", 17), ("REMOVE", 17)]
        assert got["k34\u00e9"] == [("INSERT", 17), ("MODIFY", 28), ("REMOVE", 18)]
    finally:
        _drop(raw_client, name)


@pytest.mark.parametrize(
    "key_type,key,item,size",
    [
        ("N", N("0.5"), {"a": S("hello")}, 14),
        ("N", N("1.5"), {"a": S("x"), "b": N("1"), "c": {"BOOL": True}, "d": {"SS": ["p"]}}, 19),
        ("B", {"B": b"\x00\x01\x02"}, {"a": S("hello")}, 22),
        ("B", {"B": b"\x00\x01\x02"}, {"a": S("x"), "b": N("1"), "c": {"BOOL": True}, "d": {"SS": ["p"]}}, 25),
    ],
    ids=["n-small", "n-multi", "b-small", "b-multi"],
)
def test_size_bytes_of_a_number_or_binary_key(raw_client, raw_streams_client, key_type, key, item, size):
    name, arn = _new_stream_table(raw_client, key_type, ranged=key_type == "B")
    try:
        k = {"pk": key, **({"sk": S("s")} if key_type == "B" else {})}
        raw_client.put_item(TableName=name, Item={**item, **k})
        raw_client.delete_item(TableName=name, Key=k)
        recs = _records(raw_streams_client, arn, 2)
        assert [(r["eventName"], r["dynamodb"]["SizeBytes"]) for r in recs] == [
            ("INSERT", size),
            ("REMOVE", size),
        ]
    finally:
        _drop(raw_client, name)
