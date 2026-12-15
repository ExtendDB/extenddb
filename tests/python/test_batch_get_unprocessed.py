# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""BatchGetItem answers part of a batch of large items and names the rest.

Measured on DynamoDB (us-east-1, 2026-12-15, two sends each): items of 389 KB
came back whole up to 8 keys, 9 of 10, 10 of 12, 11 of 16 and 16 or 17 of 45.
Every request under 2.4 MB came back whole. The keys left over come back in
UnprocessedKeys under their table, with the table's request fields, and
sending them again until none is left returns each key once. Which keys DynamoDB
leaves over, and how many, change from one send to the next, so these tests
assert only what holds on every send.
"""

from __future__ import annotations

import pytest

LARGE = 389_120
SMALL = 10_240


@pytest.fixture()
def large_table(table_factory, dynamodb_client):
    name = table_factory()
    for i in range(40):
        dynamodb_client.put_item(
            TableName=name, Item={"pk": {"S": f"b{i}"}, "pad": {"S": "x" * LARGE}}
        )
    return name


def _keys(prefix, count):
    return [{"pk": {"S": f"{prefix}{i}"}} for i in range(count)]


def _drain(client, request):
    """Send the request until UnprocessedKeys is empty, return the pks and the call count."""
    seen: list[str] = []
    calls = 0
    while request:
        resp = client.batch_get_item(RequestItems=request)
        calls += 1
        for items in resp["Responses"].values():
            seen += [item["pk"]["S"] for item in items]
        request = resp["UnprocessedKeys"]
        assert calls < 100
    return seen, calls


def test_large_items_within_the_limit_come_back_whole(large_table, dynamodb_client):
    resp = dynamodb_client.batch_get_item(
        RequestItems={large_table: {"Keys": _keys("b", 6), "ConsistentRead": True}}
    )
    assert len(resp["Responses"][large_table]) == 6
    assert resp["UnprocessedKeys"] == {}


def test_small_items_come_back_whole(table_factory, dynamodb_client):
    name = table_factory()
    for i in range(100):
        dynamodb_client.put_item(
            TableName=name, Item={"pk": {"S": f"s{i}"}, "pad": {"S": "x" * SMALL}}
        )
    resp = dynamodb_client.batch_get_item(
        RequestItems={name: {"Keys": _keys("s", 100), "ConsistentRead": True}}
    )
    assert len(resp["Responses"][name]) == 100
    assert resp["UnprocessedKeys"] == {}


@pytest.mark.parametrize("consistent", [True, None])
def test_large_items_beyond_the_limit_return_part(large_table, dynamodb_client, consistent):
    ka = {"Keys": _keys("b", 40)}
    if consistent:
        ka["ConsistentRead"] = True
    resp = dynamodb_client.batch_get_item(RequestItems={large_table: ka})
    got = resp["Responses"][large_table]
    left = resp["UnprocessedKeys"][large_table]
    assert 0 < len(got) < 40
    assert len(got) + len(left["Keys"]) == 40
    assert left.get("ConsistentRead") == consistent
    assert all(len(item["pad"]["S"]) == LARGE for item in got)


def test_sending_unprocessed_keys_again_returns_each_key_once(large_table, dynamodb_client):
    seen, calls = _drain(
        dynamodb_client, {large_table: {"Keys": _keys("b", 40), "ConsistentRead": True}}
    )
    assert sorted(seen) == sorted(f"b{i}" for i in range(40))
    assert calls > 1


def test_unprocessed_keys_carry_the_projection(large_table, dynamodb_client):
    resp = dynamodb_client.batch_get_item(
        RequestItems={
            large_table: {
                "Keys": _keys("b", 40),
                "ProjectionExpression": "#p",
                "ExpressionAttributeNames": {"#p": "pk"},
            }
        }
    )
    got = resp["Responses"][large_table]
    left = resp["UnprocessedKeys"][large_table]
    # The size counts the item read, not the projected answer.
    assert 0 < len(got) < 40
    assert all(set(item) == {"pk"} for item in got)
    assert left["ProjectionExpression"] == "#p"
    assert left["ExpressionAttributeNames"] == {"#p": "pk"}


def test_each_table_gets_a_share_of_the_limit(table_factory, dynamodb_client):
    a, b = table_factory(), table_factory()
    for name in (a, b):
        for i in range(23):
            dynamodb_client.put_item(
                TableName=name, Item={"pk": {"S": f"b{i}"}, "pad": {"S": "x" * LARGE}}
            )
    resp = dynamodb_client.batch_get_item(
        RequestItems={n: {"Keys": _keys("b", 23), "ConsistentRead": True} for n in (a, b)}
    )
    for name in (a, b):
        assert resp["Responses"][name]
        assert resp["UnprocessedKeys"][name]["Keys"]
