# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""BatchGetItem answers part of a batch of large items and names the rest.

Measured on DynamoDB (us-east-1, 2026-12-15, two to four sends each): items of
389 KB came back whole up to 8 keys, 9 of 10, 10 of 12, 11 of 16 and 16 or 17
of 45. Items of 200 KB came back 16 of 20 in seven sends of eight. Every
request under 2.4 MB came back whole. The keys left over come back in
UnprocessedKeys under their table, with the table's request fields, and
sending them again until none is left returns each key once. Which keys DynamoDB
leaves over, and how many, change from one send to the next, so these tests
assert only what holds on every send. The tests marked extenddb_only pin the
one fixed point ExtendDB uses (3,500,000 bytes of items read, counted before
the projection) and are skipped against DynamoDB.
"""

from __future__ import annotations

import os
import time

import pytest
from botocore.exceptions import ClientError

_extenddb_only = pytest.mark.skipif(
    os.environ.get("EXTENDDB_VALIDATION_MODE", "").lower() == "true",
    reason="extenddb_only: pins the fixed point ExtendDB uses",
)

LARGE = 389_120
SMALL = 10_240


def _put(client, **kwargs):
    """PutItem, sent again after a ThrottlingException: CI enables throttling and
    each 389 KB item costs 380 write units."""
    for attempt in range(10):
        try:
            return client.put_item(**kwargs)
        except ClientError as e:
            if e.response["Error"]["Code"] != "ThrottlingException" or attempt == 9:
                raise
            time.sleep(0.5 * (attempt + 1))
    raise AssertionError("unreachable")


@pytest.fixture()
def large_table(table_factory, dynamodb_client):
    name = table_factory()
    for i in range(40):
        _put(
            dynamodb_client, TableName=name, Item={"pk": {"S": f"b{i}"}, "pad": {"S": "x" * LARGE}}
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
        RequestItems={large_table: {"Keys": _keys("b", 8), "ConsistentRead": True}}
    )
    assert len(resp["Responses"][large_table]) == 8
    assert resp["UnprocessedKeys"] == {}


def test_small_items_come_back_whole(table_factory, dynamodb_client):
    name = table_factory()
    for i in range(100):
        _put(
            dynamodb_client, TableName=name, Item={"pk": {"S": f"s{i}"}, "pad": {"S": "x" * SMALL}}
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
            _put(
                dynamodb_client,
                TableName=name,
                Item={"pk": {"S": f"b{i}"}, "pad": {"S": "x" * LARGE}},
            )
    resp = dynamodb_client.batch_get_item(
        RequestItems={n: {"Keys": _keys("b", 23), "ConsistentRead": True} for n in (a, b)}
    )
    for name in (a, b):
        assert resp["Responses"][name]
        assert resp["UnprocessedKeys"][name]["Keys"]


@_extenddb_only
def test_the_fixed_point_cuts_after_3_5_mb_of_items(large_table, dynamodb_client):
    # 9 items of 389 KB are the first to reach 3,500,000 bytes.
    resp = dynamodb_client.batch_get_item(
        RequestItems={large_table: {"Keys": _keys("b", 10), "ConsistentRead": True}}
    )
    assert len(resp["Responses"][large_table]) == 9
    assert len(resp["UnprocessedKeys"][large_table]["Keys"]) == 1


def test_a_cut_batch_is_not_charged_for_the_keys_left_over(large_table, dynamodb_client):
    resp = dynamodb_client.batch_get_item(
        RequestItems={large_table: {"Keys": _keys("b", 40), "ConsistentRead": True}},
        ReturnConsumedCapacity="TOTAL",
    )
    got = len(resp["Responses"][large_table])
    units = resp["ConsumedCapacity"][0]["CapacityUnits"]
    assert 0 < got < 40
    # A strongly consistent read of one item of 389 KB is 96 units.
    assert got * 96 <= units < (got + 1) * 96


def test_unprocessed_keys_carry_attributes_to_get(large_table, dynamodb_client):
    resp = dynamodb_client.batch_get_item(
        RequestItems={large_table: {"Keys": _keys("b", 40), "AttributesToGet": ["pk"]}}
    )
    assert all(set(item) == {"pk"} for item in resp["Responses"][large_table])
    assert resp["UnprocessedKeys"][large_table]["AttributesToGet"] == ["pk"]


@pytest.mark.parametrize("bad", [{"pk": {"N": "1"}}, {"pk": {"S": "x" * 2049}}])
def test_a_bad_key_behind_the_cut_is_refused_before_any_read(large_table, dynamodb_client, bad):
    keys = _keys("b", 39) + [bad]
    with pytest.raises(ClientError) as exc:
        dynamodb_client.batch_get_item(RequestItems={large_table: {"Keys": keys}})
    assert exc.value.response["Error"]["Code"] == "ValidationException"


def test_two_tables_each_return_every_key_once(table_factory, dynamodb_client):
    a, b = table_factory(), table_factory()
    for name in (a, b):
        for i in range(23):
            _put(
                dynamodb_client,
                TableName=name,
                Item={"pk": {"S": f"b{i}"}, "pad": {"S": "x" * LARGE}},
            )
    request = {n: {"Keys": _keys("b", 23), "ConsistentRead": True} for n in (a, b)}
    resp = dynamodb_client.batch_get_item(RequestItems=request)
    assert resp["UnprocessedKeys"]
    seen = {a: [], b: []}
    while request:
        for name, items in resp["Responses"].items():
            seen[name] += [item["pk"]["S"] for item in items]
        request = resp["UnprocessedKeys"]
        if request:
            resp = dynamodb_client.batch_get_item(RequestItems=request)
    for name in (a, b):
        assert sorted(seen[name]) == sorted(f"b{i}" for i in range(23))


def test_absent_keys_among_a_cut_batch_are_resolved_by_the_drain(large_table, dynamodb_client):
    keys = _keys("b", 10) + _keys("absent", 5) + _keys("b", 40)[10:]
    seen, _ = _drain(dynamodb_client, {large_table: {"Keys": keys, "ConsistentRead": True}})
    assert sorted(seen) == sorted(f"b{i}" for i in range(40))


def test_a_table_with_every_key_left_over_holds_no_empty_answer(table_factory, dynamodb_client):
    tables = [table_factory() for _ in range(12)]
    for name in tables:
        _put(dynamodb_client, TableName=name, Item={"pk": {"S": "b0"}, "pad": {"S": "x" * LARGE}})
    resp = dynamodb_client.batch_get_item(
        RequestItems={n: {"Keys": _keys("b", 1), "ConsistentRead": True} for n in tables}
    )
    # Every key exists, so a table in Responses holds its item.
    assert all(resp["Responses"][name] for name in resp["Responses"])
    assert set(resp["Responses"]) | set(resp["UnprocessedKeys"]) == set(tables)
    for name in resp["UnprocessedKeys"]:
        assert name not in resp["Responses"]


@_extenddb_only
def test_the_last_tables_by_name_are_left_over_first(table_factory, dynamodb_client):
    tables = sorted(table_factory() for _ in range(12))
    for name in tables:
        _put(dynamodb_client, TableName=name, Item={"pk": {"S": "b0"}, "pad": {"S": "x" * LARGE}})
    resp = dynamodb_client.batch_get_item(
        RequestItems={n: {"Keys": _keys("b", 1), "ConsistentRead": True} for n in tables}
    )
    assert sorted(resp["Responses"]) == tables[:9]
    assert sorted(resp["UnprocessedKeys"]) == tables[9:]
