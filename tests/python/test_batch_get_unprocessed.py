# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""BatchGetItem answers part of a batch of large items and names the rest.

Measured on DynamoDB (us-east-1, 2026-12-16 to 2026-12-23, two to four sends
each, items of 389 KB read strongly consistent). A table of 7 to 10 keys named
y0..y9 comes back whole. The count a table returns depends on the key names, so
ExtendDB reads a table of 20 keys or fewer whole and cuts a table of 21 keys or
more: 21 keys return 13 or 14, 30 keys 14 to 16 and 40 keys 16 or 17. Each table
is cut by its own key count: beside 10 keys named y0..y9, 30 keys named b0..b29
with ProjectionExpression `pk` return 12 or 13 and the 10 come back whole. 12
tables of one key, 4 tables of 3 keys and 16 tables of 3 keys with
ProjectionExpression `pk` come back whole; 16 tables of 3 keys without the
projection return 16 in all. Most keys left over by a table's own cut are
charged a minimum read, and a table whose keys are all left over appears
in neither Responses nor ConsumedCapacity. The keys left over come back in
UnprocessedKeys under their table, with the table's request fields, and
sending them again until none is left returns each key once.
"""

from __future__ import annotations

import time

import pytest
from botocore.exceptions import ClientError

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


@pytest.fixture()
def whole_table(table_factory, dynamodb_client):
    name = table_factory()
    for i in range(10):
        _put(
            dynamodb_client, TableName=name, Item={"pk": {"S": f"y{i}"}, "pad": {"S": "x" * LARGE}}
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


@pytest.mark.parametrize("keys", [7, 8, 9, 10])
def test_a_table_of_large_keys_below_the_cut_comes_back_whole(whole_table, dynamodb_client, keys):
    resp = dynamodb_client.batch_get_item(
        RequestItems={whole_table: {"Keys": _keys("y", keys), "ConsistentRead": True}},
        ReturnConsumedCapacity="TOTAL",
    )
    assert len(resp["Responses"][whole_table]) == keys
    assert resp["UnprocessedKeys"] == {}
    assert resp["ConsumedCapacity"][0]["CapacityUnits"] == 96.0 * keys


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
    assert 16 <= len(got) <= 17
    assert len(got) + len(left["Keys"]) == 40
    assert left.get("ConsistentRead") == consistent
    assert all(len(item["pad"]["S"]) == LARGE for item in got)


@pytest.mark.parametrize("consistent, per_item", [(True, 96.0), (None, 48.0)])
def test_the_keys_left_by_a_large_table_are_charged(
    large_table, dynamodb_client, consistent, per_item
):
    ka = {"Keys": _keys("b", 40)}
    if consistent:
        ka["ConsistentRead"] = True
    resp = dynamodb_client.batch_get_item(
        RequestItems={large_table: ka}, ReturnConsumedCapacity="TOTAL"
    )
    got = len(resp["Responses"][large_table])
    left = len(resp["UnprocessedKeys"][large_table]["Keys"])
    units = resp["ConsumedCapacity"][0]["CapacityUnits"]
    # Each key left over costs up to a minimum read (1.0 strong, 0.5 eventual).
    # The service charged 1652.0 and 1655.0 for 17 read and 23 left strongly,
    # 823.5 for 17 and 23 and 777.0 for 16 and 24 eventually: 15 to 23 of 23.
    minimum = 1.0 if consistent else 0.5
    assert per_item * got + minimum * left * 3 / 5 <= units <= per_item * got + minimum * left


@pytest.mark.parametrize("keys, low, high", [(21, 13, 14), (30, 14, 16)])
def test_a_table_just_over_the_cut_returns_part(large_table, dynamodb_client, keys, low, high):
    resp = dynamodb_client.batch_get_item(
        RequestItems={large_table: {"Keys": _keys("b", keys), "ConsistentRead": True}}
    )
    got = resp["Responses"][large_table]
    left = resp["UnprocessedKeys"][large_table]["Keys"]
    assert low <= len(got) <= high
    assert len(got) + len(left) == keys


def test_each_table_is_cut_by_its_own_key_count(large_table, whole_table, dynamodb_client):
    read = {"ConsistentRead": True, "ProjectionExpression": "pk"}
    resp = dynamodb_client.batch_get_item(
        RequestItems={
            whole_table: {"Keys": _keys("y", 10), **read},
            large_table: {"Keys": _keys("b", 30), **read},
        }
    )
    assert len(resp["Responses"][whole_table]) == 10
    assert whole_table not in resp["UnprocessedKeys"]
    # The service returned 12 and 13 of the 30; one table of 30 keys returns 15 here.
    assert 12 <= len(resp["Responses"][large_table]) <= 15
    assert len(resp["UnprocessedKeys"][large_table]["Keys"]) >= 15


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
    assert 10 <= len(got) < 40
    assert all(set(item) == {"pk"} for item in got)
    assert left["ProjectionExpression"] == "#p"
    assert left["ExpressionAttributeNames"] == {"#p": "pk"}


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


def _tables(table_factory, client, tables, items):
    names = [table_factory() for _ in range(tables)]
    for name in names:
        for i in range(items):
            _put(client, TableName=name, Item={"pk": {"S": f"b{i}"}, "pad": {"S": "x" * LARGE}})
    return names


@pytest.mark.parametrize("tables, items", [(12, 1), (4, 3)])
def test_a_request_over_several_tables_is_not_cut_by_the_bytes_of_all(
    table_factory, dynamodb_client, tables, items
):
    names = _tables(table_factory, dynamodb_client, tables, items)
    resp = dynamodb_client.batch_get_item(
        RequestItems={n: {"Keys": _keys("b", items), "ConsistentRead": True} for n in names}
    )
    assert resp["UnprocessedKeys"] == {}
    assert all(len(resp["Responses"][n]) == items for n in names)


def test_projected_keys_over_16_tables_come_back_whole(table_factory, dynamodb_client):
    names = _tables(table_factory, dynamodb_client, 16, 3)
    resp = dynamodb_client.batch_get_item(
        RequestItems={
            n: {"Keys": _keys("b", 3), "ConsistentRead": True, "ProjectionExpression": "pk"}
            for n in names
        }
    )
    assert resp["UnprocessedKeys"] == {}
    assert sum(len(items) for items in resp["Responses"].values()) == 48


def test_16_tables_of_large_items_return_16_in_all(table_factory, dynamodb_client):
    names = _tables(table_factory, dynamodb_client, 16, 3)
    request = {n: {"Keys": _keys("b", 3), "ConsistentRead": True} for n in names}
    resp = dynamodb_client.batch_get_item(RequestItems=request, ReturnConsumedCapacity="TOTAL")
    assert sum(len(items) for items in resp["Responses"].values()) == 16
    assert sum(len(ka["Keys"]) for ka in resp["UnprocessedKeys"].values()) == 32
    # A key the request total leaves over is not charged.
    assert sum(c["CapacityUnits"] for c in resp["ConsumedCapacity"]) == 16 * 96.0
    # A table with every key left over is in neither Responses nor ConsumedCapacity.
    for name in set(names) - set(resp["Responses"]):
        assert name in resp["UnprocessedKeys"]
        assert name not in {c["TableName"] for c in resp["ConsumedCapacity"]}


def test_two_tables_each_return_every_key_once(table_factory, dynamodb_client):
    names = _tables(table_factory, dynamodb_client, 2, 23)
    seen, calls = _drain(
        dynamodb_client, {n: {"Keys": _keys("b", 23), "ConsistentRead": True} for n in names}
    )
    assert calls > 1
    assert sorted(seen) == sorted([f"b{i}" for i in range(23)] * 2)


def test_absent_keys_among_a_cut_batch_are_resolved_by_the_drain(large_table, dynamodb_client):
    keys = _keys("b", 10) + _keys("absent", 5) + _keys("b", 40)[10:]
    seen, _ = _drain(dynamodb_client, {large_table: {"Keys": keys, "ConsistentRead": True}})
    assert sorted(seen) == sorted(f"b{i}" for i in range(40))


def test_a_table_of_absent_keys_is_listed_with_no_items(table_factory, dynamodb_client):
    name = table_factory()
    resp = dynamodb_client.batch_get_item(
        RequestItems={name: {"Keys": _keys("absent", 2), "ConsistentRead": True}},
        ReturnConsumedCapacity="TOTAL",
    )
    assert resp["Responses"] == {name: []}
    assert resp["ConsumedCapacity"][0]["CapacityUnits"] == 2.0


def test_tables_left_over_by_the_request_total_are_in_neither_answer(
    table_factory, dynamodb_client
):
    names = _tables(table_factory, dynamodb_client, 20, 1)
    resp = dynamodb_client.batch_get_item(
        RequestItems={n: {"Keys": _keys("b", 1), "ConsistentRead": True} for n in names},
        ReturnConsumedCapacity="TOTAL",
    )
    left = set(resp["UnprocessedKeys"])
    assert left
    assert left.isdisjoint(resp["Responses"])
    assert left.isdisjoint(c["TableName"] for c in resp["ConsumedCapacity"])
    assert len(resp["Responses"]) + len(left) == 20
