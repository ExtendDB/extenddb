# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the item that takes a Query or Scan page past
1 MB.

A page evaluates items until the bytes it has evaluated pass 1,048,576. The
item that takes it past is kept and the page ends on it. Four items of
360,000 bytes therefore give a first page of three, and fourteen items of
100,000 bytes give a first page of eleven. An item that brings the page to
1,048,575 or 1,048,576 bytes ends it too. Between about 1,024 and 256 bytes
below 1,048,576 the service ends the page on that item on some requests and
on the next item on others, so these tests stay out of that range.

The expected values were measured on the service (2026-12-18 and 2026-12-23,
two requests each, same answer). A Scan that ends on the crossing item always
has a LastEvaluatedKey. A Query whose key condition ends the range on the
crossing item has none. Whether a Query that crosses on the last item of an
open range has one depends on the table's storage, with or without a `Limit`
met on that item, so these tests do not assert it.

Dual-target: EXTENDDB_TEST_ENDPOINT selects an extenddb server; unset, the
tests run against the live service with the default credential chain.
"""

from __future__ import annotations

import pytest

from conftest import scoped_table

KEY_NAMES = ("pk", "sk", "g", "d")


def _item(sort_key, size, pk="p"):
    """An item whose documented size is `size` bytes."""
    pad = size - sum(len(n) for n in KEY_NAMES) - len(pk) - len(sort_key) - len("x")
    return {
        "pk": {"S": pk},
        "sk": {"S": sort_key},
        "g": {"S": "x"},
        "d": {"S": "y" * pad},
    }


def _fill(client):
    attrs = [{"AttributeName": n, "AttributeType": "S"} for n in ("pk", "sk", "g")]
    keys = [
        {"AttributeName": "pk", "KeyType": "HASH"},
        {"AttributeName": "sk", "KeyType": "RANGE"},
    ]
    return scoped_table(
        client,
        attribute_definitions=attrs,
        key_schema=keys,
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gix",
                "KeySchema": [
                    {"AttributeName": "g", "KeyType": "HASH"},
                    {"AttributeName": "sk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    )


@pytest.fixture(scope="module")
def four(dynamodb_client):
    with _fill(dynamodb_client) as name:
        for i in range(1, 5):
            dynamodb_client.put_item(TableName=name, Item=_item(f"k{i:02}", 360_000))
        yield name


@pytest.fixture(scope="module")
def fourteen(dynamodb_client):
    with _fill(dynamodb_client) as name:
        for i in range(1, 15):
            dynamodb_client.put_item(TableName=name, Item=_item(f"k{i:02}", 100_000))
        yield name


def _pages(call, **args):
    """Every page of a read: `(sort keys, Count, ScannedCount, LastEvaluatedKey sort key)`."""
    pages, start = [], None
    for _ in range(8):
        extra = {"ExclusiveStartKey": start} if start else {}
        response = call(**{**args, **extra})
        start = response.get("LastEvaluatedKey")
        pages.append(
            (
                [i["sk"]["S"] for i in response.get("Items", [])],
                response["Count"],
                response["ScannedCount"],
                start["sk"]["S"] if start else None,
            )
        )
        if not start:
            return pages
    raise AssertionError(f"more than 8 pages: {pages}")


def _ks(*sort_keys):
    return list(sort_keys)


P = {":p": {"S": "p"}}
G = {":p": {"S": "x"}}
THREE = (_ks("k01", "k02", "k03"), 3, 3, "k03")
LAST = (_ks("k04"), 1, 1, None)


@pytest.mark.parametrize("consistent", [False, True])
def test_a_query_keeps_the_item_that_passes_1_mb(dynamodb_client, four, consistent):
    pages = _pages(
        dynamodb_client.query,
        TableName=four,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues=P,
        ConsistentRead=consistent,
    )
    assert pages == [THREE, LAST]
    # The page is charged for the three items it evaluated.
    response = dynamodb_client.query(
        TableName=four,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues=P,
        ConsistentRead=consistent,
        ReturnConsumedCapacity="TOTAL",
    )
    assert response["ConsumedCapacity"]["CapacityUnits"] == (264.0 if consistent else 132.0)


@pytest.mark.parametrize("total", [1_048_576, 1_048_575])
def test_a_page_ends_on_the_item_that_brings_it_to_1_mb(dynamodb_client, total):
    # Measured 2026-12-23: three items of 349,525, 349,525 and the rest of
    # `total` bytes, then two of 1,000 bytes.
    with _fill(dynamodb_client) as name:
        for i, size in enumerate((349_525, 349_525, total - 699_050)):
            dynamodb_client.put_item(TableName=name, Item=_item(f"k{i + 1:02}", size))
        for i in (4, 5):
            dynamodb_client.put_item(TableName=name, Item=_item(f"k{i:02}", 1_000))
        pages = _pages(
            dynamodb_client.query,
            TableName=name,
            KeyConditionExpression="pk = :p",
            ExpressionAttributeValues=P,
        )
        assert pages == [THREE, (_ks("k04", "k05"), 2, 2, None)]


def test_a_query_with_a_projection_counts_the_item_before_it(dynamodb_client, four):
    pages = _pages(
        dynamodb_client.query,
        TableName=four,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues=P,
        ProjectionExpression="pk, sk",
    )
    assert pages == [THREE, LAST]


def test_a_descending_query_keeps_the_item_that_passes_1_mb(dynamodb_client, four):
    pages = _pages(
        dynamodb_client.query,
        TableName=four,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues=P,
        ScanIndexForward=False,
    )
    assert pages == [(_ks("k04", "k03", "k02"), 3, 3, "k02"), (_ks("k01"), 1, 1, None)]


def test_a_query_that_ends_its_range_on_that_item_has_no_key(dynamodb_client, four):
    values = {**P, ":a": {"S": "k03"}, ":b": {"S": "k02"}, ":c": {"S": "k04"}, ":e": {"S": "k01"}}
    for condition in (
        "pk = :p AND sk <= :a",
        "pk = :p AND sk < :c",
        "pk = :p AND sk BETWEEN :e AND :a",
        "pk = :p AND sk BETWEEN :b AND :c",
    ):
        names = {":p", *(v for v in (":a", ":b", ":c", ":e") if v in condition)}
        pages = _pages(
            dynamodb_client.query,
            TableName=four,
            KeyConditionExpression=condition,
            ExpressionAttributeValues={k: values[k] for k in names},
        )
        assert len(pages) == 1 and pages[0][3] is None, condition
        assert pages[0][1] == 3, condition


def test_a_query_of_an_index_keeps_the_item_that_passes_1_mb(dynamodb_client, four):
    pages = _pages(
        dynamodb_client.query,
        TableName=four,
        IndexName="gix",
        KeyConditionExpression="g = :p",
        ExpressionAttributeValues=G,
    )
    assert pages == [THREE, LAST]


def test_a_filter_that_matches_nothing_still_counts_the_item(dynamodb_client, fourteen):
    pages = _pages(
        dynamodb_client.query,
        TableName=fourteen,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues={**P, ":z": {"S": "none"}},
        FilterExpression="d = :z",
    )
    assert [(p[1], p[2], p[3]) for p in pages] == [(0, 11, "k11"), (0, 3, None)]


def test_a_count_query_counts_the_item_that_passes_1_mb(dynamodb_client, fourteen):
    pages = _pages(
        dynamodb_client.query,
        TableName=fourteen,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues=P,
        Select="COUNT",
    )
    assert [(p[1], p[2], p[3]) for p in pages] == [(11, 11, "k11"), (3, 3, None)]


def test_a_query_from_a_start_key_keeps_the_item_that_passes_1_mb(dynamodb_client, fourteen):
    pages = _pages(
        dynamodb_client.query,
        TableName=fourteen,
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues=P,
        ExclusiveStartKey={"pk": {"S": "p"}, "sk": {"S": "k02"}},
    )
    assert pages[0][0] == [f"k{i:02}" for i in range(3, 14)]
    assert pages[0][3] == "k13"


@pytest.mark.parametrize("index", [None, "gix"])
def test_a_scan_keeps_the_item_that_passes_1_mb(dynamodb_client, four, index):
    extra = {"IndexName": index} if index else {}
    pages = _pages(dynamodb_client.scan, TableName=four, **extra)
    assert pages == [THREE, LAST]


def test_a_scan_ending_on_that_item_has_a_key(dynamodb_client, four):
    start = {"pk": {"S": "p"}, "sk": {"S": "k01"}}
    pages = _pages(dynamodb_client.scan, TableName=four, ExclusiveStartKey=start)
    assert pages[0] == (_ks("k02", "k03", "k04"), 3, 3, "k04")


def test_a_scan_with_a_filter_or_a_count_counts_the_item(dynamodb_client, four):
    filtered = _pages(
        dynamodb_client.scan,
        TableName=four,
        FilterExpression="d = :z",
        ExpressionAttributeValues={":z": {"S": "none"}},
    )
    assert [(p[1], p[2], p[3]) for p in filtered] == [(0, 3, "k03"), (0, 1, None)]
    counted = _pages(dynamodb_client.scan, TableName=four, Select="COUNT")
    assert [(p[1], p[2], p[3]) for p in counted] == [(3, 3, "k03"), (1, 1, None)]


def test_a_limit_met_on_the_crossing_item_of_an_open_range_keeps_the_item(dynamodb_client, four):
    response = dynamodb_client.query(
        TableName=four,
        KeyConditionExpression="pk = :p AND sk >= :a",
        ExpressionAttributeValues={**P, ":a": {"S": "k02"}},
        Limit=3,
    )
    assert [i["sk"]["S"] for i in response["Items"]] == ["k02", "k03", "k04"]
    assert (response["Count"], response["ScannedCount"]) == (3, 3)


def test_a_page_ending_on_the_last_row_of_a_chunk_leaves_no_item_behind(dynamodb_client):
    # 129 items of about 8.2 KB: the cut falls on the 127th or 128th item.
    with _fill(dynamodb_client) as name:
        for i in range(129):
            dynamodb_client.put_item(TableName=name, Item=_item(f"k{i:03}", 8_200))
        for forward in (True, False):
            pages = _pages(
                dynamodb_client.query,
                TableName=name,
                KeyConditionExpression="pk = :p",
                ExpressionAttributeValues=P,
                ScanIndexForward=forward,
            )
            keys = [k for page in pages for k in page[0]]
            assert len(pages) == 2 and pages[0][3] is not None
            assert sorted(keys) == [f"k{i:03}" for i in range(129)]


def test_a_partiql_page_ends_on_the_crossing_item_that_ends_its_partition(dynamodb_client):
    # Measured 2026-12-18: the page holds all of p1 (three items of about
    # 380 KB, the third past 1 MB) and none of p2, with a NextToken.
    with _fill(dynamodb_client) as name:
        for pk in ("p1", "p2"):
            for i in range(1, 4):
                dynamodb_client.put_item(TableName=name, Item=_item(f"k{i:02}", 380_010, pk))
        statement = f"SELECT pk, sk FROM \"{name}\" WHERE pk IN ['p1', 'p2']"
        first = dynamodb_client.execute_statement(Statement=statement)
        assert [(i["pk"]["S"], i["sk"]["S"]) for i in first["Items"]] == [
            ("p1", "k01"),
            ("p1", "k02"),
            ("p1", "k03"),
        ]
        assert "NextToken" in first
        second = dynamodb_client.execute_statement(Statement=statement, NextToken=first["NextToken"])
        assert [i["pk"]["S"] for i in second["Items"]] == ["p2"] * 3
