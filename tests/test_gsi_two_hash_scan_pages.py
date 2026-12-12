# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Scan of a GSI with two or more HASH attributes, followed over every page.

Amazon DynamoDB returns every item of such an index over the pages of a Scan,
with or without a Limit, in the order of the Scan without one. A parallel Scan
puts every item in exactly one segment, the items of one index key in the same
segment. A FilterExpression or Select COUNT with a Limit counts every item.
Measured 2026-12-10 on four runs of these cases. On one run the index with four
HASH attributes and a RANGE attribute skipped 3 or 4 of its 15 items after the
first page of its Scans with Limit 1, 3 and 5 and of its parallel Scan; every
other index returned every item on every run.

The index stores the HASH values of an item as one key text, so a page cursor
built from the first HASH attribute alone does not resume where the page ended
(#1083). The stored key starts with a digit. A first HASH text that sorts above
it (an S value starting with a letter) ends the Scan early; one that sorts below
it (an N value, the base64 text of a B value such as "/w==", an S value starting
with a digit or punctuation) returns the first page again without end. A Scan without a
Limit resumes from that cursor too once the index holds more items than one
storage read returns (128), so the table with a sort key holds 150 items.
"""

from __future__ import annotations

from contextlib import contextmanager

import pytest

from conftest import _is_real_dynamodb, _paginate, scoped_table, wait_for_gsi_items

# Attribute types of the index key attributes.
TYPES = {"ga": "S", "gb": "N", "gc": "B", "gd": "S", "r": "N"}
# Index name -> key schema: HASH attributes, then RANGE attributes.
INDEXES = {
    "two-hash": (("ga", "gb"), ()),
    "two-hash-range": (("ga", "gb"), ("r",)),
    "binary-first": (("gc", "ga"), ()),
    "three-hash": (("ga", "gb", "gc"), ()),
    "four-hash-range": (("ga", "gb", "gc", "gd"), ("r",)),
}
# Table -> (sort key of the base table or None, item count, indexes).
TABLES = {
    "hash-only": (None, 15, list(INDEXES)),
    "sort-key": ("sk", 150, ["two-hash", "binary-first"]),
}
CASES = [pytest.param(t, i, id=f"{t}-{i}") for t, (_, _, ixs) in TABLES.items() for i in ixs]
# B values whose base64 texts are "AA==", "/w==" and "YQ==": "/" sorts below
# the digit a stored key starts with, "A" and "Y" above it.
BINARY = (b"\x00", b"\xff", b"a")


def _items(sort_key: str | None, count: int) -> dict[tuple, dict]:
    """Base key -> item. Consecutive items share ga and gb, so most index keys
    hold several items."""
    items = {}
    for n in range(count):
        item = {
            "pk": {"S": f"p{n // 3 if sort_key else n:03d}"},
            "ga": {"S": "abc"[n // 4 % 3]},
            "gb": {"N": ("0", "1", "10", "2")[n // 2 % 4]},
            "gc": {"B": BINARY[n % 3]},
            "gd": {"S": "xy"[n % 2]},
            "r": {"N": str(n)},
            "v": {"N": str(n % 2)},
        }
        if sort_key:
            item[sort_key] = {"N": str(n % 3)}
        items[_base_key(item)] = item
    return items


def _base_key(item: dict) -> tuple:
    return (item["pk"]["S"], item.get("sk", {}).get("N"))


def _index_key(item: dict, index: str) -> tuple:
    hashes, _ = INDEXES[index]
    return tuple(next(iter(item[a].values())) for a in hashes)


def _keys(pages: list[dict]) -> list[tuple]:
    assert "LastEvaluatedKey" not in pages[-1], f"still paging after {len(pages)} pages"
    return [_base_key(item) for page in pages for item in page["Items"]]


def _scan(client, table: dict, **kwargs) -> list[dict]:
    """Every page of the Scan. Bounded at one page per item and two more, so
    a cursor that does not advance fails instead of paging without end."""
    return _paginate(client, "scan", max_pages=len(table["items"]) + 2, TableName=table["name"], **kwargs)


@contextmanager
def _table(client, table_id: str):
    sort_key, count, indexes = TABLES[table_id]
    key_schema = [{"AttributeName": "pk", "KeyType": "HASH"}]
    attrs = {"pk": "S"}
    if sort_key:
        key_schema.append({"AttributeName": sort_key, "KeyType": "RANGE"})
        attrs[sort_key] = "N"
    gsis = []
    for index in indexes:
        hashes, ranges = INDEXES[index]
        attrs.update((a, TYPES[a]) for a in hashes + ranges)
        gsis.append({
            "IndexName": index,
            "KeySchema": [{"AttributeName": a, "KeyType": "HASH"} for a in hashes]
            + [{"AttributeName": a, "KeyType": "RANGE"} for a in ranges],
            "Projection": {"ProjectionType": "ALL"},
        })
    with scoped_table(
        client,
        attribute_definitions=[{"AttributeName": a, "AttributeType": t} for a, t in attrs.items()],
        key_schema=key_schema,
        GlobalSecondaryIndexes=gsis,
    ) as name:
        items = _items(sort_key, count)
        for item in items.values():
            client.put_item(TableName=name, Item=item)
        table = {"name": name, "items": items}
        # Wait for the indexes to hold every item. The tests check what they
        # return, so a Scan that never returns them all fails there.
        for index in indexes:
            wait_for_gsi_items(
                lambda: _keys(_scan(client, table, IndexName=index)),
                count,
                timeout=120 if _is_real_dynamodb() else 15,
            )
        yield table


@pytest.fixture(scope="module")
def hash_only_table(dynamodb_client):
    with _table(dynamodb_client, "hash-only") as table:
        yield table


@pytest.fixture(scope="module")
def sort_key_table(dynamodb_client):
    with _table(dynamodb_client, "sort-key") as table:
        yield table


@pytest.fixture
def table(request, table_id):
    return request.getfixturevalue(f"{table_id.replace('-', '_')}_table")


# The hash-only table holds fewer items than one storage read returns.
@pytest.mark.parametrize("table_id, index", [c for c in CASES if c.values[0] == "sort-key"])
def test_scan_without_limit_returns_every_item(dynamodb_client, table, table_id, index):
    pages = _scan(dynamodb_client, table, IndexName=index)
    assert sorted(_keys(pages)) == sorted(table["items"])


@pytest.mark.parametrize("table_id, index", CASES)
@pytest.mark.parametrize("limit", [1, 4])
def test_scan_pages_return_every_item(dynamodb_client, table, table_id, index, limit):
    pages = _scan(dynamodb_client, table, IndexName=index, Limit=limit)
    assert all(len(page["Items"]) <= limit for page in pages)
    assert _keys(pages) == _keys(_scan(dynamodb_client, table, IndexName=index))


@pytest.mark.parametrize("table_id, index", CASES)
def test_parallel_scan_pages_put_each_index_key_in_one_segment(dynamodb_client, table, table_id, index):
    segments = [
        _keys(_scan(dynamodb_client, table, IndexName=index, Limit=1, Segment=s, TotalSegments=3))
        for s in range(3)
    ]
    assert sorted(k for segment in segments for k in segment) == sorted(table["items"]), segments
    segment_of = {}
    for s, segment in enumerate(segments):
        for k in segment:
            key = _index_key(table["items"][k], index)
            assert segment_of.setdefault(key, s) == s, f"{key} in segments {segment_of[key]} and {s}"


@pytest.mark.parametrize("table_id, index", CASES)
def test_filtered_pages_return_every_match(dynamodb_client, table, table_id, index):
    pages = _scan(
        dynamodb_client, table, IndexName=index, Limit=3,
        FilterExpression="v = :one", ExpressionAttributeValues={":one": {"N": "1"}},
    )
    assert all(page["ScannedCount"] <= 3 for page in pages)
    want = sorted(k for k, item in table["items"].items() if item["v"]["N"] == "1")
    assert sorted(_keys(pages)) == want


@pytest.mark.parametrize("table_id, index", CASES)
def test_count_pages_count_every_item(dynamodb_client, table, table_id, index):
    pages = _scan(dynamodb_client, table, IndexName=index, Limit=5, Select="COUNT")
    assert "LastEvaluatedKey" not in pages[-1], f"still paging after {len(pages)} pages"
    assert all(page["Count"] <= 5 for page in pages)
    assert sum(page["Count"] for page in pages) == len(table["items"])
