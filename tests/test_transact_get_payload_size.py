# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A transaction read whose returned items are too large together.

Amazon DynamoDB refuses a TransactGetItems or ExecuteTransaction read with
HTTP 400 ValidationException "Payload in response is too large." when its
returned items count more than 4 MiB (4,194,304 bytes). Each returned item
counts 8 bytes, and each of its attributes 1 byte, its name after the varint
of the name's length, and its value:

- a string, number or binary value: its size after the varint of the size;
- BOOL: 1 byte. NULL: no byte;
- a set: the varint of its element count, and each element's size after the
  varint of that size;
- a list or a map: P bytes after the varint of P, where P is the varint of
  the element count, the varint of the list's or map's item size, and E. E
  gives each element 1 byte and its value (a map entry also its name after
  the varint of its length).

A key with no item, and an item with no attribute, count 4 bytes. A
projection counts only what it returns. A missing table, a key of the wrong
type and a repeated key are reported first.

Measured in us-east-1 on 2026-12-13 and 2026-12-15, each bound twice (issue
#1929).
Dual-target (all backends).
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

TOO_LARGE = ("ValidationException", "Payload in response is too large.")
SERVED = "served"

ITEMS = [f"item-{i:05d}" for i in range(17)]
BINS = [f"bin-{i:05d}" for i in range(15)]
ABSENT = [f"absent-{i:05d}" for i in range(84)]
# The item size of each item of pk and v, attribute names counted; `v` is a B
# value on the keys that start with "bin". Each counts 16 bytes over its size.
SIZES = {
    **{key: 262_144 for key in ITEMS[:16] + BINS},
    "item-00016": 262_145,
    **{f"fill-{n}": n for n in (261_552, 261_553, 261_888, 261_889, 262_129, 262_130)},
    **{f"bin-{n}": n for n in (261_888, 261_889)},
}

# Attributes besides pk and v, and what DynamoDB counts for them.
NESTED = {
    "t": {
        "M": {
            "a": {
                "L": [
                    {"S": "x" * 200},
                    {"M": {"b": {"BOOL": False}, "c": {"NULL": True}}},
                    {"NS": ["-1.5", "100"]},
                ]
            },
            "\u00fcber": {"L": [{"L": [{"S": "q"}]}, {"B": bytes(130)}]},
        }
    },
    "u": {"SS": ["y" * 300, "z"]},
    "w": {"NULL": True},
}
COUNTED = {
    "plain": ({}, 0),
    "bool": ({"t": {"BOOL": True}}, 4),
    "null": ({"t": {"NULL": True}}, 3),
    "list-empty": ({"t": {"L": []}}, 6),
    "map-empty": ({"t": {"M": {}}}, 6),
    "string-set": ({"t": {"SS": ["a", "bb", "ccc", "dddd", "eeeee"]}}, 24),
    "number-set": ({"t": {"NS": ["1", "22", "333", "4444", "55555"]}}, 23),
    "binary-set": ({"t": {"BS": [b"\x01", b"\x02\x02", b"\x03\x03\x03"]}}, 13),
    "list-200": ({"t": {"L": [{"S": "a"}] * 200}}, 609),
    "map": ({"t": {"M": {"x": {"S": "a"}, "yy": {"S": "bb"}, "zzz": {"N": "7"}}}}, 26),
    "nested": (NESTED, 703),
    "value-200": ({"q": {"S": "q" * 200}}, 205),
    "name-200": ({"n" * 200: {"S": "q"}}, 205),
    # A list or a map whose item size is on one side of 128 or 16,384, where
    # the varint of that size grows by a byte.
    "list-size-127": ({"t": {"L": [{"S": "x" * 123}]}}, 131),
    "list-size-128": ({"t": {"L": [{"S": "x" * 124}]}}, 134),
    "map-size-127": ({"t": {"M": {"n" * 122: {"NULL": True}}}}, 130),
    "map-size-128": ({"t": {"M": {"n" * 123: {"NULL": True}}}}, 133),
    "list-size-16383": ({"t": {"L": [{"S": "x" * 16_379}]}}, 16_391),
    "list-size-16384": ({"t": {"L": [{"S": "x" * 16_380}]}}, 16_393),
    # 130 BOOL entries with 124-byte names; the last name is 125 bytes in the second.
    "map-size-16383": ({"t": {"M": {f"{i:03d}".ljust(124, "n"): {"BOOL": True} for i in range(130)}}}, 16_520),
    "map-size-16384": ({"t": {"M": {f"{i:03d}".ljust(124 + (i == 129), "n"): {"BOOL": True} for i in range(130)}}}, 16_522),
    # 16,384 elements: the element count takes 3 bytes.
    "list-16384": ({"t": {"L": [{"NULL": True}] * 16_384}}, 16_396),
    "string-set-16384": ({"t": {"SS": [f"{i:05d}" for i in range(16_384)]}}, 98_310),
    "map-16384": ({"t": {"M": {f"{i:05d}": {"NULL": True} for i in range(16_384)}}}, 114_700),
}
# Fifteen items of 262,144 bytes that also hold the 200-byte value or name.
VALUE_200 = [f"value-200-item-{i:02d}" for i in range(15)]
NAME_200 = [f"name-200-item-{i:02d}" for i in range(15)]


def _item(key: str, size: int) -> dict:
    rest = size - len("pk") - len(key) - len("v")
    if key.startswith("bin"):
        return {"pk": {"S": key}, "v": {"B": bytes(rest)}}
    return {"pk": {"S": key}, "v": {"S": "x" * rest}}


def _counted(key: str, name: str, count: int) -> dict:
    """pk, v and the attributes of COUNTED[name], `count` bytes counted in all:
    8 for the item, 5 and the key for pk, 6 and the length of v for v."""
    extra, extra_count = COUNTED[name]
    rest = count - 8 - (5 + len(key)) - 6 - extra_count
    return {"pk": {"S": key}, **extra, "v": {"S": "x" * rest}}


ROWS = [
    # operation, keys read, ProjectionExpression or SELECT list, last member, answer
    pytest.param("get", ITEMS[:14] + ABSENT[:2], None, None, SERVED, id="3670016-and-2-absent-keys"),
    pytest.param("get", ITEMS[:16], None, None, TOO_LARGE, id="4194304"),
    pytest.param("get", ITEMS[:15] + ["item-00016"], None, None, TOO_LARGE, id="4194305"),
    pytest.param("get", ITEMS, None, None, TOO_LARGE, id="4456449"),
    # Sixteen items of two attributes count 256 bytes over their item sizes.
    pytest.param("get", ITEMS[:15] + ["fill-261888"], None, None, SERVED, id="4194048"),
    pytest.param("get", ITEMS[:15] + ["fill-261889"], None, None, TOO_LARGE, id="4194049"),
    pytest.param("get", BINS + ["bin-261888"], None, None, SERVED, id="binary-4194048"),
    pytest.param("get", BINS + ["bin-261889"], None, None, TOO_LARGE, id="binary-4194049"),
    # 84 keys with no item count 336 bytes.
    pytest.param("get", ITEMS[:15] + ["fill-261552"] + ABSENT, None, None, SERVED, id="4193712-and-84-absent-keys"),
    pytest.param("get", ITEMS[:15] + ["fill-261553"] + ABSENT, None, None, TOO_LARGE, id="4193713-and-84-absent-keys"),
    # A projection counts what it returns. Here the sixteen items of `v` alone
    # have an item size of 4,194,096 or 4,194,097 bytes (their values hold
    # 4,194,080 or 4,194,081 bytes) and count 4,194,304 or 4,194,305 bytes.
    pytest.param("get", ITEMS[:16], "pk", None, SERVED, id="projection-pk-of-4194304"),
    pytest.param("get", ITEMS[:15] + ["fill-262129"], "v", None, SERVED, id="projection-v-4194096"),
    pytest.param("get", ITEMS[:15] + ["fill-262130"], "v", None, TOO_LARGE, id="projection-v-4194097"),
    # The checks before the read come first.
    pytest.param("get", ITEMS[:16], None, "missing-table", ("ResourceNotFoundException", "Requested resource not found"), id="missing-table-first"),
    pytest.param(
        "get", ITEMS[:16], None, "wrong-type-key",
        (
            "TransactionCanceledException",
            "Transaction cancelled, please refer cancellation reasons for specific reasons ["
            + "None, " * 16 + "ValidationError]",
            ["None"] * 16 + ["ValidationError"],
        ),
        id="wrong-type-key-first",
    ),
    pytest.param(
        "get", ITEMS[:16], None, "repeated-key",
        ("ValidationException", "Transaction request cannot include multiple operations on one item"),
        id="repeated-key-first",
    ),
    pytest.param("partiql", ITEMS[:15] + ["fill-261888"], None, None, SERVED, id="partiql-4194048"),
    pytest.param("partiql", ITEMS[:15] + ["fill-261889"], None, None, TOO_LARGE, id="partiql-4194049"),
    pytest.param("partiql", ITEMS[:16], "pk", None, SERVED, id="partiql-select-pk-of-4194304"),
    # A key "<name>-<n>" holds pk, v and the attributes of COUNTED[name]. With
    # the fifteen items before it, which count 262,160 bytes each (262,164 for
    # VALUE_200 and NAME_200), the sixteen count n bytes.
    pytest.param("get", ITEMS[:15] + ["bool-4194304"], None, None, SERVED, id="bool-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["bool-4194305"], None, None, TOO_LARGE, id="bool-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["null-4194303"], None, None, SERVED, id="null-counted-4194303"),
    pytest.param("get", ITEMS[:15] + ["null-4194304"], None, None, SERVED, id="null-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["null-4194305"], None, None, TOO_LARGE, id="null-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["list-empty-4194304"], None, None, SERVED, id="list-empty-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["list-empty-4194305"], None, None, TOO_LARGE, id="list-empty-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["map-empty-4194304"], None, None, SERVED, id="map-empty-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["map-empty-4194305"], None, None, TOO_LARGE, id="map-empty-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["string-set-4194304"], None, None, SERVED, id="string-set-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["string-set-4194305"], None, None, TOO_LARGE, id="string-set-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["number-set-4194304"], None, None, SERVED, id="number-set-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["number-set-4194305"], None, None, TOO_LARGE, id="number-set-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["binary-set-4194304"], None, None, SERVED, id="binary-set-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["binary-set-4194305"], None, None, TOO_LARGE, id="binary-set-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["list-200-4194304"], None, None, SERVED, id="list-200-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["list-200-4194305"], None, None, TOO_LARGE, id="list-200-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["map-4194304"], None, None, SERVED, id="map-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["map-4194305"], None, None, TOO_LARGE, id="map-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["nested-4194304"], None, None, SERVED, id="nested-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["nested-4194305"], None, None, TOO_LARGE, id="nested-counted-4194305"),
    # The size below a step is served at 4,194,304 counted bytes, and the size
    # at the step refused at 4,194,305.
    pytest.param("get", ITEMS[:15] + ["list-size-127-4194304"], None, None, SERVED, id="list-size-127-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["list-size-128-4194305"], None, None, TOO_LARGE, id="list-size-128-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["map-size-127-4194304"], None, None, SERVED, id="map-size-127-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["map-size-128-4194305"], None, None, TOO_LARGE, id="map-size-128-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["list-size-16383-4194304"], None, None, SERVED, id="list-size-16383-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["list-size-16384-4194305"], None, None, TOO_LARGE, id="list-size-16384-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["map-size-16383-4194304"], None, None, SERVED, id="map-size-16383-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["map-size-16384-4194305"], None, None, TOO_LARGE, id="map-size-16384-counted-4194305"),
    # A list, a string set and a map of 16,384 elements, where the element
    # count takes 3 bytes.
    pytest.param("get", ITEMS[:15] + ["list-16384-4194304"], None, None, SERVED, id="list-16384-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["list-16384-4194305"], None, None, TOO_LARGE, id="list-16384-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["string-set-16384-4194304"], None, None, SERVED, id="string-set-16384-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["string-set-16384-4194305"], None, None, TOO_LARGE, id="string-set-16384-counted-4194305"),
    pytest.param("get", ITEMS[:15] + ["map-16384-4194304"], None, None, SERVED, id="map-16384-counted-4194304"),
    pytest.param("get", ITEMS[:15] + ["map-16384-4194305"], None, None, TOO_LARGE, id="map-16384-counted-4194305"),
    # Sixteen items with a 200-byte value or name: 4,193,984 bytes of items
    # are served and 4,193,985 refused.
    pytest.param("get", VALUE_200 + ["value-200-4194304"], None, None, SERVED, id="value-200-counted-4194304"),
    pytest.param("get", VALUE_200 + ["value-200-4194305"], None, None, TOO_LARGE, id="value-200-counted-4194305"),
    pytest.param("get", NAME_200 + ["name-200-4194304"], None, None, SERVED, id="name-200-counted-4194304"),
    pytest.param("get", NAME_200 + ["name-200-4194305"], None, None, TOO_LARGE, id="name-200-counted-4194305"),
    # A PartiQL key with no item counts 4 bytes, and so does the empty item of
    # a SELECT of an attribute the item does not hold.
    pytest.param("partiql", ITEMS[:15] + ["plain-4194300"] + ABSENT[:1], None, None, SERVED, id="partiql-absent-key-counted-4194304"),
    pytest.param("partiql", ITEMS[:15] + ["plain-4194301"] + ABSENT[:1], None, None, TOO_LARGE, id="partiql-absent-key-counted-4194305"),
    pytest.param("partiql", ITEMS[:15] + ["plain-4194297"], None, "select-nosuch", SERVED, id="partiql-empty-item-counted-4194301"),
    pytest.param("partiql", ITEMS[:15] + ["plain-4194298"], None, "select-nosuch", SERVED, id="partiql-empty-item-counted-4194302"),
    pytest.param("partiql", ITEMS[:15] + ["plain-4194299"], None, "select-nosuch", SERVED, id="partiql-empty-item-counted-4194303"),
    pytest.param("partiql", ITEMS[:15] + ["plain-4194300"], None, "select-nosuch", SERVED, id="partiql-empty-item-counted-4194304"),
    pytest.param("partiql", ITEMS[:15] + ["plain-4194301"], None, "select-nosuch", TOO_LARGE, id="partiql-empty-item-counted-4194305"),
]

# Every item the table holds, in the order the fixture writes them.
STORED = {key: _item(key, size) for key, size in SIZES.items()}
STORED |= {key: _counted(key, "value-200", 262_164) for key in VALUE_200}
STORED |= {key: _counted(key, "name-200", 262_164) for key in NAME_200}
STORED["small"] = {"pk": {"S": "small"}, "v": {"S": "x"}}
for _row in ROWS:
    for _key in _row.values[1]:
        if _key not in STORED and not _key.startswith("absent"):
            _name, _total = _key.rsplit("-", 1)
            _base = 262_164 if _name in ("value-200", "name-200") else 262_160
            STORED[_key] = _counted(_key, _name, int(_total) - 15 * _base)


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """A table (pk S) holding every item of STORED."""
    with scoped_table(dynamodb_client) as name:
        for item in STORED.values():
            dynamodb_client.put_item(TableName=name, Item=item)
        yield name


def _sorted_sets(value):
    """`value` with the members of each set in sorted order: a set has none."""
    if isinstance(value, dict):
        return {k: sorted(v) if k in ("SS", "NS", "BS") else _sorted_sets(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_sorted_sets(v) for v in value]
    return value


def _expected(key: str, projection: str | None) -> dict | None:
    item = STORED.get(key)
    if item is None:
        return None
    return {projection: item[projection]} if projection else item


@pytest.mark.parametrize(("operation", "keys", "projection", "last", "answer"), ROWS)
def test_transaction_read_size(dynamodb_client, table, operation, keys, projection, last, answer):
    expected = [_expected(k, projection) for k in keys]
    if operation == "get":
        extra = {"ProjectionExpression": projection} if projection else {}
        gets = [{"Get": {"TableName": table, "Key": {"pk": {"S": k}}, **extra}} for k in keys]
        if last == "missing-table":
            missing = f"extenddb-missing-{uuid.uuid4().hex[:12]}"
            gets.append({"Get": {"TableName": missing, "Key": {"pk": {"S": keys[0]}}}})
        elif last == "wrong-type-key":
            gets.append({"Get": {"TableName": table, "Key": {"pk": {"N": "1"}}}})
        elif last == "repeated-key":
            gets.append({"Get": {"TableName": table, "Key": {"pk": {"S": keys[0]}}}})

        def call():
            return dynamodb_client.transact_get_items(TransactItems=gets)
    else:
        statements = [
            {"Statement": f'SELECT {projection or "*"} FROM "{table}" WHERE pk = ?', "Parameters": [{"S": k}]}
            for k in keys
        ]
        if last == "select-nosuch":
            statements.append(
                {"Statement": f'SELECT nosuch FROM "{table}" WHERE pk = ?', "Parameters": [{"S": "small"}]}
            )
            expected.append({})

        def call():
            return dynamodb_client.execute_transaction(TransactStatements=statements)

    if answer == SERVED:
        responses = call()["Responses"]
        assert [_sorted_sets(r.get("Item")) for r in responses] == [_sorted_sets(e) for e in expected]
        return
    with pytest.raises(ClientError) as exc_info:
        call()
    response = exc_info.value.response
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert (response["Error"]["Code"], response["Error"]["Message"]) == answer[:2]
    if len(answer) > 2:
        assert [r["Code"] for r in response["CancellationReasons"]] == answer[2]
