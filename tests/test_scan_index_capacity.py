# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the arms of the ConsumedCapacity of a Scan
that names an IndexName.

With ReturnConsumedCapacity INDEXES, DynamoDB puts the units of an index Scan
on the index. Table.CapacityUnits is 0, a GlobalSecondaryIndexes or
LocalSecondaryIndexes member names the index with the units, and the total
repeats them. An LSI Scan that reads attributes the index does not project
also reads the table, and those units go on the Table arm. TOTAL carries the
total alone, and a Scan of the table keeps the Table arm alone.

Every row was measured in us-east-1 on 17 Dec 2026, each request twice with
the same answer. A unit of None marks a figure that ExtendDB does not compute
as DynamoDB does, and the row id names its issue. #2038 covers the units of an
index read and #1706 the units of a table Scan. #1812 covers the table read of
an LSI read that DynamoDB serves from the table and ExtendDB serves from the
index. #2012 covers that table read in an ExecuteStatement walk. Those rows
assert where the units go and that the total is the sum of the arms.

Dual-target: EXTENDDB_TEST_ENDPOINT selects an extenddb server; unset, the
tests run against the live service with the default credential chain.
"""

from __future__ import annotations

import contextlib

import pytest

from conftest import scoped_table


def _s(value: str) -> dict:
    return {"S": value}


def _n(value: int) -> dict:
    return {"N": str(value)}


def _keys(*pairs) -> list[dict]:
    return [{"AttributeName": a, "KeyType": k} for a, k in pairs]


def _defs(*pairs) -> list[dict]:
    return [{"AttributeName": a, "AttributeType": t} for a, t in pairs]


def _index(name: str, keys: list[dict], projection: str) -> dict:
    return {"IndexName": name, "KeySchema": keys, "Projection": {"ProjectionType": projection}}


# The four table shapes, with the items each holds.
SHAPES = {
    "a": (
        {
            "attribute_definitions": _defs(
                ("pk", "S"), ("sk", "S"), ("status", "S"), ("priority", "N"), ("assignee", "S")
            ),
            "key_schema": _keys(("pk", "HASH"), ("sk", "RANGE")),
            "GlobalSecondaryIndexes": [
                _index(
                    "ByStatusPriority", _keys(("status", "HASH"), ("priority", "RANGE")), "KEYS_ONLY"
                )
            ],
            "LocalSecondaryIndexes": [
                _index("ByAssignee", _keys(("pk", "HASH"), ("assignee", "RANGE")), "ALL")
            ],
        },
        [
            {"pk": _s(f"t{i}"), "sk": _s("a"), "status": _s("open"), "priority": _n(i),
             "assignee": _s(f"u{i}")}
            for i in range(3)
        ],
    ),
    "b": (
        {
            "attribute_definitions": _defs(("pk", "S"), ("sk", "N"), ("gk", "S"), ("lk", "N")),
            "key_schema": _keys(("pk", "HASH"), ("sk", "RANGE")),
            "GlobalSecondaryIndexes": [_index("ByGlobal", _keys(("gk", "HASH")), "ALL")],
            "LocalSecondaryIndexes": [
                _index("ByLocal", _keys(("pk", "HASH"), ("lk", "RANGE")), "ALL"),
                _index("ByLocalKeys", _keys(("pk", "HASH"), ("lk", "RANGE")), "KEYS_ONLY"),
            ],
        },
        [
            {"pk": _s(f"c{r}"), "sk": _n(r), "gk": _s("g"), "lk": _n(r), "v": _s("p" * size)}
            for r, size in enumerate([0, 4096, 8192])
        ],
    ),
    # Items of 1,024, 5,120 and 9,216 bytes. `big-keys` holds none of them.
    "d": (
        {
            "attribute_definitions": _defs(("pk", "S"), ("sk", "S"), ("lsk", "S"), ("bsk", "S")),
            "key_schema": _keys(("pk", "HASH"), ("sk", "RANGE")),
            "LocalSecondaryIndexes": [
                _index("lsi-keys", _keys(("pk", "HASH"), ("lsk", "RANGE")), "KEYS_ONLY"),
                _index("big-keys", _keys(("pk", "HASH"), ("bsk", "RANGE")), "KEYS_ONLY"),
            ],
        },
        [
            {"pk": _s("idx"), "sk": _s(str(i)), "gpk": _s("g1"), "lsk": _s(str(i)),
             "payload": _s("x" * pad)}
            for i, pad in enumerate([1000, 5096, 9192])
        ],
    ),
    # Neither index holds the one item.
    "e": (
        {
            "attribute_definitions": _defs(("pk", "S"), ("sk", "S"), ("eg", "S"), ("el", "S")),
            "key_schema": _keys(("pk", "HASH"), ("sk", "RANGE")),
            "GlobalSecondaryIndexes": [_index("EmptyG", _keys(("eg", "HASH")), "KEYS_ONLY")],
            "LocalSecondaryIndexes": [
                _index("EmptyL", _keys(("pk", "HASH"), ("el", "RANGE")), "KEYS_ONLY")
            ],
        },
        [{"pk": _s("x"), "sk": _s("y")}],
    ),
}


@pytest.fixture(scope="module")
def tables(dynamodb_client):
    """The four tables, created once for the module: shape key -> table name."""
    with contextlib.ExitStack() as stack:
        names = {}
        for shape, (spec, items) in SHAPES.items():
            names[shape] = stack.enter_context(scoped_table(dynamodb_client, **spec))
            for item in items:
                dynamodb_client.put_item(TableName=names[shape], Item=item)
        yield names


GSI = "GlobalSecondaryIndexes"
LSI = "LocalSecondaryIndexes"


def _on_index(member: str, name: str, units=None, table=0.0) -> dict:
    """The units on the index arm, `table` on the Table arm, and a total
    that is their sum."""
    return {"CapacityUnits": units, "Table": {"CapacityUnits": table},
            member: {name: {"CapacityUnits": units}}}


TOTAL_ONLY = {"CapacityUnits": None}
INDEXES = {"ReturnConsumedCapacity": "INDEXES"}
TOTAL = {"ReturnConsumedCapacity": "TOTAL"}
CONSISTENT = {"ConsistentRead": True}
FETCH = {"ProjectionExpression": "lk, v"}

# (shape, Scan members beyond TableName, the measured ConsumedCapacity
# without TableName). An ExecuteStatement row has a "Statement" member, with
# {t} for the table name.
ROWS = [
    pytest.param("a", {"IndexName": "ByStatusPriority", **INDEXES},
                 _on_index(GSI, "ByStatusPriority"), id="gsi-keys-only-units-2038"),
    pytest.param("a", {"IndexName": "ByStatusPriority", "Select": "COUNT", **INDEXES},
                 _on_index(GSI, "ByStatusPriority"), id="gsi-count-units-2038"),
    pytest.param("a", {"IndexName": "ByStatusPriority", **TOTAL}, TOTAL_ONLY,
                 id="gsi-total-units-2038"),
    pytest.param("a", {"IndexName": "ByAssignee", **INDEXES}, _on_index(LSI, "ByAssignee"),
                 id="lsi-all-units-2038"),
    pytest.param("a", {"IndexName": "ByAssignee", "Select": "COUNT", **INDEXES},
                 _on_index(LSI, "ByAssignee"), id="lsi-count-units-2038"),
    pytest.param("a", {"IndexName": "ByAssignee", **TOTAL}, TOTAL_ONLY, id="lsi-total-units-2038"),
    pytest.param("a", INDEXES, {"CapacityUnits": None, "Table": {"CapacityUnits": None}},
                 id="table-units-1706"),
    pytest.param("b", {"IndexName": "ByGlobal", **INDEXES}, _on_index(GSI, "ByGlobal"),
                 id="gsi-all-units-2038"),
    pytest.param("b", {"IndexName": "ByGlobal", "Select": "COUNT", **INDEXES},
                 _on_index(GSI, "ByGlobal"), id="gsi-all-count-units-2038"),
    pytest.param("b", {"IndexName": "ByLocal", **INDEXES}, _on_index(LSI, "ByLocal"),
                 id="lsi-all-sized-units-2038"),
    pytest.param("b", {"IndexName": "ByLocal", **CONSISTENT, **INDEXES},
                 _on_index(LSI, "ByLocal"), id="lsi-all-consistent-units-2038"),
    pytest.param("b", {"IndexName": "ByLocalKeys", **INDEXES}, _on_index(LSI, "ByLocalKeys"),
                 id="lsi-keys-only-units-2038"),
    pytest.param("b", {"IndexName": "ByLocalKeys", "Select": "ALL_PROJECTED_ATTRIBUTES",
                       **INDEXES}, _on_index(LSI, "ByLocalKeys"), id="lsi-all-projected-units-2038"),
    # `lk` is projected and `v` is not: DynamoDB reads `v` from the table.
    pytest.param("b", {"IndexName": "ByLocalKeys", **FETCH, **INDEXES},
                 _on_index(LSI, "ByLocalKeys", table=None), id="lsi-table-read-units-1812-2038"),
    pytest.param("b", {"IndexName": "ByLocalKeys", **FETCH, **CONSISTENT, **INDEXES},
                 _on_index(LSI, "ByLocalKeys", table=None),
                 id="lsi-table-read-consistent-units-1812-2038"),
    pytest.param("b", {"IndexName": "ByLocalKeys", **FETCH, **TOTAL}, TOTAL_ONLY,
                 id="lsi-table-read-total-units-1812-2038"),
    pytest.param("d", {"IndexName": "lsi-keys", **CONSISTENT, **INDEXES},
                 _on_index(LSI, "lsi-keys"), id="lsi-keys-units-2038"),
    pytest.param("d", {"IndexName": "lsi-keys", "ProjectionExpression": "sk", **CONSISTENT,
                       **INDEXES}, _on_index(LSI, "lsi-keys"), id="lsi-keys-table-key-units-2038"),
    pytest.param("d", {"IndexName": "lsi-keys", "Select": "COUNT", **CONSISTENT, **INDEXES},
                 _on_index(LSI, "lsi-keys"), id="lsi-keys-count-units-2038"),
    pytest.param("d", {"IndexName": "lsi-keys", "Limit": 3, **CONSISTENT, **INDEXES},
                 _on_index(LSI, "lsi-keys", 1.0), id="lsi-keys-limit"),
    pytest.param("d", {"IndexName": "lsi-keys", "FilterExpression": "attribute_exists(payload)",
                       **CONSISTENT, **INDEXES}, _on_index(LSI, "lsi-keys"),
                 id="lsi-keys-filter-units-2038"),
    pytest.param("d", {"IndexName": "lsi-keys", "FilterExpression": "gpk = :g",
                       "ExpressionAttributeValues": {":g": _s("g1")}, **CONSISTENT, **INDEXES},
                 _on_index(LSI, "lsi-keys"), id="lsi-keys-filter-value-units-2038"),
    pytest.param("d", {"IndexName": "lsi-keys", "ProjectionExpression": "sk, payload",
                       **CONSISTENT, **INDEXES}, _on_index(LSI, "lsi-keys", table=None),
                 id="lsi-keys-table-read-units-1812-2038"),
    pytest.param("d", {"IndexName": "big-keys", **CONSISTENT, **INDEXES},
                 _on_index(LSI, "big-keys"), id="lsi-empty-consistent-units-2038"),
    pytest.param("e", {"IndexName": "EmptyG", **INDEXES}, _on_index(GSI, "EmptyG"),
                 id="gsi-empty-units-2038"),
    pytest.param("e", {"IndexName": "EmptyG", **TOTAL}, TOTAL_ONLY,
                 id="gsi-empty-total-units-2038"),
    pytest.param("e", {"IndexName": "EmptyL", **INDEXES}, _on_index(LSI, "EmptyL"),
                 id="lsi-empty-units-2038"),
    pytest.param("a", {"Statement": 'SELECT * FROM "{t}"."ByStatusPriority"', **INDEXES},
                 _on_index(GSI, "ByStatusPriority"), id="statement-gsi-units-2038"),
    pytest.param("b", {"Statement": 'SELECT v FROM "{t}"."ByLocalKeys"', **INDEXES},
                 _on_index(LSI, "ByLocalKeys", table=None),
                 id="statement-lsi-table-read-units-2012"),
]


def _assert_shape(actual: dict, expected: dict) -> None:
    """The members are equal at every level, and a None unit matches any number."""
    assert set(actual) == set(expected), actual
    for key, value in expected.items():
        if isinstance(value, dict):
            _assert_shape(actual[key], value)
        elif value is not None:
            assert actual[key] == value, (key, actual)


@pytest.mark.parametrize(("shape", "members", "expected"), ROWS)
def test_index_scan_puts_its_units_on_the_index_arm(
    dynamodb_client, tables, shape, members, expected
):
    table = tables[shape]
    if "Statement" in members:
        request = {**members, "Statement": members["Statement"].format(t=table)}
        capacity = dynamodb_client.execute_statement(**request)["ConsumedCapacity"]
    else:
        capacity = dynamodb_client.scan(TableName=table, **members)["ConsumedCapacity"]
    assert capacity.pop("TableName") == table
    _assert_shape(capacity, expected)
    if "Table" in capacity:
        arms = [capacity["Table"]["CapacityUnits"]] + [
            arm["CapacityUnits"]
            for member in ("GlobalSecondaryIndexes", "LocalSecondaryIndexes")
            for arm in capacity.get(member, {}).values()
        ]
        assert capacity["CapacityUnits"] == sum(arms), capacity
