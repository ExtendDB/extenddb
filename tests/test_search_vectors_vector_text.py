# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The text of a vector's numbers in a SearchVectors that projects the vector.

A vector index holds each component as a 32-bit float. A search that names
the vector attribute in ``ProjectionExpression`` returns each component as
the shortest decimal that reads back as the same float. The text is plain,
with at least one fraction digit, when the decimal exponent of those digits
is between -6 and 12. Otherwise it is scientific, with no ``+`` and no ``.0``.
When two shortest decimals are equally near the float, the last digit is even.

Measured against the live service in us-east-1, each search twice with the
same answer: on 2026-12-16 from an index that projects ``ALL`` and one that
projects ``KEYS_ONLY``, and on 2026-12-17 from an index that projects
``INCLUDE`` with the vector attribute in ``NonKeyAttributes``.

The module skips when the target backend does not support vector indexes,
unless ``EXTENDDB_EXPECT_VECTORS=1``, which makes that a failure.
"""

from __future__ import annotations

import time

import pytest

from search_vectors_wire import create_vector_table, signed_post, table_name

# Each item: its key, its four components as written, and as a search returns them.
ROWS = [
    ("r1", ("1", "0", "0.6", "0.8"), ("1.0", "0.0", "0.6", "0.8")),
    ("r2", ("0.1", "16777217", "1.000000059604644775390625", "7"), ("0.1", "16777216.0", "1.0", "7.0")),
    ("r3", ("-0.5", "-0", "0.000123", "1234567900"), ("-0.5", "0.0", "0.000123", "1234568000.0")),
    ("r4", ("-1e10", "1e-6", "1.1e-6", "9.9e-7"), ("-10000000000.0", "0.000001", "0.0000011", "9.9e-7")),
    ("r5", ("1e-7", "1.25e-7", "9e12", "1e13"), ("1e-7", "1.25e-7", "9000000000000.0", "1e13")),
    ("r6", ("1.5e13", "1e30", "3.4e38", "1"), ("1.5e13", "1e30", "3.4e38", "1.0")),
    ("f0", ("0", "7", "0.5", "-3"), ("0.0", "7.0", "0.5", "-3.0")),
    ("f1", ("16777216", "16777217", "16777218", "1.2345678901234567"), ("16777216.0", "16777216.0", "16777218.0", "1.2345679")),
    ("b1", ("1e-6", "9.999999e-7", "-1e-6", "-9.999999e-7"), ("0.000001", "9.999999e-7", "-0.000001", "-9.999999e-7")),
    ("b2", ("1e13", "9.999999e12", "-1e13", "-9.999999e12"), ("1e13", "9999999000000.0", "-1e13", "-9999999000000.0")),
    ("x1", ("3.4028235e38", "-3.4028235e38", "1.1754944e-38", "1e-40"), ("3.4028235e38", "-3.4028235e38", "1.1754944e-38", "1e-40")),
    ("x2", ("1.4e-45", "1.2345679", "1E+2", "-0"), ("1e-45", "1.2345679", "100.0", "0.0")),
    ("x3", ("2.5E+13", "1.5E-3", "-7.25e-8", "123456.79"), ("2.5e13", "0.0015", "-7.25e-8", "123456.79")),
    ("u1", ("-1e-46", "1e-46", "-1e-50", "1"), ("-0.0", "0.0", "-0.0", "1.0")),
    ("t1", ("0.000244140625", "2097152.25", "2097153.25", "-0.000244140625"), ("0.00024414062", "2097152.2", "2097153.2", "-0.00024414062")),  # account-ids: not an account ID
    ("t2", ("-2097152.25", "2097154.25", "-2097153.25", "1"), ("-2097152.2", "2097154.2", "-2097153.2", "1.0")),
]
INDEXES = ("all", "keys-only", "include")


def _vector_index(name: str, projection: str, **extra) -> dict:
    return {
        "IndexName": name,
        "VectorAttribute": {"AttributeName": "v"},
        "Dimensions": 4,
        "DistanceFunction": "DOT_PRODUCT",
        "Projection": {"ProjectionType": projection, **extra},
    }


def _served(table: str, index: str) -> dict[str, list[str]]:
    """The key of each item a search of ``index`` returns, with its vector's text."""
    resp = signed_post(
        "SearchVectors",
        {
            "TableName": table,
            "IndexName": index,
            "SearchVector": [{"N": "1e-30"}] * 4,
            "TopK": 50,
            "ProjectionExpression": "pk, v",
        },
    )
    assert resp.status_code == 200, resp.text
    return {
        result["Item"]["pk"]["S"]: [n["N"] for n in result["Item"]["v"]["L"]]
        for result in resp.json()["SearchResults"]
    }


@pytest.fixture(scope="module")
def served(dynamodb_client):
    """What each index serves once every index serves every item. The table is
    deleted afterwards through the SDK client."""
    name = table_name()
    create_vector_table(
        name,
        {
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                _vector_index("all", "ALL"),
                _vector_index("keys-only", "KEYS_ONLY"),
                _vector_index("include", "INCLUDE", NonKeyAttributes=["v"]),
            ],
        },
    )
    try:
        for pk, written, _ in ROWS:
            item = {"pk": {"S": pk}, "v": {"L": [{"N": n} for n in written]}}
            put = signed_post("PutItem", {"TableName": name, "Item": item})
            assert put.status_code == 200, put.text
        # A vector index can take its writes after PutItem returns.
        got = {}
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            got = {index: _served(name, index) for index in INDEXES}
            if all(len(items) == len(ROWS) for items in got.values()):
                break
            time.sleep(1)
        yield got
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass


@pytest.mark.parametrize("index", INDEXES)
@pytest.mark.parametrize(("pk", "written", "returned"), ROWS, ids=[row[0] for row in ROWS])
def test_a_projected_vector_reads_back_in_the_service_text(served, index, pk, written, returned):
    assert served[index].get(pk) == list(returned), (written, served[index])
