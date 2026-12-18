# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The ``Score`` that SearchVectors returns for each hit.

A vector index holds each component as a 32-bit float, and the service
computes every score in 32-bit arithmetic from those components. Each score
is a value a 32-bit float holds. Small terms next to a large one are lost
where 32-bit arithmetic loses them: ``16777216 + 1`` is ``16777216``.

Measured against the live service in us-east-1 on 2026-12-16 and
2026-12-17. Each row came back the same in every search. The table has
five vector indexes: three over a 3-component attribute (COSINE,
EUCLIDEAN and DOT_PRODUCT), one DOT_PRODUCT index over 8 components and
one over 16. Two more tables hold the items of the TopK tests. The test
of a condition among equal scores and the t3c TopK row run against
ExtendDB only. Each skip reason gives the service's answer.

The module skips when the target backend does not support vector indexes,
unless ``EXTENDDB_EXPECT_VECTORS=1``, which makes that a failure.
"""

from __future__ import annotations

import time

import pytest

from conftest import _is_real_dynamodb
from search_vectors_wire import (
    delete_table,
    post_vector_table,
    signed_post,
    table_name,
    wait_active,
)

# Vector index name: its attribute, dimensions and distance function.
INDEXES = {
    "cos": ("e3", 3, "COSINE"),
    "euc": ("e3", 3, "EUCLIDEAN"),
    "dot": ("e3", 3, "DOT_PRODUCT"),
    "dot8": ("e8", 8, "DOT_PRODUCT"),
    "dot16": ("e16", 16, "DOT_PRODUCT"),
}

ONE = ("1",)
QUERIES = {
    ("e3", "q1"): ("1", "0", "0"),
    ("e3", "q2"): ("0.8481807", "0.09142601", "0.03454507"),
    ("e8", "q1"): ONE * 8,
    ("e8", "q2"): ("0.61655676", "6.3940125", "-128.30125", "0.50943", "0.6129312", "1.0737138",
                   "-3.0351222", "-0.3223305"),
    ("e16", "q1"): ONE * 16,
    ("e16", "q2"): ("-0.014060558", "0.012873203", "-0.31896824", "0.061614726", "-0.011793949",
                    "0.10895744", "43.93184", "-11.493029", "2.084863", "326.8246",
                    "-0.044758543", "7.450659", "-0.15226692", "0.2788494", "0.16116141",
                    "0.03168161"),
}

BIG = "16777216"
ITEMS = {
    "e3-mix": ("e3", ("0.6", "0.8", "0")),
    "e3-precise": ("e3", ("0.1", "16777217", "1.000000059604644775390625")),
    "e3-f0": ("e3", ("1.471196", "-0.41558674", "-24.483309")),
    "e3-f5": ("e3", ("-1.0935564", "0.28984824", "-1.3993598")),
    "e3-f6": ("e3", ("-584.3836", "0.54127634", "-0.4958302")),
    "e3-f9": ("e3", ("0.44558495", "0.66305685", "-0.7627239")),
    "e3-big": ("e3", ("30000000000000000000", "0", "0")),
    "e8-eight": ("e8", (BIG,) + ONE * 7),
    "e8-big2": ("e8", ONE * 2 + (BIG,) + ONE * 5),
    "e8-s0": ("e8", ("2", "3", "2", "1", BIG, "3", "1", "1")),
    "e8-f0": ("e8", ("0.107513435", "319.0439", "536.5244", "803.3748", "0.007522432",
                     "-934.63635", "0.014708579", "0.4617089")),
    "e8-f1": ("e8", ("0.40608194", "-658.39886", "0.0048232106", "720.6691", "115.857765",
                     "1.1328499", "53.303967", "-21.005705")),
    "e16-sixteen": ("e16", (BIG,) + ONE * 15),
    "e16-big9": ("e16", ONE * 9 + (BIG,) + ONE * 6),
    "e16-s2": ("e16", ("0", "0", "2", "0", "2", "0", "3", "3", "0", "3", "2", "2", "1", "3", BIG,
                       "2")),
    "e16-s5": ("e16", ("1", "1", BIG, "1", "0", "1", "0", "2", "2", "2", "0", "0", "3", "3", "2",
                       "1")),
    "e16-f7": ("e16", ("439.39343", "0.7931074", "0.45655146", "-0.21850893", "-25.24469",
                       "0.042212192", "0.020721292", "0.59023577", "-353.91284", "-11.858496",
                       "-0.0018257974", "-0.56486744", "0.31830904", "27.947958", "0.0011216365",
                       "70.874176")),
}

# Index, query, item, and the score the service returns.
ROWS = [
    ("cos", "q1", "e3-mix", 0.3999999761581421),
    ("cos", "q1", "e3-precise", 1.0),
    ("cos", "q1", "e3-f0", 0.9400270581245422),
    ("cos", "q1", "e3-f9", 0.5965760946273804),
    ("cos", "q2", "e3-f5", 1.6179323196411133),
    ("euc", "q1", "e3-mix", 0.8944271802902222),
    ("euc", "q1", "e3-precise", 16777216.0),
    ("euc", "q1", "e3-f6", 585.384033203125),  # account-ids: not an account ID
    ("euc", "q1", "e3-f9", 1.1527221202850342),
    ("euc", "q2", "e3-precise", 16777216.0),
    ("euc", "q2", "e3-f0", 24.531007766723633),
    ("dot", "q2", "e3-mix", 0.5820492506027222),
    ("dot", "q2", "e3-precise", 1533874.0),
    ("dot", "q2", "e3-f9", 0.4122088551521301),
    # The squared difference is past the 32-bit range, and the distance is the
    # largest 32-bit float.
    ("euc", "q1", "e3-big", 3.4028234663852886e38),
    ("dot", "q1", "e3-big", 3.000000104103097e19),
    ("dot8", "q1", "e8-eight", 16777222.0),
    ("dot8", "q1", "e8-s0", 16777228.0),
    ("dot8", "q1", "e8-f1", 211.9700927734375),
    ("dot8", "q2", "e8-big2", -2152537856.0),
    ("dot8", "q2", "e8-f0", -67391.1796875),
    ("dot16", "q1", "e16-sixteen", 16777230.0),
    ("dot16", "q1", "e16-s2", 16777240.0),
    ("dot16", "q1", "e16-s5", 16777236.0),
    ("dot16", "q2", "e16-big9", 5483206656.0),
    ("dot16", "q2", "e16-f7", -4619.62353515625),
]


def _delete(name: str) -> None:
    """Delete the table once it has left CREATING, waiting at most 30 minutes.

    DeleteTable answers ResourceInUseException for a table that is still being
    created, so a fixture that failed while waiting for the table would leave it.
    """
    deadline = time.monotonic() + 1800
    while time.monotonic() < deadline:
        resp = signed_post("DescribeTable", {"TableName": name})
        if resp.status_code != 200:
            return
        if resp.json()["Table"]["TableStatus"] != "CREATING":
            break
        time.sleep(5)
    delete_table(name)


def _served(table: str, index: str, query: tuple[str, ...], count: int) -> list[tuple[str, float]]:
    """The hits of a TopK ``count`` search, once the index serves ``count`` items
    (a vector index can take its writes after PutItem returns)."""
    deadline = time.monotonic() + 120
    while True:
        resp = signed_post(
            "SearchVectors",
            {
                "TableName": table,
                "IndexName": index,
                "SearchVector": [{"N": n} for n in query],
                "TopK": count,
            },
        )
        assert resp.status_code == 200, resp.text
        hits = [(h["Item"]["pk"]["S"], h["Score"]) for h in resp.json()["SearchResults"]]
        if len(hits) == count or time.monotonic() > deadline:
            return hits
        time.sleep(1)


def _search(table: str, index: str, query: str) -> dict[str, float]:
    attribute = INDEXES[index][0]
    resp = signed_post(
        "SearchVectors",
        {
            "TableName": table,
            "IndexName": index,
            "SearchVector": [{"N": n} for n in QUERIES[(attribute, query)]],
            "TopK": 20,
        },
    )
    assert resp.status_code == 200, resp.text
    return {hit["Item"]["pk"]["S"]: hit["Score"] for hit in resp.json()["SearchResults"]}


@pytest.fixture(scope="module")
def scores():
    """The score of each item under each index and query, once every index
    serves every item written to its attribute. The table is deleted
    afterwards, also when a step before the searches fails."""
    name = table_name()
    post_vector_table(
        name,
        {
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {
                    "IndexName": index,
                    "VectorAttribute": {"AttributeName": attribute},
                    "Dimensions": dimensions,
                    "DistanceFunction": function,
                    "Projection": {"ProjectionType": "ALL"},
                }
                for index, (attribute, dimensions, function) in INDEXES.items()
            ],
        },
    )
    try:
        wait_active(name)
        for pk, (attribute, vector) in ITEMS.items():
            item = {"pk": {"S": pk}, attribute: {"L": [{"N": n} for n in vector]}}
            put = signed_post("PutItem", {"TableName": name, "Item": item})
            assert put.status_code == 200, put.text
        expected = {
            index: sum(1 for attribute, _ in ITEMS.values() if attribute == spec[0])
            for index, spec in INDEXES.items()
        }
        # A vector index can take its writes after PutItem returns.
        deadline = time.monotonic() + 120
        while True:
            served = {index: len(_search(name, index, "q1")) for index in INDEXES}
            if served == expected or time.monotonic() > deadline:
                break
            time.sleep(1)
        assert served == expected, served
        yield {
            (index, query): _search(name, index, query)
            for index in INDEXES
            for query in ("q1", "q2")
        }
    finally:
        _delete(name)


@pytest.mark.parametrize(
    ("index", "query", "pk", "score"), ROWS, ids=[f"{r[0]}-{r[1]}-{r[2]}" for r in ROWS]
)
def test_a_score_is_the_single_precision_result(scores, index, query, pk, score):
    assert scores[(index, query)][pk] == score, scores[(index, query)]


# Index name: its attribute, dimensions, distance function, query and items, for
# searches whose order by pgvector's value differs from the order by score.
CUT = {
    # The nearest item has squared norms past the 32-bit range: the service answers
    # its true distance, 0. An order by a cosine computed from 32-bit squared norms
    # puts it last, so a TopK cut by that order leaves it out.
    "cos4": (
        "e4",
        4,
        "COSINE",
        ("1", "0", "0", "0"),
        {
            "c4-big": ("30000000000000000000", "0", "0", "0"),
            "c4-near": ("1", "1", "0", "0"),
            "c4-mix": ("0.6", "0.8", "0", "0"),
        },
    ),
    # Issue #2366. The 32-bit squared norms of t-a-far and t-b-near are zero, so a
    # cosine with a zero-norm guard orders both as 1.0. ExtendDB scores them 2.0 and
    # 0.0, and t-n-other 1.7071068286895752.
    "t3c": (
        "t3",
        3,
        "COSINE",
        ("1", "0", "0"),
        {
            "t-a-far": ("-1e-23", "0", "0"),
            "t-b-near": ("1e-23", "0", "0"),
            "t-n-other": ("-1", "1", "0"),
        },
    ),
    # w-far scores 10 and w-near 11, but a bound on the inner product that grows with
    # the stored norm puts w-far first. Next to w-top, which scores 100, an answer of
    # two hits holds w-near only when the search reads on past the best hit's bound.
    "n3w": (
        "n3w",
        3,
        "DOT_PRODUCT",
        ("1", "0", "0"),
        {
            "w-top": ("100", "0", "0"),
            "w-far": ("10", "0", "10000000"),
            "w-near": ("11", "0", "0"),
        },
    ),
}

# Index, TopK, and the items that score best, which the answer holds.
CUT_ROWS = [
    pytest.param("cos4", 1, {"c4-big"}, id="cos4-top1"),
    pytest.param("cos4", 2, {"c4-big", "c4-near"}, id="cos4-top2"),
    pytest.param(
        "t3c",
        2,
        {"t-b-near", "t-n-other"},
        id="t3c-top2",
        marks=pytest.mark.skipif(
            _is_real_dynamodb(),
            reason="extenddb_only: in us-east-1 on 2026-12-17 the service scored t-a-far 1 "
            "in one run, and the row passed in the runs before it",
        ),
    ),
    pytest.param("n3w", 2, {"w-top", "w-near"}, id="n3w-top2"),
]


@pytest.fixture(scope="module")
def cut_table():
    """A table with the items of CUT, deleted afterwards."""
    name = table_name()
    post_vector_table(
        name,
        {
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {
                    "IndexName": index,
                    "VectorAttribute": {"AttributeName": attribute},
                    "Dimensions": dimensions,
                    "DistanceFunction": function,
                    "Projection": {"ProjectionType": "ALL"},
                }
                for index, (attribute, dimensions, function, _, _) in CUT.items()
            ],
        },
    )
    try:
        wait_active(name)
        for attribute, _, _, _, items in CUT.values():
            for pk, vector in items.items():
                item = {"pk": {"S": pk}, attribute: {"L": [{"N": n} for n in vector]}}
                put = signed_post("PutItem", {"TableName": name, "Item": item})
                assert put.status_code == 200, put.text
        yield name
    finally:
        _delete(name)


TIE_VECTOR = ("1", "2", "3")
# Copies of one vector, more than a server's first read of a TopK 1 search takes.
TIE_COPIES = 200


@pytest.fixture(scope="module")
def tie_table():
    """A table with TIE_COPIES items of TIE_VECTOR, item i with f = i, deleted
    afterwards."""
    name = table_name()
    post_vector_table(
        name,
        {
            "AttributeDefinitions": [
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "f", "AttributeType": "N"},
            ],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "BillingMode": "PAY_PER_REQUEST",
            "VectorIndexes": [
                {
                    "IndexName": "tie3",
                    "VectorAttribute": {"AttributeName": "t3"},
                    "Dimensions": 3,
                    "DistanceFunction": "DOT_PRODUCT",
                    "SearchSchema": [
                        {"AttributeName": "f", "SearchSchemaElementType": "INLINE_FILTER"}
                    ],
                    "Projection": {"ProjectionType": "ALL"},
                }
            ],
        },
    )
    try:
        wait_active(name)
        for i in range(TIE_COPIES):
            item = {
                "pk": {"S": f"t{i:03d}"},
                "f": {"N": str(i)},
                "t3": {"L": [{"N": n} for n in TIE_VECTOR]},
            }
            put = signed_post("PutItem", {"TableName": name, "Item": item})
            assert put.status_code == 200, put.text
        yield name
    finally:
        _delete(name)


@pytest.mark.skipif(
    _is_real_dynamodb(),
    reason="extenddb_only: in us-east-1 on 2026-12-17 a TopK 1 search gave no hit for 66 and "
    "then 70 of the 200 conditions, more than two minutes after the writes",
)
def test_a_condition_finds_its_item_among_equal_scores(tie_table):
    """Every copy scores 14. A search reads rows of equal scores in some order of
    its own, so the one copy that the condition matches can come after the rows a
    first read takes."""
    every = _served(tie_table, "tie3", TIE_VECTOR, 100)
    assert len(every) == 100, every
    # A vector index can take its writes after PutItem returns, so an empty answer
    # is asked again until the deadline.
    deadline = time.monotonic() + 60
    wrong = []
    for i in range(TIE_COPIES):
        while True:
            resp = signed_post(
                "SearchVectors",
                {
                    "TableName": tie_table,
                    "IndexName": "tie3",
                    "SearchVector": [{"N": n} for n in TIE_VECTOR],
                    "TopK": 1,
                    "SearchConditionExpression": "f = :v",
                    "ExpressionAttributeValues": {":v": {"N": str(i)}},
                },
            )
            assert resp.status_code == 200, resp.text
            hits = [(h["Item"]["pk"]["S"], h["Score"]) for h in resp.json()["SearchResults"]]
            if hits or time.monotonic() > deadline:
                break
            time.sleep(1)
        if hits != [(f"t{i:03d}", 14.0)]:
            wrong.append((i, hits))
    assert not wrong, wrong


@pytest.mark.parametrize(("index", "k", "best"), CUT_ROWS)
def test_top_k_holds_the_items_that_score_best(cut_table, index, k, best):
    _, _, _, query, items = CUT[index]
    every = _served(cut_table, index, query, len(items))
    assert len(every) == len(items), every
    top = signed_post(
        "SearchVectors",
        {
            "TableName": cut_table,
            "IndexName": index,
            "SearchVector": [{"N": n} for n in query],
            "TopK": k,
        },
    )
    assert top.status_code == 200, top.text
    hits = {h["Item"]["pk"]["S"] for h in top.json()["SearchResults"]}
    assert hits == best, (top.json(), every)
