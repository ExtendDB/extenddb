# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The status a vector index reports while it is created.

A vector index created with its table is CREATING while the table is.
Measured on Amazon DynamoDB in us-east-1 on 12 Dec 2026, on two tables created
with ``CREATE`` below. The CreateTable answer and every DescribeTable while the
table was CREATING (28 and 29 polls, 0.5 s apart) reported the index CREATING.
The first DescribeTable that reported the index ACTIVE, 16.2 s and 17.0 s after
the CreateTable call, reported the table ACTIVE too. No answer carried a
``Backfilling`` member. Right after that DescribeTable, SearchVectors answered
200 with no results, and PutItem answered 200 and wrote the item.

So a client that waits for the index to report ACTIVE sends its next request to
an ACTIVE table.

A vector index that UpdateTable adds has two CREATING phases. Measured on
Amazon DynamoDB in us-east-1 on 16 Dec 2026, on four tables, two of them
holding one item. The UpdateTable answer and each DescribeTable of the first 25
to 35 s reported the index with ``Backfilling`` false, and SearchVectors
answered that the table does not have the index. After that, DescribeTable
reported ``Backfilling`` true, and SearchVectors answered that it cannot search
the backfilling index. On ExtendDB the first phase lasts
``control_plane_delay_seconds``.

The tests skip when the target backend does not support vector indexes.
"""

from __future__ import annotations

import time

import pytest
from conftest import scoped_table

from search_vectors_wire import (
    ENDPOINT_VAR,
    message,
    post_vector_table,
    signed_post,
    table_name,
    wait_active,
)

CREATE = {
    "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    "BillingMode": "PAY_PER_REQUEST",
    "VectorIndexes": [
        {
            "IndexName": "vix",
            "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "KEYS_ONLY"},
        }
    ],
}
ITEM = {"pk": {"S": "a"}, "embedding": {"L": [{"N": "1"}, {"N": "0"}, {"N": "0"}]}}
ADD = {"VectorIndexUpdates": [{"Create": CREATE["VectorIndexes"][0]}]}
SEARCH = {"IndexName": "vix", "SearchVector": ITEM["embedding"]["L"], "TopK": 3}
# devtools/run-tests sets control_plane_delay_seconds to 0.05.
EXTENDDB_WINDOW_SECONDS = 0.05

# The service's answers in each phase of an index that UpdateTable adds: the
# index's status members, and the SearchVectors status, code and message.
INDEX = {
    "allocating": {"IndexStatus": "CREATING", "Backfilling": False},
    "backfilling": {"IndexStatus": "CREATING", "Backfilling": True},
}
SEARCH_ANSWER = {
    "allocating": (400, "ValidationException", "The table does not have the specified index: vix"),
    "backfilling": (400, "ValidationException", "Cannot search backfilling vector index: vix"),
}
# Each row: a reading, the phase it is taken in, and the answers of its kind.
ROWS = {
    "update-table-answer": ("allocating", INDEX),
    "describe-table-allocating": ("allocating", INDEX),
    "search-vectors-allocating": ("allocating", SEARCH_ANSWER),
    "describe-table-backfilling": ("backfilling", INDEX),
    "search-vectors-backfilling": ("backfilling", SEARCH_ANSWER),
}


def index_follows_table(table: dict) -> None:
    """The index has no Backfilling member, and has the table's status."""
    for index in table["VectorIndexes"]:
        assert "Backfilling" not in index, table
        assert index["IndexStatus"] == table["TableStatus"], table


def index_phase(table: dict) -> dict:
    """The status members of the index ``vix`` in a table description."""
    index = next(vi for vi in table["VectorIndexes"] if vi["IndexName"] == "vix")
    return {key: index.get(key) for key in ("IndexStatus", "Backfilling")}


def described_phase(name: str) -> dict:
    resp = signed_post("DescribeTable", {"TableName": name})
    assert resp.status_code == 200, resp.text
    return index_phase(resp.json()["Table"])


def search_answer(name: str) -> tuple:
    resp = signed_post("SearchVectors", {"TableName": name, **SEARCH})
    return resp.status_code, resp.json().get("__type", "").split("#")[-1], message(resp)


@pytest.fixture()
def name(dynamodb_client):
    """A fresh table name. The table is deleted afterwards through the SDK client."""
    name = table_name()
    yield name
    if signed_post("DescribeTable", {"TableName": name}).status_code == 200:
        wait_active(name)
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass


@pytest.fixture(scope="module")
def readings(dynamodb_client):
    """Add the index to a table holding ITEM, and take the reading of each row
    of ROWS once, with the seconds since the UpdateTable was sent."""
    with scoped_table(dynamodb_client) as table:
        put = signed_post("PutItem", {"TableName": table, "Item": ITEM})
        assert put.status_code == 200, put.text
        taken = {}
        start = time.monotonic()
        answer = post_vector_table(table, ADD, "UpdateTable").json()["TableDescription"]
        taken["update-table-answer"] = (time.monotonic() - start, index_phase(answer))
        phase = described_phase(table)
        taken["describe-table-allocating"] = (time.monotonic() - start, phase)
        searched = search_answer(table)
        taken["search-vectors-allocating"] = (time.monotonic() - start, searched)

        # The second phase, between two DescribeTables that report it, so the
        # SearchVectors between them is answered in it.
        deadline = time.monotonic() + (30.0 if ENDPOINT_VAR else 120.0)
        while (before := described_phase(table)) != INDEX["backfilling"]:
            assert before == INDEX["allocating"], f"no second phase was read: {before}"
            assert time.monotonic() < deadline, f"the index did not report Backfilling: {before}"
            time.sleep(0.05 if ENDPOINT_VAR else 5.0)
        searched = search_answer(table)
        after = described_phase(table)
        assert after == before, f"the second phase ended during the search: {after}"
        taken["describe-table-backfilling"] = (time.monotonic() - start, before)
        taken["search-vectors-backfilling"] = (time.monotonic() - start, searched)
        yield taken
        if ENDPOINT_VAR:
            # ExtendDB refuses DeleteTable while the index is CREATING.
            wait_active(table)


def test_the_first_requests_after_the_index_reports_active_are_served(name):
    index_follows_table(post_vector_table(name, CREATE).json()["TableDescription"])
    wait_active(name, index_follows_table)

    search = signed_post(
        "SearchVectors",
        {"TableName": name, "IndexName": "vix", "SearchVector": ITEM["embedding"]["L"], "TopK": 1},
    )
    assert (search.status_code, search.json()) == (200, {"SearchResults": []}), search.text
    put = signed_post("PutItem", {"TableName": name, "Item": ITEM})
    assert (put.status_code, put.json()) == (200, {}), put.text
    get = signed_post(
        "GetItem", {"TableName": name, "Key": {"pk": ITEM["pk"]}, "ConsistentRead": True}
    )
    assert (get.status_code, get.json()) == (200, {"Item": ITEM}), get.text


@pytest.mark.parametrize("row", ROWS)
def test_each_phase_of_an_index_that_update_table_adds(readings, row):
    phase, answers = ROWS[row]
    elapsed, answer = readings[row]
    expected = [answers[phase]]
    # On ExtendDB the first phase lasts control_plane_delay_seconds, so a
    # reading that ended after EXTENDDB_WINDOW_SECONDS can be of the second.
    if phase == "allocating" and ENDPOINT_VAR and elapsed >= EXTENDDB_WINDOW_SECONDS:
        expected.append(answers["backfilling"])
    assert answer in expected, (row, round(elapsed, 3), answer)
