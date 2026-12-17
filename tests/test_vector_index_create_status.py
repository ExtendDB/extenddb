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
to 35 s reported the index with ``Backfilling`` false. SearchVectors answered
that the table does not have the index, and so did Query and Scan with the
index name (measured 17 Dec 2026). A PutItem, an UpdateItem that sets the
vector and a DeleteItem with ``ReturnConsumedCapacity`` INDEXES carried no
``VectorIndexes`` member (measured 16 and 17 Dec 2026), and neither did a
BatchWriteItem or a TransactWriteItems that puts a new item (measured 17 Dec
2026). After that, DescribeTable reported
``Backfilling`` true, and SearchVectors answered that it cannot search the
backfilling index. On 5 of 14 tables polled until ACTIVE, DescribeTable
reported ``Backfilling`` false again for about 1 to 2 s before ACTIVE (measured
17 Dec 2026). ExtendDB reports ``Backfilling`` true until ACTIVE.

On ExtendDB the first phase lasts ``control_plane_delay_seconds``. The module
holds it open with ``vector_allocation_phase_delay_ms``, so each reading of the
first phase is taken in it.

The tests skip when the target backend does not support vector indexes.
"""

from __future__ import annotations

import time

import pytest

from search_vectors_wire import (
    ENDPOINT_VAR,
    message,
    post_vector_table,
    put_setting,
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
QUERY = {
    "IndexName": "vix",
    "KeyConditionExpression": "pk = :p",
    "ExpressionAttributeValues": {":p": ITEM["pk"]},
}
# The milliseconds the first phase is held open on ExtendDB. The first-phase
# readings took 1.1 to 1.2 s on a loaded host, so a stall of 3 s and a slower
# host still leave them inside the phase. The fixture checks that the phase
# has not ended after them.
HELD_MS = "8000"

# The service's answers in each phase of an index that UpdateTable adds: the
# index's status members, the status, code and message of a refused read, and
# the ConsumedCapacity of a PutItem of a new item (the entry of a BatchWriteItem
# of one is the same), and of a TransactWriteItems of one, without TableName.
NOT_FOUND = (400, "ValidationException", "The table does not have the specified index: vix")
INDEX = {
    "allocating": {"IndexStatus": "CREATING", "Backfilling": False},
    "backfilling": {"IndexStatus": "CREATING", "Backfilling": True},
}
SEARCH_ANSWER = {
    "allocating": NOT_FOUND,
    "backfilling": (400, "ValidationException", "Cannot search backfilling vector index: vix"),
}
READ_ANSWER = {"allocating": NOT_FOUND}
WRITE_ANSWER = {"allocating": {"CapacityUnits": 1.0, "Table": {"CapacityUnits": 1.0}}}
TRANSACT_UNITS = {"CapacityUnits": 2.0, "WriteCapacityUnits": 2.0}
TRANSACT_ANSWER = {"allocating": {**TRANSACT_UNITS, "Table": TRANSACT_UNITS}}
# Each row: a reading, the phase it is taken in, and the answers of its kind.
ROWS = {
    "update-table-answer": ("allocating", INDEX),
    "describe-table-allocating": ("allocating", INDEX),
    "search-vectors-allocating": ("allocating", SEARCH_ANSWER),
    "query-allocating": ("allocating", READ_ANSWER),
    "scan-allocating": ("allocating", READ_ANSWER),
    "put-item-allocating": ("allocating", WRITE_ANSWER),
    "update-item-allocating": ("allocating", WRITE_ANSWER),
    "delete-item-allocating": ("allocating", WRITE_ANSWER),
    "batch-write-item-allocating": ("allocating", WRITE_ANSWER),
    "transact-write-items-allocating": ("allocating", TRANSACT_ANSWER),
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


def refusal(operation: str, name: str, body: dict) -> tuple:
    resp = signed_post(operation, {"TableName": name, **body})
    return resp.status_code, resp.json().get("__type", "").split("#")[-1], message(resp)


def write_capacity(name: str, operation: str, body: dict) -> dict:
    """The ConsumedCapacity of a write with INDEXES, without its TableName. The
    body of a BatchWriteItem or a TransactWriteItems names the table itself,
    and the answer holds one entry, for that table."""
    if operation not in ("BatchWriteItem", "TransactWriteItems"):
        body = {"TableName": name, **body}
    resp = signed_post(operation, {**body, "ReturnConsumedCapacity": "INDEXES"})
    assert resp.status_code == 200, resp.text
    capacity = resp.json()["ConsumedCapacity"]
    if isinstance(capacity, list):
        assert len(capacity) == 1, resp.text
        capacity = capacity[0]
    assert capacity.pop("TableName") == name, resp.text
    return capacity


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
    table = table_name()
    base = {key: value for key, value in CREATE.items() if key != "VectorIndexes"}
    created = signed_post("CreateTable", {"TableName": table, **base})
    assert created.status_code == 200, created.text
    try:
        wait_active(table)
        put = signed_post("PutItem", {"TableName": table, "Item": ITEM})
        assert put.status_code == 200, put.text
        # The build reads the setting when the UpdateTable starts it.
        if ENDPOINT_VAR:
            put_setting("vector_allocation_phase_delay_ms", HELD_MS)
        try:
            start = time.monotonic()
            answer = post_vector_table(table, ADD, "UpdateTable").json()["TableDescription"]
        finally:
            if ENDPOINT_VAR:
                put_setting("vector_allocation_phase_delay_ms", "0")
        taken = {}

        def take(row: str, reading) -> None:
            taken[row] = (time.monotonic() - start, reading)

        take("update-table-answer", index_phase(answer))
        take("describe-table-allocating", described_phase(table))
        take("search-vectors-allocating", refusal("SearchVectors", table, SEARCH))
        take("query-allocating", refusal("Query", table, QUERY))
        take("scan-allocating", refusal("Scan", table, {"IndexName": "vix"}))
        written = {**ITEM, "pk": {"S": "w-1"}}
        take("put-item-allocating", write_capacity(table, "PutItem", {"Item": written}))
        new_vector = {"L": [{"N": "0"}, {"N": "1"}, {"N": "0"}]}
        set_vector = {
            "Key": {"pk": ITEM["pk"]},
            "UpdateExpression": "SET embedding = :v",
            "ExpressionAttributeValues": {":v": new_vector},
        }
        take("update-item-allocating", write_capacity(table, "UpdateItem", set_vector))
        removed = {"Key": {"pk": written["pk"]}}
        take("delete-item-allocating", write_capacity(table, "DeleteItem", removed))
        batched = {**ITEM, "pk": {"S": "w-2"}}
        batch = {"RequestItems": {table: [{"PutRequest": {"Item": batched}}]}}
        take("batch-write-item-allocating", write_capacity(table, "BatchWriteItem", batch))
        put_in_transaction = {"Put": {"TableName": table, "Item": {**ITEM, "pk": {"S": "w-3"}}}}
        transact = {"TransactItems": [put_in_transaction]}
        take("transact-write-items-allocating", write_capacity(table, "TransactWriteItems", transact))
        # Each reading of the first phase was taken in it.
        assert described_phase(table) == INDEX["allocating"], "the first phase ended"

        # The second phase, between two DescribeTables that report it, so the
        # requests between them are answered in it.
        deadline = time.monotonic() + (30.0 if ENDPOINT_VAR else 120.0)
        while (before := described_phase(table)) != INDEX["backfilling"]:
            assert before == INDEX["allocating"], f"no second phase was read: {before}"
            assert time.monotonic() < deadline, f"the index did not report Backfilling: {before}"
            time.sleep(0.05 if ENDPOINT_VAR else 5.0)
        searched = refusal("SearchVectors", table, SEARCH)
        after = described_phase(table)
        assert after == before, f"the second phase ended during the search: {after}"
        take("describe-table-backfilling", before)
        take("search-vectors-backfilling", searched)
        yield taken
    finally:
        # ExtendDB refuses DeleteTable while the index is CREATING, and DynamoDB
        # while it reports Backfilling true. wait_active gives up after 180 s
        # on ExtendDB and 1800 s on the service.
        if signed_post("DescribeTable", {"TableName": table}).status_code == 200:
            wait_active(table)
            try:
                dynamodb_client.delete_table(TableName=table)
            except dynamodb_client.exceptions.ResourceNotFoundException:
                pass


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
    assert answer == answers[phase], (row, round(elapsed, 3), answer)
