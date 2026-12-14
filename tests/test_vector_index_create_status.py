# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A vector index created with its table is CREATING while the table is.

Measured on Amazon DynamoDB in us-east-1 on 12 Dec 2026, on two tables created
with ``CREATE`` below. The CreateTable answer and every DescribeTable while the
table was CREATING (28 and 29 polls, 0.5 s apart) reported the index CREATING.
The first DescribeTable that reported the index ACTIVE, 16.2 s and 17.0 s after
the CreateTable call, reported the table ACTIVE too. No answer carried a
``Backfilling`` member. Right after that DescribeTable, SearchVectors answered
200 with no results, and PutItem answered 200 and wrote the item.

So a client that waits for the index to report ACTIVE sends its next request to
an ACTIVE table. The test skips when the target backend does not support vector
indexes.
"""

from __future__ import annotations

import pytest

from search_vectors_wire import post_vector_table, signed_post, table_name, wait_active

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


def index_follows_table(table: dict) -> None:
    """The index has no Backfilling member, and has the table's status."""
    for index in table["VectorIndexes"]:
        assert "Backfilling" not in index, table
        assert index["IndexStatus"] == table["TableStatus"], table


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
