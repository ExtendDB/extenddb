# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable refuses a VectorIndexUpdates element with no action, a vector
index Create whose KEYS_ONLY projection lists NonKeyAttributes, and a request
that creates or deletes a global secondary index beside a vector index Create
or Delete. The table keeps its indexes.

Measured in us-east-1 on 2026-12-17, each request twice with the same answer
both times, on a PAY_PER_REQUEST table keyed on pk, with tenant defined, the
GSI by-tenant on tenant and the vector index idx-drop on embedding.
DescribeTable was the same before and after each request. The element with no
action was measured on 2026-11-13 to 2026-11-20 the same way, and its row runs
on ExtendDB only. The last rows hold the order of these rules after the
billing mode rule, the index rules and the attribute definitions of a Create.
Every Delete names an index that the table does not have.

Requests are raw JSON (a client library may not model vector indexes). The
module skips on a backend that refuses vector indexes.
"""

from __future__ import annotations

import pytest
from conftest import _is_real_dynamodb

import raw_signed_request
from search_vectors_wire import INDEX_NOT_SUPPORTED, expect_vectors, table_name, wait_active

INVALID = "One or more parameter values were invalid: "
TABLE = {
    "AttributeDefinitions": [
        {"AttributeName": "pk", "AttributeType": "S"},
        {"AttributeName": "tenant", "AttributeType": "S"},
    ],
    "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    "BillingMode": "PAY_PER_REQUEST",
    "GlobalSecondaryIndexes": [
        {
            "IndexName": "by-tenant",
            "KeySchema": [{"AttributeName": "tenant", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }
    ],
    "VectorIndexes": [
        {
            "IndexName": "idx-drop",
            "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"},
        }
    ],
}
KEYS_ONLY = {"ProjectionType": "KEYS_ONLY", "NonKeyAttributes": ["label"]}
TITLE = [{"AttributeName": "title", "AttributeType": "S"}]
LIMIT = (
    "LimitExceededException",
    "Subscriber limit exceeded: Only 1 online index can be created or deleted "
    "simultaneously per table",
)
KEYS_ONLY_REFUSED = (
    "ValidationException",
    f"{INVALID}ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified",
)
NO_THROUGHPUT = (
    "ValidationException",
    f"{INVALID}ProvisionedThroughput must be specified when BillingMode is PROVISIONED",
)
UNDEFINED_GSI_KEY = (
    "ValidationException",
    f"{INVALID}AttributeDefinitions is not specified for index: byTitle",
)


def vector_create(name: str, projection: dict | None = None, **extra) -> dict:
    return {
        "Create": {
            "IndexName": name,
            "VectorAttribute": {"AttributeName": "embedding"},
            "Dimensions": 3,
            "DistanceFunction": "COSINE",
            "Projection": projection or {"ProjectionType": "ALL"},
            **extra,
        }
    }


def gsi_create(name: str) -> dict:
    return {
        "Create": {
            "IndexName": name,
            "KeySchema": [{"AttributeName": "title", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }
    }


# Each row: the UpdateTable members, and the service's error type and message.
ROWS = {
    "an-element-with-no-action": (
        {"VectorIndexUpdates": [{}]},
        (
            "ValidationException",
            f"{INVALID}One of VectorIndexUpdate.Create or VectorIndexUpdate.Delete "
            "must not be null",
        ),
    ),
    "keys-only-with-non-key-attributes": (
        {"VectorIndexUpdates": [vector_create("vix", KEYS_ONLY)]},
        KEYS_ONLY_REFUSED,
    ),
    "a-gsi-create-beside-a-vector-create": (
        {
            "AttributeDefinitions": TITLE,
            "GlobalSecondaryIndexUpdates": [gsi_create("byTitle")],
            "VectorIndexUpdates": [vector_create("one")],
        },
        LIMIT,
    ),
    "a-gsi-delete-beside-a-vector-create": (
        {
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "GsiMissing"}}],
            "VectorIndexUpdates": [vector_create("five")],
        },
        LIMIT,
    ),
    "a-vector-delete-beside-a-gsi-create": (
        {
            "AttributeDefinitions": TITLE,
            "GlobalSecondaryIndexUpdates": [gsi_create("byTitleSix")],
            "VectorIndexUpdates": [{"Delete": {"IndexName": "vix-missing"}}],
        },
        LIMIT,
    ),
    "keys-only-before-the-index-limit": (
        {
            "AttributeDefinitions": TITLE,
            "GlobalSecondaryIndexUpdates": [gsi_create("byTitle")],
            "VectorIndexUpdates": [vector_create("vix", KEYS_ONLY)],
        },
        KEYS_ONLY_REFUSED,
    ),
    "keys-only-after-an-undefined-filter-attribute": (
        {
            "VectorIndexUpdates": [
                vector_create(
                    "vix",
                    KEYS_ONLY,
                    SearchSchema=[{"AttributeName": "tier", "SearchSchemaElementType": "INLINE_FILTER"}],
                )
            ]
        },
        (
            "ValidationException",
            f"{INVALID}One element in SearchSchema is not defined in attribute definitions",
        ),
    ),
    "keys-only-after-the-billing-mode": (
        {"BillingMode": "PROVISIONED", "VectorIndexUpdates": [vector_create("vix", KEYS_ONLY)]},
        NO_THROUGHPUT,
    ),
    "the-index-limit-after-the-billing-mode": (
        {
            "BillingMode": "PROVISIONED",
            "VectorIndexUpdates": [vector_create("nine-a"), vector_create("nine-b")],
        },
        NO_THROUGHPUT,
    ),
    "the-index-limit-after-an-undefined-gsi-key": (
        {
            "GlobalSecondaryIndexUpdates": [gsi_create("byTitle")],
            "VectorIndexUpdates": [vector_create("seven")],
        },
        UNDEFINED_GSI_KEY,
    ),
    "two-vector-creates-after-an-undefined-gsi-key": (
        {
            "GlobalSecondaryIndexUpdates": [gsi_create("byTitle")],
            "VectorIndexUpdates": [vector_create("eleven-a"), vector_create("eleven-b")],
        },
        UNDEFINED_GSI_KEY,
    ),
}
EXTENDDB_ONLY = pytest.mark.skipif(
    _is_real_dynamodb(),
    reason="sends an element as an empty object, which this file does not send to the service",
)


def _indexes(client, name: str) -> tuple:
    status, answer = raw_signed_request.client_post(client, "DescribeTable", {"TableName": name})
    assert status == 200, answer
    table = answer["Table"]
    return (
        table["TableStatus"],
        [(g["IndexName"], g["IndexStatus"]) for g in table.get("GlobalSecondaryIndexes", [])],
        [(v["IndexName"], v["IndexStatus"]) for v in table.get("VectorIndexes", [])],
    )


@pytest.fixture(scope="module")
def table(dynamodb_client):
    """The table of the measurement, deleted afterwards."""
    name = table_name()
    status, answer = raw_signed_request.client_post(
        dynamodb_client, "CreateTable", {"TableName": name, **TABLE}
    )
    message = answer.get("message", answer.get("Message"))
    if (status, message) == (400, INDEX_NOT_SUPPORTED) and expect_vectors() is not True:
        pytest.skip("the target backend does not support vector indexes")
    assert status == 200, answer
    try:
        wait_active(name)
        yield name
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(row, marks=[EXTENDDB_ONLY] if row == "an-element-with-no-action" else [])
        for row in ROWS
    ],
)
def test_the_refused_update_keeps_the_indexes(dynamodb_client, table, row):
    members, (error, message) = ROWS[row]
    before = _indexes(dynamodb_client, table)
    status, answer = raw_signed_request.client_post(
        dynamodb_client, "UpdateTable", {"TableName": table, **members}
    )
    got = (status, answer.get("__type", "").rsplit("#", 1)[-1], answer.get("message", answer.get("Message")))
    assert got == (400, error, message), answer
    assert _indexes(dynamodb_client, table) == before
