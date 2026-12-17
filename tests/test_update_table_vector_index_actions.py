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
on ExtendDB only. The other rows hold the order of these rules: the
projection rule comes after the billing mode rule, the index rules and the
attribute definitions of a Create, and the one online index limit comes after
the stream rules and the table lookup. Every Delete names an index that the
table does not have. Where ExtendDB gives the service's error type with
another text, the message test is an expected failure on ExtendDB that names
the issue.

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
NO_VIEW_TYPE = {"StreamEnabled": True}
NEW_IMAGE = {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"}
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
VIEW_TYPE_REQUIRED = (
    "ValidationException",
    f"{INVALID}If stream is being enabled then UpdateViewType is required",
)
INDEX_WITH_STREAM_CHANGE = (
    "ValidationException",
    f"{INVALID}You cannot create or delete index while changing stream status",
)
# {table} is the name the row is sent to.
TABLE_NOT_FOUND = (
    "ResourceNotFoundException",
    "Requested resource not found: Table: {table} not found",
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


# A GSI Create and a vector index Create: two online index actions.
TWO_INDEXES = {
    "AttributeDefinitions": TITLE,
    "GlobalSecondaryIndexUpdates": [gsi_create("byTitle")],
    "VectorIndexUpdates": [vector_create("one")],
}
TWO_VECTOR_INDEXES = {"VectorIndexUpdates": [vector_create("one"), vector_create("two")]}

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
    "a-gsi-create-beside-a-vector-create": (TWO_INDEXES, LIMIT),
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
        {**TWO_INDEXES, "VectorIndexUpdates": [vector_create("vix", KEYS_ONLY)]},
        KEYS_ONLY_REFUSED,
    ),
    "keys-only-after-an-undefined-filter-attribute": (
        {
            "VectorIndexUpdates": [
                vector_create(
                    "vix",
                    KEYS_ONLY,
                    SearchSchema=[
                        {"AttributeName": "tier", "SearchSchemaElementType": "INLINE_FILTER"}
                    ],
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
    "the-index-limit-after-a-stream-without-a-view-type": (
        {**TWO_INDEXES, "StreamSpecification": NO_VIEW_TYPE},
        VIEW_TYPE_REQUIRED,
    ),
    "two-vector-creates-after-a-stream-without-a-view-type": (
        {**TWO_VECTOR_INDEXES, "StreamSpecification": NO_VIEW_TYPE},
        VIEW_TYPE_REQUIRED,
    ),
    "the-index-limit-after-a-stream-disable-with-a-view-type": (
        {**TWO_INDEXES, "StreamSpecification": {**NEW_IMAGE, "StreamEnabled": False}},
        (
            "ValidationException",
            f"{INVALID}If stream is being disabled, then UpdateViewType must not be specified",
        ),
    ),
    "the-index-limit-after-a-table-warm-throughput": (
        {
            **TWO_INDEXES,
            "WarmThroughput": {"ReadUnitsPerSecond": 13000, "WriteUnitsPerSecond": 5000},
        },
        (
            "ValidationException",
            f"{INVALID}Create global secondary index cannot be specified when updating "
            "WarmThroughput",
        ),
    ),
    "the-index-limit-after-a-table-class-and-a-stream-enable": (
        {
            **TWO_INDEXES,
            "TableClass": "STANDARD_INFREQUENT_ACCESS",
            "StreamSpecification": NEW_IMAGE,
        },
        INDEX_WITH_STREAM_CHANGE,
    ),
    "the-index-limit-after-a-stream-disable-without-a-stream": (
        {**TWO_INDEXES, "StreamSpecification": {"StreamEnabled": False}},
        INDEX_WITH_STREAM_CHANGE,
    ),
    "the-index-limit-after-the-stream-change-sentence": (
        {**TWO_INDEXES, "StreamSpecification": NEW_IMAGE},
        INDEX_WITH_STREAM_CHANGE,
    ),
    "a-stream-without-a-view-type-before-the-table-lookup": (
        {**TWO_INDEXES, "StreamSpecification": NO_VIEW_TYPE},
        VIEW_TYPE_REQUIRED,
    ),
    "the-index-limit-after-the-table-lookup": (TWO_INDEXES, TABLE_NOT_FOUND),
    "two-vector-creates-after-the-table-lookup": (TWO_VECTOR_INDEXES, TABLE_NOT_FOUND),
}
# The rows sent to a table that does not exist.
ON_A_MISSING_TABLE = {
    "a-stream-without-a-view-type-before-the-table-lookup",
    "the-index-limit-after-the-table-lookup",
    "two-vector-creates-after-the-table-lookup",
}
# The rows where ExtendDB gives the service's error type with another text.
OTHER_TEXT = {
    "the-index-limit-after-a-table-warm-throughput": (
        "#<WARM-THROUGHPUT-GSI-CREATE>: ExtendDB answers that WarmThroughput must be "
        "the only operation"
    ),
    "the-index-limit-after-a-table-class-and-a-stream-enable": (
        "#<TABLE-CLASS-STREAM-INDEX>: ExtendDB answers that TableClass must be the only operation"
    ),
    "the-index-limit-after-a-stream-disable-without-a-stream": (
        "#<NO-STREAM-INDEX>: ExtendDB answers that the table has no stream to disable"
    ),
    "the-index-limit-after-the-table-lookup": (
        "#1055: ExtendDB answers 'Requested resource not found' without the table name"
    ),
    "two-vector-creates-after-the-table-lookup": (
        "#1055: ExtendDB answers 'Requested resource not found' without the table name"
    ),
}
ON_EXTENDDB = not _is_real_dynamodb()
EXTENDDB_ONLY_ROW = "an-element-with-no-action"
EXTENDDB_ONLY = pytest.mark.skipif(
    not ON_EXTENDDB,
    reason="sends an element as an empty object, which this file does not send to the service",
)


def _marks(row: str, otherwise: str | None = None) -> list:
    """EXTENDDB_ONLY for the row of the empty element, and a strict xfail on
    ExtendDB when ExtendDB answers `otherwise`."""
    marks = [EXTENDDB_ONLY] if row == EXTENDDB_ONLY_ROW else []
    if otherwise:
        marks.append(pytest.mark.xfail(ON_EXTENDDB, strict=True, reason=otherwise))
    return marks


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
def answers(dynamodb_client):
    """Each row of ROWS sent once, in order: the status, error type and
    message, the table it was sent to, and the indexes of the measurement's
    table before and after. The table is deleted afterwards."""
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
        recorded = {}
        for row, (members, _expected) in ROWS.items():
            if row == EXTENDDB_ONLY_ROW and not ON_EXTENDDB:
                continue
            target = f"{name}-missing" if row in ON_A_MISSING_TABLE else name
            before = _indexes(dynamodb_client, name)
            status, answer = raw_signed_request.client_post(
                dynamodb_client, "UpdateTable", {"TableName": target, **members}
            )
            got = (
                status,
                answer.get("__type", "").rsplit("#", 1)[-1],
                answer.get("message", answer.get("Message")),
            )
            recorded[row] = (got, target, before, _indexes(dynamodb_client, name))
        yield recorded
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except dynamodb_client.exceptions.ResourceNotFoundException:
            pass


@pytest.mark.parametrize("row", [pytest.param(row, marks=_marks(row)) for row in ROWS])
def test_the_refused_update_keeps_the_indexes(answers, row):
    (status, error, _message), _target, before, after = answers[row]
    assert (status, error) == (400, ROWS[row][1][0]), answers[row]
    assert after == before


@pytest.mark.parametrize(
    "row", [pytest.param(row, marks=_marks(row, OTHER_TEXT.get(row))) for row in ROWS]
)
def test_the_answer_is_the_services(answers, row):
    (_status, _error, message), target, _before, _after = answers[row]
    assert message == ROWS[row][1][1].format(table=target), answers[row]
