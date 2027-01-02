# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable refuses a VectorIndexUpdates element with no action, a vector
index Create whose KEYS_ONLY projection lists NonKeyAttributes, a request
that creates or deletes a global secondary index beside a vector index Create
or Delete, and an index Create of a name that an index of the table has. The
table keeps its indexes.

Measured in us-east-1 on 2026-12-17, each request twice with the same answer
both times, on a PAY_PER_REQUEST table keyed on pk, with tenant defined, the
GSI by-tenant on tenant and the vector index idx-drop on embedding.
DescribeTable was the same before and after each request. The rows with an
element with no action were measured on 2026-11-13 to 2026-11-20 and on
2026-12-17 the same way, and they run on ExtendDB only. The rows of an index
Create of a name that the table has were measured the same way on
2026-12-18. A vector index Create on the key of a GSI gets the attribute
redefinition text, ahead of the name that GSI holds (measured on 2026-12-20)
and for a new name (measured on 2026-12-15). The other rows hold
the order of these rules. A switch to PROVISIONED beside a vector index action
comes after the billing mode rule and the index rules. The element, attribute
definition and projection rules come after it, element by element, and before
the stream rules. The one online index limit comes after the stream rules,
the stream change sentence and the table lookup. Every Delete names an index
that the table does not have. The rows of a stream disable beside a vector
index Create or Delete go to a table of the same shape with a NEW_IMAGE
stream. Where ExtendDB gives the service's error type with another text, the
message test is an expected failure on ExtendDB that names the issue.

A GSI Update is not an index action of the limit: DynamoDB applies an Update
of by-tenant's OnDemandThroughput beside a vector index Create, on a table of
its own.

Requests are raw JSON (a client library may not model vector indexes). The
module skips on a backend that refuses vector indexes.
"""

from __future__ import annotations

import time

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
FIVE = {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5}
PROVISIONED = {"BillingMode": "PROVISIONED", "ProvisionedThroughput": FIVE}
FILTER = [{"AttributeName": "tier", "SearchSchemaElementType": "INLINE_FILTER"}]
NO_VIEW_TYPE = {"StreamEnabled": True}
NEW_IMAGE = {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"}
GSI_DELETE = {"Delete": {"IndexName": "GsiMissing"}}
LIMIT = (
    "LimitExceededException",
    "Subscriber limit exceeded: Only 1 online index can be created or deleted "
    "simultaneously per table",
)
NO_ACTION = (
    "ValidationException",
    f"{INVALID}One of VectorIndexUpdate.Create or VectorIndexUpdate.Delete must not be null",
)
KEYS_ONLY_REFUSED = (
    "ValidationException",
    f"{INVALID}ProjectionType is KEYS_ONLY, but NonKeyAttributes is specified",
)
UNDEFINED_FILTER_ATTRIBUTE = (
    "ValidationException",
    f"{INVALID}One element in SearchSchema is not defined in attribute definitions",
)
NO_THROUGHPUT = (
    "ValidationException",
    f"{INVALID}ProvisionedThroughput must be specified when BillingMode is PROVISIONED",
)
UNDEFINED_GSI_KEY = (
    "ValidationException",
    f"{INVALID}AttributeDefinitions is not specified for index: byTitle",
)
PAY_PER_REQUEST_MODE = (
    "ValidationException",
    f"{INVALID}Tables with vector indexes must be in PAY_PER_REQUEST mode",
)
TABLE_IOPS = (
    "ValidationException",
    f"{INVALID}You cannot create or delete index while updating table IOPS",
)
VIEW_TYPE_REQUIRED = (
    "ValidationException",
    f"{INVALID}If stream is being enabled then UpdateViewType is required",
)
INDEX_WITH_STREAM_CHANGE = (
    "ValidationException",
    f"{INVALID}You cannot create or delete index while changing stream status",
)
ONE_UPDATE_PER_INDEX = (
    "ValidationException",
    f"{INVALID}Only one vector index update per index is allowed simultaneously. Index: vix",
)
INDEX_EXISTS = ("ValidationException", "Attempting to create an index which already exists")
# A vector index Create on tenant, the key of by-tenant. The braces are
# doubled for the format() of test_the_answer_is_the_services.
TENANT_REDEFINED = (
    "ValidationException",
    f"{INVALID}Attributes cannot be redefined. Please check that your attribute has the same "
    "type as previously defined. Existing schema: Schema:[SchemaElement: key{{tenant:S:HASH}}] "
    "New schema: VectorIndexSchema:[VectorAttribute: key{{tenant:L:3}}]",
)
ON_TENANT = {"AttributeName": "tenant"}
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


def gsi_create(name: str, **extra) -> dict:
    return {
        "Create": {
            "IndexName": name,
            "KeySchema": [{"AttributeName": "title", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            **extra,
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
    "an-element-with-no-action": ({"VectorIndexUpdates": [{}]}, NO_ACTION),
    "keys-only-with-non-key-attributes": (
        {"VectorIndexUpdates": [vector_create("vix", KEYS_ONLY)]},
        KEYS_ONLY_REFUSED,
    ),
    "a-gsi-create-beside-a-vector-create": (TWO_INDEXES, LIMIT),
    "a-gsi-delete-beside-a-vector-create": (
        {
            "GlobalSecondaryIndexUpdates": [GSI_DELETE],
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
    "all-with-non-key-attributes": (
        {
            **TWO_INDEXES,
            "VectorIndexUpdates": [
                vector_create("vix", {"ProjectionType": "ALL", "NonKeyAttributes": ["label"]})
            ],
        },
        (
            "ValidationException",
            f"{INVALID}ProjectionType is ALL, but NonKeyAttributes is specified",
        ),
    ),
    "include-without-non-key-attributes": (
        {
            **TWO_INDEXES,
            "VectorIndexUpdates": [vector_create("vix", {"ProjectionType": "INCLUDE"})],
        },
        (
            "ValidationException",
            f"{INVALID}ProjectionType is INCLUDE, but NonKeyAttributes is not specified",
        ),
    ),
    "keys-only-after-an-undefined-filter-attribute": (
        {"VectorIndexUpdates": [vector_create("vix", KEYS_ONLY, SearchSchema=FILTER)]},
        UNDEFINED_FILTER_ATTRIBUTE,
    ),
    "keys-only-before-a-later-undefined-filter-attribute": (
        {
            "VectorIndexUpdates": [
                vector_create("vix-a", KEYS_ONLY),
                vector_create("vix-b", SearchSchema=FILTER),
            ]
        },
        KEYS_ONLY_REFUSED,
    ),
    "an-undefined-filter-attribute-before-a-later-keys-only": (
        {
            "VectorIndexUpdates": [
                vector_create("vix-a", SearchSchema=FILTER),
                vector_create("vix-b", KEYS_ONLY),
            ]
        },
        UNDEFINED_FILTER_ATTRIBUTE,
    ),
    "an-element-with-no-action-before-an-undefined-filter-attribute": (
        {"VectorIndexUpdates": [{}, vector_create("vix", SearchSchema=FILTER)]},
        NO_ACTION,
    ),
    "keys-only-after-the-billing-mode": (
        {"BillingMode": "PROVISIONED", "VectorIndexUpdates": [vector_create("vix", KEYS_ONLY)]},
        NO_THROUGHPUT,
    ),
    "an-undefined-filter-attribute-after-the-billing-mode": (
        {
            "BillingMode": "PROVISIONED",
            "VectorIndexUpdates": [vector_create("vix", SearchSchema=FILTER)],
        },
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
    "an-undefined-filter-attribute-after-an-undefined-gsi-key": (
        {
            "GlobalSecondaryIndexUpdates": [gsi_create("byTitle")],
            "VectorIndexUpdates": [vector_create("vix", SearchSchema=FILTER)],
        },
        UNDEFINED_GSI_KEY,
    ),
    "the-billing-switch-after-an-undefined-gsi-key": (
        {
            **PROVISIONED,
            "GlobalSecondaryIndexUpdates": [gsi_create("byTitle", ProvisionedThroughput=FIVE)],
            "VectorIndexUpdates": [vector_create("one")],
        },
        UNDEFINED_GSI_KEY,
    ),
    "the-billing-switch-before-keys-only": (
        {**PROVISIONED, "VectorIndexUpdates": [vector_create("vix", KEYS_ONLY)]},
        PAY_PER_REQUEST_MODE,
    ),
    "the-billing-switch-before-an-element-with-no-action": (
        {**PROVISIONED, "VectorIndexUpdates": [{}]},
        PAY_PER_REQUEST_MODE,
    ),
    "the-billing-switch-before-an-undefined-filter-attribute": (
        {**PROVISIONED, "VectorIndexUpdates": [vector_create("vix", SearchSchema=FILTER)]},
        PAY_PER_REQUEST_MODE,
    ),
    "the-billing-switch-before-the-index-limit": (
        {
            **PROVISIONED,
            "AttributeDefinitions": TITLE,
            "GlobalSecondaryIndexUpdates": [gsi_create("byTitle", ProvisionedThroughput=FIVE)],
            "VectorIndexUpdates": [vector_create("one")],
        },
        PAY_PER_REQUEST_MODE,
    ),
    "the-billing-switch-before-the-index-limit-of-a-gsi-delete": (
        {
            **PROVISIONED,
            "GlobalSecondaryIndexUpdates": [GSI_DELETE],
            "VectorIndexUpdates": [vector_create("one")],
        },
        PAY_PER_REQUEST_MODE,
    ),
    "the-billing-switch-beside-a-vector-delete": (
        {**PROVISIONED, "VectorIndexUpdates": [{"Delete": {"IndexName": "vix-missing"}}]},
        PAY_PER_REQUEST_MODE,
    ),
    "the-billing-switch-before-the-table-lookup": (
        {**PROVISIONED, "VectorIndexUpdates": [vector_create("one")]},
        PAY_PER_REQUEST_MODE,
    ),
    "the-billing-switch-after-a-gsi-create-without-throughput": (
        {**PROVISIONED, **TWO_INDEXES},
        (
            "ValidationException",
            f"{INVALID}ProvisionedThroughput is not specified for index: byTitle",
        ),
    ),
    "the-index-limit-after-a-table-throughput": (
        {"ProvisionedThroughput": FIVE, **TWO_INDEXES},
        TABLE_IOPS,
    ),
    "the-index-limit-of-a-gsi-delete-after-a-table-throughput": (
        {
            "ProvisionedThroughput": FIVE,
            "GlobalSecondaryIndexUpdates": [GSI_DELETE],
            "VectorIndexUpdates": [vector_create("one")],
        },
        TABLE_IOPS,
    ),
    "two-vector-creates-after-a-table-throughput": (
        {"ProvisionedThroughput": FIVE, **TWO_VECTOR_INDEXES},
        TABLE_IOPS,
    ),
    "the-per-name-rule-before-all-with-non-key-attributes": (
        {
            "VectorIndexUpdates": [
                vector_create("vix", {"ProjectionType": "ALL", "NonKeyAttributes": ["label"]}),
                vector_create("vix"),
            ]
        },
        ONE_UPDATE_PER_INDEX,
    ),
    "the-per-name-rule-before-include-without-non-key-attributes": (
        {
            "VectorIndexUpdates": [
                vector_create("vix", {"ProjectionType": "INCLUDE"}),
                vector_create("vix"),
            ]
        },
        ONE_UPDATE_PER_INDEX,
    ),
    "keys-only-before-a-stream-without-a-view-type": (
        {
            "VectorIndexUpdates": [vector_create("vix", KEYS_ONLY)],
            "StreamSpecification": NO_VIEW_TYPE,
        },
        KEYS_ONLY_REFUSED,
    ),
    "keys-only-before-a-stream-disable-with-a-view-type": (
        {
            "VectorIndexUpdates": [vector_create("vix", KEYS_ONLY)],
            "StreamSpecification": {**NEW_IMAGE, "StreamEnabled": False},
        },
        KEYS_ONLY_REFUSED,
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
    "two-vector-creates-after-the-stream-change-sentence": (
        {**TWO_VECTOR_INDEXES, "StreamSpecification": NEW_IMAGE},
        INDEX_WITH_STREAM_CHANGE,
    ),
    "the-stream-change-sentence-before-deletion-protection": (
        {
            **TWO_VECTOR_INDEXES,
            "StreamSpecification": NEW_IMAGE,
            "DeletionProtectionEnabled": False,
        },
        INDEX_WITH_STREAM_CHANGE,
    ),
    "a-vector-delete-beside-a-stream-enable": (
        {
            "VectorIndexUpdates": [{"Delete": {"IndexName": "vix-missing"}}],
            "StreamSpecification": NEW_IMAGE,
        },
        INDEX_WITH_STREAM_CHANGE,
    ),
    "a-stream-without-a-view-type-before-the-table-lookup": (
        {**TWO_INDEXES, "StreamSpecification": NO_VIEW_TYPE},
        VIEW_TYPE_REQUIRED,
    ),
    "the-index-limit-after-the-table-lookup": (TWO_INDEXES, TABLE_NOT_FOUND),
    "two-vector-creates-after-the-table-lookup": (TWO_VECTOR_INDEXES, TABLE_NOT_FOUND),
    "a-vector-create-beside-a-stream-disable": (
        {
            "VectorIndexUpdates": [vector_create("one")],
            "StreamSpecification": {"StreamEnabled": False},
        },
        INDEX_WITH_STREAM_CHANGE,
    ),
    "a-vector-delete-beside-a-stream-disable": (
        {
            "VectorIndexUpdates": [{"Delete": {"IndexName": "vix-missing"}}],
            "StreamSpecification": {"StreamEnabled": False},
        },
        INDEX_WITH_STREAM_CHANGE,
    ),
    "a-vector-create-of-a-vector-index-name": (
        {"VectorIndexUpdates": [vector_create("idx-drop")]},
        INDEX_EXISTS,
    ),
    "a-vector-create-of-a-gsi-name": (
        {"VectorIndexUpdates": [vector_create("by-tenant")]},
        INDEX_EXISTS,
    ),
    "a-gsi-create-of-a-vector-index-name": (
        {"AttributeDefinitions": TITLE, "GlobalSecondaryIndexUpdates": [gsi_create("idx-drop")]},
        INDEX_EXISTS,
    ),
    "a-vector-create-of-a-gsi-name-on-its-key": (
        {"VectorIndexUpdates": [vector_create("by-tenant", VectorAttribute=ON_TENANT)]},
        TENANT_REDEFINED,
    ),
    # Before this change, ExtendDB built this index.
    "a-vector-create-on-a-gsi-key": (
        {"VectorIndexUpdates": [vector_create("on-tenant", VectorAttribute=ON_TENANT)]},
        TENANT_REDEFINED,
    ),
    # Last: before this change, ExtendDB applied this request and enabled the stream.
    "a-vector-create-beside-a-stream-enable": (
        {"VectorIndexUpdates": [vector_create("one")], "StreamSpecification": NEW_IMAGE},
        INDEX_WITH_STREAM_CHANGE,
    ),
}
# The rows sent to a table that does not exist.
ON_A_MISSING_TABLE = {
    "the-billing-switch-before-the-table-lookup",
    "a-stream-without-a-view-type-before-the-table-lookup",
    "the-index-limit-after-the-table-lookup",
    "two-vector-creates-after-the-table-lookup",
}
# The rows sent to a table of the same shape with a NEW_IMAGE stream.
ON_A_TABLE_WITH_A_STREAM = {
    "a-vector-create-beside-a-stream-disable",
    "a-vector-delete-beside-a-stream-disable",
}
# The rows where ExtendDB gives the service's error type with another text.
TABLE_IOPS_OTHERWISE = (
    "#1742: ExtendDB answers that ReadCapacityUnits and WriteCapacityUnits cannot be "
    "specified when BillingMode is PAY_PER_REQUEST"
)
PER_NAME_OTHERWISE = "#1932: ExtendDB answers the ProjectionType text of the first element"
OTHER_TEXT = {
    "the-billing-switch-after-a-gsi-create-without-throughput": (
        "#1822: ExtendDB answers that tables with vector indexes must be in PAY_PER_REQUEST mode"
    ),
    "the-index-limit-after-a-table-throughput": TABLE_IOPS_OTHERWISE,
    "the-index-limit-of-a-gsi-delete-after-a-table-throughput": TABLE_IOPS_OTHERWISE,
    "two-vector-creates-after-a-table-throughput": TABLE_IOPS_OTHERWISE,
    "the-per-name-rule-before-all-with-non-key-attributes": PER_NAME_OTHERWISE,
    "the-per-name-rule-before-include-without-non-key-attributes": PER_NAME_OTHERWISE,
    "the-index-limit-after-a-table-warm-throughput": (
        "#2382: ExtendDB answers that WarmThroughput must be the only operation"
    ),
    "the-index-limit-after-a-table-class-and-a-stream-enable": (
        "#2383: ExtendDB answers that TableClass must be the only operation"
    ),
    "the-index-limit-after-a-stream-disable-without-a-stream": (
        "#2384: ExtendDB answers that the table has no stream to disable"
    ),
    "the-index-limit-after-the-table-lookup": (
        "#1055: ExtendDB answers 'Requested resource not found' without the table name"
    ),
    "two-vector-creates-after-the-table-lookup": (
        "#1055: ExtendDB answers 'Requested resource not found' without the table name"
    ),
}
ON_EXTENDDB = not _is_real_dynamodb()
# The rows with an element sent as an empty object, which this file does not
# send to the service.
EXTENDDB_ONLY_ROWS = {
    "an-element-with-no-action",
    "an-element-with-no-action-before-an-undefined-filter-attribute",
    "the-billing-switch-before-an-element-with-no-action",
}
EXTENDDB_ONLY = pytest.mark.skipif(
    not ON_EXTENDDB,
    reason="sends an element as an empty object, which this file does not send to the service",
)


def _marks(row: str, otherwise: str | None = None) -> list:
    """EXTENDDB_ONLY for the rows with an empty element, and a strict xfail on
    ExtendDB when ExtendDB answers `otherwise`."""
    marks = [EXTENDDB_ONLY] if row in EXTENDDB_ONLY_ROWS else []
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


def _create(client, **extra) -> str:
    """A table of the measurement's shape with `extra`, or a skip on a
    backend that refuses vector indexes."""
    name = table_name()
    status, answer = raw_signed_request.client_post(
        client, "CreateTable", {"TableName": name, **TABLE, **extra}
    )
    message = answer.get("message", answer.get("Message"))
    if (status, message) == (400, INDEX_NOT_SUPPORTED) and expect_vectors() is not True:
        pytest.skip("the target backend does not support vector indexes")
    assert status == 200, answer
    return name


def _delete(client, name: str) -> None:
    """Delete the table. A table with an index still building answers
    ResourceInUseException, so the delete is tried again for up to 60 s."""
    deadline = time.monotonic() + 60
    while True:
        try:
            client.delete_table(TableName=name)
            return
        except client.exceptions.ResourceNotFoundException:
            return
        except client.exceptions.ResourceInUseException:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


@pytest.fixture(scope="module")
def answers(dynamodb_client):
    """Each row of ROWS sent once, in order: the status, error type and
    message, the table it was sent to, and the indexes of the measurement's
    table (or of the table with a stream) before and after. The tables are
    deleted afterwards."""
    name = _create(dynamodb_client)
    streamed = _create(dynamodb_client, StreamSpecification=NEW_IMAGE)
    try:
        wait_active(name)
        wait_active(streamed)
        recorded = {}
        for row, (members, _expected) in ROWS.items():
            if row in EXTENDDB_ONLY_ROWS and not ON_EXTENDDB:
                continue
            table = streamed if row in ON_A_TABLE_WITH_A_STREAM else name
            target = f"{name}-missing" if row in ON_A_MISSING_TABLE else table
            before = _indexes(dynamodb_client, table)
            status, answer = raw_signed_request.client_post(
                dynamodb_client, "UpdateTable", {"TableName": target, **members}
            )
            got = (
                status,
                answer.get("__type", "").rsplit("#", 1)[-1],
                answer.get("message", answer.get("Message")),
            )
            recorded[row] = (got, target, before, _indexes(dynamodb_client, table))
        yield recorded
    finally:
        _delete(dynamodb_client, name)
        _delete(dynamodb_client, streamed)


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


GSI_UPDATE_BESIDE_A_VECTOR_CREATE = {
    "GlobalSecondaryIndexUpdates": [
        {
            "Update": {
                "IndexName": "by-tenant",
                "OnDemandThroughput": {"MaxReadRequestUnits": 10, "MaxWriteRequestUnits": 10},
            }
        }
    ],
    "VectorIndexUpdates": [vector_create("ten")],
}


@pytest.fixture(scope="module")
def gsi_update_answer(dynamodb_client):
    """The answer to GSI_UPDATE_BESIDE_A_VECTOR_CREATE on a table of its own,
    which the service changes. The table is deleted afterwards, once the
    vector index the request created is ACTIVE: the service builds it for
    minutes and refuses the delete while it builds."""
    name = _create(dynamodb_client)
    try:
        wait_active(name)
        status, answer = raw_signed_request.client_post(
            dynamodb_client, "UpdateTable", {"TableName": name, **GSI_UPDATE_BESIDE_A_VECTOR_CREATE}
        )
        yield status, answer.get("__type", "").rsplit("#", 1)[-1], answer
    finally:
        wait_active(name)
        _delete(dynamodb_client, name)


def test_a_gsi_update_is_not_an_index_action_of_the_limit(gsi_update_answer):
    _status, error, answer = gsi_update_answer
    assert error != LIMIT[0], answer


@pytest.mark.xfail(
    ON_EXTENDDB,
    strict=True,
    reason="#716: ExtendDB answers that UpdateGlobalSecondaryIndex is not yet supported",
)
def test_a_gsi_update_beside_a_vector_create_is_applied(gsi_update_answer):
    status, _error, answer = gsi_update_answer
    assert status == 200, answer
