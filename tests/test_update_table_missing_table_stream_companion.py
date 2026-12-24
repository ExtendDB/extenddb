# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable of a table that does not exist, with a stream change beside
another change: the service answers the sentence for the pair ahead of the
missing table, except for a billing mode change without ProvisionedThroughput.

Measured in us-east-1 on 2026-12-24 for a table name no table carries: each
request twice, the same answer both times. Requests are raw JSON, because a
client library may not model vector indexes.
"""

from __future__ import annotations

import pytest

import raw_signed_request

INVALID = "One or more parameter values were invalid: "
STREAM = {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"}
DISABLE = {"StreamEnabled": False}
WARM = {"ReadUnitsPerSecond": 13000, "WriteUnitsPerSecond": 5000}
VECTOR_INDEX = {
    "IndexName": "vec1",
    "VectorAttribute": {"AttributeName": "emb"},
    "Dimensions": 4,
    "DistanceFunction": "COSINE",
    "Projection": {"ProjectionType": "KEYS_ONLY"},
}
DEFINITIONS = [{"AttributeName": "g", "AttributeType": "S"}]
UNITS = {"ReadCapacityUnits": 6, "WriteCapacityUnits": 6}
INDEX_KEYS = {
    "IndexName": "idx1",
    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
    "Projection": {"ProjectionType": "ALL"},
}

IOPS = INVALID + "You cannot modify stream status while updating table IOPS"
INDEX = INVALID + "You cannot create or delete index while changing stream status"
PROTECTION = INVALID + "DeletionProtection modification must be the only operation in the request"
WARM_ONLY = INVALID + "WarmThroughput must be the only operation in the request"
NOT_FOUND = "ResourceNotFoundException"

ROWS = {
    "throughput": ({"ProvisionedThroughput": UNITS}, IOPS),
    "provisioned": ({"BillingMode": "PROVISIONED", "ProvisionedThroughput": UNITS}, IOPS),
    "throughput-and-protection": (
        {"ProvisionedThroughput": UNITS, "DeletionProtectionEnabled": True},
        IOPS,
    ),
    "index-create": (
        {
            "AttributeDefinitions": [{"AttributeName": "g", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [{"Create": INDEX_KEYS}],
        },
        INDEX,
    ),
    "index-delete": ({"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "idx1"}}]}, INDEX),
    "on-demand-and-index-delete": (
        {
            "BillingMode": "PAY_PER_REQUEST",
            "GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "idx1"}}],
        },
        INDEX,
    ),
    "on-demand-and-protection": (
        {"BillingMode": "PAY_PER_REQUEST", "DeletionProtectionEnabled": True},
        PROTECTION,
    ),
    "on-demand": ({"BillingMode": "PAY_PER_REQUEST"}, NOT_FOUND),
    "index-throughput": (
        {"GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "idx1", "ProvisionedThroughput": UNITS}}]},
        NOT_FOUND,
    ),
    "stream-alone": ({}, NOT_FOUND),
    "protection": ({"DeletionProtectionEnabled": True}, PROTECTION),
    "index-update-warm-throughput": (
        {"GlobalSecondaryIndexUpdates": [{"Update": {"IndexName": "idx1", "WarmThroughput": WARM}}]},
        WARM_ONLY,
    ),
    "throughput-and-index-create": (
        {
            "ProvisionedThroughput": UNITS,
            "AttributeDefinitions": DEFINITIONS,
            "GlobalSecondaryIndexUpdates": [{"Create": INDEX_KEYS}],
        },
        IOPS,
    ),
    "index-create-and-protection": (
        {
            "DeletionProtectionEnabled": True,
            "AttributeDefinitions": DEFINITIONS,
            "GlobalSecondaryIndexUpdates": [{"Create": INDEX_KEYS}],
        },
        INDEX,
    ),
    "vector-index-create": ({"VectorIndexUpdates": [{"Create": VECTOR_INDEX}]}, INDEX),
    "vector-index-delete": ({"VectorIndexUpdates": [{"Delete": {"IndexName": "vec1"}}]}, INDEX),
    "vector-index-create-and-throughput": (
        {"ProvisionedThroughput": UNITS, "VectorIndexUpdates": [{"Create": VECTOR_INDEX}]},
        IOPS,
    ),
}
# The same pairs with a stream disable in place of the enable.
DISABLE_ROWS = {
    "disable-throughput": ({"ProvisionedThroughput": UNITS}, IOPS),
    "disable-protection": ({"DeletionProtectionEnabled": True}, PROTECTION),
    "disable-index-delete": (
        {"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "idx1"}}]},
        INDEX,
    ),
    "disable-vector-index-create": ({"VectorIndexUpdates": [{"Create": VECTOR_INDEX}]}, INDEX),
    "disable-on-demand": ({"BillingMode": "PAY_PER_REQUEST"}, NOT_FOUND),
}


def _send(client, table: str, stream: dict, extra: dict, expected: str) -> None:
    status, answer = raw_signed_request.client_post(
        client, "UpdateTable", {"TableName": table, "StreamSpecification": stream, **extra}
    )
    code = answer.get("__type", "").rsplit("#", 1)[-1]
    message = answer.get("message", answer.get("Message"))
    assert status == 400, answer
    if expected == NOT_FOUND:
        assert code == NOT_FOUND, answer
    else:
        assert (code, message) == ("ValidationException", expected), answer


@pytest.mark.parametrize("name", ROWS)
def test_missing_table_with_a_stream_enable(dynamodb_client, unique_table_name, name):
    extra, expected = ROWS[name]
    _send(dynamodb_client, unique_table_name, STREAM, extra, expected)


@pytest.mark.parametrize("name", DISABLE_ROWS)
def test_missing_table_with_a_stream_disable(dynamodb_client, unique_table_name, name):
    extra, expected = DISABLE_ROWS[name]
    _send(dynamodb_client, unique_table_name, DISABLE, extra, expected)
