# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable of a table that does not exist, with a stream change beside
another change: the service answers the sentence for the pair ahead of the
missing table, except for a billing mode change without ProvisionedThroughput.

Measured in us-east-1 on 2026-12-24 for a table name no table carries: each
request twice, the same answer both times.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

INVALID = "One or more parameter values were invalid: "
STREAM = {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"}
UNITS = {"ReadCapacityUnits": 6, "WriteCapacityUnits": 6}
INDEX_KEYS = {
    "IndexName": "idx1",
    "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
    "Projection": {"ProjectionType": "ALL"},
}

IOPS = INVALID + "You cannot modify stream status while updating table IOPS"
INDEX = INVALID + "You cannot create or delete index while changing stream status"
PROTECTION = INVALID + "DeletionProtection modification must be the only operation in the request"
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
}


@pytest.mark.parametrize("name", ROWS)
def test_missing_table_with_a_stream_change(dynamodb_client, unique_table_name, name):
    extra, expected = ROWS[name]
    with pytest.raises(ClientError) as ei:
        dynamodb_client.update_table(
            TableName=unique_table_name, StreamSpecification=STREAM, **extra
        )
    err = ei.value.response["Error"]
    if expected == NOT_FOUND:
        assert err["Code"] == NOT_FOUND, err
    else:
        assert (err["Code"], err["Message"]) == ("ValidationException", expected), err
