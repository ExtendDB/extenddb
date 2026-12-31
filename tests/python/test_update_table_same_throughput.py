# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateTable with the table's own provisioned units.

Amazon DynamoDB refuses it whether or not the request names BillingMode
(measured 2026-12-24 on a 5/7 table, twice per row, and again on 9/11 after a
raise). The refusal ends with a sentence about the Developer Guide.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from helpers import wait_for_active

END = (
    "Refer to the Amazon DynamoDB Developer Guide for current limits and how "
    "to request higher limits."
)


def _refusal(read: int, write: int) -> str:
    return (
        "The provisioned throughput for the table will not change. "
        "The requested value equals the current value. "
        f"Current ReadCapacityUnits provisioned for the table: {read}. "
        f"Requested ReadCapacityUnits: {read}. "
        f"Current WriteCapacityUnits provisioned for the table: {write}. "
        f"Requested WriteCapacityUnits: {write}. " + END
    )


def _assert_refused(client, read: int, write: int, **request) -> None:
    for _ in range(2):
        with pytest.raises(ClientError) as exc_info:
            client.update_table(
                ProvisionedThroughput={
                    "ReadCapacityUnits": read,
                    "WriteCapacityUnits": write,
                },
                **request,
            )
        err = exc_info.value.response
        assert err["Error"]["Code"] == "ValidationException"
        assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
        assert err["Error"]["Message"] == _refusal(read, write)


def _provisioned(table_factory, read: int, write: int) -> str:
    return table_factory(
        BillingMode="PROVISIONED",
        ProvisionedThroughput={"ReadCapacityUnits": read, "WriteCapacityUnits": write},
    )


@pytest.mark.parametrize("billing_mode", [None, "PROVISIONED"], ids=["no-mode", "mode"])
def test_same_units_are_refused_with_or_without_billing_mode(
    dynamodb_client, table_factory, billing_mode
):
    name = _provisioned(table_factory, 5, 7)
    extra = {"BillingMode": billing_mode} if billing_mode else {}
    _assert_refused(dynamodb_client, 5, 7, TableName=name, **extra)
    desc = dynamodb_client.describe_table(TableName=name)["Table"]
    assert desc["TableStatus"] == "ACTIVE"


def test_same_units_are_refused_after_a_raise(dynamodb_client, table_factory):
    name = _provisioned(table_factory, 5, 7)
    dynamodb_client.update_table(
        TableName=name,
        ProvisionedThroughput={"ReadCapacityUnits": 9, "WriteCapacityUnits": 11},
    )
    wait_for_active(dynamodb_client, name)
    _assert_refused(dynamodb_client, 9, 11, TableName=name)


@pytest.mark.parametrize("units", [(5, 11), (9, 7)], ids=["read-equal", "write-equal"])
def test_units_with_one_side_equal_are_accepted(dynamodb_client, table_factory, units):
    name = _provisioned(table_factory, 5, 7)
    resp = dynamodb_client.update_table(
        TableName=name,
        ProvisionedThroughput={"ReadCapacityUnits": units[0], "WriteCapacityUnits": units[1]},
    )
    assert resp["TableDescription"]["TableStatus"] == "UPDATING"
    wait_for_active(dynamodb_client, name)


@pytest.mark.parametrize(
    "extra, sentence",
    [
        ({"TableClass": "STANDARD_INFREQUENT_ACCESS"}, "TableClass"),
        ({"DeletionProtectionEnabled": True}, "DeletionProtection"),
        ({"SSESpecification": {"Enabled": False}}, "Server-Side Encryption"),
        ({"SSESpecification": {"Enabled": False}, "TableClass": "STANDARD"}, "Server-Side Encryption"),
        ({"OnDemandThroughput": {"MaxReadRequestUnits": 10}, "DeletionProtectionEnabled": False}, "DeletionProtection"),
    ],
    ids=["table-class", "deletion-protection", "sse", "sse-and-table-class", "on-demand-and-protection"],
)
def test_same_units_beside_a_table_setting_get_the_only_operation_refusal(
    dynamodb_client, table_factory, extra, sentence
):
    name = _provisioned(table_factory, 5, 7)
    for _ in range(2):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_table(
                TableName=name,
                ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 7},
                **extra,
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            "One or more parameter values were invalid: "
            f"{sentence} modification must be the only operation in the request"
        )


_STREAM = {"StreamSpecification": {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"}}


@pytest.mark.parametrize("units", [(5, 7), (6, 8)], ids=["equal", "changed"])
@pytest.mark.parametrize(
    "extra",
    [
        {"DeletionProtectionEnabled": True},
        {"SSESpecification": {"Enabled": False}},
        {"OnDemandThroughput": {"MaxReadRequestUnits": 10}},
        {"TableClass": "STANDARD_INFREQUENT_ACCESS"},
    ],
    ids=["deletion-protection", "sse", "on-demand", "table-class"],
)
def test_a_stream_change_beside_units_gets_the_stream_refusal(
    dynamodb_client, table_factory, units, extra
):
    name = _provisioned(table_factory, 5, 7)
    for _ in range(2):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_table(
                TableName=name,
                ProvisionedThroughput={"ReadCapacityUnits": units[0], "WriteCapacityUnits": units[1]},
                **_STREAM,
                **extra,
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            "One or more parameter values were invalid: "
            "You cannot modify stream status while updating table IOPS"
        )


def test_on_demand_throughput_without_billing_mode_beside_units_is_refused(
    dynamodb_client, table_factory
):
    name = _provisioned(table_factory, 5, 7)
    for _ in range(2):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_table(
                TableName=name,
                ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 7},
                OnDemandThroughput={"MaxReadRequestUnits": 10},
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            "One or more parameter values were invalid: OnDemandThroughput can only be "
            "combined with BillingMode in an UpdateTable request"
        )


_GIX = {
    "IndexName": "gix",
    "KeySchema": [{"AttributeName": "hk", "KeyType": "HASH"}],
    "Projection": {"ProjectionType": "ALL"},
    "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
}
_DEFINITIONS = [{"AttributeName": n, "AttributeType": "S"} for n in ("pk", "hk")]


@pytest.mark.parametrize("units", [(5, 7), (6, 8)], ids=["equal", "changed"])
@pytest.mark.parametrize(
    "action, extra",
    [
        ("create", {"SSESpecification": {"Enabled": False}}),
        ("create", {"TableClass": "STANDARD_INFREQUENT_ACCESS"}),
        ("create", {"DeletionProtectionEnabled": True}),
        ("create", {"OnDemandThroughput": {"MaxReadRequestUnits": 10}}),
        ("delete", {"DeletionProtectionEnabled": True}),
    ],
    ids=["create-sse", "create-table-class", "create-protection", "create-on-demand", "delete-protection"],
)
def test_an_index_change_beside_units_gets_the_index_refusal(
    dynamodb_client, table_factory, units, action, extra
):
    if action == "delete":
        name = table_factory(
            BillingMode="PROVISIONED",
            ProvisionedThroughput={"ReadCapacityUnits": 5, "WriteCapacityUnits": 7},
            AttributeDefinitions=_DEFINITIONS,
            GlobalSecondaryIndexes=[_GIX],
        )
        index = {"GlobalSecondaryIndexUpdates": [{"Delete": {"IndexName": "gix"}}]}
    else:
        name = _provisioned(table_factory, 5, 7)
        index = {"AttributeDefinitions": _DEFINITIONS, "GlobalSecondaryIndexUpdates": [{"Create": _GIX}]}
    for _ in range(2):
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_table(
                TableName=name,
                ProvisionedThroughput={"ReadCapacityUnits": units[0], "WriteCapacityUnits": units[1]},
                **index,
                **extra,
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] == "ValidationException"
        assert err["Message"] == (
            "One or more parameter values were invalid: "
            "You cannot create or delete index while updating table IOPS"
        )
    desc = dynamodb_client.describe_table(TableName=name)["Table"]
    assert desc["TableStatus"] == "ACTIVE"
