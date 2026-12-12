# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""An UpdateTable that the service refuses for one of its index actions
changes nothing: the table changes sent beside the index action do not apply,
and neither does another index action of the same request.

Measured in us-east-1 on 2026-12-12 on a PAY_PER_REQUEST table keyed on pk,
with the GSIs GsiOne and GsiTwo on gsiPk and gsiSk: each request twice, the
same answer both times, and DescribeTable unchanged after each.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError
from conftest import _is_real_dynamodb, scoped_table, wait_for_active

GSI_KEYS = [
    {"AttributeName": "gsiPk", "KeyType": "HASH"},
    {"AttributeName": "gsiSk", "KeyType": "RANGE"},
]
GSI_DEFINITIONS = [
    {"AttributeName": name, "AttributeType": "S"} for name in ("pk", "gsiPk", "gsiSk")
]


def _create(name: str) -> dict:
    return {
        "Create": {
            "IndexName": name,
            "KeySchema": GSI_KEYS,
            "Projection": {"ProjectionType": "ALL"},
        }
    }


DELETE_MISSING_INDEX = {"Delete": {"IndexName": "GsiMissing"}}
MISSING_INDEX = "Requested resource not found: Index GsiMissing for table {table}"
ONE_INDEX_ACTION = (
    "Subscriber limit exceeded: Only 1 online index can be created or deleted "
    "simultaneously per table"
)
ONE_INDEX_ACTION_OTHERWISE = "#1742: ExtendDB answers the refused action, not the limit"

# Each row: the members, the service's code and message ({table} is the
# table's name), and what ExtendDB answers when it refuses with another text.
# Each row sets its own values (an unused definition, an on-demand limit, a
# new index name), so a value one row left in the table cannot hide the next
# row's.
REFUSED_INDEX_ACTIONS = {
    "on-demand-throughput": (
        {
            "OnDemandThroughput": {"MaxReadRequestUnits": 200, "MaxWriteRequestUnits": 200},
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX],
        },
        "ResourceNotFoundException",
        MISSING_INDEX,
        None,
    ),
    "attribute-definitions": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS
            + [{"AttributeName": "unusedOne", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX],
        },
        "ResourceNotFoundException",
        MISSING_INDEX,
        None,
    ),
    "attribute-definitions-with-a-create": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS
            + [{"AttributeName": "unusedTwo", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [_create("GsiOne")],
        },
        "ValidationException",
        "Attempting to create an index which already exists",
        "#2113: ExtendDB answers 'One or more parameter values were invalid: "
        "Index already exists: GsiOne'",
    ),
    "billing-mode": (
        {
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 5, "WriteCapacityUnits": 5},
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX],
        },
        "ValidationException",
        "One or more parameter values were invalid: "
        "You cannot create or delete index while updating table IOPS",
        "#1742: ExtendDB answers the missing index, not the IOPS sentence",
    ),
    "create-then-delete": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS,
            "GlobalSecondaryIndexUpdates": [_create("GsiNewOne"), DELETE_MISSING_INDEX],
        },
        "LimitExceededException",
        ONE_INDEX_ACTION,
        ONE_INDEX_ACTION_OTHERWISE,
    ),
    "delete-then-create": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS,
            "GlobalSecondaryIndexUpdates": [DELETE_MISSING_INDEX, _create("GsiNewTwo")],
        },
        "LimitExceededException",
        ONE_INDEX_ACTION,
        ONE_INDEX_ACTION_OTHERWISE,
    ),
    "create-then-create-of-an-existing-index": (
        {
            "AttributeDefinitions": GSI_DEFINITIONS,
            "GlobalSecondaryIndexUpdates": [_create("GsiNewThree"), _create("GsiOne")],
        },
        "LimitExceededException",
        ONE_INDEX_ACTION,
        ONE_INDEX_ACTION_OTHERWISE,
    ),
    "two-deletes-beside-on-demand-throughput": (
        {
            "OnDemandThroughput": {"MaxReadRequestUnits": 300, "MaxWriteRequestUnits": 300},
            "GlobalSecondaryIndexUpdates": [
                DELETE_MISSING_INDEX,
                {"Delete": {"IndexName": "GsiMissingTwo"}},
            ],
        },
        "LimitExceededException",
        ONE_INDEX_ACTION,
        ONE_INDEX_ACTION_OTHERWISE,
    ),
}
ON_EXTENDDB = not _is_real_dynamodb()


def _table_settings(desc: dict) -> dict:
    """The members of a description that the rows above would change."""
    throughput = desc["ProvisionedThroughput"]
    return {
        "BillingMode": desc.get("BillingModeSummary", {}).get("BillingMode"),
        "ProvisionedThroughput": (
            throughput["ReadCapacityUnits"],
            throughput["WriteCapacityUnits"],
        ),
        "OnDemandThroughput": desc.get("OnDemandThroughput"),
        "AttributeDefinitions": sorted(
            (d["AttributeName"], d["AttributeType"]) for d in desc["AttributeDefinitions"]
        ),
        "GlobalSecondaryIndexes": sorted(
            g["IndexName"] for g in desc.get("GlobalSecondaryIndexes", [])
        ),
    }


@pytest.fixture(scope="module")
def answers(dynamodb_client):
    """Each row of REFUSED_INDEX_ACTIONS sent once, in order, to one table: the
    answer, and the table's settings before and after."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=GSI_DEFINITIONS,
        GlobalSecondaryIndexes=[
            {"IndexName": name, "KeySchema": GSI_KEYS, "Projection": {"ProjectionType": "ALL"}}
            for name in ("GsiOne", "GsiTwo")
        ],
    ) as table:
        recorded = {}
        for row, (members, _code, _message, _otherwise) in REFUSED_INDEX_ACTIONS.items():
            before = dynamodb_client.describe_table(TableName=table)["Table"]
            try:
                dynamodb_client.update_table(TableName=table, **members)
                answer = (200, None, None)
            except ClientError as e:
                answer = (
                    e.response["ResponseMetadata"]["HTTPStatusCode"],
                    e.response["Error"]["Code"],
                    e.response["Error"]["Message"],
                )
            wait_for_active(dynamodb_client, table)
            after = dynamodb_client.describe_table(TableName=table)["Table"]
            recorded[row] = (answer, _table_settings(before), _table_settings(after), table)
        yield recorded


@pytest.mark.parametrize("row", list(REFUSED_INDEX_ACTIONS))
def test_the_refused_request_changes_nothing(answers, row):
    answer, before, after, _table = answers[row]
    assert answer[0] == 400, answer
    assert after == before


@pytest.mark.parametrize(
    "row",
    [
        pytest.param(
            row,
            marks=pytest.mark.xfail(ON_EXTENDDB, strict=True, reason=otherwise)
            if otherwise
            else (),
        )
        for row, (_members, _code, _message, otherwise) in REFUSED_INDEX_ACTIONS.items()
    ],
)
def test_the_answer_is_the_services(answers, row):
    answer, _before, _after, table = answers[row]
    _members, code, message, _otherwise = REFUSED_INDEX_ACTIONS[row]
    assert answer == (400, code, message.format(table=table))
