# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""An UpdateTable GlobalSecondaryIndexUpdates action that names a local
secondary index is refused and changes nothing: the LSI stays, its sort key
stays in AttributeDefinitions, the other changes of the request do not apply,
and the items stay queryable through the LSI.

Measured in us-east-1 on 2026-12-28 on a PAY_PER_REQUEST table keyed on pk
and sk, with the LSI LsiOne on lsiSk and the GSI GsiOne on gpk: each request
twice, the same answer both times, and DescribeTable unchanged after each.
The WarmThroughput and TableClass rows were measured the same way the same day.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError
from conftest import scoped_table, wait_for_active

KEYS_ONLY = {"ProjectionType": "KEYS_ONLY"}
DEFINITIONS = [
    {"AttributeName": name, "AttributeType": "S"} for name in ("pk", "sk", "lsiSk", "gpk")
]
ON_DEMAND = {"MaxReadRequestUnits": 100, "MaxWriteRequestUnits": 100}
DELETE_LSI = {"Delete": {"IndexName": "LsiOne"}}
DELETE_REFUSED = "Cannot delete an index that is not a GlobalSecondaryIndex: LsiOne"
UPDATE_REFUSED = "Cannot update an index that is not a GlobalSecondaryIndex: LsiOne"
TABLE_CLASS_ONLY = (
    "One or more parameter values were invalid: "
    "TableClass modification must be the only operation in the request"
)

# Each row: the members sent beside TableName, and the service's message. The
# code is ValidationException for every row.
REFUSED = {
    "delete": ({"GlobalSecondaryIndexUpdates": [DELETE_LSI]}, DELETE_REFUSED),
    "delete-beside-on-demand-throughput": (
        {"OnDemandThroughput": ON_DEMAND, "GlobalSecondaryIndexUpdates": [DELETE_LSI]},
        DELETE_REFUSED,
    ),
    "delete-beside-the-tables-billing-mode": (
        {"BillingMode": "PAY_PER_REQUEST", "GlobalSecondaryIndexUpdates": [DELETE_LSI]},
        DELETE_REFUSED,
    ),
    "update-with-on-demand-throughput": (
        {
            "GlobalSecondaryIndexUpdates": [
                {"Update": {"IndexName": "LsiOne", "OnDemandThroughput": ON_DEMAND}}
            ]
        },
        UPDATE_REFUSED,
    ),
    "update-with-provisioned-throughput": (
        {
            "GlobalSecondaryIndexUpdates": [
                {
                    "Update": {
                        "IndexName": "LsiOne",
                        "ProvisionedThroughput": {
                            "ReadCapacityUnits": 1,
                            "WriteCapacityUnits": 1,
                        },
                    }
                }
            ]
        },
        UPDATE_REFUSED,
    ),
    # The service answers these members' rules ahead of the LSI texts.
    "update-beside-a-gsi-warm-throughput-decrease": (
        {
            "GlobalSecondaryIndexUpdates": [
                {"Update": {"IndexName": "LsiOne"}},
                {
                    "Update": {
                        "IndexName": "GsiOne",
                        "WarmThroughput": {"ReadUnitsPerSecond": 1, "WriteUnitsPerSecond": 1},
                    }
                },
            ]
        },
        "One or more parameter values were invalid: Requested ReadUnitsPerSecond for "
        "WarmThroughput for index GsiOne is lower than current WarmThroughput, decreasing "
        "WarmThroughput is not supported",
    ),
    "delete-beside-table-class": (
        {"TableClass": "STANDARD", "GlobalSecondaryIndexUpdates": [DELETE_LSI]},
        TABLE_CLASS_ONLY,
    ),
    "update-beside-table-class": (
        {
            "TableClass": "STANDARD",
            "GlobalSecondaryIndexUpdates": [
                {"Update": {"IndexName": "LsiOne", "OnDemandThroughput": ON_DEMAND}}
            ],
        },
        TABLE_CLASS_ONLY,
    ),
    "create-of-a-gsi-named-like-the-lsi": (
        {
            "AttributeDefinitions": [{"AttributeName": "gpk", "AttributeType": "S"}],
            "GlobalSecondaryIndexUpdates": [
                {
                    "Create": {
                        "IndexName": "LsiOne",
                        "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                        "Projection": KEYS_ONLY,
                    }
                }
            ],
        },
        "Attempting to create an index which already exists",
    ),
}
# Members of a description that can change while the table does not: the
# service refreshes the item counts and the sizes about every six hours.
VOLATILE = {"ItemCount", "TableSizeBytes", "IndexSizeBytes"}


def _settled(value):
    """A description, or a member of one, without its VOLATILE members."""
    if isinstance(value, dict):
        return {k: _settled(v) for k, v in value.items() if k not in VOLATILE}
    if isinstance(value, list):
        return [_settled(v) for v in value]
    return value


def _through_the_lsi(client, table: str) -> list[str]:
    items = client.query(
        TableName=table,
        IndexName="LsiOne",
        KeyConditionExpression="pk = :p",
        ExpressionAttributeValues={":p": {"S": "p"}},
    )["Items"]
    return [item["sk"]["S"] for item in items]


@pytest.fixture(scope="module")
def answers(dynamodb_client):
    """Each row of REFUSED sent once, in order: the answer, the description
    before and after, and the LSI's items after."""
    with scoped_table(
        dynamodb_client,
        attribute_definitions=DEFINITIONS,
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        LocalSecondaryIndexes=[
            {
                "IndexName": "LsiOne",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "lsiSk", "KeyType": "RANGE"},
                ],
                "Projection": KEYS_ONLY,
            }
        ],
        GlobalSecondaryIndexes=[
            {
                "IndexName": "GsiOne",
                "KeySchema": [{"AttributeName": "gpk", "KeyType": "HASH"}],
                "Projection": KEYS_ONLY,
            }
        ],
    ) as table:
        for i in range(3):
            dynamodb_client.put_item(
                TableName=table,
                Item={
                    "pk": {"S": "p"},
                    "sk": {"S": f"s{i}"},
                    "lsiSk": {"S": f"l{2 - i}"},
                    "gpk": {"S": f"g{i}"},
                },
            )
        recorded = {}
        for row, (members, _message) in REFUSED.items():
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
            recorded[row] = (
                answer,
                _settled(before),
                _settled(after),
                _through_the_lsi(dynamodb_client, table),
            )
        yield recorded


@pytest.mark.parametrize("row", list(REFUSED))
def test_the_answer_is_the_services(answers, row):
    answer, _before, _after, _items = answers[row]
    assert answer == (400, "ValidationException", REFUSED[row][1])


@pytest.mark.parametrize("row", list(REFUSED))
def test_the_refused_request_changes_nothing(answers, row):
    _answer, before, after, items = answers[row]
    assert after == before
    assert [i["IndexName"] for i in after["LocalSecondaryIndexes"]] == ["LsiOne"]
    assert "lsiSk" in [a["AttributeName"] for a in after["AttributeDefinitions"]]
    # LsiOne orders the items by lsiSk, the reverse of sk.
    assert items == ["s2", "s1", "s0"]
