# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Select rules on Query and Scan: the ALL_PROJECTED_ATTRIBUTES rule without an IndexName and the Scan Select rules.

Amazon DynamoDB answers ``1 validation error detected:
ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName``
on Query, with a KeyConditionExpression or legacy KeyConditions and with
ConsistentRead, and on Scan (measured 2026-10-25 at 21:13 UTC, us-east-1,
each request twice).

The Scan Select rules carry the same prefix, also beside a Limit, a filter and any
ExclusiveStartKey (measured 2026-12-23, us-east-1, each request twice).

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

MESSAGE = (
    "1 validation error detected: "
    "ALL_PROJECTED_ATTRIBUTES can be used only when Querying using an IndexName"
)


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    ) as name:
        yield name


def _message(func) -> str:
    with pytest.raises(ClientError) as exc_info:
        func()
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException", err
    return err["Message"]


@pytest.mark.parametrize("consistent", [False, True])
def test_query_key_condition_expression(dynamodb_client, table, consistent):
    msg = _message(
        lambda: dynamodb_client.query(
            TableName=table,
            KeyConditionExpression="pk = :p",
            ExpressionAttributeValues={":p": {"S": "absent"}},
            Select="ALL_PROJECTED_ATTRIBUTES",
            ConsistentRead=consistent,
        )
    )
    assert msg == MESSAGE


def test_query_legacy_key_conditions(dynamodb_client, table):
    msg = _message(
        lambda: dynamodb_client.query(
            TableName=table,
            KeyConditions={
                "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "absent"}]}
            },
            Select="ALL_PROJECTED_ATTRIBUTES",
        )
    )
    assert msg == MESSAGE


def test_scan(dynamodb_client, table):
    msg = _message(
        lambda: dynamodb_client.scan(TableName=table, Select="ALL_PROJECTED_ATTRIBUTES")
    )
    assert msg == MESSAGE


SPECIFIC = "Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES"
ALL_ATTRIBUTES_BODY = "Cannot specify the ProjectionExpression when choosing to get ALL_ATTRIBUTES"
COUNT_BODY = "Cannot specify the ProjectionExpression when choosing to get only the Count"
PROJECTED_BODY = "Cannot specify the ProjectionExpression when choosing to get ALL_PROJECTED_ATTRIBUTES"


@pytest.fixture(scope="module")
def lsi_table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
            {"AttributeName": "lk", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        LocalSecondaryIndexes=[
            {
                "IndexName": "lsi1",
                "KeySchema": [
                    {"AttributeName": "pk", "KeyType": "HASH"},
                    {"AttributeName": "lk", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    ) as name:
        yield name


@pytest.mark.parametrize(
    "kwargs, body",
    [
        ({"Select": "SPECIFIC_ATTRIBUTES"}, SPECIFIC),
        ({"Select": "SPECIFIC_ATTRIBUTES", "Limit": 1}, SPECIFIC),
        (
            {
                "Select": "SPECIFIC_ATTRIBUTES",
                "FilterExpression": "attribute_exists(x)",
            },
            SPECIFIC,
        ),
        (
            {
                "Select": "SPECIFIC_ATTRIBUTES",
                "ExclusiveStartKey": {"pk": {"S": "a"}, "sk": {"S": "b"}},
            },
            SPECIFIC,
        ),
        (
            {"Select": "SPECIFIC_ATTRIBUTES", "ExclusiveStartKey": {"pk": {"S": "a"}}},
            SPECIFIC,
        ),
        (
            {
                "Select": "SPECIFIC_ATTRIBUTES",
                "ExclusiveStartKey": {"pk": {"N": "1"}, "sk": {"S": "b"}},
            },
            SPECIFIC,
        ),
        (
            {"Select": "ALL_ATTRIBUTES", "ProjectionExpression": "pk"},
            ALL_ATTRIBUTES_BODY,
        ),
        ({"Select": "COUNT", "ProjectionExpression": "pk"}, COUNT_BODY),
        (
            {"Select": "ALL_PROJECTED_ATTRIBUTES", "ProjectionExpression": "pk"},
            PROJECTED_BODY,
        ),
    ],
)
def test_scan_select_rules_carry_the_prefix(dynamodb_client, table, kwargs, body):
    msg = _message(lambda: dynamodb_client.scan(TableName=table, **kwargs))
    assert msg == "1 validation error detected: " + body


@pytest.mark.parametrize(
    "kwargs, body",
    [
        ({"Select": "SPECIFIC_ATTRIBUTES"}, SPECIFIC),
        ({"Select": "ALL_ATTRIBUTES", "ProjectionExpression": "pk"}, ALL_ATTRIBUTES_BODY),
        ({"Select": "COUNT", "ProjectionExpression": "pk"}, COUNT_BODY),
        (
            {"Select": "ALL_PROJECTED_ATTRIBUTES", "ProjectionExpression": "pk"},
            PROJECTED_BODY,
        ),
    ],
)
def test_scan_select_rules_carry_the_prefix_on_an_index(
    dynamodb_client, lsi_table, kwargs, body
):
    msg = _message(
        lambda: dynamodb_client.scan(TableName=lsi_table, IndexName="lsi1", **kwargs)
    )
    assert msg == "1 validation error detected: " + body
