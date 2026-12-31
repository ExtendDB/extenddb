# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Query refuses an absent key condition and a Select fault before it looks up the table.

Every row below is one measured on the service in us-east-1 on 2026-12-25, two
sends each with the same answer. Table ``t`` has HASH ``pk`` (S) and an index
``gsi1`` with HASH ``gk`` (S), projection ALL.

- No key condition, then an empty legacy ``KeyConditions``, then the Select
  checks, come ahead of a table that does not exist, an index that does not
  exist and a ``ConsistentRead`` on a GSI.
- A ``TableName`` of a bad length comes ahead of all of them (measured
  2026-12-31).
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from helpers import unique_name, wait_for_active, wait_for_deleted

EITHER = (
    "Either the KeyConditions or KeyConditionExpression parameter must be specified in "
    "the request."
)
EMPTY_CONDITIONS = "Conditions must be at least length 1"


def _projection_beside(what: str) -> str:
    return (
        "1 validation error detected: Cannot specify the ProjectionExpression when "
        f"choosing to get {what}"
    )


SELECT_FAULTS = [
    ({"Select": "COUNT", "ProjectionExpression": "a"}, _projection_beside("only the Count")),
    (
        {"Select": "ALL_ATTRIBUTES", "ProjectionExpression": "a"},
        _projection_beside("ALL_ATTRIBUTES"),
    ),
    (
        {"Select": "ALL_PROJECTED_ATTRIBUTES", "ProjectionExpression": "a"},
        _projection_beside("ALL_PROJECTED_ATTRIBUTES"),
    ),
    (
        {"Select": "SPECIFIC_ATTRIBUTES"},
        (
            "1 validation error detected: Must specify the AttributesToGet or "
            "ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES"
        ),
    ),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    name = unique_name("qsel")
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "gk", "AttributeType": "S"},
        ],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
        BillingMode="PAY_PER_REQUEST",
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi1",
                "KeySchema": [{"AttributeName": "gk", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ],
    )
    try:
        wait_for_active(dynamodb_client, name)
        yield name
    finally:
        dynamodb_client.delete_table(TableName=name)
        wait_for_deleted(dynamodb_client, name)


def _bases(table: str) -> dict[str, dict]:
    absent = unique_name("qsel-absent")
    return {
        "absent table": {"TableName": absent},
        "absent index": {"TableName": table, "IndexName": "nope-idx"},
        "consistent read on a GSI": {
            "TableName": table,
            "IndexName": "gsi1",
            "ConsistentRead": True,
        },
    }


KEY_CONDITION = {"KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": {":v": {"S": "a"}}}
INDEX_KEY_CONDITION = {
    "KeyConditionExpression": "gk = :v",
    "ExpressionAttributeValues": {":v": {"S": "a"}},
}


def _refused(client, message: str, **request) -> None:
    with pytest.raises(ClientError) as exc_info:
        client.query(**request)
    err = exc_info.value.response
    assert err["Error"]["Code"] == "ValidationException", err["Error"]["Message"]
    assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert err["Error"]["Message"] == message


@pytest.mark.parametrize("base", ["absent table", "absent index", "consistent read on a GSI"])
@pytest.mark.parametrize("fault, message", SELECT_FAULTS, ids=[f["Select"] for f, _ in SELECT_FAULTS])
def test_a_select_fault_comes_before_the_lookup(dynamodb_client, table, base, fault, message):
    condition = INDEX_KEY_CONDITION if "GSI" in base else KEY_CONDITION
    _refused(dynamodb_client, message, **_bases(table)[base], **condition, **fault)


@pytest.mark.parametrize("base", ["absent table", "absent index", "consistent read on a GSI"])
def test_an_absent_key_condition_comes_before_the_lookup(dynamodb_client, table, base):
    _refused(dynamodb_client, EITHER, **_bases(table)[base])
    _refused(dynamodb_client, EITHER, **_bases(table)[base], Select="COUNT", ProjectionExpression="a")


@pytest.mark.parametrize("base", ["absent table", "absent index", "consistent read on a GSI"])
def test_an_empty_key_conditions_comes_before_the_lookup(dynamodb_client, table, base):
    _refused(dynamodb_client, EMPTY_CONDITIONS, **_bases(table)[base], KeyConditions={})
    _refused(
        dynamodb_client,
        EMPTY_CONDITIONS,
        **_bases(table)[base],
        KeyConditions={},
        Select="COUNT",
        ProjectionExpression="a",
    )


def test_all_projected_attributes_without_an_index_comes_before_the_table(dynamodb_client):
    _refused(
        dynamodb_client,
        "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only when "
        "Querying using an IndexName",
        TableName=unique_name("qsel-absent"),
        Select="ALL_PROJECTED_ATTRIBUTES",
        **KEY_CONDITION,
    )


@pytest.mark.parametrize(
    "condition",
    [
        {"KeyConditionExpression": "pk > :v", "ExpressionAttributeValues": {":v": {"S": "a"}}},
        {"KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "a"}]}}},
    ],
    ids=["range on the HASH key", "legacy KeyConditions"],
)
def test_a_select_fault_with_other_key_conditions_comes_before_the_table(dynamodb_client, condition):
    _refused(
        dynamodb_client,
        _projection_beside("only the Count"),
        TableName=unique_name("qsel-absent"),
        Select="COUNT",
        ProjectionExpression="a",
        **condition,
    )


# Measured on the service in us-east-1 on 2026-12-31, two sends each.
NAME_FAULTS = [
    (
        "",
        "1 validation error detected: Value at 'TableName' failed to satisfy constraint: "
        "Member must have length greater than or equal to 1",
    ),
    (
        "ab",
        "1 validation error detected: Value 'ab' at 'tableName' failed to satisfy "
        "constraint: Member must have length greater than or equal to 3",
    ),
    (
        "a" * 300,
        f"1 validation error detected: Value '{'a' * 300}' at 'tableName' failed to "
        "satisfy constraint: Member must have length less than or equal to 255",
    ),
    (
        "a" * 1025,
        "1 validation error detected: Value at 'TableName' failed to satisfy constraint: "
        "Member must have length less than or equal to 1024",
    ),
]


@pytest.mark.parametrize(
    "extra",
    [
        {**KEY_CONDITION, "Select": "COUNT", "ProjectionExpression": "a"},
        {},
        {"KeyConditions": {}},
    ],
    ids=["Select fault", "no key condition", "empty KeyConditions"],
)
@pytest.mark.parametrize("name, message", NAME_FAULTS, ids=["empty", "2", "300", "1025"])
def test_a_table_name_of_a_bad_length_comes_first(raw_client, name, message, extra):
    _refused(raw_client, message, TableName=name, **extra)
