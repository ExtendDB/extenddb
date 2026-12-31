# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The text of two Query key-condition refusals.

Amazon DynamoDB names both operands of a BETWEEN whose bounds are reversed, after
the rule, and calls an empty key operand "not valid" (not "invalid"):

    Invalid KeyConditionExpression: The BETWEEN operator requires upper bound to be
    greater than or equal to lower bound; lower bound operand: AttributeValue: {N:9},
    upper bound operand: AttributeValue: {N:1}

    One or more parameter values are not valid. The AttributeValue for a key
    attribute cannot contain an empty string value. Key: sk

Reported by the Couchbase backend's reviewer; the error classes already matched.

The file runs on the Couchbase backend only. The shared engine answers these
requests with 200 on SQLite (and the other backends), where Amazon DynamoDB
refuses them; closing that gap is a change to the engine, not to this file.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import configured_backend, scoped_table

pytestmark = pytest.mark.skipif(
    configured_backend() != "couchbase",
    reason="the Couchbase backend words these refusals as the service does; "
    "the shared engine answers 200 on the other backends",
)

BETWEEN = (
    "Invalid KeyConditionExpression: The BETWEEN operator requires upper bound to be "
    "greater than or equal to lower bound; lower bound operand: AttributeValue: {lo}, "
    "upper bound operand: AttributeValue: {hi}"
)
EMPTY = (
    "One or more parameter values are not valid. The AttributeValue for a key attribute "
    "cannot contain an empty string value. Key: {key}"
)


@pytest.fixture(scope="module")
def sk_table(dynamodb_client):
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


def _refusal(client, table, expression, values):
    with pytest.raises(ClientError) as exc:
        client.query(
            TableName=table,
            KeyConditionExpression=expression,
            ExpressionAttributeValues=values,
        )
    err = exc.value.response["Error"]
    assert err["Code"] == "ValidationException"
    return err["Message"]


def test_a_reversed_between_names_both_operands(dynamodb_client, sk_table):
    got = _refusal(
        dynamodb_client,
        sk_table,
        "pk = :p AND sk BETWEEN :hi AND :lo",
        {":p": {"S": "a"}, ":hi": {"S": "z"}, ":lo": {"S": "a"}},
    )
    assert got == BETWEEN.format(lo="{S:z}", hi="{S:a}")


@pytest.mark.parametrize(
    "expression",
    [
        "pk = :p AND sk = :e",
        "pk = :p AND sk > :e",
        "pk = :p AND sk BETWEEN :e AND :x",
        "pk = :p AND begins_with(sk, :e)",
    ],
)
def test_an_empty_sort_key_operand_is_not_valid(dynamodb_client, sk_table, expression):
    got = _refusal(
        dynamodb_client,
        sk_table,
        expression,
        {
            k: v
            for k, v in {":p": {"S": "a"}, ":e": {"S": ""}, ":x": {"S": "x"}}.items()
            if k in expression
        },
    )
    assert got == EMPTY.format(key="sk")
