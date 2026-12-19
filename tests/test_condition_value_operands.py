# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Condition functions on a value or a ``size()`` call, on UpdateItem and DeleteItem.

``begins_with``, ``contains`` and ``attribute_type`` take a ``:value`` or a
``size()`` call as their first operand, and the service evaluates the function
on it. Every row was measured against Amazon DynamoDB in us-east-1 on
2026-12-15, each request twice: a holding condition applies the write, and a
failing one answers ConditionalCheckFailedException and leaves the item as
stored.

On MongoDB (#2124), a condition on a table with no index and no stream is
compiled to a MongoDB filter while the server's cache records that the table
has no index. Each test puts its item immediately before the conditional
write, so the write finds that entry.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

KEY = {"pk": {"S": "k1"}}
ITEM = {**KEY, "s": {"S": "beta"}}

# (ConditionExpression, ExpressionAttributeValues, whether the condition holds)
ROWS = [
    ("begins_with(:a, :b)", {":a": {"S": "ab"}, ":b": {"S": "a"}}, True),
    ("begins_with(:a, :b)", {":a": {"S": "a"}, ":b": {"S": "b"}}, False),
    ("begins_with(:a, :b)", {":a": {"B": b"ab"}, ":b": {"S": "a"}}, False),
    ("contains(:a, :b)", {":a": {"S": "abc"}, ":b": {"S": "b"}}, True),
    ("contains(:a, :b)", {":a": {"S": "a"}, ":b": {"S": "b"}}, False),
    ("contains(size(s), :b)", {":b": {"S": "b"}}, False),
    ("attribute_type(:a, :t)", {":a": {"S": "x"}, ":t": {"S": "S"}}, True),
    ("attribute_type(:a, :t)", {":a": {"S": "x"}, ":t": {"S": "N"}}, False),
    ("attribute_type(size(s), :t)", {":t": {"S": "N"}}, True),
    # The function inside AND, OR and parentheses.
    ("attribute_exists(pk) AND begins_with(:a, :b)", {":a": {"S": "ab"}, ":b": {"S": "a"}}, True),
    ("begins_with(:a, :c) OR attribute_exists(pk)", {":a": {"S": "ab"}, ":c": {"S": "c"}}, True),
    ("(begins_with(:a, :b))", {":a": {"S": "a"}, ":b": {"S": "b"}}, False),
    ("s = :a OR contains(:a, :b)", {":a": {"S": "a"}, ":b": {"S": "b"}}, False),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def _write(client, table, operation, condition, values):
    if operation == "UpdateItem":
        return client.update_item(
            TableName=table,
            Key=KEY,
            UpdateExpression="SET u = :w",
            ConditionExpression=condition,
            ExpressionAttributeValues={**values, ":w": {"S": "z"}},
        )
    return client.delete_item(
        TableName=table, Key=KEY, ConditionExpression=condition, ExpressionAttributeValues=values
    )


@pytest.mark.parametrize("operation", ["UpdateItem", "DeleteItem"])
@pytest.mark.parametrize(("condition", "values", "holds"), ROWS)
def test_function_on_a_value_operand_is_evaluated(
    dynamodb_client, table, operation, condition, values, holds
):
    dynamodb_client.put_item(TableName=table, Item=ITEM)
    if holds:
        _write(dynamodb_client, table, operation, condition, values)
        expected = {**ITEM, "u": {"S": "z"}} if operation == "UpdateItem" else None
    else:
        with pytest.raises(ClientError) as exc_info:
            _write(dynamodb_client, table, operation, condition, values)
        response = exc_info.value.response
        assert (
            response["ResponseMetadata"]["HTTPStatusCode"],
            response["Error"]["Code"],
            response["Error"]["Message"],
        ) == (400, "ConditionalCheckFailedException", "The conditional request failed")
        expected = ITEM
    stored = dynamodb_client.get_item(TableName=table, Key=KEY, ConsistentRead=True).get("Item")
    assert stored == expected
