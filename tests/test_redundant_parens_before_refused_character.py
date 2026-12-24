# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Redundant parentheses written before a character the grammar refuses.

Amazon DynamoDB reports the redundant parentheses when they come before a
character outside the expression grammar, and the character when it comes
first. Every row is a request and the answer the service gave it in us-east-1
on 2026-12-24 from 00:43Z to 00:47Z, each request twice with the same answer,
on a table keyed on pk (S) alone.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest

from conftest import refused, scoped_table

PREFIX = "1 validation error detected: "
UPDATE_PARENS = "Invalid UpdateExpression: The expression has redundant parentheses;"
CONDITION_PARENS = "Invalid ConditionExpression: The expression has redundant parentheses;"
FILTER_PARENS = "Invalid FilterExpression: The expression has redundant parentheses;"
KEY_PARENS = "Invalid KeyConditionExpression: The expression has redundant parentheses;"
KEY = {"pk": {"S": "u1"}}
VALUES = {":v": {"S": "x"}}


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def update(client, table, expr):
    return refused(
        lambda: client.update_item(
            TableName=table, Key=KEY, UpdateExpression=expr, ExpressionAttributeValues=VALUES
        )
    )


@pytest.mark.parametrize(
    ("expr", "message"),
    [
        ("SET a = ((:v)) $", PREFIX + UPDATE_PARENS),
        ("SET a = ((:v))$", PREFIX + UPDATE_PARENS),
        ("SET a = ((:v)) \u00e9", PREFIX + UPDATE_PARENS),
        ("SET a = ((:v)) #", PREFIX + UPDATE_PARENS),
        ("SET a = ((:v)) :", PREFIX + UPDATE_PARENS),
        ("SET a = ((:v)) _x", PREFIX + UPDATE_PARENS),
        ("SET a = (((:v))) $", PREFIX + UPDATE_PARENS),
        ("SET a = ( (:v) ) $", PREFIX + UPDATE_PARENS),
        ("SET a = ((:v)), b = :v $", PREFIX + UPDATE_PARENS),
        ("SET a = list_append(((b)), :v) $", PREFIX + UPDATE_PARENS),
        ("SET a = ((:v)) = $", PREFIX + UPDATE_PARENS),
        ("SET a = ((:v)) ADD $", PREFIX + UPDATE_PARENS),
        (
            "SET a = $ ((:v))",
            PREFIX + 'Invalid UpdateExpression: Syntax error; token: "$", near: "= $ ("',
        ),
        (
            "SET a = ((:v) $)",
            PREFIX + 'Invalid UpdateExpression: Syntax error; token: "$", near: ") $)"',
        ),
        (
            "SET a = (:v) $",
            PREFIX + 'Invalid UpdateExpression: Syntax error; token: "$", near: ") $"',
        ),
    ],
)
def test_update_expression(dynamodb_client, table, expr, message):
    assert update(dynamodb_client, table, expr) == message


def test_transact_write_items_update(dynamodb_client, table):
    update = {
        "TableName": table,
        "Key": KEY,
        "UpdateExpression": "SET a = ((:v)) $",
        "ExpressionAttributeValues": VALUES,
    }
    message = refused(lambda: dynamodb_client.transact_write_items(TransactItems=[{"Update": update}]))
    assert message == UPDATE_PARENS


@pytest.mark.parametrize(
    ("expr", "message"),
    [
        ("((a = :v)) $", PREFIX + CONDITION_PARENS),
        ("((a = :v)) AND $", PREFIX + CONDITION_PARENS),
        (
            "$ ((a = :v))",
            PREFIX + 'Invalid ConditionExpression: Syntax error; token: "$", near: "$ ("',
        ),
    ],
)
def test_condition_expression(dynamodb_client, table, expr, message):
    call = lambda: dynamodb_client.put_item(  # noqa: E731
        TableName=table, Item=KEY, ConditionExpression=expr, ExpressionAttributeValues=VALUES
    )
    assert refused(call) == message


def test_filter_expression(dynamodb_client, table):
    call = lambda: dynamodb_client.scan(  # noqa: E731
        TableName=table, FilterExpression="((a = :v)) $", ExpressionAttributeValues=VALUES
    )
    assert refused(call) == FILTER_PARENS


@pytest.mark.parametrize("expr", ["((pk = :v)) $", "((pk = :v)) \u00e9"])
def test_key_condition_expression(dynamodb_client, table, expr):
    call = lambda: dynamodb_client.query(  # noqa: E731
        TableName=table, KeyConditionExpression=expr, ExpressionAttributeValues=VALUES
    )
    assert refused(call) == KEY_PARENS

