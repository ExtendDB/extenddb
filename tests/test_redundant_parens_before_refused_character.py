# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Redundant parentheses written before a character the grammar refuses.

Amazon DynamoDB reports the redundant parentheses when they come before a
character outside the expression grammar, and the character when it comes
first. A group the grammar has not settled yet when it reaches the character,
such as the argument of an unclosed function call, answers the character. The
`(` of a function call or an `IN` list does not double the `(` after it. Every
row is a request and the answer the service gave it in us-east-1 on 2026-12-24
or 2026-12-31, each request twice with the same answer.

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
VALUES = {":v": {"S": "x"}, ":w": {"S": "y"}}


def syntax(kind, near):
    return f'Invalid {kind}: Syntax error; token: "$", near: "{near}"'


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
        ("SET a = :w + (((:v)) $", PREFIX + UPDATE_PARENS),
        ("SET a = (:v + ((:v)) $", PREFIX + UPDATE_PARENS),
        ("SET a = (((:v)) - :v $", PREFIX + UPDATE_PARENS),
        ("SET a = ((:v)) REMOVE b $", PREFIX + UPDATE_PARENS),
        ("SET a = (((:v)) $", PREFIX + syntax("UpdateExpression", ") $")),
        ("SET a = :w, b = (((:v)) $", PREFIX + syntax("UpdateExpression", ") $")),
        ("SET a = if_not_exists((a), :v) $", PREFIX + syntax("UpdateExpression", ") $")),
        ("SET a = list_append(((b)), :v $", PREFIX + syntax("UpdateExpression", ":v $")),
    ],
)
def test_update_expression(dynamodb_client, table, expr, message):
    assert update(dynamodb_client, table, expr) == message


@pytest.mark.parametrize(
    "expr",
    [
        "SET a = (((:v)) , b = :w $",
        "SET a = (((:v)) SET b = :w $",
        "SET ((a)) = :v $",
        "REMOVE ((a)) $",
        "ADD ((a)) :v $",
        "SET a = :v REMOVE ((b)) $",
    ],
)
def test_update_syntax_error_after_the_group(dynamodb_client, table, expr):
    # The service answers the syntax error at the token after the group, or
    # at the first `(` of a REMOVE or ADD, which extenddb does not report
    # before the `$` (#2681, #2702). Only the parentheses answer is ruled out.
    assert "redundant parentheses" not in update(dynamodb_client, table, expr)


def test_transact_write_items_update(dynamodb_client, table):
    action = {
        "TableName": table,
        "Key": KEY,
        "UpdateExpression": "SET a = ((:v)) $",
        "ExpressionAttributeValues": VALUES,
    }
    message = refused(lambda: dynamodb_client.transact_write_items(TransactItems=[{"Update": action}]))
    assert message == UPDATE_PARENS


@pytest.mark.parametrize(
    ("kind", "body"),
    [
        ("ConditionCheck", {"Key": KEY}),
        ("Put", {"Item": KEY}),
        ("Delete", {"Key": KEY}),
    ],
)
def test_transact_write_items_condition(dynamodb_client, table, kind, body):
    action = {
        "TableName": table,
        "ConditionExpression": "((a = :v)) $",
        "ExpressionAttributeValues": VALUES,
        **body,
    }
    message = refused(lambda: dynamodb_client.transact_write_items(TransactItems=[{kind: action}]))
    assert message == CONDITION_PARENS


@pytest.mark.parametrize(
    ("expr", "message"),
    [
        ("((a = :v)) $", PREFIX + CONDITION_PARENS),
        ("((a = :v)) AND $", PREFIX + CONDITION_PARENS),
        (
            "$ ((a = :v))",
            PREFIX + 'Invalid ConditionExpression: Syntax error; token: "$", near: "$ ("',
        ),
        ("(((a = :v)) $", PREFIX + CONDITION_PARENS),
        ("a = (((:v)) $", PREFIX + CONDITION_PARENS),
        ("((size(a))) $", PREFIX + CONDITION_PARENS),
        ("a IN (((:v)) $", PREFIX + CONDITION_PARENS),
        ("attribute_exists((a)) $", PREFIX + syntax("ConditionExpression", ") $")),
        ("a IN ((:v)) $", PREFIX + syntax("ConditionExpression", ") $")),
        ("size((a)) = :v $", PREFIX + syntax("ConditionExpression", ":v $")),
        ("((a)) $", PREFIX + syntax("ConditionExpression", ") $")),
        ("(((size(a))) $", PREFIX + syntax("ConditionExpression", ") $")),
        ("attribute_exists(((a)) $", PREFIX + syntax("ConditionExpression", ") $")),
        ("a BETWEEN :v AND ((:w)) $", PREFIX + CONDITION_PARENS),
        ("a BETWEEN :v AND ((:w)) #", PREFIX + CONDITION_PARENS),
        ("NOT a BETWEEN :v AND ((:w)) $", PREFIX + CONDITION_PARENS),
        ("b = :w AND a BETWEEN :v AND ((:w)) $", PREFIX + CONDITION_PARENS),
        ("a BETWEEN :v AND :w AND ((b)) $", PREFIX + syntax("ConditionExpression", ") $")),
        ("((a)) IN (:v) $", PREFIX + CONDITION_PARENS),
        ("((a)) <> :v $", PREFIX + CONDITION_PARENS),
        ("((a)) BETWEEN $", PREFIX + CONDITION_PARENS),
        ("a = :v OR ((b)) $", PREFIX + syntax("ConditionExpression", ") $")),
        ("(((size(a))) AND $", PREFIX + CONDITION_PARENS),
        ("(((attribute_exists(a))) OR $", PREFIX + CONDITION_PARENS),
        ("NOT (((size(a))) AND $", PREFIX + CONDITION_PARENS),
    ],
)
def test_condition_expression(dynamodb_client, table, expr, message):
    call = lambda: dynamodb_client.put_item(  # noqa: E731
        TableName=table, Item=KEY, ConditionExpression=expr, ExpressionAttributeValues=VALUES
    )
    assert refused(call) == message


@pytest.mark.parametrize(
    "expr",
    ["((a)) AND b = :v $", "((a)) OR ((b)) $", "NOT ((a)) AND $", "a = :v AND ((b)) OR $"],
)
def test_condition_syntax_error_after_the_group(dynamodb_client, table, expr):
    # The service answers the syntax error at the AND or OR, which extenddb
    # does not report before the `$` (#2681, #2702). Only the parentheses
    # answer is ruled out.
    call = lambda: dynamodb_client.put_item(  # noqa: E731
        TableName=table, Item=KEY, ConditionExpression=expr, ExpressionAttributeValues=VALUES
    )
    assert "redundant parentheses" not in refused(call)


def test_delete_and_update_item_condition_expression(dynamodb_client, table):
    expr = "((a = :v)) $"
    delete = lambda: dynamodb_client.delete_item(  # noqa: E731
        TableName=table, Key=KEY, ConditionExpression=expr, ExpressionAttributeValues=VALUES
    )
    assert refused(delete) == PREFIX + CONDITION_PARENS
    update_call = lambda: dynamodb_client.update_item(  # noqa: E731
        TableName=table,
        Key=KEY,
        UpdateExpression="SET a = :v",
        ConditionExpression=expr,
        ExpressionAttributeValues=VALUES,
    )
    assert refused(update_call) == PREFIX + CONDITION_PARENS


@pytest.mark.parametrize(
    ("expr", "message"),
    [
        ("((a = :v)) $", FILTER_PARENS),
        ("a = (((:v)) $", FILTER_PARENS),
        ("attribute_exists((a)) $", syntax("FilterExpression", ") $")),
        ("a BETWEEN :v AND ((:w)) $", FILTER_PARENS),
        ("(((size(a))) AND $", FILTER_PARENS),
    ],
)
def test_filter_expression(dynamodb_client, table, expr, message):
    call = lambda: dynamodb_client.scan(  # noqa: E731
        TableName=table, FilterExpression=expr, ExpressionAttributeValues=VALUES
    )
    assert refused(call) == message


def test_query_filter_expression(dynamodb_client, table):
    call = lambda: dynamodb_client.query(  # noqa: E731
        TableName=table,
        KeyConditionExpression="pk = :v",
        FilterExpression="((a = :v)) $",
        ExpressionAttributeValues=VALUES,
    )
    assert refused(call) == FILTER_PARENS


@pytest.mark.parametrize(
    ("expr", "message"),
    [
        ("((pk = :v)) $", KEY_PARENS),
        ("((pk = :v)) \u00e9", KEY_PARENS),
        ("pk = :v AND sk BETWEEN :v AND ((:w)) $", KEY_PARENS),
        ("((pk)) $", syntax("KeyConditionExpression", ") $")),
        ("pk = :v AND (((begins_with(sk, :w))) AND $", KEY_PARENS),
    ],
)
def test_key_condition_expression(dynamodb_client, table, expr, message):
    call = lambda: dynamodb_client.query(  # noqa: E731
        TableName=table, KeyConditionExpression=expr, ExpressionAttributeValues=VALUES
    )
    assert refused(call) == message

