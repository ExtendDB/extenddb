# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A group that is a function operand in a SET value holds one operand.

`if_not_exists(a, (:n + :n))` is a syntax error at the `+`, where a group
around one function operand and a group around a whole SET value are
accepted (#1156).

A call whose only operand is a group still answers redundant parentheses
(#2787). Measured in us-east-1 on 2026-12-24, each request twice with the
same answer.
Dual-target: the same assertions run against DynamoDB and against an ExtendDB
server (selected by EXTENDDB_TEST_ENDPOINT, see conftest).
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

PK = "upd-grouped-operand"
VALUES = {":n": {"N": "1"}, ":l": {"L": [{"N": "1"}]}}
PREFIX = "1 validation error detected: "

# The SET value, the token and the near text of the syntax error.
REFUSED = [
    ("if_not_exists(a, (:n + :n))", "+", ":n + :n"),
    ("if_not_exists(a, (:n - :n))", "-", ":n - :n"),
    ("list_append(a, (:l + :l))", "+", ":l + :l"),
    ("list_append((:l + :l), a)", "+", ":l + :l"),
    ("if_not_exists(a, (b + :n))", "+", "b + :n"),
    ("if_not_exists(a, (:n +))", "+", ":n +)"),
    ("if_not_exists(a, (if_not_exists(b, (:n + :n))))", "+", ":n + :n"),
    ("if_not_exists(a, (:n + :n + :n))", "+", ":n + :n"),
    ("if_not_exists(a, (:n + :undef))", "+", ":n + :undef"),
    ("foo(a, (:n + :n))", "+", ":n + :n"),
    (":n + if_not_exists(a, (:n + :n))", "+", ":n + :n"),
    ("list_append(if_not_exists(b, (:l + :l)), :l)", "+", ":l + :l"),
    ("if_not_exists(a, (:n :n))", ":n", ":n :n)"),
]

# The SET value and the number the update stores in `a`.
ACCEPTED = [
    ("if_not_exists(a, (:n))", "1"),
    ("if_not_exists(a, (if_not_exists(b, :n)))", "1"),
    ("if_not_exists((a), :n)", "1"),
    ("if_not_exists(a, (:n)) + :n", "2"),
    ("(:n + :n)", "2"),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def _update(table: str, value: str) -> dict:
    expression = f"SET a = {value}"
    return {
        "TableName": table,
        "Key": {"pk": {"S": PK}},
        "UpdateExpression": expression,
        "ExpressionAttributeValues": {k: v for k, v in VALUES.items() if k in expression},
    }


def _syntax(token: str, near: str) -> str:
    return f'Invalid UpdateExpression: Syntax error; token: "{token}", near: "{near}"'


@pytest.mark.parametrize("value, token, near", REFUSED, ids=[r[0] for r in REFUSED])
def test_a_sum_in_a_function_operand_group_is_a_syntax_error(
    dynamodb_client, table, value, token, near
):
    dynamodb_client.delete_item(TableName=table, Key={"pk": {"S": PK}})
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.update_item(**_update(table, value))
    error = exc_info.value.response["Error"]
    assert (error["Code"], error["Message"]) == ("ValidationException", PREFIX + _syntax(token, near))
    assert "Item" not in dynamodb_client.get_item(
        TableName=table, Key={"pk": {"S": PK}}, ConsistentRead=True
    )


@pytest.mark.parametrize(
    "value, near",
    [("if_not_exists(a, (:n + :n))", ":n + :n"), ("list_append((:l + :l), a)", ":l + :l")],
)
def test_transact_write_items_refuses_it_before_the_transaction(
    dynamodb_client, table, value, near
):
    put_key = {"pk": {"S": f"{PK}-put"}}
    for key in (put_key, {"pk": {"S": PK}}):
        dynamodb_client.delete_item(TableName=table, Key=key)
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.transact_write_items(
            TransactItems=[
                {"Put": {"TableName": table, "Item": put_key}},
                {"Update": _update(table, value)},
            ]
        )
    error = exc_info.value.response["Error"]
    assert (error["Code"], error["Message"]) == ("ValidationException", _syntax("+", near))
    for key in (put_key, {"pk": {"S": PK}}):
        assert "Item" not in dynamodb_client.get_item(
            TableName=table, Key=key, ConsistentRead=True
        )


def test_a_reserved_word_ahead_of_the_depth_crossing_in_a_call_group(dynamodb_client, table):
    """The 151st nesting level is the group of a function operand."""
    for steps in (75, 76):
        expression = (
            "SET out = :n, b = (" + "if_not_exists(b, (" * steps + ":n" + "))" * steps + ")"
        )
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.update_item(
                TableName=table,
                Key={"pk": {"S": PK}},
                UpdateExpression=expression,
                ExpressionAttributeValues={":n": VALUES[":n"]},
            )
        error = exc_info.value.response["Error"]
        assert (error["Code"], error["Message"]) == (
            "ValidationException",
            PREFIX
            + "Invalid UpdateExpression: Attribute name is a reserved keyword; "
            "reserved keyword: out",
        ), steps


def test_a_token_retry_compares_the_translated_statement(dynamodb_client, table):
    """`1.0` for `1` replays under one token; `+ 2` for `+ 1` does not."""
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": PK}, "a": {"N": "1"}})
    token = f"t1156-{uuid.uuid4().hex[:16]}"

    def send(value: str) -> None:
        dynamodb_client.execute_transaction(
            TransactStatements=[
                {"Statement": f"UPDATE \"{table}\" SET a = {value} WHERE pk = '{PK}'"}
            ],
            ClientRequestToken=token,
        )

    send("if_not_exists(q, (a + 1) + 1)")
    send("if_not_exists(q, (a + 1.0) + 1)")
    with pytest.raises(ClientError) as exc_info:
        send("if_not_exists(q, (a + 1) + 2)")
    assert exc_info.value.response["Error"]["Code"] == "IdempotentParameterMismatchException"
    item = dynamodb_client.get_item(TableName=table, Key={"pk": {"S": PK}}, ConsistentRead=True)
    assert item["Item"]["a"] == {"N": "3"}
    dynamodb_client.delete_item(TableName=table, Key={"pk": {"S": PK}})


@pytest.mark.parametrize(
    "operation", ["execute_statement", "execute_transaction", "batch_execute_statement"]
)
def test_a_statement_runs_a_sum_in_a_function_operand(dynamodb_client, table, operation):
    """The translation of a statement writes the argument in parentheses."""
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": PK}, "a": {"N": "1"}})
    statement = {
        "Statement": f"UPDATE \"{table}\" SET a = if_not_exists(q, (a + 1) + 1) WHERE pk = '{PK}'"
    }
    if operation == "execute_statement":
        dynamodb_client.execute_statement(**statement)
    elif operation == "execute_transaction":
        dynamodb_client.execute_transaction(TransactStatements=[statement])
    else:
        response = dynamodb_client.batch_execute_statement(Statements=[statement])
        assert "Error" not in response["Responses"][0]
    item = dynamodb_client.get_item(TableName=table, Key={"pk": {"S": PK}}, ConsistentRead=True)
    assert item["Item"]["a"] == {"N": "3"}
    dynamodb_client.delete_item(TableName=table, Key={"pk": {"S": PK}})


def test_a_statement_with_the_sum_and_a_value_too_deep_meets_the_item_check(
    dynamodb_client, table
):
    item = {"pk": {"S": PK}, "a": {"N": "1"}}
    dynamodb_client.put_item(TableName=table, Item=item)
    deep: dict = {"S": "leaf"}
    for _ in range(32):
        deep = {"M": {"n": deep}}
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.execute_statement(
            Statement=f"UPDATE \"{table}\" SET a = if_not_exists(q, (a + 1) + 1), x = ? "
            f"WHERE pk = '{PK}'",
            Parameters=[deep],
        )
    error = exc_info.value.response["Error"]
    assert (error["Code"], error["Message"]) == (
        "ValidationException",
        "Nesting Levels have exceeded supported limits",
    )
    stored = dynamodb_client.get_item(TableName=table, Key={"pk": {"S": PK}}, ConsistentRead=True)
    assert stored["Item"] == item
    dynamodb_client.delete_item(TableName=table, Key={"pk": {"S": PK}})


@pytest.mark.parametrize("value, stored", ACCEPTED, ids=[r[0] for r in ACCEPTED])
def test_one_operand_in_a_group_is_accepted(dynamodb_client, table, value, stored):
    dynamodb_client.delete_item(TableName=table, Key={"pk": {"S": PK}})
    response = dynamodb_client.update_item(**_update(table, value), ReturnValues="ALL_NEW")
    assert response["Attributes"]["a"] == {"N": stored}
    dynamodb_client.delete_item(TableName=table, Key={"pk": {"S": PK}})
