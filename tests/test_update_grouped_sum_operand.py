# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A group that holds a sum is a whole SET value, never an operand of + or -.

`SET a = s + (z + :v)` is a syntax error at the `+` in the group, and
`SET a = (z + :v) + s` is a syntax error at the `+` after the group, where a
group around one operand and a group around a whole SET value are accepted
(#1177). A PartiQL statement runs both shapes.

Measured in us-east-1 on 2026-12-25, each request twice with the same answer.
Dual-target: the same assertions run against DynamoDB and against an ExtendDB
server (selected by EXTENDDB_TEST_ENDPOINT, see conftest).
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

PK = "upd-grouped-sum"
ITEM = {
    "pk": {"S": PK},
    "n": {"N": "10"},
    "k": {"L": [{"N": "4"}, {"N": "5"}]},
    "s": {"S": "str"},
}
VALUES = {":v": {"N": "2"}, ":l": {"L": [{"N": "1"}]}}
PREFIX = "1 validation error detected: "

# The SET value, the token and the near text of the syntax error.
REFUSED = [
    ("s + (z + :v)", "+", "z + :v"),
    ("(z + :v) + s", "+", ") + s"),
    ("(:v + :v) + :v", "+", ") + :v"),
    (":v - (:v + :v)", "+", ":v + :v"),
    ("n - (:v - :v)", "-", ":v - :v"),
    ("(n - :v) - :v", "-", ") - :v"),
    ("(n + :v) - :v", "-", ") - :v"),
    ("((n) + :v) + :v", "+", ") + :v"),
    ("(n) + ((:v) + :v)", "+", ") + :v"),
    ("(n + :v) + (n + :v)", "+", ") + ("),
    ("n + (:v + :v) + :v", "+", ":v + :v"),
    ("if_not_exists(n, :v) + (n + :v)", "+", "n + :v"),
    ("(if_not_exists(n, :v) + :v) + :v", "+", ") + :v"),
    ("list_append(k, :l) + (n + :v)", "+", "n + :v"),
    ("(n + :v) + :undef", "+", ") + :undef"),
    ("(out + :v) + :v", "+", ") + :v"),
    ("(n + :v) +", "+", ") +"),
    ("(qty + (qty + (qty + :v)))", "+", "qty + ("),
]

# The SET value and the number the update stores in `a`.
ACCEPTED = [
    ("(n - :v)", "8"),
    ("(n) + :v", "12"),
    ("n + (:v)", "12"),
    ("((:v) + :v)", "4"),
    ("(:v) + (:v)", "4"),
    ("(if_not_exists(n, :v)) + :v", "12"),
    ("n + (if_not_exists(n, :v))", "20"),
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


def _stored(client, table: str):
    return client.get_item(TableName=table, Key={"pk": {"S": PK}}, ConsistentRead=True).get("Item")


@pytest.mark.parametrize("value, token, near", REFUSED, ids=[r[0] for r in REFUSED])
def test_a_group_that_holds_a_sum_as_an_operand_is_a_syntax_error(
    dynamodb_client, table, value, token, near
):
    dynamodb_client.put_item(TableName=table, Item=ITEM)
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.update_item(**_update(table, value))
    error = exc_info.value.response["Error"]
    assert (error["Code"], error["Message"]) == ("ValidationException", PREFIX + _syntax(token, near))
    assert _stored(dynamodb_client, table) == ITEM


def test_the_syntax_error_comes_before_the_table_lookup(dynamodb_client, table):
    request = _update(table + "-missing", "s + (z + :v)")
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.update_item(**request)
    error = exc_info.value.response["Error"]
    assert (error["Code"], error["Message"]) == (
        "ValidationException",
        PREFIX + _syntax("+", "z + :v"),
    )


@pytest.mark.parametrize(
    "value, near", [("s + (z + :v)", "z + :v"), ("(n + :v) + :v", ") + :v")]
)
def test_transact_write_items_refuses_it_before_the_transaction(
    dynamodb_client, table, value, near
):
    put_key = {"pk": {"S": f"{PK}-put"}}
    dynamodb_client.delete_item(TableName=table, Key=put_key)
    dynamodb_client.put_item(TableName=table, Item=ITEM)
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.transact_write_items(
            TransactItems=[
                {"Put": {"TableName": table, "Item": put_key}},
                {"Update": _update(table, value)},
            ]
        )
    error = exc_info.value.response["Error"]
    assert (error["Code"], error["Message"]) == ("ValidationException", _syntax("+", near))
    assert "Item" not in dynamodb_client.get_item(TableName=table, Key=put_key, ConsistentRead=True)
    assert _stored(dynamodb_client, table) == ITEM


@pytest.mark.parametrize(
    "operation", ["execute_statement", "execute_transaction", "batch_execute_statement"]
)
@pytest.mark.parametrize("value", ["(n + 1) + 1", "n + (1 + 1)"])
def test_a_statement_runs_a_sum_in_an_operand_group(dynamodb_client, table, value, operation):
    dynamodb_client.put_item(TableName=table, Item=ITEM)
    statement = {"Statement": f"UPDATE \"{table}\" SET a = {value} WHERE pk = '{PK}'"}
    if operation == "execute_statement":
        dynamodb_client.execute_statement(**statement)
    elif operation == "execute_transaction":
        dynamodb_client.execute_transaction(TransactStatements=[statement])
    else:
        response = dynamodb_client.batch_execute_statement(Statements=[statement])
        assert "Error" not in response["Responses"][0]
    assert _stored(dynamodb_client, table)["a"] == {"N": "12"}


@pytest.mark.parametrize("value", ["(n + 1) + 1", "n + (1 + 1)"])
def test_a_statement_with_the_sum_and_a_value_too_deep_meets_the_item_check(
    dynamodb_client, table, value
):
    dynamodb_client.put_item(TableName=table, Item=ITEM)
    deep: dict = {"S": "leaf"}
    for _ in range(32):
        deep = {"M": {"n": deep}}
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.execute_statement(
            Statement=f"UPDATE \"{table}\" SET a = {value}, x = ? WHERE pk = '{PK}'",
            Parameters=[deep],
        )
    error = exc_info.value.response["Error"]
    assert (error["Code"], error["Message"]) == (
        "ValidationException",
        "Nesting Levels have exceeded supported limits",
    )
    assert _stored(dynamodb_client, table) == ITEM


@pytest.mark.parametrize("value, stored", ACCEPTED, ids=[r[0] for r in ACCEPTED])
def test_one_operand_in_a_group_is_accepted(dynamodb_client, table, value, stored):
    dynamodb_client.put_item(TableName=table, Item=ITEM)
    response = dynamodb_client.update_item(**_update(table, value), ReturnValues="ALL_NEW")
    assert response["Attributes"]["a"] == {"N": stored}
