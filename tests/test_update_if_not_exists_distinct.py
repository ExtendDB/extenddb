# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for an ``if_not_exists`` whose first operand is a
document path repeated in its second operand.

The service resolves each ``#name`` and refuses the update with
ValidationException before it reads or writes an item, at any depth of a SET
value. UpdateItem gets ``1 validation error detected: Invalid
UpdateExpression:``, TransactWriteItems ``Invalid UpdateExpression:`` and
writes none of its items, and PartiQL gets the bare text (BatchExecuteStatement
as a per-statement ValidationError, ExecuteTransaction after ``Validation
failed in TransactStatements[0]:``). The operand count and a reserved word
come first, and a ConditionExpression fault comes before the update fault.
``list_append`` has no such rule, and neither do paths that differ.
Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. The expected values were measured on the service in us-east-1 on
2026-12-24, each request twice.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

ITEM = {
    "pk": {"S": "k1"},
    "b": {"N": "1"},
    "s": {"S": "x"},
    "l": {"L": [{"N": "1"}, {"N": "2"}]},
    "m": {"M": {"child": {"L": [{"N": "3"}]}, "x": {"N": "1"}}},
}
KEY = {"pk": {"S": "k1"}}
OTHER = {"pk": {"S": "k2"}}

TEXT = (
    "The first operand must be distinct from the remaining operands for this "
    "operator or function; operator: if_not_exists, first operand: {path}"
)
UPDATE = "Invalid UpdateExpression: "
WRITE = "1 validation error detected: " + UPDATE
V = {":v": {"N": "1"}}


def repeat(path: str = "[b]", prefix: str = WRITE) -> str:
    return prefix + TEXT.format(path=path)


def update(expr: str, **params) -> dict:
    return {"UpdateExpression": expr, **params}


REFUSED = [
    (update("SET b = if_not_exists(b, b)"), repeat()),
    (update("SET c = if_not_exists(l[0], l[0])"), repeat("[l, [0]]")),
    (update("SET c = if_not_exists(m.x, m.x)"), repeat("[m, x]")),
    (
        update("SET c = if_not_exists(m.x, #m.x)", ExpressionAttributeNames={"#m": "m"}),
        repeat("[m, x]"),
    ),
    (
        update(
            "SET c = if_not_exists(#a, #b)",
            ExpressionAttributeNames={"#a": "b", "#b": "b"},
        ),
        repeat(),
    ),
    (update("SET c = if_not_exists(x, if_not_exists(b, b))"), repeat()),
    (update("SET c = :v + if_not_exists(b, b)", ExpressionAttributeValues=V), repeat()),
    (update("SET c = if_not_exists(b, b) + :v", ExpressionAttributeValues=V), repeat()),
    (
        update(
            "SET c = list_append(if_not_exists(b, b), :l)",
            ExpressionAttributeValues={":l": {"L": []}},
        ),
        repeat(),
    ),
    (
        update("SET c = if_not_exists(b, b, b)"),
        WRITE + "Incorrect number of operands for operator or function; operator "
        "or function: if_not_exists, number of operands: 3",
    ),
    (
        update("SET c = if_not_exists(name, name)"),
        WRITE + "Attribute name is a reserved keyword; reserved keyword: name",
    ),
    (
        update("SET c = if_not_exists(b, b)", ConditionExpression="s = s"),
        "1 validation error detected: Invalid ConditionExpression: The first "
        "operand must be distinct from the remaining operands for this operator "
        "or function; operator: =, first operand: [s]",
    ),
]


@pytest.fixture(scope="module")
def shared_table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.fixture()
def table(dynamodb_client, shared_table):
    dynamodb_client.put_item(TableName=shared_table, Item=ITEM)
    dynamodb_client.delete_item(TableName=shared_table, Key=OTHER)
    return shared_table


def _stored(client, table: str, key: dict) -> dict | None:
    return client.get_item(TableName=table, Key=key, ConsistentRead=True).get("Item")


def _refusal(call) -> str:
    with pytest.raises(ClientError) as exc:
        call()
    response = exc.value.response
    assert response["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert response["Error"]["Code"] == "ValidationException"
    return response["Error"]["Message"]


@pytest.mark.parametrize(("params", "message"), REFUSED)
def test_update_item_refuses_a_repeated_first_operand(
    dynamodb_client, table, params, message
):
    for key in (KEY, {"pk": {"S": "k9"}}):
        got = _refusal(
            lambda: dynamodb_client.update_item(TableName=table, Key=key, **params)
        )
        assert got == message
    assert _stored(dynamodb_client, table, KEY) == ITEM


@pytest.mark.parametrize(
    ("expr", "stored"),
    [
        ("SET c = list_append(m.child, m.child)", {"L": [{"N": "3"}, {"N": "3"}]}),
        ("SET c = if_not_exists(l[0], l[1])", {"N": "1"}),
        ("SET c = if_not_exists(m, m.x)", ITEM["m"]),
        ("SET c = if_not_exists(zz, b)", {"N": "1"}),
    ],
)
def test_distinct_paths_and_list_append_are_served(dynamodb_client, table, expr, stored):
    dynamodb_client.update_item(TableName=table, Key=KEY, UpdateExpression=expr)
    assert _stored(dynamodb_client, table, KEY) == {**ITEM, "c": stored}


def test_transact_write_items_refuses_and_writes_nothing(dynamodb_client, table):
    got = _refusal(
        lambda: dynamodb_client.transact_write_items(
            TransactItems=[
                {"Put": {"TableName": table, "Item": OTHER}},
                {
                    "Update": {
                        "TableName": table,
                        "Key": KEY,
                        "UpdateExpression": "SET c = if_not_exists(b, b)",
                    }
                },
            ]
        )
    )
    assert got == repeat(prefix=UPDATE)
    assert _stored(dynamodb_client, table, OTHER) is None
    assert _stored(dynamodb_client, table, KEY) == ITEM


@pytest.mark.parametrize(
    ("set_clause", "path"),
    [
        ("c = if_not_exists(b, b)", "[b]"),
        ('c = if_not_exists("b", b)', "[b]"),
        ("c = if_not_exists(m.x, m.x)", "[m, x]"),
        ("c = if_not_exists(l[0], l[0])", "[l, [0]]"),
        ("c = if_not_exists(x, if_not_exists(b, b))", "[b]"),
    ],
)
def test_partiql_update_refuses_a_repeated_first_operand(
    dynamodb_client, table, set_clause, path
):
    statement = f"UPDATE \"{table}\" SET {set_clause} WHERE pk = 'k1'"
    got = _refusal(lambda: dynamodb_client.execute_statement(Statement=statement))
    assert got == repeat(path, prefix="")
    batch = dynamodb_client.batch_execute_statement(Statements=[{"Statement": statement}])
    assert batch["Responses"] == [
        {"Error": {"Code": "ValidationError", "Message": repeat(path, prefix="")}}
    ]
    got = _refusal(
        lambda: dynamodb_client.execute_transaction(
            TransactStatements=[{"Statement": statement}]
        )
    )
    assert got == "Validation failed in TransactStatements[0]: " + repeat(path, prefix="")
    assert _stored(dynamodb_client, table, KEY) == ITEM
