# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""begins_with and contains conditions on strings a regex engine refuses.

Amazon DynamoDB evaluates begins_with and contains on any S operand: one that
holds U+0000, one 40,000 characters long, and one of 17,000 regex
metacharacters. UpdateItem, DeleteItem and the PartiQL UPDATE and DELETE
statements succeed when the stored value matches and answer
ConditionalCheckFailedException when it does not (measured 2026-12-28 in
us-east-1, each request twice). A backend that compiles these functions to a
regex must not answer InternalServerError for such an operand.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

NUL = "a\0b"
LONG = "a" * 40_000
DOTS = "." * 17_000

# (operation, function, operand, stored value, whether the condition holds)
CASES = [
    ("update", "begins_with", NUL, "abc", False),
    ("update", "begins_with", NUL, "a\0bcd", True),
    ("delete", "contains", NUL, "abc", False),
    ("delete", "contains", NUL, "xa\0by", True),
    ("update", "begins_with", LONG, "abc", False),
    ("update", "begins_with", LONG, LONG + "z", True),
    ("update", "begins_with", DOTS, "abc", False),
    ("delete", "contains", DOTS, "abc", False),
    ("delete", "contains", DOTS, "z" + DOTS + "z", True),
    ("update", "begins_with", "a" * 16_383, "a" * 16_383 + "z", True),
    ("update", "begins_with", "a" * 16_384, "a" * 16_384 + "z", True),
    ("delete", "contains", "a" * 16_384, "z" + "a" * 16_384 + "z", True),
    ("delete", "contains", "a" * 16_385, "z" + "a" * 16_385 + "z", True),
    ("delete", "contains", "." * 16_384, "abc", False),
    ("delete", "contains", "." * 16_384, "z" + "." * 16_384 + "z", True),
    ("partiql-update", "begins_with", NUL, "abc", False),
    ("partiql-update", "begins_with", NUL, "a\0bcd", True),
    ("partiql-delete", "contains", NUL, "abc", False),
    ("partiql-delete", "contains", NUL, "xa\0by", True),
    ("partiql-delete", "begins_with", LONG, "abc", False),
    ("partiql-update", "contains", DOTS, "abc", False),
]

IDS = [
    "update-begins-nul-miss",
    "update-begins-nul-hit",
    "delete-contains-nul-miss",
    "delete-contains-nul-hit",
    "update-begins-40k-miss",
    "update-begins-40k-hit",
    "update-begins-dots-miss",
    "delete-contains-dots-miss",
    "delete-contains-dots-hit",
    "update-begins-16383-hit",
    "update-begins-16384-hit",
    "delete-contains-16384-hit",
    "delete-contains-16385-hit",
    "delete-contains-dots-16384-miss",
    "delete-contains-dots-16384-hit",
    "partiql-update-begins-nul-miss",
    "partiql-update-begins-nul-hit",
    "partiql-delete-contains-nul-miss",
    "partiql-delete-contains-nul-hit",
    "partiql-delete-begins-40k-miss",
    "partiql-update-contains-dots-miss",
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def _send(client, table, op, fn, operand, key):
    if op == "update":
        client.update_item(
            TableName=table,
            Key={"pk": {"S": key}},
            UpdateExpression="SET #u = :z",
            ConditionExpression=f"{fn}(#v, :p)",
            ExpressionAttributeNames={"#u": "u", "#v": "v"},
            ExpressionAttributeValues={":z": {"S": "z"}, ":p": {"S": operand}},
        )
    elif op == "delete":
        client.delete_item(
            TableName=table,
            Key={"pk": {"S": key}},
            ConditionExpression=f"{fn}(#v, :p)",
            ExpressionAttributeNames={"#v": "v"},
            ExpressionAttributeValues={":p": {"S": operand}},
        )
    elif op == "partiql-update":
        client.execute_statement(
            Statement=f"UPDATE \"{table}\" SET u = 'z' WHERE pk = ? AND {fn}(v, ?)",
            Parameters=[{"S": key}, {"S": operand}],
        )
    else:
        client.execute_statement(
            Statement=f'DELETE FROM "{table}" WHERE pk = ? AND {fn}(v, ?)',
            Parameters=[{"S": key}, {"S": operand}],
        )


def _check_once(client, table, op, fn, operand, stored, holds):
    key = uuid.uuid4().hex
    client.put_item(TableName=table, Item={"pk": {"S": key}, "v": {"S": stored}})
    if holds:
        _send(client, table, op, fn, operand, key)
        got = client.get_item(
            TableName=table, Key={"pk": {"S": key}}, ConsistentRead=True
        ).get("Item")
        if op.endswith("delete"):
            assert got is None
        else:
            assert got["u"] == {"S": "z"}
    else:
        with pytest.raises(ClientError) as exc:
            _send(client, table, op, fn, operand, key)
        assert (
            exc.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
        )
        got = client.get_item(
            TableName=table, Key={"pk": {"S": key}}, ConsistentRead=True
        )["Item"]
        assert got == {"pk": {"S": key}, "v": {"S": stored}}


@pytest.mark.parametrize("op,fn,operand,stored,holds", CASES, ids=IDS)
def test_condition_on_operand_a_regex_engine_refuses(
    dynamodb_client, table, op, fn, operand, stored, holds
):
    # Twice, as measured: a backend may choose its write path from state that
    # the first request refreshes.
    for _ in range(2):
        _check_once(dynamodb_client, table, op, fn, operand, stored, holds)
