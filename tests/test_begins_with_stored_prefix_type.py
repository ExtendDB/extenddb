# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for a ``begins_with`` whose prefix is a document path
to a stored attribute that is not a string or a binary value.

The service refuses a ``:value`` or ``size()`` prefix of another type before
it reads an item. A stored prefix of another type is not refused: the function
is false for that item. A Scan or Query filter drops the item, ``NOT`` keeps
it, a PutItem, UpdateItem or DeleteItem condition fails with
ConditionalCheckFailedException, a TransactWriteItems ConditionCheck cancels
with ConditionalCheckFailed and a PartiQL SELECT returns no item.
Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. The expected values were measured on the service in us-east-1 on
2026-12-29, each request twice.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, configured_backend, scoped_table

KEY = {"pk": {"S": "k1"}}
ITEM = {
    **KEY,
    "s": {"S": "beta"},
    "p": {"S": "be"},
    "b": {"B": b"beta"},
    "bp": {"B": b"be"},
    "n": {"N": "5"},
    "l": {"L": [{"S": "beta"}]},
    "m": {"M": {"q": {"S": "z"}}},
    "ss": {"SS": ["beta"]},
    "ns": {"NS": ["1"]},
    "bs": {"BS": [b"b"]},
    "bo": {"BOOL": True},
    "nu": {"NULL": True},
}
PREFIXES = ["n", "l", "m", "ss", "ns", "bs", "bo", "nu"]

# The MongoDB write path turns a condition into a storage filter that takes
# only a :value prefix (tracked in #3089).
needs_path_prefix_writes = pytest.mark.skipif(
    not _is_real_dynamodb() and configured_backend() == "mongodb",
    reason="MongoDB write conditions refuse a path prefix (#3089)",
)


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        dynamodb_client.put_item(TableName=name, Item=ITEM)
        yield name


def _code(call) -> str | None:
    try:
        call()
    except ClientError as exc:
        return exc.response["Error"]["Code"]
    return None


def _scan_count(client, table, expr):
    return client.scan(TableName=table, FilterExpression=expr, ConsistentRead=True)["Count"]


def test_a_string_prefix_matches(dynamodb_client, table):
    assert _scan_count(dynamodb_client, table, "begins_with(s, p)") == 1


def test_a_binary_prefix_matches_a_binary_value(dynamodb_client, table):
    assert _scan_count(dynamodb_client, table, "begins_with(b, bp)") == 1


@pytest.mark.parametrize("expr", ["begins_with(s, bp)", "begins_with(b, p)"])
def test_a_prefix_of_the_other_string_or_binary_type_is_false(dynamodb_client, table, expr):
    assert _scan_count(dynamodb_client, table, expr) == 0
    assert _scan_count(dynamodb_client, table, f"NOT {expr}") == 1


@pytest.mark.parametrize("expr", ["begins_with(s, nope)", "begins_with(s, m.q)", "begins_with(n, l)"])
def test_a_missing_nested_or_mistyped_operand_is_false(dynamodb_client, table, expr):
    assert _scan_count(dynamodb_client, table, expr) == 0
    assert _scan_count(dynamodb_client, table, f"NOT {expr}") == 1


@pytest.mark.parametrize("expr", ["begins_with(s, :n)", "begins_with(s, size(s))"])
def test_a_value_or_size_prefix_of_another_type_is_refused(dynamodb_client, table, expr):
    values = {":n": {"N": "1"}} if ":n" in expr else {}
    kwargs = {"ExpressionAttributeValues": values} if values else {}
    assert (
        _code(
            lambda: dynamodb_client.scan(TableName=table, FilterExpression=expr, **kwargs)
        )
        == "ValidationException"
    )


@pytest.mark.parametrize("prefix", PREFIXES)
def test_a_filter_drops_the_item(dynamodb_client, table, prefix):
    expr = f"begins_with(s, {prefix})"
    scan = dynamodb_client.scan(TableName=table, FilterExpression=expr, ConsistentRead=True)
    query = dynamodb_client.query(
        TableName=table,
        KeyConditionExpression="pk = :k",
        FilterExpression=expr,
        ConsistentRead=True,
        ExpressionAttributeValues={":k": KEY["pk"]},
    )
    assert (scan["Count"], scan["ScannedCount"]) == (0, 1)
    assert (query["Count"], query["ScannedCount"]) == (0, 1)


def test_not_keeps_the_item(dynamodb_client, table):
    assert _scan_count(dynamodb_client, table, "NOT begins_with(s, n)") == 1


@needs_path_prefix_writes
@pytest.mark.parametrize("prefix", ["n", "l"])
def test_a_write_condition_fails(dynamodb_client, table, prefix):
    cond = f"begins_with(s, {prefix})"
    c = dynamodb_client
    assert _code(lambda: c.put_item(TableName=table, Item=ITEM, ConditionExpression=cond)) == (
        "ConditionalCheckFailedException"
    )
    assert _code(
        lambda: c.update_item(
            TableName=table,
            Key=KEY,
            UpdateExpression="SET z = :z",
            ExpressionAttributeValues={":z": {"S": "z"}},
            ConditionExpression=cond,
        )
    ) == "ConditionalCheckFailedException"
    assert _code(lambda: c.delete_item(TableName=table, Key=KEY, ConditionExpression=cond)) == (
        "ConditionalCheckFailedException"
    )
    assert c.get_item(TableName=table, Key=KEY, ConsistentRead=True)["Item"] == ITEM


@needs_path_prefix_writes
def test_a_write_under_not_succeeds(dynamodb_client, table):
    dynamodb_client.put_item(
        TableName=table, Item=ITEM, ConditionExpression="NOT begins_with(s, n)"
    )


@needs_path_prefix_writes
def test_a_transaction_condition_check_cancels(dynamodb_client, table):
    with pytest.raises(ClientError) as exc:
        dynamodb_client.transact_write_items(
            TransactItems=[
                {
                    "ConditionCheck": {
                        "TableName": table,
                        "Key": KEY,
                        "ConditionExpression": "begins_with(s, n)",
                    }
                }
            ]
        )
    assert exc.value.response["Error"]["Code"] == "TransactionCanceledException"
    reasons = [r["Code"] for r in exc.value.response["CancellationReasons"]]
    assert reasons == ["ConditionalCheckFailed"]


def test_a_partiql_select_returns_no_item(dynamodb_client, table):
    resp = dynamodb_client.execute_statement(
        Statement=f"SELECT * FROM \"{table}\" WHERE pk = 'k1' AND begins_with(s, n)"
    )
    assert resp["Items"] == []
