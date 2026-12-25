# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Item size refusal of one ExpressionAttributeValues value.

A value of type M or L is sized as an item without its own 3 byte container
and without the byte each of its own members adds: the names of an M plus the
sizes of the members, where a nested M or L has 3 bytes and 1 byte for each of
its members. Over 409,600 bytes the request is refused with a top-level
ValidationException that names the placeholder. A top-level S, B or set is not
checked. The refusal comes after the expressions, the unused placeholders, the
table lookup and the key checks, and ahead of every condition result.

Measured on Amazon DynamoDB (us-east-1, 2026-12-24), each request twice with
the same answer. Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

LIMIT = 409_600
KEY_COND = "attribute_exists(pk) OR held = :a"


def _refused(key: str = ":a") -> tuple[str, str]:
    return (
        "ValidationException",
        "ExpressionAttributeValues contains invalid value: Item size has "
        f"exceeded the maximum allowed size for key {key}",
    )


def _s(n: int) -> dict:
    return {"S": "x" * n}


def _map(n: int) -> dict:
    return {"M": {"x": _s(n)}}


def _list(n: int) -> dict:
    return {"L": [_s(n)]}


def _nested_list(n: int) -> dict:
    return {"L": [{"L": [_s(n)]}]}


@pytest.fixture(scope="class")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        dynamodb_client.put_item(
            TableName=name, Item={"pk": {"S": "k"}, "held": {"S": "small"}}
        )
        yield name


def _answer(client, op: str, **kwargs):
    try:
        getattr(client, op)(**kwargs)
    except ClientError as e:
        return e.response["Error"]["Code"], e.response["Error"]["Message"]
    return None


def _cond(client, table, value, cond=KEY_COND, key="k"):
    return _answer(
        client,
        "update_item",
        TableName=table,
        Key={"pk": {"S": key}},
        ConditionExpression=cond,
        ExpressionAttributeValues={":a": value},
    )


class TestBoundary:
    # (shape, last string length served): one more byte is refused.
    SHAPES = [
        (_list, LIMIT),
        (_map, LIMIT - 1),
        (_nested_list, LIMIT - 4),
    ]

    @pytest.mark.parametrize("shape,last_ok", SHAPES)
    def test_last_size_served_and_first_refused(self, dynamodb_client, table, shape, last_ok):
        assert _cond(dynamodb_client, table, shape(last_ok)) is None
        assert _cond(dynamodb_client, table, shape(last_ok + 1)) == _refused()

    def test_top_level_string_is_not_checked(self, dynamodb_client, table):
        assert _cond(dynamodb_client, table, _s(LIMIT + 20_000)) is None

    def test_value_a_member_of_the_list_adds_its_size(self, dynamodb_client, table):
        value = {"L": [_s(LIMIT - 2), {"N": "1"}]}
        assert _cond(dynamodb_client, table, value) is None
        value["L"][0] = _s(LIMIT - 1)
        assert _cond(dynamodb_client, table, value) == _refused()


class TestOperations:
    BIG = _map(LIMIT)

    def test_update_item_condition(self, dynamodb_client, table):
        assert _cond(dynamodb_client, table, self.BIG) == _refused()

    def test_update_item_set_names_the_placeholder_not_the_update(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "update_item",
            TableName=table,
            Key={"pk": {"S": "k"}},
            UpdateExpression="SET c = :v",
            ExpressionAttributeValues={":v": self.BIG},
        )
        assert got == _refused(":v")

    def test_put_item_condition(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "put_item",
            TableName=table,
            Item={"pk": {"S": "n"}},
            ConditionExpression="attribute_not_exists(pk) OR held = :a",
            ExpressionAttributeValues={":a": self.BIG},
        )
        assert got == _refused()

    def test_delete_item_condition(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "delete_item",
            TableName=table,
            Key={"pk": {"S": "none"}},
            ConditionExpression="held = :a",
            ExpressionAttributeValues={":a": self.BIG},
        )
        assert got == _refused()

    def test_query_filter(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "query",
            TableName=table,
            KeyConditionExpression="pk = :p",
            FilterExpression="held = :a",
            ExpressionAttributeValues={":p": {"S": "k"}, ":a": self.BIG},
        )
        assert got == _refused()

    def test_scan_filter(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "scan",
            TableName=table,
            FilterExpression="held = :a",
            ExpressionAttributeValues={":a": self.BIG},
        )
        assert got == _refused()

    @pytest.mark.parametrize("member", ["update", "put", "delete", "check"])
    def test_transact_write_members(self, dynamodb_client, table, member):
        base = {"TableName": table, "ExpressionAttributeValues": {":a": self.BIG}}
        item = {
            "update": {
                "Update": {
                    **base,
                    "Key": {"pk": {"S": "k"}},
                    "UpdateExpression": "SET c = :a",
                }
            },
            "put": {
                "Put": {
                    **base,
                    "Item": {"pk": {"S": "n"}},
                    "ConditionExpression": "attribute_not_exists(pk) OR held = :a",
                }
            },
            "delete": {
                "Delete": {
                    **base,
                    "Key": {"pk": {"S": "none"}},
                    "ConditionExpression": "held = :a",
                }
            },
            "check": {
                "ConditionCheck": {
                    **base,
                    "Key": {"pk": {"S": "k"}},
                    "ConditionExpression": KEY_COND,
                }
            },
        }[member]
        got = _answer(dynamodb_client, "transact_write_items", TransactItems=[item])
        assert got == _refused()


class TestOrder:
    BIG = _map(LIMIT)

    def test_condition_result_comes_after(self, dynamodb_client, table):
        assert _cond(dynamodb_client, table, self.BIG, cond="held = :a") == _refused()

    def test_missing_table_comes_first(self, dynamodb_client, table):
        got = _cond(dynamodb_client, table + "-absent", self.BIG)
        assert got[0] == "ResourceNotFoundException"

    def test_key_schema_comes_first(self, dynamodb_client, table):
        got = _answer(
            dynamodb_client,
            "update_item",
            TableName=table,
            Key={"zz": {"S": "k"}},
            ConditionExpression=KEY_COND,
            ExpressionAttributeValues={":a": self.BIG},
        )
        assert got == (
            "ValidationException",
            "The provided key element does not match the schema",
        )

    def test_syntax_error_and_unused_value_come_first(self, dynamodb_client, table):
        got = _cond(dynamodb_client, table, self.BIG, cond="attribute_exists(")
        assert got[1].startswith("1 validation error detected: Invalid ConditionExpression")
        got = _answer(
            dynamodb_client,
            "update_item",
            TableName=table,
            Key={"pk": {"S": "k"}},
            ConditionExpression=KEY_COND,
            ExpressionAttributeValues={":a": self.BIG, ":b": {"S": "u"}},
        )
        assert got == (
            "ValidationException",
            "1 validation error detected: Value provided in "
            "ExpressionAttributeValues unused in expressions: keys: {:b}",
        )

    def test_transact_item_checks_its_size_ahead_of_its_key(self, dynamodb_client, table):
        bad_key_big = {
            "ConditionCheck": {
                "TableName": table,
                "Key": {"zz": {"S": "k"}},
                "ConditionExpression": KEY_COND,
                "ExpressionAttributeValues": {":a": self.BIG},
            }
        }
        got = _answer(dynamodb_client, "transact_write_items", TransactItems=[bad_key_big])
        assert got == _refused()

    def test_transact_earlier_key_fault_comes_first(self, dynamodb_client, table):
        bad_key = {
            "ConditionCheck": {
                "TableName": table,
                "Key": {"zz": {"S": "k"}},
                "ConditionExpression": "attribute_exists(pk)",
            }
        }
        big = {
            "ConditionCheck": {
                "TableName": table,
                "Key": {"pk": {"S": "k"}},
                "ConditionExpression": KEY_COND,
                "ExpressionAttributeValues": {":a": self.BIG},
            }
        }
        got = _answer(dynamodb_client, "transact_write_items", TransactItems=[bad_key, big])
        assert got[0] == "TransactionCanceledException"
        assert got[1].endswith("[ValidationError, None]")
        got = _answer(dynamodb_client, "transact_write_items", TransactItems=[big, bad_key])
        assert got == _refused()
