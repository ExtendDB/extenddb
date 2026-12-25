# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""UpdateItem AttributeUpdates values, and the placeholder key fault of the
single-item writes, are refused before the table lookup.

Measured against the service on 2026-12-25 in us-east-1, each request sent
twice with the same answer, on a table that exists and on one that does not:
a number the service cannot read, or a value 32 wrappers deep, in
AttributeUpdates answers a ValidationException with the single-item prefix
ahead of the lookup, the Expected numbers and the key schema checks. An
ExpressionAttributeValues key fault comes after a value nested 33 wrappers
deep and after a number the service cannot read, and carries the prefix, on
PutItem, DeleteItem and UpdateItem.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from helpers import assert_validation

PREFIX = "1 validation error detected: "
NUMERIC = PREFIX + "The parameter cannot be converted to a numeric value: "
OVERFLOW = (
    PREFIX + "Number overflow. Attempting to store a number with magnitude larger than supported range"
)
NESTING = (
    PREFIX
    + "Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit"
)
KEY_W = PREFIX + 'ExpressionAttributeValues contains invalid key: Syntax error; key: "w"'
KEY = {"pk": {"S": "k"}}
MISSING = "no-such-table-1537"


def deep(levels: int, leaf: dict) -> dict:
    for _ in range(levels):
        leaf = {"L": [leaf]}
    return leaf


def put(value: dict) -> dict:
    return {"b": {"Action": "PUT", "Value": value}}


ATTRIBUTE_UPDATES = [
    (put({"N": "bob"}), NUMERIC + "bob"),
    ({"b": {"Action": "ADD", "Value": {"N": "bob"}}}, NUMERIC + "bob"),
    ({"b": {"Action": "ADD", "Value": {"NS": ["1", "bob"]}}}, NUMERIC + "bob"),
    ({"b": {"Action": "DELETE", "Value": {"NS": ["1", "bob"]}}}, NUMERIC + "bob"),
    (put({"N": ""}), NUMERIC),
    (put({"N": "1e126"}), OVERFLOW),
    (put({"M": {"x": {"N": "1e126"}}}), OVERFLOW),
    (put({"L": [{"N": "bob"}]}), NUMERIC + "bob"),
    (put(deep(32, {"S": "x"})), NESTING),
    (put(deep(33, {"N": "bob"})), NUMERIC + "bob"),
]


@pytest.fixture()
def table(table_factory):
    return table_factory()


class TestAttributeUpdatesBeforeTheLookup:
    @pytest.mark.parametrize("updates,message", ATTRIBUTE_UPDATES)
    @pytest.mark.parametrize("exists", [False, True])
    def test_value_fault(self, raw_client, table, updates, message, exists):
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(
                TableName=table if exists else MISSING, Key=KEY, AttributeUpdates=updates
            )
        assert_validation(exc.value, message)

    @pytest.mark.parametrize("exists", [False, True])
    def test_a_value_31_wrappers_deep_is_not_refused(self, raw_client, table, exists):
        if exists:
            raw_client.update_item(
                TableName=table, Key=KEY, AttributeUpdates=put(deep(31, {"S": "x"}))
            )
            return
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(
                TableName=MISSING, Key=KEY, AttributeUpdates=put(deep(31, {"S": "x"}))
            )
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    @pytest.mark.parametrize("exists", [False, True])
    def test_comes_ahead_of_the_expected_number(self, raw_client, table, exists):
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(
                TableName=table if exists else MISSING,
                Key=KEY,
                AttributeUpdates=put({"N": "aux"}),
                Expected={"a": {"Value": {"N": "expx"}}},
            )
        assert_validation(exc.value, NUMERIC + "aux")

    @pytest.mark.parametrize("exists", [False, True])
    def test_comes_ahead_of_the_expected_number_for_a_deep_value(self, raw_client, table, exists):
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(
                TableName=table if exists else MISSING,
                Key=KEY,
                AttributeUpdates=put(deep(33, {"S": "x"})),
                Expected={"a": {"Value": {"N": "expx"}}},
            )
        assert_validation(exc.value, NESTING)

    @pytest.mark.parametrize("exists", [False, True])
    def test_comes_ahead_of_the_key_schema_and_the_conditional_operator(
        self, raw_client, table, exists
    ):
        name = table if exists else MISSING
        for kwargs in ({"Key": {}}, {"Key": {"pk": {"N": "1"}}}, {"ConditionalOperator": "AND"}):
            request = {"TableName": name, "Key": KEY, "AttributeUpdates": put({"N": "bob"})}
            request.update(kwargs)
            with pytest.raises(ClientError) as exc:
                raw_client.update_item(**request)
            assert_validation(exc.value, NUMERIC + "bob")


def single_write(client, op: str, table: str, values: dict) -> None:
    if op == "put_item":
        client.put_item(
            TableName=table,
            Item=KEY,
            ConditionExpression="attribute_not_exists(pk) AND a = :v",
            ExpressionAttributeValues=values,
        )
    elif op == "delete_item":
        client.delete_item(
            TableName=table,
            Key=KEY,
            ConditionExpression="a = :v",
            ExpressionAttributeValues=values,
        )
    else:
        client.update_item(
            TableName=table,
            Key=KEY,
            UpdateExpression="SET a = :v",
            ExpressionAttributeValues=values,
        )


W = {"S": "x"}
PLACEHOLDER_KEYS = [
    ({":v": {"N": "bob"}, "w": W}, NUMERIC + "bob"),
    ({":v": {"N": "1e126"}, "w": W}, OVERFLOW),
    ({":v": deep(33, W), "w": W}, NESTING),
    ({":v": {"N": "bob"}, ":" + "k" * 260: W}, NUMERIC + "bob"),
    ({":v": {"N": "1"}, "w": W}, KEY_W),
    ({":v": deep(32, W), "w": W}, KEY_W),
    ({"w": W}, KEY_W),
    (
        {":" + "k" * 260: W},
        PREFIX
        + "ExpressionAttributeValues contains invalid key: The expression attribute map contains a key that is too long; size of key: 261",
    ),
]


class TestPlaceholderKeyFault:
    @pytest.mark.parametrize("values,message", PLACEHOLDER_KEYS)
    @pytest.mark.parametrize("op", ["put_item", "delete_item", "update_item"])
    @pytest.mark.parametrize("exists", [False, True])
    def test_key_fault(self, raw_client, table, op, values, message, exists):
        with pytest.raises(ClientError) as exc:
            single_write(raw_client, op, table if exists else MISSING, values)
        assert_validation(exc.value, message)
