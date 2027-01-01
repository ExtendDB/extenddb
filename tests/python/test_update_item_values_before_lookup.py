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
ACTION_FOO = (
    PREFIX
    + "Value 'FOO' at 'attributeUpdates.b.member.action' failed to satisfy constraint: "
    + "Member must satisfy enum value set: [ADD, DELETE, PUT]"
)
USAGE_EAN = PREFIX + "ExpressionAttributeNames can only be specified when using expressions"
USAGE_EAV = PREFIX + "ExpressionAttributeValues can only be specified when using expressions"
KEY_W_BARE = KEY_W[len(PREFIX):]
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
    ({"b": {"Action": "DELETE", "Value": {"N": "bob"}}}, NUMERIC + "bob"),
    ({"b": {"Action": "ADD", "Value": {"S": "x"}}}, PREFIX + "One or more parameter values were invalid: ADD action is not supported for the type S"),
    ({"b": {"Action": "FOO", "Value": {"N": "bob"}}}, ACTION_FOO),
    ({"b": {"Action": "FOO", "Value": deep(32, {"S": "x"})}}, ACTION_FOO),
]


@pytest.fixture()
def target(table_factory):
    """The table name for a request: an existing table made on first use, or a missing one."""
    made = []

    def name(exists: bool) -> str:
        if not exists:
            return MISSING
        if not made:
            made.append(table_factory())
        return made[0]

    return name


class TestAttributeUpdatesBeforeTheLookup:
    @pytest.mark.parametrize("updates,message", ATTRIBUTE_UPDATES)
    @pytest.mark.parametrize("exists", [False, True])
    def test_value_fault(self, raw_client, target, updates, message, exists):
        name = target(exists)
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(TableName=name, Key=KEY, AttributeUpdates=updates)
        assert_validation(exc.value, message)

    @pytest.mark.parametrize("exists", [False, True])
    def test_a_value_31_wrappers_deep_is_not_refused(self, raw_client, target, exists):
        request = {"TableName": target(exists), "Key": KEY, "AttributeUpdates": put(deep(31, {"S": "x"}))}
        if exists:
            raw_client.update_item(**request)
            return
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(**request)
        assert exc.value.response["Error"]["Code"] == "ResourceNotFoundException"

    @pytest.mark.parametrize("exists", [False, True])
    def test_comes_ahead_of_the_expected_number(self, raw_client, target, exists):
        name = target(exists)
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(
                TableName=name,
                Key=KEY,
                AttributeUpdates=put({"N": "aux"}),
                Expected={"a": {"Value": {"N": "expx"}}},
            )
        assert_validation(exc.value, NUMERIC + "aux")

    @pytest.mark.parametrize("exists", [False, True])
    def test_comes_ahead_of_the_expected_number_for_a_deep_value(self, raw_client, target, exists):
        name = target(exists)
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(
                TableName=name,
                Key=KEY,
                AttributeUpdates=put(deep(33, {"S": "x"})),
                Expected={"a": {"Value": {"N": "expx"}}},
            )
        assert_validation(exc.value, NESTING)

    @pytest.mark.parametrize("exists", [False, True])
    def test_comes_ahead_of_the_key_schema_and_the_conditional_operator(
        self, raw_client, target, exists
    ):
        name = target(exists)
        for kwargs in ({"Key": {}}, {"Key": {"pk": {"N": "1"}}}, {"ConditionalOperator": "AND"}):
            request = {"TableName": name, "Key": KEY, "AttributeUpdates": put({"N": "bob"})}
            request.update(kwargs)
            with pytest.raises(ClientError) as exc:
                raw_client.update_item(**request)
            assert_validation(exc.value, NUMERIC + "bob")


    @pytest.mark.parametrize("exists", [False, True])
    @pytest.mark.parametrize(
        "extra,message",
        [
            ({"ExpressionAttributeNames": {"#a": "a"}}, USAGE_EAN),
            ({"ExpressionAttributeValues": {":a": {"N": "1"}}}, USAGE_EAV),
            ({"ExpressionAttributeValues": {":v": {"N": "bob2"}}}, NUMERIC + "bob2"),
            (
                {"ExpressionAttributeNames": {"#a": "a"}, "ExpressionAttributeValues": {":v": {"N": "bob2"}}},
                NUMERIC + "bob2",
            ),
            ({"ExpressionAttributeValues": {":v": deep(33, {"N": "bob2"})}}, NUMERIC + "bob2"),
        ],
    )
    @pytest.mark.parametrize("updates", [put({"N": "bob"}), put(deep(32, {"S": "x"})), put({"N": "1"}) | {"c": {"Action": "FOO", "Value": {"N": "1"}}}])
    def test_usage_and_placeholder_values_come_first(self, raw_client, target, updates, extra, message, exists):
        name = target(exists)
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(TableName=name, Key=KEY, AttributeUpdates=updates, **extra)
        assert_validation(exc.value, message)

    @pytest.mark.parametrize("exists", [False, True])
    def test_either_bad_value_is_named(self, raw_client, target, exists):
        # The service names either value across sends (aa 3 of 8, bb 5 of 8,
        # 2026-12-29). The unit tests pin ExtendDB's choice of the first by name.
        updates = {"b": {"Action": "PUT", "Value": {"N": "bb"}}, "a": {"Action": "PUT", "Value": {"N": "aa"}}}
        name = target(exists)
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(TableName=name, Key=KEY, AttributeUpdates=updates)
        assert exc.value.response["Error"]["Message"] in (NUMERIC + "aa", NUMERIC + "bb")

    @pytest.mark.parametrize("exists", [False, True])
    def test_either_bad_action_is_named(self, raw_client, target, exists):
        # The service named FOO on one send and BAR on the other (2026-12-31).
        updates = {"a": {"Action": "FOO", "Value": {"N": "1"}}, "b": {"Action": "BAR", "Value": {"N": "1"}}}
        name = target(exists)
        with pytest.raises(ClientError) as exc:
            raw_client.update_item(TableName=name, Key=KEY, AttributeUpdates=updates)
        assert exc.value.response["Error"]["Message"] in (
            ACTION_FOO.replace(".b.", ".a."),
            ACTION_FOO.replace("FOO", "BAR"),
        )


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
    ({":v": deep(33, {"N": "bob"}), "w": W}, NUMERIC + "bob"),
    ({"w": W, ":v": {}}, KEY_W_BARE),
    ({":v": {}, "w": W}, KEY_W_BARE),
    ({"w": W, ":v": {"S": "x", "N": "1"}}, KEY_W_BARE),
    ({"w": W, ":v": {"S": "x", "N": "bob"}}, KEY_W_BARE),
    ({"w": W, ":v": {"L": [{}]}}, KEY_W_BARE),
    ({"w": W, ":e": {}, ":v": {"N": "bob"}}, KEY_W_BARE),
    ({"w": W, ":e": {"SS": [None]}, ":v": {"N": "bob"}}, KEY_W_BARE),
    ({"w": W, ":v": {"B": "!!!"}}, KEY_W),
    ({"w": W, ":b": {"B": "!!!"}, ":v": {"N": "bob"}}, NUMERIC + "bob"),
    ({":v": deep(33, {"N": "bob"})}, NUMERIC + "bob"),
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
    def test_key_fault(self, raw_client, target, op, values, message, exists):
        name = target(exists)
        with pytest.raises(ClientError) as exc:
            single_write(raw_client, op, name, values)
        assert_validation(exc.value, message)

    @pytest.mark.parametrize(
        "other,fault",
        [
            ({"SS": []}, "An string set  may not be empty"),
            ({"SS": ["a", "a"]}, 'Input collection ["a", "a"] contains duplicates.'),
            ({"NULL": False}, "Null attribute value types must have the value of true"),
        ],
    )
    @pytest.mark.parametrize("op", ["put_item", "delete_item", "update_item"])
    @pytest.mark.parametrize("exists", [False, True])
    def test_a_refused_value_keeps_the_number_ahead_of_the_key(
        self, raw_client, target, op, other, fault, exists
    ):
        # The service answers the number of :v or the fault of :e (2026-12-31,
        # #3032); ExtendDB answers the number.
        name = target(exists)
        with pytest.raises(ClientError) as exc:
            single_write(raw_client, op, name, {"w": W, ":e": other, ":v": {"N": "bob"}})
        assert exc.value.response["Error"]["Code"] == "ValidationException"
        assert exc.value.response["Error"]["Message"] in (
            NUMERIC + "bob",
            PREFIX + "One or more parameter values were invalid: " + fault,
        )
