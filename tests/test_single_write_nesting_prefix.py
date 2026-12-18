# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the nesting refusal of PutItem, UpdateItem and DeleteItem.

An item, a key or a legacy AttributeUpdates value with 32 maps around its leaf
is refused with the prefix ``1 validation error detected: ``, ahead of
the table lookup, so a table that does not exist gets the same answer. From
63 maps (128 JSON levels of the request) the text has no prefix, with or
without ExpressionAttributeValues in the request. 31 maps are accepted.
The parameter usage checks, an Action outside its value set and an empty key
name come first. An AttributeUpdates ADD or DELETE of 33 maps answers the
nesting text ahead of the action's type check.

Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. Every expected value was measured on the service (2026-12-18,
us-east-1, each request twice).
"""

from __future__ import annotations

import uuid

import pytest

from conftest import scoped_table
from raw_signed_request import client_post

NEST = (
    "Nesting Levels have exceeded supported limits: "
    "Attributes in the item have nested levels beyond supported limit"
)
PREFIXED = "1 validation error detected: " + NEST


def in_maps(levels: int) -> dict:
    value: dict = {"S": "leaf"}
    for _ in range(levels):
        value = {"M": {"n": value}}
    return value


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def answer(client, operation: str, body: dict) -> tuple[int, str, str]:
    status, out = client_post(client, operation, body)
    return status, out.get("__type", "").split("#")[-1], out.get("message", "")


def missing() -> str:
    return "extenddb-test-missing-" + uuid.uuid4().hex[:12]


def requests_for(table_name: str, levels: int) -> dict[str, tuple[str, dict]]:
    key = {"pk": {"S": "a"}}
    return {
        "put-item": ("PutItem", {"TableName": table_name, "Item": {"pk": {"S": "a"}, "x": in_maps(levels)}}),
        "delete-key": ("DeleteItem", {"TableName": table_name, "Key": {"pk": in_maps(levels)}}),
        "update-key": (
            "UpdateItem",
            {"TableName": table_name, "Key": {"pk": in_maps(levels)}, "UpdateExpression": "SET a = :s",
             "ExpressionAttributeValues": {":s": {"S": "s"}}},
        ),
        "attribute-updates": (
            "UpdateItem",
            {"TableName": table_name, "Key": key,
             "AttributeUpdates": {"x": {"Action": "PUT", "Value": in_maps(levels)}}},
        ),
    }


# The first number of maps from which the text has no prefix: an
# AttributeUpdates entry adds one JSON level more than a bare value does.
BARE_FROM = {"put-item": 63, "delete-key": 63, "update-key": 63, "attribute-updates": 62}


@pytest.mark.parametrize("row", BARE_FROM)
@pytest.mark.parametrize("exists", [True, False])
def test_a_value_of_32_maps_up_to_the_older_form_is_refused_with_the_prefix(dynamodb_client, table, row, exists):
    for levels in (32, 33, BARE_FROM[row] - 1):
        operation, body = requests_for(table if exists else missing(), levels)[row]
        assert answer(dynamodb_client, operation, body) == (400, "ValidationException", PREFIXED), levels


@pytest.mark.parametrize("row", BARE_FROM)
@pytest.mark.parametrize("exists", [True, False])
def test_a_value_of_the_older_form_is_refused_without_the_prefix(dynamodb_client, table, row, exists):
    for levels in (BARE_FROM[row], 63):
        operation, body = requests_for(table if exists else missing(), levels)[row]
        assert answer(dynamodb_client, operation, body) == (400, "ValidationException", NEST), levels


def test_a_value_of_31_maps_is_stored(dynamodb_client, table):
    dynamodb_client.put_item(TableName=table, Item={"pk": {"S": "ok31"}, "x": in_maps(31)})
    dynamodb_client.update_item(
        TableName=table,
        Key={"pk": {"S": "ok31"}},
        AttributeUpdates={"y": {"Action": "PUT", "Value": in_maps(31)}},
    )


@pytest.mark.parametrize(("levels", "message"), [(32, PREFIXED), (63, NEST)])
def test_an_item_beside_a_condition_and_its_values_keeps_its_own_text(dynamodb_client, table, levels, message):
    body = {
        "TableName": table,
        "Item": {"pk": {"S": "a"}, "x": in_maps(levels)},
        "ConditionExpression": "attribute_not_exists(zz) OR zz = :s",
        "ExpressionAttributeValues": {":s": {"S": "s"}},
    }
    assert answer(dynamodb_client, "PutItem", body) == (400, "ValidationException", message)


def test_31_maps_reach_the_table_lookup_and_the_key_schema(dynamodb_client, table):
    put = {"TableName": missing(), "Item": {"pk": {"S": "a"}, "x": in_maps(31)}}
    assert answer(dynamodb_client, "PutItem", put)[:2] == (400, "ResourceNotFoundException")
    schema = (400, "ValidationException", "The provided key element does not match the schema")
    for operation in ("DeleteItem", "UpdateItem"):
        body = {"TableName": table, "Key": {"pk": in_maps(31)}}
        assert answer(dynamodb_client, operation, body) == schema, operation


@pytest.mark.parametrize("item", [{"x": in_maps(32)}, {"pk": {"N": "1"}, "x": in_maps(32)}])
def test_an_item_of_32_maps_comes_before_the_key_schema(dynamodb_client, table, item):
    body = {"TableName": table, "Item": item}
    assert answer(dynamodb_client, "PutItem", body) == (400, "ValidationException", PREFIXED)


USAGE = "ExpressionAttributeValues can only be specified when using expressions"


@pytest.mark.parametrize(
    ("levels", "message"),
    [(32, "1 validation error detected: " + USAGE), (33, "1 validation error detected: " + USAGE),
     (62, USAGE + ": UpdateExpression and ConditionExpression are null"),
     (63, USAGE + ": UpdateExpression and ConditionExpression are null")],
)
@pytest.mark.parametrize("exists", [True, False])
def test_attribute_updates_beside_values_answer_the_usage_text(dynamodb_client, table, levels, message, exists):
    body = {
        "TableName": table if exists else missing(),
        "Key": {"pk": {"S": "a"}},
        "AttributeUpdates": {"x": {"Action": "PUT", "Value": in_maps(levels)}},
        "ExpressionAttributeValues": {":s": {"S": "s"}},
    }
    assert answer(dynamodb_client, "UpdateItem", body) == (400, "ValidationException", message)


TYPE_TEXT = {
    "ADD": "1 validation error detected: One or more parameter values were invalid: "
    "ADD action is not supported for the type M",
    "DELETE": "1 validation error detected: One or more parameter values were invalid: "
    "DELETE action with value is not supported for the type M",
}


@pytest.mark.parametrize("action", TYPE_TEXT)
def test_an_add_or_delete_of_33_maps_answers_the_nesting_first(dynamodb_client, action):
    def body(levels: int) -> dict:
        return {
            "TableName": missing(),
            "Key": {"pk": {"S": "a"}},
            "AttributeUpdates": {"x": {"Action": action, "Value": in_maps(levels)}},
        }

    assert answer(dynamodb_client, "UpdateItem", body(32)) == (400, "ValidationException", TYPE_TEXT[action])
    assert answer(dynamodb_client, "UpdateItem", body(33)) == (400, "ValidationException", PREFIXED)
    assert answer(dynamodb_client, "UpdateItem", body(62)) == (400, "ValidationException", NEST)


MIXING = "Can not use both expression and non-expression parameters in the same request: "


def older_form_rows(table_name: str) -> list[tuple[str, dict, str]]:
    item = {"pk": {"S": "a"}, "x": in_maps(63)}
    key = {"pk": in_maps(63)}
    values = {":s": {"S": "s"}}
    return [
        ("PutItem", {"TableName": table_name, "Item": item, "ExpressionAttributeValues": values},
         USAGE + ": ConditionExpression is null"),
        ("PutItem", {"TableName": table_name, "Item": item, "ExpressionAttributeValues": {}},
         USAGE + ": ConditionExpression is null"),
        ("DeleteItem", {"TableName": table_name, "Key": key, "ExpressionAttributeValues": values},
         USAGE + ": ConditionExpression is null"),
        ("UpdateItem", {"TableName": table_name, "Key": key, "ExpressionAttributeValues": values},
         USAGE + ": UpdateExpression and ConditionExpression are null"),
        ("PutItem", {"TableName": table_name, "Item": item, "ExpressionAttributeNames": {"#a": "a"},
                     "ExpressionAttributeValues": values},
         "ExpressionAttributeNames can only be specified when using expressions"),
        ("PutItem", {"TableName": table_name, "Item": item, "Expected": {},
                     "ConditionExpression": "attribute_exists(zz)"},
         MIXING + "Non-expression parameters: {Expected} Expression parameters: {ConditionExpression}"),
        ("UpdateItem", {"TableName": table_name, "Key": key, "Expected": {"zz": {"Value": {"S": "s"}}},
                        "UpdateExpression": "SET a = :s", "ExpressionAttributeValues": values},
         MIXING + "Non-expression parameters: {Expected} Expression parameters: {UpdateExpression}"),
    ]


@pytest.mark.parametrize("row", range(7))
def test_the_older_form_answers_its_parameter_checks_before_the_nesting(dynamodb_client, row):
    operation, body, message = older_form_rows(missing())[row]
    assert answer(dynamodb_client, operation, body) == (400, "ValidationException", message)


@pytest.mark.parametrize("levels", [31, 33])
@pytest.mark.parametrize("operation", ["DeleteItem", "UpdateItem"])
def test_an_empty_key_name_comes_before_the_key_nesting(dynamodb_client, operation, levels):
    body = {"TableName": missing(), "Key": {"pk": {"S": "a"}, "": in_maps(levels)}}
    expected = (400, "ValidationException", "1 validation error detected: Empty attribute name")
    assert answer(dynamodb_client, operation, body) == expected


@pytest.mark.parametrize("levels", [32, 33])
def test_an_action_outside_its_value_set_comes_before_the_nesting(dynamodb_client, levels):
    body = {
        "TableName": missing(),
        "Key": {"pk": {"S": "a"}},
        "AttributeUpdates": {"x": {"Action": "BOGUS", "Value": in_maps(levels)}},
    }
    status, kind, message = answer(dynamodb_client, "UpdateItem", body)
    assert (status, kind) == (400, "ValidationException")
    assert message.startswith("1 validation error detected: Value 'BOGUS' at 'attributeUpdates.x.member.action'")


@pytest.mark.parametrize("operation", ["DeleteItem", "UpdateItem"])
def test_an_empty_key_name_of_the_older_form_goes_without_the_prefix(dynamodb_client, operation):
    body = {"TableName": missing(), "Key": {"": in_maps(63)}}
    assert answer(dynamodb_client, operation, body) == (400, "ValidationException", "Empty attribute name")
