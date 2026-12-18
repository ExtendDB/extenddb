# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the nesting refusal of PutItem, UpdateItem and DeleteItem.

An item, a key or a legacy AttributeUpdates value with 32 maps around its leaf
is refused with the prefix ``1 validation error detected: ``, ahead of
the table lookup, so a table that does not exist gets the same answer. From
63 maps (128 JSON levels of the request) the text has no prefix, with or
without ExpressionAttributeValues in the request. 31 maps are accepted.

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
