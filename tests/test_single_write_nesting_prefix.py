# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the nesting refusal of PutItem, UpdateItem and DeleteItem.

An item, a key or a legacy AttributeUpdates value with 32 maps around its leaf
is refused with the prefix ``1 validation error detected: ``, ahead of
the table lookup, so a table that does not exist gets the same answer. From
128 JSON levels of the request (63 maps in an item or key, 62 in an
AttributeUpdates value) the text has no prefix; there the parameter usage
checks answer first for a body with ExpressionAttributeValues and no
expression. 31 maps are accepted. The parameter usage checks, an Action
outside its value set and an empty key name come first. An AttributeUpdates
ADD or DELETE of 33 maps answers the nesting text ahead of the action's type
check, and one of 32 maps after it, except at 128 levels.

Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. Every expected value was measured on the service (2026-12-18 and
2026-12-30, us-east-1, each request twice).
"""

from __future__ import annotations

import uuid

import pytest

from conftest import _is_real_dynamodb, scoped_table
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


def in_lists(levels: int) -> dict:
    value: dict = {"S": "leaf"}
    for _ in range(levels):
        value = {"L": [value]}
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


def test_an_item_of_32_lists_is_refused_with_the_prefix(dynamodb_client):
    body = {"TableName": missing(), "Item": {"pk": {"S": "a"}, "x": in_lists(32)}}
    assert answer(dynamodb_client, "PutItem", body) == (400, "ValidationException", PREFIXED)


def test_a_key_of_an_empty_name_alone_answers_the_empty_name(dynamodb_client):
    body = {"TableName": missing(), "Key": {"": in_maps(33)}}
    expected = (400, "ValidationException", "1 validation error detected: Empty attribute name")
    assert answer(dynamodb_client, "DeleteItem", body) == expected


INVALID = "1 validation error detected: One or more parameter values were invalid: "
TYPE_S = {
    "ADD": INVALID + "ADD action is not supported for the type S",
    "DELETE": INVALID + "DELETE action with value is not supported for the type S",
}
NO_VALUE = INVALID + "Only DELETE action is allowed when no attribute value is specified"


@pytest.mark.parametrize("action", TYPE_S)
@pytest.mark.parametrize("exists", [True, False])
def test_a_put_with_no_value_comes_after_the_type_check(dynamodb_client, table, action, exists):
    # The service answers either text from one send to the next.
    body = {
        "TableName": table if exists else missing(),
        "Key": {"pk": {"S": "a"}},
        "AttributeUpdates": {"a": {"Action": action, "Value": {"S": "s"}}, "b": {"Action": "PUT"}},
    }
    status, kind, message = answer(dynamodb_client, "UpdateItem", body)
    assert (status, kind) == (400, "ValidationException")
    assert message in (TYPE_S[action], NO_VALUE)
    if not _is_real_dynamodb():
        assert message == TYPE_S[action]


NAMES = "ExpressionAttributeNames can only be specified when using expressions"


@pytest.mark.parametrize(
    ("action", "extra", "message", "also"),
    [
        ("ADD", {"ExpressionAttributeValues": {":s": {"S": "s"}}}, "1 validation error detected: " + USAGE, None),
        ("DELETE", {"ExpressionAttributeValues": {":s": {"S": "s"}}}, "1 validation error detected: " + USAGE, None),
        ("ADD", {"ExpressionAttributeNames": {"#a": "a"}}, "1 validation error detected: " + NAMES, None),
        # The service answers either text from one send to the next.
        ("ADD", {"AttributeUpdates": {"a": {"Action": "ADD", "Value": {"S": "s"}},
                                      "b": {"Action": "PUT", "Value": {"N": "x"}}}}, TYPE_S["ADD"],
         "1 validation error detected: The parameter cannot be converted to a numeric value: x"),
    ],
)
@pytest.mark.parametrize("exists", [True, False])
def test_the_type_check_comes_after_the_usage_checks_and_before_the_numbers(
    dynamodb_client, table, action, extra, message, also, exists
):
    body = {
        "TableName": table if exists else missing(),
        "Key": {"pk": {"S": "a"}},
        "AttributeUpdates": {"a": {"Action": action, "Value": {"S": "s"}}},
        **extra,
    }
    status, kind, got = answer(dynamodb_client, "UpdateItem", body)
    assert (status, kind) == (400, "ValidationException")
    assert got == message or (_is_real_dynamodb() and got == also)


@pytest.mark.parametrize(
    "extra",
    [
        {"ExpressionAttributeValues": "x"},
        {"ExpressionAttributeValues": []},
        {"ExpressionAttributeNames": 5},
        {"Expected": "x", "ConditionExpression": "attribute_exists(zz)"},
        {"Expected": {}, "ConditionExpression": 5},
    ],
)
def test_an_older_form_member_of_the_wrong_type_is_a_serialization_fault(dynamodb_client, extra):
    body = {"TableName": missing(), "Item": {"pk": {"S": "a"}, "x": in_maps(63)}, **extra}
    assert answer(dynamodb_client, "PutItem", body)[:2] == (400, "SerializationException")


@pytest.mark.parametrize("action", ["ADD", "DELETE"])
@pytest.mark.parametrize("nest", [in_maps, in_lists])
@pytest.mark.parametrize("member", ["Value", "AttributeValueList"])
def test_at_128_levels_an_add_or_delete_of_32_answers_the_nesting_first(dynamodb_client, action, nest, member):
    def body(expected_levels: int) -> dict:
        if member == "Value":
            condition = {"Value": in_maps(expected_levels)}
        else:
            condition = {"ComparisonOperator": "EQ", "AttributeValueList": [in_maps(expected_levels)]}
        return {
            "TableName": missing(),
            "Key": {"pk": {"S": "a"}},
            "AttributeUpdates": {"a": {"Action": action, "Value": nest(32)}},
            "Expected": {"e": condition},
        }

    assert answer(dynamodb_client, "UpdateItem", body(62)) == (400, "ValidationException", NEST)
    # The service takes an ADD of a list, so that row has no type text here.
    if action == "DELETE" or nest is in_maps:
        type_text = TYPE_TEXT[action][:-1] + ("M" if nest is in_maps else "L")
        assert answer(dynamodb_client, "UpdateItem", body(61)) == (400, "ValidationException", type_text)


@pytest.mark.parametrize("levels", [32, 33])
@pytest.mark.parametrize("operation", ["DeleteItem", "UpdateItem"])
def test_a_key_name_too_large_beside_a_deep_key_value(dynamodb_client, operation, levels):
    # The service answers either text from one send to the next.
    body = {"TableName": missing(), "Key": {"pk": in_maps(levels), "n" * 65536: {"S": "x"}}}
    status, kind, message = answer(dynamodb_client, operation, body)
    assert (status, kind) == (400, "ValidationException")
    too_large = "1 validation error detected: Attribute name is too large, must be less than 65536 bytes"
    assert message in (PREFIXED, too_large)


TOO_LARGE = "Attribute name is too large, must be less than 65536 bytes"


@pytest.mark.parametrize("levels", [0, 32, 33])
@pytest.mark.parametrize("operation", ["DeleteItem", "UpdateItem"])
def test_a_key_name_too_large_comes_before_the_nesting_of_its_value(dynamodb_client, operation, levels):
    body = {"TableName": missing(), "Key": {"pk": {"S": "a"}, "n" * 65536: in_maps(levels)}}
    assert answer(dynamodb_client, operation, body) == (
        400, "ValidationException", "1 validation error detected: " + TOO_LARGE)


@pytest.mark.parametrize(
    ("key", "updates", "message"),
    [
        ({"": {"S": "e"}}, {"Action": "PUT", "Value": in_maps(62)}, "Empty attribute name"),
        ({"pk": {"N": "abc"}}, {"Action": "PUT", "Value": in_maps(62)},
         "The parameter cannot be converted to a numeric value: abc"),
        ({"pk": {"S": "a"}, "n" * 65536: {"S": "x"}}, {"Action": "ADD", "Value": in_maps(32)}, TOO_LARGE),
    ],
)
def test_the_key_checks_of_the_older_form_come_before_the_attribute_updates_nesting(
    dynamodb_client, key, updates, message
):
    body = {
        "TableName": missing(),
        "Key": key,
        "AttributeUpdates": {"a": updates},
        "Expected": {"e": {"Value": in_maps(62)}},
    }
    assert answer(dynamodb_client, "UpdateItem", body) == (400, "ValidationException", message)


@pytest.mark.parametrize(
    ("operation", "extra"),
    [
        ("PutItem", {"ConditionExpression": 5, "ExpressionAttributeValues": {":s": {"S": "s"}}}),
        ("PutItem", {"ReturnValues": 5, "ExpressionAttributeValues": {":s": {"S": "s"}}}),
        ("PutItem", {"ConditionalOperator": 5}),
        ("PutItem", {"ExpressionAttributeNames": 5, "ExpressionAttributeValues": {":s": {"S": "s"}}}),
        ("DeleteItem", {"Expected": "x", "ExpressionAttributeValues": {":s": {"S": "s"}}}),
        ("UpdateItem", {"UpdateExpression": 5, "ExpressionAttributeNames": {"#a": "a"}}),
        ("UpdateItem", {"UpdateExpression": {}, "ExpressionAttributeValues": {":s": {"S": "s"}}}),
        ("PutItem", {"TableName": 5, "ExpressionAttributeValues": {":s": {"S": "s"}}}),
    ],
)
def test_a_wrong_type_beside_well_typed_members_is_a_serialization_fault(dynamodb_client, operation, extra):
    deep = {"pk": {"S": "a"}, "x": in_maps(63)}
    body = {"TableName": missing(), ("Item" if operation == "PutItem" else "Key"): deep, **extra}
    assert answer(dynamodb_client, operation, body)[:2] == (400, "SerializationException")


LONG = "n" * 65536
# The name the rows on the order of the service were measured with.
LONG_A = "a" * 65536


def filler(n: int) -> dict:
    return {f"k{i}": {"S": "v"} for i in range(1, n + 1)}


@pytest.mark.parametrize(
    ("key", "message"),
    [
        ({LONG: in_maps(63)}, NEST),
        ({"\u00e9" * 32768: in_maps(64)}, NEST),
        ({"pk": {"S": "a"}, LONG: in_maps(63)}, NEST),
        ({"x": in_maps(63), LONG: {"S": "x"}}, NEST),
        ({"pk": {"N": "abc"}, "x": in_maps(63)}, NEST),
        ({LONG: {"S": "a"}, "x": in_maps(63)}, TOO_LARGE),
        ({LONG: in_maps(62)}, "1 validation error detected: " + TOO_LARGE),
        # Not the order of the body: a deep `pk` or `a` comes after these names.
        ({"pk": in_maps(63), LONG_A: {"S": "x"}}, TOO_LARGE),
        ({"a": in_maps(63), LONG_A: {"S": "x"}}, TOO_LARGE),
        ({"pk": in_maps(63), "": {"S": "x"}}, "Empty attribute name"),
        # The order changes with the number of attributes.
        ({"d": in_maps(63), LONG_A: {"S": "x"}, **filler(1)}, NEST),
        ({"d": in_maps(63), LONG_A: {"S": "x"}, **filler(2)}, TOO_LARGE),
        ({"d": in_maps(63), LONG_A: {"S": "x"}, **filler(11)}, NEST),
        ({LONG_A: {"S": "x"}, "a": in_maps(63), **filler(11)}, NEST),
    ],
)
@pytest.mark.parametrize("operation", ["DeleteItem", "UpdateItem"])
def test_the_older_form_reads_the_key_one_attribute_at_a_time(dynamodb_client, operation, key, message):
    body = {"TableName": missing(), "Key": key}
    assert answer(dynamodb_client, operation, body) == (400, "ValidationException", message)


@pytest.mark.parametrize(
    ("key", "message"),
    [
        ({LONG: in_maps(33)}, NEST),
        ({"x": in_maps(33), LONG: {"S": "x"}}, NEST),
        ({"pk": {"S": "a"}, LONG: {"S": "x"}}, TOO_LARGE),
    ],
)
@pytest.mark.parametrize("operation", ["DeleteItem", "UpdateItem"])
def test_the_older_form_reads_the_key_in_order_beside_a_deep_expected_value(
    dynamodb_client, operation, key, message
):
    body = {"TableName": missing(), "Key": key, "Expected": {"e": {"Value": in_maps(62)}}}
    assert answer(dynamodb_client, operation, body) == (400, "ValidationException", message)


@pytest.mark.parametrize(
    ("item", "message"),
    [
        ({"pk": {"S": "a"}, LONG: in_maps(63)}, NEST),
        ({"pk": {"S": "a"}, LONG: {"S": "a"}, "x": in_maps(63)}, TOO_LARGE),
    ],
)
def test_the_older_form_reads_the_item_one_attribute_at_a_time(dynamodb_client, item, message):
    body = {"TableName": missing(), "Item": item}
    assert answer(dynamodb_client, "PutItem", body) == (400, "ValidationException", message)


@pytest.mark.parametrize("operation", ["PutItem", "DeleteItem"])
def test_an_exists_text_in_the_older_form_is_read_as_a_boolean(dynamodb_client, operation):
    member = "Item" if operation == "PutItem" else "Key"
    body = {
        "TableName": missing(),
        member: {"pk": {"S": "a"}, "x": in_maps(63)},
        "Expected": {"a": {"Exists": "false"}},
        "ExpressionAttributeValues": {":s": {"S": "s"}},
    }
    assert answer(dynamodb_client, operation, body) == (
        400,
        "ValidationException",
        "ExpressionAttributeValues can only be specified when using expressions: ConditionExpression is null",
    )


@pytest.mark.parametrize("value", ["ALL_NEW", "UPDATED_NEW"])
@pytest.mark.parametrize("operation", ["PutItem", "DeleteItem"])
def test_a_return_values_refusal_comes_ahead_of_the_older_form_key(dynamodb_client, operation, value):
    member = "Item" if operation == "PutItem" else "Key"
    body = {"TableName": missing(), member: {"pk": {"S": "a"}, "x": in_maps(63)}, "ReturnValues": value}
    expected = (400, "ValidationException", "ReturnValues can only be ALL_OLD or NONE")
    assert answer(dynamodb_client, operation, body) == expected
