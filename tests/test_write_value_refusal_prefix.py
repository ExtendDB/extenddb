# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Value and name refusals of the request read, by operation.

PutItem, UpdateItem and DeleteItem send a NULL of false and an empty set
after ``1 validation error detected: `` wherever the value sits, and an
empty ExpressionAttributeNames name too. They send both bare, in a later
pass, when a member of the operation holds a value the service cannot read
as one type (an empty value, a JSON null, a null payload, two descriptors,
another member beside one, a null set member), when an Expected or
UpdateItem AttributeUpdates entry is a JSON null (PutItem and DeleteItem do
not read AttributeUpdates, so the prefix stays), or when a name is null. Each
row here with a null name also has an empty name; a null name alone is #1662.
In that pass an ExpressionAttributeValues fault is named with its key,
ahead of an empty name, and the key named is the first one with a fault in
the order the service visits the map, whatever the kind of fault. The reads, the batches and the transactions keep the bare texts.

Measured on Amazon DynamoDB in us-east-1 on 2026-12-24 and 2026-12-30, each
body sent twice with the same answer. Dual-target.
"""

from __future__ import annotations

import pytest

from conftest import scoped_table
from raw_signed_request import client_post

NULL = (
    "One or more parameter values were invalid: "
    "Null attribute value types must have the value of true"
)
SS_EMPTY = "One or more parameter values were invalid: An string set  may not be empty"
NS_EMPTY = "One or more parameter values were invalid: An number set  may not be empty"
BS_EMPTY = "One or more parameter values were invalid: Binary sets should not be empty"
EMPTY = "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
NUMBER = "The parameter cannot be converted to a numeric value: abc"
NULL_VALUE = "The supplied Item contains a null AttributeValue"
EMPTY_NAME = "ExpressionAttributeNames contains invalid value: Empty attribute name for key #c"
PREFIX = "1 validation error detected: "
NF = {"NULL": False}
K = {"pk": {"S": "k1160"}}


def keyed(text: str, key: str) -> str:
    return f"ExpressionAttributeValues contains invalid value: {text} for key {key}"


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def send(client, table, op, body):
    """Send ``body`` as written (boto3 cannot build a JSON null value) and
    return the message of the ValidationException it must get."""
    body = {"TableName": table, **body}
    if op == "TransactWriteItems":
        body = {"TransactItems": [{"Update": body}]}
    elif op == "BatchWriteItem":
        body = {"RequestItems": {table: [{"PutRequest": {"Item": body["Item"]}}]}}
    status, doc = client_post(client, op, body)
    assert (status, doc.get("__type", "").split("#")[-1]) == (400, "ValidationException"), doc
    return doc.get("message") or doc.get("Message")


def update_with(values):
    sets = ", ".join(f"a{i} = {key}" for i, key in enumerate(values))
    return {"Key": K, "UpdateExpression": f"SET {sets}", "ExpressionAttributeValues": values}


def condition_with(values):
    cond = " AND ".join(f"pk <> {key}" for key in values)
    return {"ConditionExpression": cond, "ExpressionAttributeValues": values}


@pytest.mark.parametrize("fault,text", [(NF, NULL), ({"SS": []}, SS_EMPTY),
                                        ({"NS": []}, NS_EMPTY), ({"BS": []}, BS_EMPTY)])
@pytest.mark.parametrize(
    "op,body",
    [
        ("PutItem", lambda f: {"Item": {**K, "a": f}}),
        ("PutItem", lambda f: {"Item": {**K, "a": {"L": [f]}}}),
        ("PutItem", lambda f: {"Item": K, "Expected": {"a": {"Value": f}}}),
        ("PutItem", lambda f: {"Item": K, **condition_with({":v": f})}),
        ("UpdateItem", lambda f: {**update_with({":x": {"S": "x"}}), "Key": {"pk": f}}),
        ("UpdateItem", lambda f: {"Key": K, "AttributeUpdates": {"c": {"Action": "PUT", "Value": f}}}),
        ("UpdateItem", lambda f: {"Key": K,
                                  "AttributeUpdates": {"c": {"Action": "PUT", "Value": {"S": "z"}}},
                                  "Expected": {"a": {"ComparisonOperator": "EQ",
                                                     "AttributeValueList": [f]}}}),
        ("UpdateItem", lambda f: update_with({":v": f})),
        ("DeleteItem", lambda f: {"Key": {"pk": f}}),
        ("DeleteItem", lambda f: {"Key": K, **condition_with({":v": f})}),
    ],
)
def test_the_writes_prefix_a_value_refusal(dynamodb_client_no_validation, table, op, body, fault, text):
    assert send(dynamodb_client_no_validation, table, op, body(fault)) == PREFIX + text


@pytest.mark.parametrize(
    "op,body",
    [
        ("GetItem", {"Key": {"pk": NF}}),
        ("BatchWriteItem", {"Item": {**K, "a": NF}}),
        ("PutItem", {"Item": {**K, "a": NF, "b": {}}}),
        ("Scan", {"FilterExpression": "pk <> :b", "ExpressionAttributeValues": {":b": NF}}),
        ("TransactWriteItems", update_with({":b": NF})),
        ("PutItem", {"Item": {**K, "a": NF}, "Expected": {"x": {"Value": {}}}}),
        ("PutItem", {"Item": {**K, "a": NF}, **condition_with({":e": {}})}),
        ("UpdateItem", {"Key": {"pk": NF}, "AttributeUpdates": {"c": {"Action": "PUT", "Value": {}}}}),
        ("UpdateItem", {"Key": K, "AttributeUpdates": {"c": {"Action": "PUT", "Value": NF}},
                        "Expected": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}}}),
    ],
)
def test_the_value_refusal_stays_bare(dynamodb_client_no_validation, table, op, body):
    assert send(dynamodb_client_no_validation, table, op, body) == NULL


@pytest.mark.parametrize("op", ["UpdateItem", "PutItem", "DeleteItem", "TransactWriteItems"])
@pytest.mark.parametrize(
    "values,refusal",
    [
        ({":b": NF, ":a": {}}, keyed(NULL, ":b")),
        ({":a": {}, ":b": NF}, keyed(NULL, ":b")),
        ({":v": {"M": {"b": {}, "e": NF}}}, keyed(NULL, ":v")),
        ({":v": {"M": {"e": NF, "b": {}}}}, keyed(NULL, ":v")),
        ({":b": {"SS": []}, ":a": {}}, keyed(SS_EMPTY, ":b")),
        ({":a": {}}, keyed(EMPTY, ":a")),
        ({":v": {"M": {"b": {}}}}, keyed(EMPTY, ":v")),
        ({":v": {"L": [{}, NF]}}, keyed(EMPTY, ":v")),
        ({":a": {"M": {"x": {}}}, ":b": NF}, keyed(NULL, ":b")),
        ({":a": {"S": "x", "N": "1"}, ":b": NF}, keyed(NULL, ":b")),
        ({":a": {}, ":b": {"N": "abc"}},
         keyed("The parameter cannot be converted to a numeric value: abc", ":b")),
        ({":a": None, ":b": NF}, keyed(NULL, ":b")),
        ({":b": NF, ":a": {"S": None}}, keyed(NULL, ":b")),
        ({":b": NF, ":a": {"S": "x", "X": "1"}}, keyed(NULL, ":b")),
        ({":a": {"NS": ["1", None]}, ":b": NF}, keyed(NULL, ":b")),
        ({":b": NF, ":a": {"M": {"q": None}}}, keyed(NULL, ":b")),
        ({":v": {"SS": ["a", None]}},
         keyed("One or more parameter values were invalid: "
               "An string set may not have a null string as a member", ":v")),
        ({":a": {"SS": []}, ":b": {}}, keyed(EMPTY, ":b")),
        ({":a": {"SS": []}, ":c": {}}, keyed(EMPTY, ":c")),
        ({":c": {"SS": []}, ":a": {}}, keyed(SS_EMPTY, ":c")),
        ({":a": NF, ":c": {}}, keyed(EMPTY, ":c")),
        ({":c": NF, ":b": {}}, keyed(EMPTY, ":b")),
        ({":y": {"SS": []}, ":x": {}}, keyed(EMPTY, ":x")),
        ({":a": {"N": "abc"}, ":c": {}}, keyed(EMPTY, ":c")),
        ({":v": {"M": {"c": NF, "a": {}}}}, keyed(EMPTY, ":v")),
        ({":v": {"M": {"a": NF, "c": {}}}}, keyed(NULL, ":v")),
        ({":b": {"S": None}}, keyed(EMPTY, ":b")),
        ({":b": {"S": None}, ":a": NF}, keyed(EMPTY, ":b")),
        ({":a": {}, ":b": {"NS": ["abc"]}}, keyed(NUMBER, ":b")),
        ({":a": {}, ":v": {"L": [{"N": "abc"}]}}, keyed(NUMBER, ":v")),
        ({":b": NF, ":a": {"BS": [None]}}, keyed(NULL, ":b")),
        ({":a": {"NS": [None]}},
         keyed("One or more parameter values were invalid: Numeric sets may not contain null", ":a")),
        ({":a": {"BS": [None]}},
         keyed("One or more parameter values were invalid: "
               "Binary sets may not contain null or empty values", ":a")),
    ],
)
def test_beside_an_unreadable_value_the_fault_is_named_with_its_key(
    dynamodb_client_no_validation, table, op, values, refusal
):
    if op in ("PutItem", "DeleteItem"):
        body = {"Item" if op == "PutItem" else "Key": K, **condition_with(values)}
    else:
        body = update_with(values)
    assert send(dynamodb_client_no_validation, table, op, body) == refusal


@pytest.mark.parametrize(
    "op,names,expected",
    [
        ("UpdateItem", {"#c": ""}, PREFIX + EMPTY_NAME),
        ("PutItem", {"#b": "x", "#c": ""}, PREFIX + EMPTY_NAME),
        ("DeleteItem", {"#c": "", "#b": "x"}, PREFIX + EMPTY_NAME),
        ("UpdateItem", {"#c": "", "#b": None}, EMPTY_NAME),
        ("PutItem", {"#b": None, "#c": ""}, EMPTY_NAME),
        ("GetItem", {"#c": ""}, EMPTY_NAME),
        ("TransactWriteItems", {"#c": ""}, EMPTY_NAME),
    ],
)
def test_an_empty_name(dynamodb_client_no_validation, table, op, names, expected):
    used = list(names)
    if op == "GetItem":
        body = {"Key": K, "ProjectionExpression": ", ".join(used)}
    elif op in ("UpdateItem", "TransactWriteItems"):
        body = {"Key": K, "UpdateExpression": "SET " + ", ".join(f"{n} = pk" for n in used)}
    else:
        cond = " AND ".join(f"attribute_exists({n})" for n in used)
        body = {"Item" if op == "PutItem" else "Key": K, "ConditionExpression": cond}
    body["ExpressionAttributeNames"] = names
    assert send(dynamodb_client_no_validation, table, op, body) == expected


@pytest.mark.parametrize(
    "op,body",
    [
        ("PutItem", {"Item": {**K, "a": NF}, "Key": {"pk": {}}}),
        ("PutItem", {"Item": {**K, "a": NF}, "AttributeUpdates": {"c": {"Action": "PUT", "Value": {}}}}),
        ("DeleteItem", {"Key": {"pk": NF}, "Item": {"b": {}}}),
        ("UpdateItem", {"Key": {"pk": NF}, "Item": {"b": {}}}),
        ("PutItem", {"Item": {**K, "a": NF}, "Expected": {"e": {"Value": None}}}),
        ("UpdateItem", {"Key": {"pk": NF}, "AttributeUpdates": {"c": {"Action": "PUT", "Value": None}}}),
        ("DeleteItem", {"Key": {"pk": NF}, "Expected": {"e": {"Value": None}}}),
    ],
)
def test_only_the_members_of_the_operation_take_the_prefix_off(
    dynamodb_client_no_validation, table, op, body
):
    assert send(dynamodb_client_no_validation, table, op, body) == PREFIX + NULL


def names_and_values(op, names, values):
    used = list(names)[0]
    if op == "UpdateItem":
        return {"Key": K, "UpdateExpression": f"SET {used} = :v",
                "ExpressionAttributeNames": names, "ExpressionAttributeValues": values}
    return {"Item" if op == "PutItem" else "Key": K,
            "ConditionExpression": f"attribute_exists({used}) AND pk <> :v",
            "ExpressionAttributeNames": names, "ExpressionAttributeValues": values}


@pytest.mark.parametrize("op", ["UpdateItem", "PutItem", "DeleteItem"])
@pytest.mark.parametrize(
    "names,values,expected",
    [
        ({"#c": ""}, {":v": {}}, keyed(EMPTY, ":v")),
        ({"#c": ""}, {":v": None}, keyed(NULL_VALUE, ":v")),
        ({"#c": ""}, {":v": {"S": None}}, keyed(EMPTY, ":v")),
        ({"#c": "", "#d": None}, {":v": NF}, keyed(NULL, ":v")),
        ({"#c": ""}, {":v": {"S": "x", "Q": 1}}, EMPTY_NAME),
    ],
)
def test_in_the_later_pass_a_value_fault_comes_ahead_of_an_empty_name(
    dynamodb_client_no_validation, table, op, names, values, expected
):
    body = names_and_values(op, names, values)
    assert send(dynamodb_client_no_validation, table, op, body) == expected


@pytest.mark.parametrize(
    "op,body",
    [
        ("PutItem", {"Item": {**K, "z": NF}, "ConditionExpression": "attribute_exists(#c)",
                     "ExpressionAttributeNames": {"#c": "", "#d": None}}),
        ("UpdateItem", {"Key": {"pk": NF}, "UpdateExpression": "SET #c = pk",
                        "ExpressionAttributeNames": {"#c": "", "#d": None}}),
        ("DeleteItem", {"Key": {"pk": NF}, "ConditionExpression": "attribute_exists(#c)",
                        "ExpressionAttributeNames": {"#d": None, "#c": ""}}),
    ],
)
def test_a_null_name_takes_the_value_prefix_off(dynamodb_client_no_validation, table, op, body):
    assert send(dynamodb_client_no_validation, table, op, body) == NULL


@pytest.mark.parametrize(
    "fault,text",
    [(NF, NULL), ({"SS": []}, SS_EMPTY), ({"NS": []}, NS_EMPTY), ({"BS": []}, BS_EMPTY),
     ({"SS": ["a", None]},
      "One or more parameter values were invalid: An string set may not have a null string as a member")],
)
def test_an_item_fault_written_after_an_empty_value_is_named(
    dynamodb_client_no_validation, table, fault, text
):
    body = {"Item": {**K, "b": {}, "a": fault}}
    assert send(dynamodb_client_no_validation, table, "PutItem", body) == text


@pytest.mark.parametrize(
    "op,body,expected",
    [
        ("PutItem", {"Item": {**K, "a": NF}, "Expected": {"e": None}}, NULL),
        ("PutItem", {"Item": {**K, "a": {"SS": []}}, "Expected": {"e": None}}, SS_EMPTY),
        ("DeleteItem", {"Key": {"pk": NF}, "Expected": {"e": None}}, NULL),
        ("UpdateItem", {"Key": {"pk": NF}, "Expected": {"e": None}}, NULL),
        ("UpdateItem", {"Key": {"pk": NF}, "AttributeUpdates": {"c": None}}, NULL),
        ("PutItem", {"Item": {**K, "a": NF}, "AttributeUpdates": {"c": None}}, PREFIX + NULL),
    ],
)
def test_a_null_entry_takes_the_value_prefix_off(
    dynamodb_client_no_validation, table, op, body, expected
):
    assert send(dynamodb_client_no_validation, table, op, body) == expected


EXPECTED_ORDER = {
    "a": {"ComparisonOperator": "EQ", "AttributeValueList": [{"NS": [None]}]},
    "zz": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]},
    "u": {"Value": {"S": None}},
}


def test_the_later_pass_takes_expected_in_the_order_the_service_visits_it(
    dynamodb_client_no_validation, table
):
    body = {"Key": K, "Expected": EXPECTED_ORDER}
    assert send(dynamodb_client_no_validation, table, "DeleteItem", body) == EMPTY


@pytest.mark.parametrize("values", [{":a": {"SS": []}, ":c": NF}, {":c": NF, ":a": {"SS": []}}])
def test_the_later_pass_takes_the_values_in_the_order_the_service_visits_them(
    dynamodb_client_no_validation, table, values
):
    body = {"Key": K, "UpdateExpression": "SET x = :a, y = :c",
            "ExpressionAttributeNames": {"#c": "", "#d": None},
            "ExpressionAttributeValues": values}
    assert send(dynamodb_client_no_validation, table, "UpdateItem", body) == keyed(NULL, ":c")


def test_a_value_of_the_wrong_json_type_is_not_the_later_pass_fault(
    dynamodb_client_no_validation, table
):
    body = {"Item": {**K, "y": {}, "x": {"BOOL": "yes"}}}
    assert send(dynamodb_client_no_validation, table, "PutItem", body) == EMPTY
