# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Query and Scan bodies where a member of the wrong JSON type comes after an
AttributeValue fault that the deserializer raises: an empty NS, a duplicate SS
or a NULL of false, in ExpressionAttributeValues, ExclusiveStartKey,
KeyConditions, QueryFilter or ScanFilter. The service answers the member's
SerializationException in either member order. Every expected answer was
measured against the service in us-east-1 on 2026-12-23 and 2026-12-24, each
body twice.

boto3 refuses these bodies, so they go out as written.

Dual-target: runs against the service and against extenddb with the same
assertions.

Run:
  EXTENDDB_TEST_ENDPOINT=https://localhost:18443 \\
  EXTENDDB_ADMIN_USER=admin EXTENDDB_ADMIN_PASSWORD=<password> \\
  pytest tests/test_query_scan_shape_fault_after_values.py -v
"""

from __future__ import annotations

import pytest

from raw_signed_request import client_post
from test_query_key_value_types import ss_table  # noqa: F401  (a fixture)

NS0 = {"NS": []}
SS_DUP = {"SS": ["a", "a"]}
NULL_FALSE = {"NULL": False}
STRING_INT = "STRING_VALUE cannot be converted to Integer"
TRUE_INT = "TRUE_VALUE cannot be converted to Integer"
FALSE_INT = "FALSE_VALUE cannot be converted to Integer"
MAP_FOUND = "Start of structure or map found where not expected"
EMPTY_NS = "One or more parameter values were invalid: An number set  may not be empty"
KCE = {"KeyConditionExpression": "pk = :p"}
P = {":p": {"S": "alice"}}


def values(op: str, value: dict) -> dict:
    return {**P, ":a": value} if op == "Query" else {":a": value}


def rows(op: str) -> list[tuple[str, dict, str | None]]:
    """(row, body after TableName, the service's message when it is
    extenddb's too). A row with None asserts the type only: the texts of
    members other than Limit differ (#1012)."""
    key = KCE if op == "Query" else {}
    start = {"ExpressionAttributeValues": P} if op == "Query" else {}
    return [
        ("value then Limit string",
         {**key, "FilterExpression": "x = :a", "ExpressionAttributeValues": values(op, NS0),
          "Limit": "0"}, STRING_INT),
        ("Limit string then value",
         {**key, "FilterExpression": "x = :a", "Limit": "0",
          "ExpressionAttributeValues": values(op, NS0)}, STRING_INT),
        ("duplicate SS then Limit true",
         {**key, "FilterExpression": "x = :a", "ExpressionAttributeValues": values(op, SS_DUP),
          "Limit": True}, TRUE_INT),
        ("NULL false then ConsistentRead number",
         {**key, "FilterExpression": "x = :a", "ExpressionAttributeValues": values(op, NULL_FALSE),
          "ConsistentRead": 1}, None),
        ("value then Select number",
         {**key, "FilterExpression": "x = :a", "ExpressionAttributeValues": values(op, NS0),
          "Select": 5}, None),
        ("start key then Limit string",
         {**key, **start, "ExclusiveStartKey": {"pk": NS0}, "Limit": "0"}, STRING_INT),
        ("start key then Select number",
         {**key, **start, "ExclusiveStartKey": {"pk": SS_DUP}, "Select": 5}, None),
        ("Limit string alone", {**key, "Limit": "5"}, STRING_INT),
        ("value then Limit false",
         {**key, "FilterExpression": "x = :a", "ExpressionAttributeValues": values(op, NS0),
          "Limit": False}, FALSE_INT),
        ("value then Limit map",
         {**key, "FilterExpression": "x = :a", "ExpressionAttributeValues": values(op, NS0),
          "Limit": {}}, MAP_FOUND),
        # The Limit fault comes ahead of the Select check of the handler.
        ("value then Limit string then invalid Select",
         {**key, "FilterExpression": "x = :a", "ExpressionAttributeValues": values(op, NS0),
          "Limit": "0", "Select": "NOPE"}, STRING_INT),
    ]


SCAN_SEGMENTS = [
    ("value then TotalSegments string",
     {"FilterExpression": "x = :a", "ExpressionAttributeValues": {":a": NS0},
      "Segment": 0, "TotalSegments": "2"}, STRING_INT),
    ("TotalSegments string alone", {"Segment": 0, "TotalSegments": "2"}, STRING_INT),
    ("value then Segment true",
     {"FilterExpression": "x = :a", "ExpressionAttributeValues": {":a": NS0},
      "Segment": True, "TotalSegments": 2}, TRUE_INT),
    ("start key then Segment string",
     {"ExclusiveStartKey": {"pk": NS0}, "Segment": "0", "TotalSegments": 2}, STRING_INT),
]


LEGACY = [
    ("Query", "KeyConditions then Limit string",
     {"KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [NS0]}},
      "Limit": "0"}),
    ("Query", "QueryFilter then Limit string",
     {"KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "alice"}]}},
      "QueryFilter": {"x": {"ComparisonOperator": "EQ", "AttributeValueList": [NS0]}},
      "Limit": "0"}),
    ("Scan", "ScanFilter then Limit string",
     {"ScanFilter": {"x": {"ComparisonOperator": "EQ", "AttributeValueList": [NS0]}},
      "Limit": "0"}),
]

CASES = [(op, row, body, msg) for op in ("Query", "Scan") for row, body, msg in rows(op)]
CASES += [(op, row, body, STRING_INT) for op, row, body in LEGACY]
CASES += [("Scan", row, body, msg) for row, body, msg in SCAN_SEGMENTS]


def message(payload: dict) -> str | None:
    return payload.get("Message", payload.get("message"))


@pytest.mark.parametrize("op,row,body,msg", CASES, ids=[f"{c[0]} {c[1]}" for c in CASES])
def test_shape_fault_comes_first(dynamodb_client, ss_table, op, row, body, msg):
    status, payload = client_post(dynamodb_client, op, {"TableName": ss_table, **body})
    assert status == 400, payload
    assert payload.get("__type", "").endswith("SerializationException"), payload
    if msg is not None:
        assert message(payload) == msg, payload


@pytest.mark.parametrize("op", ["Query", "Scan"])
def test_value_fault_stands_without_a_shape_fault(dynamodb_client, ss_table, op):
    start = {**KCE, "ExpressionAttributeValues": P} if op == "Query" else {}
    status, payload = client_post(dynamodb_client, op, {
        "TableName": ss_table, **start, "ExclusiveStartKey": {"pk": NS0}})
    assert status == 400, payload
    assert payload.get("__type", "").endswith("ValidationException"), payload
    assert message(payload) == EMPTY_NS, payload


def test_query_segment_string_is_not_a_member(dynamodb_client, ss_table):
    # Query has no Segment member, so the service ignores it.
    status, payload = client_post(dynamodb_client, "Query", {
        "TableName": ss_table, **KCE, "FilterExpression": "x = :a",
        "ExpressionAttributeValues": values("Query", NS0), "Segment": "0", "TotalSegments": 2})
    assert status == 400, payload
    assert payload.get("__type", "").endswith("ValidationException"), payload
    assert message(payload) == EMPTY_NS, payload


@pytest.mark.parametrize("op,body", [
    ("Scan", {"FilterExpression": "x = :a", "ExpressionAttributeValues": {":a": NS0}, "Limit": [1]}),
    ("Query", {**KCE, "Limit": [1]}),
], ids=["Scan value then Limit list", "Query Limit list alone"])
def test_a_limit_list_has_no_message(dynamodb_client, ss_table, op, body):
    status, payload = client_post(dynamodb_client, op, {"TableName": ss_table, **body})
    assert status == 400, payload
    assert payload.get("__type", "").endswith("SerializationException"), payload
    assert message(payload) is None, payload


# A TableName fault is answered where the body writes it: a Limit fault
# written ahead of TableName 5, beside a null TableName, or with no TableName
# is the answer (measured 2026-12-24).
TABLE_NAME_ROWS = [
    ("Limit string then TableName number", {"Limit": "0", "TableName": 5}),
    ("Limit string beside a null TableName", {"Limit": "0", "TableName": None}),
    ("value then Limit string without TableName",
     {"ExpressionAttributeValues": {":a": NS0}, "Limit": "0"}),
]


@pytest.mark.parametrize("op", ["Query", "Scan"])
@pytest.mark.parametrize("row,members", TABLE_NAME_ROWS, ids=[r[0] for r in TABLE_NAME_ROWS])
def test_a_limit_fault_ahead_of_a_table_name_fault(dynamodb_client, op, row, members):
    key = {**KCE} if op == "Query" else {}
    status, payload = client_post(dynamodb_client, op, {**key, "FilterExpression": "x = :a", **members})
    assert status == 400, payload
    assert payload.get("__type", "").endswith("SerializationException"), payload
    assert message(payload) == STRING_INT, payload


# A null inside KeyConditions, QueryFilter, ScanFilter or ExclusiveStartKey is
# no shape fault (measured 2026-12-30, each body twice): a Limit or Select of
# the wrong JSON type beside it is the shape fault.
NULLS = [None, {"S": None}, {"M": {"a": None}}, {"L": [None]}]
LIMIT_LOW = (
    "1 validation error detected: Value '0' at 'limit' failed to satisfy "
    "constraint: Member must have value greater than or equal to 1"
)


def condition(value) -> dict:
    return {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [value]}}


@pytest.mark.parametrize("null", NULLS, ids=["null", "S null", "M null", "L null"])
def test_a_null_in_a_condition_is_no_shape_fault(dynamodb_client, ss_table, null):
    status, payload = client_post(dynamodb_client, "Query", {
        "TableName": ss_table, "KeyConditions": condition(null),
        "QueryFilter": condition(NS0)})
    assert status == 400, payload
    assert payload.get("__type", "").endswith("ValidationException"), payload
    assert message(payload) == EMPTY_NS, payload
    for op, body in (
        ("Query", {"KeyConditions": condition(null), "Limit": "0"}),
        ("Scan", {"ScanFilter": condition(null), "Limit": "0"}),
        ("Scan", {"ExclusiveStartKey": {"pk": null}, "Limit": "0"}),
    ):
        status, payload = client_post(dynamodb_client, op, {"TableName": ss_table, **body})
        assert status == 400, payload
        assert payload.get("__type", "").endswith("SerializationException"), payload
        assert message(payload) == STRING_INT, payload


@pytest.mark.parametrize("op", ["Query", "Scan"])
@pytest.mark.parametrize("value", [{}, {"X": "1"}], ids=["empty", "unknown type"])
def test_limit_below_one_beside_an_unreadable_value_names_it(dynamodb_client, ss_table, op, value):
    key = KCE if op == "Query" else {}
    for members in ({"Limit": 0, "ExpressionAttributeValues": values(op, value)},
                    {"ExpressionAttributeValues": values(op, value), "Limit": 0}):
        status, payload = client_post(dynamodb_client, op, {"TableName": ss_table, **key, **members})
        assert status == 400, payload
        assert payload.get("__type", "").endswith("ValidationException"), payload
        assert message(payload) == LIMIT_LOW, payload


NULL_TEXT = "The supplied Item contains a null AttributeValue"
EMPTY_TEXT = "Supplied AttributeValue is empty, must contain exactly one of the supported datatypes"
START_KEY = "The provided starting key is invalid: "
# Two members with a fault, the answer the service gives in both written
# orders (measured 2026-12-31, each body twice in each order).
MEMBER_ROWS = [
    ("Query", "filter null beside key condition empty NS",
     ("QueryFilter", condition(None)), ("KeyConditions", condition(NS0)), NULL_TEXT),
    ("Query", "filter empty NS beside start key null",
     ("QueryFilter", condition(NS0)), ("ExclusiveStartKey", {"b": None}), EMPTY_NS),
    ("Query", "start key unknown type beside key condition empty NS",
     ("ExclusiveStartKey", {"b": {"X": "1"}}), ("KeyConditions", condition(NS0)),
     START_KEY + EMPTY_TEXT),
    ("Query", "start key null beside key condition null",
     ("ExclusiveStartKey", {"b": None}), ("KeyConditions", condition(None)),
     START_KEY + NULL_TEXT + ": b is null"),
    ("Query", "start key empty NS beside key condition null",
     ("ExclusiveStartKey", {"b": NS0}), ("KeyConditions", condition(None)), EMPTY_NS),
    ("Scan", "filter unknown type beside start key empty NS",
     ("ScanFilter", condition({"X": "1"})), ("ExclusiveStartKey", {"b": NS0}), EMPTY_TEXT),
]


@pytest.mark.parametrize("op,row,first,second,msg", MEMBER_ROWS, ids=[r[1] for r in MEMBER_ROWS])
def test_the_fault_is_chosen_by_member(dynamodb_client, ss_table, op, row, first, second, msg):
    for members in ((first, second), (second, first)):
        status, payload = client_post(dynamodb_client, op, {"TableName": ss_table, **dict(members)})
        assert status == 400, payload
        assert payload.get("__type", "").endswith("ValidationException"), payload
        assert message(payload) == msg, payload


# Inside one member the service visits the keys in Java HashMap order: sk
# ahead of pk, a ahead of b, whatever the written order (measured 2026-12-31,
# each body twice in both orders).
KEY_ROWS = [
    ("Query", "KeyConditions", ("pk", None), ("sk", NS0), EMPTY_NS),
    ("Query", "KeyConditions", ("a", None), ("b", NS0), NULL_TEXT),
    ("Query", "ExclusiveStartKey", ("pk", None), ("sk", NS0), EMPTY_NS),
    ("Query", "ExclusiveStartKey", ("a", None), ("b", NS0), START_KEY + NULL_TEXT + ": a is null"),
    ("Scan", "ScanFilter", ("pk", None), ("sk", NS0), EMPTY_NS),
    ("Scan", "ScanFilter", ("a", None), ("b", NS0), NULL_TEXT),
]


@pytest.mark.parametrize("op,member,first,second,msg", KEY_ROWS, ids=[f"{r[1]}-{r[2][0]}" for r in KEY_ROWS])
def test_the_fault_inside_a_member_is_chosen_in_hash_map_order(
    dynamodb_client, ss_table, op, member, first, second, msg
):
    def wrap(value):
        if member == "ExclusiveStartKey":
            return value
        return {"ComparisonOperator": "EQ", "AttributeValueList": [value]}

    for pairs in ((first, second), (second, first)):
        body = {"TableName": ss_table, member: {name: wrap(value) for name, value in pairs}}
        status, payload = client_post(dynamodb_client, op, body)
        assert status == 400, payload
        assert payload.get("__type", "").endswith("ValidationException"), payload
        assert message(payload) == msg, payload
