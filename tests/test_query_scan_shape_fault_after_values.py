# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Query and Scan bodies where a member of the wrong JSON type comes after an
AttributeValue fault that the deserializer raises: an empty NS, a duplicate SS
or a NULL of false, in ExpressionAttributeValues, ExclusiveStartKey,
KeyConditions, QueryFilter or ScanFilter. The service answers the member's
SerializationException in either member order. Every expected answer was
measured against the service in us-east-1 on 2026-12-23, each body twice.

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
