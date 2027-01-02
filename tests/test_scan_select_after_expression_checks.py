# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Scan reports an invalid ``Select`` after the expression checks (#1391).

The undefined placeholder, unused name and value, projection and filter
syntax and ``ScanFilter`` comparison operator checks come ahead of the
``Select`` enum, and the ``Select`` enum comes ahead of the Segment pairing
and the table lookup. A body that does not deserialize without its
``Select`` answers the ``Select`` enum, except that an empty set, a repeated
set member or a NULL of false in ``ExclusiveStartKey`` leaves the expression
fault first. The ``Select`` combination checks come
after the unused name and value checks. Every expected text was measured on
Amazon DynamoDB on 2026-12-29 and 2026-12-30 (us-east-1, a table that does
not exist, each request sent twice with the same answer both times).
The one exception pins the ExtendDB answer and skips on DynamoDB (#3107).

The service answers these faults ahead of the IAM decision: a table ARN in
another account gets the same answers. The denied caller of the last test is
a user created through the management API, so that test is ExtendDB only.

Run:
  EXTENDDB_TEST_ENDPOINT=https://localhost:18443 \\
  EXTENDDB_ADMIN_USER=admin EXTENDDB_ADMIN_PASSWORD=<password> \\
  pytest tests/test_scan_select_after_expression_checks.py -v
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from test_empty_expression_authorization import denied_client  # noqa: F401

TABLE = f"extenddb-test-no-such-table-{uuid.uuid4().hex[:12]}"
V = {":v": {"S": "x"}}
UNDEF = (
    "Invalid FilterExpression: An expression attribute value used in "
    "expression is not defined; attribute value: :undef"
)
SELECT_ENUM = (
    "1 validation error detected: Value 'bad' at 'select' failed to satisfy "
    "constraint: Member must satisfy enum value set: "
    "[SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]"
)

ROWS = [
    ("undefined-value", {"FilterExpression": "a = :undef"}, UNDEF),
    ("unused-value",
     {"FilterExpression": "a = :v", "ExpressionAttributeValues": {**V, ":w": {"S": "x"}}},
     "Value provided in ExpressionAttributeValues unused in expressions: keys: {:w}"),
    ("filter-syntax", {"FilterExpression": "a = = :v", "ExpressionAttributeValues": V},
     'Invalid FilterExpression: Syntax error; token: "=", near: "= = :v"'),
    ("whitespace-filter", {"FilterExpression": " "},
     'Invalid FilterExpression: Syntax error; token: "<EOF>", near: " "'),
    ("projection-syntax", {"ProjectionExpression": "a,,b"},
     'Invalid ProjectionExpression: Syntax error; token: ",", near: ",,b"'),
    ("unused-name",
     {"FilterExpression": "a = :v", "ExpressionAttributeValues": V,
      "ExpressionAttributeNames": {"#n": "x"}},
     "Value provided in ExpressionAttributeNames unused in expressions: keys: {#n}"),
    ("conditional-operator-alone", {"ConditionalOperator": "AND"},
     "ConditionalOperator cannot be used without Filter or Expected"),
    ("undefined-value-and-segment-pairing",
     {"FilterExpression": "a = :undef", "Segment": 5, "TotalSegments": 2}, UNDEF),
    ("names-alone", {"ExpressionAttributeNames": {"#n": "x"}},
     "ExpressionAttributeNames can only be specified when using expressions"),
    ("values-alone", {"ExpressionAttributeValues": V},
     "ExpressionAttributeValues can only be specified when using expressions"),
    ("operator-count",
     {"FilterExpression": " AND ".join(["a = :v"] * 301), "ExpressionAttributeValues": V,
      "Segment": 5, "TotalSegments": 2},
     "Invalid FilterExpression: The expression contains too many operators; operator count: 601"),
    ("undefined-value-and-empty-set-start-key",
     {"FilterExpression": "a = :undef", "ExclusiveStartKey": {"pk": {"NS": []}}}, UNDEF),
    ("projection-syntax-and-null-false-start-key",
     {"ProjectionExpression": "a,,b", "ExclusiveStartKey": {"pk": {"NULL": False}}},
     'Invalid ProjectionExpression: Syntax error; token: ",", near: ",,b"'),
    ("unused-name-and-repeated-member-start-key",
     {"FilterExpression": "a = :v", "ExpressionAttributeValues": V,
      "ExpressionAttributeNames": {"#u": "x"}, "ExclusiveStartKey": {"pk": {"SS": ["a", "a"]}}},
     "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"),
]


def _scan_error(client, **kwargs) -> tuple[str, str]:
    with pytest.raises(ClientError) as exc_info:
        client.scan(**kwargs)
    err = exc_info.value.response["Error"]
    return err["Code"], err["Message"]


@pytest.mark.parametrize("extra,expected", [pytest.param(e, x, id=i) for i, e, x in ROWS])
def test_expression_fault_ahead_of_select(dynamodb_client_no_validation, extra, expected):
    assert _scan_error(
        dynamodb_client_no_validation, TableName=TABLE, Select="bad", **extra,
    ) == ("ValidationException", expected)


def test_scan_filter_operator_enum_ahead_of_select(dynamodb_client_no_validation):
    code, message = _scan_error(
        dynamodb_client_no_validation, TableName=TABLE, Select="bad",
        ScanFilter={"a": {"ComparisonOperator": "BAD", "AttributeValueList": [{"S": "x"}]}},
    )
    assert code == "ValidationException"
    assert message.startswith("Value 'BAD' at 'scanFilter.a.member.comparisonOperator'")


@pytest.mark.parametrize("extra", [
    pytest.param({}, id="alone"),
    pytest.param({"Segment": 5, "TotalSegments": 2}, id="ahead-of-segment-pairing"),
    pytest.param({"Segment": 1}, id="ahead-of-segment-without-total"),
    pytest.param({"FilterExpression": "a = :v", "ExpressionAttributeValues": V}, id="valid-filter"),
    pytest.param({"ProjectionExpression": "a"}, id="valid-projection"),
    pytest.param({"ProjectionExpression": "a", "Segment": 5, "TotalSegments": 2},
                 id="valid-projection-and-segment"),
    pytest.param({"ScanFilter": {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}}},
                 id="valid-scan-filter"),
    pytest.param({"ProjectionExpression": "a", "ConsistentRead": "yes"}, id="string-consistent-read"),
    pytest.param({"ProjectionExpression": "a", "Limit": 1.5}, id="fractional-limit"),
    pytest.param({"ProjectionExpression": "a", "ExclusiveStartKey": {"pk": {"NS": []}}},
                 id="empty-set-start-key"),
    pytest.param({"FilterExpression": "#n = :v", "ExpressionAttributeValues": V,
                  "ExpressionAttributeNames": {"#n": None}}, id="null-name"),
    pytest.param({"FilterExpression": "a = :v",
                  "ExpressionAttributeValues": {":v": {"S": "x", "N": "1"}}}, id="unreadable-value"),
    pytest.param({"FilterExpression": "a = :undef", "ExclusiveStartKey": {"pk": {"S": "x", "N": "1"}}},
                 id="two-types-start-key"),
    pytest.param({"FilterExpression": "a = :undef", "ExclusiveStartKey": {"pk": {"L": [{"S": "x", "N": "1"}]}}},
                 id="nested-two-types-start-key"),
    pytest.param({"FilterExpression": "a = :undef", "ExclusiveStartKey": {"pk": {"S": None}}},
                 id="null-payload-start-key"),
])
def test_select_enum_is_reported(dynamodb_client_no_validation, extra):
    assert _scan_error(
        dynamodb_client_no_validation, TableName=TABLE, Select="bad", **extra,
    ) == ("ValidationException", SELECT_ENUM)


@pytest.mark.parametrize("member", ["NS", "SS"])
def test_select_enum_is_reported_for_a_json_number_set_member(
    dynamodb_client_no_validation, endpoint_url, member,
):
    """ExtendDB only: DynamoDB answers SerializationException here (#3107).

    This pins the current ExtendDB answer, which the last release also gave.
    """
    if endpoint_url is None:
        pytest.skip("pins the ExtendDB answer; DynamoDB answers SerializationException (#3107)")
    assert _scan_error(
        dynamodb_client_no_validation, TableName=TABLE, Select="bad",
        FilterExpression="a = :undef", ExclusiveStartKey={"pk": {member: [1]}},
    ) == ("ValidationException", SELECT_ENUM)


UNUSED_W = "Value provided in ExpressionAttributeValues unused in expressions: keys: {:w}"
UNUSED_U = "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}"


@pytest.mark.parametrize("extra,expected", [
    pytest.param({"Select": "SPECIFIC_ATTRIBUTES", "FilterExpression": "a = :v",
                  "ExpressionAttributeValues": {**V, ":w": {"S": "y"}}}, UNUSED_W, id="specific"),
    pytest.param({"Select": "ALL_PROJECTED_ATTRIBUTES", "FilterExpression": "a = :v",
                  "ExpressionAttributeValues": {**V, ":w": {"S": "y"}}}, UNUSED_W, id="projected"),
    pytest.param({"Select": "ALL_ATTRIBUTES", "ProjectionExpression": "a",
                  "ExpressionAttributeNames": {"#u": "x"}}, UNUSED_U, id="all-and-projection"),
    pytest.param({"Select": "COUNT", "ProjectionExpression": "a",
                  "ExpressionAttributeNames": {"#u": "x"}}, UNUSED_U, id="count-and-projection"),
    pytest.param({"Select": "SPECIFIC_ATTRIBUTES", "Segment": 5, "TotalSegments": 2},
                 "1 validation error detected: Must specify the AttributesToGet or "
                 "ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES",
                 id="specific-ahead-of-segment-pairing"),
])
def test_unused_check_ahead_of_select_combination(dynamodb_client_no_validation, extra, expected):
    assert _scan_error(dynamodb_client_no_validation, TableName=TABLE, **extra) == (
        "ValidationException", expected)


@pytest.mark.parametrize("extra,expected", [
    pytest.param({"FilterExpression": "a = :undef"}, UNDEF, id="undefined-value"),
    pytest.param({"ExpressionAttributeValues": V},
                 "ExpressionAttributeValues can only be specified when using expressions",
                 id="values-alone"),
    pytest.param({"FilterExpression": "a = :v", "ExpressionAttributeValues": V}, SELECT_ENUM,
                 id="valid-filter"),
])
def test_answers_ahead_of_authorization(denied_client, extra, expected):  # noqa: F811
    assert _scan_error(denied_client, TableName=TABLE, Select="bad", **extra) == (
        "ValidationException", expected)
