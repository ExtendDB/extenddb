# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Scan reports an invalid ``Select`` after the expression checks (#1391).

The undefined placeholder, unused name and value, projection and filter
syntax and ``ScanFilter`` comparison operator checks come ahead of the
``Select`` enum, and the ``Select`` enum comes ahead of the Segment pairing
and the table lookup. Every expected text was measured on Amazon DynamoDB on
2026-12-29 (us-east-1, a table that does not exist, each request sent twice
with the same answer both times).

Run:
  EXTENDDB_TEST_ENDPOINT=https://localhost:18443 \\
  EXTENDDB_ADMIN_USER=admin EXTENDDB_ADMIN_PASSWORD=<password> \\
  pytest tests/test_scan_select_after_expression_checks.py -v
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

TABLE = "extenddb-test-no-such-table"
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
])
def test_select_enum_is_reported(dynamodb_client_no_validation, extra):
    assert _scan_error(
        dynamodb_client_no_validation, TableName=TABLE, Select="bad", **extra,
    ) == ("ValidationException", SELECT_ENUM)
