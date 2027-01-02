# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Query and Scan beside an ExpressionAttributeValues entry the service
cannot read as one type.

DynamoDB answers one counted ValidationException. It names an invalid Select,
ReturnConsumedCapacity, ConditionalOperator (set `[OR, AND]`) and Limit, in that
order, and on Scan a TotalSegments out of range after Select and ahead of
ReturnConsumedCapacity, and a Segment out of range after the operator. A value
outside 32 bits is named saturated and a fraction is dropped. Measured in
us-east-1 on 2026-12-24 and 2026-12-30 on a table name that no table carries,
each request twice.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import json

import pytest

from raw_signed_request import client_post

TABLE = "no-such-table-978"
OPERATOR = (
    "Value 'XOR' at 'conditionalOperator' failed to satisfy constraint: "
    "Member must satisfy enum value set: [OR, AND]"
)
LIMIT = (
    "Value '0' at 'limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
RCC = (
    "Value 'bad' at 'returnConsumedCapacity' failed to satisfy constraint: "
    "Member must satisfy enum value set: [INDEXES, TOTAL, NONE]"
)
TOTAL = (
    "Value '0' at 'totalSegments' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
SELECT = (
    "Value 'bad' at 'select' failed to satisfy constraint: Member must satisfy enum "
    "value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]"
)
SEGMENT = (
    "Value '-1' at 'segment' failed to satisfy constraint: "
    "Member must have value greater than or equal to 0"
)

QUERY = {
    "TableName": TABLE,
    "KeyConditionExpression": "pk = :p",
    "ExpressionAttributeValues": {":p": {"S": "x"}, ":z": {"X": "1"}},
}
SCAN = {
    "TableName": TABLE,
    "FilterExpression": "a = :z",
    "ExpressionAttributeValues": {":z": {"X": "1"}},
}


def _counted(*clauses: str) -> str:
    n = len(clauses)
    noun = "error" if n == 1 else "errors"
    return f"{n} validation {noun} detected: " + "; ".join(clauses)


ROWS = [
    ("query-operator", "Query", QUERY, {"ConditionalOperator": "XOR"}, _counted(OPERATOR)),
    (
        "query-operator-limit",
        "Query",
        QUERY,
        {"ConditionalOperator": "XOR", "Limit": 0},
        _counted(OPERATOR, LIMIT),
    ),
    (
        "query-rcc-operator-limit",
        "Query",
        QUERY,
        {"ConditionalOperator": "XOR", "ReturnConsumedCapacity": "bad", "Limit": 0},
        _counted(RCC, OPERATOR, LIMIT),
    ),
    (
        "query-ignores-segments",
        "Query",
        QUERY,
        {"ConditionalOperator": "XOR", "TotalSegments": 0, "Segment": -1},
        _counted(OPERATOR),
    ),
    ("scan-operator", "Scan", SCAN, {"ConditionalOperator": "XOR"}, _counted(OPERATOR)),
    ("scan-limit", "Scan", SCAN, {"Limit": 0}, _counted(LIMIT)),
    (
        "scan-total-segments-operator",
        "Scan",
        SCAN,
        {"TotalSegments": 0, "ConditionalOperator": "XOR"},
        _counted(TOTAL, OPERATOR),
    ),
    (
        "scan-all",
        "Scan",
        SCAN,
        {
            "ReturnConsumedCapacity": "bad",
            "ConditionalOperator": "XOR",
            "TotalSegments": 2,
            "Segment": -1,
            "Limit": 0,
        },
        _counted(RCC, OPERATOR, SEGMENT, LIMIT),
    ),
    (
        "scan-rcc-total-segments",
        "Scan",
        SCAN,
        {"ReturnConsumedCapacity": "bad", "TotalSegments": 0},
        _counted(TOTAL, RCC),
    ),
    (
        "scan-six-faults",
        "Scan",
        SCAN,
        {
            "Select": "bad",
            "ReturnConsumedCapacity": "bad",
            "TotalSegments": 0,
            "ConditionalOperator": "XOR",
            "Segment": -1,
            "Limit": 0,
        },
        _counted(SELECT, TOTAL, RCC, OPERATOR, SEGMENT, LIMIT),
    ),
    (
        "scan-segment-upper-bound",
        "Scan",
        SCAN,
        {"Segment": 1000000, "TotalSegments": 2},
        _counted(
            "Value '1000000' at 'segment' failed to satisfy constraint: "
            "Member must have value less than or equal to 999999"
        ),
    ),
    (
        "scan-segment-saturated",
        "Scan",
        SCAN,
        {"Segment": 2147483648, "TotalSegments": 2},
        _counted(
            "Value '2147483647' at 'segment' failed to satisfy constraint: "
            "Member must have value less than or equal to 999999"
        ),
    ),
    (
        "query-limit-saturated",
        "Query",
        QUERY,
        {"ConditionalOperator": "XOR", "Limit": -3000000000},
        _counted(
            OPERATOR,
            "Value '-2147483648' at 'limit' failed to satisfy constraint: "
            "Member must have value greater than or equal to 1",
        ),
    ),
    (
        "query-legacy-key-conditions",
        "Query",
        {
            "TableName": TABLE,
            "KeyConditions": {
                "pk": {"AttributeValueList": [{"S": "x"}], "ComparisonOperator": "EQ"}
            },
            "ExpressionAttributeValues": {":z": {"X": "1"}},
        },
        {"ConditionalOperator": "XOR", "Limit": 0},
        _counted(OPERATOR, LIMIT),
    ),
    (
        "scan-legacy-scan-filter",
        "Scan",
        {
            "TableName": TABLE,
            "ScanFilter": {
                "a": {"AttributeValueList": [{"S": "x"}], "ComparisonOperator": "EQ"}
            },
            "ExpressionAttributeValues": {":z": {"X": "1"}},
        },
        {"ConditionalOperator": "XOR", "TotalSegments": 0, "Segment": -1},
        _counted(TOTAL, OPERATOR, SEGMENT),
    ),
    # Measured 2026-12-30, each request twice: a fraction is dropped and a
    # number outside 64 bits, or written with an exponent, is named saturated.
    ("query-limit-fraction", "Query", QUERY, {"ConditionalOperator": "XOR", "Limit": 0.9},
     _counted(OPERATOR, LIMIT)),
    (
        "query-limit-negative-fraction",
        "Query",
        QUERY,
        {"ConditionalOperator": "XOR", "Limit": -1.5},
        _counted(
            OPERATOR,
            "Value '-1' at 'limit' failed to satisfy constraint: "
            "Member must have value greater than or equal to 1",
        ),
    ),
    (
        "query-limit-below-64-bits",
        "Query",
        QUERY,
        {"ConditionalOperator": "XOR", "Limit": -(2**63) - 1},
        _counted(
            OPERATOR,
            "Value '-2147483648' at 'limit' failed to satisfy constraint: "
            "Member must have value greater than or equal to 1",
        ),
    ),
    (
        "query-limit-exponent",
        "Query",
        QUERY,
        {"ConditionalOperator": "XOR", "Limit": -1e30},
        _counted(
            OPERATOR,
            "Value '-2147483648' at 'limit' failed to satisfy constraint: "
            "Member must have value greater than or equal to 1",
        ),
    ),
    (
        "scan-segment-above-64-bits",
        "Scan",
        SCAN,
        {"Segment": 2**63, "TotalSegments": 2},
        _counted(
            "Value '2147483647' at 'segment' failed to satisfy constraint: "
            "Member must have value less than or equal to 999999"
        ),
    ),
    (
        "scan-segment-exponent",
        "Scan",
        SCAN,
        {"Segment": 1e19, "TotalSegments": 2},
        _counted(
            "Value '2147483647' at 'segment' failed to satisfy constraint: "
            "Member must have value less than or equal to 999999"
        ),
    ),
    ("scan-total-segments-fraction", "Scan", SCAN, {"TotalSegments": 0.5}, _counted(TOTAL)),
]


@pytest.mark.parametrize(
    "operation,base,extra,message",
    [pytest.param(op, base, extra, msg, id=name) for name, op, base, extra, msg in ROWS],
)
def test_the_operator_and_the_ranges_are_counted_beside_an_unreadable_value(
    dynamodb_client, operation, base, extra, message
):
    status, answer = client_post(dynamodb_client, operation, {**base, **extra})
    assert status == 400
    assert answer["__type"].endswith("#ValidationException")
    assert answer["message"] == message


VALUES = (
    "ExpressionAttributeValues contains invalid value: Supplied AttributeValue is "
    "empty, must contain exactly one of the supported datatypes for key :z"
)

# The service truncates the decimal as written. Each number is sent as text,
# since its nearest double is the next integer in magnitude. Measured in
# us-east-1 on 2026-12-31, each body twice.
TEXT_ROWS = [
    (
        "scan-segment-long-fraction",
        "Scan",
        SCAN,
        '"Segment": -0.99999999999999999999, "TotalSegments": 2',
        VALUES,
    ),
    (
        "scan-segment-below-bound",
        "Scan",
        SCAN,
        '"Segment": 999999.99999999999, "TotalSegments": 1000000',
        VALUES,
    ),
    (
        "scan-total-segments-below-bound",
        "Scan",
        SCAN,
        '"Segment": 0, "TotalSegments": 1000000.99999999999',
        VALUES,
    ),
    ("scan-limit-long-fraction", "Scan", SCAN, '"Limit": 0.99999999999999999999', _counted(LIMIT)),
    (
        "query-limit-negative-long-fraction",
        "Query",
        QUERY,
        '"ConditionalOperator": "XOR", "Limit": -0.99999999999999999999',
        _counted(OPERATOR, LIMIT),
    ),
    (
        "query-limit-long-fraction-below-minus-one",
        "Query",
        QUERY,
        '"ConditionalOperator": "XOR", "Limit": -1.99999999999999999999',
        _counted(
            OPERATOR,
            "Value '-1' at 'limit' failed to satisfy constraint: "
            "Member must have value greater than or equal to 1",
        ),
    ),
]


@pytest.mark.parametrize(
    "operation,base,members,message",
    [pytest.param(op, base, extra, msg, id=name) for name, op, base, extra, msg in TEXT_ROWS],
)
def test_a_long_fraction_is_truncated_as_written(
    dynamodb_client, operation, base, members, message
):
    body = json.dumps(base)[:-1] + ", " + members + "}"
    status, answer = client_post(dynamodb_client, operation, body)
    assert status == 400
    assert answer["__type"].endswith("#ValidationException")
    assert answer["message"] == message
