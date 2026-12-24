# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Query and Scan beside an ExpressionAttributeValues entry the service
cannot read as one type.

DynamoDB answers one counted ValidationException. It names an invalid Select,
ReturnConsumedCapacity, ConditionalOperator (set `[OR, AND]`) and Limit, in that
order, and on Scan a TotalSegments out of range ahead of the operator and a
Segment out of range after it. Measured in us-east-1 on 2026-12-24 on a table
name that no table carries, each request twice.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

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
