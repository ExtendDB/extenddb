# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A Scan or Query that holds a value it cannot read, and no expression reads it.

When `ExpressionAttributeValues` has no expression that reads a value and the
request also holds an AttributeValue with no member, with more than one member,
or with a member that is not a type descriptor, Amazon DynamoDB answers that no
expression reads the values: "ExpressionAttributeValues can only be specified
when using expressions: FilterExpression is null" on Scan, and "...:
FilterExpression and KeyConditionExpression are null" on Query. The value can
sit in ExpressionAttributeValues, in ExclusiveStartKey or in the
AttributeValueList of a legacy condition. With ExpressionAttributeNames and no
expression that reads a name, the names text comes first. With an expression
that reads the values, the fault of the value keeps its text.

Measured in us-east-1 on 2026-12-24, each body twice with the same answer.

The bodies are posted as written, signed as the client's caller, because
botocore refuses these values before it sends them.

Dual-target against Amazon DynamoDB and ExtendDB.
"""

from __future__ import annotations

from typing import Any

import boto3
import pytest

from conftest import scoped_table
from raw_signed_request import answer, signed_post

P = {"S": "p0"}
BAD_KEY = {"pk": {}}
CONDITION = {"ComparisonOperator": "EQ", "AttributeValueList": [P]}
USAGE = "ExpressionAttributeValues can only be specified when using expressions: "
SCAN_USAGE = (400, "ValidationException", USAGE + "FilterExpression is null")
QUERY_USAGE = (
    400,
    "ValidationException",
    USAGE + "FilterExpression and KeyConditionExpression are null",
)
BARE_USAGE = (
    400,
    "ValidationException",
    "ExpressionAttributeValues can only be specified when using expressions",
)
NAMES_USAGE = (
    400,
    "ValidationException",
    "ExpressionAttributeNames can only be specified when using expressions",
)
EMPTY_VALUE = (
    400,
    "ValidationException",
    "ExpressionAttributeValues contains invalid value: Supplied AttributeValue is empty, "
    "must contain exactly one of the supported datatypes for key :v",
)
START_KEY = (
    400,
    "ValidationException",
    "The provided starting key is invalid: Supplied AttributeValue is empty, "
    "must contain exactly one of the supported datatypes",
)
SELECT_ENUM = (
    400,
    "ValidationException",
    "1 validation error detected: Value 'NOPE' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
    "ALL_PROJECTED_ATTRIBUTES]",
)
RCC_ENUM = (
    400,
    "ValidationException",
    "1 validation error detected: Value 'NOPE' at 'returnConsumedCapacity' failed to satisfy "
    "constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]",
)
LIMIT = (
    400,
    "ValidationException",
    "1 validation error detected: Value at 'Limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1",
)
EMPTY_VALUES = (400, "ValidationException", "ExpressionAttributeValues must not be empty")
EMPTY_NAMES = (400, "ValidationException", "ExpressionAttributeNames must not be empty")
NAME_KEY = (
    400,
    "ValidationException",
    'ExpressionAttributeNames contains invalid key: Syntax error; key: "a"',
)
NULL_FALSE = {"pk": {"NULL": False}}
MIX = (
    400,
    "ValidationException",
    "Can not use both expression and non-expression parameters in the same request: "
    "Non-expression parameters: {AttributesToGet} Expression parameters: {ProjectionExpression}",
)

# A value the service cannot read as one type, each in a map of ":v".
UNREADABLE = {
    "empty": {},
    "two_types": {"S": "x", "N": "1"},
    "unknown_type": {"Z": "x"},
    "known_and_unknown": {"S": "x", "Z": "1"},
    "null_payload": {"S": None},
    "null": None,
    "empty_in_list": {"L": [{}]},
    "two_types_in_map": {"M": {"a": {"S": "x", "N": "1"}}},
}


def _scan(table: str, **members: Any) -> dict[str, Any]:
    return {"TableName": table, **members}


def _query(table: str, **members: Any) -> dict[str, Any]:
    return {
        "TableName": table,
        "KeyConditions": {"pk": CONDITION},
        **members,
    }


ROWS = [
    pytest.param("Scan", lambda t, v=v: _scan(t, ExpressionAttributeValues={":v": v}),
                 SCAN_USAGE, id=f"scan_value_{name}")
    for name, v in UNREADABLE.items()
] + [
    pytest.param("Query", lambda t, v=v: _query(t, ExpressionAttributeValues={":v": v}),
                 QUERY_USAGE, id=f"query_value_{name}")
    for name, v in UNREADABLE.items()
] + [
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": P}, ExclusiveStartKey=BAD_KEY),
        SCAN_USAGE, id="scan_start_key"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": P},
        ExclusiveStartKey={"pk": {"S": "x", "N": "1"}}),
        SCAN_USAGE, id="scan_start_key_two_types"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": P}, ExclusiveStartKey={"pk": None}),
        SCAN_USAGE, id="scan_start_key_null"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": P},
        ScanFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}}),
        SCAN_USAGE, id="scan_filter_value"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": P},
        ScanFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [None]}}),
        SCAN_USAGE, id="scan_filter_null"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={}, ExclusiveStartKey=BAD_KEY),
        SCAN_USAGE, id="scan_empty_values_and_start_key"),
    pytest.param("Scan", lambda t: _scan(
        t, ProjectionExpression="a", ExpressionAttributeValues={":v": {}}),
        SCAN_USAGE, id="scan_projection_does_not_read_values"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":a": {}, ":b": {"NULL": False}}),
        SCAN_USAGE, id="scan_empty_beside_null_false"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":a": {}, ":b": {"NS": []}}),
        SCAN_USAGE, id="scan_empty_beside_empty_set"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":a": {}, ":b": {"N": "bob"}}),
        SCAN_USAGE, id="scan_empty_beside_bad_number"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": P, ":n": {"N": "bob"}}, ExclusiveStartKey=BAD_KEY),
        SCAN_USAGE, id="scan_start_key_beside_bad_number"),
    pytest.param("Query", lambda t: _query(
        t, ExpressionAttributeValues={":v": P}, ExclusiveStartKey=BAD_KEY),
        QUERY_USAGE, id="query_start_key"),
    pytest.param("Query", lambda t: {
        "TableName": t,
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}},
        "ExpressionAttributeValues": {":v": P}},
        QUERY_USAGE, id="query_key_condition_value"),
    pytest.param("Query", lambda t: _query(
        t, ExpressionAttributeValues={":v": P},
        QueryFilter={"a": {"ComparisonOperator": "EQ",
                           "AttributeValueList": [{"S": "x", "N": "1"}]}}),
        QUERY_USAGE, id="query_filter_value"),
    pytest.param("Query", lambda t: _query(
        t, ProjectionExpression="a", ExpressionAttributeValues={":v": {}}),
        QUERY_USAGE, id="query_projection_does_not_read_values"),
    # A QueryFilter or KeyConditions entry is not read by a Scan, and a
    # ScanFilter entry is not read by a Query.
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": P},
        QueryFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}}),
        BARE_USAGE, id="scan_ignores_query_filter"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": P},
        KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}}),
        BARE_USAGE, id="scan_ignores_key_conditions"),
    pytest.param("Query", lambda t: _query(
        t, ExpressionAttributeValues={":v": P},
        ScanFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}}),
        BARE_USAGE, id="query_ignores_scan_filter"),
    # A value the deserializer refuses for its content, in a start key or a
    # legacy list, answers the text without the suffix.
    *[
        pytest.param(op, lambda t, v=v, b=b: b(t, ExpressionAttributeValues={":v": P},
                                               ExclusiveStartKey={"pk": v}),
                     BARE_USAGE, id=f"{op.lower()}_start_key_{name}")
        for op, b in (("Scan", _scan), ("Query", _query))
        for name, v in (("null_false", {"NULL": False}), ("empty_set", {"NS": []}),
                        ("duplicate_set", {"SS": ["a", "a"]}))
    ],
    *[
        pytest.param("Scan", lambda t, v=v: _scan(
            t, ExpressionAttributeValues={":v": P},
            ScanFilter={"a": {"ComparisonOperator": "EQ", "AttributeValueList": [v]}}),
            BARE_USAGE, id=f"scan_filter_{name}")
        for name, v in (("null_false", {"NULL": False}), ("empty_set", {"NS": []}))
    ],
    # Beside such a value, the operation keeps its usual order: an empty map,
    # an invalid names key, a Limit of 0 and an invalid ReturnConsumedCapacity
    # answer their own texts, and the usage text comes ahead of Select.
    # Measured 2026-12-31, each body twice.
    pytest.param("Scan", lambda t: _scan(
        t, ExclusiveStartKey=NULL_FALSE, ExpressionAttributeValues={}),
        EMPTY_VALUES, id="scan_start_key_null_false_empty_values"),
    pytest.param("Scan", lambda t: _scan(
        t, ScanFilter={"a": {"ComparisonOperator": "EQ",
                             "AttributeValueList": [{"SS": ["a", "a"]}]}},
        ExpressionAttributeValues={}),
        EMPTY_VALUES, id="scan_filter_duplicate_set_empty_values"),
    *[
        pytest.param(op, lambda t, b=b: b(
            t, ExclusiveStartKey=NULL_FALSE, ExpressionAttributeNames={}),
            EMPTY_NAMES, id=f"{op.lower()}_start_key_null_false_empty_names")
        for op, b in (("Scan", _scan), ("Query", _query))
    ],
    pytest.param("Scan", lambda t: _scan(
        t, ExclusiveStartKey=NULL_FALSE, ExpressionAttributeNames={"a": "b"},
        ExpressionAttributeValues={":v": P}),
        NAME_KEY, id="scan_start_key_null_false_name_key"),
    pytest.param("Scan", lambda t: _scan(
        t, ExclusiveStartKey=NULL_FALSE, ExpressionAttributeNames={"#a": "a"}),
        NAMES_USAGE, id="scan_start_key_null_false_names"),
    *[
        pytest.param(op, lambda t, b=b: b(
            t, ExclusiveStartKey=NULL_FALSE, ExpressionAttributeValues={":v": P}, Limit=0),
            LIMIT, id=f"{op.lower()}_start_key_null_false_limit")
        for op, b in (("Scan", _scan), ("Query", _query))
    ],
    pytest.param("Scan", lambda t: _scan(
        t, ExclusiveStartKey=NULL_FALSE, ExpressionAttributeValues={":v": P},
        Select="NOPE", ReturnConsumedCapacity="NOPE"),
        RCC_ENUM, id="scan_start_key_null_false_capacity_enum"),
    pytest.param("Scan", lambda t: _scan(
        t, ExclusiveStartKey=NULL_FALSE, ExpressionAttributeValues={":v": P},
        Select="NOPE"),
        BARE_USAGE, id="scan_start_key_null_false_ahead_of_select"),
    # ProjectionExpression reads names, and a missing table or index is
    # reported after the maps.
    pytest.param("Scan", lambda t: _scan(
        t, ProjectionExpression="#a", ExpressionAttributeNames={"#a": "a"},
        ExpressionAttributeValues={":v": {}}),
        SCAN_USAGE, id="scan_projection_reads_names"),
    pytest.param("Query", lambda t: _query(
        t, ProjectionExpression="#a", ExpressionAttributeNames={"#a": "a"},
        ExpressionAttributeValues={":v": {}}),
        QUERY_USAGE, id="query_projection_reads_names"),
    pytest.param("Scan", lambda t: _scan(
        t + "-missing", ExpressionAttributeValues={":v": {}}),
        SCAN_USAGE, id="scan_missing_table"),
    pytest.param("Scan", lambda t: _scan(
        t, IndexName="missing-index", ExpressionAttributeValues={":v": {}}),
        SCAN_USAGE, id="scan_missing_index"),
    pytest.param("Query", lambda t: _query(
        t, ExpressionAttributeValues={":v": P}, ExclusiveStartKey={"pk": None}),
        QUERY_USAGE, id="query_start_key_null"),
    pytest.param("Query", lambda t: _query(
        t, ExpressionAttributeValues={":v": {}}, ProjectionExpression="a",
        AttributesToGet=["a"]),
        MIX, id="query_mix_first"),
    # The names text comes ahead of the values text, for a map that is empty
    # too, and ahead of the key check of a name.
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": {}}, ExpressionAttributeNames={"#a": "a"}),
        NAMES_USAGE, id="scan_names_then_values"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": {}}, ExpressionAttributeNames={}),
        NAMES_USAGE, id="scan_empty_names"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": {"X": "1"}}, ExpressionAttributeNames={"a": "b"}),
        NAMES_USAGE, id="scan_invalid_name_key"),
    pytest.param("Scan", lambda t: _scan(
        t, ExclusiveStartKey=BAD_KEY, ExpressionAttributeNames={"#a": "a"}),
        NAMES_USAGE, id="scan_start_key_and_names"),
    pytest.param("Query", lambda t: _query(
        t, ExpressionAttributeValues={":v": {}}, ExpressionAttributeNames={"#a": "a"}),
        NAMES_USAGE, id="query_names_then_values"),
    pytest.param("Query", lambda t: _query(
        t, ExclusiveStartKey=BAD_KEY, ExpressionAttributeNames={"#a": "a"}),
        NAMES_USAGE, id="query_start_key_and_names"),
    # An enum fault and the parameter mix come ahead of the usage text.
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": {}}, Select="NOPE"),
        SELECT_ENUM, id="scan_select_first"),
    pytest.param("Scan", lambda t: _scan(
        t, ExclusiveStartKey=BAD_KEY, ExpressionAttributeValues={":v": P}, Select="NOPE"),
        SELECT_ENUM, id="scan_start_key_select_first"),
    pytest.param("Query", lambda t: _query(
        t, ExpressionAttributeValues={":v": {}}, Select="NOPE"),
        SELECT_ENUM, id="query_select_first"),
    pytest.param("Scan", lambda t: _scan(
        t, ExpressionAttributeValues={":v": P}, ExclusiveStartKey=BAD_KEY,
        ProjectionExpression="a", AttributesToGet=["a"]),
        MIX, id="scan_mix_first"),
    # With an expression that reads the values, the texts stay as they were.
    pytest.param("Scan", lambda t: _scan(
        t, FilterExpression="a = :v", ExpressionAttributeValues={":v": {}}),
        EMPTY_VALUE, id="scan_filter_reads_value"),
    pytest.param("Query", lambda t: _query(
        t, FilterExpression="a = :v", ExpressionAttributeValues={":v": {}}),
        EMPTY_VALUE, id="query_filter_reads_value"),
    pytest.param("Query", lambda t: {
        "TableName": t, "KeyConditionExpression": "pk = :v",
        "ExpressionAttributeValues": {":v": {}}},
        EMPTY_VALUE, id="query_key_condition_reads_value"),
    pytest.param("Scan", lambda t: _scan(
        t, FilterExpression="a = :v", ExpressionAttributeValues={":v": P},
        ExclusiveStartKey=BAD_KEY),
        START_KEY, id="scan_filter_reads_value_start_key_text"),
    pytest.param("Query", lambda t: {
        "TableName": t, "KeyConditionExpression": "pk = :v",
        "ExpressionAttributeValues": {":v": P}, "ExclusiveStartKey": BAD_KEY},
        START_KEY, id="query_key_condition_start_key_text"),
    pytest.param("Scan", lambda t: _scan(t, ExclusiveStartKey=BAD_KEY),
                 START_KEY, id="scan_start_key_without_maps"),
    # Measured 2026-12-31, each body twice: a refused value in the values is
    # named ahead of the usage text, on Query as on Scan.
    *[
        pytest.param(op, lambda t, b=b, v=value: b(
            t, ExclusiveStartKey=NULL_FALSE, ExpressionAttributeValues={":v": v}),
            (400, "ValidationException", "One or more parameter values were invalid: " + text),
            id=f"{op.lower()}_start_key_null_false_values_{name}")
        for op, b in (("Scan", _scan), ("Query", _query))
        for name, value, text in (
            ("null_false", {"NULL": False}, "Null attribute value types must have the value of true"),
            ("empty_bs", {"BS": []}, "Binary sets should not be empty"),
            ("list_null_false", {"L": [{"NULL": False}]},
             "Null attribute value types must have the value of true"),
        )
    ],
    # A null start key value beside a bad enum answers the enum, as on Scan.
    *[
        pytest.param(op, lambda t, b=b: b(
            t, ExclusiveStartKey={"pk": None}, ReturnConsumedCapacity="NOPE"),
            RCC_ENUM, id=f"{op.lower()}_null_start_key_bad_return_consumed_capacity")
        for op, b in (("Scan", _scan), ("Query", _query))
    ],
]


@pytest.fixture(scope="module")
def hash_table(dynamodb_client):
    """Hash-only table for the module, deleted on teardown."""
    with scoped_table(dynamodb_client) as name:
        yield name


def _answer(client, endpoint_url: str | None, operation: str, body: dict[str, Any]):
    """The status, the error type and the message of ``body``'s answer."""
    creds = boto3.Session().get_credentials().get_frozen_credentials()
    return answer(
        signed_post(
            endpoint_url or client.meta.endpoint_url,
            creds.access_key,
            creds.secret_key,
            client.meta.region_name,
            operation,
            body,
            session_token=creds.token,
        )
    )


@pytest.mark.parametrize("operation, body, expected", ROWS)
def test_unreadable_value_beside_unused_maps(
    dynamodb_client, endpoint_url, hash_table, operation, body, expected
):
    assert _answer(dynamodb_client, endpoint_url, operation, body(hash_table)) == expected
