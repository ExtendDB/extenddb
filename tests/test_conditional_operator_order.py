# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Where Query and Scan answer a legacy ConditionalOperator among their checks.

Amazon DynamoDB checks how ConditionalOperator is used before its value: no
filter, an empty one or a filter of one entry answers the usage text, whatever
the value. The value comes next, ahead of Select, IndexName, ExclusiveStartKey,
the Segment checks and the legacy filter and key condition checks. Limit, an
unused ExpressionAttributeNames or ExpressionAttributeValues map and a member
of the wrong JSON type come before both. Beside a value it cannot read, a null
filter entry or no TableName, the service answers the value clause first, and
lists the set as [OR, AND] (beside another clause, which ExtendDB does not
list, #1248). Measured in us-east-1 on 2026-12-24, each request twice, on a
table that exists and on a table name that no table carries.

ExtendDB puts `1 validation error detected: ` in front of the value set clause,
which the service leaves out (#1049), so that one prefix is stripped before
the comparison.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import uuid

import pytest

from conftest import scoped_table
from raw_signed_request import client_post

NO_FILTER = "ConditionalOperator cannot be used without Filter or Expected"
ONE_ENTRY = "ConditionalOperator can only be used when Filter or Expected has two or more elements"
SELECT = (
    "1 validation error detected: Value 'BOGUS' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
    "ALL_PROJECTED_ATTRIBUTES]"
)
LIMIT = (
    "1 validation error detected: Value at 'Limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
UNUSED_VALUES = "ExpressionAttributeValues can only be specified when using expressions"
UNUSED_NAMES = "ExpressionAttributeNames can only be specified when using expressions"
# ExtendDB leaves out the quotes around the members (#1360).
DUPLICATES = "contains duplicates"
EMPTY_SET = "One or more parameter values were invalid: An string set  may not be empty"
PREFIX = "1 validation error detected: "


def _value_set(value: str) -> str:
    return (
        f"Value '{value}' at 'conditionalOperator' failed to satisfy constraint: "
        "Member must satisfy enum value set: [AND, OR]"
    )


def _value_clause(value: str) -> str:
    return f"Value '{value}' at 'conditionalOperator' failed to satisfy constraint: "


def _eq(*values: str) -> dict:
    return {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": v} for v in values]}


def _two_with(entry) -> dict:
    return {"a": entry, "b": _eq("y")}


def _contains(value: dict) -> dict:
    return {"ComparisonOperator": "CONTAINS", "AttributeValueList": [value]}


DUP_SET = _contains({"SS": ["a", "a"]})
EQ_EMPTY = {"ComparisonOperator": "EQ", "AttributeValueList": [{}]}
TWO = _two_with(_eq("x"))
XOR = ("value-set", _value_set("XOR"))
XOR_LISTED = ("holds", _value_clause("XOR"))

# (id, operations, members, (kind, text)). `Filter` stands for the
# operation's QueryFilter or ScanFilter; a None member is left out.
ROWS = [
    ("xor-no-filter", "QS", {"ConditionalOperator": "XOR"}, ("exact", NO_FILTER)),
    ("xor-empty-filter", "QS", {"ConditionalOperator": "XOR", "Filter": {}}, ("exact", NO_FILTER)),
    ("xor-one-entry", "QS", {"ConditionalOperator": "XOR", "Filter": {"a": _eq("x")}}, ("exact", ONE_ENTRY)),
    ("empty-value-no-filter", "QS", {"ConditionalOperator": ""}, ("exact", NO_FILTER)),
    ("xor-no-filter-bad-select", "QS", {"ConditionalOperator": "XOR", "Select": "BOGUS"}, ("exact", NO_FILTER)),
    ("and-no-filter-bad-select", "QS", {"ConditionalOperator": "AND", "Select": "BOGUS"}, ("exact", NO_FILTER)),
    (
        "and-one-entry-bad-select",
        "QS",
        {"ConditionalOperator": "AND", "Filter": {"a": _eq("x")}, "Select": "BOGUS"},
        ("exact", ONE_ENTRY),
    ),
    ("xor-no-filter-unknown-index", "QS", {"ConditionalOperator": "XOR", "IndexName": "nope"}, ("exact", NO_FILTER)),
    (
        "xor-no-filter-start-key-outside-schema",
        "QS",
        {"ConditionalOperator": "XOR", "ExclusiveStartKey": {"zz": {"S": "q"}}},
        ("exact", NO_FILTER),
    ),
    ("xor-two", "QS", {"ConditionalOperator": "XOR", "Filter": TWO}, XOR),
    ("lower-and-two", "QS", {"ConditionalOperator": "and", "Filter": TWO}, ("value-set", _value_set("and"))),
    ("xor-two-bad-select", "QS", {"ConditionalOperator": "XOR", "Filter": TWO, "Select": "BOGUS"}, XOR),
    ("xor-two-unknown-index", "QS", {"ConditionalOperator": "XOR", "Filter": TWO, "IndexName": "nope"}, XOR),
    (
        "xor-two-start-key-outside-schema",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": TWO, "ExclusiveStartKey": {"zz": {"S": "q"}}},
        XOR,
    ),
    (
        "xor-two-all-projected",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": TWO, "Select": "ALL_PROJECTED_ATTRIBUTES"},
        XOR,
    ),
    ("xor-two-entry-of-two-values", "QS", {"ConditionalOperator": "XOR", "Filter": _two_with(_eq("x", "y"))}, XOR),
    (
        "xor-two-unknown-comparison-operator",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": _two_with({"ComparisonOperator": "NOPE", "AttributeValueList": [{"S": "x"}]})},
        XOR,
    ),
    (
        "xor-two-key-condition-of-two-values",
        "Q",
        {"ConditionalOperator": "XOR", "Filter": TWO, "KeyConditions": {"pk": _eq("x", "y")}},
        XOR,
    ),
    ("xor-no-key-conditions", "Q", {"ConditionalOperator": "XOR", "KeyConditions": None}, ("exact", NO_FILTER)),
    ("xor-two-no-key-conditions", "Q", {"ConditionalOperator": "XOR", "Filter": TWO, "KeyConditions": None}, XOR),
    ("xor-no-filter-segment-alone", "S", {"ConditionalOperator": "XOR", "Segment": 0}, ("exact", NO_FILTER)),
    ("xor-two-segment-alone", "S", {"ConditionalOperator": "XOR", "Filter": TWO, "Segment": 0}, XOR),
    (
        "and-no-filter-segment-past-total",
        "S",
        {"ConditionalOperator": "AND", "Segment": 5, "TotalSegments": 2},
        ("exact", NO_FILTER),
    ),
    (
        "xor-two-segment-past-total",
        "S",
        {"ConditionalOperator": "XOR", "Filter": TWO, "Segment": 5, "TotalSegments": 2},
        XOR,
    ),
    ("and-two-bad-select", "QS", {"ConditionalOperator": "AND", "Filter": TWO, "Select": "BOGUS"}, ("exact", SELECT)),
    # Ahead of the usage check.
    ("xor-two-limit-zero", "QS", {"ConditionalOperator": "XOR", "Filter": TWO, "Limit": 0}, ("exact", LIMIT)),
    (
        "xor-no-filter-unused-values",
        "QS",
        {"ConditionalOperator": "XOR", "ExpressionAttributeValues": {":v": {"S": "x"}}},
        ("exact", UNUSED_VALUES),
    ),
    (
        "xor-two-unused-names",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": TWO, "ExpressionAttributeNames": {"#n": "a"}},
        ("exact", UNUSED_NAMES),
    ),
    # A member of the wrong JSON type comes first.
    ("xor-limit-string", "QS", {"ConditionalOperator": "XOR", "Limit": "x"}, ("serialization", "")),
    ("xor-two-consistent-read-string", "QS", {"ConditionalOperator": "XOR", "Filter": TWO, "ConsistentRead": "x"}, ("serialization", "")),
    ("number-no-filter", "QS", {"ConditionalOperator": 5}, ("serialization", "")),
    ("number-one-entry", "QS", {"ConditionalOperator": 5, "Filter": {"a": _eq("x")}}, ("serialization", "")),
    ("number-no-filter-bad-select", "QS", {"ConditionalOperator": 5, "Select": "BOGUS"}, ("serialization", "")),
    # A value the service cannot read, a null or missing member, and a
    # duplicate set member come after the value.
    ("xor-two-empty-value", "QS", {"ConditionalOperator": "XOR", "Filter": _two_with(EQ_EMPTY)}, XOR_LISTED),
    ("xor-one-empty-value", "QS", {"ConditionalOperator": "XOR", "Filter": {"a": EQ_EMPTY}}, XOR_LISTED),
    ("xor-empty-start-key-value", "QS", {"ConditionalOperator": "XOR", "ExclusiveStartKey": {"pk": {}}}, XOR_LISTED),
    (
        "and-bad-select-empty-start-key-value",
        "QS",
        {"ConditionalOperator": "AND", "Select": "BOGUS", "ExclusiveStartKey": {"pk": {}}},
        ("exact", SELECT),
    ),
    (
        "and-two-empty-value-bad-select",
        "QS",
        {"ConditionalOperator": "AND", "Filter": _two_with(EQ_EMPTY), "Select": "BOGUS"},
        ("exact", SELECT),
    ),
    ("xor-two-null-entry", "QS", {"ConditionalOperator": "XOR", "Filter": {"a": "null", "b": _eq("y")}}, XOR_LISTED),
    ("xor-two-entry-without-operator", "QS", {"ConditionalOperator": "XOR", "Filter": _two_with({})}, XOR_LISTED),
    ("xor-two-no-table-name", "QS", {"ConditionalOperator": "XOR", "Filter": TWO, "TableName": None}, XOR_LISTED),
    (
        "xor-two-duplicate-set-member",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": _two_with({"ComparisonOperator": "EQ", "AttributeValueList": [{"SS": ["a", "a"]}]})},
        XOR,
    ),
    # A member of the wrong JSON type after a null entry or an empty value,
    # with the operator written last (measured 2026-12-31).
    ("null-entry-limit-string-xor-last", "QS", {"Filter": {"a": "null"}, "Limit": "x", "ConditionalOperator": "XOR"}, ("serialization", "")),
    (
        "two-null-entry-consistent-read-string-xor-last",
        "QS",
        {"Filter": {"a": "null", "b": _eq("y")}, "ConsistentRead": "x", "ConditionalOperator": "XOR"},
        ("serialization", ""),
    ),
    (
        "two-empty-value-consistent-read-string-xor-last",
        "QS",
        {"Filter": _two_with(EQ_EMPTY), "ConsistentRead": "x", "ConditionalOperator": "XOR"},
        ("serialization", ""),
    ),
    # An empty or duplicate set comes after the operator's checks.
    ("xor-one-duplicate-set", "QS", {"ConditionalOperator": "XOR", "Filter": {"a": DUP_SET}}, ("exact", ONE_ENTRY)),
    ("xor-one-empty-set", "QS", {"ConditionalOperator": "XOR", "Filter": {"a": _contains({"SS": []})}}, ("exact", ONE_ENTRY)),
    (
        "xor-one-duplicate-set-unused-values",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": {"a": DUP_SET}, "ExpressionAttributeValues": {":v": {"S": "x"}}},
        ("exact", UNUSED_VALUES),
    ),
    ("xor-one-duplicate-set-bad-select", "QS", {"ConditionalOperator": "XOR", "Filter": {"a": DUP_SET}, "Select": "BOGUS"}, ("exact", ONE_ENTRY)),
    ("xor-two-duplicate-set-bad-select", "QS", {"ConditionalOperator": "XOR", "Filter": _two_with(DUP_SET), "Select": "BOGUS"}, XOR),
    # A set in ExpressionAttributeValues comes before the operator's checks
    # (measured 2026-12-31).
    (
        "xor-one-values-duplicate-set",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": {"a": _eq("x")}, "ExpressionAttributeValues": {":v": {"SS": ["a", "a"]}}},
        ("holds", DUPLICATES),
    ),
    (
        "xor-one-values-empty-set",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": {"a": _eq("x")}, "ExpressionAttributeValues": {":v": {"SS": []}}},
        ("exact", EMPTY_SET),
    ),
    (
        "xor-two-values-duplicate-set-bad-select",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": TWO, "Select": "BOGUS", "ExpressionAttributeValues": {":v": {"SS": ["a", "a"]}}},
        ("holds", DUPLICATES),
    ),
    # A set in a filter comes after a later null or empty value, wherever it
    # sits, and after a later wrong JSON type inside a filter or a start key.
    ("xor-one-duplicate-set-start-key-empty", "QS", {"ConditionalOperator": "XOR", "Filter": {"a": DUP_SET}, "ExclusiveStartKey": {"pk": {}}}, XOR_LISTED),
    (
        "xor-one-empty-value-start-key-duplicate-set",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": {"a": EQ_EMPTY}, "ExclusiveStartKey": {"pk": {"SS": ["a", "a"]}, "sk": {"S": "x"}}},
        XOR_LISTED,
    ),
    (
        "xor-null-entry-then-wrong-type-entry",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": {"a": "null", "b": {"ComparisonOperator": "EQ", "AttributeValueList": "x"}}},
        ("serialization", ""),
    ),
    ("xor-null-entry-then-string-entry", "QS", {"ConditionalOperator": "XOR", "Filter": {"a": "null", "b": "x"}}, ("serialization", "")),
    (
        "xor-null-entry-start-key-wrong-type",
        "QS",
        {"ConditionalOperator": "XOR", "Filter": {"a": "null"}, "ExclusiveStartKey": {"pk": "x"}},
        ("serialization", ""),
    ),
    # The size of the values comes first.
    (
        "and-two-bad-select-values-over-size",
        "QS",
        {"ConditionalOperator": "AND", "Filter": TWO, "Select": "BOGUS", "ExpressionAttributeValues": {":v": {"S": "z" * (2 * 1024 * 1024 + 16)}}},
        ("exact", "ExpressionAttributeValues exceeds max size"),
    ),
]

CASES = [
    pytest.param(op, members, answer, id=f"{op}-{rid}")
    for rid, ops, members, answer in ROWS
    for op in ("Query", "Scan")
    if op[0] in ops
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    ) as name:
        yield name


def _body(operation: str, table: str, members: dict) -> dict:
    body = {"TableName": table}
    if operation == "Query":
        body["KeyConditions"] = {"pk": _eq("p")}
    for name, value in members.items():
        if name == "Filter":
            name = "QueryFilter" if operation == "Query" else "ScanFilter"
            # A null entry is written as the string "null" in ROWS.
            value = {k: (None if v == "null" else v) for k, v in value.items()}
        if value is None:
            body.pop(name, None)
        else:
            body[name] = value
    return body


@pytest.mark.parametrize("existing", [True, False], ids=["table", "no-table"])
@pytest.mark.parametrize("operation,members,answer", CASES)
def test_conditional_operator_order(dynamodb_client, table, existing, operation, members, answer):
    name = table if existing else f"extenddb-test-none-{uuid.uuid4().hex[:12]}"
    status, error = client_post(dynamodb_client, operation, _body(operation, name, members))
    code = error.get("__type", "").split("#")[-1]
    message = error.get("message", error.get("Message", ""))
    kind, text = answer
    assert status == 400, error
    if kind == "serialization":
        assert code == "SerializationException", error
        return
    assert code == "ValidationException", error
    if kind == "exact":
        assert message == text
    elif kind == "value-set":
        assert message.removeprefix(PREFIX) == text
    else:
        assert text in message, message
