# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Where Query and Scan answer a legacy ConditionalOperator among their checks.

Amazon DynamoDB checks how ConditionalOperator is used before its value: no
filter, an empty one or a filter of one entry answers the usage text, whatever
the value. The value comes next, ahead of Select, IndexName and
ExclusiveStartKey. Limit, an unused ExpressionAttributeValues map and a member
of the wrong JSON type come before both. Measured in us-east-1 on 2026-12-24,
each request twice, on a table that exists and on a table name that no table
carries.

The value set clause is matched on its end: DynamoDB sends it without the
`1 validation error detected: ` prefix that ExtendDB puts in front (#1049).

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

NO_FILTER = "ConditionalOperator cannot be used without Filter or Expected"
ONE_ENTRY = "ConditionalOperator can only be used when Filter or Expected has two or more elements"
SELECT = (
    "1 validation error detected: Value 'BOGUS' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
    "ALL_PROJECTED_ATTRIBUTES]"
)
UNUSED_VALUES = "ExpressionAttributeValues can only be specified when using expressions"


def _value_set(value: str) -> str:
    return (
        f"Value '{value}' at 'conditionalOperator' failed to satisfy constraint: "
        "Member must satisfy enum value set: [AND, OR]"
    )


def _eq(value: str) -> dict:
    return {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": value}]}


def _filter(count: int) -> dict:
    return {f"a{i}": _eq("x") for i in range(count)}


# (id, filter entries or None, other members, exact text or None, text end or None)
ROWS = [
    ("xor-no-filter", None, {"ConditionalOperator": "XOR"}, NO_FILTER, None),
    ("xor-empty-filter", 0, {"ConditionalOperator": "XOR"}, NO_FILTER, None),
    ("xor-one-entry", 1, {"ConditionalOperator": "XOR"}, ONE_ENTRY, None),
    ("empty-value-no-filter", None, {"ConditionalOperator": ""}, NO_FILTER, None),
    ("xor-no-filter-bad-select", None, {"ConditionalOperator": "XOR", "Select": "BOGUS"}, NO_FILTER, None),
    ("and-no-filter-bad-select", None, {"ConditionalOperator": "AND", "Select": "BOGUS"}, NO_FILTER, None),
    ("and-one-entry-bad-select", 1, {"ConditionalOperator": "AND", "Select": "BOGUS"}, ONE_ENTRY, None),
    ("xor-no-filter-unknown-index", None, {"ConditionalOperator": "XOR", "IndexName": "nope"}, NO_FILTER, None),
    ("xor-two", 2, {"ConditionalOperator": "XOR"}, None, _value_set("XOR")),
    ("lower-and-two", 2, {"ConditionalOperator": "and"}, None, _value_set("and")),
    ("xor-two-bad-select", 2, {"ConditionalOperator": "XOR", "Select": "BOGUS"}, None, _value_set("XOR")),
    ("xor-two-unknown-index", 2, {"ConditionalOperator": "XOR", "IndexName": "nope"}, None, _value_set("XOR")),
    (
        "xor-two-start-key-outside-schema",
        2,
        {"ConditionalOperator": "XOR", "ExclusiveStartKey": {"zz": {"S": "q"}}},
        None,
        _value_set("XOR"),
    ),
    ("and-two-bad-select", 2, {"ConditionalOperator": "AND", "Select": "BOGUS"}, SELECT, None),
    (
        "xor-no-filter-unused-values",
        None,
        {"ConditionalOperator": "XOR", "ExpressionAttributeValues": {":v": {"S": "x"}}},
        UNUSED_VALUES,
        None,
    ),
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


@pytest.mark.parametrize("operation", ["Query", "Scan"])
@pytest.mark.parametrize("existing", [True, False], ids=["table", "no-table"])
@pytest.mark.parametrize(
    "filter_entries,members,text,end", [row[1:] for row in ROWS], ids=[row[0] for row in ROWS]
)
def test_conditional_operator_order(
    dynamodb_client_no_validation, table, operation, existing, filter_entries, members, text, end
):
    request = {"TableName": table if existing else f"extenddb-test-none-{uuid.uuid4().hex[:12]}"}
    if operation == "Query":
        request["KeyConditions"] = {"pk": _eq("p")}
    if filter_entries is not None:
        request["QueryFilter" if operation == "Query" else "ScanFilter"] = _filter(filter_entries)
    request.update(members)
    call = getattr(dynamodb_client_no_validation, operation.lower())
    with pytest.raises(ClientError) as info:
        call(**request)
    error = info.value.response["Error"]
    assert error["Code"] == "ValidationException", error
    if text is not None:
        assert error["Message"] == text
    else:
        assert error["Message"].endswith(end), error["Message"]


@pytest.mark.parametrize("operation", ["Query", "Scan"])
@pytest.mark.parametrize(
    "members",
    [{"Limit": "x"}, {"ConsistentRead": "x"}],
    ids=["limit-string", "consistent-read-string"],
)
def test_wrong_json_type_comes_first(dynamodb_client_no_validation, table, operation, members):
    request = {"TableName": table, "ConditionalOperator": "XOR", **members}
    if operation == "Query":
        request["KeyConditions"] = {"pk": _eq("p")}
    with pytest.raises(ClientError) as info:
        getattr(dynamodb_client_no_validation, operation.lower())(**request)
    assert info.value.response["Error"]["Code"] == "SerializationException"
