# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Legacy condition maps of 130,000 entries, and a ConditionExpression of 100
terms, are answered.

Amazon DynamoDB answers an `Expected` map of 130,000 entries of three
character names (390,000 bytes of names, under the 409,600 bytes it allows
for the map) and a `ScanFilter` or `QueryFilter` map of 130,000 entries
(measured 2026-12-10, us-east-1, twice each). A condition built one level per
entry overflowed the request thread's stack at 100,000 entries and aborted
the server, so each test also reads the item back afterwards.

The service also answers an UpdateItem whose ConditionExpression joins 100
comparisons with AND or with OR (199 operators, under its limit of 300;
measured 2026-12-10, us-east-1, twice each). A conditional write on MongoDB
compiled such a chain to a filter nested once per term, which MongoDB refuses
past 100 levels, and answered 500.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import itertools
import string

import pytest

from conftest import scoped_table

ENTRIES = 130_000


def _names(count: int) -> list[str]:
    alphabet = string.ascii_letters + string.digits
    return ["".join(t) for t in itertools.islice(itertools.product(alphabet, repeat=3), count)]


def _filter(count: int) -> dict:
    """`aNNNNNN EQ "x"` for `count` names, except `a000000 EQ "v"`, which the
    item holds."""
    conditions = {
        f"a{i:06d}": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}
        for i in range(count)
    }
    conditions["a000000"] = {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "v"}]}
    return conditions


@pytest.fixture(scope="class")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        dynamodb_client.put_item(TableName=name, Item={"pk": {"S": "p"}, "a000000": {"S": "v"}})
        yield name


class TestLegacyConditionManyEntries:
    def test_expected_or_applies_the_update(self, dynamodb_client, table):
        dynamodb_client.update_item(
            TableName=table,
            Key={"pk": {"S": "p"}},
            AttributeUpdates={"b": {"Value": {"S": "q"}, "Action": "PUT"}},
            Expected={n: {"Exists": False} for n in _names(ENTRIES)},
            ConditionalOperator="OR",
        )
        item = dynamodb_client.get_item(TableName=table, Key={"pk": {"S": "p"}})["Item"]
        assert item["b"] == {"S": "q"}

    def test_expected_and_on_a_missing_item_deletes_nothing(self, dynamodb_client, table):
        response = dynamodb_client.delete_item(
            TableName=table,
            Key={"pk": {"S": "absent"}},
            Expected={n: {"Exists": False} for n in _names(ENTRIES)},
            ConditionalOperator="AND",
            ReturnValues="ALL_OLD",
        )
        assert "Attributes" not in response
        assert "Item" in dynamodb_client.get_item(TableName=table, Key={"pk": {"S": "p"}})

    def test_scan_filter_or_returns_the_item(self, dynamodb_client, table):
        response = dynamodb_client.scan(
            TableName=table, ScanFilter=_filter(ENTRIES), ConditionalOperator="OR"
        )
        assert (response["Count"], response["ScannedCount"]) == (1, 1)
        assert response["Items"][0]["pk"] == {"S": "p"}

    def test_query_filter_or_returns_the_item(self, dynamodb_client, table):
        response = dynamodb_client.query(
            TableName=table,
            KeyConditions={"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "p"}]}},
            QueryFilter=_filter(ENTRIES),
            ConditionalOperator="OR",
        )
        assert (response["Count"], response["ScannedCount"]) == (1, 1)
        assert response["Items"][0]["pk"] == {"S": "p"}

    @pytest.mark.parametrize("joiner", ["AND", "OR"])
    def test_condition_expression_of_100_terms_applies_the_update(
        self, dynamodb_client, table, joiner
    ):
        # AND: every term holds. OR: the first term holds, the other 99 do not.
        other = ":v" if joiner == "AND" else ":x"
        terms = ["a000000 = :v"] + [f"a000000 = {other}"] * 99
        dynamodb_client.update_item(
            TableName=table,
            Key={"pk": {"S": "p"}},
            UpdateExpression="SET c = :c",
            ConditionExpression=f" {joiner} ".join(terms),
            ExpressionAttributeValues={":v": {"S": "v"}, other: {"S": "x"}, ":c": {"S": joiner}}
            if joiner == "OR"
            else {":v": {"S": "v"}, ":c": {"S": joiner}},
        )
        item = dynamodb_client.get_item(TableName=table, Key={"pk": {"S": "p"}})["Item"]
        assert item["c"] == {"S": joiner}
