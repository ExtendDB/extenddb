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

The service sizes an `Expected` map as it sizes an item, the bytes of every
attribute name plus the size of every value, and refuses a PutItem, UpdateItem
or DeleteItem whose map exceeds 409,600 bytes with ValidationException, after
the table lookup and the key checks (measured 2026-12-11, us-east-1, twice
each). A map of exactly 409,600 bytes is evaluated.

Dual-target against Amazon DynamoDB and extenddb.
"""

from __future__ import annotations

import itertools
import string

import pytest
from botocore.exceptions import ClientError

from conftest import scoped_table

ENTRIES = 130_000
ITEM_LIMIT = 409_600
TOO_LARGE = "Item size has exceeded the maximum allowed size"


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


def _expected_of_size(total: int) -> dict:
    """`Expected` entries whose names and values total `total` bytes: `v` with
    a 100-byte string, `w` with a 30-digit number (16 bytes, its text is 30),
    and `{"Exists": False}` on the other names. Joined with OR, the map holds
    on an item without those names."""
    entries = {
        "v": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "y" * 100}]},
        "w": {"Value": {"N": "1" * 30}},
    }
    rest = total - (2 + 100 + 16)
    count = rest // 8 - 1
    for i in range(count):
        entries[f"n{i:07d}"] = {"Exists": False}
    entries["r" * (rest - count * 8)] = {"Exists": False}
    return entries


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


@pytest.fixture(scope="class")
def size_table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def _write(client, op: str, table: str, key: str, total: int) -> None:
    expected = _expected_of_size(total)
    if op == "update":
        client.update_item(
            TableName=table,
            Key={"pk": {"S": key}},
            AttributeUpdates={"b": {"Value": {"S": "q"}, "Action": "PUT"}},
            Expected=expected,
            ConditionalOperator="OR",
        )
    elif op == "delete":
        client.delete_item(
            TableName=table, Key={"pk": {"S": key}}, Expected=expected, ConditionalOperator="OR"
        )
    else:
        client.put_item(
            TableName=table,
            Item={"pk": {"S": key}, "b": {"S": "q"}},
            Expected=expected,
            ConditionalOperator="OR",
        )


class TestExpectedSizeLimit:
    @pytest.mark.parametrize("op", ["update", "delete", "put"])
    def test_expected_at_the_item_limit_is_evaluated(self, dynamodb_client, size_table, op):
        key = f"{op}-at"
        dynamodb_client.put_item(TableName=size_table, Item={"pk": {"S": key}})
        _write(dynamodb_client, op, size_table, key, ITEM_LIMIT)
        item = dynamodb_client.get_item(TableName=size_table, Key={"pk": {"S": key}}).get("Item")
        assert item is None if op == "delete" else item["b"] == {"S": "q"}

    @pytest.mark.parametrize("op", ["update", "delete", "put"])
    def test_expected_over_the_item_limit_is_refused(self, dynamodb_client, size_table, op):
        key = f"{op}-over"
        dynamodb_client.put_item(TableName=size_table, Item={"pk": {"S": key}})
        with pytest.raises(ClientError) as err:
            _write(dynamodb_client, op, size_table, key, ITEM_LIMIT + 1)
        assert err.value.response["Error"]["Code"] == "ValidationException"
        assert err.value.response["Error"]["Message"] == TOO_LARGE
        item = dynamodb_client.get_item(TableName=size_table, Key={"pk": {"S": key}})["Item"]
        assert item == {"pk": {"S": key}}

    def test_the_key_check_comes_first(self, dynamodb_client, size_table):
        with pytest.raises(ClientError) as err:
            dynamodb_client.delete_item(
                TableName=size_table,
                Key={"pk": {"N": "1"}},
                Expected=_expected_of_size(ITEM_LIMIT + 1),
                ConditionalOperator="OR",
            )
        assert err.value.response["Error"]["Message"] == (
            "The provided key element does not match the schema"
        )

    def test_the_table_lookup_comes_first(self, dynamodb_client, size_table):
        with pytest.raises(ClientError) as err:
            _write(dynamodb_client, "update", f"{size_table}-missing", "p", ITEM_LIMIT + 1)
        assert err.value.response["Error"]["Code"] == "ResourceNotFoundException"
