# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Comparisons of two attributes whose type has no order.

Live (us-east-1, 2026-12-11, each request twice): for two equal stored values
of type BOOL, NULL, L, M, SS, NS or BS, `a <= b`, `a >= b`,
`a BETWEEN b AND b` and `a <> b` match no item in a Scan or Query
FilterExpression or a PartiQL SELECT, and fail a PutItem, UpdateItem or
DeleteItem ConditionExpression and a PartiQL UPDATE or DELETE WHERE with
ConditionalCheckFailedException, while `a = b` matches. Two different values
of one of these types match only `a <> b`. Two equal S, N or B values match
`<=`, `>=` and `BETWEEN`.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from helpers import unique_name, wait_for_active

UNORDERED = {
    "BOOL": {"BOOL": True},
    "NULL": {"NULL": True},
    "L": {"L": [{"S": "1"}]},
    "M": {"M": {"a": {"S": "1"}}},
    "SS": {"SS": ["a", "b"]},
    "NS": {"NS": ["1", "2"]},
    "BS": {"BS": [b"\x01", b"\x02"]},
}
# A second value of each type, different from the one above. NULL has one value.
OTHER = {
    "BOOL": {"BOOL": False},
    "L": {"L": [{"S": "2"}]},
    "M": {"M": {"a": {"S": "2"}}},
    "SS": {"SS": ["a", "c"]},
    "NS": {"NS": ["1", "3"]},
    "BS": {"BS": [b"\x01", b"\x03"]},
}
ORDERED = {"S": {"S": "12"}, "N": {"N": "1"}, "B": {"B": b"\x01"}}
INCLUSIVE = ["{a} <= {b}", "{a} >= {b}", "{a} BETWEEN {b} AND {b}"]
ORDERING = INCLUSIVE + ["{a} < {b}", "{a} > {b}"]
KEY = {"pk": {"S": "p"}, "sk": {"S": "r1"}}


def _attrs(type_code):
    return f"x{type_code.lower()}", f"y{type_code.lower()}"


def _other(type_code):
    return f"z{type_code.lower()}"


def _item():
    item = dict(KEY)
    for code, value in {**UNORDERED, **ORDERED}.items():
        a, b = _attrs(code)
        item[a] = value
        item[b] = value
    for code, value in OTHER.items():
        item[_other(code)] = value
    return item


class TestUnorderedTypeComparisons:
    @pytest.fixture(autouse=True, scope="class")
    def _setup_table(self, dynamodb_client, request):
        name = unique_name("unordered_cmp")
        dynamodb_client.create_table(
            TableName=name,
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
            ],
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        wait_for_active(dynamodb_client, name)
        dynamodb_client.put_item(TableName=name, Item=_item())
        request.cls.table = name
        yield
        dynamodb_client.delete_table(TableName=name)

    def _reads(self, client, expr):
        """Items matched by a Scan filter, a Query filter and a PartiQL SELECT."""
        scan = client.scan(TableName=self.table, ConsistentRead=True, FilterExpression=expr)
        query = client.query(
            TableName=self.table,
            ConsistentRead=True,
            KeyConditionExpression="pk = :pk",
            FilterExpression=expr,
            ExpressionAttributeValues={":pk": {"S": "p"}},
        )
        stmt = f"SELECT pk FROM \"{self.table}\" WHERE pk = 'p' AND {expr}"
        select = client.execute_statement(Statement=stmt)
        return {"Scan": scan["Count"], "Query": query["Count"], "SELECT": len(select["Items"])}

    def _writes(self, client, expr):
        """Whether each conditional write applied. The item is put back after each."""
        where = f"pk = 'p' AND sk = 'r1' AND {expr}"
        writes = {
            "PutItem": lambda: client.put_item(
                TableName=self.table, Item=_item(), ConditionExpression=expr
            ),
            "UpdateItem": lambda: client.update_item(
                TableName=self.table,
                Key=KEY,
                UpdateExpression="SET w = :w",
                ConditionExpression=expr,
                ExpressionAttributeValues={":w": {"N": "1"}},
            ),
            "DeleteItem": lambda: client.delete_item(
                TableName=self.table, Key=KEY, ConditionExpression=expr
            ),
            "UPDATE": lambda: client.execute_statement(
                Statement=f'UPDATE "{self.table}" SET w = 1 WHERE {where}'
            ),
            "DELETE": lambda: client.execute_statement(
                Statement=f'DELETE FROM "{self.table}" WHERE {where}'
            ),
        }
        applied = {}
        for name, write in writes.items():
            try:
                write()
                applied[name] = True
            except ClientError as exc:
                assert exc.response["Error"]["Code"] == "ConditionalCheckFailedException", name
                applied[name] = False
            client.put_item(TableName=self.table, Item=_item())
        return applied

    def _assert_matches(self, client, expr, matched):
        count = 1 if matched else 0
        assert self._reads(client, expr) == {"Scan": count, "Query": count, "SELECT": count}
        assert self._writes(client, expr) == {
            "PutItem": matched,
            "UpdateItem": matched,
            "DeleteItem": matched,
            "UPDATE": matched,
            "DELETE": matched,
        }

    @pytest.mark.parametrize("code", sorted(UNORDERED))
    @pytest.mark.parametrize("form", INCLUSIVE + ["{a} <> {b}"])
    def test_equal_unordered_values_match_no_inclusive_ordering_or_inequality(
        self, dynamodb_client, code, form
    ):
        a, b = _attrs(code)
        self._assert_matches(dynamodb_client, form.format(a=a, b=b), False)

    @pytest.mark.parametrize("code", sorted(UNORDERED))
    def test_equality_of_equal_unordered_values_matches(self, dynamodb_client, code):
        a, b = _attrs(code)
        self._assert_matches(dynamodb_client, f"{a} = {b}", True)

    @pytest.mark.parametrize("code", sorted(OTHER))
    def test_different_unordered_values_match_only_inequality(self, dynamodb_client, code):
        a, _ = _attrs(code)
        b = _other(code)
        counts = {
            form: self._reads(dynamodb_client, form.format(a=a, b=b))["Scan"]
            for form in ORDERING + ["{a} = {b}", "{a} <> {b}"]
        }
        assert counts == {**{form: 0 for form in ORDERING}, "{a} = {b}": 0, "{a} <> {b}": 1}

    @pytest.mark.parametrize("code", sorted(ORDERED))
    @pytest.mark.parametrize("form", INCLUSIVE)
    def test_inclusive_ordering_of_equal_ordered_values_matches(self, dynamodb_client, code, form):
        a, b = _attrs(code)
        self._assert_matches(dynamodb_client, form.format(a=a, b=b), True)
