# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Query clauses beyond the key schema, on a schema of one HASH and at most one RANGE attribute.

Every row below is one measured on the service in us-east-1 on 2026-12-14, two
sends each with the same answer. Table ``a`` has HASH ``pk`` (S) and RANGE ``sk``
(N) and an index ``gsi`` with HASH ``h`` (S) and RANGE ``a`` (S), projection
ALL. Table ``b`` has HASH ``pk`` (S) alone and a KEYS_ONLY index ``gsi`` with
HASH ``g`` (S) alone.

- More clauses than key attributes answer the count message, whatever the
  clauses name, their operators or their value types, except two clauses on one
  attribute, which answer one condition per key on every key schema. It comes ahead of the
  HASH wording and a wrong-typed HASH value, and after an unused value, a
  ``FilterExpression`` syntax fault and the Select checks.
- Within the count, a clause on an attribute outside the key schema answers
  ``Query condition missed key schema element`` naming the RANGE attribute,
  whatever the value's type. A wrong-typed value in the HASH clause answers
  first. A bad ``ExclusiveStartKey`` and an over-size key value answer after it.
- Legacy ``KeyConditions`` follows the same two rules. Both answer after the
  Select checks (``ALL_PROJECTED_ATTRIBUTES`` without an index,
  ``SPECIFIC_ATTRIBUTES`` without a projection).
- Index ``multi`` of table ``a`` has HASH ``m1`` and RANGE ``m2``, ``m3``. More
  than three clauses answer the count there too, whatever the operators.
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError

from helpers import unique_name, wait_for_active, wait_for_deleted


def _count(n: int, k: int) -> str:
    return (
        f"The number of query conditions ({n}) exceeds the number of key attributes "
        f"defined in the schema ({k})"
    )


def _missed(attribute: str) -> str:
    return f"Query condition missed key schema element: {attribute}"


ONE_PER_KEY = (
    "Invalid KeyConditionExpression: "
    "KeyConditionExpressions must only contain one condition per key"
)
TYPE_MISMATCH = (
    "One or more parameter values were invalid: Condition parameter type does not match "
    "schema type"
)
NOT_SUPPORTED = "Query key condition not supported"
SELECT_NEEDS_INDEX = (
    "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only when "
    "Querying using an IndexName"
)
SELECT_NEEDS_PROJECTION = (
    "1 validation error detected: Must specify the AttributesToGet or ProjectionExpression "
    "when choosing to get SPECIFIC_ATTRIBUTES"
)
UNUSED_VALUE = "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}"

S = {"S": "p1"}
N = {"N": "4"}


def _attr(name: str, kind: str = "S") -> dict:
    return {"AttributeName": name, "AttributeType": kind}


def _key(name: str, key_type: str) -> dict:
    return {"AttributeName": name, "KeyType": key_type}


def _drop(client, name: str) -> None:
    try:
        client.delete_table(TableName=name)
    except client.exceptions.ResourceNotFoundException:
        return
    wait_for_deleted(client, name)


@pytest.fixture(scope="module")
def table_a(dynamodb_client):
    name = unique_name("qnk-a")
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[
            _attr("pk"),
            _attr("sk", "N"),
            _attr("h"),
            _attr("a"),
            _attr("m1"),
            _attr("m2"),
            _attr("m3"),
        ],
        KeySchema=[_key("pk", "HASH"), _key("sk", "RANGE")],
        BillingMode="PAY_PER_REQUEST",
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi",
                "KeySchema": [_key("h", "HASH"), _key("a", "RANGE")],
                "Projection": {"ProjectionType": "ALL"},
            },
            {
                "IndexName": "multi",
                "KeySchema": [_key("m1", "HASH"), _key("m2", "RANGE"), _key("m3", "RANGE")],
                "Projection": {"ProjectionType": "ALL"},
            },
        ],
    )
    try:
        wait_for_active(dynamodb_client, name)
        for sk, a, zz in ((4, "x", "9"), (5, "p1", "4")):
            dynamodb_client.put_item(
                TableName=name,
                Item={
                    "pk": S,
                    "sk": {"N": str(sk)},
                    "h": {"S": "o1"},
                    "a": {"S": a},
                    "zz": {"N": zz},
                },
            )
        yield name
    finally:
        _drop(dynamodb_client, name)


@pytest.fixture(scope="module")
def table_b(dynamodb_client):
    name = unique_name("qnk-b")
    dynamodb_client.create_table(
        TableName=name,
        AttributeDefinitions=[_attr("pk"), _attr("g")],
        KeySchema=[_key("pk", "HASH")],
        BillingMode="PAY_PER_REQUEST",
        GlobalSecondaryIndexes=[
            {
                "IndexName": "gsi",
                "KeySchema": [_key("g", "HASH")],
                "Projection": {"ProjectionType": "KEYS_ONLY"},
            }
        ],
    )
    try:
        wait_for_active(dynamodb_client, name)
        dynamodb_client.put_item(TableName=name, Item={"pk": S, "g": {"S": "v1"}, "zz": {"S": "x"}})
        yield name
    finally:
        _drop(dynamodb_client, name)


def _refused(client, message: str, **request) -> None:
    with pytest.raises(ClientError) as exc_info:
        client.query(**request)
    err = exc_info.value.response
    assert err["Error"]["Code"] == "ValidationException", err["Error"]["Message"]
    assert err["ResponseMetadata"]["HTTPStatusCode"] == 400
    assert err["Error"]["Message"] == message


def _expression(table, expression, values, **extra):
    return {
        "TableName": table,
        "KeyConditionExpression": expression,
        "ExpressionAttributeValues": values,
        **extra,
    }


P = {":p": S}
PN = {":p": S, ":v": N}
PS = {":p": S, ":v": {"S": "x"}}


class TestTableWithRange:
    """Table ``a``: HASH ``pk`` and RANGE ``sk``, two key attributes."""

    @pytest.mark.parametrize(
        "expression, values",
        [
            ("pk = :p AND zz = :v", PN),
            ("pk = :p AND zz = :v", PS),
            ("zz = :v AND pk = :p", PN),
            ("pk = :p AND #n = :v", PN),
            ("pk = :p AND zz > :v", PN),
            ("pk = :p AND begins_with(zz, :v)", PS),
            ("pk = :p AND zz BETWEEN :v AND :w", {**PN, ":w": {"N": "9"}}),
        ],
    )
    def test_a_non_key_clause_names_the_range_attribute(
        self, dynamodb_client, table_a, expression, values
    ):
        extra = {"ExpressionAttributeNames": {"#n": "zz"}} if "#n" in expression else {}
        _refused(
            dynamodb_client,
            _missed("sk"),
            **_expression(table_a, expression, values, **extra),
        )

    def test_a_wrong_typed_hash_value_answers_first(self, dynamodb_client, table_a):
        _refused(
            dynamodb_client,
            TYPE_MISMATCH,
            **_expression(
                table_a, "pk = :p AND zz = :v", {":p": {"N": "1"}, ":v": N}
            ),
        )

    def test_a_non_equality_on_the_hash_attribute_is_not_supported(self, dynamodb_client, table_a):
        _refused(
            dynamodb_client,
            NOT_SUPPORTED,
            **_expression(table_a, "pk > :p AND zz = :v", PN),
        )

    def test_no_hash_clause_names_the_hash_attribute(self, dynamodb_client, table_a):
        _refused(
            dynamodb_client,
            _missed("pk"),
            **_expression(table_a, "zz = :v AND sk = :s", {":v": N, ":s": N}),
        )

    @pytest.mark.parametrize(
        "expression",
        [
            "pk = :p AND sk = :s AND zz = :v",
            "pk = :p AND sk > :s AND zz > :v",
            "pk > :p AND sk > :s AND zz > :v",
            "zz = :p AND sk = :s AND yy = :v",
        ],
    )
    def test_three_clauses_answer_the_count(self, dynamodb_client, table_a, expression):
        values = {":p": S, ":s": N, ":v": N}
        values = {k: v for k, v in values.items() if k in expression}
        _refused(dynamodb_client, _count(3, 2), **_expression(table_a, expression, values))

    def test_the_value_checks_that_come_first(self, dynamodb_client, table_a):
        base = "pk = :p AND zz = :v"
        _refused(
            dynamodb_client,
            UNUSED_VALUE,
            **_expression(table_a, base, {**PN, ":u": N}),
        )
        _refused(
            dynamodb_client,
            'Invalid FilterExpression: Syntax error; token: "<EOF>", near: "("',
            **_expression(table_a, base, PN, FilterExpression="("),
        )
        _refused(
            dynamodb_client,
            "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only when "
            "Querying using an IndexName",
            **_expression(table_a, base, PN, Select="ALL_PROJECTED_ATTRIBUTES"),
        )

    def test_the_key_checks_that_come_after(self, dynamodb_client, table_a):
        base = "pk = :p AND zz = :v"
        _refused(
            dynamodb_client,
            _missed("sk"),
            **_expression(table_a, base, PN, ExclusiveStartKey={"pk": S}),
        )
        _refused(
            dynamodb_client,
            _missed("sk"),
            **_expression(table_a, base, {":p": {"S": "a" * 2049}, ":v": N}),
        )

    def test_a_legal_key_condition_still_reads(self, dynamodb_client, table_a):
        out = dynamodb_client.query(
            **_expression(table_a, "pk = :p AND sk = :s", {":p": S, ":s": N})
        )
        assert out["Count"] == 1


class TestIndexWithRange:
    """Index ``gsi`` of table ``a``: HASH ``h`` and RANGE ``a``."""

    @pytest.mark.parametrize(
        "expression, value",
        [
            ("h = :h AND pk = :v", S),
            ("h = :h AND pk = :v", N),
            ("h = :h AND sk = :v", N),
            ("h = :h AND sk = :v", {"S": "x"}),
            ("h = :h AND zz > :v", N),
        ],
    )
    def test_a_clause_on_a_table_key_or_other_attribute_names_the_range_attribute(
        self, dynamodb_client, table_a, expression, value
    ):
        _refused(
            dynamodb_client,
            _missed("a"),
            **_expression(
                table_a, expression, {":h": {"S": "o1"}, ":v": value}, IndexName="gsi"
            ),
        )

    def test_three_clauses_answer_the_count(self, dynamodb_client, table_a):
        _refused(
            dynamodb_client,
            _count(3, 2),
            **_expression(
                table_a,
                "h = :h AND a = :x AND zz = :v",
                {":h": {"S": "o1"}, ":x": {"S": "x"}, ":v": N},
                IndexName="gsi",
            ),
        )

    def test_a_wrong_typed_hash_value_answers_first(self, dynamodb_client, table_a):
        _refused(
            dynamodb_client,
            TYPE_MISMATCH,
            **_expression(
                table_a,
                "h = :h AND zz = :v",
                {":h": N, ":v": S},
                IndexName="gsi",
            ),
        )


class TestHashOnlyTable:
    """Table ``b``, and its index on ``g`` alone: one key attribute."""

    @pytest.mark.parametrize(
        "expression, values",
        [
            ("pk = :p AND zz = :v", PS),
            ("pk = :p AND zz = :v", PN),
            ("pk = :p AND begins_with(zz, :v)", PS),
            ("pk > :p AND zz = :v", PS),
            ("zz = :v AND yy = :w", {":v": {"S": "x"}, ":w": {"S": "x"}}),
        ],
    )
    def test_a_second_clause_answers_the_count(self, dynamodb_client, table_b, expression, values):
        _refused(dynamodb_client, _count(2, 1), **_expression(table_b, expression, values))

    @pytest.mark.parametrize(
        "expression",
        ["pk = :p AND zz = :v AND zz = :w", "pk = :p AND pk = :q"],
    )
    def test_two_clauses_on_one_attribute_answer_one_per_key(
        self, dynamodb_client, table_b, expression
    ):
        values = {
            ":p": {"S": "a"},
            ":q": {"S": "b"},
            ":v": {"S": "c"},
            ":w": {"S": "d"},
        }
        used = {k: v for k, v in values.items() if k in expression}
        _refused(dynamodb_client, ONE_PER_KEY, **_expression(table_b, expression, used))

    def test_a_wrong_typed_hash_value_does_not_answer_first(self, dynamodb_client, table_b):
        _refused(
            dynamodb_client,
            _count(2, 1),
            **_expression(
                table_b, "pk = :p AND zz = :v", {":p": {"N": "1"}, ":v": {"S": "x"}}
            ),
        )

    @pytest.mark.parametrize(
        "expression, clauses",
        [
            ("pk = :p AND zz = :v AND yy = :w", 3),
            ("pk = :p AND zz > :v AND yy > :w", 3),
            ("pk > :p AND zz > :v AND yy > :w", 3),
            ("pk = :p AND zz = :v AND yy = :w AND xx = :w", 4),
        ],
    )
    def test_three_clauses_or_more_answer_the_count(
        self, dynamodb_client, table_b, expression, clauses
    ):
        values = {":p": S, ":v": {"S": "x"}, ":w": {"S": "x"}}
        _refused(
            dynamodb_client,
            _count(clauses, 1),
            **_expression(table_b, expression, values),
        )

    def test_the_index_on_one_attribute_answers_the_count(self, dynamodb_client, table_b):
        values = {":g": {"S": "v1"}, ":v": S}
        _refused(
            dynamodb_client,
            _count(2, 1),
            **_expression(table_b, "g = :g AND pk = :v", values, IndexName="gsi"),
        )

    def test_the_count_answers_ahead_of_the_projection_check(self, dynamodb_client, table_b):
        values = {":g": {"S": "v1"}, ":v": {"S": "x"}}
        _refused(
            dynamodb_client,
            _count(2, 1),
            **_expression(
                table_b, "g = :g AND zz = :v", values, IndexName="gsi", Select="ALL_ATTRIBUTES"
            ),
        )

    def test_the_select_checks_answer_ahead_of_the_count(self, dynamodb_client, table_a, table_b):
        select = {"Select": "ALL_PROJECTED_ATTRIBUTES"}
        _refused(
            dynamodb_client,
            SELECT_NEEDS_INDEX,
            **_expression(table_b, "pk = :p AND zz = :v", PS, **select),
        )
        _refused(
            dynamodb_client,
            SELECT_NEEDS_INDEX,
            **_expression(
                table_a,
                "pk = :p AND sk = :s AND zz = :v",
                {":p": S, ":s": N, ":v": N},
                **select,
            ),
        )

    def test_a_filter_fault_answers_ahead_of_the_count(self, dynamodb_client, table_b):
        _refused(
            dynamodb_client,
            'Invalid FilterExpression: Syntax error; token: "<EOF>", near: "("',
            **_expression(table_b, "pk = :p AND zz = :v", PS, FilterExpression="("),
        )

    def test_the_count_answers_ahead_of_a_projection_fault(self, dynamodb_client, table_b):
        _refused(
            dynamodb_client,
            _count(2, 1),
            **_expression(table_b, "pk = :p AND zz = :v", PS, ProjectionExpression="pk.x"),
        )

    def test_an_unused_value_answers_ahead_of_the_count(self, dynamodb_client, table_b):
        _refused(
            dynamodb_client,
            UNUSED_VALUE,
            **_expression(table_b, "pk = :p AND zz = :v", {**PS, ":u": N}),
        )


def _eq(value: dict) -> dict:
    return {"ComparisonOperator": "EQ", "AttributeValueList": [value]}


class TestLegacyKeyConditions:
    @pytest.mark.parametrize(
        "conditions",
        [
            {"pk": _eq(S), "zz": _eq(S)},
            {"zz": _eq(S), "yy": _eq(S)},
            {"pk": _eq(S), "zz": _eq(S), "yy": _eq(S)},
            {"pk": {"ComparisonOperator": "GT", "AttributeValueList": [S]}, "zz": _eq(S)},
            {"pk": _eq(N), "zz": _eq(S)},
        ],
    )
    def test_hash_only_table_answers_the_count(self, dynamodb_client, table_b, conditions):
        _refused(
            dynamodb_client,
            _count(len(conditions), 1),
            TableName=table_b,
            KeyConditions=conditions,
        )

    @pytest.mark.parametrize(
        "conditions, message",
        [
            ({"pk": _eq(S), "zz": _eq(S)}, _missed("sk")),
            ({"pk": _eq(S), "zz": _eq(N)}, _missed("sk")),
            ({"zz": _eq(S), "sk": _eq(N)}, _missed("pk")),
            ({"pk": _eq(S), "sk": _eq(N), "zz": _eq(S)}, _count(3, 2)),
            ({"pk": _eq(S), "zz": _eq(S), "yy": _eq(S)}, _count(3, 2)),
        ],
    )
    def test_table_with_range(self, dynamodb_client, table_a, conditions, message):
        _refused(dynamodb_client, message, TableName=table_a, KeyConditions=conditions)

    def test_hash_only_index_answers_the_count(self, dynamodb_client, table_b):
        _refused(
            dynamodb_client,
            _count(2, 1),
            TableName=table_b,
            IndexName="gsi",
            KeyConditions={"g": _eq(S), "pk": _eq(S)},
        )

    def test_the_select_checks_answer_ahead_of_the_refusals(
        self, dynamodb_client, table_a, table_b
    ):
        select = {"Select": "ALL_PROJECTED_ATTRIBUTES"}
        _refused(
            dynamodb_client,
            SELECT_NEEDS_INDEX,
            TableName=table_a,
            KeyConditions={"pk": _eq(S), "zz": _eq(S)},
            **select,
        )
        _refused(
            dynamodb_client,
            SELECT_NEEDS_INDEX,
            TableName=table_b,
            KeyConditions={"pk": _eq(S), "zz": _eq(S)},
            **select,
        )
        _refused(
            dynamodb_client,
            _missed("sk"),
            TableName=table_a,
            KeyConditions={"pk": _eq(S), "zz": _eq(S)},
            Select="COUNT",
        )

    @pytest.mark.parametrize(
        "conditions, message",
        [
            ({"h": _eq({"S": "o1"}), "sk": _eq({"S": "x"})}, _missed("a")),
            (
                {"h": _eq({"S": "o1"}), "a": _eq({"S": "x"}), "zz": _eq({"S": "x"})},
                _count(3, 2),
            ),
        ],
    )
    def test_index_with_range(self, dynamodb_client, table_a, conditions, message):
        _refused(
            dynamodb_client,
            message,
            TableName=table_a,
            IndexName="gsi",
            KeyConditions=conditions,
        )


class TestMultiAttributeIndex:
    """Index ``multi`` of table ``a``: HASH ``m1``, RANGE ``m2`` and ``m3``."""

    VALUES = {":h": {"S": "h"}, ":x": {"S": "x"}, ":y": {"S": "y"}, ":w": {"S": "w"}}

    @pytest.mark.parametrize(
        "expression",
        [
            "m1 = :h AND m2 = :x AND m3 = :y AND zz = :w",
            "m1 = :h AND m2 > :x AND m3 > :y AND zz > :w",
        ],
    )
    def test_four_clauses_answer_the_count(self, dynamodb_client, table_a, expression):
        _refused(
            dynamodb_client,
            _count(4, 3),
            **_expression(table_a, expression, self.VALUES, IndexName="multi"),
        )

    def test_the_select_checks_answer_ahead_of_the_count(self, dynamodb_client, table_a):
        _refused(
            dynamodb_client,
            SELECT_NEEDS_PROJECTION,
            **_expression(
                table_a,
                "m1 = :h AND m2 = :x AND m3 = :y AND zz = :w",
                self.VALUES,
                IndexName="multi",
                Select="SPECIFIC_ATTRIBUTES",
            ),
        )

    def test_legacy_four_entries_answer_the_count(self, dynamodb_client, table_a):
        conditions = {name: _eq(S) for name in ("m1", "m2", "m3", "zz")}
        _refused(
            dynamodb_client,
            _count(4, 3),
            TableName=table_a,
            IndexName="multi",
            KeyConditions=conditions,
        )
        _refused(
            dynamodb_client,
            SELECT_NEEDS_PROJECTION,
            TableName=table_a,
            IndexName="multi",
            Select="SPECIFIC_ATTRIBUTES",
            KeyConditions=conditions,
        )
