# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A Query with legacy ``KeyConditions`` reads its ``FilterExpression`` values
from the request alone.

The service treats ``:_kc_pk``, ``:_kc_sk``, ``:_kc_sk_lo``, ``:_kc_sk_hi``,
``:_kc_eq0`` and ``:_kc_eq1`` as ordinary placeholders of
``ExpressionAttributeValues``. Every expected answer below was measured on the
service on 2026-12-24 (us-east-1, two sends of each request, the same answer
both times) on a table with the key ``pk`` S / ``sk`` S, a GSI with the two
HASH attributes ``a`` and ``b``, and a GSI with the HASH attribute ``a`` and the
RANGE attributes ``r1`` and ``r2``. The rows with ``_kc_ne`` names, and the two
refused keys, were measured on 2026-12-24 as well.

Dual-target: runs against the service and against extenddb with the same
assertions.

Run:
  EXTENDDB_TEST_ENDPOINT=https://localhost:18443 \\
  EXTENDDB_ADMIN_USER=admin EXTENDDB_ADMIN_PASSWORD=<password> \\
  pytest tests/test_query_kc_placeholder_names.py -v
"""

from __future__ import annotations

import time

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, configured_backend, scoped_table

S = {"AttributeType": "S"}


def _s(value):
    return {"S": value}


def _eq(value):
    return {"ComparisonOperator": "EQ", "AttributeValueList": [_s(value)]}


def _sk(op, *values):
    return {"ComparisonOperator": op, "AttributeValueList": [_s(v) for v in values]}


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(
        dynamodb_client,
        attribute_definitions=[
            {"AttributeName": name, **S} for name in ("pk", "sk", "a", "b", "r1", "r2")
        ],
        key_schema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
        GlobalSecondaryIndexes=[{
            "IndexName": "gsi2",
            "KeySchema": [
                {"AttributeName": "a", "KeyType": "HASH"},
                {"AttributeName": "b", "KeyType": "HASH"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }, {
            "IndexName": "gsi3",
            "KeySchema": [
                {"AttributeName": "a", "KeyType": "HASH"},
                {"AttributeName": "r1", "KeyType": "RANGE"},
                {"AttributeName": "r2", "KeyType": "RANGE"},
            ],
            "Projection": {"ProjectionType": "ALL"},
        }],
    ) as name:
        for sk, foo in (("1", "bob"), ("2", "alice"), ("3", "carol")):
            dynamodb_client.put_item(TableName=name, Item={
                "pk": _s("alice"), "sk": _s(sk), "foo": _s(foo), "a": _s("x"), "b": _s("y"),
                "r1": _s("m"), "r2": _s(sk)})
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            seen = [
                dynamodb_client.query(
                    TableName=name, IndexName="gsi2",
                    KeyConditions={"a": _eq("x"), "b": _eq("y")})["Count"],
                dynamodb_client.query(
                    TableName=name, IndexName="gsi3",
                    KeyConditions={"a": _eq("x")})["Count"],
            ]
            if seen == [3, 3]:
                break
            time.sleep(0.5)
        yield name


PK = {"pk": _eq("alice")}

ROWS = [
    ("pk", {"KeyConditions": PK, "FilterExpression": "foo = :_kc_pk",
            "ExpressionAttributeValues": {":_kc_pk": _s("bob")}}, ["alice/1"]),
    ("pk_plain_name", {"KeyConditions": PK, "FilterExpression": "foo = :f",
                       "ExpressionAttributeValues": {":f": _s("bob")}}, ["alice/1"]),
    ("pk_other_value", {"KeyConditions": PK, "FilterExpression": "foo = :_kc_pk",
                        "ExpressionAttributeValues": {":_kc_pk": _s("carol")}}, ["alice/3"]),
    ("key_condition_expression",
     {"KeyConditionExpression": "pk = :a", "FilterExpression": "foo = :_kc_pk",
      "ExpressionAttributeValues": {":a": _s("alice"), ":_kc_pk": _s("bob")}}, ["alice/1"]),
    ("sk_ge", {"KeyConditions": {**PK, "sk": _sk("GE", "2")}, "FilterExpression": "foo = :_kc_sk",
               "ExpressionAttributeValues": {":_kc_sk": _s("alice")}}, ["alice/2"]),
    ("sk_eq", {"KeyConditions": {**PK, "sk": _sk("EQ", "2")}, "FilterExpression": "foo = :_kc_sk",
               "ExpressionAttributeValues": {":_kc_sk": _s("alice")}}, ["alice/2"]),
    ("sk_begins_with", {"KeyConditions": {**PK, "sk": _sk("BEGINS_WITH", "2")},
                        "FilterExpression": "foo = :_kc_sk",
                        "ExpressionAttributeValues": {":_kc_sk": _s("alice")}}, ["alice/2"]),
    ("sk_between_lo", {"KeyConditions": {**PK, "sk": _sk("BETWEEN", "1", "3")},
                       "FilterExpression": "foo = :_kc_sk_lo",
                       "ExpressionAttributeValues": {":_kc_sk_lo": _s("bob")}}, ["alice/1"]),
    ("sk_between_hi", {"KeyConditions": {**PK, "sk": _sk("BETWEEN", "1", "3")},
                       "FilterExpression": "foo = :_kc_sk_hi",
                       "ExpressionAttributeValues": {":_kc_sk_hi": _s("carol")}}, ["alice/3"]),
    ("sk_between_both", {"KeyConditions": {**PK, "sk": _sk("BETWEEN", "1", "3")},
                         "FilterExpression": "foo = :_kc_sk_lo OR foo = :_kc_sk_hi",
                         "ExpressionAttributeValues": {":_kc_sk_lo": _s("bob"),
                                                       ":_kc_sk_hi": _s("carol")}},
     ["alice/1", "alice/3"]),
    ("two_hash_eq0", {"IndexName": "gsi2", "KeyConditions": {"a": _eq("x"), "b": _eq("y")},
                      "FilterExpression": "foo = :_kc_eq0",
                      "ExpressionAttributeValues": {":_kc_eq0": _s("bob")}}, ["alice/1"]),
    ("two_hash_eq1", {"IndexName": "gsi2", "KeyConditions": {"a": _eq("x"), "b": _eq("y")},
                      "FilterExpression": "foo = :_kc_eq1",
                      "ExpressionAttributeValues": {":_kc_eq1": _s("bob")}}, ["alice/1"]),
]


def _ne(r2, filter_name, value):
    return {"IndexName": "gsi3", "KeyConditions": {"a": _eq("x"), "r1": _eq("m"), "r2": r2},
            "FilterExpression": f"foo = :{filter_name}",
            "ExpressionAttributeValues": {f":{filter_name}": _s(value)}}


ROWS += [
    ("range_ne_first_range", {"IndexName": "gsi3",
                              "KeyConditions": {"a": _eq("x"), "r1": _sk("BEGINS_WITH", "m")},
                              "FilterExpression": "foo = :_kc_ne1__kc_sk",
                              "ExpressionAttributeValues": {":_kc_ne1__kc_sk": _s("bob")}},
     ["alice/1"]),
]


LATER_RANGE_ROWS = [
    ("range_ne_ge", _ne(_sk("GE", "1"), "_kc_ne2__kc_sk", "carol"), ["alice/3"]),
    ("range_ne_begins_with", _ne(_sk("BEGINS_WITH", "3"), "_kc_ne2__kc_sk", "carol"), ["alice/3"]),
    ("range_ne_between_lo", _ne(_sk("BETWEEN", "1", "3"), "_kc_ne2__kc_sk_lo", "alice"), ["alice/2"]),
    ("range_ne_between_hi", _ne(_sk("BETWEEN", "1", "3"), "_kc_ne2__kc_sk_hi", "alice"), ["alice/2"]),
]

FIRST_RANGE_ONLY_MARK = "applies a key condition to the first RANGE attribute"
FIRST_RANGE_ONLY_BACKENDS = ("mongodb", "cassandra")


@pytest.mark.parametrize("request_body,expected", [(r[1], r[2]) for r in ROWS],
                         ids=[r[0] for r in ROWS])
def test_filter_values_come_from_the_request(dynamodb_client, table, request_body, expected):
    response = dynamodb_client.query(TableName=table, **request_body)
    keys = sorted(i["pk"]["S"] + "/" + i["sk"]["S"] for i in response["Items"])
    assert keys == expected
    assert response["Count"] == len(expected)


@pytest.mark.parametrize("name", [":kc.pk", ":kc.ne2_kc.sk"])
def test_a_request_cannot_name_a_desugared_placeholder(dynamodb_client, table, name):
    with pytest.raises(ClientError) as exc_info:
        dynamodb_client.query(
            TableName=table, KeyConditions=PK, FilterExpression="foo = :f",
            ExpressionAttributeValues={name: _s("bob"), ":f": _s("bob")})
    err = exc_info.value.response["Error"]
    assert err["Code"] == "ValidationException"
    assert err["Message"] == (
        f'ExpressionAttributeValues contains invalid key: Syntax error; key: "{name}"')


@pytest.mark.parametrize("request_body,expected", [(r[1], r[2]) for r in LATER_RANGE_ROWS],
                         ids=[r[0] for r in LATER_RANGE_ROWS])
def test_filter_values_come_from_the_request_on_a_later_range_attribute(
        dynamodb_client, table, request_body, expected):
    backend = None if _is_real_dynamodb() else configured_backend()
    if backend in FIRST_RANGE_ONLY_BACKENDS:
        with pytest.raises(ClientError) as exc_info:
            dynamodb_client.query(TableName=table, **request_body)
        assert FIRST_RANGE_ONLY_MARK in exc_info.value.response["Error"]["Message"]
        pytest.skip("this backend applies key conditions to the first RANGE attribute only")
    response = dynamodb_client.query(TableName=table, **request_body)
    keys = sorted(i["pk"]["S"] + "/" + i["sk"]["S"] for i in response["Items"])
    assert keys == expected
    assert response["Count"] == len(expected)
