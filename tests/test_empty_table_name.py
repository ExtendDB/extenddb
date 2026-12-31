# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""An empty table name in TransactWriteItems, BatchGetItem and BatchWriteItem.

DynamoDB refuses an empty name with the lower bound of the TableName member,
at the member as the request names it: `TransactItems.<n>.member.<Op>.TableName`
with n counted from 0, and `RequestItems.` followed by the empty key. The
fault comes ahead of a missing table, a name of 2 characters, a name outside
the pattern, a table ARN of a bad length, an action with no operation, an
unknown ReturnConsumedCapacity and a projection fault, and is listed with a
name over 1024 characters and, in BatchGetItem, each empty AttributesToGet. Measured in us-east-1 on 2026-12-24, each request
sent twice with the same answer, except that BatchGetItem and BatchWriteItem
listed an empty key and a key over 1024 characters in either order, so the
batch tests compare the clauses in any order. The members of one action come
in the order ConditionCheck, Delete, Put, Update, and one message lists at
most 10 clauses. In the batch operations a value the handler's typed read
refuses comes first, as SerializationException; that set differs from the
service's (see crates/engine/src/serialization_fault.rs).
"""

from __future__ import annotations

import pytest

from conftest import refused, scoped_table
from raw_signed_request import client_post

AT_LEAST_ONE = "Member must have length greater than or equal to 1"
AT_MOST_1024 = "Member must have length less than or equal to 1024"
LONG = "a" * 1025
KEY = {"pk": {"S": "a"}}


def clauses(*faults: tuple[str, str]) -> str:
    parts = [f"Value at '{at}' failed to satisfy constraint: {c}" for at, c in faults]
    head = "1 validation error detected" if len(parts) == 1 else f"{len(parts)} validation errors detected"
    return f"{head}: " + "; ".join(parts)


def unordered(message: str) -> tuple[str, list[str]]:
    """The head and the sorted clauses of a message, for the batch rows whose
    clause order the service varies."""
    head, _, rest = message.partition(": ")
    return head, sorted(rest.split("; "))


def put(table: str, pk: str = "a") -> dict:
    return {"Put": {"TableName": table, "Item": {"pk": {"S": pk}}}}


def empty_at(n: int, op: str = "Put") -> tuple[str, str]:
    return (f"TransactItems.{n}.member.{op}.TableName", AT_LEAST_ONE)


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def transact_rows(table: str) -> list[tuple[str, list, str]]:
    return [
        ("alone", [put("")], clauses(empty_at(0))),
        ("after_a_table", [put(table), put("", "b")], clauses(empty_at(1))),
        (
            "condition_check",
            [{"ConditionCheck": {"TableName": "", "Key": KEY, "ConditionExpression": "attribute_exists(pk)"}}],
            clauses(empty_at(0, "ConditionCheck")),
        ),
        ("delete", [{"Delete": {"TableName": "", "Key": KEY}}], clauses(empty_at(0, "Delete"))),
        (
            "update",
            [{"Update": {"TableName": "", "Key": KEY, "UpdateExpression": "SET x = :v",
                         "ExpressionAttributeValues": {":v": {"S": "1"}}}}],
            clauses(empty_at(0, "Update")),
        ),
        ("two_empty", [put(""), put("", "b")], clauses(empty_at(0), empty_at(1))),
        ("before_short", [put(""), put("ab")], clauses(empty_at(0))),
        ("after_short", [put("ab"), put("")], clauses(empty_at(1))),
        ("before_pattern", [put(""), put("bad name!")], clauses(empty_at(0))),
        ("after_pattern", [put("bad name!"), put("")], clauses(empty_at(1))),
        (
            "with_long",
            [put(""), put(LONG)],
            clauses(empty_at(0), ("TransactItems.1.member.Put.TableName", AT_MOST_1024)),
        ),
        (
            "after_long",
            [put(LONG), put("")],
            clauses(("TransactItems.0.member.Put.TableName", AT_MOST_1024), empty_at(1)),
        ),
        ("before_no_operation", [put(""), {}], clauses(empty_at(0))),
        ("after_no_operation", [{}, put("")], clauses(empty_at(1))),
        ("before_missing_table", [put(""), put(table + "-absent")], clauses(empty_at(0))),
        ("item_without_key", [{"Put": {"TableName": "", "Item": {"x": {"S": "1"}}}}], clauses(empty_at(0))),
        (
            "put_and_delete",
            [{"Put": {"TableName": "", "Item": KEY}, "Delete": {"TableName": "", "Key": KEY}}],
            clauses(empty_at(0, "Delete"), empty_at(0)),
        ),
        (
            "all_four_members",
            [{"Update": {"TableName": "", "Key": KEY, "UpdateExpression": "SET x = :v",
                         "ExpressionAttributeValues": {":v": {"S": "1"}}},
              "Put": {"TableName": "", "Item": KEY},
              "Delete": {"TableName": "", "Key": KEY},
              "ConditionCheck": {"TableName": "", "Key": KEY, "ConditionExpression": "attribute_exists(pk)"}}],
            clauses(empty_at(0, "ConditionCheck"), empty_at(0, "Delete"), empty_at(0), empty_at(0, "Update")),
        ),
        (
            "eleven_empty_names_list_ten",
            [put("", str(n)) for n in range(11)],
            clauses(*[empty_at(n) for n in range(10)]),
        ),
        (
            "two_members",
            [{"Put": {"TableName": "", "Item": KEY},
              "ConditionCheck": {"TableName": "", "Key": KEY, "ConditionExpression": "attribute_exists(pk)"}}],
            clauses(empty_at(0, "ConditionCheck"), empty_at(0)),
        ),
    ]


@pytest.mark.parametrize("row", range(len(transact_rows("t"))), ids=[r[0] for r in transact_rows("t")])
def test_transact_write_items_refuses_an_empty_table_name(dynamodb_client_no_validation, table, row):
    _, items, want = transact_rows(table)[row]
    client = dynamodb_client_no_validation
    assert refused(lambda: client.transact_write_items(TransactItems=items)) == want


def test_transact_write_items_empty_name_comes_ahead_of_an_unknown_enum(dynamodb_client_no_validation):
    client = dynamodb_client_no_validation
    message = refused(lambda: client.transact_write_items(
        TransactItems=[put("")], ReturnConsumedCapacity="BAD"))
    assert message == clauses(empty_at(0))


def batch_rows(table: str, entry) -> list[tuple[str, dict, str]]:
    empty = ("RequestItems.", AT_LEAST_ONE)
    return [
        ("alone", {"": entry}, clauses(empty)),
        ("beside_a_table", {table: entry, "": entry}, clauses(empty)),
        ("beside_short", {"": entry, "ab": entry}, clauses(empty)),
        ("beside_pattern", {"": entry, "bad name!": entry}, clauses(empty)),
        ("beside_missing_table", {"": entry, table + "-absent": entry}, clauses(empty)),
        (
            "beside_short_arn",
            {"": entry, "arn:aws:dynamodb:us-east-1:123456789012:table/ab": entry},
            clauses(empty),
        ),
        ("with_long", {"": entry, LONG: entry}, clauses(empty, (f"RequestItems.{LONG}", AT_MOST_1024))),
    ]


GET_ENTRY = {"Keys": [KEY]}
WRITE_ENTRY = [{"PutRequest": {"Item": KEY}}]


@pytest.mark.parametrize("row", range(len(batch_rows("t", GET_ENTRY))), ids=[r[0] for r in batch_rows("t", GET_ENTRY)])
def test_batch_get_item_refuses_an_empty_table_name(dynamodb_client_no_validation, table, row):
    _, request_items, want = batch_rows(table, GET_ENTRY)[row]
    client = dynamodb_client_no_validation
    assert unordered(refused(lambda: client.batch_get_item(RequestItems=request_items))) == unordered(want)


@pytest.mark.parametrize("row", range(len(batch_rows("t", WRITE_ENTRY))), ids=[r[0] for r in batch_rows("t", WRITE_ENTRY)])
def test_batch_write_item_refuses_an_empty_table_name(dynamodb_client_no_validation, table, row):
    _, request_items, want = batch_rows(table, WRITE_ENTRY)[row]
    client = dynamodb_client_no_validation
    assert unordered(refused(lambda: client.batch_write_item(RequestItems=request_items))) == unordered(want)


def test_batch_get_item_empty_name_comes_ahead_of_a_projection_fault_and_an_unknown_enum(
    dynamodb_client_no_validation,
):
    client = dynamodb_client_no_validation
    want = clauses(("RequestItems.", AT_LEAST_ONE))
    assert refused(lambda: client.batch_get_item(
        RequestItems={"": {"Keys": [KEY], "ProjectionExpression": "#z"}})) == want
    assert refused(lambda: client.batch_get_item(
        RequestItems={"": GET_ENTRY}, ReturnConsumedCapacity="BAD")) == want
    assert refused(lambda: client.batch_write_item(
        RequestItems={"": WRITE_ENTRY}, ReturnConsumedCapacity="BAD")) == want


def test_batch_get_item_empty_name_is_listed_with_each_empty_attributes_to_get(dynamodb_client_no_validation):
    """Measured on 2026-12-31, each request sent twice; the service lists the
    entries in either order."""
    client = dynamodb_client_no_validation
    empty_list = ("RequestItems..member.AttributesToGet", AT_LEAST_ONE)
    rows = [
        ({"": {"Keys": [KEY], "AttributesToGet": []}}, [empty_list]),
        ({"": {"Keys": [KEY], "AttributesToGet": [], "ProjectionExpression": "a"}}, [empty_list]),
        (
            {"": {"Keys": [KEY]}, "abc": {"Keys": [KEY], "AttributesToGet": []}},
            [("RequestItems.abc.member.AttributesToGet", AT_LEAST_ONE)],
        ),
        (
            {"": {"Keys": [KEY], "AttributesToGet": []}, LONG: {"Keys": [KEY]}},
            [empty_list, (f"RequestItems.{LONG}", AT_MOST_1024)],
        ),
    ]
    for request_items, faults in rows:
        want = clauses(("RequestItems.", AT_LEAST_ONE), *faults)
        assert unordered(refused(lambda: client.batch_get_item(RequestItems=request_items))) == unordered(want)


@pytest.mark.parametrize(
    "operation,request_body",
    [
        ("TransactWriteItems", {"TransactItems": [put(""), {"Put": {"TableName": 5, "Item": KEY}}]}),
        ("BatchGetItem", {"RequestItems": {"": {"Keys": [KEY], "ConsistentRead": "x"}}}),
        ("BatchGetItem", {"RequestItems": {"": {"Keys": "x"}}}),
        ("BatchWriteItem", {"RequestItems": {"": "x"}}),
    ],
    ids=["transact_number_name", "batch_get_consistent_read_string", "batch_get_keys_string", "batch_write_string"],
)
def test_a_value_of_another_json_type_comes_ahead_of_an_empty_name(
    dynamodb_client_no_validation, operation, request_body
):
    status, body = client_post(dynamodb_client_no_validation, operation, request_body)
    assert (status, body.get("__type", "").rsplit("#", 1)[-1]) == (400, "SerializationException"), body
