# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Dual-target wire tests for the document paths of one UpdateExpression.

UpdateItem and a TransactWriteItems Update refuse an expression whose paths
overlap (one is a prefix of the other) or conflict (they part where one names
a map member and the other a list index), ahead of the table lookup and the
key checks, and write nothing. Path one is the last path that meets a later
one, and path two is the earliest later path it meets. UpdateItem puts "1
validation error detected: " ahead of the text; TransactWriteItems does not.

Runs against real DynamoDB (EXTENDDB_TEST_ENDPOINT unset, AWS credentials) and
against an extenddb server (EXTENDDB_TEST_ENDPOINT set) with identical
assertions. Every expected value was measured on the service in us-east-1 on
2026-11-25, 2026-12-01, 2026-12-04 or 2026-12-09, each request sent twice.
Tables use the ``extenddb-measure-uep-`` prefix and are deleted at the end.
"""

from __future__ import annotations

import uuid

import pytest
from botocore.exceptions import ClientError

from conftest import _is_real_dynamodb, wait_for_active

PATHS = (
    "Invalid UpdateExpression: Two document paths {} with each other; must remove or "
    "rewrite one of these paths; path one: {}, path two: {}"
)
PREFIX = "1 validation error detected: "
VALUES = {":b": {"N": "1"}, ":z": {"N": "2"}}
ITEM = {"a": {"M": {"b": {"N": "0"}}}}


@pytest.fixture(scope="module")
def table(dynamodb_client):
    name = f"extenddb-measure-uep-{uuid.uuid4().hex[:12]}"
    dynamodb_client.create_table(
        TableName=name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
        KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
    )
    try:
        wait_for_active(dynamodb_client, name)
        yield name
    finally:
        try:
            dynamodb_client.delete_table(TableName=name)
        except ClientError:
            pass


def _key(dynamodb_client, table, item):
    key = {"pk": {"S": f"k-{uuid.uuid4().hex[:8]}"}}
    if item is not None:
        dynamodb_client.put_item(TableName=table, Item={**key, **item})
    return key


def _stored(dynamodb_client, table, key):
    return dynamodb_client.get_item(TableName=table, Key=key, ConsistentRead=True).get("Item")


def _refusal(call):
    with pytest.raises(ClientError) as excinfo:
        call()
    err = excinfo.value.response["Error"]
    return err["Code"], err["Message"]


@pytest.mark.parametrize(
    ("expr", "item", "kind", "one", "two"),
    [
        ("SET a.b = :b, a[0] = :z", ITEM, "conflict", "[a, b]", "[a, [0]]"),
        ("SET a[0] = :z, a.b = :b", ITEM, "conflict", "[a, [0]]", "[a, b]"),
        ("SET a.b = :b, a[0] = :z", {"a": {"L": [{"N": "0"}]}}, "conflict", "[a, b]", "[a, [0]]"),
        ("SET a.b = :b, a[0] = :z", None, "conflict", "[a, b]", "[a, [0]]"),
        ("SET a.b = :b REMOVE a[0]", ITEM, "conflict", "[a, b]", "[a, [0]]"),
        ("SET a = :b, a.b = :z", ITEM, "overlap", "[a]", "[a, b]"),
        ("SET a.b = :b, a[0] = :z, a = :b", ITEM, "overlap", "[a, [0]]", "[a]"),
        ("SET a = :b, a.b = :b, a[0] = :z", ITEM, "conflict", "[a, b]", "[a, [0]]"),
        ("SET a.b = :b, a.c = :z, a = :b", ITEM, "overlap", "[a, c]", "[a]"),
        ("SET a.b = :b, a[1] = :z, a[0] = :z", ITEM, "conflict", "[a, b]", "[a, [1]]"),
    ],
    ids=[
        "conflict",
        "conflict-reversed",
        "conflict-on-a-list",
        "conflict-without-item",
        "conflict-across-clauses",
        "overlap",
        "overlap-after-conflict",
        "conflict-after-overlap",
        "last-path-is-path-one",
        "earliest-later-path-is-path-two",
    ],
)
def test_paths_that_meet_are_refused_before_anything_is_written(
    dynamodb_client, table, expr, item, kind, one, two
):
    text = PATHS.format(kind, one, two)
    key = _key(dynamodb_client, table, item)
    before = _stored(dynamodb_client, table, key)
    values = {k: v for k, v in VALUES.items() if k in expr}
    update = {"TableName": table, "Key": key, "UpdateExpression": expr,
              "ExpressionAttributeValues": values}
    assert _refusal(lambda: dynamodb_client.update_item(**update)) == (
        "ValidationException", PREFIX + text)
    assert _refusal(lambda: dynamodb_client.transact_write_items(
        TransactItems=[{"Update": update}])) == ("ValidationException", text)
    assert _stored(dynamodb_client, table, key) == before


CONFLICT = PATHS.format("conflict", "[a, b]", "[a, [0]]")
OVERLAP = PATHS.format("overlap", "[a]", "[a, b]")


@pytest.mark.parametrize(
    ("expr", "text"),
    [("SET a.b = :b, a[0] = :z", CONFLICT), ("SET a = :b, a.b = :z", OVERLAP)],
    ids=["conflict", "overlap"],
)
@pytest.mark.parametrize(
    ("missing_table", "key"),
    [(True, {"pk": {"S": "k"}}), (False, {"pk": {"N": "1"}}), (False, {})],
    ids=["missing-table", "key-of-the-wrong-type", "empty-key"],
)
def test_paths_are_refused_ahead_of_the_table_and_the_key(
    dynamodb_client, table, expr, text, missing_table, key
):
    name = f"{table}-missing" if missing_table else table
    update = {"TableName": name, "Key": key, "UpdateExpression": expr,
              "ExpressionAttributeValues": VALUES}
    assert _refusal(lambda: dynamodb_client.update_item(**update)) == (
        "ValidationException", PREFIX + text)
    assert _refusal(lambda: dynamodb_client.transact_write_items(
        TransactItems=[{"Update": update}])) == ("ValidationException", text)


def test_paths_are_refused_ahead_of_unused_values(dynamodb_client, table):
    key = _key(dynamodb_client, table, ITEM)
    update = {"TableName": table, "Key": key, "UpdateExpression": "SET a.b = :b, a[0] = :z",
              "ExpressionAttributeValues": {**VALUES, ":u": {"N": "3"}}}
    assert _refusal(lambda: dynamodb_client.update_item(**update)) == (
        "ValidationException", PREFIX + CONFLICT)
    assert _refusal(lambda: dynamodb_client.transact_write_items(
        TransactItems=[{"Update": update}])) == ("ValidationException", CONFLICT)


KEY_UPDATE = ("One or more parameter values were invalid: Cannot update attribute pk. "
              "This attribute is part of the key")


def test_an_overlap_on_the_key_is_refused_ahead_of_the_key_update(dynamodb_client, table):
    key = _key(dynamodb_client, table, ITEM)
    update = {"TableName": table, "Key": key, "UpdateExpression": "SET pk = :b, pk.x = :z",
              "ExpressionAttributeValues": VALUES}
    text = PATHS.format("overlap", "[pk]", "[pk, x]")
    assert _refusal(lambda: dynamodb_client.update_item(**update)) == (
        "ValidationException", PREFIX + text)
    assert _refusal(lambda: dynamodb_client.transact_write_items(
        TransactItems=[{"Update": update}])) == ("ValidationException", text)

    update.update(UpdateExpression="SET pk = :b", ExpressionAttributeValues={":b": VALUES[":b"]})
    assert _refusal(lambda: dynamodb_client.update_item(**update)) == (
        "ValidationException", KEY_UPDATE)
    with pytest.raises(ClientError) as excinfo:
        dynamodb_client.transact_write_items(TransactItems=[{"Update": update}])
    response = excinfo.value.response
    assert response["Error"]["Code"] == "TransactionCanceledException"
    assert [(r["Code"], r.get("Message")) for r in response["CancellationReasons"]] == [
        ("ValidationError", KEY_UPDATE)]


def test_siblings_are_applied(dynamodb_client, table):
    key = _key(dynamodb_client, table, ITEM)
    dynamodb_client.update_item(TableName=table, Key=key,
                                UpdateExpression="SET a.b = :b, a.c = :z",
                                ExpressionAttributeValues=VALUES)
    assert _stored(dynamodb_client, table, key)["a"] == {
        "M": {"b": {"N": "1"}, "c": {"N": "2"}}}


UNDEFINED_VALUE = ("Invalid UpdateExpression: An expression attribute value used in expression "
                   "is not defined; attribute value: :q")
UNDEFINED_CONDITION_NAME = ("Invalid ConditionExpression: An expression attribute name used in "
                            "the document path is not defined; attribute name: #q")
UNDEFINED_PATH_NAME = ("Invalid UpdateExpression: An expression attribute name used in the "
                       "document path is not defined; attribute name: #u")


@pytest.mark.parametrize(
    ("expr", "condition", "text"),
    [
        ("SET a.b = :q, a[0] = :z", None, UNDEFINED_VALUE),
        ("SET a.b = :b, a[0] = :z", "attribute_exists(#q)", UNDEFINED_CONDITION_NAME),
        ("SET a = :b, a.b = :z", "attribute_exists(#q)", UNDEFINED_CONDITION_NAME),
        ("SET a.#u = :b", None, UNDEFINED_PATH_NAME),
    ],
    ids=["value-before-conflict", "condition-before-conflict", "condition-before-overlap",
         "name-after-the-first-step"],
)
def test_an_undefined_reference_is_refused_before_the_paths(
    dynamodb_client, table, expr, condition, text
):
    key = _key(dynamodb_client, table, ITEM)
    values = {k: v for k, v in VALUES.items() if k in expr}
    update = {"TableName": table, "Key": key, "UpdateExpression": expr,
              "ExpressionAttributeValues": values}
    if condition:
        update["ConditionExpression"] = condition
    assert _refusal(lambda: dynamodb_client.update_item(**update)) == (
        "ValidationException", PREFIX + text)
    assert _refusal(lambda: dynamodb_client.transact_write_items(
        TransactItems=[{"Update": update}])) == ("ValidationException", text)


@pytest.mark.parametrize(
    ("expr", "condition", "text"),
    [
        ("SET x = if_not_exists(y, :q)", None, UNDEFINED_VALUE),
        ("SET x = :b", "attribute_exists(pk) OR #q = :b", UNDEFINED_CONDITION_NAME),
        ("SET x = :b", "attribute_not_exists(pk) AND #q = :b", UNDEFINED_CONDITION_NAME),
    ],
    ids=["value-not-evaluated", "condition-name-after-or", "condition-name-after-and"],
)
def test_an_undefined_reference_is_refused_where_evaluation_does_not_reach_it(
    dynamodb_client, table, expr, condition, text
):
    key = _key(dynamodb_client, table, {**ITEM, "y": {"N": "1"}})
    before = _stored(dynamodb_client, table, key)
    update = {"TableName": table, "Key": key, "UpdateExpression": expr}
    if ":b" in expr:
        update["ExpressionAttributeValues"] = {":b": VALUES[":b"]}
    if condition:
        update["ConditionExpression"] = condition
    assert _refusal(lambda: dynamodb_client.update_item(**update)) == (
        "ValidationException", PREFIX + text)
    assert _refusal(lambda: dynamodb_client.transact_write_items(
        TransactItems=[{"Update": update}])) == ("ValidationException", text)
    assert _stored(dynamodb_client, table, key) == before


RESERVED = "Invalid {}: Attribute name is a reserved keyword; reserved keyword: {}"
RESERVED_CONDITION = RESERVED.format("ConditionExpression", "status")


@pytest.mark.parametrize(
    ("expr", "condition", "text"),
    [
        ("SET a.b = :b, a[0] = :z", "attribute_exists(status)", RESERVED_CONDITION),
        ("SET a = :b, a.b = :z", "attribute_exists(status)", RESERVED_CONDITION),
        ("SET a = :q", "attribute_exists(status)", RESERVED_CONDITION),
        ("SET a = ", "attribute_exists(status)", RESERVED_CONDITION),
        ("SET x = foo(x)", "attribute_exists(status)", RESERVED_CONDITION),
        ("SET status = :b", "attribute_exists(status)", RESERVED_CONDITION),
        ("SET a = :b", "attribute_exists(status) AND attribute_exists(#q)", RESERVED_CONDITION),
        ("SET status = :b", "attribute_exists(#q)", UNDEFINED_CONDITION_NAME),
        ("SET status = :b", None, RESERVED.format("UpdateExpression", "status")),
    ],
    ids=["conflict", "overlap", "undefined-value", "update-syntax", "update-function",
         "reserved-in-both", "reserved-before-undefined-name", "undefined-name-before-update",
         "update-alone"],
)
def test_the_condition_is_answered_ahead_of_the_update(
    dynamodb_client, table, expr, condition, text
):
    key = _key(dynamodb_client, table, ITEM)
    before = _stored(dynamodb_client, table, key)
    update = {"TableName": table, "Key": key, "UpdateExpression": expr}
    values = {k: v for k, v in VALUES.items() if k in expr}
    if values:
        update["ExpressionAttributeValues"] = values
    if condition:
        update["ConditionExpression"] = condition
    assert _refusal(lambda: dynamodb_client.update_item(**update)) == (
        "ValidationException", PREFIX + text)
    assert _refusal(lambda: dynamodb_client.transact_write_items(
        TransactItems=[{"Update": update}])) == ("ValidationException", text)
    assert _stored(dynamodb_client, table, key) == before


@pytest.mark.parametrize(
    ("expr", "condition", "text"),
    [
        ("SET a = ", "attribute_exists(size)",
         'Invalid UpdateExpression: Syntax error; token: "<EOF>", near: "= "'),
        ("SET a.b = :b, a[0] = :z", "attribute_exists(size)", CONFLICT),
        ("SET a = :b, a.b = :z", "attribute_exists(size)", OVERLAP),
        ("SET a = :q", "attribute_exists(size)", UNDEFINED_VALUE),
        ("SET x = foo(x)", "attribute_exists(size)",
         "Invalid UpdateExpression: Invalid function name; function: foo"),
        ("SET a = :b", "attribute_exists(size) AND attribute_exists(#q)", UNDEFINED_CONDITION_NAME),
        ("SET status = :b", "attribute_exists(size)",
         RESERVED.format("UpdateExpression", "status")),
    ],
    ids=["update-syntax", "conflict", "overlap", "undefined-value", "update-function",
         "undefined-name", "update-reserved-word"],
)
def test_size_is_an_attribute_name_in_the_condition(
    dynamodb_client, table, expr, condition, text
):
    key = _key(dynamodb_client, table, ITEM)
    update = {"TableName": table, "Key": key, "UpdateExpression": expr,
              "ConditionExpression": condition}
    values = {k: v for k, v in VALUES.items() if k in expr}
    if values:
        update["ExpressionAttributeValues"] = values
    code, message = _refusal(lambda: dynamodb_client.transact_write_items(
        TransactItems=[{"Update": update}]))
    if not _is_real_dynamodb() and message == RESERVED.format("ConditionExpression", "size"):
        pytest.xfail("ExtendDB refuses size as a reserved word (#1028)")
    assert (code, message) == ("ValidationException", text)
    assert _refusal(lambda: dynamodb_client.update_item(**update)) == (
        "ValidationException", PREFIX + text)


@pytest.mark.parametrize(
    "condition",
    ["attribute_exists(#q) AND attribute_exists(status)", "attribute_exists(#q) OR status = :b"],
    ids=["and", "or"],
)
def test_an_undefined_name_ahead_of_a_reserved_word_in_the_condition(
    dynamodb_client, table, condition
):
    key = _key(dynamodb_client, table, ITEM)
    update = {"TableName": table, "Key": key, "UpdateExpression": "SET a = :b",
              "ConditionExpression": condition, "ExpressionAttributeValues": {":b": VALUES[":b"]}}
    code, message = _refusal(lambda: dynamodb_client.transact_write_items(
        TransactItems=[{"Update": update}]))
    if not _is_real_dynamodb() and message == RESERVED_CONDITION:
        pytest.xfail("ExtendDB checks the reserved words of an expression before its names")
    assert (code, message) == ("ValidationException", UNDEFINED_CONDITION_NAME)
    assert _refusal(lambda: dynamodb_client.update_item(**update)) == (
        "ValidationException", PREFIX + UNDEFINED_CONDITION_NAME)
