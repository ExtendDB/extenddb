# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A bad AttributesToGet name from a caller whose policy allows only ListTables.

The name checks of GetItem, BatchGetItem, Query and Scan run ahead of the IAM
decision, so the caller gets the name, not AccessDeniedException. DynamoDB gave
a caller whose resource policy denies the four operations the name for
`["a","a"]` and `[""]` on a table that exists (us-east-1, 2026-12-13). Its
answer for a missing table, or for a caller no policy names, is not on record;
ExtendDB gives them the name too. A body with a fault that the handler
reports ahead of the name stays AccessDeniedException for GetItem, BatchGetItem
and Scan. A Query body that main refused ahead of the IAM decision (the
parameter mix, a number DynamoDB cannot read, an invalid
ExpressionAttributeNames key) stays refused there, and a bad name beside it
is the answer, as DynamoDB answers the name ahead of the mix.

ExtendDB only: the denied caller is a user created through the management API.
"""

from __future__ import annotations

import uuid

import pytest

from conftest import scoped_table
from denied_caller import answer, denied_caller
from raw_signed_request import client_post

V = {":v": {"S": "a"}}
LIMIT = "Value at 'Limit' failed to satisfy constraint"
MIX = "Can not use both expression and non-expression parameters"
DUPLICATE = "One or more parameter values were invalid: Duplicate value in attribute name: a"
HASH_EQ = {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}}


@pytest.fixture(scope="module")
def denied_client():
    with denied_caller("atg-names-") as client:
        yield client


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
def test_a_bad_name_from_a_denied_caller_is_the_answer(denied_client, table, exists):
    name = table if exists else f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    key = {"pk": {"S": "x"}}
    for names, want in ((["a", "a"], DUPLICATE), ([""], "Empty attribute name")):
        calls = {
            "get": lambda: denied_client.get_item(TableName=name, Key=key, AttributesToGet=names),
            "batch": lambda: denied_client.batch_get_item(
                RequestItems={name: {"Keys": [key], "AttributesToGet": names}}),
            "scan": lambda: denied_client.scan(TableName=name, AttributesToGet=names),
            "query": lambda: denied_client.query(
                TableName=name, KeyConditions=HASH_EQ, AttributesToGet=names),
        }
        for label, call in calls.items():
            assert answer(call) == ("ValidationException", want), f"{label} {names}"


def test_a_bad_name_behind_another_fault_stays_access_denied_for_a_denied_caller(
        denied_client, table):
    key = {"pk": {"S": "x"}}
    names = ["a", "a"]
    calls = {
        # The key number check of GetItem comes ahead of the name.
        "get": lambda: denied_client.get_item(
            TableName=table, Key={"pk": {"N": "bob"}}, AttributesToGet=names),
        # Limit 0 comes ahead of the name on Scan.
        "scan": lambda: denied_client.scan(TableName=table, AttributesToGet=names, Limit=0),
        # The expression mix comes ahead of the name on BatchGetItem.
        "batch": lambda: denied_client.batch_get_item(RequestItems={
            table: {"Keys": [key], "AttributesToGet": names, "ProjectionExpression": "b"}}),
    }
    for label, call in calls.items():
        assert answer(call)[0] == "AccessDeniedException", label


def _query_bodies(table: str) -> dict:
    """Query bodies that main refuses ahead of the IAM decision, beside a good list."""
    kce = {"TableName": table, "KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": V}
    bad_number = {"b": {"ComparisonOperator": "EQ", "AttributeValueList": [{"N": "abc"}]}}
    return {
        "mix": {**kce, "ProjectionExpression": "b"},
        "key-conditions-number": {"TableName": table, "KeyConditions": {"pk": {
            "ComparisonOperator": "EQ", "AttributeValueList": [{"N": "abc"}]}}},
        "values-number-beside-the-mix": {
            **kce, "ProjectionExpression": "b",
            "ExpressionAttributeValues": {**V, ":n": {"N": "abc"}}},
        "invalid-names-key": {
            "TableName": table, "KeyConditions": HASH_EQ,
            "ExpressionAttributeNames": {"x": "a"}},
        "query-filter-number": {
            "TableName": table, "KeyConditions": HASH_EQ, "QueryFilter": bad_number},
    }


def test_a_query_main_refused_before_the_iam_decision_is_still_refused_with_the_name(
        denied_client, table):
    for label, body in _query_bodies(table).items():
        # With a good list: the ValidationException main gives every caller.
        code, message = answer(lambda: denied_client.query(**body, AttributesToGet=["a", "b"]))
        assert code == "ValidationException", f"{label}: {code} {message}"
        # With it: the name, still a ValidationException for the denied caller.
        code, message = answer(lambda: denied_client.query(**body, AttributesToGet=["a", "a"]))
        assert (code, message) == ("ValidationException", DUPLICATE), f"{label}: {message}"
        code, message = answer(lambda: denied_client.query(**body, AttributesToGet=[""]))
        assert (code, message) == ("ValidationException", "Empty attribute name"), label


def test_a_query_select_beside_a_name_gets_the_name_before_iam(denied_client, table):
    # refuse_duplicate_key_condition runs check_request ahead of the IAM
    # decision for an invalid Select. A bad name beside it is the answer, as
    # the service answers (2026-12-12, us-east-1); a good list leaves the
    # Select text.
    body = {"TableName": table, "KeyConditions": HASH_EQ, "Select": "bad"}
    code, plain = answer(lambda: denied_client.query(**body))
    assert code == "ValidationException" and "'select'" in plain, plain
    code, message = answer(lambda: denied_client.query(**body, AttributesToGet=["a", "a"]))
    assert (code, message) == ("ValidationException", DUPLICATE), message
    code, message = answer(lambda: denied_client.query(**body, AttributesToGet=[""]))
    assert (code, message) == ("ValidationException", "Empty attribute name"), message
    code, message = answer(lambda: denied_client.query(**body, AttributesToGet=["a", "b"]))
    assert (code, message) == ("ValidationException", plain), message
    # With a good list and a valid Select nothing refuses ahead of the IAM
    # decision, and AccessDeniedException is the answer.
    code, _ = answer(lambda: denied_client.query(
        TableName=table, KeyConditions=HASH_EQ, AttributesToGet=["a", "b"]))
    assert code == "AccessDeniedException"


def test_a_query_duplicate_key_condition_beside_a_name_is_refused_with_the_name(
        denied_client, table):
    # The key condition expression beside AttributesToGet is the parameter
    # mix, which main refused ahead of the IAM decision.
    body = {"TableName": table, "KeyConditionExpression": "pk = :v AND pk = :v",
            "ExpressionAttributeValues": V}
    code, message = answer(lambda: denied_client.query(**body, AttributesToGet=["a", "a"]))
    assert (code, message) == ("ValidationException", DUPLICATE), message


def test_a_query_fault_ahead_of_the_name_stays_a_validation_exception(denied_client, table):
    query = {"TableName": table, "KeyConditionExpression": "pk = :v",
             "ExpressionAttributeValues": V}
    code, message = answer(lambda: denied_client.query(**query, AttributesToGet=["a", "a"], Limit=0))
    assert (code, LIMIT in message) == ("ValidationException", True), message
    code, message = answer(lambda: denied_client.query(**query, AttributesToGet=["a", "b"]))
    assert (code, message.startswith(MIX)) == ("ValidationException", True), message


SELECT_ENUM = (
    "1 validation error detected: Value 'bad' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
    "ALL_PROJECTED_ATTRIBUTES]"
)


def test_a_scan_select_beside_an_unreadable_value_and_a_name_gets_the_select_text(
        dynamodb_client, table):
    # DynamoDB answered the Select enum text for these bodies (us-east-1,
    # 2026-12-13, twice each): a value with two type descriptors keeps Select
    # ahead of the name, with no filter, an empty filter and `x = :v`, and for
    # `[""]` with no filter.
    client = dynamodb_client
    two_types = {":v": {"S": "x", "N": "1"}}
    rows = [
        {"AttributesToGet": ["a", "a"]},
        {"AttributesToGet": ["a", "a"], "FilterExpression": ""},
        {"AttributesToGet": ["a", "a"], "FilterExpression": "x = :v"},
        {"AttributesToGet": [""]},
    ]
    for extra in rows:
        body = {"TableName": table, "Select": "bad", "ExpressionAttributeValues": two_types,
                **extra}
        status, got = client_post(client, "Scan", body)
        assert (status, got.get("message") or got.get("Message")) == (400, SELECT_ENUM), (
            extra, got)
    # With a readable value the name is the answer.
    body = {"TableName": table, "Select": "bad", "ExpressionAttributeValues": V,
            "AttributesToGet": ["a", "a"]}
    status, got = client_post(client, "Scan", body)
    assert (status, got.get("message") or got.get("Message")) == (400, DUPLICATE), got
