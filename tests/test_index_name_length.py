# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The length bounds of the IndexName of Query, Scan and SearchVectors.

DynamoDB refuses an IndexName shorter than 3 or longer than 255 characters
with the clause of the bound it broke, without the value, ahead of the
TableName checks and the lookup of the table and index. It counts the name in
characters, not in UTF-8 bytes or UTF-16 code units. A name within the bounds
goes on to the pattern check and the index lookup. A member of the wrong JSON
type and, on SearchVectors, a missing member are answered first. Every answer
below was measured in us-east-1 on 10 Dec 2026, each request twice, with a
caller allowed to read the table. The last test pins that ExtendDB answers the
length ahead of the IAM decision, as it does the IndexName pattern.
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest
from botocore.config import Config as BotoConfig

from conftest import scoped_table
from management_helpers import ManagementClient
from raw_signed_request import client_post
from search_vectors_wire import SEARCH_NOT_SUPPORTED, message, signed_post

SHORT = ("1 validation error detected: Value at 'IndexName' failed to satisfy constraint: "
         "Member must have length greater than or equal to 3")
LONG = ("1 validation error detected: Value at 'IndexName' failed to satisfy constraint: "
        "Member must have length less than or equal to 255")
SMILE = "\U0001F600"
KEY = {"KeyConditionExpression": "pk = :p", "ExpressionAttributeValues": {":p": {"S": "a"}}}

OUT_OF_BOUNDS = [
    ("empty", "", SHORT),
    ("one", "g", SHORT),
    ("two", "gg", SHORT),
    ("two-outside-pattern", "a*", SHORT),
    ("two-two-byte-characters", "\u00e9\u00e9", SHORT),
    ("two-astral-characters", SMILE * 2, SHORT),
    ("nul", "\u0000", SHORT),
    ("two-with-nul", "g\u0000", SHORT),
    ("256", "g" * 256, LONG),
    ("1024", "g" * 1024, LONG),
    ("256-outside-pattern", "*" * 256, LONG),
    ("256-astral-characters", SMILE * 256, LONG),
]


def not_found(name: str) -> str:
    return f"The table does not have the specified index: {name}"


def pattern(name: str) -> str:
    return (f"1 validation error detected: Value '{name}' at 'indexName' failed to satisfy "
            "constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+")


WITHIN_BOUNDS = [
    ("three", "ggg", not_found("ggg")),
    ("255", "g" * 255, not_found("g" * 255)),
    ("three-two-byte-characters", "\u00e9" * 3, pattern("\u00e9" * 3)),
    ("128-astral-characters", SMILE * 128, pattern(SMILE * 128)),
]


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def answer(operation: str, body: dict) -> tuple[int, str, str]:
    resp = signed_post(operation, body)
    return resp.status_code, resp.json().get("__type", "").split("#")[-1], message(resp)


def read(operation: str, table: str, index: str, **extra) -> dict:
    body = {"TableName": table, "IndexName": index, **extra}
    return {**KEY, **body} if operation == "Query" else body


@pytest.mark.parametrize("operation", ["Query", "Scan"])
@pytest.mark.parametrize(("index", "expected"), [r[1:] for r in OUT_OF_BOUNDS + WITHIN_BOUNDS],
                         ids=[r[0] for r in OUT_OF_BOUNDS + WITHIN_BOUNDS])
def test_an_index_name_is_bounded_in_characters(table, operation, index, expected):
    assert answer(operation, read(operation, table, index)) == (
        400, "ValidationException", expected)


# Faults the service reports after the IndexName length.
AHEAD_OF = [
    ("table-name-outside-pattern", {"TableName": "t*"}),
    ("table-name-of-two", {"TableName": "ab"}),
    ("missing-table", {"TableName": "extenddb-test-missing-1014"}),
    ("foreign-table-arn", {"TableName": "arn:aws:dynamodb:us-east-1:111122223333:table/xyz"}),
    ("invalid-select", {"Select": "BAD"}),
    ("invalid-return-consumed-capacity", {"ReturnConsumedCapacity": "BAD"}),
]


@pytest.mark.parametrize("operation", ["Query", "Scan"])
@pytest.mark.parametrize("extra", [r[1] for r in AHEAD_OF], ids=[r[0] for r in AHEAD_OF])
@pytest.mark.parametrize(("index", "expected"), [("gg", SHORT), ("g" * 256, LONG)],
                         ids=["short", "long"])
def test_the_length_is_reported_ahead_of(table, operation, extra, index, expected):
    assert answer(operation, read(operation, table, index, **extra)) == (
        400, "ValidationException", expected)


@pytest.mark.parametrize("operation", ["Query", "Scan"])
def test_a_member_of_the_wrong_json_type_is_reported_ahead_of_the_length(table, operation):
    status, kind, _ = answer(operation, read(operation, table, "gg", Limit="x"))
    assert (status, kind) == (400, "SerializationException")


@pytest.mark.parametrize("member", ["Segment", "TotalSegments"])
def test_a_float_segment_beside_a_bad_length_is_a_validation_fault(table, member):
    got = answer("Scan", read("Scan", table, "a*", **{member: 1.0}))
    assert got[:2] == (400, "ValidationException")


@pytest.mark.parametrize("operation", ["Query", "Scan"])
@pytest.mark.parametrize("table_name", [None, "absent"])
@pytest.mark.parametrize("index", ["gg", "a*", "g" * 256], ids=["two", "two-outside-pattern", "256"])
def test_a_missing_table_name_beside_a_bad_length_is_a_validation_fault(
    operation, table_name, index
):
    body = read(operation, "unused", index)
    if table_name == "absent":
        del body["TableName"]
    else:
        body["TableName"] = None
    assert answer(operation, body)[:2] == (400, "ValidationException")


def test_a_query_without_a_key_condition_reports_the_length(table):
    assert answer("Query", {"TableName": table, "IndexName": "gg"}) == (
        400, "ValidationException", SHORT)


def search(table: str, index: str, **extra) -> dict:
    body = {"TableName": table, "IndexName": index, "SearchVector": [{"N": "1"}], "TopK": 1, **extra}
    return {k: v for k, v in body.items() if v is not None}


@pytest.mark.parametrize(("index", "extra", "expected"), [
    ("", {}, SHORT), ("ab", {}, SHORT), ("a*", {}, SHORT), ("g" * 256, {}, LONG),
    ("g" * 1024, {}, LONG), (SMILE * 256, {}, LONG), ("gg", {"TableName": "t*"}, SHORT),
    ("g" * 256, {"TableName": "t*"}, LONG),
], ids=["empty", "two", "two-outside-pattern", "256", "1024", "256-astral-characters",
        "two-beside-a-table-name-outside-pattern", "256-beside-a-table-name-outside-pattern"])
def test_search_vectors_bounds_the_index_name(table, index, extra, expected):
    got = answer("SearchVectors", search(table, index, **extra))
    if got[2] == SEARCH_NOT_SUPPORTED:
        pytest.skip("the backend does not serve SearchVectors")
    assert got == (400, "ValidationException", expected)


# SearchVectors on the service sends the pattern clause without the
# "1 validation error detected: " prefix; ExtendDB sends it with the prefix
# (#1690), so the two pattern rows compare the text without the prefix.
@pytest.mark.parametrize(("index", "expected"), [
    ("\u00e9\u00e9", SHORT), ("\u00e9" * 3, None), (SMILE * 128, None), ("ggg", False), ("g" * 255, False),
], ids=["two-two-byte-characters", "three-two-byte-characters", "128-astral-characters", "three", "255"])
def test_search_vectors_counts_the_index_name_in_characters(table, index, expected):
    got = answer("SearchVectors", search(table, index))
    if got[2] == SEARCH_NOT_SUPPORTED:
        pytest.skip("the backend does not serve SearchVectors")
    if expected:
        assert got == (400, "ValidationException", expected)
    elif expected is None:
        prefix = "1 validation error detected: "
        assert (got[0], got[1], got[2].removeprefix(prefix)) == (
            400, "ValidationException", pattern(index).removeprefix(prefix))
    else:
        assert got[2] not in (SHORT, LONG), got


@pytest.mark.parametrize(("index", "missing"), [("g" * 256, "TopK"), ("gg", "TableName")],
                         ids=["topk", "table-name"])
def test_search_vectors_reports_a_missing_member_ahead_of_the_length(table, index, missing):
    got = answer("SearchVectors", search(table, index, **{missing: None}))
    assert got[:2] == (400, "ValidationException")
    assert got[2].startswith(f"missing field `{missing}`"), got


def test_search_vectors_reports_a_member_of_the_wrong_json_type_ahead_of_the_length(table):
    assert answer("SearchVectors", search(table, "a*", TopK="x"))[:2] == (
        400, "SerializationException")


@pytest.fixture(scope="module")
def denied_client():
    """A user in the test account whose policy allows only ListTables."""
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    if not endpoint:
        pytest.skip("the denied caller is created through the ExtendDB management API")
    admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    account_id = os.environ.get("EXTENDDB_TEST_ACCOUNT_ID", "").strip()
    if not (admin_user and admin_pass and account_id):
        pytest.fail(
            "MISCONFIGURED: this test needs EXTENDDB_ADMIN_USER, EXTENDDB_ADMIN_PASSWORD "
            "and EXTENDDB_TEST_ACCOUNT_ID (set by devtools/run-tests)."
        )
    mgmt = ManagementClient(endpoint, admin_user, admin_pass)
    user = f"index-length-{uuid.uuid4().hex[:8]}"
    assert mgmt.create_user(account_id, user).status_code == 201
    try:
        policy = {"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:ListTables", "Resource": "*"}]}
        assert mgmt.put_user_policy(account_id, user, "list-only", policy).status_code == 204
        resp = mgmt.create_access_key(account_id, user)
        assert resp.status_code == 201, resp.text
        creds = resp.json()
        yield boto3.client(
            "dynamodb",
            endpoint_url=endpoint,
            aws_access_key_id=creds["access_key_id"],
            aws_secret_access_key=creds["secret_access_key"],
            region_name=os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
            config=BotoConfig(parameter_validation=False, retries={"max_attempts": 0}),
            verify=not endpoint.startswith("https://"),
        )
    finally:
        mgmt.delete_user(account_id, user)


@pytest.mark.parametrize("operation", ["Query", "Scan"])
@pytest.mark.parametrize(("index", "expected"), [("gg", SHORT), ("g" * 256, LONG)],
                         ids=["short", "long"])
def test_the_length_is_refused_before_authorization(denied_client, table, operation, index, expected):
    status, body = client_post(denied_client, operation, read(operation, table, index))
    assert (status, body.get("__type", "").split("#")[-1], body.get("message")) == (
        400, "ValidationException", expected)
