# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A bad AttributesToGet name from a caller whose policy denies the operation.

The name checks of GetItem, BatchGetItem and Scan run after the IAM decision,
so a denied caller gets AccessDeniedException. A Query runs its request-time
checks ahead of the IAM decision. A body that main refused there (the
parameter mix, a number DynamoDB cannot read, an invalid
ExpressionAttributeNames key) stays refused there, and a bad name beside it is
the answer, as DynamoDB answers the name ahead of those checks. A body whose
only fault is the name is left to the handler, so a denied caller keeps
AccessDeniedException for it. DynamoDB's order of a name that is the only
fault against the IAM decision is not on record.

ExtendDB only: the denied caller is a user created through the management API.
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from conftest import scoped_table
from management_helpers import ManagementClient

V = {":v": {"S": "a"}}
LIMIT = "Value at 'Limit' failed to satisfy constraint"
MIX = "Can not use both expression and non-expression parameters"
DUPLICATE = "One or more parameter values were invalid: Duplicate value in attribute name: a"
HASH_EQ = {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "x"}]}}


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
    user = f"atg-names-{uuid.uuid4().hex[:8]}"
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


@pytest.fixture(scope="module")
def table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield name


def _answer(call) -> tuple[str, str]:
    with pytest.raises(ClientError) as exc_info:
        call()
    err = exc_info.value.response["Error"]
    return err["Code"], err["Message"]


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
def test_a_repeated_name_from_a_denied_caller_is_access_denied(denied_client, table, exists):
    name = table if exists else f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    names = ["a", "a"]
    key = {"pk": {"S": "x"}}
    calls = {
        "get": lambda: denied_client.get_item(TableName=name, Key=key, AttributesToGet=names),
        "batch": lambda: denied_client.batch_get_item(
            RequestItems={name: {"Keys": [key], "AttributesToGet": names}}),
        "scan": lambda: denied_client.scan(TableName=name, AttributesToGet=names),
        # A body whose only fault is the name: main passed it ahead of the
        # IAM decision, so the denied caller is refused as on main.
        "query": lambda: denied_client.query(
            TableName=name, KeyConditions=HASH_EQ, AttributesToGet=names),
    }
    for label, call in calls.items():
        assert _answer(call)[0] == "AccessDeniedException", label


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
        code, message = _answer(lambda: denied_client.query(**body, AttributesToGet=["a", "b"]))
        assert code == "ValidationException", f"{label}: {code} {message}"
        # With it: the name, still a ValidationException for the denied caller.
        code, message = _answer(lambda: denied_client.query(**body, AttributesToGet=["a", "a"]))
        assert (code, message) == ("ValidationException", DUPLICATE), f"{label}: {message}"
        code, message = _answer(lambda: denied_client.query(**body, AttributesToGet=[""]))
        assert (code, message) == ("ValidationException", "Empty attribute name"), label


def test_a_query_select_beside_a_name_gets_the_name_before_iam(denied_client, table):
    # refuse_duplicate_key_condition runs check_request ahead of the IAM
    # decision for an invalid Select. A bad name beside it is the answer, as
    # the service answers (2026-12-12, us-east-1); a good list leaves the
    # Select text.
    body = {"TableName": table, "KeyConditions": HASH_EQ, "Select": "bad"}
    code, plain = _answer(lambda: denied_client.query(**body))
    assert code == "ValidationException" and "'select'" in plain, plain
    code, message = _answer(lambda: denied_client.query(**body, AttributesToGet=["a", "a"]))
    assert (code, message) == ("ValidationException", DUPLICATE), message
    code, message = _answer(lambda: denied_client.query(**body, AttributesToGet=[""]))
    assert (code, message) == ("ValidationException", "Empty attribute name"), message
    code, message = _answer(lambda: denied_client.query(**body, AttributesToGet=["a", "b"]))
    assert (code, message) == ("ValidationException", plain), message
    # With a good list and a valid Select nothing refuses ahead of the IAM
    # decision, and a repeated name alone stays AccessDeniedException.
    code, _ = _answer(lambda: denied_client.query(
        TableName=table, KeyConditions=HASH_EQ, AttributesToGet=["a", "a"]))
    assert code == "AccessDeniedException"


def test_a_query_duplicate_key_condition_beside_a_name_is_refused_with_the_name(
        denied_client, table):
    # The key condition expression beside AttributesToGet is the parameter
    # mix, which main refused ahead of the IAM decision.
    body = {"TableName": table, "KeyConditionExpression": "pk = :v AND pk = :v",
            "ExpressionAttributeValues": V}
    code, message = _answer(lambda: denied_client.query(**body, AttributesToGet=["a", "a"]))
    assert (code, message) == ("ValidationException", DUPLICATE), message


def test_a_query_fault_ahead_of_the_name_stays_a_validation_exception(denied_client, table):
    query = {"TableName": table, "KeyConditionExpression": "pk = :v",
             "ExpressionAttributeValues": V}
    code, message = _answer(lambda: denied_client.query(**query, AttributesToGet=["a", "a"], Limit=0))
    assert (code, LIMIT in message) == ("ValidationException", True), message
    code, message = _answer(lambda: denied_client.query(**query, AttributesToGet=["a", "b"]))
    assert (code, message.startswith(MIX)) == ("ValidationException", True), message
