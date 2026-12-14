# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""An empty FilterExpression from a caller without Query or Scan permission.

ExtendDB answers a Query's request-time checks ahead of the IAM decision, so a
`Select` the service refuses is a `ValidationException` for every caller. A
Query with an empty FilterExpression and an invalid `Select` answers the empty
filter (the service reports it ahead of `Select`, measured 2026-12-09 with an
allowed caller), and this file pins that the answer stays a
`ValidationException` ahead of the IAM decision for a caller the policy
denies. With a valid `Select`, or none, the empty filter is answered ahead of
the IAM decision as well: the service answers it with the table owner's
session for a table, a table that does not exist and a table ARN in another
account, which it refuses with `AccessDeniedException` for a body without a
fault (measured 2026-12-11, each body twice in each of two runs). A Query with
a member the handler's deserializer refuses keeps the checks made before the
decision on main, so the denied caller gets `AccessDeniedException` for it.
Scan runs its checks after the IAM decision.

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
from raw_signed_request import client_post

V = {":v": {"S": "a"}}
FILTER = "Invalid FilterExpression: The expression can not be empty;"
SELECT = (
    "1 validation error detected: Value 'BOGUS' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
    "ALL_PROJECTED_ATTRIBUTES]"
)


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
    user = f"empty-filter-{uuid.uuid4().hex[:8]}"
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
def test_an_empty_filter_beside_an_invalid_select_is_refused_before_authorization(
    denied_client, table, exists
):
    name = table if exists else f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    query = {"TableName": name, "KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": V}
    assert _answer(lambda: denied_client.query(**query, FilterExpression="", Select="BOGUS")) == (
        "ValidationException", FILTER)
    assert _answer(lambda: denied_client.query(**query, Select="BOGUS")) == (
        "ValidationException", SELECT)
    # A KeyConditions value number is checked ahead of the IAM decision; the
    # service reports the empty filter ahead of it (measured 2026-12-10).
    legacy = {"TableName": name, "FilterExpression": "", "KeyConditions": {
        "pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"N": "abc"}]}}}
    assert _answer(lambda: denied_client.query(**legacy)) == ("ValidationException", FILTER)


# A Query whose other members pass the checks: the empty filter is answered
# ahead of the IAM decision.
ANSWERED_BEFORE_AUTHORIZATION = [
    ("no-select", {}),
    ("select-all-attributes", {"Select": "ALL_ATTRIBUTES"}),
    ("select-count", {"Select": "COUNT"}),
    ("select-count-and-projection", {"Select": "COUNT", "ProjectionExpression": "a"}),
]


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
@pytest.mark.parametrize(("extra",), [(r[1],) for r in ANSWERED_BEFORE_AUTHORIZATION],
                         ids=[r[0] for r in ANSWERED_BEFORE_AUTHORIZATION])
def test_an_empty_filter_the_other_checks_pass_is_answered_before_authorization(
    denied_client, table, exists, extra
):
    name = table if exists else f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    body = {"TableName": name, "KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": V,
            "FilterExpression": "", **extra}
    status, answer = client_post(denied_client, "Query", body)
    assert (status, answer.get("__type", "").split("#")[-1], answer.get("message")) == (
        400, "ValidationException", FILTER), answer


# A Query with a member the handler's deserializer refuses keeps the checks made
# before the decision on main, so the denied caller gets AccessDeniedException.
ANSWERED_AFTER_AUTHORIZATION = [
    ("select-and-unreadable-consistent-read", {"Select": "ALL_ATTRIBUTES", "ConsistentRead": "yes"}),
    ("select-and-unreadable-start-key", {"Select": "ALL_ATTRIBUTES", "ExclusiveStartKey": 5}),
    ("unreadable-consistent-read", {"ConsistentRead": "yes"}),
]


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
@pytest.mark.parametrize(("extra",), [(r[1],) for r in ANSWERED_AFTER_AUTHORIZATION],
                         ids=[r[0] for r in ANSWERED_AFTER_AUTHORIZATION])
def test_an_empty_filter_beside_an_unreadable_member_is_answered_after_authorization(
    denied_client, table, exists, extra
):
    name = table if exists else f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    body = {"TableName": name, "KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": V,
            "FilterExpression": "", **extra}
    status, answer = client_post(denied_client, "Query", body)
    assert (status, answer.get("__type", "").split("#")[-1]) == (400, "AccessDeniedException"), answer


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
def test_the_checks_after_authorization_answer_access_denied(denied_client, table, exists):
    name = table if exists else f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    query = {"TableName": name, "KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": V}
    for call in (
        lambda: denied_client.query(**query, FilterExpression="", ConsistentRead="yes"),
        lambda: denied_client.scan(TableName=name, FilterExpression="", Select="BOGUS"),
        lambda: denied_client.scan(TableName=name, FilterExpression=""),
    ):
        assert _answer(call)[0] == "AccessDeniedException"
