# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A Query QueryFilter value nested past the limit, from a caller no policy allows.

DynamoDB answers the nesting text to a caller its policy denies Query, ahead
of the authorization check, and answers `AccessDeniedException` when the
value is nested 32 levels (measured 2026-12-10, each request twice, with a
role that has no policy). ExtendDB runs a Query's request-time checks ahead of
the IAM decision, and the depth of a QueryFilter value is one of them.

ExtendDB only: the denied caller is a user created through the management API.
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from management_helpers import ManagementClient

NESTED = (
    "Nesting Levels have exceeded supported limits: "
    "Attributes in the item have nested levels beyond supported limit"
)
KEY = {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": "p0"}]}}


def in_maps(levels: int) -> dict:
    value = {"S": "leaf"}
    for _ in range(levels):
        value = {"M": {"n": value}}
    return value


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
    user = f"filter-nesting-{uuid.uuid4().hex[:8]}"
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


def _answer(call) -> tuple[str, str]:
    with pytest.raises(ClientError) as exc_info:
        call()
    err = exc_info.value.response["Error"]
    return err["Code"], err["Message"]


@pytest.mark.parametrize(
    "key_conditions",
    [
        pytest.param(KEY, id="key-condition"),
        pytest.param(
            {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [{"N": "bob"}]}},
            id="key-number",
        ),
    ],
)
def test_a_query_filter_value_of_33_levels_is_refused_before_authorization(
    denied_client, key_conditions
):
    name = f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    query = {"TableName": name, "KeyConditions": key_conditions}
    deep = {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [in_maps(33)]}}
    assert _answer(lambda: denied_client.query(**query, QueryFilter=deep)) == (
        "ValidationException", NESTED)


def test_a_query_filter_value_of_32_levels_reaches_authorization(denied_client):
    name = f"extenddb-missing-{uuid.uuid4().hex[:12]}"
    served = {"a": {"ComparisonOperator": "EQ", "AttributeValueList": [in_maps(32)]}}
    code, _ = _answer(
        lambda: denied_client.query(TableName=name, KeyConditions=KEY, QueryFilter=served))
    assert code == "AccessDeniedException"
