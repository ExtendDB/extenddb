# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A tag with an absent member on a stream ARN, from a caller denied TagResource.

On the caller's own stream ARN the service answers the IAM decision ahead of
the tag's absent member, for a well-formed stream ARN and for one with a bad
table segment or a U+0000 label: a role without TagResource gets
AccessDeniedException (measured in us-east-1 on 2026-12-31, each request
twice). The allowed caller's answers are pinned in `test_tag_absent_members`.

ExtendDB only: the denied caller is a user created through the management API.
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
    user = f"tag-denied-{uuid.uuid4().hex[:8]}"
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
def tag_table(dynamodb_client):
    with scoped_table(dynamodb_client) as name:
        yield dynamodb_client.describe_table(TableName=name)["Table"]["TableArn"]


@pytest.mark.parametrize(
    "stream",
    ["{t}/stream/2026-01-01T00:00:00.000", "{t}/stream/2026\u0000", "{p}a!b/stream/2026-01-01T00:00:00.000"],
    ids=["stream", "nul-label", "bad-table-segment"],
)
def test_the_denied_caller_gets_access_denied(denied_client, tag_table, stream):
    arn = stream.format(t=tag_table, p=tag_table.split("table/")[0] + "table/")
    status, answer = client_post(denied_client, "TagResource", {"ResourceArn": arn, "Tags": [{"Key": "k"}]})
    assert (status, answer.get("__type", "").split("#")[-1]) == (400, "AccessDeniedException"), answer
