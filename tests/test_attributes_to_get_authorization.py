# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A bad AttributesToGet name from a caller whose policy denies the operation.

The name checks of GetItem, BatchGetItem and Scan run after the IAM decision,
so a denied caller gets AccessDeniedException. A Query runs its request-time
checks ahead of the IAM decision; the name check is not among them, so a
Query with a repeated name gets AccessDeniedException as well, while a body
fault ahead of the name (Limit 0) and the mix of a good list keep their
ValidationException for every caller. DynamoDB's order of a bad name against
the IAM decision is not on record.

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
    query = {"TableName": name, "KeyConditionExpression": "pk = :v", "ExpressionAttributeValues": V}
    calls = {
        "get": lambda: denied_client.get_item(TableName=name, Key=key, AttributesToGet=names),
        "batch": lambda: denied_client.batch_get_item(
            RequestItems={name: {"Keys": [key], "AttributesToGet": names}}),
        "scan": lambda: denied_client.scan(TableName=name, AttributesToGet=names),
        "query": lambda: denied_client.query(**query, AttributesToGet=names),
        "query-with-projection": lambda: denied_client.query(
            **query, AttributesToGet=names, ProjectionExpression="b"),
    }
    for label, call in calls.items():
        assert _answer(call)[0] == "AccessDeniedException", label


def test_a_query_fault_ahead_of_the_name_stays_a_validation_exception(denied_client, table):
    query = {"TableName": table, "KeyConditionExpression": "pk = :v",
             "ExpressionAttributeValues": V}
    code, message = _answer(lambda: denied_client.query(**query, AttributesToGet=["a", "a"], Limit=0))
    assert (code, LIMIT in message) == ("ValidationException", True), message
    code, message = _answer(lambda: denied_client.query(**query, AttributesToGet=["a", "b"]))
    assert (code, message.startswith(MIX)) == ("ValidationException", True), message
