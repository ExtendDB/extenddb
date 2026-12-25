# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A legacy ConditionalOperator beside an invalid Select, from a caller without
Query or Scan permission.

ExtendDB answers an invalid Select ahead of the IAM decision on Query and
Scan, as the service answers a malformed Scan for a caller that may not Scan
(measured 2026-11-19). Beside a ConditionalOperator the service answers the
operator's usage and value, and an unused map, ahead of Select (measured
2026-12-24 with an allowed caller, each request twice). This file pins that a
denied caller gets the same ValidationException. The service's answer to a
denied caller was not measured.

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

SELECT = (
    "1 validation error detected: Value 'BOGUS' at 'select' failed to satisfy constraint: "
    "Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, "
    "ALL_PROJECTED_ATTRIBUTES]"
)
XOR = (
    "Value 'XOR' at 'conditionalOperator' failed to satisfy constraint: "
    "Member must satisfy enum value set: [AND, OR]"
)
# ExtendDB puts this in front of the XOR clause, which the service leaves out (#1049).
PREFIX = "1 validation error detected: "


def _eq(value: str) -> dict:
    return {"ComparisonOperator": "EQ", "AttributeValueList": [{"S": value}]}


TWO = {"a": _eq("x"), "b": _eq("y")}

# (id, members beside Select BOGUS, message)
ROWS = [
    ("and-two-entries", {"ConditionalOperator": "AND", "Filter": TWO}, SELECT),
    ("xor-two-entries", {"ConditionalOperator": "XOR", "Filter": TWO}, XOR),
    ("and-no-filter", {"ConditionalOperator": "AND"},
     "ConditionalOperator cannot be used without Filter or Expected"),
    ("xor-one-entry", {"ConditionalOperator": "XOR", "Filter": {"a": _eq("x")}},
     "ConditionalOperator can only be used when Filter or Expected has two or more elements"),
    ("xor-unused-values", {"ConditionalOperator": "XOR", "ExpressionAttributeValues": {":v": {"S": "x"}}},
     "ExpressionAttributeValues can only be specified when using expressions"),
]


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
    user = f"cond-op-{uuid.uuid4().hex[:8]}"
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


@pytest.mark.parametrize("exists", [True, False], ids=["table", "missing-table"])
@pytest.mark.parametrize("operation", ["Query", "Scan"])
@pytest.mark.parametrize("members,message", [r[1:] for r in ROWS], ids=[r[0] for r in ROWS])
def test_the_operator_beside_an_invalid_select_is_refused_before_authorization(
    denied_client, table, exists, operation, members, message
):
    body = {"TableName": table if exists else f"extenddb-missing-{uuid.uuid4().hex[:12]}",
            "Select": "BOGUS"}
    if operation == "Query":
        body["KeyConditions"] = {"pk": _eq("p")}
    for name, value in members.items():
        body[("QueryFilter" if operation == "Query" else "ScanFilter") if name == "Filter" else name] = value
    status, answer = client_post(denied_client, operation, body)
    assert (status, answer.get("__type", "").split("#")[-1]) == (400, "ValidationException"), answer
    got = answer.get("message", answer.get("Message", ""))
    assert message in (got, got.removeprefix(PREFIX)), got
