# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""TransactGetItems name and type faults are answered ahead of the IAM decision.

Every answer below was measured in us-east-1 on 31 Dec 2026, each request
twice, with a caller allowed to read the table. ExtendDB gives the same
answers to a caller whose policy allows only ListTables, and the control
request with a valid name gets AccessDeniedException.
"""

from __future__ import annotations

import os
import uuid

import boto3
import pytest
from botocore.config import Config as BotoConfig

from management_helpers import ManagementClient
from raw_signed_request import client_post

KEY = {"pk": {"S": "a"}}
NUMBER = "NUMBER_VALUE cannot be converted to String"
PATTERN = ("1 validation error detected: Value 'bad name' at 'transactItems.1.member.get.tableName' "
           "failed to satisfy constraint: Member must satisfy regular expression pattern: "
           "[a-zA-Z0-9_.-]+")


def get(name, key=KEY, **extra):
    return {"Get": {"TableName": name, "Key": key, **extra}}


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
    user = f"transact-get-{uuid.uuid4().hex[:8]}"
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


def answer(client, items):
    status, body = client_post(client, "TransactGetItems", {"TransactItems": items})
    # SerializationException carries its text as "Message".
    return status, body.get("__type", "").split("#")[-1], body.get("message", body.get("Message"))


def test_the_control_request_is_denied(denied_client):
    assert answer(denied_client, [get("abc")])[:2] == (400, "AccessDeniedException")


@pytest.mark.parametrize(
    "items, expected",
    [
        ([get("ab")], ("ValidationException",
                       "1 validation error detected: Value 'ab' at 'transactItems.1.member.get."
                       "tableName' failed to satisfy constraint: Member must have length greater "
                       "than or equal to 3")),
        ([get("")], ("ValidationException",
                     "1 validation error detected: Value at 'TransactItems.0.member.Get.TableName' "
                     "failed to satisfy constraint: Member must have length greater than or equal "
                     "to 1")),
        ([get("bad name"), get(5)], ("SerializationException", NUMBER)),
        ([get("ab", ProjectionExpression=5)], ("SerializationException", NUMBER)),
        ([get("bad name"), {"Get": {"Key": KEY}}, get(5)], ("SerializationException", NUMBER)),
        ([get("abc"), get(5)], ("SerializationException", NUMBER)),
        ([get("abc")] * 100 + [get(5)], ("SerializationException", NUMBER)),
        ([get("bad name"), get("abc", {"pk": {"S": None}})], ("ValidationException", PATTERN)),
        ([get("bad name"), get("abc", {"pk": {"BOOL": "yes"}})], ("ValidationException", PATTERN)),
        ([get("bad name"), get("abc", {"pk": {"L": [{"NULL": "TRUE"}]}})],
         ("ValidationException", PATTERN)),
        ([get("bad name"), get("abc", {"pk": {"BOOL": "on"}})],
         ("SerializationException", "Unexpected token received from parser")),
    ],
    ids=["short", "empty", "pattern_number", "projection", "missing_ahead", "number", "count",
         "null", "bool_text", "null_text_in_list", "bool_token"],
)
def test_the_fault_is_answered_before_authorization(denied_client, items, expected):
    assert answer(denied_client, items) == (400, *expected)
