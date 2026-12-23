# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""`ListStreams` start ARNs and the IAM decision (#1333).

A start ARN whose table segment or label has a bad shape (a table segment
outside the pattern, or U+0000 in the table segment or the label) is answered
with `ValidationException` before the policy is read, so a caller the policy
denies sees the same answer as an admin. Two denied principals are covered:
a user with no policy, and a user with `dynamodb:*` allowed and
`dynamodb:ListStreams` denied.

A start ARN under 37 or over 1024 characters with a bad shape gets the length
sentence, with the `limit` sentence first beside `Limit` 0. A value outside
those bounds that has no bad shape (`xyz`, 1025 `x`) is not refused by the
server's gate and reaches the IAM decision first.
"""

from __future__ import annotations

import os
import uuid

import boto3
import botocore.config
import pytest
from botocore.exceptions import ClientError

from management_helpers import ManagementClient

NUL = "\u0000"
INVALID_STREAM_ARN = "Invalid StreamArn"
LIMIT = (
    "Value at 'limit' failed to satisfy constraint: "
    "Member must have value greater than or equal to 1"
)
MIN = (
    "Value at 'exclusiveStartStreamArn' failed to satisfy constraint: "
    "Member must have length greater than or equal to 37"
)
MAX = (
    "Value at 'exclusiveStartStreamArn' failed to satisfy constraint: "
    "Member must have length less than or equal to 1024"
)
LENGTH_37 = f"1 validation error detected: {MIN}"
LENGTH_1024 = f"1 validation error detected: {MAX}"
LIMIT_AND_37 = f"2 validation errors detected: {LIMIT}; {MIN}"
LIMIT_AND_1024 = f"2 validation errors detected: {LIMIT}; {MAX}"

SHORT = [
    "arn:aws:dynamodb:::table/ /stream/x",
    f"arn:aws:dynamodb:::table/{NUL}/stream/x",
    f"arn:aws:dynamodb:::table/t/stream/{NUL}",
]
LONG = [
    "arn:aws:dynamodb:::table/ " + " " * 1000 + "/stream/x",
    f"arn:aws:dynamodb:::table/a{NUL}b" + "c" * 1000 + "/stream/x",
    "arn:aws:dynamodb:::table/t" + "c" * 1000 + f"/stream/{NUL}",
]

# (row, start ARN, other members, ValidationException message)
ROWS = (
    [(f"short{i}", s, {}, LENGTH_37) for i, s in enumerate(SHORT)]
    + [(f"short{i} with TableName", s, {"TableName": "{table}"}, LENGTH_37) for i, s in enumerate(SHORT)]
    + [(f"short{i} with Limit 0", s, {"Limit": 0}, LIMIT_AND_37) for i, s in enumerate(SHORT)]
    + [(f"long{i}", s, {}, LENGTH_1024) for i, s in enumerate(LONG)]
    + [(f"long{i} with Limit 0", s, {"Limit": 0}, LIMIT_AND_1024) for i, s in enumerate(LONG)]
    # 37 to 1024 characters: the shape check, as before.
    + [("38 characters, blank table segment", "arn:aws:dynamodb:::table/ /stream/xyzw", {}, INVALID_STREAM_ARN)]
)


def _streams_client(endpoint: str, access_key: str, secret_key: str):
    kwargs = {
        "service_name": "dynamodbstreams",
        "endpoint_url": endpoint,
        "aws_access_key_id": access_key,
        "aws_secret_access_key": secret_key,
        "region_name": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
        "config": botocore.config.Config(
            parameter_validation=False, retries={"max_attempts": 0}
        ),
    }
    if endpoint.startswith("https://"):
        ca_cert = os.environ.get("EXTENDDB_CA_CERT", "")
        kwargs["verify"] = ca_cert if ca_cert else False
    return boto3.client(**kwargs)


@pytest.fixture(scope="module")
def mgmt() -> ManagementClient:
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    password = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not (endpoint and user and password):
        pytest.fail(
            "MISCONFIGURED: this test needs EXTENDDB_TEST_ENDPOINT, "
            "EXTENDDB_ADMIN_USER and EXTENDDB_ADMIN_PASSWORD"
        )
    return ManagementClient(endpoint, user, password)


@pytest.fixture(scope="module")
def account_id(mgmt) -> str:
    acct = f"{uuid.uuid4().int % 10**12:012d}"
    resp = mgmt.create_account(acct, f"test-{acct}")
    assert resp.status_code == 201, resp.text
    yield acct
    mgmt.delete_account(acct)


def _principal(mgmt, account_id: str, policy: dict | None):
    name = f"u-{uuid.uuid4().hex[:8]}"
    assert mgmt.create_user(account_id, name, "Pass123!").status_code == 201
    keys = mgmt.create_access_key(account_id, name).json()
    if policy is not None:
        assert mgmt.put_user_policy(account_id, name, "p", policy).status_code < 300
    return name, _streams_client(
        os.environ["EXTENDDB_TEST_ENDPOINT"], keys["access_key_id"], keys["secret_access_key"]
    )


@pytest.fixture(scope="module", params=["no policy", "allow all, deny ListStreams"])
def denied(request, mgmt, account_id):
    policy = None
    if request.param != "no policy":
        policy = {
            "Version": "2012-10-17",
            "Statement": [
                {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"},
                {"Effect": "Deny", "Action": "dynamodb:ListStreams", "Resource": "*"},
            ],
        }
    name, client = _principal(mgmt, account_id, policy)
    yield client
    mgmt.delete_user(account_id, name)


def _error(client, **params) -> dict:
    with pytest.raises(ClientError) as exc:
        client.list_streams(**params)
    resp = exc.value.response
    return {
        "code": resp["Error"]["Code"],
        "message": resp["Error"]["Message"],
        "status": resp["ResponseMetadata"]["HTTPStatusCode"],
    }


@pytest.mark.parametrize(("row", "start", "extra", "message"), ROWS, ids=[r[0] for r in ROWS])
def test_a_denied_caller_gets_the_validation_answer(denied, row, start, extra, message):
    params = {k: v.format(table="t367name") if isinstance(v, str) else v for k, v in extra.items()}
    err = _error(denied, ExclusiveStartStreamArn=start, **params)
    assert (err["status"], err["code"], err["message"]) == (400, "ValidationException", message)


@pytest.mark.parametrize("start", ["xyz", "x" * 1025])
def test_a_value_without_a_bad_shape_reaches_the_policy_first(denied, start):
    err = _error(denied, ExclusiveStartStreamArn=start)
    assert (err["status"], err["code"]) == (400, "AccessDeniedException"), err


def test_an_invalid_table_name_comes_first(denied):
    err = _error(denied, TableName="a", ExclusiveStartStreamArn=SHORT[0])
    assert err["code"] == "ValidationException", err
    assert "TableName must be at least 3 characters long" in err["message"], err
