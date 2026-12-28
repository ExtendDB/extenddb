# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""aws:PrincipalArn of a role session is the role's ARN.

Measured on Amazon DynamoDB in us-east-1 on 2026-12-24, two samples each: a
role session calling GetItem on a table whose resource-based policy denies
dynamodb:GetItem under ArnEquals aws:PrincipalArn is refused
(AccessDeniedException "... with an explicit deny in a resource-based
policy") when the value is the role's ARN
(arn:aws:iam::<account>:role/<role>), and answered 200 when the value is the
session's STS ARN (arn:aws:sts::<account>:assumed-role/<role>/<session>) or
another role's ARN. ExtendDB has no resource-based policies, so these tests
put the same condition in the role's identity policy, where the key takes the
same value.

The AssumeRole trust path takes the same value for a caller that is a role
session: a trust policy conditioned on aws:PrincipalArn sees the caller's
role ARN.

Prerequisites:
  - extenddb running with `auth.provider = "builtin"` on EXTENDDB_TEST_ENDPOINT
  - Admin credentials in EXTENDDB_ADMIN_USER / EXTENDDB_ADMIN_PASSWORD
"""

from __future__ import annotations

import contextlib
import os
import uuid
from typing import Any

import boto3
import pytest
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from conftest import wait_for_active, wait_for_deleted
from management_helpers import ManagementClient

SESSION_NAME = "ss"
ALLOW_ALL = {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"}


def _require_auth_env() -> tuple[str, str, str]:
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not endpoint or not admin_user or not admin_pass:
        pytest.fail(
            "MISCONFIGURED: these tests require EXTENDDB_TEST_ENDPOINT, "
            "EXTENDDB_ADMIN_USER, and EXTENDDB_ADMIN_PASSWORD."
        )
    return endpoint, admin_user, admin_pass


def _make_client(endpoint_url: str, access_key: str, secret_key: str,
                 region: str, session_token: str | None = None) -> Any:
    kwargs: dict = dict(
        service_name="dynamodb",
        endpoint_url=endpoint_url,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        region_name=region,
        config=BotoConfig(retries={"max_attempts": 0}),
    )
    if session_token:
        kwargs["aws_session_token"] = session_token
    if endpoint_url.startswith("https://"):
        kwargs["verify"] = False
    return boto3.client(**kwargs)


def _policy(*statements: dict) -> dict:
    return {"Version": "2012-10-17", "Statement": list(statements)}


def _get_on(effect: str, op: str, value: str) -> dict:
    return {"Effect": effect, "Action": "dynamodb:GetItem", "Resource": "*",
            "Condition": {op: {"aws:PrincipalArn": value}}}


@pytest.fixture(scope="module")
def auth_env():
    return _require_auth_env()


@pytest.fixture(scope="module")
def mgmt(auth_env) -> ManagementClient:
    endpoint, admin_user, admin_pass = auth_env
    return ManagementClient(endpoint, admin_user, admin_pass)


@pytest.fixture(scope="module")
def region() -> str:
    return os.environ.get("AWS_DEFAULT_REGION", "us-east-1")


@pytest.fixture(scope="module")
def account_id(mgmt) -> str:
    acct_id = f"{uuid.uuid4().int % 10**12:012d}"
    resp = mgmt.create_account(acct_id, f"parn-{acct_id}")
    assert resp.status_code == 201, resp.text
    yield acct_id
    # The delete is refused while the account owns a table, so this assertion
    # reports a table that a test left behind.
    resp = mgmt.delete_account(acct_id)
    assert resp.status_code == 204, resp.text


class TestRoleSessionPrincipalArn:
    """A role session's requests and AssumeRole calls see the role's ARN."""

    @pytest.fixture(autouse=True)
    def setup(self, auth_env, mgmt, account_id, region):
        self.endpoint = auth_env[0]
        self.mgmt = mgmt
        self.account_id = account_id
        self.region = region
        # Each principal and table registers its delete as soon as it exists;
        # the stack runs them in reverse order, also when the test raised.
        with contextlib.ExitStack() as cleanup:
            self.cleanup = cleanup
            self._setup_caller_and_table()
            yield

    def _setup_caller_and_table(self) -> None:
        self.caller = f"parn-u-{uuid.uuid4().hex[:8]}"
        resp = self.mgmt.create_user(self.account_id, self.caller, "TestPass123!")
        assert resp.status_code == 201, resp.text
        self.cleanup.callback(self.mgmt.delete_user, self.account_id, self.caller)
        resp = self.mgmt.put_user_policy(self.account_id, self.caller, "p", _policy(ALLOW_ALL))
        assert resp.status_code == 204, resp.text
        resp = self.mgmt.create_access_key(self.account_id, self.caller)
        assert resp.status_code == 201, resp.text
        keys = resp.json()
        client = _make_client(self.endpoint, keys["access_key_id"],
                              keys["secret_access_key"], self.region)
        self.caller_arn = f"arn:aws:iam::{self.account_id}:user/{self.caller}"
        self.table = f"parn-{uuid.uuid4().hex[:8]}"
        client.create_table(
            TableName=self.table,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        self.cleanup.callback(self._delete_table, client, self.table)
        wait_for_active(client, self.table)
        client.put_item(TableName=self.table, Item={"pk": {"S": "k1"}, "v": {"S": "x"}})

    @staticmethod
    def _delete_table(client: Any, table: str) -> None:
        client.delete_table(TableName=table)
        wait_for_deleted(client, table)

    def _role(self, trust: dict, policy: dict | None = None) -> tuple[str, str]:
        role = f"parn-r-{uuid.uuid4().hex[:8]}"
        resp = self.mgmt.create_role(self.account_id, role, trust)
        assert resp.status_code == 201, resp.text
        self.cleanup.callback(self.mgmt.delete_role, self.account_id, role)
        if policy is not None:
            resp = self.mgmt.put_role_policy(self.account_id, role, "p", policy)
            assert resp.status_code == 204, resp.text
        return role, f"arn:aws:iam::{self.account_id}:role/{role}"

    def _session(self, policy_for_role_arn) -> tuple[Any, str, str]:
        """A session of a new role trusted by the caller, whose identity policy
        is `policy_for_role_arn(role_arn, session_arn)`. Returns the client, the
        role ARN and the session's STS ARN."""
        role = f"parn-r-{uuid.uuid4().hex[:8]}"
        role_arn = f"arn:aws:iam::{self.account_id}:role/{role}"
        session_arn = f"arn:aws:sts::{self.account_id}:assumed-role/{role}/{SESSION_NAME}"
        trust = _policy({"Effect": "Allow", "Principal": {"AWS": self.caller_arn},
                         "Action": "sts:AssumeRole"})
        resp = self.mgmt.create_role(self.account_id, role, trust)
        assert resp.status_code == 201, resp.text
        self.cleanup.callback(self.mgmt.delete_role, self.account_id, role)
        resp = self.mgmt.put_role_policy(
            self.account_id, role, "p", policy_for_role_arn(role_arn, session_arn))
        assert resp.status_code == 204, resp.text
        resp = self.mgmt.assume_role(self.account_id, role, self.caller_arn, SESSION_NAME)
        assert resp.status_code == 201, resp.text
        creds = resp.json()
        client = _make_client(self.endpoint, creds["access_key_id"],
                              creds["secret_access_key"], self.region,
                              session_token=creds["session_token"])
        return client, role_arn, session_arn

    def _get(self, client: Any) -> str:
        """`200` or the error code of a GetItem on the table."""
        try:
            client.get_item(TableName=self.table, Key={"pk": {"S": "k1"}})
        except ClientError as e:
            return e.response["Error"]["Code"]
        return "200"

    def test_deny_on_the_role_arn_refuses_the_session(self):
        client, _, session_arn = self._session(
            lambda role_arn, _s: _policy(ALLOW_ALL, _get_on("Deny", "ArnEquals", role_arn)))
        with pytest.raises(ClientError) as exc:
            client.get_item(TableName=self.table, Key={"pk": {"S": "k1"}})
        err = exc.value.response["Error"]
        assert err["Code"] == "AccessDeniedException"
        # The denial names the session by its STS ARN.
        assert err["Message"].startswith(f"User: {session_arn} is not authorized"), err
        assert err["Message"].endswith("with an explicit deny in an identity-based policy"), err

    def test_deny_on_the_session_arn_does_not_apply(self):
        client, _, _ = self._session(
            lambda _r, session_arn: _policy(ALLOW_ALL, _get_on("Deny", "ArnEquals", session_arn)))
        assert self._get(client) == "200"

    def test_deny_on_another_role_arn_does_not_apply(self):
        other = f"arn:aws:iam::{self.account_id}:role/parn-other"
        client, _, _ = self._session(
            lambda _r, _s: _policy(ALLOW_ALL, _get_on("Deny", "ArnEquals", other)))
        assert self._get(client) == "200"

    def test_allow_on_the_role_arn_grants_the_session(self):
        client, _, _ = self._session(
            lambda role_arn, _s: _policy(_get_on("Allow", "ArnEquals", role_arn)))
        assert self._get(client) == "200"

    def test_allow_on_the_session_arn_does_not_grant(self):
        client, _, _ = self._session(
            lambda _r, session_arn: _policy(_get_on("Allow", "ArnEquals", session_arn)))
        assert self._get(client) == "AccessDeniedException"

    def test_arn_like_role_wildcard_matches_the_session(self):
        pattern = f"arn:aws:iam::{self.account_id}:role/parn-r-*"
        client, _, _ = self._session(
            lambda _r, _s: _policy(ALLOW_ALL, _get_on("Deny", "ArnLike", pattern)))
        assert self._get(client) == "AccessDeniedException"

    def test_trust_policy_sees_the_role_arn_of_a_session_caller(self):
        # The first role's session is the caller of an AssumeRole on a second
        # role, whose trust policy trusts the account and conditions on
        # aws:PrincipalArn.
        _, first_arn = self._role(_policy({"Effect": "Allow",
                                           "Principal": {"AWS": self.caller_arn},
                                           "Action": "sts:AssumeRole"}))
        first = first_arn.rsplit("/", 1)[1]
        session_arn = f"arn:aws:sts::{self.account_id}:assumed-role/{first}/{SESSION_NAME}"

        def trust_on(value: str) -> dict:
            return _policy({"Effect": "Allow", "Principal": {"AWS": self.account_id},
                            "Action": "sts:AssumeRole",
                            "Condition": {"ArnEquals": {"aws:PrincipalArn": value}}})

        on_role, _ = self._role(trust_on(first_arn))
        on_session, _ = self._role(trust_on(session_arn))
        resp = self.mgmt.assume_role(self.account_id, on_role, session_arn, "chained")
        assert resp.status_code == 201, resp.text
        resp = self.mgmt.assume_role(self.account_id, on_session, session_arn, "chained")
        assert resp.status_code == 403, resp.text
