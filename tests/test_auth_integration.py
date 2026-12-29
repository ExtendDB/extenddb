# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Phase 12i: SDK integration tests for extenddb auth.

Verifies that real AWS SDKs (boto3) work against extenddb with builtin auth.
Tests IBAC, RBAC patterns, error paths, and Mode 1 backward compat.

Prerequisites:
  - extenddb running with `auth.provider = "builtin"` on EXTENDDB_TEST_ENDPOINT
  - Admin credentials in EXTENDDB_ADMIN_USER / EXTENDDB_ADMIN_PASSWORD env vars
  - `extenddb init` has been run (encryption key + admin user exist)

Run:
  EXTENDDB_TEST_ENDPOINT=http://localhost:18443 \\
  EXTENDDB_ADMIN_USER=admin \\
  EXTENDDB_ADMIN_PASSWORD=<password> \\
  pytest tests/test_auth_integration.py -v

REQ-TEST-001, REQ-AUTH-001, REQ-AUTH-002
"""

from __future__ import annotations

import os
import uuid
from typing import Any

import boto3
import pytest
import requests
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from management_helpers import ManagementClient
from conftest import configured_backend, wait_for_active, wait_for_deleted
from raw_signed_request import signed_post
from test_table_operations import _catalog_connection, _placeholder
# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def _require_auth_env() -> tuple[str, str, str]:
    """Skip tests if auth environment is not configured."""
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not endpoint or not admin_user or not admin_pass:
        pytest.fail(
            "MISCONFIGURED: Auth integration tests require EXTENDDB_TEST_ENDPOINT, "
            "EXTENDDB_ADMIN_USER, and EXTENDDB_ADMIN_PASSWORD. "
            "These must be set by devtools/run-tests before test execution."
        )
    return endpoint, admin_user, admin_pass
@pytest.fixture(scope="module")
def auth_env():
    """Return (endpoint_url, admin_user, admin_password)."""
    return _require_auth_env()
@pytest.fixture(scope="module")
def mgmt(auth_env) -> ManagementClient:
    endpoint, admin_user, admin_pass = auth_env
    return ManagementClient(endpoint, admin_user, admin_pass)
@pytest.fixture(scope="module")
def account_id(mgmt) -> str:
    """Create a test account for the module, clean up after."""
    acct_id = f"{uuid.uuid4().int % 10**12:012d}"
    resp = mgmt.create_account(acct_id, f"test-{acct_id}")
    assert resp.status_code == 201, resp.text
    yield acct_id
    mgmt.delete_account(acct_id)
@pytest.fixture(scope="module")
def region() -> str:
    return os.environ.get("AWS_DEFAULT_REGION", "us-east-1")
def _make_dynamodb_client(endpoint_url: str, access_key: str, secret_key: str,
                          region: str, session_token: str | None = None) -> Any:
    """Create a boto3 DynamoDB client with explicit credentials."""
    kwargs: dict = dict(
        service_name="dynamodb",
        endpoint_url=endpoint_url,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        aws_session_token=session_token,
        region_name=region,
        config=BotoConfig(retries={"max_attempts": 0}),
    )
    # D4: Self-signed certs from ``extenddb init`` — disable SSL verification.
    if endpoint_url.startswith("https://"):
        kwargs["verify"] = False
    return boto3.client(**kwargs)
def _full_access_policy() -> dict:
    """Policy granting full DynamoDB access."""
    return {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": "dynamodb:*",
            "Resource": "*",
        }],
    }
def _readonly_policy() -> dict:
    """Policy granting read-only DynamoDB access."""
    return {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Action": [
                "dynamodb:GetItem",
                "dynamodb:Query",
                "dynamodb:Scan",
                "dynamodb:DescribeTable",
                "dynamodb:ListTables",
            ],
            "Resource": "*",
        }],
    }
# ---------------------------------------------------------------------------
# IBAC Tests — Identity-Based Access Control
# ---------------------------------------------------------------------------

class TestIBAC:
    """Test identity-based access control with user policies."""

    @pytest.fixture(autouse=True)
    def setup(self, auth_env, mgmt, account_id, region):
        self.endpoint = auth_env[0]
        self.mgmt = mgmt
        self.account_id = account_id
        self.region = region

    def _create_user_with_key(self, user_name, password="TestPass123!"):
        """Create an IAM user and access key, return (access_key, secret_key)."""
        resp = self.mgmt.create_user(self.account_id, user_name, password)
        assert resp.status_code == 201, resp.text
        resp = self.mgmt.create_access_key(self.account_id, user_name)
        assert resp.status_code == 201, resp.text
        creds = resp.json()
        return creds["access_key_id"], creds["secret_access_key"]

    def test_full_access_user_can_crud(self):
        """User with full DynamoDB access can create, put, get, delete."""
        user = f"full-{uuid.uuid4().hex[:8]}"
        ak, sk = self._create_user_with_key(user)
        resp = self.mgmt.put_user_policy(
            self.account_id, user, "full-access", _full_access_policy()
        )
        assert resp.status_code == 204, resp.text

        client = _make_dynamodb_client(self.endpoint, ak, sk, self.region)
        table_name = f"auth-test-{uuid.uuid4().hex[:8]}"

        try:
            # CreateTable
            client.create_table(
                TableName=table_name,
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                BillingMode="PAY_PER_REQUEST",
            )
            wait_for_active(client, table_name)
            # PutItem
            client.put_item(
                TableName=table_name,
                Item={"pk": {"S": "key1"}, "data": {"S": "value1"}},
            )
            # GetItem
            resp = client.get_item(
                TableName=table_name, Key={"pk": {"S": "key1"}}
            )
            assert resp["Item"]["data"]["S"] == "value1"
            # DeleteItem
            client.delete_item(
                TableName=table_name, Key={"pk": {"S": "key1"}}
            )
        finally:
            try:
                client.delete_table(TableName=table_name)
            except Exception:
                pass
            else:
                wait_for_deleted(client, table_name)
            self.mgmt.delete_user(self.account_id, user)

    def test_readonly_user_denied_write(self):
        """User with read-only policy is denied PutItem."""
        user = f"ro-{uuid.uuid4().hex[:8]}"
        ak, sk = self._create_user_with_key(user)
        resp = self.mgmt.put_user_policy(
            self.account_id, user, "readonly", _readonly_policy()
        )
        assert resp.status_code == 204, resp.text

        # Need a table to test against — create with admin-level user.
        admin_user = f"adm-{uuid.uuid4().hex[:8]}"
        admin_ak, admin_sk = self._create_user_with_key(admin_user)
        resp = self.mgmt.put_user_policy(
            self.account_id, admin_user, "full", _full_access_policy()
        )
        assert resp.status_code == 204, resp.text
        admin_client = _make_dynamodb_client(
            self.endpoint, admin_ak, admin_sk, self.region
        )
        table_name = f"auth-ro-{uuid.uuid4().hex[:8]}"

        try:
            admin_client.create_table(
                TableName=table_name,
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                BillingMode="PAY_PER_REQUEST",
            )
            wait_for_active(admin_client, table_name)

            ro_client = _make_dynamodb_client(self.endpoint, ak, sk, self.region)

            # GetItem should succeed (read-only allows it).
            ro_client.get_item(
                TableName=table_name, Key={"pk": {"S": "nonexistent"}}
            )

            # PutItem should be denied.
            with pytest.raises(ClientError) as exc_info:
                ro_client.put_item(
                    TableName=table_name,
                    Item={"pk": {"S": "key1"}, "data": {"S": "value1"}},
                )
            assert exc_info.value.response["Error"]["Code"] == "AccessDeniedException"
        finally:
            try:
                admin_client.delete_table(TableName=table_name)
            except Exception:
                pass
            else:
                wait_for_deleted(admin_client, table_name)
            self.mgmt.delete_user(self.account_id, user)
            self.mgmt.delete_user(self.account_id, admin_user)

    def test_no_policy_user_denied(self):
        """User with no policies is denied all operations (implicit deny)."""
        user = f"nopol-{uuid.uuid4().hex[:8]}"
        ak, sk = self._create_user_with_key(user)
        # No policy attached — only the default self-service policy exists.

        client = _make_dynamodb_client(self.endpoint, ak, sk, self.region)

        try:
            with pytest.raises(ClientError) as exc_info:
                client.list_tables()
            assert exc_info.value.response["Error"]["Code"] == "AccessDeniedException"
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_group_policy_grants_access(self):
        """User inherits permissions from group membership."""
        user = f"grp-{uuid.uuid4().hex[:8]}"
        group = f"devs-{uuid.uuid4().hex[:8]}"
        ak, sk = self._create_user_with_key(user)

        resp = self.mgmt.create_group(self.account_id, group)
        assert resp.status_code == 201, resp.text
        resp = self.mgmt.add_group_member(self.account_id, group, user)
        assert resp.status_code in (200, 201, 204), resp.text
        resp = self.mgmt.put_group_policy(
            self.account_id, group, "full-access", _full_access_policy()
        )
        assert resp.status_code == 204, resp.text

        client = _make_dynamodb_client(self.endpoint, ak, sk, self.region)
        # ListTables should succeed via group policy.
        try:
            resp = client.list_tables()
            assert "TableNames" in resp
        finally:
            self.mgmt.delete_user(self.account_id, user)
            self.mgmt.delete_group(self.account_id, group)

    def test_explicit_deny_overrides_allow(self):
        """Explicit Deny in one policy overrides Allow in another."""
        user = f"deny-{uuid.uuid4().hex[:8]}"
        ak, sk = self._create_user_with_key(user)

        # Allow all DynamoDB.
        resp = self.mgmt.put_user_policy(
            self.account_id, user, "allow-all", _full_access_policy()
        )
        assert resp.status_code == 204, resp.text
        # Explicit deny on PutItem.
        resp = self.mgmt.put_user_policy(
            self.account_id, user, "deny-put",
            {
                "Version": "2012-10-17",
                "Statement": [{
                    "Effect": "Deny",
                    "Action": "dynamodb:PutItem",
                    "Resource": "*",
                }],
            },
        )
        assert resp.status_code == 204, resp.text

        client = _make_dynamodb_client(self.endpoint, ak, sk, self.region)
        table_name = f"auth-deny-{uuid.uuid4().hex[:8]}"

        try:
            client.create_table(
                TableName=table_name,
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                BillingMode="PAY_PER_REQUEST",
            )
            wait_for_active(client, table_name)

            # PutItem denied despite Allow-all.
            with pytest.raises(ClientError) as exc_info:
                client.put_item(
                    TableName=table_name,
                    Item={"pk": {"S": "key1"}},
                )
            assert exc_info.value.response["Error"]["Code"] == "AccessDeniedException"

            # GetItem still allowed.
            client.get_item(
                TableName=table_name, Key={"pk": {"S": "nonexistent"}}
            )
        finally:
            try:
                client.delete_table(TableName=table_name)
            except Exception:
                pass
            else:
                wait_for_deleted(client, table_name)
            self.mgmt.delete_user(self.account_id, user)
# ---------------------------------------------------------------------------
# RBAC Tests — Role-Based Access Control
# ---------------------------------------------------------------------------

class TestRBAC:
    """Test role-based access control via AssumeRole temporary credentials."""

    @pytest.fixture(autouse=True)
    def setup(self, auth_env, mgmt, account_id, region):
        self.endpoint = auth_env[0]
        self.mgmt = mgmt
        self.account_id = account_id
        self.region = region

    def test_assume_role_with_full_access(self):
        """Temporary credentials from AssumeRole can perform DynamoDB ops."""
        role = f"role-{uuid.uuid4().hex[:8]}"
        user = f"caller-{uuid.uuid4().hex[:8]}"

        # Create a user to be the caller.
        resp = self.mgmt.create_user(self.account_id, user, "TestPass123!")
        assert resp.status_code == 201
        caller_arn = f"arn:aws:iam::{self.account_id}:user/{user}"

        # Create role with trust policy allowing the user.
        trust_policy = {
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"AWS": caller_arn},
                "Action": "sts:AssumeRole",
            }],
        }
        resp = self.mgmt.create_role(self.account_id, role, trust_policy)
        assert resp.status_code == 201, resp.text

        # Attach full DynamoDB access to the role.
        resp = self.mgmt.put_role_policy(
            self.account_id, role, "full-access", _full_access_policy()
        )
        assert resp.status_code == 204, resp.text

        # Assume the role.
        resp = self.mgmt.assume_role(
            self.account_id, role, caller_arn, "test-session"
        )
        assert resp.status_code == 201, resp.text
        creds = resp.json()

        client = _make_dynamodb_client(
            self.endpoint,
            creds["access_key_id"],
            creds["secret_access_key"],
            self.region,
            session_token=creds["session_token"],
        )

        table_name = f"auth-role-{uuid.uuid4().hex[:8]}"
        try:
            client.create_table(
                TableName=table_name,
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                BillingMode="PAY_PER_REQUEST",
            )
            wait_for_active(client, table_name)
            client.put_item(
                TableName=table_name,
                Item={"pk": {"S": "key1"}, "data": {"S": "role-data"}},
            )
            resp = client.get_item(
                TableName=table_name, Key={"pk": {"S": "key1"}}
            )
            assert resp["Item"]["data"]["S"] == "role-data"
        finally:
            try:
                client.delete_table(TableName=table_name)
            except Exception:
                pass
            else:
                wait_for_deleted(client, table_name)
            self.mgmt.delete_user(self.account_id, user)
            self.mgmt.delete_role(self.account_id, role)

    def test_assume_role_readonly_denies_write(self):
        """Role with read-only policy denies PutItem via temporary creds."""
        role = f"rorole-{uuid.uuid4().hex[:8]}"
        user = f"caller-{uuid.uuid4().hex[:8]}"
        admin_user = f"adm-{uuid.uuid4().hex[:8]}"

        # Create caller user.
        resp = self.mgmt.create_user(self.account_id, user, "TestPass123!")
        assert resp.status_code == 201
        caller_arn = f"arn:aws:iam::{self.account_id}:user/{user}"

        # Create admin user for table setup.
        resp = self.mgmt.create_user(self.account_id, admin_user, "TestPass123!")
        assert resp.status_code == 201
        resp = self.mgmt.create_access_key(self.account_id, admin_user)
        assert resp.status_code == 201, resp.text
        admin_creds = resp.json()
        resp = self.mgmt.put_user_policy(
            self.account_id, admin_user, "full", _full_access_policy()
        )
        assert resp.status_code == 204, resp.text

        # Create role with read-only policy.
        trust_policy = {
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"AWS": caller_arn},
                "Action": "sts:AssumeRole",
            }],
        }
        resp = self.mgmt.create_role(self.account_id, role, trust_policy)
        assert resp.status_code == 201
        resp = self.mgmt.put_role_policy(
            self.account_id, role, "readonly", _readonly_policy()
        )
        assert resp.status_code == 204, resp.text

        # Assume role.
        resp = self.mgmt.assume_role(
            self.account_id, role, caller_arn, "ro-session"
        )
        assert resp.status_code == 201
        creds = resp.json()

        admin_client = _make_dynamodb_client(
            self.endpoint, admin_creds["access_key_id"],
            admin_creds["secret_access_key"], self.region,
        )
        role_client = _make_dynamodb_client(
            self.endpoint, creds["access_key_id"],
            creds["secret_access_key"], self.region,
            session_token=creds["session_token"],
        )

        table_name = f"auth-rorole-{uuid.uuid4().hex[:8]}"
        try:
            admin_client.create_table(
                TableName=table_name,
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                BillingMode="PAY_PER_REQUEST",
            )
            wait_for_active(admin_client, table_name)

            # Read should work.
            role_client.get_item(
                TableName=table_name, Key={"pk": {"S": "x"}}
            )

            # Write should be denied.
            with pytest.raises(ClientError) as exc_info:
                role_client.put_item(
                    TableName=table_name,
                    Item={"pk": {"S": "key1"}},
                )
            assert exc_info.value.response["Error"]["Code"] == "AccessDeniedException"
        finally:
            try:
                admin_client.delete_table(TableName=table_name)
            except Exception:
                pass
            else:
                wait_for_deleted(admin_client, table_name)
            self.mgmt.delete_user(self.account_id, user)
            self.mgmt.delete_user(self.account_id, admin_user)
            self.mgmt.delete_role(self.account_id, role)

    def test_assume_role_wrong_session_token_rejected(self):
        """A mismatched X-Amz-Security-Token is rejected even with a valid
        signature; the correct token authenticates. Regression: the session
        token is compared in constant time and enforced after signature
        verification."""
        role = f"tokrole-{uuid.uuid4().hex[:8]}"
        user = f"caller-{uuid.uuid4().hex[:8]}"

        resp = self.mgmt.create_user(self.account_id, user, "TestPass123!")
        assert resp.status_code == 201
        caller_arn = f"arn:aws:iam::{self.account_id}:user/{user}"

        trust_policy = {
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Principal": {"AWS": caller_arn},
                "Action": "sts:AssumeRole",
            }],
        }
        resp = self.mgmt.create_role(self.account_id, role, trust_policy)
        assert resp.status_code == 201, resp.text
        resp = self.mgmt.put_role_policy(
            self.account_id, role, "full-access", _full_access_policy()
        )
        assert resp.status_code == 204, resp.text

        resp = self.mgmt.assume_role(
            self.account_id, role, caller_arn, "tok-session"
        )
        assert resp.status_code == 201, resp.text
        creds = resp.json()

        try:
            # Positive control: the correct session token authenticates.
            good = _make_dynamodb_client(
                self.endpoint,
                creds["access_key_id"],
                creds["secret_access_key"],
                self.region,
                session_token=creds["session_token"],
            )
            good.list_tables()

            # Same access key + secret (so the SigV4 signature is valid), but a
            # different value in X-Amz-Security-Token. The server must reject it
            # with UnrecognizedClientException, not accept it or 500.
            bad = _make_dynamodb_client(
                self.endpoint,
                creds["access_key_id"],
                creds["secret_access_key"],
                self.region,
                session_token="FwoGZXIvYXdzEBmismatchedSessionToken0123456789ABCDEF",
            )
            with pytest.raises(ClientError) as exc_info:
                bad.list_tables()
            err = exc_info.value.response["Error"]
            msg = err.get("Message", "")
            assert (
                "security token" in msg.lower() or "invalid" in msg.lower()
            ), f"expected security-token rejection, got: {err}"
        finally:
            self.mgmt.delete_user(self.account_id, user)
            self.mgmt.delete_role(self.account_id, role)

    # DynamoDB answers a request signed with session credentials that have
    # expired with HTTP 400 and the body below (measured 2026-12-10 and
    # 2026-12-19, each request twice). A session lasts 900 s or more, so the
    # test writes a past expiry into the catalog, which it can do on
    # PostgreSQL and SQLite.
    @pytest.mark.parametrize("operation,body", [
        ("ListTables", {"Limit": 1}),
        ("DescribeTable", {"TableName": "no-such-table"}),
    ])
    def test_expired_session_token_is_refused(self, operation, body):
        backend = configured_backend()
        if backend not in ("postgres", "sqlite"):
            pytest.skip(f"backend {backend!r}: the test writes the session expiry into a PostgreSQL or SQLite catalog")
        role = f"exprole-{uuid.uuid4().hex[:8]}"
        caller_arn = f"arn:aws:iam::{self.account_id}:user/caller"
        trust_policy = {
            "Version": "2012-10-17",
            "Statement": [{"Effect": "Allow", "Principal": {"AWS": caller_arn}, "Action": "sts:AssumeRole"}],
        }
        resp = self.mgmt.create_role(self.account_id, role, trust_policy)
        assert resp.status_code == 201, resp.text
        try:
            resp = self.mgmt.assume_role(self.account_id, role, caller_arn, "expired-session")
            assert resp.status_code == 201, resp.text
            creds = resp.json()
            past = (
                "NOW() - INTERVAL '1 hour'"
                if backend == "postgres"
                else "strftime('%Y-%m-%dT%H:%M:%fZ', 'now', '-1 hour')"
            )
            with _catalog_connection(backend) as catalog:
                cur = catalog.cursor()
                cur.execute(
                    f"UPDATE iam_sessions SET expires_at = {past} WHERE access_key_id = {_placeholder(backend)}",
                    (creds["access_key_id"],),
                )
                assert cur.rowcount == 1, "the session has one catalog row"
            resp = signed_post(
                self.endpoint, creds["access_key_id"], creds["secret_access_key"], self.region,
                operation, body, creds["session_token"],
            )
            assert resp.status_code == 400, resp.text
            assert resp.json() == {
                "__type": "com.amazon.coral.service#ExpiredTokenException",
                "message": "The security token included in the request is expired",
            }
            # An absent token header gets the invalid-token answer with a
            # trailing period; an empty or whitespace-only header gets the
            # no-period message. Neither gets ExpiredTokenException.
            for token_header, message in [
                (None, "The security token included in the request is invalid."),
                ("", "The security token included in the request is invalid"),
                (" ", "The security token included in the request is invalid"),
            ]:
                resp = signed_post(
                    self.endpoint, creds["access_key_id"], creds["secret_access_key"], self.region,
                    operation, body, creds["session_token"], token_header=token_header,
                )
                assert resp.status_code == 400, resp.text
                assert resp.json() == {
                    "__type": "com.amazon.coral.service#UnrecognizedClientException",
                    "message": message,
                }, f"token header {token_header!r}"
        finally:
            self.mgmt.delete_role(self.account_id, role)
# ---------------------------------------------------------------------------
# Error Path Tests
# ---------------------------------------------------------------------------

class TestAuthErrors:
    """Test auth error responses match DynamoDB format."""

    @pytest.fixture(autouse=True)
    def setup(self, auth_env, mgmt, account_id, region):
        self.endpoint = auth_env[0]
        self.mgmt = mgmt
        self.account_id = account_id
        self.region = region

    def test_invalid_access_key(self):
        """Bogus access key returns UnrecognizedClientException."""
        client = _make_dynamodb_client(
            self.endpoint, "AKIAXXXXXXXXXXXXXXXX", "fakesecret" * 4, self.region
        )
        with pytest.raises(ClientError) as exc_info:
            client.list_tables()
        err = exc_info.value.response["Error"]["Code"]
        assert err in (
            "UnrecognizedClientException",
            "InvalidSignatureException",
        )

    def test_wrong_secret_key(self):
        """Valid access key with wrong secret returns UnrecognizedClientException."""
        user = f"badsec-{uuid.uuid4().hex[:8]}"
        resp = self.mgmt.create_user(self.account_id, user, "TestPass123!")
        assert resp.status_code == 201
        resp = self.mgmt.create_access_key(self.account_id, user)
        creds = resp.json()

        client = _make_dynamodb_client(
            self.endpoint, creds["access_key_id"],
            "wrongsecretwrongsecretwrongsecretwrongse!", self.region,
        )
        try:
            with pytest.raises(ClientError) as exc_info:
                client.list_tables()
            err = exc_info.value.response["Error"]["Code"]
            assert err in (
                "UnrecognizedClientException",
                "InvalidSignatureException",
            )
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_single_char_typo_secret_key(self):
        """Single-character typo in secret key is rejected (SigV4 fidelity).

        Per human requirement: even a minimal change in the secret key must
        produce a completely different signature and be rejected. This verifies
        that SigV4 signature verification is precise, not approximate.
        """
        user = f"typo-{uuid.uuid4().hex[:8]}"
        resp = self.mgmt.create_user(self.account_id, user, "TestPass123!")
        assert resp.status_code == 201, resp.text
        resp = self.mgmt.create_access_key(self.account_id, user)
        assert resp.status_code == 201, resp.text
        creds = resp.json()

        real_secret = creds["secret_access_key"]

        # First: verify the real secret works.
        good_client = _make_dynamodb_client(
            self.endpoint, creds["access_key_id"], real_secret, self.region,
        )
        resp = self.mgmt.put_user_policy(
            self.account_id, user, "full", _full_access_policy()
        )
        assert resp.status_code == 204, resp.text

        try:
            good_resp = good_client.list_tables()
            assert "TableNames" in good_resp

            # Now: flip exactly one character in the secret key.
            chars = list(real_secret)
            chars[0] = "A" if chars[0] != "A" else "B"
            bad_secret = "".join(chars)
            assert bad_secret != real_secret

            bad_client = _make_dynamodb_client(
                self.endpoint, creds["access_key_id"], bad_secret, self.region,
            )
            with pytest.raises(ClientError) as exc_info:
                bad_client.list_tables()
            err = exc_info.value.response["Error"]["Code"]
            assert err in (
                "UnrecognizedClientException",
                "InvalidSignatureException",
            )
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_access_denied_message_format(self):
        """AccessDeniedException message includes ARN and action."""
        user = f"denied-{uuid.uuid4().hex[:8]}"
        resp = self.mgmt.create_user(self.account_id, user, "TestPass123!")
        assert resp.status_code == 201
        resp = self.mgmt.create_access_key(self.account_id, user)
        creds = resp.json()
        # No policy — implicit deny.

        client = _make_dynamodb_client(
            self.endpoint, creds["access_key_id"],
            creds["secret_access_key"], self.region,
        )
        try:
            with pytest.raises(ClientError) as exc_info:
                client.list_tables()
            err = exc_info.value.response["Error"]
            assert err["Code"] == "AccessDeniedException"
            # Message should contain the user ARN and the action.
            msg = err.get("Message", "")
            assert "is not authorized to perform" in msg
            assert "dynamodb:" in msg
        finally:
            self.mgmt.delete_user(self.account_id, user)

    # DynamoDB answers each of these unsigned requests with HTTP 400 and the
    # body below, whose X-Amz-Crc32 is 2088342776 (measured 2026-11-21).
    @pytest.mark.parametrize("operation,content_type,body", [
        ("ListTables", "application/x-amz-json-1.0", {"Limit": 1}),
        ("ListTables", "application/json", {"Limit": 1}),
        ("DescribeTable", "application/x-amz-json-1.0", {"TableName": "no-such-table"}),
        ("GetItem", "application/x-amz-json-1.0",
         {"TableName": "no-such-table", "Key": {"k": {"S": "a"}}}),
    ])
    def test_missing_auth_header(self, operation, content_type, body):
        # Use a raw HTTP request to avoid boto3 adding auth.
        resp = requests.post(
            self.endpoint,
            headers={
                "Content-Type": content_type,
                "X-Amz-Target": f"DynamoDB_20120810.{operation}",
            },
            json=body,
            timeout=30,
            verify=not self.endpoint.startswith("https://"),
        )
        assert resp.status_code == 400, resp.text
        assert resp.json() == {
            "__type": "com.amazon.coral.service#MissingAuthenticationTokenException",
            "message": "Request is missing Authentication Token",
        }
        assert resp.headers["X-Amz-Crc32"] == "2088342776"
# ---------------------------------------------------------------------------
# Mode 1 Backward Compatibility
# ---------------------------------------------------------------------------

class TestMode1Compat:
    """Verify that unauthenticated requests are REJECTED.

    When extenddb runs with auth.provider = 'builtin' (the shipped default),
    requests using placeholder/fake credentials must be denied. If they are
    accepted, auth enforcement is broken.
    """

    @pytest.fixture(autouse=True)
    def setup(self):
        self.endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
        self.region = os.environ.get("AWS_DEFAULT_REGION", "us-east-1")

    def test_unauthenticated_list_tables_rejected(self):
        """Placeholder credentials must be rejected for ListTables."""
        client = _make_dynamodb_client(
            self.endpoint, "local-dev-key", "local-dev-secret", self.region
        )
        with pytest.raises(ClientError) as exc_info:
            client.list_tables()
        err = exc_info.value.response["Error"]
        assert err["Code"] in ("UnrecognizedClientException", "InvalidSignatureException", "AccessDeniedException")

    def test_unauthenticated_create_table_rejected(self):
        """Placeholder credentials must be rejected for CreateTable."""
        client = _make_dynamodb_client(
            self.endpoint, "local-dev-key", "local-dev-secret", self.region
        )
        with pytest.raises(ClientError) as exc_info:
            client.create_table(
                TableName=f"mode1-{uuid.uuid4().hex[:8]}",
                AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
                KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
                BillingMode="PAY_PER_REQUEST",
            )
        err = exc_info.value.response["Error"]
        assert err["Code"] in ("UnrecognizedClientException", "InvalidSignatureException", "AccessDeniedException")


# ---------------------------------------------------------------------------
# Trust policy Deny evaluation and write-time validation
# ---------------------------------------------------------------------------

# Expected outcomes match live IAM and STS. The assume
# endpoint returns 201 when the trust policy grants assumption and 403 when it
# denies. create_role returns 400 when the trust document is one IAM rejects.

ALLOW = 201
DENY = 403
REJECT = 400


def _trust(*statements: dict) -> dict:
    return {"Version": "2012-10-17", "Statement": list(statements)}


def _stmt(effect: str, principal, action="sts:AssumeRole", condition=None, key="Principal") -> dict:
    s: dict[str, Any] = {"Effect": effect, key: principal, "Action": action}
    if condition is not None:
        s["Condition"] = condition
    return s


class TestTrustPolicyDeny:
    """Trust-policy Deny evaluation matches live IAM, on every backend."""

    @pytest.fixture(autouse=True)
    def setup(self, auth_env, mgmt, account_id, region):
        self.endpoint = auth_env[0]
        self.mgmt = mgmt
        self.account_id = account_id
        self.region = region

    def _caller(self, tags: dict[str, str] | None = None) -> tuple[str, str]:
        user = f"bbc-{uuid.uuid4().hex[:8]}"
        resp = self.mgmt.create_user(self.account_id, user, "TestPass123!")
        assert resp.status_code == 201, resp.text
        if tags:
            resp = self.mgmt.tag_user(self.account_id, user, tags)
            assert resp.status_code in (200, 201, 204), resp.text
        return user, f"arn:aws:iam::{self.account_id}:user/{user}"

    def _assume(self, trust: dict, caller_arn: str, **assume_kwargs) -> int:
        role = f"bbr-{uuid.uuid4().hex[:8]}"
        resp = self.mgmt.create_role(self.account_id, role, trust)
        assert resp.status_code == 201, f"create_role: {resp.status_code} {resp.text}"
        try:
            resp = self.mgmt.assume_role(
                self.account_id, role, caller_arn, "bb-session", **assume_kwargs
            )
            return resp.status_code
        finally:
            self.mgmt.delete_role(self.account_id, role)

    def test_deny_overrides_allow_both_orders(self):
        user, arn = self._caller()
        try:
            allow_then_deny = _trust(_stmt("Allow", {"AWS": "*"}), _stmt("Deny", {"AWS": arn}))
            assert self._assume(allow_then_deny, arn) == DENY
            deny_then_allow = _trust(_stmt("Deny", {"AWS": arn}), _stmt("Allow", {"AWS": "*"}))
            assert self._assume(deny_then_allow, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_deny_other_principal_does_not_block(self):
        user, arn = self._caller()
        other = f"arn:aws:iam::{self.account_id}:user/someone-else"
        try:
            trust = _trust(_stmt("Allow", {"AWS": "*"}), _stmt("Deny", {"AWS": other}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_tag_deny_matches_blocks(self):
        # Exercises the caller-tag lookup in the store (all backends).
        user, arn = self._caller(tags={"team": "contractors"})
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": arn},
                      condition={"StringEquals": {"aws:PrincipalTag/team": "contractors"}}),
            )
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_tag_deny_no_match_allows(self):
        # The tag resolves to "contractors", so a Deny gated on "employees" is
        # inert and the Allow grants. If the store tag lookup were broken the
        # tag would resolve to nothing and this would still allow, so pair it
        # with test_tag_deny_matches_blocks.
        user, arn = self._caller(tags={"team": "contractors"})
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": arn},
                      condition={"StringEquals": {"aws:PrincipalTag/team": "employees"}}),
            )
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_external_id_notequals_deny_blocks_when_absent(self):
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": arn},
                      condition={"StringNotEquals": {"sts:ExternalId": "secret"}}),
            )
            assert self._assume(trust, arn) == DENY
            # Presenting the matching external id lifts the Deny.
            role = f"bbr-{uuid.uuid4().hex[:8]}"
            resp = self.mgmt.create_role(self.account_id, role, trust)
            assert resp.status_code == 201, resp.text
            try:
                # external_id is a separate assume parameter.
                r2 = requests.post(
                    f"{self.mgmt.base_url}/accounts/{self.account_id}/roles/{role}/assume",
                    json={"caller_arn": arn, "session_name": "bb-session",
                          "duration_seconds": 3600, "external_id": "secret"},
                    auth=self.mgmt.admin_auth, timeout=30, verify=self.mgmt.verify,
                )
                assert r2.status_code == ALLOW, r2.text
            finally:
                self.mgmt.delete_role(self.account_id, role)
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_account_root_principal_deny_blocks(self):
        user, arn = self._caller()
        root = f"arn:aws:iam::{self.account_id}:root"
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn}), _stmt("Deny", {"AWS": root}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_bare_account_id_principal_deny_blocks(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn}), _stmt("Deny", {"AWS": self.account_id}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_deny_tagsession_only_allows_plain_assume(self):
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": arn}, action="sts:TagSession"),
            )
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_session_tags_without_tagsession_denied(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn}))
            assert self._assume(trust, arn, session_tags={"env": "dev"}) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_session_tags_with_tagsession_allowed(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn}, action=["sts:AssumeRole", "sts:TagSession"]))
            assert self._assume(trust, arn, session_tags={"env": "dev"}) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_lowercase_deny_enforced(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": "*"}), _stmt("deny", {"AWS": arn}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_single_object_statement_allows(self):
        user, arn = self._caller()
        try:
            trust = {"Version": "2012-10-17", "Statement": _stmt("Allow", {"AWS": arn})}
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    # -- Resolved caller-identity keys: aws:PrincipalArn / aws:PrincipalAccount

    def test_deny_principalarn_eq_self_blocks(self):
        # A Deny on a broad principal gated on the caller's own ARN blocks.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": "*"},
                      condition={"StringEquals": {"aws:PrincipalArn": arn}}),
            )
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_deny_principalarn_notequals_self_does_not_block(self):
        # StringNotEquals on the caller's own ARN is false, so the Deny is inert.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": "*"},
                      condition={"StringNotEquals": {"aws:PrincipalArn": arn}}),
            )
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_allow_gate_principalarn_grants(self):
        # Restrict a broad principal to one ARN: the matching caller is granted.
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": "*"},
                                 condition={"StringEquals": {"aws:PrincipalArn": arn}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_allow_gate_principalaccount_grants(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": "*"},
                                 condition={"StringEquals": {"aws:PrincipalAccount": self.account_id}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_deny_principalaccount_notequals_in_account_does_not_block(self):
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": "*"},
                      condition={"StringNotEquals": {"aws:PrincipalAccount": self.account_id}}),
            )
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    # -- Resolved session-tag keys: aws:RequestTag/* and aws:TagKeys ---------

    def test_deny_requesttag_match_blocks(self):
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}, action=["sts:AssumeRole", "sts:TagSession"]),
                _stmt("Deny", {"AWS": arn}, action=["sts:AssumeRole", "sts:TagSession"],
                      condition={"StringEquals": {"aws:RequestTag/env": "prod"}}),
            )
            assert self._assume(trust, arn, session_tags={"env": "prod"}) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_allow_gate_requesttag_grants(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn}, action=["sts:AssumeRole", "sts:TagSession"],
                                 condition={"StringEquals": {"aws:RequestTag/env": "dev"}}))
            assert self._assume(trust, arn, session_tags={"env": "dev"}) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_deny_tagkeys_foranyvalue_blocks(self):
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}, action=["sts:AssumeRole", "sts:TagSession"]),
                _stmt("Deny", {"AWS": arn}, action=["sts:AssumeRole", "sts:TagSession"],
                      condition={"ForAnyValue:StringEquals": {"aws:TagKeys": "env"}}),
            )
            assert self._assume(trust, arn, session_tags={"env": "prod"}) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    # -- Case 3: a key STS populates but ExtendDB cannot resolve (fail closed)

    def test_deny_on_absent_org_key_does_not_block(self):
        # An ExtendDB account is a standalone AWS account, so aws:PrincipalOrgID
        # is absent; StringEquals on an absent key does not match, so the Deny is
        # inert and assumption is allowed. Matches live IAM for a standalone
        # account.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": "*"},
                      condition={"StringEquals": {"aws:PrincipalOrgID": "o-example1"}}),
            )
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_allow_gate_on_absent_org_key_does_not_grant(self):
        # An Allow gated solely on aws:PrincipalOrgID does not grant: the key is
        # absent for a standalone account, so the positive operator does not
        # match. Matches live IAM for a standalone account.
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": "*"},
                                 condition={"StringEquals": {"aws:PrincipalOrgID": "o-example1"}}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_deny_negated_on_absent_org_key_blocks(self):
        # StringNotEquals on an absent organization key matches (the negated
        # operator on an absent single-valued key), so the Deny applies and
        # blocks. Matches live IAM for a standalone account.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": "*"},
                      condition={"StringNotEquals": {"aws:PrincipalOrgID": "o-example1"}}),
            )
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    # -- Round three keys on the trust path (measured live) --

    def test_sourceip_loopback_grants(self):
        # The AssumeRole call arrives over the IPv4 loopback, so aws:SourceIp is
        # 127.0.0.1 and IpAddress on the loopback grants.
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"IpAddress": {"aws:SourceIp": "127.0.0.1/32"}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_sourceip_other_range_does_not_grant(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"IpAddress": {"aws:SourceIp": "10.0.0.0/8"}}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_notipaddress_deny_blocks_caller_outside_range(self):
        # Deny unless the caller is inside 10.0.0.0/8. The loopback caller is
        # outside it, so NotIpAddress matches and the Deny blocks.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": "*"},
                      condition={"NotIpAddress": {"aws:SourceIp": "10.0.0.0/8"}}),
            )
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_useragent_stringlike_grants(self):
        # The management client's User-Agent is python-requests.
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringLike": {"aws:UserAgent": "*requests*"}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_useragent_stringlike_no_match_does_not_grant(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringLike": {"aws:UserAgent": "*ZZZNoSuchAgentZZZ*"}}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_userid_like_aida_grants(self):
        # The caller is an IAM user, so aws:userid begins with AIDA.
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringLike": {"aws:userid": "AIDA*"}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_userid_present_null_true_does_not_grant(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"Null": {"aws:userid": "true"}}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    # -- Tag key is resolved case-insensitively (stored `Team`, policy `team`) --

    def test_tag_key_case_insensitive_positive_deny_blocks(self):
        user, arn = self._caller(tags={"Team": "contractors"})
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": arn},
                      condition={"StringEquals": {"aws:PrincipalTag/team": "contractors"}}),
            )
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_tag_key_case_insensitive_positive_allow_grants(self):
        user, arn = self._caller(tags={"Team": "contractors"})
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringEquals": {"aws:PrincipalTag/team": "contractors"}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_tag_key_case_insensitive_negated_allow_does_not_overgrant(self):
        # The tag resolves case-insensitively to "contractors", so StringNotEquals
        # is false and the Allow does not grant. If the key were matched
        # case-sensitively the tag would read as absent, the negated-absent rule
        # would fire, and the excluded contractor would be granted.
        user, arn = self._caller(tags={"Team": "contractors"})
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringNotEquals": {"aws:PrincipalTag/team": "contractors"}}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_tag_key_case_insensitive_negated_deny_does_not_overdeny(self):
        # StringNotEquals is false on the resolved tag, so the Deny is inert and
        # the Allow grants. Case-sensitive matching would over-deny here.
        user, arn = self._caller(tags={"Team": "contractors"})
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": arn},
                      condition={"StringNotEquals": {"aws:PrincipalTag/team": "contractors"}}),
            )
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    # -- Condition key NAMES are resolved case-insensitively ----------

    def test_keyname_case_insensitive_principaltype_lowercase_grants(self):
        # aws:principaltype (lower) resolves like aws:PrincipalType; the caller
        # is a user, so the gated Allow grants. Matches live STS.
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringEquals": {"aws:principaltype": "User"}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_keyname_case_insensitive_principaltype_deny_lowercase_blocks(self):
        # A Deny gated on a miscased key must still be enforced: aws:principaltype
        # resolves to User, so the Deny applies. A case-sensitive lookup would
        # drop the Deny and grant.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": "*"}),
                _stmt("Deny", {"AWS": arn},
                      condition={"StringEquals": {"aws:principaltype": "User"}}),
            )
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_keyname_case_insensitive_securetransport_lowercase_guard(self):
        # aws:securetransport (lower) resolves to true over TLS, so the Deny on
        # =false is inert and the Allow grants.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": "*"},
                      condition={"Bool": {"aws:securetransport": "false"}}),
            )
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_keyname_case_insensitive_principaltag_prefix_lowercase(self):
        # The tag prefix aws:principaltag/ (lower) resolves like aws:PrincipalTag/.
        user, arn = self._caller(tags={"Team": "contractors"})
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringEquals": {"aws:principaltag/team": "contractors"}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_keyname_case_insensitive_externalid_lowercase(self):
        # sts:externalid (lower) resolves like sts:ExternalId. Deny unless the
        # external id equals secret; with the matching id the Deny is inert.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": arn},
                      condition={"StringNotEquals": {"sts:externalid": "secret"}}),
            )
            role = f"bbr-{uuid.uuid4().hex[:8]}"
            resp = self.mgmt.create_role(self.account_id, role, trust)
            assert resp.status_code == 201, resp.text
            try:
                with_id = self.mgmt.assume_role(
                    self.account_id, role, arn, "bb-session", external_id="secret")
                assert with_id.status_code == ALLOW, with_id.text
                no_id = self.mgmt.assume_role(self.account_id, role, arn, "bb-session")
                assert no_id.status_code == DENY, no_id.text
            finally:
                self.mgmt.delete_role(self.account_id, role)
        finally:
            self.mgmt.delete_user(self.account_id, user)

    # -- Resolved request-wide keys on the trust path (T8) ------------------

    def test_trust_folding_rolesessionname_key_does_not_grant(self):
        # The trust path matches ASCII-case only (no Unicode folding). The
        # key "sts:RoleSe\u00dfionName" (sharp s) case-folds to
        # "sts:rolesessionname", the real key, so under Unicode folding an Allow
        # gated on it would match the session name "bb-session" and grant. On
        # the ASCII-only path the key reads absent, the Allow does not fire, and
        # the assume is denied, matching live STS. This folds to a real key, so
        # it fails on a folding build and passes here (unlike the old sharp-s
        # SecureTransport key, which folds to "...transsport" and never matched).
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringEquals": {
                                     "sts:RoleSe\u00dfionName": "bb-session"}}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_trust_folding_principaltag_key_does_not_grant(self):
        # Companion row: "aws:PrincipalTag/cla\u00df" folds to
        # "aws:PrincipalTag/class". The caller is tagged class=prod, so under
        # Unicode folding an Allow gated on it would match and grant; on the
        # ASCII-only path the key reads absent and the assume is denied.
        user, arn = self._caller(tags={"class": "prod"})
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringEquals": {
                                     "aws:PrincipalTag/cla\u00df": "prod"}}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_trust_rejects_char_above_latin1(self):
        # The service will not store a trust policy with a code point above
        # U+00FF (CreateRole InternalFailure); ExtendDB rejects it at create.
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringEquals": {"aws:Reque\u0100edRegion": "us-east-1"}}))
            role = f"bbr-{uuid.uuid4().hex[:8]}"
            resp = self.mgmt.create_role(self.account_id, role, trust)
            if resp.status_code == 201:
                self.mgmt.delete_role(self.account_id, role)
            assert resp.status_code == REJECT, resp.text
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_rolesessionname_deny_blocks_matching_session(self):
        # _assume uses session name "bb-session". A Deny gated on
        # sts:RoleSessionName=bb-session must block. Before the fix the key was
        # absent and the Deny was dropped (assume granted).
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": arn},
                      condition={"StringEquals": {"sts:RoleSessionName": "bb-session"}}),
            )
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_rolesessionname_deny_other_does_not_block(self):
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": arn},
                      condition={"StringEquals": {"sts:RoleSessionName": "other-name"}}),
            )
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_rolesessionname_allow_gate_grants_matching_session(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringEquals": {"sts:RoleSessionName": "bb-session"}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_tls_guard_does_not_block_over_tls(self):
        # Allow, plus Deny if Bool aws:SecureTransport=false. The call is over
        # TLS so SecureTransport is true, the deny does not fire, assumption is
        # granted. Live STS: ALLOW. Round one failed closed on this guard.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": "*"},
                      condition={"Bool": {"aws:SecureTransport": "false"}}),
            )
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_secure_transport_true_grants(self):
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"Bool": {"aws:SecureTransport": "true"}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_principaltype_user_grants(self):
        # The caller is an IAM user, so aws:PrincipalType is User. Live STS: ALLOW.
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringEquals": {"aws:PrincipalType": "User"}}))
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_principaltype_assumedrole_does_not_grant(self):
        # The caller is a user, so PrincipalType=AssumedRole does not match and
        # the gated Allow does not grant. Live STS: DENY.
        user, arn = self._caller()
        try:
            trust = _trust(_stmt("Allow", {"AWS": arn},
                                 condition={"StringEquals": {"aws:PrincipalType": "AssumedRole"}}))
            assert self._assume(trust, arn) == DENY
        finally:
            self.mgmt.delete_user(self.account_id, user)

    def test_string_not_equals_ignore_case_external_id(self):
        # StringNotEqualsIgnoreCase is implemented, so a matching external id
        # (any case) makes the condition false and the Deny inert; an absent
        # external id matches the negated operator and the Deny blocks.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": arn},
                      condition={"StringNotEqualsIgnoreCase": {"sts:ExternalId": "secret"}}),
            )
            role = f"bbr-{uuid.uuid4().hex[:8]}"
            resp = self.mgmt.create_role(self.account_id, role, trust)
            assert resp.status_code == 201, resp.text
            try:
                r = requests.post(
                    f"{self.mgmt.base_url}/accounts/{self.account_id}/roles/{role}/assume",
                    json={"caller_arn": arn, "session_name": "bb-session",
                          "duration_seconds": 3600, "external_id": "SECRET"},
                    auth=self.mgmt.admin_auth, timeout=30, verify=self.mgmt.verify,
                )
                assert r.status_code == ALLOW, r.text
                assert self.mgmt.assume_role(
                    self.account_id, role, arn, "bb-session").status_code == DENY
            finally:
                self.mgmt.delete_role(self.account_id, role)
        finally:
            self.mgmt.delete_user(self.account_id, user)

    @pytest.mark.parametrize("trust", [
        _trust(_stmt("Allow", "arn:aws:iam::111122223333:user/x")),  # bare string ARN / non-object
        _trust({"Principal": {"AWS": "arn:aws:iam::111122223333:user/x"}, "Action": "sts:AssumeRole"}),  # missing Effect
        _trust(_stmt("Deny", {"AWS": "arn:aws:iam::111122223333:user/x"}, key="NotPrincipal")),  # NotPrincipal
        _trust({"Effect": "Deny", "Action": "sts:AssumeRole"}),  # missing Principal
        _trust(_stmt("Allow", "*")),  # bare "*" principal
        _trust(_stmt("Deny", {"AWS": "arn:aws:iam::111122223333:user/bb-*"})),  # wildcard in ARN
        _trust({"Effect": "Deny", "Principal": {"AWS": "arn:aws:iam::111122223333:user/x"}}),  # missing Action
        _trust(_stmt("Allow", {"AWS": "arn:aws:iam::111122223333:user/x"}, action="sts:*")),  # sts:*
        _trust({"Effect": "Deny", "Principal": {"AWS": "arn:aws:iam::111122223333:user/x"},
                "Action": "sts:AssumeRole", "Resource": "*"}),  # Resource present
        _trust(_stmt("Deny", {"AWS": "arn:aws:iam::111122223333:user/x"},
                     condition={"StringEqualz": {"aws:PrincipalTag/team": "contractors"}})),  # unknown operator
        _trust(_stmt("Deny", {"AWS": "arn:aws:iam::111122223333:user/x"},
                     condition={"StringEquals": "contractors"})),  # condition not object
    ])
    def test_create_rejects_malformed_trust_policy(self, trust):
        role = f"bbrej-{uuid.uuid4().hex[:8]}"
        resp = self.mgmt.create_role(self.account_id, role, trust)
        if resp.status_code == 201:
            self.mgmt.delete_role(self.account_id, role)
        assert resp.status_code == REJECT, f"expected reject, got {resp.status_code}: {resp.text}"

    @pytest.mark.parametrize("trust", [
        {"Statement": [_stmt("Allow", {"AWS": "arn:aws:iam::111122223333:user/x"})]},  # missing Version
        {"Version": "2012-10-17", "Statement": _stmt("Allow", {"AWS": "arn:aws:iam::111122223333:user/x"})},  # single object
        _trust(_stmt("Allow", {"AWS": "arn:aws:iam::111122223333:user/x"}),
               _stmt("Deny", {"AWS": "arn:aws:iam::111122223333:user/x"},
                     condition={"StringEquals": {"aws:PrincipalTag/team": 5}})),  # numeric condition value
        _trust(_stmt("Deny", {"AWS": "arn:aws:iam::111122223333:user/x"},
                     condition={"StringEquals": {"aws:NoSuchKey": "x"}})),  # unknown condition key
        _trust(_stmt("Allow", {"AWS": "arn:aws:iam::111122223333:user/x"}),
               _stmt("Deny", {"AWS": "arn:aws:iam::111122223333:user/x"},
                     condition={"IpAddress": {"aws:SourceIp": "10.0.0.0/33"}})),  # malformed CIDR (trust accepts)
    ])
    def test_create_accepts_iam_accepted_trust_policy(self, trust):
        role = f"bbacc-{uuid.uuid4().hex[:8]}"
        resp = self.mgmt.create_role(self.account_id, role, trust)
        try:
            assert resp.status_code == 201, f"expected accept, got {resp.status_code}: {resp.text}"
        finally:
            if resp.status_code == 201:
                self.mgmt.delete_role(self.account_id, role)

    def test_malformed_cidr_trust_deny_drops_matching_service(self):
        # Live STS accepts a malformed CIDR in a trust policy and drops the Deny
        # (the condition never matches), so assumption is granted. ExtendDB
        # matches: the trust write accepts it and ip_in_cidr returns no match.
        user, arn = self._caller()
        try:
            trust = _trust(
                _stmt("Allow", {"AWS": arn}),
                _stmt("Deny", {"AWS": "*"},
                      condition={"IpAddress": {"aws:SourceIp": "10.0.0.0/33"}}),
            )
            assert self._assume(trust, arn) == ALLOW
        finally:
            self.mgmt.delete_user(self.account_id, user)
