# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A tag key repeated within one TagResource request is refused, and nothing
is stored.

The service answers `ValidationException` ("Duplicate Tag Keys provided as
input: Duplicate Tag Key found <key>"), measured 2026-12-24 in us-east-1, each
request twice. Here the caller holds a Deny on `aws:RequestTag/env` = `prod`
that neither value matches, so authorization allows the request and the
refusal comes from the tag checks. The wire answers on an allowed caller are in
test_tag_duplicate_keys.py.

Prerequisites:
  - extenddb running with `auth.provider = "builtin"` on EXTENDDB_TEST_ENDPOINT
  - Admin credentials in EXTENDDB_ADMIN_USER / EXTENDDB_ADMIN_PASSWORD

Run:
  EXTENDDB_TEST_ENDPOINT=https://127.0.0.1:18443 \
  EXTENDDB_ADMIN_USER=admin \
  EXTENDDB_ADMIN_PASSWORD=<password> \
  pytest tests/test_tag_request_repeated_keys.py -v
"""

from __future__ import annotations

import os
import uuid
from typing import Any

import pytest
from botocore.exceptions import ClientError

from conftest import wait_for_active
from management_helpers import ManagementClient
from test_tag_request_conditions import (
    ALLOW_ALL,
    _deny,
    _make_client,
    _require_auth_env,
    _user_with_key,
)

DENY_PROD = {"StringEquals": {"aws:RequestTag/env": "prod"}}
DUP_ENV = "Duplicate Tag Keys provided as input: Duplicate Tag Key found env"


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
    resp = mgmt.create_account(acct_id, f"reqtag-dup-{acct_id}")
    assert resp.status_code == 201, resp.text
    yield acct_id
    mgmt.delete_account(acct_id)


class TestRepeatedTagKey:
    """A repeated tag key that no Deny matches is refused, and nothing is stored."""

    @pytest.fixture(autouse=True)
    def setup(self, auth_env, mgmt, account_id, region):
        self.endpoint = auth_env[0]
        self.mgmt = mgmt
        self.account_id = account_id
        self.region = region
        self.admin_name = f"adm-{uuid.uuid4().hex[:8]}"
        ak, sk = _user_with_key(self.mgmt, self.account_id, self.admin_name)
        resp = self.mgmt.put_user_policy(self.account_id, self.admin_name, "full", ALLOW_ALL)
        assert resp.status_code == 204, resp.text
        self.admin_client = _make_client(self.endpoint, ak, sk, self.region)
        self.table = f"rtd-{uuid.uuid4().hex[:8]}"
        self.admin_client.create_table(
            TableName=self.table,
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            BillingMode="PAY_PER_REQUEST",
        )
        wait_for_active(self.admin_client, self.table)
        self.arn = f"arn:aws:dynamodb:{self.region}:{self.account_id}:table/{self.table}"
        yield
        try:
            self.admin_client.delete_table(TableName=self.table)
        except ClientError:
            pass
        self.mgmt.delete_user(self.account_id, self.admin_name)

    def _restricted(self, policy: dict) -> Any:
        """A client signed for a user holding `policy`."""
        name = f"u-{uuid.uuid4().hex[:8]}"
        ak, sk = _user_with_key(self.mgmt, self.account_id, name)
        resp = self.mgmt.put_user_policy(self.account_id, name, "p", policy)
        assert resp.status_code == 204, resp.text
        return _make_client(self.endpoint, ak, sk, self.region)

    def _stored_tags(self) -> dict[str, str]:
        resp = self.admin_client.list_tags_of_resource(ResourceArn=self.arn)
        return {t["Key"]: t["Value"] for t in resp.get("Tags", [])}

    def test_a_repeat_is_refused_and_nothing_is_stored(self):
        client = self._restricted(_deny(DENY_PROD))
        with pytest.raises(ClientError) as exc:
            client.tag_resource(
                ResourceArn=self.arn,
                Tags=[{"Key": "env", "Value": "dev"}, {"Key": "env", "Value": "staging"}],
            )
        assert exc.value.response["Error"] == {"Code": "ValidationException", "Message": DUP_ENV}
        assert self._stored_tags() == {}
