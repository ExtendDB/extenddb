# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""``max_policy_document_bytes`` on every path that writes or loads a policy.

The shared server runs with the default key, 6,144 bytes, so no test against
it can tell the key from the default. This file serves a SQLite deployment of
its own on 127.0.0.1 with the key at 400 bytes, and drives each path at 401
bytes and at 400:

  * the management API, for a user policy and a permissions boundary;
  * the console's policy page;
  * ``AssumeRole``, for the session policy;
  * the authorization cache: after a restart with the key at 300 bytes, the
    requests of a user whose stored policy is 400 bytes, and of a session
    whose policy is 400 bytes, are denied. After a restart at 400 bytes,
    both are allowed again.

The sizes are those of the compact JSON the server measures. The module skips
unless the ``extenddb`` binary is a SQLite build.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile

import boto3
import pytest
from botocore.config import Config as BotoConfig
from botocore.exceptions import ClientError

from management_helpers import ManagementClient
from test_allow_credential_import_sqlite import EXTENDDB_BINARY, _Deployment
from test_console_cache_coherence import _ConsoleSession

ACCOUNT = "123456789012"
KEY = "EXTENDDB__LIMITS__MAX_POLICY_DOCUMENT_BYTES"
TOO_LARGE = "policy parse error: policy document exceeds maximum size (400 bytes)"


def _compact(doc: dict) -> str:
    return json.dumps(doc, separators=(",", ":"), sort_keys=True)


def _policy(size: int, action: str = "dynamodb:ListTables") -> dict:
    """An Allow of ``action`` whose compact JSON is ``size`` bytes long."""
    statement = {"Action": action, "Effect": "Allow", "Resource": "*", "Sid": ""}
    doc = {"Statement": [statement], "Version": "2012-10-17"}
    statement["Sid"] = "S" * (size - len(_compact(doc)))
    assert len(_compact(doc)) == size
    return doc


def _client(port: int, creds: dict) -> object:
    return boto3.client(
        "dynamodb",
        endpoint_url=f"https://127.0.0.1:{port}",
        aws_access_key_id=creds["access_key_id"],
        aws_secret_access_key=creds["secret_access_key"],
        aws_session_token=creds.get("session_token"),
        region_name="us-east-1",
        config=BotoConfig(retries={"max_attempts": 0}),
        verify=False,
    )


def _lists(client) -> str:
    """``allowed``, or the error code ``ListTables`` gets."""
    try:
        client.list_tables()
    except ClientError as e:
        return e.response["Error"]["Code"]
    return "allowed"


@pytest.fixture()
def deployment(request) -> _Deployment:
    """A deployment served with the key at 400 bytes; deleted on teardown."""
    if not os.path.isfile(EXTENDDB_BINARY):
        pytest.skip(f"extenddb binary not found at {EXTENDDB_BINARY}")
    version = subprocess.run(
        [EXTENDDB_BINARY, "version"],
        capture_output=True,
        text=True,
        stdin=subprocess.DEVNULL,
        timeout=30,
        check=False,
    )
    if "(sqlite)" not in version.stdout:
        pytest.skip("extenddb binary was not built with the SQLite backend")
    root = tempfile.mkdtemp(prefix="extenddb-policy-size-")
    d = _Deployment(root)

    def teardown() -> None:
        try:
            d.stop()
        finally:
            shutil.rmtree(root, ignore_errors=True)

    request.addfinalizer(teardown)
    d.init()
    d.env[KEY] = "400"
    d.start()
    return d


def _restart(d: _Deployment, key: int) -> None:
    d.stop()
    d.env[KEY] = str(key)
    d.start()


def test_every_policy_path_uses_the_configured_size(deployment):
    port = deployment.port
    mgmt = ManagementClient(f"https://127.0.0.1:{port}", "admin", deployment.admin_password)
    assert mgmt.create_account(ACCOUNT, "policy-size").status_code == 201
    for user in ("reader", "bounded", "caller"):
        assert mgmt.create_user(ACCOUNT, user).status_code == 201

    # The management API: a user policy, then a permissions boundary.
    resp = mgmt.put_user_policy(ACCOUNT, "reader", "p", _policy(401))
    assert (resp.status_code, resp.text) == (400, f"Invalid policy document: {TOO_LARGE}")
    assert mgmt.put_user_policy(ACCOUNT, "reader", "p", _policy(400)).status_code == 204
    resp = mgmt.set_user_boundary(ACCOUNT, "bounded", _policy(401))
    assert (resp.status_code, resp.text) == (
        400,
        f"Invalid permissions boundary document: {TOO_LARGE}",
    )
    assert mgmt.set_user_boundary(ACCOUNT, "bounded", _policy(400)).status_code == 204

    # The console's policy page answers a refusal on the page itself.
    console = _ConsoleSession(f"https://127.0.0.1:{port}", "admin", deployment.admin_password)
    path = f"/console/accounts/{ACCOUNT}/users/bounded/policies/new"
    resp = console.post_form(path, {"policy_name": "c", "policy_document": _compact(_policy(401))})
    assert resp.status_code == 200
    assert f"Invalid policy document: {TOO_LARGE}" in resp.text
    resp = console.post_form(path, {"policy_name": "c", "policy_document": _compact(_policy(400))})
    assert resp.status_code == 303, resp.text[:200]

    # AssumeRole checks the session policy before it issues the session.
    caller_arn = f"arn:aws:iam::{ACCOUNT}:user/caller"
    assume = _policy(200, "sts:AssumeRole")
    assert mgmt.put_user_policy(ACCOUNT, "caller", "assume", assume).status_code == 204
    trust = {
        "Version": "2012-10-17",
        "Statement": [
            {"Effect": "Allow", "Principal": {"AWS": caller_arn}, "Action": "sts:AssumeRole"}
        ],
    }
    assert mgmt.create_role(ACCOUNT, "lister", trust).status_code == 201
    assert mgmt.put_role_policy(ACCOUNT, "lister", "p", _policy(200)).status_code == 204
    resp = mgmt.assume_role(ACCOUNT, "lister", caller_arn, "sized", session_policy=_policy(401))
    assert (resp.status_code, resp.text) == (
        400,
        "MalformedPolicyDocument: policy document exceeds maximum size (400 bytes)",
    )
    resp = mgmt.assume_role(ACCOUNT, "lister", caller_arn, "sized", session_policy=_policy(400))
    assert resp.status_code == 201, resp.text
    session = resp.json()
    resp = mgmt.create_access_key(ACCOUNT, "reader")
    assert resp.status_code == 201, resp.text
    reader = resp.json()

    # The authorization cache loads each stored policy with the key the
    # server started with. The role's own policy, 200 bytes, loads at 300.
    for key, answer in [(400, "allowed"), (300, "AccessDeniedException"), (400, "allowed")]:
        if key != int(deployment.env[KEY]):
            _restart(deployment, key)
        answers = [_lists(_client(port, reader)), _lists(_client(port, session))]
        assert answers == [answer, answer], f"key {key}"
