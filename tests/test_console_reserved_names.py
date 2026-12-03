# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""The console opens the page of a user, group or role named `new`, and the
management API and the console refuse the names `.` and `..`, which a browser
resolves out of a console URL.

Prerequisites: extenddb with `auth.provider = "builtin"` on
EXTENDDB_TEST_ENDPOINT and admin credentials in EXTENDDB_ADMIN_USER and
EXTENDDB_ADMIN_PASSWORD (devtools/run-tests sets them).
"""

from __future__ import annotations

import json
import os
import uuid

import pytest

from management_helpers import ManagementClient
from test_console_iam_user_pages import Console, _trust_policy


@pytest.fixture(scope="module")
def env():
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    password = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not endpoint or not user or not password:
        pytest.fail("MISCONFIGURED: set EXTENDDB_TEST_ENDPOINT and the admin credentials")
    mgmt = ManagementClient(endpoint, user, password)
    account_id = f"{uuid.uuid4().int % 10**12:012d}"
    assert mgmt.create_account(account_id, f"reserved-{uuid.uuid4().hex[:8]}").status_code == 201
    console = Console(endpoint)
    console.login(user, password)
    try:
        yield mgmt, console, account_id
    finally:
        mgmt.delete_account(account_id)


def _create(mgmt: ManagementClient, account_id: str, kind: str, name: str):
    if kind == "user":
        return mgmt.create_user(account_id, name)
    if kind == "group":
        return mgmt.create_group(account_id, name)
    return mgmt.create_role(account_id, name, _trust_policy(account_id))


@pytest.mark.parametrize("kind", ["user", "group", "role"])
def test_page_of_a_principal_named_new_opens(env, kind: str) -> None:
    mgmt, console, account_id = env
    resp = _create(mgmt, account_id, kind, "new")
    assert resp.status_code == 201, resp.text
    page = console.get(f"/accounts/{account_id}/{kind}s/new")
    assert page.status_code == 200
    assert f"<h1>{kind.capitalize()}: new</h1>" in page.text, page.text[:400]
    # The create form moved to a path no name can take.
    form = console.get(f"/accounts/{account_id}/new-{kind}")
    assert form.status_code == 200
    assert f"/console/accounts/{account_id}/new-{kind}" in form.text


@pytest.mark.parametrize("name", [".", ".."])
@pytest.mark.parametrize("kind", ["user", "group", "role"])
def test_management_api_refuses_dot_segment_names(env, kind: str, name: str) -> None:
    mgmt, _console, account_id = env
    resp = _create(mgmt, account_id, kind, name)
    assert resp.status_code == 400, resp.text


@pytest.mark.parametrize("name", [".", ".."])
def test_inline_policy_named_a_dot_segment_is_refused(env, name: str) -> None:
    # A browser resolves the delete form `.../users/u/policies/../delete` to
    # `.../users/u/delete`, the delete of the user.
    mgmt, console, account_id = env
    user = f"holder-{uuid.uuid4().hex[:8]}"
    assert mgmt.create_user(account_id, user).status_code == 201
    doc = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "dynamodb:GetItem", "Resource": "*"}]}
    # The management API takes the name from its path, which requests
    # normalizes, so only the console form (the name in the body) is sent here.
    form = console.post(
        f"/accounts/{account_id}/users/{user}/policies/new",
        {"policy_name": name, "policy_document": json.dumps(doc)},
    )
    assert "and not . or .." in form.text, form.text[:400]
