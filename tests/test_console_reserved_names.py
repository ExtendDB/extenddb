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

import base64
import http.client
import json
import os
import ssl
import urllib.parse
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


def _raw_put(path: str, body: dict) -> int:
    """PUT with the path as written: `requests` removes dot segments."""
    url = urllib.parse.urlsplit(os.environ["EXTENDDB_TEST_ENDPOINT"])
    auth = base64.b64encode(
        f"{os.environ['EXTENDDB_ADMIN_USER']}:{os.environ['EXTENDDB_ADMIN_PASSWORD']}".encode()
    ).decode()
    if url.scheme == "https":
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        conn = http.client.HTTPSConnection(url.hostname, url.port, context=ctx, timeout=30)
    else:
        conn = http.client.HTTPConnection(url.hostname, url.port, timeout=30)
    try:
        conn.request("PUT", path, json.dumps(body), {
            "Authorization": f"Basic {auth}", "Content-Type": "application/json"})
        return conn.getresponse().status
    finally:
        conn.close()


@pytest.mark.parametrize("name", [".", ".."])
@pytest.mark.parametrize("kind", ["user", "group", "role"])
def test_inline_policy_named_a_dot_segment_is_refused(env, kind: str, name: str) -> None:
    # A browser resolves the delete form `.../{kind}s/p/policies/../delete` to
    # `.../{kind}s/p/delete`, the delete of the principal.
    mgmt, console, account_id = env
    holder = f"holder-{uuid.uuid4().hex[:8]}"
    assert _create(mgmt, account_id, kind, holder).status_code == 201
    doc = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "dynamodb:GetItem", "Resource": "*"}]}
    assert _raw_put(
        f"/management/accounts/{account_id}/{kind}s/{holder}/policy/{name}", doc
    ) == 400
    form = console.post(
        f"/accounts/{account_id}/{kind}s/{holder}/policies/new",
        {"policy_name": name, "policy_document": json.dumps(doc)},
    )
    assert "and not . or .." in form.text, form.text[:400]
    page = console.get(f"/accounts/{account_id}/{kind}s/{holder}")
    assert page.status_code == 200
    assert f"/policies/{name}/delete" not in page.text


@pytest.mark.parametrize("kind", ["user", "group", "role"])
def test_policy_delete_form_confirms_with_data_confirm(env, kind: str) -> None:
    # The console's CSP does not run inline handlers: an `onsubmit` confirm
    # would let the Delete button delete with one click.
    mgmt, console, account_id = env
    holder = f"confirm-{uuid.uuid4().hex[:8]}"
    assert _create(mgmt, account_id, kind, holder).status_code == 201
    doc = {"Version": "2012-10-17", "Statement": [
        {"Effect": "Allow", "Action": "dynamodb:GetItem", "Resource": "*"}]}
    console.post(
        f"/accounts/{account_id}/{kind}s/{holder}/policies/new",
        {"policy_name": "pol", "policy_document": json.dumps(doc)},
    )
    page = console.get(f"/accounts/{account_id}/{kind}s/{holder}")
    assert page.status_code == 200
    start = page.text.index(f"/{kind}s/{holder}/policies/pol/delete")
    form = page.text[start : page.text.index("</form>", start)]
    assert 'data-confirm="Delete policy pol?"' in form, form
    assert "onsubmit" not in form, form
