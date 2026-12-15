# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Every management route that takes a body checks the caller first.

A request without credentials gets the 401 that the routes without a body
give, whatever its body: a body of the wrong shape, a body nested 2286 levels
deep, or a valid body. An IAM user gets 403 on an admin route, also for a body
that does not parse. An admin still gets the answer of a body that does not
parse, and 413 for a body over the 2 MiB body limit (400 on cache
invalidation).

The tests call the server at EXTENDDB_TEST_ENDPOINT as the admin in
EXTENDDB_ADMIN_USER and EXTENDDB_ADMIN_PASSWORD, and skip when no endpoint is
set. Only the IAM user test writes: it creates an account and a user and
deletes the account. No refused request writes anything.
"""

from __future__ import annotations

import http.client
import json
import os
import ssl
import time
import urllib.parse
import uuid

import pytest
import requests

ACCOUNT = "123456789012"
TRUST = {
    "Version": "2012-10-17",
    "Statement": [{"Effect": "Allow", "Principal": {"AWS": f"arn:aws:iam::{ACCOUNT}:root"},
                   "Action": "sts:AssumeRole"}],
}
POLICY = {"Version": "2012-10-17",
          "Statement": [{"Effect": "Allow", "Action": "dynamodb:GetItem", "Resource": "*"}]}
MISSING_FIELD = "Failed to deserialize the JSON body into the target type: missing field"
# A body `serde_json` refuses as a `Value`.
RAW_VALUE = '{"$serde_json::private::RawValue": "{"}'
DEEP = '{"x":' + "[" * 2286 + "]" * 2286 + "}"
# 8 bytes over the 2 MiB body limit.
OVER_THE_LIMIT = '{"x":"' + "a" * (2 * 1024 * 1024) + '"}'

# (method, path, a valid body, the body an admin is refused, the admin's
# status for it, the start of its text). Every path names a principal that
# does not exist, so no request here can write.
ROUTES = [
    ("POST", "/admins", {"admin_name": "nobody", "password": "x" * 12}, "{}", 422, MISSING_FIELD),
    ("PUT", "/admins/nobody/password", {"password": "x" * 12}, "{}", 422, MISSING_FIELD),
    ("POST", "/accounts", {"account_name": "nobody"}, "{}", 422, MISSING_FIELD),
    ("POST", f"/accounts/{ACCOUNT}/users", {"user_name": "nobody"}, "{}", 422, MISSING_FIELD),
    ("PUT", f"/accounts/{ACCOUNT}/users/nobody/tags", {"tags": [{"key": "k", "value": "v"}]},
     "{}", 422, MISSING_FIELD),
    ("DELETE", f"/accounts/{ACCOUNT}/users/nobody/tags", {"tag_keys": ["k"]},
     "{}", 422, MISSING_FIELD),
    ("POST", f"/accounts/{ACCOUNT}/users/nobody/access-keys/import",
     {"access_key_id": "AKIA" + "A" * 16, "secret_access_key": "s" * 40}, "{}", 422, MISSING_FIELD),
    ("PUT", f"/accounts/{ACCOUNT}/users/nobody/password", {"password": "x" * 12},
     "{}", 422, MISSING_FIELD),
    ("POST", f"/accounts/{ACCOUNT}/groups", {"group_name": "nobody"}, "{}", 422, MISSING_FIELD),
    ("POST", f"/accounts/{ACCOUNT}/groups/nobody/members", {"user_name": "nobody"},
     "{}", 422, MISSING_FIELD),
    ("POST", f"/accounts/{ACCOUNT}/roles", {"role_name": "nobody", "trust_policy": TRUST},
     "{}", 422, MISSING_FIELD),
    ("PUT", f"/accounts/{ACCOUNT}/roles/nobody/tags", {"tags": [{"key": "k", "value": "v"}]},
     "{}", 422, MISSING_FIELD),
    ("DELETE", f"/accounts/{ACCOUNT}/roles/nobody/tags", {"tag_keys": ["k"]},
     "{}", 422, MISSING_FIELD),
    ("POST", f"/accounts/{ACCOUNT}/roles/nobody/assume",
     {"caller_arn": f"arn:aws:iam::{ACCOUNT}:root", "session_name": "s1"},
     "{}", 400, "Invalid request body: missing field `caller_arn`"),
    ("PUT", f"/accounts/{ACCOUNT}/users/nobody/policy/p", POLICY, RAW_VALUE, 422,
     "Failed to deserialize the JSON body into the target type: EOF while parsing an object"),
    ("PUT", f"/accounts/{ACCOUNT}/groups/nobody/policy/p", POLICY, RAW_VALUE, 422,
     "Failed to deserialize the JSON body into the target type: EOF while parsing an object"),
    ("PUT", f"/accounts/{ACCOUNT}/roles/nobody/policy/p", POLICY, RAW_VALUE, 422,
     "Failed to deserialize the JSON body into the target type: EOF while parsing an object"),
    ("PUT", f"/accounts/{ACCOUNT}/users/nobody/permissions-boundary", POLICY, RAW_VALUE, 422,
     "Failed to deserialize the JSON body into the target type: EOF while parsing an object"),
    ("PUT", f"/accounts/{ACCOUNT}/roles/nobody/permissions-boundary", POLICY, RAW_VALUE, 422,
     "Failed to deserialize the JSON body into the target type: EOF while parsing an object"),
    ("PUT", "/settings/nobody", {"value": "0"}, "{}", 422, MISSING_FIELD),
    ("POST", "/cache/invalidate", {"scope": "credential", "selectors": {"access_key_id": "AKIA"}},
     "{}", 400, MISSING_FIELD + " `scope`"),
]
IDS = [f"{method} {path}" for method, path, *_ in ROUTES]


@pytest.fixture(scope="module")
def api() -> tuple[str, tuple[str, str]]:
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    if not endpoint:
        pytest.skip("requires EXTENDDB_TEST_ENDPOINT")
    password = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not password:
        pytest.fail("EXTENDDB_ADMIN_PASSWORD is required for the management API")
    user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip() or "admin"
    return f"{endpoint.rstrip('/')}/management", (user, password)


def _send(method: str, url: str, body: str, auth=None, headers=None) -> requests.Response:
    headers = {"Content-Type": "application/json", **(headers or {})}
    return requests.request(method, url, data=body.encode(), auth=auth, headers=headers,
                            timeout=60, verify=False)


@pytest.mark.parametrize("route", ROUTES, ids=IDS)
@pytest.mark.parametrize("shape", ["invalid", "deep", "valid"])
def test_a_request_without_credentials_gets_401(api, route, shape):
    base, _ = api
    method, path, valid, invalid, *_ = route
    body = {"invalid": invalid, "deep": DEEP, "valid": json.dumps(valid)}[shape]
    resp = _send(method, base + path, body)
    assert resp.status_code == 401, resp.text
    assert resp.text == "Missing Authorization header"
    assert resp.headers.get("WWW-Authenticate") == 'Basic realm="extenddb"'


@pytest.mark.parametrize("route", ROUTES, ids=IDS)
def test_a_request_with_another_scheme_gets_401(api, route):
    base, _ = api
    method, path, _, invalid, *_ = route
    resp = _send(method, base + path, invalid, headers={"Authorization": "Bearer x"})
    assert resp.status_code == 401, resp.text
    assert resp.text == "Invalid Authorization scheme"


@pytest.mark.parametrize("route", ROUTES, ids=IDS)
def test_an_admin_still_gets_the_parse_error(api, route):
    base, auth = api
    method, path, _, invalid, status, prefix = route
    resp = _send(method, base + path, invalid, auth=auth)
    assert resp.status_code == status, resp.text
    assert resp.text.startswith(prefix), resp.text


@pytest.mark.parametrize("route", ROUTES, ids=IDS)
def test_an_admin_still_gets_413_over_the_body_limit(api, route):
    base, auth = api
    method, path, *_ = route
    resp = _send(method, base + path, OVER_THE_LIMIT, auth=auth)
    # Cache invalidation answers every body refusal with 400.
    expected = 400 if path == "/cache/invalidate" else 413
    assert resp.status_code == expected, resp.text
    assert resp.text == "Failed to buffer the request body: length limit exceeded"


@pytest.fixture(scope="module")
def iam_user(api):
    """An account with one IAM user that has a password, deleted afterwards."""
    base, auth = api
    account = f"{uuid.uuid4().int % 10**12:012d}"
    password = f"pw-{uuid.uuid4().hex[:16]}"
    resp = requests.post(f"{base}/accounts", json={"account_id": account,
                                                   "account_name": f"body-{account}"},
                         auth=auth, timeout=60, verify=False)
    assert resp.status_code == 201, resp.text
    try:
        resp = requests.post(f"{base}/accounts/{account}/users",
                             json={"user_name": "caller", "password": password},
                             auth=auth, timeout=60, verify=False)
        assert resp.status_code == 201, resp.text
        yield f"{account}/caller", password
    finally:
        requests.delete(f"{base}/accounts/{account}", auth=auth, timeout=60, verify=False)


@pytest.mark.parametrize("route", ROUTES, ids=IDS)
def test_an_iam_user_gets_403_before_the_body_is_parsed(api, iam_user, route):
    base, _ = api
    method, path, _, invalid, *_ = route
    resp = _send(method, base + path, invalid, auth=iam_user)
    assert resp.status_code == 403, resp.text
    expected = "Access denied" if path.endswith(("/import", "/users/nobody/password")) \
        else "Admin access required"
    assert resp.text == expected


def _connection(base: str) -> http.client.HTTPConnection:
    url = urllib.parse.urlsplit(base)
    if url.scheme == "https":
        return http.client.HTTPSConnection(url.hostname, url.port, timeout=60,
                                           context=ssl._create_unverified_context())
    return http.client.HTTPConnection(url.hostname, url.port, timeout=60)


@pytest.mark.parametrize("size", [12, 64 * 1024, 1024 * 1024], ids=["small", "64KiB", "1MiB"])
def test_a_client_that_sends_the_whole_body_first_gets_401_and_keeps_the_connection(api, size):
    """`http.client` sends the whole body before it reads the answer. The
    server reads and drops the body of the refused request, so the client
    gets the 401, and the connection serves a second request."""
    base, _ = api
    path = urllib.parse.urlsplit(base).path
    conn = _connection(base)
    try:
        body = json.dumps({"admin_name": "nobody", "password": "x" * size}).encode()
        conn.request("POST", f"{path}/admins", body=body,
                     headers={"Content-Type": "application/json"})
        resp = conn.getresponse()
        assert resp.status == 401
        assert resp.read() == b"Missing Authorization header"
        assert (resp.getheader("Connection") or "").lower() != "close"

        conn.request("GET", f"{path}/admins")
        resp = conn.getresponse()
        assert resp.status == 401
        assert resp.read() == b"Missing Authorization header"
    finally:
        conn.close()


def _announce_and_hold(base: str, method: str, route: str) -> tuple[int, bytes, str, float]:
    """Send the headers of `method route` with `Content-Length: 1000` and no
    body; return the status, text, Connection header and seconds to the
    answer."""
    path = urllib.parse.urlsplit(base).path
    conn = _connection(base)
    try:
        conn.putrequest(method, f"{path}{route}")
        conn.putheader("Content-Type", "application/json")
        conn.putheader("Content-Length", "1000")
        conn.endheaders()
        started = time.monotonic()
        resp = conn.getresponse()
        text = resp.read()
        took = time.monotonic() - started
        return resp.status, text, (resp.getheader("Connection") or "").lower(), took
    finally:
        conn.close()


@pytest.mark.parametrize("method,route", [("GET", "/admins"), ("DELETE", "/admins/nobody")])
def test_a_route_without_a_body_answers_at_once_when_the_body_is_not_sent(api, method, route):
    base, _ = api
    status, text, _, took = _announce_and_hold(base, method, route)
    assert status == 401
    assert text == b"Missing Authorization header"
    assert took < 2, took


@pytest.mark.parametrize("route", ["/admins", f"/accounts/{ACCOUNT}/roles/nobody/assume"])
def test_a_body_that_is_not_sent_is_answered_within_two_seconds_and_closes(api, route):
    base, _ = api
    status, text, connection, took = _announce_and_hold(base, "POST", route)
    assert status == 401
    assert text == b"Missing Authorization header"
    assert connection == "close"
    assert took < 2, took
