# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Every console form that needs a session checks the session first.

A request without a session, or with a session the server does not hold,
gets the redirect to /console/login whatever its body: a form of the wrong
shape, a body without the form Content-Type, a body over the 2 MiB limit, or
the route's own form. A request with a session gets the answers it got before
the change: the form's error for a body that is not the route's form, the
redirect to /console for an IAM-user session on an admin form, and 403 for a
form without the session's CSRF value. The login form needs no session and
still answers a body that is not its form with the form's error.

The server reads and drops the body of a request without a session, so a
client that sends the whole body before it reads gets the redirect, and the
connection serves the next request. A body over the 2 MiB limit is answered
once the server has read past the limit, and the server then closes the
connection; a client still sending can see the connection end before the
answer. The tests of that body send only the first 2 MiB and 1 byte of it.

The tests call the server at EXTENDDB_TEST_ENDPOINT as the admin in
EXTENDDB_ADMIN_USER and EXTENDDB_ADMIN_PASSWORD. They create an account with
one IAM user that has a console password, and delete it. No request sends a
valid CSRF value, so no console request writes.
"""

from __future__ import annotations

import http.client
import os
import socket
import ssl
import urllib.parse
import uuid

import pytest
import requests

from management_helpers import ManagementClient

FORM = "application/x-www-form-urlencoded"
NO_FORM_TYPE = "Form requests must have `Content-Type: application/x-www-form-urlencoded`"
TOO_LARGE = "Failed to buffer the request body: length limit exceeded"
DUPLICATE_CSRF = ("_csrf=a&_csrf=b", "duplicate field `_csrf`")
LIMIT = 2 * 1024 * 1024
BIG = 3 * 1024 * 1024
POLICY = "policy_name=p&policy_document=%7B%7D"


def _routes(account: str, user: str) -> list[tuple[str, str, tuple[str, str], bool]]:
    """(path, the route's form without a CSRF value, a body that is not its
    form and the error it gets, whether the IAM user `user` may use it)."""
    a = f"/accounts/{account}"
    return [
        ("/accounts/new", "account_name=a", ("x=1", "missing field `account_name`"), False),
        (f"{a}/delete", "", DUPLICATE_CSRF, False),
        (f"{a}/new-user", "user_name=nobody", ("x=1", "missing field `user_name`"), False),
        (f"{a}/users/{user}/delete", "", DUPLICATE_CSRF, False),
        (f"{a}/users/{user}/access-keys/new", "", DUPLICATE_CSRF, True),
        (f"{a}/users/{user}/access-keys/AKIANOBODY/delete", "", DUPLICATE_CSRF, True),
        (f"{a}/new-group", "group_name=nobody", ("x=1", "missing field `group_name`"), False),
        (f"{a}/groups/nobody/delete", "", DUPLICATE_CSRF, False),
        (f"{a}/groups/nobody/members/add", "user_name=nobody",
         ("x=1", "missing field `user_name`"), False),
        (f"{a}/groups/nobody/members/nobody/remove", "", DUPLICATE_CSRF, False),
        (f"{a}/new-role", "role_name=nobody&trust_policy=%7B%7D",
         ("x=1", "missing field `role_name`"), False),
        (f"{a}/roles/nobody/delete", "", DUPLICATE_CSRF, False),
        (f"{a}/users/{user}/policies/new", POLICY, ("x=1", "missing field `policy_name`"), False),
        (f"{a}/users/{user}/policies/p/delete", "", DUPLICATE_CSRF, False),
        (f"{a}/groups/nobody/policies/new", POLICY, ("x=1", "missing field `policy_name`"), False),
        (f"{a}/groups/nobody/policies/p/delete", "", DUPLICATE_CSRF, False),
        (f"{a}/roles/nobody/policies/new", POLICY, ("x=1", "missing field `policy_name`"), False),
        (f"{a}/roles/nobody/policies/p/delete", "", DUPLICATE_CSRF, False),
        ("/cache/invalidate", "scope=credential", ("x=1", "missing field `scope`"), False),
    ]


def _require_auth_env() -> tuple[str, str, str]:
    endpoint = os.environ.get("EXTENDDB_TEST_ENDPOINT", "").strip()
    admin_user = os.environ.get("EXTENDDB_ADMIN_USER", "").strip()
    admin_pass = os.environ.get("EXTENDDB_ADMIN_PASSWORD", "").strip()
    if not endpoint or not admin_user or not admin_pass:
        pytest.fail(
            "MISCONFIGURED: console session-before-form tests require "
            "EXTENDDB_TEST_ENDPOINT, EXTENDDB_ADMIN_USER, and "
            "EXTENDDB_ADMIN_PASSWORD. These must be set by devtools/run-tests "
            "before test execution."
        )
    return endpoint, admin_user, admin_pass


class Console:
    """One browser: a cookie jar talking to the server's console."""

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.http = requests.Session()
        # The harness sets REQUESTS_CA_BUNDLE, which overrides a
        # session-level ``verify``, so ``verify`` is passed per request.
        self.http.trust_env = False
        self.verify = not self.base_url.startswith("https://")

    def login(self, username: str, password: str) -> None:
        resp = self.post("/login", "username=" + requests.utils.quote(username, safe="")
                         + "&password=" + requests.utils.quote(password, safe=""), FORM)
        assert resp.status_code == 303, f"login as {username}: {resp.status_code} {resp.text[:200]}"

    def post(self, path: str, body: str, content_type: str | None,
             cookie: str | None = None) -> requests.Response:
        headers = {}
        if content_type is not None:
            headers["Content-Type"] = content_type
        if cookie is not None:
            headers["Cookie"] = cookie
        return self.http.post(
            f"{self.base_url}/console{path}",
            data=body.encode(),
            headers=headers,
            allow_redirects=False,
            timeout=60,
            verify=self.verify,
        )


def _bodies(valid: str, wrong: str) -> list[tuple[str, str, str | None]]:
    """(name, body, Content-Type) of each body a caller can send a form."""
    return [
        ("wrong shape", wrong, FORM),
        ("text/plain", valid, "text/plain"),
        ("no Content-Type", valid, None),
        ("no CSRF value", valid, FORM),
        ("wrong CSRF value", f"{valid}&_csrf=wrong" if valid else "_csrf=wrong", FORM),
    ]


def _after_session(shape: str, error: str, refused: tuple[int, str | None, str]):
    """(status, Location, text) a request with a session gets for `shape`."""
    if shape == "wrong shape":
        return 422, None, f"Failed to deserialize form body: {error}"
    if shape in ("text/plain", "no Content-Type"):
        return 415, None, NO_FORM_TYPE
    return refused


@pytest.fixture(scope="module")
def world():
    endpoint, admin_user, admin_pass = _require_auth_env()
    mgmt = ManagementClient(endpoint, admin_user, admin_pass)
    account = f"{uuid.uuid4().int % 10**12:012d}"
    other = f"{(int(account) + 1) % 10**12:012d}"
    user = f"form-{uuid.uuid4().hex[:10]}"
    password = uuid.uuid4().hex
    try:
        resp = mgmt.create_account(account, f"session-form-{uuid.uuid4().hex[:8]}")
        assert resp.status_code in (200, 201), resp.text
        resp = mgmt.create_user(account, user, password)
        assert resp.status_code in (200, 201), resp.text
        admin = Console(endpoint)
        admin.login(admin_user, admin_pass)
        iam = Console(endpoint)
        iam.login(f"{account}/{user}", password)
        yield {"endpoint": endpoint, "account": account, "other": other, "user": user,
               "admin": admin, "iam": iam}
    finally:
        mgmt.delete_user(account, user)
        mgmt.delete_account(account)


def _cases(w):
    for account in (w["account"], w["other"]):
        for path, valid, (wrong, error), self_service in _routes(account, w["user"]):
            if account == w["other"] and not path.startswith("/accounts/"):
                continue
            for shape, body, content_type in _bodies(valid, wrong):
                yield account, path, error, self_service, shape, body, content_type


@pytest.mark.parametrize("cookie", [None, "extenddb_session=" + "0" * 64],
                         ids=["no cookie", "unknown session"])
def test_a_request_without_a_session_gets_the_login_redirect(world, cookie):
    anonymous = Console(world["endpoint"])
    for _, path, _, _, shape, body, content_type in _cases(world):
        resp = anonymous.post(path, body, content_type, cookie)
        case = f"POST {path}, {shape}"
        assert resp.status_code == 303, f"{case}: {resp.status_code} {resp.text[:200]}"
        assert resp.headers.get("location") == "/console/login", case
        assert resp.text == "", case


def test_an_admin_session_gets_the_form_answers(world):
    for _, path, error, _, shape, body, content_type in _cases(world):
        resp = world["admin"].post(path, body, content_type)
        expected = _after_session(shape, error, (403, None, "CSRF token mismatch"))
        case = f"POST {path}, {shape}"
        got = (resp.status_code, resp.headers.get("location"), resp.text)
        assert got == expected, case


def test_an_iam_user_session_gets_the_form_answers(world):
    for account, path, error, self_service, shape, body, content_type in _cases(world):
        resp = world["iam"].post(path, body, content_type)
        if self_service and account == world["account"]:
            refused = (403, None, "CSRF token mismatch")
        else:
            refused = (303, "/console", "")
        expected = _after_session(shape, error, refused)
        case = f"POST {path}, {shape}"
        got = (resp.status_code, resp.headers.get("location"), resp.text)
        assert got == expected, case


def test_the_login_form_still_reads_its_body(world):
    anonymous = Console(world["endpoint"])
    resp = anonymous.post("/login", "x=1", FORM)
    assert resp.status_code == 422, resp.text
    assert resp.text == "Failed to deserialize form body: missing field `username`"
    resp = anonymous.post("/login", "x=1", "text/plain")
    assert resp.status_code == 415, resp.text
    assert resp.text == NO_FORM_TYPE


def _connection(endpoint: str) -> http.client.HTTPConnection:
    url = urllib.parse.urlsplit(endpoint)
    if url.scheme == "https":
        context = ssl.create_default_context()
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        return http.client.HTTPSConnection(url.hostname, url.port, timeout=60, context=context)
    return http.client.HTTPConnection(url.hostname, url.port, timeout=60)


@pytest.mark.parametrize("size", [64 * 1024, 1024 * 1024], ids=["64 KiB", "1 MiB"])
def test_a_client_that_sends_the_body_first_gets_the_redirect(world, size):
    """http.client sends the whole body, then reads; the same connection
    then serves a second request."""
    body = ("pad=" + "p" * size + "&account_name=zz&_csrf=bad").encode()
    for attempt in range(5):
        conn = _connection(world["endpoint"])
        try:
            conn.request("POST", "/console/accounts/new", body=body,
                         headers={"Content-Type": FORM})
            resp = conn.getresponse()
            assert resp.status == 303, f"attempt {attempt}: {resp.status}"
            assert resp.getheader("location") == "/console/login"
            assert resp.read() == b""
            # http.client drops the socket after `Connection: close` and
            # would open a new one for the next request.
            assert conn.sock is not None, f"attempt {attempt}: the server closed the connection"
            conn.request("GET", "/console/login")
            second = conn.getresponse()
            assert second.status == 200, f"attempt {attempt}: second request {second.status}"
            second.read()
        finally:
            conn.close()


def _open(url: urllib.parse.SplitResult) -> socket.socket:
    """A connection to the server, over TLS when `url` is https.

    A TLS handshake that fails is tried again, up to four attempts, and
    printed: no byte of the request has been sent then. Each call opens a
    new connection, because the server closes the connection of a body over
    the limit.
    """
    for attempt in range(4):
        raw = socket.create_connection((url.hostname, url.port), timeout=60)
        if url.scheme != "https":
            return raw
        context = ssl.create_default_context()
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        context.check_hostname = False
        context.verify_mode = ssl.CERT_NONE
        try:
            return context.wrap_socket(raw, server_hostname=url.hostname)
        except ssl.SSLError as e:
            raw.close()
            if attempt == 3:
                raise
            print(f"retrying after a TLS handshake failure: {e!r}")
    raise AssertionError("unreachable")


def _post_over_the_limit(endpoint: str, path: str, cookie: str | None):
    """POST a form declared as 3 MiB, send its first 2 MiB and 1 byte, and
    return the (status, Location, text) of the answer.

    The server answers once it has read past the 2 MiB limit and then
    closes the connection. Sending only what it reads keeps the answer from
    being lost to a connection the server has closed while the client still
    sends.
    """
    url = urllib.parse.urlsplit(endpoint)
    sock = _open(url)
    try:
        head = (f"POST /console{path} HTTP/1.1\r\nHost: {url.netloc}\r\n"
                f"Content-Type: {FORM}\r\nContent-Length: {BIG}\r\n")
        if cookie is not None:
            head += f"Cookie: {cookie}\r\n"
        sock.sendall((head + "\r\n").encode())
        # The server answers once it has read this last byte past the limit.
        sock.sendall(b"a=" + b"b" * (LIMIT - 1))
        answer = b""
        while b"\r\n\r\n" not in answer:
            data = sock.recv(65536)
            assert data, f"POST {path}: connection closed before the answer"
            answer += data
        header_block, _, rest = answer.partition(b"\r\n\r\n")
        lines = header_block.decode("latin-1").split("\r\n")
        status = int(lines[0].split(" ")[1])
        headers = {}
        for line in lines[1:]:
            name, _, value = line.partition(":")
            headers[name.strip().lower()] = value.strip()
        length = int(headers.get("content-length", "0"))
        while len(rest) < length:
            data = sock.recv(65536)
            assert data, f"POST {path}: connection closed in the answer body"
            rest += data
        return status, headers.get("location"), rest[:length].decode()
    finally:
        sock.close()


def test_a_body_over_the_limit_gets_the_redirect_or_the_form_error(world):
    """A form over 2 MiB: the login redirect without a session, the form's
    413 with one."""
    unknown = "extenddb_session=" + "0" * 64
    admin = world["admin"].http.cookies.get("extenddb_session")
    iam = world["iam"].http.cookies.get("extenddb_session")
    assert admin and iam, "the session cookies of the admin and the IAM user"
    callers = [
        ("no cookie", None, (303, "/console/login", "")),
        ("an unknown session", unknown, (303, "/console/login", "")),
        ("an admin session", f"extenddb_session={admin}", (413, None, TOO_LARGE)),
        ("an IAM-user session", f"extenddb_session={iam}", (413, None, TOO_LARGE)),
    ]
    seen = set()
    for _, path, _, _, _, _, _ in _cases(world):
        if path in seen:
            continue
        seen.add(path)
        for caller, cookie, expected in callers:
            got = _post_over_the_limit(world["endpoint"], path, cookie)
            assert got == expected, f"POST {path} over 2 MiB with {caller}"
