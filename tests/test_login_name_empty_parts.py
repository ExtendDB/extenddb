# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""Login names with an empty admin name, account id or user name.

Such a name names no admin and no IAM user. A wrong password for it is
answered as for any unknown name: ``Invalid credentials`` (401 on the
management API, the login page with the error on the console) for the first
five attempts from one address, and 429 from then on. Another address is
counted apart.

ExtendDB-only: the management API and the console are ExtendDB surfaces.
"""

from __future__ import annotations

import pytest

from test_rate_limiting import (
    _LOCKOUT_THRESHOLD,
    _TIMEOUT,
    _require_extenddb_env,
    _session_from_fresh_loopback_address,
)

# Empty account id, empty user name, both, and an empty name. The name is
# split at its first "/", so "//" is an empty account id and the user "/".
_NAMES = ["/nobody", "123456789012/", "/", "", "//"]


@pytest.fixture
def endpoint():
    endpoint, _, _ = _require_extenddb_env()
    return endpoint.rstrip("/")


def _management(session, endpoint, name):
    return session.get(
        f"{endpoint}/management/accounts",
        auth=(name, "wrong-password"),
        timeout=_TIMEOUT,
        verify=not endpoint.startswith("https://"),
    )


def _console(session, endpoint, name):
    return session.post(
        f"{endpoint}/console/login",
        data={"username": name, "password": "wrong-password"},
        allow_redirects=False,
        timeout=_TIMEOUT,
        verify=not endpoint.startswith("https://"),
    )


def _attempts(send, endpoint, name):
    """Six attempts from one fresh address and one from a second."""
    first = _session_from_fresh_loopback_address(endpoint)
    second = _session_from_fresh_loopback_address(endpoint)
    try:
        answers = [send(first, endpoint, name) for _ in range(_LOCKOUT_THRESHOLD + 1)]
        return answers, send(second, endpoint, name)
    finally:
        first.close()
        second.close()


@pytest.mark.parametrize("name", _NAMES)
def test_management_answers_401_then_429(endpoint, name):
    answers, other = _attempts(_management, endpoint, name)
    for n, resp in enumerate(answers[:_LOCKOUT_THRESHOLD], start=1):
        assert resp.status_code == 401, f"attempt {n}: {resp.status_code} {resp.text!r}"
        assert resp.text == "Invalid credentials", f"attempt {n}: {resp.text!r}"
    last = answers[_LOCKOUT_THRESHOLD]
    assert last.status_code == 429, f"{last.status_code} {last.text!r}"
    assert "too many" in last.text.lower(), last.text
    assert other.status_code == 401, f"second address: {other.status_code} {other.text!r}"


@pytest.mark.parametrize("name", _NAMES)
def test_console_answers_invalid_credentials_then_429(endpoint, name):
    answers, other = _attempts(_console, endpoint, name)
    for n, resp in enumerate(answers[:_LOCKOUT_THRESHOLD], start=1):
        assert resp.status_code == 200, f"attempt {n}: {resp.status_code}"
        assert "Invalid credentials" in resp.text, f"attempt {n}"
    last = answers[_LOCKOUT_THRESHOLD]
    assert last.status_code == 429, f"{last.status_code}"
    assert "Too many failed login attempts" in last.text
    assert other.status_code == 200, f"second address: {other.status_code}"
    assert "Invalid credentials" in other.text
