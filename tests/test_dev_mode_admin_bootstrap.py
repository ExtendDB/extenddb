# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""A dev-mode server on a file database writes its admin at the first start
only (#2073).

The first start writes the admin that EXTENDDB_ADMIN_USER and
EXTENDDB_ADMIN_PASSWORD name, or `admin` with a generated password. A later
start against the same file writes no other admin, whether the variables name
another admin or are unset. It logs a warning that names the admin the
database holds when the variable names another one, a warning when a password
variable was not applied, and the rule when a value would be refused at a
first start. It starts on such a value.

Each test starts the binary itself, with no config file, a fresh HOME and its
own database file, so it needs a dev-mode build (EXTENDDB_TEST_DEV_MODE=1).
EXTENDDB_TEST_DEV_PORT picks the port; a free one is used otherwise. Only
made-up passwords are used.
"""

from __future__ import annotations

import os
import secrets
import subprocess
import time

import pytest
import requests

from lifecycle_helpers import _find_free_port

pytestmark = pytest.mark.skipif(
    os.environ.get("EXTENDDB_TEST_DEV_MODE", "").strip() != "1",
    reason="requires a dev-mode build (set EXTENDDB_TEST_DEV_MODE=1)",
)

EXTENDDB_BINARY = os.environ.get(
    "EXTENDDB_BINARY",
    os.path.join(os.path.dirname(__file__), "..", "target", "release", "extenddb"),
)

WARNING = "EXTENDDB_ADMIN_USER names no admin of this database, so no admin was written."
PASSWORD_WARNING = "EXTENDDB_ADMIN_PASSWORD was not applied"
NAME_RULE = "EXTENDDB_ADMIN_USER is not valid: admin_name must be 1-64 characters"


class _DevServer:
    """Starts and stops the binary on one database file."""

    def __init__(self, tmp_path):
        if not os.path.isfile(EXTENDDB_BINARY):
            pytest.skip(f"extenddb binary not found at {EXTENDDB_BINARY}")
        self.dir = tmp_path
        (tmp_path / "home").mkdir()
        self.port = int(os.environ.get("EXTENDDB_TEST_DEV_PORT") or _find_free_port())
        self.starts = 0

    def start(self, user=None, password=None):
        """Start the server, wait for it, and return its process."""
        self.starts += 1
        env = {
            k: v
            for k, v in os.environ.items()
            if not k.startswith("EXTENDDB_ADMIN_") and not k.startswith("EXTENDDB__")
        }
        env["HOME"] = str(self.dir / "home")
        env["EXTENDDB__STORAGE__SQLITE__PATH"] = str(self.dir / "extenddb.sqlite")
        if user is not None:
            env["EXTENDDB_ADMIN_USER"] = user
        if password is not None:
            env["EXTENDDB_ADMIN_PASSWORD"] = password
        self.out = self.dir / f"start-{self.starts}.out"
        with open(self.out, "wb") as out:
            proc = subprocess.Popen(
                [
                    EXTENDDB_BINARY,
                    "serve",
                    "--foreground",
                    "-p",
                    str(self.port),
                    "--config",
                    str(self.dir / "none.toml"),
                ],
                cwd=self.dir,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=out,
                stderr=subprocess.STDOUT,
            )
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                pytest.fail(f"the server exited {proc.returncode}: {self.output()}")
            try:
                resp = requests.get(f"{self.url}/health", timeout=2)
                if resp.ok:
                    return proc
            except requests.RequestException:
                pass
            time.sleep(0.25)
        self.stop(proc)
        pytest.fail(f"the server did not start: {self.output()}")

    @staticmethod
    def stop(proc):
        proc.terminate()
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.port}"

    def output(self):
        return self.out.read_text(errors="replace")

    def admins(self, user, password):
        """The admin names, read as `user`, or the status of the refusal."""
        resp = requests.get(f"{self.url}/management/admins", auth=(user, password), timeout=10)
        if resp.status_code != 200:
            return resp.status_code
        return sorted(a["admin_name"] for a in resp.json())


def _password():
    return "Made-up-" + secrets.token_hex(8)


@pytest.fixture()
def server(tmp_path):
    return _DevServer(tmp_path)


def _first_start(server, password):
    proc = server.start("ops_1", password)
    try:
        assert server.admins("ops_1", password) == ["ops_1"]
    finally:
        server.stop(proc)


def test_another_name_at_a_later_start_writes_no_second_admin(server):
    first, second = _password(), _password()
    _first_start(server, first)

    proc = server.start("ops_2", second)
    try:
        assert server.admins("ops_1", first) == ["ops_1"]
        assert server.admins("ops_2", second) == 401
    finally:
        server.stop(proc)
    output = server.output()
    assert WARNING in output, output
    assert "The database holds the admin ops_1." in output, output
    assert "ops_2" not in output, output
    assert second not in output, "the password was printed"


def test_unset_variables_at_a_later_start_write_no_second_admin(server):
    first = _password()
    _first_start(server, first)

    proc = server.start()
    try:
        assert server.admins("ops_1", first) == ["ops_1"]
    finally:
        server.stop(proc)
    output = server.output()
    assert "Username: admin" not in output, output
    assert WARNING not in output, output


def test_the_first_start_with_unset_variables_writes_the_generated_admin(server):
    """The generated admin is still written into a database with no admin,
    and a later start prints no new password for it."""
    proc = server.start()
    try:
        output = server.output()
        assert "Username: admin" in output, output
        password = output.split("Password: ", 1)[1].split()[0]
        assert server.admins("admin", password) == ["admin"]
    finally:
        server.stop(proc)

    proc = server.start("ops_2", _password())
    try:
        assert server.admins("admin", password) == ["admin"]
    finally:
        server.stop(proc)
    output = server.output()
    assert "Password: " not in output, output
    assert "The database holds the admin admin." in output, output


def test_the_held_name_with_a_new_password_changes_nothing_and_says_so(server):
    first, second = _password(), _password()
    _first_start(server, first)

    proc = server.start("ops_1", second)
    try:
        assert server.admins("ops_1", first) == ["ops_1"]
        assert server.admins("ops_1", second) == 401
    finally:
        server.stop(proc)
    output = server.output()
    assert WARNING not in output, output
    assert PASSWORD_WARNING in output, output
    assert second not in output, "the password was printed"


def test_empty_variables_at_a_later_start_give_no_warning(server):
    first = _password()
    _first_start(server, first)

    proc = server.start("", "")
    try:
        assert server.admins("ops_1", first) == ["ops_1"]
    finally:
        server.stop(proc)
    output = server.output()
    assert WARNING not in output, output
    assert PASSWORD_WARNING not in output, output


def test_a_refused_name_at_a_later_start_starts_and_gives_the_rule(server):
    """A name the management API refuses stops a first start; a later start
    that finds an admin starts, writes nothing, and logs the rule."""
    first = _password()
    _first_start(server, first)

    proc = server.start("ops.admin")
    try:
        assert server.admins("ops_1", first) == ["ops_1"]
    finally:
        server.stop(proc)
    output = server.output()
    assert WARNING in output, output
    assert NAME_RULE in output, output
    assert "ops.admin" not in output, output
