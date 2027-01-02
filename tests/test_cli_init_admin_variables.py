# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""`init` and the in-memory SQLite server check EXTENDDB_ADMIN_USER and
EXTENDDB_ADMIN_PASSWORD as the management API checks a new admin.

The name must be 1 to 64 letters, digits, `-` or `_`. The password must be at
most 72 bytes. A value that is not valid UTF-8 is refused. `init` refuses a
bad value after its config file check and before any TLS, database or config
file work, so these tests run it in a fresh HOME and working directory and
require that nothing is left behind. The SQLite class runs when the binary is
a SQLite build; the PostgreSQL class runs when
EXTENDDB_TEST_PG_CONNECTION_STRING is set and the binary is a PostgreSQL
build. Each skips otherwise. Only made-up values are used.
"""

from __future__ import annotations

import os
import subprocess

import pytest

from lifecycle_helpers import (
    PG_ADMIN_CONN,
    PG_CONN,
    _find_free_port,
    _init_args,
    _patch_config_port,
    _set_run_dir,
    _wait_for_server,
)

EXTENDDB_BINARY = os.environ.get(
    "EXTENDDB_BINARY",
    os.path.join(os.path.dirname(__file__), "..", "target", "release", "extenddb"),
)

GOOD_PASSWORD = "Made-up-pw-1"
NAME_RULE = "admin_name must be 1-64 characters, alphanumeric, hyphens, or underscores"
PASSWORD_RULE = "password must not exceed 72 bytes (bcrypt limit)"

# (id, EXTENDDB_ADMIN_USER, EXTENDDB_ADMIN_PASSWORD, text the refusal contains)
BAD_VALUES = [
    ("name-with-space", "ops admin", GOOD_PASSWORD, f"EXTENDDB_ADMIN_USER is not valid: {NAME_RULE}"),
    ("name-65-chars", "a" * 65, GOOD_PASSWORD, f"EXTENDDB_ADMIN_USER is not valid: {NAME_RULE}"),
    ("password-73-bytes", "svc_admin_x1", "p" * 73, f"EXTENDDB_ADMIN_PASSWORD is not valid: {PASSWORD_RULE}"),
    ("name-not-utf8", "nm_bad_x1\udcff", GOOD_PASSWORD, "EXTENDDB_ADMIN_USER must contain valid UTF-8"),
    ("password-not-utf8", "svc_admin_x1", "pw_bad_x1\udcff", "EXTENDDB_ADMIN_PASSWORD must contain valid UTF-8"),
]


def _run(args, home, cwd, user=None, password=None, timeout=60):
    """Run the binary in a fresh HOME and working directory."""
    env = os.environ.copy()
    env.pop("EXTENDDB_ADMIN_USER", None)
    env.pop("EXTENDDB_ADMIN_PASSWORD", None)
    env["HOME"] = str(home)
    if user is not None:
        env["EXTENDDB_ADMIN_USER"] = user
    if password is not None:
        env["EXTENDDB_ADMIN_PASSWORD"] = password
    res = subprocess.run(
        [EXTENDDB_BINARY, *args],
        cwd=cwd,
        env=env,
        capture_output=True,
        stdin=subprocess.DEVNULL,
        timeout=timeout,
        check=False,
    )
    # `out` and `err` are the output as text, for the message checks. The raw
    # bytes stay in `stdout` and `stderr` for the checks that a refused value
    # was not printed.
    res.out = _text(res.stdout)
    res.err = _text(res.stderr)
    return res


def _text(data):
    """Output as text for message checks. Decoding with `replace` can hide a
    printed non-UTF-8 value, so the value checks use the raw bytes."""
    return data.decode("utf-8", errors="replace")


def _assert_not_printed(res, *values):
    """None of the values is in the output: not as the bytes the child
    received, and, for a value that is not UTF-8, not as its readable part
    either, which a lossy print would leave."""
    output = res.stdout + res.stderr
    for value in values:
        assert os.fsencode(value) not in output, "a refused value was printed"
        if "\udcff" in value:
            assert value.split("\udcff")[0].encode() not in output, "its readable part was printed"
            assert "\ufffd" not in _text(output), "a lossy copy of it was printed"


def _files(*roots):
    """Every file and directory under the roots, as paths relative to each root."""
    found = []
    for root in roots:
        for dirpath, dirnames, filenames in os.walk(root):
            for name in dirnames + filenames:
                found.append(os.path.relpath(os.path.join(dirpath, name), root))
    return sorted(found)


@pytest.fixture()
def dirs(tmp_path):
    if not os.path.isfile(EXTENDDB_BINARY):
        pytest.skip(f"extenddb binary not found at {EXTENDDB_BINARY}")
    home = tmp_path / "home"
    work = tmp_path / "work"
    home.mkdir()
    work.mkdir()
    return home, work


class TestInitAdminVariablesSqlite:
    def _init(self, dirs, *extra, user=None, password=None):
        home, work = dirs
        res = _run(
            ["init", "--backend", "sqlite", "--config", str(work / "extenddb.toml"), *extra],
            home,
            work,
            user,
            password,
        )
        if "this binary is built with" in res.err:
            pytest.skip("extenddb binary was not built with the SQLite backend")
        return res

    @pytest.mark.parametrize(
        "user,password,message",
        [v[1:] for v in BAD_VALUES],
        ids=[v[0] for v in BAD_VALUES],
    )
    def test_a_bad_value_is_refused_and_leaves_nothing(self, dirs, user, password, message):
        res = self._init(dirs, user=user, password=password)
        assert res.returncode == 1, (res.out, res.err)
        assert f"Error: {message}" in res.err, res.err
        _assert_not_printed(res, user, password)
        # No config, database, lock file or TLS material in the working
        # directory or in the fresh HOME (~/.extenddb/tls).
        assert _files(*dirs) == []

    def test_a_valid_pair_still_inits(self, dirs):
        """The same run with valid values writes files, so the check above
        is not an empty listing by accident."""
        res = self._init(dirs, user="ops_1", password=GOOD_PASSWORD)
        assert res.returncode == 0, (res.out, res.err)
        assert "Admin user 'ops_1' created" in res.out
        files = _files(*dirs)
        assert "extenddb.toml" in files
        assert os.path.join(".extenddb", "tls", "cert.pem") in files

    @pytest.mark.parametrize("value", [None, ""], ids=["unset", "empty"])
    def test_unset_and_empty_values_generate_the_admin(self, dirs, value):
        res = self._init(dirs, user=value, password=value)
        assert res.returncode == 0, (res.out, res.err)
        assert "Username: admin" in res.out

    def test_an_existing_config_is_answered_before_the_values_are_checked(self, dirs):
        """Without --overwrite an existing config gives exit 255, as before
        the check existed, even when a value is bad."""
        _, work = dirs
        (work / "extenddb.toml").write_text("# kept\n")
        res = self._init(dirs, user="ops admin", password=GOOD_PASSWORD)
        assert res.returncode == 255, (res.out, res.err)
        assert "already exists" in res.err
        assert (work / "extenddb.toml").read_text() == "# kept\n"

    def test_overwrite_with_a_bad_value_keeps_the_config(self, dirs):
        """The check is before the config file work, so a refused value does
        not replace the config that --overwrite would."""
        home, work = dirs
        (work / "extenddb.toml").write_text("# kept\n")
        res = self._init(dirs, "--overwrite", user="ops admin", password=GOOD_PASSWORD)
        assert res.returncode == 1, (res.out, res.err)
        assert (work / "extenddb.toml").read_text() == "# kept\n"
        assert _files(home) == []
        assert sorted(os.listdir(work)) == ["extenddb.toml"]


class TestMemoryServerAdminVariablesSqlite:
    """A SQLite server on `:memory:` writes its admin at start from the same
    variables, and refuses a bad value instead of starting."""

    @pytest.fixture()
    def memory_config(self, dirs):
        home, work = dirs
        config = work / "extenddb.toml"
        res = _run(
            ["init", "--backend", "sqlite", "--config", str(config)],
            home,
            work,
            "ops_1",
            GOOD_PASSWORD,
        )
        if "this binary is built with" in res.err:
            pytest.skip("extenddb binary was not built with the SQLite backend")
        assert res.returncode == 0, (res.out, res.err)
        text = config.read_text()
        assert 'path = "' in text
        import re

        config.write_text(re.sub(r'(?m)^path = ".*"$', 'path = ":memory:"', text, count=1))
        port = _find_free_port()
        _patch_config_port(str(config), port)
        _set_run_dir(str(config), str(work / "run"))
        return home, work, str(config), port

    @pytest.mark.parametrize(
        "user,password,message",
        [v[1:] for v in BAD_VALUES],
        ids=[v[0] for v in BAD_VALUES],
    )
    def test_a_bad_value_stops_the_server(self, memory_config, user, password, message):
        home, work, config, _ = memory_config
        res = _run(["serve", "--foreground", "--config", config], home, work, user, password, 30)
        assert res.returncode != 0, (res.out, res.err)
        assert message in res.out + res.err, (res.out, res.err)
        _assert_not_printed(res, user, password)

    def test_valid_values_start_the_server(self, memory_config):
        home, work, config, port = memory_config
        env = os.environ.copy()
        env.update(
            HOME=str(home), EXTENDDB_ADMIN_USER="ops_1", EXTENDDB_ADMIN_PASSWORD=GOOD_PASSWORD
        )
        proc = subprocess.Popen(
            [EXTENDDB_BINARY, "serve", "--foreground", "--config", config],
            cwd=work,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            assert _wait_for_server(port, timeout=30)
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


class TestInitAdminVariablesPostgres:
    @pytest.fixture()
    def pg(self, request, dirs):
        if not PG_CONN:
            pytest.skip("EXTENDDB_TEST_PG_CONNECTION_STRING not set")
        return request.getfixturevalue("cli_env")

    def _databases(self):
        import psycopg2

        conn = psycopg2.connect(PG_ADMIN_CONN + "/postgres")
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT datname FROM pg_database")
                return {row[0] for row in cur.fetchall()}
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "user,password,message",
        [v[1:] for v in BAD_VALUES],
        ids=[v[0] for v in BAD_VALUES],
    )
    def test_a_bad_value_is_refused_and_creates_nothing(self, pg, dirs, user, password, message):
        home, work = dirs
        before = self._databases()
        res = _run(
            ["init", "--backend", "postgres", *_init_args(pg), "--config", pg["config_path"]],
            home,
            work,
            user,
            password,
        )
        if "this binary is built with" in res.err:
            pytest.skip("extenddb binary was not built with the PostgreSQL backend")
        assert res.returncode == 1, (res.out, res.err)
        assert f"Error: {message}" in res.err, res.err
        _assert_not_printed(res, user, password)
        assert self._databases() == before
        assert not os.path.exists(pg["config_path"])
        assert _files(*dirs) == []
