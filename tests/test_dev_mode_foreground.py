# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""`EXTENDDB__SERVER__FOREGROUND` on a dev-mode build with no configuration
file (issue #138).

A dev-mode build serves from built-in defaults when its configuration file
does not exist, and applies `EXTENDDB__` variables over them. With
`EXTENDDB__SERVER__FOREGROUND=1` it stays in the foreground and writes no PID
file; with `0` it daemonizes. tests/test_cli_foreground_config.py covers a
deployment with a configuration file.

These start a server of their own from EXTENDDB_BINARY, which must be a
dev-mode build, so they are gated on EXTENDDB_TEST_DEV_MODE.
"""

from __future__ import annotations

import os
import subprocess
import time
import urllib.request

import pytest

from lifecycle_helpers import EXTENDDB_BINARY, _find_free_port

pytestmark = pytest.mark.skipif(
    os.environ.get("EXTENDDB_TEST_DEV_MODE", "").strip() != "1",
    reason="requires a dev-mode build (set EXTENDDB_TEST_DEV_MODE=1)",
)

ENV_VAR = "EXTENDDB__SERVER__FOREGROUND"


def _healthy(port, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2)
            return True
        except Exception:
            time.sleep(0.5)
    return False


@pytest.fixture()
def zero_config(tmp_path):
    """An empty working directory with no configuration file, a HOME of its
    own and a port. Yields the server's environment, the directory, the port
    and the PID file a daemon would write."""
    work = tmp_path / "work"
    home = tmp_path / "home"
    work.mkdir()
    home.mkdir()
    port = _find_free_port()
    env = os.environ.copy()
    env.pop(ENV_VAR, None)
    env["HOME"] = str(home)
    pid_file = home / ".extenddb" / "run" / f"extenddb-{port}.pid"
    yield env, work, port, pid_file
    # A daemon left by a failed assertion is stopped.
    if pid_file.exists():
        subprocess.run(
            [EXTENDDB_BINARY, "stop", "--port", str(port)],
            cwd=work, env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=30,
        )


def _serve(env, work, port, tmp_path):
    assert not (work / "extenddb.toml").exists()
    out = open(tmp_path / "serve.stdout", "wb")
    err = open(tmp_path / "serve.stderr", "wb")
    with out, err:
        return subprocess.Popen(
            [EXTENDDB_BINARY, "serve", "--port", str(port)],
            cwd=work, env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=err,
        )


def _output(tmp_path):
    return "".join(
        f"--- {name}\n" + (tmp_path / f"serve.{name}").read_text(errors="replace")
        for name in ("stdout", "stderr")
    )


def test_environment_variable_runs_a_zero_config_dev_server_in_the_foreground(
    zero_config, tmp_path
):
    env, work, port, pid_file = zero_config
    env[ENV_VAR] = "1"
    proc = _serve(env, work, port, tmp_path)
    try:
        assert _healthy(port), "server did not become healthy\n" + _output(tmp_path)
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            pass
        assert proc.poll() is None, (
            f"serve exited {proc.returncode} while the server answered: it daemonized\n"
            + _output(tmp_path)
        )
        assert not pid_file.exists(), f"foreground mode wrote {pid_file}"
        # The dev build prints its seeded credentials to stdout; the banner
        # and the log go to stderr.
        stderr = (tmp_path / "serve.stderr").read_text(errors="replace")
        stdout = (tmp_path / "serve.stdout").read_text(errors="replace")
        assert "starting on" in stderr and "starting on" not in stdout, _output(tmp_path)
        assert "extenddb listening on" in stderr, _output(tmp_path)
    finally:
        proc.terminate()
        try:
            rc = proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=10)
            raise
    assert rc == 0, f"unexpected exit {rc}\n" + _output(tmp_path)


def test_environment_variable_off_daemonizes_a_zero_config_dev_server(zero_config, tmp_path):
    env, work, port, pid_file = zero_config
    env[ENV_VAR] = "0"
    proc = _serve(env, work, port, tmp_path)
    try:
        rc = proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        proc.terminate()
        proc.wait(timeout=15)
        pytest.fail("serve stayed in the foreground\n" + _output(tmp_path))
    assert rc == 0, f"exit {rc}\n" + _output(tmp_path)
    assert pid_file.exists(), f"the daemon wrote no PID file {pid_file}"
    assert _healthy(port, timeout=15), "the daemon did not answer"
    stop = subprocess.run(
        [EXTENDDB_BINARY, "stop", "--port", str(port)],
        cwd=work, env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True,
        timeout=30,
    )
    assert stop.returncode == 0, stop.stdout + stop.stderr
