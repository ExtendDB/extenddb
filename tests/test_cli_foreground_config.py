# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""`server.foreground` and `EXTENDDB__SERVER__FOREGROUND` (issue #138).

`extenddb serve` runs in the foreground when `--foreground` is passed, when
`[server] foreground = true` is in the configuration file, or when
`EXTENDDB__SERVER__FOREGROUND` turns it on. The variable wins over the file,
and the flag turns the mode on whatever the other two say.

A foreground server stays the child of the process that started it, prints
its banner and its log to stderr and nothing to stdout, and writes no PID file
unless `--write-pid-file` is passed. A daemon's parent exits 0 once the daemon
answers `/health`, and the daemon writes a PID file.

Like the other CLI lifecycle tests these require a PostgreSQL instance
(EXTENDDB_TEST_PG_CONNECTION_STRING) and a built binary, and are excluded from
the backend-agnostic pytest suite. tests/test_dev_mode_foreground.py covers a
dev-mode build with no configuration file.
"""

from __future__ import annotations

import os
import subprocess

import pytest

from lifecycle_helpers import (
    EXTENDDB_BINARY,
    _init_args,
    _patch_config_port,
    _run_extenddb,
    _wait_for_server,
)

ENV_VAR = "EXTENDDB__SERVER__FOREGROUND"


def _deployment(cli_env, tmp_path, server_lines=""):
    """`init` a deployment under a HOME of its own, on the fixture's port,
    with `server_lines` added to `[server]`. Returns the environment for the
    server and the path of the PID file a daemon would write."""
    home = str(tmp_path / "home")
    os.makedirs(home, exist_ok=True)
    env = {"HOME": home}
    result = _run_extenddb(
        "init", *_init_args(cli_env),
        config=cli_env["config_path"],
        env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!", **env},
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    _patch_config_port(cli_env["config_path"], cli_env["port"])
    if server_lines:
        with open(cli_env["config_path"]) as f:
            content = f.read()
        assert content.count("\n[server]\n") == 1, "one [server] header"
        content = content.replace("\n[server]\n", f"\n[server]\n{server_lines}", 1)
        with open(cli_env["config_path"], "w") as f:
            f.write(content)
    full_env = os.environ.copy()
    full_env.pop(ENV_VAR, None)
    full_env.update(env)
    pid_file = os.path.join(home, ".extenddb", "run", f"extenddb-{cli_env['port']}.pid")
    return full_env, pid_file


class _Serve:
    """`serve` with stdout and stderr written to two files under `tmp_path`.

    With `default_config`, `serve` gets no `--config` and runs in the
    directory of the fixture's config file, which is named `extenddb.toml`,
    the name `serve` looks for by default."""

    def __init__(self, cli_env, env, tmp_path, *flags, default_config=False):
        self.out_path = tmp_path / "serve.stdout"
        self.err_path = tmp_path / "serve.stderr"
        args = [EXTENDDB_BINARY, "serve", *flags]
        cwd = None
        if default_config:
            assert os.path.basename(cli_env["config_path"]) == "extenddb.toml"
            cwd = os.path.dirname(cli_env["config_path"])
        else:
            args += ["--config", cli_env["config_path"]]
        with open(self.out_path, "wb") as out, open(self.err_path, "wb") as err:
            self.proc = subprocess.Popen(
                args, stdout=out, stderr=err, stdin=subprocess.DEVNULL, env=env, cwd=cwd,
            )

    def stdout(self) -> str:
        return self.out_path.read_text(errors="replace")

    def stderr(self) -> str:
        return self.err_path.read_text(errors="replace")

    def output(self) -> str:
        return f"--- stdout\n{self.stdout()}--- stderr\n{self.stderr()}"


def _stop(cli_env, env):
    return _run_extenddb(
        "stop", config=cli_env["config_path"], check=False,
        env_override={"HOME": env["HOME"]}, timeout=20,
    )


def _assert_foreground_while_healthy(cli_env, serve, pid_file, expect_pid_file=False):
    """`serve` answers `/health` while the process it started still runs, has
    written nothing to stdout, and has written its banner and its listening
    log line to stderr. The PID file exists only when `expect_pid_file`."""
    healthy = _wait_for_server(cli_env["port"], timeout=30)
    assert healthy, "server did not become healthy:\n" + serve.output()
    # A daemon's parent exits right after the daemon answers; give it the
    # time to do so before checking that the process is still running.
    try:
        serve.proc.wait(timeout=3)
    except subprocess.TimeoutExpired:
        pass
    assert serve.proc.poll() is None, (
        f"serve exited {serve.proc.returncode} while the server answered: "
        "it daemonized\n" + serve.output()
    )
    assert os.path.exists(pid_file) == expect_pid_file, (
        f"PID file {pid_file} exists: {os.path.exists(pid_file)}"
    )
    assert serve.stdout() == "", "foreground mode wrote to stdout\n" + serve.output()
    err = serve.stderr()
    assert "starting on" in err, "no banner on stderr\n" + serve.output()
    assert "extenddb listening on" in err, "no log line on stderr\n" + serve.output()


def _terminate(cli_env, env, serve, pid_file):
    """SIGTERM the server and require exit 0. A daemon left behind by a
    failed assertion is stopped, so it does not outlive the test."""
    serve.proc.terminate()
    try:
        rc = serve.proc.wait(timeout=15)
    except subprocess.TimeoutExpired:
        serve.proc.kill()
        serve.proc.wait(timeout=10)
        raise
    finally:
        if os.path.exists(pid_file):
            _stop(cli_env, env)
    return rc


def _assert_runs_in_foreground(cli_env, env, pid_file, tmp_path, *flags, **kwargs):
    serve = _Serve(cli_env, env, tmp_path, *flags, **kwargs)
    try:
        _assert_foreground_while_healthy(cli_env, serve, pid_file)
    finally:
        rc = _terminate(cli_env, env, serve, pid_file)
    assert rc == 0, f"unexpected exit {rc}\n" + serve.output()


def _assert_daemonizes(cli_env, env, pid_file, tmp_path, *flags):
    """`serve`'s own process exits 0 once the daemon answers, and the daemon
    writes its PID file. The daemon is stopped before returning."""
    serve = _Serve(cli_env, env, tmp_path, *flags)
    try:
        rc = serve.proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        serve.proc.terminate()
        serve.proc.wait(timeout=15)
        pytest.fail("serve stayed in the foreground\n" + serve.output())
    try:
        assert rc == 0, f"exit {rc}\n" + serve.output()
        assert os.path.exists(pid_file), f"the daemon wrote no PID file {pid_file}"
        assert _wait_for_server(cli_env["port"], timeout=15), "the daemon did not answer"
    finally:
        stop = _stop(cli_env, env)
    assert stop.returncode == 0, stop.stdout + stop.stderr


class TestForegroundFromConfiguration:
    def test_config_file_key_runs_serve_in_the_foreground(self, cli_env, tmp_path):
        env, pid_file = _deployment(cli_env, tmp_path, "foreground = true\n")
        serve = _Serve(cli_env, env, tmp_path)
        try:
            _assert_foreground_while_healthy(cli_env, serve, pid_file)
            # With no PID file, `stop` names both ways foreground mode is set.
            stop = _stop(cli_env, env)
            assert stop.returncode != 0
            assert "`[server] foreground = true`" in stop.stderr, stop.stdout + stop.stderr
            assert serve.proc.poll() is None, "`stop` must not have stopped the server"
        finally:
            rc = _terminate(cli_env, env, serve, pid_file)
        assert rc == 0, f"unexpected exit {rc}\n" + serve.output()

    def test_config_file_key_found_by_the_default_config_search(self, cli_env, tmp_path):
        env, pid_file = _deployment(cli_env, tmp_path, "foreground = true\n")
        _assert_runs_in_foreground(cli_env, env, pid_file, tmp_path, default_config=True)

    def test_environment_variable_runs_serve_in_the_foreground(self, cli_env, tmp_path):
        env, pid_file = _deployment(cli_env, tmp_path)
        env[ENV_VAR] = "1"
        _assert_runs_in_foreground(cli_env, env, pid_file, tmp_path)

    def test_environment_variable_off_wins_over_the_file(self, cli_env, tmp_path):
        env, pid_file = _deployment(cli_env, tmp_path, "foreground = true\n")
        env[ENV_VAR] = "false"
        _assert_daemonizes(cli_env, env, pid_file, tmp_path)

    def test_flag_wins_over_the_environment_and_the_file(self, cli_env, tmp_path):
        env, pid_file = _deployment(cli_env, tmp_path, "foreground = false\n")
        env[ENV_VAR] = "0"
        _assert_runs_in_foreground(cli_env, env, pid_file, tmp_path, "--foreground")

    def test_config_file_key_with_write_pid_file_is_stopped_by_stop(self, cli_env, tmp_path):
        env, pid_file = _deployment(cli_env, tmp_path, "foreground = true\n")
        serve = _Serve(cli_env, env, tmp_path, "--write-pid-file")
        try:
            _assert_foreground_while_healthy(cli_env, serve, pid_file, expect_pid_file=True)
            with open(pid_file) as f:
                assert int(f.read().strip()) == serve.proc.pid
            # Launched without blocking: until the test reaps the server it is
            # a zombie, which `stop`'s liveness check counts as running.
            stop = subprocess.Popen(
                [EXTENDDB_BINARY, "stop", "--config", cli_env["config_path"]],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                stdin=subprocess.DEVNULL, text=True, env=env,
            )
            rc = serve.proc.wait(timeout=30)
            out, err = stop.communicate(timeout=30)
            assert stop.returncode == 0, out + err
            assert rc == 0, f"unexpected exit {rc}\n" + serve.output()
            assert not os.path.exists(pid_file), "the PID file should be removed"
        finally:
            if serve.proc.poll() is None:
                serve.proc.kill()
                serve.proc.wait(timeout=10)
