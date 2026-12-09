# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CLI lifecycle tests for extenddb (init -> serve -> status -> stop -> destroy).

Shared lifecycle helpers and the `cli_env` fixture live in `lifecycle_helpers.py`; the
fixture is re-exported via `conftest.py` for auto-discovery. These require a
PostgreSQL instance (EXTENDDB_TEST_PG_CONNECTION_STRING) and a built binary, and
are excluded from the backend-agnostic pytest suite.
"""

import os
import time
import uuid

import pytest

from lifecycle_helpers import (
    PG_ADMIN_CONN,
    PG_ADMIN_PASS,
    PG_ADMIN_USER,
    PG_CONN,
    _drop_database,
    _fail_if_no_binary,
    _fail_if_no_pg,
    _find_free_port,
    _init_args,
    _patch_config_port,
    _pg_args,
    _run_extenddb,
    _wait_for_server,
)

class TestCliLifecycle:
    """Test the full extenddb CLI lifecycle."""

    def test_version(self):
        """extenddb version prints version info."""
        _fail_if_no_binary()
        result = _run_extenddb("version")
        assert "extenddb" in result.stdout.lower()

    def test_init_creates_schema(self, cli_env):
        """extenddb init creates the catalog schema and TLS certs."""
        result = _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        assert result.returncode == 0

        # TLS certs should exist
        assert os.path.isfile(os.path.join(cli_env["tls_dir"], "cert.pem"))
        assert os.path.isfile(os.path.join(cli_env["tls_dir"], "key.pem"))

    def test_data_migrations_tracked(self, cli_env):
        """init writes the legacy data ledger rows in the data DB's schema_history.

        Migration 1 records every legacy data migration file and the legacy
        code migration there, so a release before 0.1.15 started against this
        catalog finds nothing to replay.
        """
        import psycopg2

        result = _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        assert result.returncode == 0

        # The data database is the catalog name without the "_catalog" suffix.
        data_db = cli_env["db_name"][: -len("_catalog")]
        conn = psycopg2.connect(PG_ADMIN_CONN + "/" + data_db)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT filename FROM schema_history ORDER BY filename")
                tracked = {row[0] for row in cur.fetchall()}
        finally:
            conn.close()

        assert "001_data_schema.sql" in tracked, tracked
        assert "002_gsi_pending.sql" in tracked, tracked
        # The legacy code migration's row: v0.1.14 runs it whenever the name is
        # missing.
        assert "003_gsi_base_key_index" in tracked, tracked

    def test_migrate_applies_a_migration_pending_in_the_data_database(self, cli_env):
        """`extenddb migrate` applies a migration whose catalog body is recorded
        and whose data body is not.

        Each database has its own ledger, and a migration counts as applied only
        when every database it touches records it. Simulates a deployment whose
        data database lost migration 1 (its `gsi_pending` table and its ledger
        row), then asserts the preview reports it, changes nothing, and that
        `migrate --yes` applies it.
        """
        import psycopg2

        result = _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        assert result.returncode == 0

        data_db = cli_env["db_name"][: -len("_catalog")]

        def _data_conn():
            return psycopg2.connect(PG_ADMIN_CONN + "/" + data_db)

        conn = _data_conn()
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("DROP TABLE IF EXISTS gsi_pending")
                cur.execute("DELETE FROM extenddb_migrations WHERE id = 1")
                cur.execute("SELECT to_regclass('public.gsi_pending') IS NOT NULL")
                assert cur.fetchone()[0] is False
        finally:
            conn.close()

        # Without --yes, migrate reports the pending body and exits 3.
        pending = _run_extenddb(
            "migrate", *_pg_args(),
            config=cli_env["config_path"],
            check=False,
        )
        assert pending.returncode == 3, pending.stdout + pending.stderr
        assert "1 baseline (data, breaking)" in pending.stdout, pending.stdout

        # With --yes, migrate applies it in the data database.
        applied = _run_extenddb(
            "migrate", "--yes", *_pg_args(),
            config=cli_env["config_path"],
            check=False,
        )
        assert applied.returncode == 0, applied.stdout + applied.stderr
        assert "Applied 1 baseline" in applied.stdout, applied.stdout

        conn = _data_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT to_regclass('public.gsi_pending') IS NOT NULL")
                assert cur.fetchone()[0] is True
                cur.execute("SELECT count(*) FROM extenddb_migrations WHERE id = 1")
                assert cur.fetchone()[0] == 1
                # The per-index queue columns.
                cur.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_name = 'gsi_pending'"
                )
                cols = {row[0] for row in cur.fetchall()}
                assert {"worker_partition", "ready_at", "index_context"} <= cols, cols
        finally:
            conn.close()

    def test_migrate_applies_the_base_key_index_migration(self, cli_env):
        """`extenddb migrate` applies migration 4 (`index_table_base_key`), the
        code body that gives every index table its base key index, and does not
        run it again once recorded.

        The base key index makes GSI propagation deletes (`WHERE base_pk = $1
        AND base_sk_* = $2`) index scans instead of sequential scans. New tables
        get it at creation; migration 4 adds it to tables created before the
        index existed, building it with `CREATE INDEX CONCURRENTLY` outside a
        transaction. This checks it goes through the same pending, apply and
        ledger flow as the other migrations: reported as pending, applied with
        `--yes`, recorded, and up to date on a second run.
        """
        import psycopg2

        result = _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        assert result.returncode == 0

        data_db = cli_env["db_name"][: -len("_catalog")]

        def _data_conn():
            return psycopg2.connect(PG_ADMIN_CONN + "/" + data_db)

        # Remove only the data database's ledger row for migration 4.
        conn = _data_conn()
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute("DELETE FROM extenddb_migrations WHERE id = 4")
        finally:
            conn.close()

        pending = _run_extenddb(
            "migrate", *_pg_args(),
            config=cli_env["config_path"],
            check=False,
        )
        assert pending.returncode == 3, pending.stdout + pending.stderr
        assert "4 index_table_base_key (data, breaking)" in pending.stdout, pending.stdout

        applied = _run_extenddb(
            "migrate", "--yes", *_pg_args(),
            config=cli_env["config_path"],
            check=False,
        )
        assert applied.returncode == 0, applied.stdout + applied.stderr
        assert "Applied 4 index_table_base_key" in applied.stdout, applied.stdout

        conn = _data_conn()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT count(*) FROM extenddb_migrations WHERE id = 4")
                assert cur.fetchone()[0] == 1
        finally:
            conn.close()

        # A second migrate finds nothing pending.
        again = _run_extenddb(
            "migrate", "--yes", *_pg_args(),
            config=cli_env["config_path"],
            check=False,
        )
        assert again.returncode == 0, again.stdout + again.stderr
        assert "up to date" in again.stdout.lower(), again.stdout

    def test_init_serve_status_stop(self, cli_env):
        """Full lifecycle: init → serve → status → stop."""
        # Init
        result = _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        assert result.returncode == 0
        _patch_config_port(cli_env["config_path"], cli_env["port"])

        # Serve (daemonizes)
        result = _run_extenddb("serve", config=cli_env["config_path"])
        assert result.returncode == 0

        # Wait for server to be healthy
        assert _wait_for_server(cli_env["port"]), "Server did not become healthy"

        # Status should report running
        result = _run_extenddb("status", config=cli_env["config_path"])
        assert result.returncode == 0
        assert "running" in result.stdout.lower() or "pid" in result.stdout.lower()

        # Stop
        result = _run_extenddb("stop", config=cli_env["config_path"])
        assert result.returncode == 0

        # Status should report not running
        time.sleep(1)
        result = _run_extenddb("status", config=cli_env["config_path"], check=False)
        # Status returns non-zero when not running
        assert result.returncode != 0 or "not running" in result.stdout.lower()

    def test_init_serve_stop_destroy(self, cli_env):
        """Full lifecycle including destroy."""
        # Init
        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        _patch_config_port(cli_env["config_path"], cli_env["port"])

        # Serve
        _run_extenddb("serve", config=cli_env["config_path"])
        assert _wait_for_server(cli_env["port"])

        # Stop
        _run_extenddb("stop", config=cli_env["config_path"])
        time.sleep(1)

        # Destroy
        result = _run_extenddb("destroy", "--yes", *_pg_args(), config=cli_env["config_path"])
        assert result.returncode == 0

    def test_serve_without_init_fails(self, cli_env):
        """extenddb serve without init should fail."""
        result = _run_extenddb("serve", config=cli_env["config_path"], check=False)
        assert result.returncode != 0

    def test_destroy_without_yes_fails(self, cli_env):
        """extenddb destroy without --yes should fail."""
        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        result = _run_extenddb("destroy", config=cli_env["config_path"], check=False)
        assert result.returncode != 0

    def test_double_init_fails(self, cli_env):
        """extenddb init on an already-initialized database should fail."""
        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        result = _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            check=False,
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        # Second init should fail (catalog already exists)
        assert result.returncode != 0

    def test_stop_when_not_running(self, cli_env):
        """extenddb stop when no server is running should handle gracefully."""
        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        # `init` writes the default port, whose PID file belongs to the shared
        # test server; move this deployment to its own port before `stop`.
        _patch_config_port(cli_env["config_path"], cli_env["port"])
        result = _run_extenddb("stop", config=cli_env["config_path"], check=False)
        # Should exit non-zero or report not running
        # (exact behavior depends on implementation)
        assert result.returncode != 0 or "not running" in result.stdout.lower()

    def test_init_with_unix_socket(self, cli_env):
        """extenddb init with Unix socket path generates valid connection string and daemon starts."""
        import platform
        import psycopg2

        # Only run on Linux or macOS
        if platform.system() not in ("Linux", "Darwin"):
            pytest.skip(f"Unix socket test only runs on Linux/macOS, not {platform.system()}")

        # Try to find PostgreSQL's Unix socket by connecting without host
        # (psycopg2 defaults to Unix socket on Linux/macOS)
        socket_path = None
        try:
            # Connect using Unix socket to discover the socket directory
            conn = psycopg2.connect(
                dbname="postgres",
                user=PG_ADMIN_USER,
                password=PG_ADMIN_PASS,
            )
            # Query the socket directory from PostgreSQL
            with conn.cursor() as cur:
                cur.execute("SHOW unix_socket_directories")
                socket_dirs = cur.fetchone()[0]
                # Take the first directory if multiple are listed
                socket_path = socket_dirs.split(",")[0].strip()
            conn.close()

            # Verify the socket directory exists and is accessible
            if not os.path.isdir(socket_path):
                socket_path = None
        except Exception as e:
            # If Unix socket connection fails, PostgreSQL might not be configured for it
            # This is expected and we skip the test rather than fail
            pytest.skip(f"PostgreSQL Unix socket not available: {e}")

        if not socket_path:
            pytest.skip("PostgreSQL Unix socket directory not found")

        # Override pg_host with Unix socket path
        cli_env["pg_host"] = socket_path

        # Init with Unix socket
        result = _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        assert result.returncode == 0, f"Init failed: {result.stderr}"

        # Verify config contains percent-encoded socket path
        with open(cli_env["config_path"]) as f:
            config_content = f.read()

        # Socket path should be percent-encoded in connection string
        encoded_path = socket_path.replace("/", "%2F")
        assert encoded_path in config_content, (
            f"Connection string should contain percent-encoded socket path {encoded_path}"
        )

        # Verify daemon can start with the generated config
        _patch_config_port(cli_env["config_path"], cli_env["port"])
        result = _run_extenddb("serve", config=cli_env["config_path"])
        assert result.returncode == 0, f"Serve failed: {result.stderr}"

        # Wait for server to be healthy
        assert _wait_for_server(cli_env["port"]), "Server did not become healthy with Unix socket connection"

        # Stop
        _run_extenddb("stop", config=cli_env["config_path"])

    def test_daemon_resolves_relative_paths_from_its_start_directory(self, cli_env, tmp_path):
        """serve without --foreground keeps the directory it was started in as
        its working directory, so the relative run_dir, TLS files and import
        and export roots of its config resolve there, as with --foreground,
        and so do relative paths in requests. The fixture's teardown stops
        the daemon."""
        import platform
        import re
        import shutil

        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        _patch_config_port(cli_env["config_path"], cli_env["port"])
        shutil.copytree(cli_env["tls_dir"], tmp_path / "tls")
        config = (tmp_path / "extenddb.toml").read_text()
        for pattern, line in (
            (r"(?m)^cert_path = .*$", 'cert_path = "tls/cert.pem"'),
            (r"(?m)^key_path = .*$", 'key_path = "tls/key.pem"'),
            (r"(?m)^# run_dir = .*$", 'run_dir = "rel-run"'),
        ):
            config, n = re.subn(pattern, line, config, count=1)
            assert n == 1, pattern
        config += '\n[import]\npaths = ["rel-imports"]\n\n[export]\npaths = ["rel-exports"]\n'
        (tmp_path / "extenddb.toml").write_text(config)

        result = _run_extenddb("serve", config="extenddb.toml", cwd=tmp_path, check=False)
        assert result.returncode == 0, result.stdout + result.stderr
        assert _wait_for_server(cli_env["port"]), "Server did not become healthy"
        for root in ("rel-imports", "rel-exports"):
            assert (tmp_path / root).is_dir(), root
        pid_file = tmp_path / "rel-run" / f"extenddb-{cli_env['port']}.pid"
        assert pid_file.is_file(), f"no PID file at {pid_file}"
        if platform.system() == "Linux":
            # A relative FilePath or FileSource.Path resolves against it.
            cwd = os.readlink(f"/proc/{int(pid_file.read_text())}/cwd")
            assert cwd == os.path.realpath(tmp_path), cwd

    def test_daemon_runs_in_root_when_serve_cannot_enter_its_start_directory(
        self, cli_env, tmp_path
    ):
        """When serve cannot enter the directory it was started in, it warns and
        the daemon runs in / as before. Every path in this configuration is
        absolute, so the daemon serves. The fixture's teardown stops it."""
        import platform
        import re
        import subprocess

        if os.geteuid() == 0:
            pytest.skip("root can enter a directory of mode 000")
        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        _patch_config_port(cli_env["config_path"], cli_env["port"])
        config = open(cli_env["config_path"]).read()
        config, n = re.subn(
            r"(?m)^# run_dir = .*$", f'run_dir = "{cli_env["run_dir"]}"', config, count=1
        )
        assert n == 1
        open(cli_env["config_path"], "w").write(config)
        start_dir = tmp_path / "no-entry"
        start_dir.mkdir()
        try:
            # The child takes the permissions of its start directory away
            # after it enters it and before serve runs, as `chmod 000 .` in a
            # shell would.
            result = subprocess.run(
                [cli_env["binary"], "serve", "--config", cli_env["config_path"]],
                capture_output=True, text=True, timeout=30, stdin=subprocess.DEVNULL,
                cwd=start_dir, preexec_fn=lambda: os.chmod(".", 0),
            )
        finally:
            start_dir.chmod(0o755)
        assert result.returncode == 0, result.stdout + result.stderr
        assert (
            "WARNING: serve cannot enter the directory it was started in" in result.stderr
        ), result.stderr
        assert _wait_for_server(cli_env["port"]), "Server did not become healthy"
        if platform.system() == "Linux":
            pid_file = os.path.join(cli_env["run_dir"], f"extenddb-{cli_env['port']}.pid")
            with open(pid_file) as f:
                assert os.readlink(f"/proc/{int(f.read())}/cwd") == "/"


class TestCliMultiInstance:
    """Test multi-instance isolation — two extenddb instances on different ports/databases."""

    def test_two_instances_isolated(self, tmp_path):
        """Two extenddb instances with different configs don't interfere."""
        _fail_if_no_pg()
        _fail_if_no_binary()

        from urllib.parse import urlparse
        parsed = urlparse(PG_CONN)
        pg_host = parsed.hostname or "localhost"
        pg_port = str(parsed.port or 5432)

        instances = []
        for i in range(2):
            db_name = f"extenddb_multi_{uuid.uuid4().hex[:8]}_catalog"
            port = _find_free_port()
            inst_dir = tmp_path / f"inst{i}"
            os.makedirs(str(inst_dir), exist_ok=True)

            config_path = str(inst_dir / "extenddb.toml")

            instances.append(
                {
                    "db_name": db_name,
                    "config_path": config_path,
                    "port": port,
                    "pg_host": pg_host,
                    "pg_port": pg_port,
                }
            )

        try:
            # Init both
            for inst in instances:
                result = _run_extenddb(
                    "init", *_init_args(inst),
                    config=inst["config_path"],
                    env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
                )
                assert result.returncode == 0
                _patch_config_port(inst["config_path"], inst["port"])

            # Serve both
            for inst in instances:
                result = _run_extenddb("serve", config=inst["config_path"])
                assert result.returncode == 0

            # Both should be healthy
            for inst in instances:
                assert _wait_for_server(inst["port"]), (
                    f"Instance on port {inst['port']} did not become healthy"
                )

            # Both should report running
            for inst in instances:
                result = _run_extenddb("status", config=inst["config_path"])
                assert result.returncode == 0

        finally:
            # Cleanup: stop and destroy both
            for inst in instances:
                try:
                    _run_extenddb(
                        "stop", config=inst["config_path"], check=False, timeout=10
                    )
                except Exception:
                    pass
                try:
                    _run_extenddb(
                        "destroy",
                        "--yes",
                        *_pg_args(),
                        config=inst["config_path"],
                        check=False,
                        timeout=10,
                    )
                except Exception:
                    pass
                _drop_database(inst["db_name"])
                if inst["db_name"].endswith("_catalog"):
                    _drop_database(inst["db_name"][:-len("_catalog")])
