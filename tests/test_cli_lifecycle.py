# Copyright 2026 ExtendDB contributors
# SPDX-License-Identifier: Apache-2.0

"""CLI lifecycle tests for extenddb (init -> serve -> status -> stop -> destroy).

Shared lifecycle helpers and the `cli_env` fixture live in `lifecycle_helpers.py`; the
fixture is re-exported via `conftest.py` for auto-discovery. These require a
PostgreSQL instance (EXTENDDB_TEST_PG_CONNECTION_STRING) and a built binary, and
are excluded from the backend-agnostic pytest suite.
"""

import json
import os
import time
import uuid

import pytest

from lifecycle_helpers import (
    PG_ADMIN_CONN,
    PG_ADMIN_PASS,
    PG_ADMIN_USER,
    PG_CONN,
    PG_USER,
    _drop_database,
    _fail_if_no_binary,
    _fail_if_no_pg,
    _find_free_port,
    _init_args,
    _patch_config_port,
    _pg_args,
    _run_extenddb,
    _set_run_dir,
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
        assert "has not answered /health" not in result.stderr, result.stderr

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

    def test_daemon_resolves_a_relative_bulk_store_path_against_the_shell(
        self, cli_env, tmp_path, monkeypatch
    ):
        """A relative `[bulk.filesystem] path` is made absolute at config
        load, against the directory `serve` is started in, so the daemon,
        whose working directory is `/`, creates the store root there and one
        StartBulkPutItems loads a row from a file beneath it."""
        import platform

        from bulk_put import bulk_helpers as bh
        from conftest import wait_for_active
        from management_helpers import ManagementClient

        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        _patch_config_port(cli_env["config_path"], cli_env["port"])
        with open(cli_env["config_path"], "a") as f:
            f.write('\n[bulk]\n\n[bulk.filesystem]\npath = "relative-buckets"\n')
        # Another directory than the one that holds the config.
        start_dir = tmp_path / "start"
        start_dir.mkdir()

        result = _run_extenddb(
            "serve", config=cli_env["config_path"], cwd=str(start_dir), check=False,
        )
        assert result.returncode == 0, result.stdout + result.stderr
        assert _wait_for_server(cli_env["port"]), "Server did not become healthy"
        if platform.system() == "Linux":
            # The PID file is in the default run_dir, $HOME/.extenddb/run.
            pid_file = os.path.join(
                os.environ["HOME"], ".extenddb", "run", f"extenddb-{cli_env['port']}.pid"
            )
            with open(pid_file) as f:
                daemon_pid = int(f.read().strip())
            assert os.readlink(f"/proc/{daemon_pid}/cwd") == "/"
        root = start_dir / "relative-buckets"
        assert root.is_dir()
        assert not os.path.exists("/relative-buckets")

        endpoint = f"https://127.0.0.1:{cli_env['port']}"
        monkeypatch.setattr(bh, "ENDPOINT", endpoint)
        mgmt = ManagementClient(endpoint, "admin", "TestPass1!")
        account, creds = bh._provision_account(mgmt, "bulk-root")
        ddb = bh._boto_client(creds)
        ddb.create_table(
            TableName="relative-root",
            KeySchema=[{"AttributeName": "pk", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "pk", "AttributeType": "S"}],
            BillingMode="PAY_PER_REQUEST",
        )
        wait_for_active(ddb, "relative-root")
        # The account directory is the server's; the bucket is the caller's.
        bucket = root / account / "loads"
        (bucket / "in").mkdir(parents=True)
        (bucket / "in" / "part-0.json").write_text(json.dumps(bh.row("k1")) + "\n")

        started = bh.extenddb_request(
            "StartBulkPutItems", bh.start_body("relative-root", "loads"), creds
        )["BulkOperationDescription"]
        done = bh.wait_until_terminal(started["BulkOperationArn"], creds=creds)
        assert done["BulkOperationStatus"] == "COMPLETED", done
        item = ddb.get_item(TableName="relative-root", Key={"pk": {"S": "k1"}})
        assert item["Item"] == {"pk": {"S": "k1"}}

        result = _run_extenddb("stop", config=cli_env["config_path"])
        assert result.returncode == 0

    def test_serve_without_init_fails(self, cli_env):
        """extenddb serve without init should fail."""
        result = _run_extenddb("serve", config=cli_env["config_path"], check=False)
        assert result.returncode != 0

    def test_serve_fails_when_the_daemon_reaches_the_catalog_connection_limit(self, cli_env):
        """serve exits 1 when the daemon exits before it answers /health, later than
        the 3 s serve used to watch. Here the catalog database admits one session.
        The catalog check of serve before the fork opens one at a time and passes.
        The daemon holds its registration on one, and its next session waits for a
        free one until its connect timeout of 10 s."""
        import psycopg2

        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        _patch_config_port(cli_env["config_path"], cli_env["port"])
        admin = psycopg2.connect(PG_ADMIN_CONN + "/postgres")
        admin.autocommit = True
        limit = 'ALTER DATABASE "{}" CONNECTION LIMIT {}'.format
        try:
            cur = admin.cursor()
            cur.execute("SELECT rolsuper FROM pg_roles WHERE rolname = %s", (PG_USER,))
            if cur.fetchone() == (True,):
                pytest.skip("PostgreSQL applies no connection limit to a superuser")
            cur.execute(limit(cli_env["db_name"], 1))
            started = time.monotonic()
            result = _run_extenddb("serve", config=cli_env["config_path"], check=False, timeout=180)
            took = time.monotonic() - started
        finally:
            admin.cursor().execute(limit(cli_env["db_name"], -1))
            admin.close()
        assert result.returncode == 1, result.stdout + result.stderr
        assert "exited during startup" in result.stderr, result.stderr
        assert 3 < took < 60, f"the daemon failed after {took:.1f} s"

    def test_serve_reports_a_daemon_still_starting_after_its_wait(self, cli_env):
        """A daemon that has not answered /health 60 s after the fork is reported
        started with a warning, and goes on: here its startup waits on a lock
        that the test holds in its catalog."""
        import psycopg2

        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        _patch_config_port(cli_env["config_path"], cli_env["port"])
        holder = psycopg2.connect(PG_ADMIN_CONN + "/" + cli_env["db_name"])
        try:
            holder.cursor().execute("LOCK TABLE vector_indexes IN ACCESS EXCLUSIVE MODE")
            started = time.monotonic()
            result = _run_extenddb("serve", config=cli_env["config_path"], check=False, timeout=180)
            took = time.monotonic() - started
        finally:
            holder.close()
        assert result.returncode == 0, result.stdout + result.stderr
        assert "has not answered /health within 60 seconds; it is still starting" in result.stderr, (
            result.stderr
        )
        assert 60 <= took < 90, f"serve returned after {took:.1f} s"
        assert _wait_for_server(cli_env["port"]), "the daemon did not finish starting"

    def test_serve_checks_the_port_a_daemon_bound_with_port_0(self, cli_env):
        """With --port 0 the system picks the daemon's port, and serve checks that
        port: it reports the daemon started at once and names the port. The PID
        file is named for that port, so status and stop find the daemon there."""
        import re

        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        result = _run_extenddb(
            "serve", "--port", "0", config=cli_env["config_path"], check=False, timeout=180
        )
        # The banner names the bound port before the fork, so the daemon is
        # stopped on that port also when a check below fails.
        port = re.search(r"starting on 127\.0\.0\.1:(\d+)", result.stdout).group(1)
        try:
            started = re.search(r"server started \(pid (\d+), 127\.0\.0\.1:(\d+)\)", result.stdout)
            assert result.returncode == 0 and started, result.stdout + result.stderr
            pid = started.group(1)
            assert "has not answered /health" not in result.stderr, result.stderr
            assert started.group(2) == port != "0", result.stdout
            status = _run_extenddb("status", "--port", port, config=cli_env["config_path"])
            assert status.stdout == f"extenddb is running on port {port} (pid {pid})\n"
        finally:
            stop = _run_extenddb("stop", "--port", port, config=cli_env["config_path"], check=False)
        assert (stop.returncode, stop.stdout) == (0, f"extenddb stopped (pid {pid})\n"), stop.stderr

    def test_catalog_check_refuses_beside_a_daemon_configured_with_port_0(self, cli_env):
        """With port = 0 in the configuration, the PID file is named for the
        port the system picked. catalog-check reads the configuration's port, so
        it looks at every PID file in the run directory and refuses to run
        beside the daemon. The test gives the daemon a run directory of its
        own, because the default one also holds the PID files of other
        servers, such as the shared test server."""
        import re

        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        _patch_config_port(cli_env["config_path"], 0)
        _set_run_dir(cli_env["config_path"], cli_env["run_dir"])
        result = _run_extenddb("serve", config=cli_env["config_path"], check=False, timeout=180)
        port = re.search(r"starting on 127\.0\.0\.1:(\d+)", result.stdout).group(1)
        try:
            started = re.search(r"server started \(pid (\d+), ", result.stdout)
            assert result.returncode == 0 and started, result.stdout + result.stderr
            check = _run_extenddb(
                "catalog-check", "--fix", config=cli_env["config_path"], check=False
            )
            assert (check.returncode, check.stdout) == (1, ""), check.stdout + check.stderr
            assert (
                f"Server is running (PID {started.group(1)}). Stop it with `extenddb stop` "
                "before running catalog-check." in check.stderr
            ), check.stderr
        finally:
            _run_extenddb("stop", "--port", port, config=cli_env["config_path"], check=False)

    def test_serve_reports_a_daemon_that_exits_at_startup_without_a_probe_timeout(
        self, cli_env, tmp_path
    ):
        """serve drops its copy of the listening socket before it waits for the
        daemon. A daemon that exits at startup, here on a TLS certificate that
        does not parse, is reported failed without waiting out a /health probe
        (3 s) on a socket that nothing serves."""
        import re

        _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        _patch_config_port(cli_env["config_path"], cli_env["port"])
        bad_cert = tmp_path / "bad-cert.pem"
        bad_cert.write_text("not a certificate\n")
        config = open(cli_env["config_path"]).read()
        config, n = re.subn(r"(?m)^cert_path = .*$", f'cert_path = "{bad_cert}"', config, count=1)
        assert n == 1
        open(cli_env["config_path"], "w").write(config)
        started = time.monotonic()
        result = _run_extenddb("serve", config=cli_env["config_path"], check=False)
        took = time.monotonic() - started
        assert result.returncode == 1, result.stdout + result.stderr
        assert "exited during startup" in result.stderr, result.stderr
        assert took < 2, f"serve reported the failed start after {took:.1f} s"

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

    def _init_from_connection_string(self, cli_env, userinfo, query):
        """Run `init` with a config file whose connection string holds `userinfo`
        and `query`, and the host and port as flags. Returns the result, the
        role name, and the database names `init` left that hold a `?`."""
        import psycopg2

        role = f"fx2066_{uuid.uuid4().hex[:8]}"
        cli_env.setdefault("roles", []).append(role)
        conn_string = (
            f"postgresql://{userinfo.format(role=role)}"
            f"@{cli_env['pg_host']}:{cli_env['pg_port']}/{cli_env['db_name']}{query}"
        )
        with open(cli_env["config_path"], "w") as f:
            f.write(f'[storage.postgres]\nconnection_string = "{conn_string}"\n')
        result = _run_extenddb(
            "init", "--overwrite", *_pg_args(),
            "--pg-host", cli_env["pg_host"], "--pg-port", cli_env["pg_port"],
            config=cli_env["config_path"],
            check=False,
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        try:
            admin = psycopg2.connect(PG_ADMIN_CONN + "/postgres")
            admin.autocommit = True
            with admin.cursor() as cur:
                cur.execute("SELECT datname FROM pg_database WHERE datname LIKE %s", ("%?%",))
                odd = [row[0] for row in cur.fetchall() if cli_env["db_name"][:-8] in row[0]]
            admin.close()
        finally:
            if result.returncode == 0:
                _run_extenddb(
                    "destroy", "--yes", *_pg_args(),
                    config=cli_env["config_path"], check=False, timeout=60,
                )
        return result, role, odd

    def test_init_reads_a_query_password_like_sqlx(self, cli_env):
        """Issue #1786: a `password` query parameter is not part of the catalog
        database name that `init` creates, and no output holds the password."""
        result, role, odd = self._init_from_connection_string(
            cli_env, "{role}", "?password=Zq7Qpw1"
        )
        assert odd == [], f"init created a database named after the query: {odd}"
        assert result.returncode == 0, result.stderr.replace("Zq7Qpw1", "<pw>")
        assert "Zq7Qpw1" not in result.stdout + result.stderr

    def test_init_reads_a_raw_at_sign_in_the_password_like_sqlx(self, cli_env):
        """Issues #1620 and #1786: an `@` in the password, not percent-encoded,
        `init` reads the host after the last `@`, so `--pg-host` does not
        conflict, and no output holds any of the password."""
        result, role, odd = self._init_from_connection_string(
            cli_env, "{role}:Zq7@Xq", ""
        )
        out = result.stdout + result.stderr
        assert "Zq7" not in out and "@Xq" not in out
        assert result.returncode == 0, out

    def _pg_has(self, sql, arg):
        import psycopg2

        admin = psycopg2.connect(PG_ADMIN_CONN + "/postgres")
        try:
            with admin.cursor() as cur:
                cur.execute(sql, (arg,))
                return cur.fetchone() is not None
        finally:
            admin.close()

    def test_init_refuses_a_query_option_it_cannot_carry(self, cli_env):
        """`init` opens its connections from the parts of the string and writes
        the string back, so `sslmode` would be dropped unseen. It refuses the
        string before it connects, creates a database, or rewrites the config."""
        role = f"fx2066_{uuid.uuid4().hex[:8]}"
        cli_env.setdefault("roles", []).append(role)
        conn_string = (
            f"postgresql://{role}:Zq7Opw1@{cli_env['pg_host']}:{cli_env['pg_port']}"
            f"/{cli_env['db_name']}?sslmode=require&application_name=ZqApp"
        )
        text = f'[storage.postgres]\nconnection_string = "{conn_string}"\n'
        with open(cli_env["config_path"], "w") as f:
            f.write(text)
        result = _run_extenddb(
            "init", "--overwrite", *_pg_args(),
            "--pg-host", cli_env["pg_host"], "--pg-port", cli_env["pg_port"],
            config=cli_env["config_path"], check=False,
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        out = result.stdout + result.stderr
        assert result.returncode != 0, out
        assert "sslmode" in out and "application_name" in out, out
        assert "Zq7Opw1" not in out and "ZqApp" not in out, out
        with open(cli_env["config_path"]) as f:
            assert f.read() == text, "init rewrote the config"
        assert not self._pg_has(
            "SELECT 1 FROM pg_database WHERE datname LIKE %s", cli_env["db_name"][:-8] + "%"
        ), "init created a database"
        assert not self._pg_has("SELECT 1 FROM pg_roles WHERE rolname = %s", role)

    def test_destroy_refuses_a_query_option_it_cannot_carry(self, cli_env):
        """`destroy` opens its admin connection from the parts of the string, so
        it refuses a string with `sslmode` and drops nothing."""
        result = _run_extenddb(
            "init", *_init_args(cli_env),
            config=cli_env["config_path"],
            env_override={"EXTENDDB_ADMIN_PASSWORD": "TestPass1!"},
        )
        assert result.returncode == 0, result.stderr
        with open(cli_env["config_path"]) as f:
            original = f.read()
        with_option = original.replace(
            f"/{cli_env['db_name']}\"", f"/{cli_env['db_name']}?sslmode=require\"", 1
        )
        assert with_option != original, "the config holds no connection string to change"
        with open(cli_env["config_path"], "w") as f:
            f.write(with_option)
        try:
            result = _run_extenddb(
                "destroy", "--yes", *_pg_args(),
                config=cli_env["config_path"], check=False, timeout=60,
            )
            out = result.stdout + result.stderr
            assert result.returncode != 0, out
            assert "sslmode" in out, out
            # Nothing connected, so the refusal is not a connection failure.
            assert "Cannot connect as admin" not in out, out
            assert self._pg_has(
                "SELECT 1 FROM pg_database WHERE datname = %s", cli_env["db_name"]
            ), "destroy dropped the catalog database"
        finally:
            with open(cli_env["config_path"], "w") as f:
                f.write(original)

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
