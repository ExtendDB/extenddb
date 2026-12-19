---
description: "Running ExtendDB on your own servers: single host, split host, managed PostgreSQL, containers, air-gapped, and the production checklist."
---

# Deployment

> See [NOTICE](https://github.com/ExtendDB/extenddb/blob/main/docs/NOTICE.md) for important disclaimers.

This guide covers deploying ExtendDB in various environments beyond local development.

> **Backend-specific sections.** This guide covers deployment concerns common to
> all storage backends, and uses PostgreSQL, the default and reference backend,
> for concrete examples. Sections headed *PostgreSQL* apply only to that backend.
> For other backends, see their setup docs:
> [Cassandra setup](../cassandra-setup.md) (experimental; local and production)
> and [MongoDB setup](../install-from-source.md#install-mongodb). SQLite does not need a separate
> backend service; see its section in [Install from source](../install-from-source.md#initialize-on-sqlite).

## Architecture Overview

ExtendDB is a single Rust binary that connects to the storage backend it was built with (PostgreSQL by default; see [Storage backends](../storage-backends.md)). All durable state lives in the backend; ExtendDB keeps only short-lived credential, policy, and table-metadata caches in process. This means:

- Running more than one ExtendDB instance against one catalog is not supported (see [Multi-Instance Considerations](#multi-instance-considerations))
- The backend's own HA, backup, and replication tools provide durability; with `[backup.store]` configured (file-backed SQLite has one by default), table backups go to the store on PostgreSQL, SQLite and MongoDB; without one, and always on Cassandra, they are in-catalog backups inside the database; the [Backup and Restore manual](14-backup-and-restore.md) covers both
- ExtendDB can run anywhere the storage backend is reachable

## Deployment Models

### Single-Node

ExtendDB and its storage backend on the same host. Simplest setup, suitable for development, CI, and small workloads.

```
┌──────────────────────────────┐
│  Host                        │
│  ┌──────────┐  ┌───────────┐ │
│  │ ExtendDB │──│  Storage  │ │
│  │          │  │  backend  │ │
│  └──────────┘  └───────────┘ │
└──────────────────────────────┘
```

```bash
extenddb init
extenddb serve --config extenddb.toml
```

### Separated Database

ExtendDB on an application server, the storage backend on a dedicated database
server or managed service.

```
┌──────────┐       ┌──────────────┐
│ App Host │──────▶│   DB Host    │
│ ExtendDB │       │   Backend    │
└──────────┘       └──────────────┘
```

Point ExtendDB at the remote backend at init time, and use an encrypted
connection. The flags and connection-string format are backend-specific: for
PostgreSQL see [Configuring PostgreSQL](#configuring-postgresql) below; for
Cassandra see [Cassandra setup](../cassandra-setup.md).

### Managed Database

ExtendDB works with managed database services as well as self-managed servers.
The managed-service topology is the same as Separated Database: ExtendDB on an
application host, the backend provided as a service. For the PostgreSQL managed
services ExtendDB supports (Amazon RDS and Aurora, Google Cloud SQL, Azure
Database), see [Configuring PostgreSQL](#configuring-postgresql).

### Containerized

ExtendDB runs in Docker or Kubernetes. The binary has no runtime dependencies beyond libc and network access to the storage backend.

Example Dockerfile:

```dockerfile
# Match rust-version in Cargo.toml, and the Debian release of the runtime stage
FROM rust:1.94.0-bookworm AS builder
WORKDIR /src
COPY . .
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y ca-certificates tini && rm -rf /var/lib/apt/lists/*
COPY --from=builder /src/target/release/extenddb /usr/local/bin/extenddb
COPY extenddb.toml /etc/extenddb/extenddb.toml
COPY entrypoint.sh /usr/local/bin/entrypoint.sh
RUN chmod +x /usr/local/bin/entrypoint.sh
EXPOSE 18443
# `extenddb healthcheck` needs no shell or curl, so it also works on a
# distroless/scratch base. It probes GET /health over loopback.
HEALTHCHECK --interval=10s --timeout=5s --start-period=15s --retries=3 \
  CMD ["/usr/local/bin/extenddb", "healthcheck", "--config", "/etc/extenddb/extenddb.toml"]
ENTRYPOINT ["tini", "--"]
CMD ["/usr/local/bin/entrypoint.sh"]
```

Run the server with `serve --foreground` (alias `--no-daemon`), or with
`[server] foreground = true` in its configuration or
`EXTENDDB__SERVER__FOREGROUND=1` in its environment, so it stays PID 1's
child and receives `SIGTERM` directly. In foreground mode ExtendDB writes no PID
file and never creates `run_dir`, so the root filesystem can be read-only. Use
`tini` as PID 1 to reap any stray children and forward signals:

```bash
#!/bin/sh
# entrypoint.sh
set -e
CONFIG=/etc/extenddb/extenddb.toml
# The preview takes no lock and exits 3 when migrations are pending. Only then
# does migrate --yes run, which waits for every running server of the catalog
# to stop, so a start beside another server with nothing to apply does not
# wait for it.
rc=0
extenddb migrate --config "$CONFIG" || rc=$?
if [ "$rc" -eq 3 ]; then
  extenddb migrate --yes --config "$CONFIG"
elif [ "$rc" -ne 0 ]; then
  exit "$rc"
fi
exec extenddb serve --foreground --config "$CONFIG"
```

`extenddb stop` cannot stop a foreground server, because there is no PID file to
read; stop the container instead, which delivers `SIGTERM` and triggers the same
graceful shutdown. With a request and a backup job still running the shutdown
takes up to 65 seconds before the workers stop, and up to 106 seconds in all
when the database is slow to answer (the admin guide's Stopping section); a
runtime whose grace period is shorter (Docker's default is 10 s) kills the
process during the request or job drain, and the reconciler resolves the job's
row as it does after a crash. The repository's compose files set
`stop_grace_period: 110s`, above that sum; a compose file of your own needs
the same. Outside a container, where you may want `stop` to work, add
`--write-pid-file`; it writes the PID file to the usual `run_dir` path, which
then has to be writable.

`extenddb healthcheck` exits 0 when the server is
listening, completing TLS, and serving HTTP. Use it as a liveness probe, which is
what a Docker `HEALTHCHECK` and a Kubernetes `livenessProbe` are for. `/health`
does not query the storage backend, and for a liveness probe that is the behaviour you
want: one that failed on a database outage would restart every replica at once.
A backend that is unreachable at startup does stop the server from listening, so
container start-up failures are still caught.

There is no readiness endpoint, so do not expect a Kubernetes `readinessProbe`
on `/health` to remove a replica from service when its database becomes
unreachable. Treat backend failures as something clients retry through.

For Kubernetes, run `extenddb init` as an init container or a one-time Job, then deploy ExtendDB as a Deployment with the generated `extenddb.toml` mounted as a ConfigMap or Secret. A deployment that keeps its stored secrets under a key-encryption key (KEK) file (the admin guide's [Encryption Key](05-admin-guide.md#encryption-key) section) mounts the KEK as a Secret volume with `defaultMode: 0400`, runs the pod with `securityContext: {runAsUser: 10001, runAsGroup: 10001, fsGroup: 10001}`, and points `EXTENDDB__AUTH__ENCRYPTION__KEY_FILE` at the mounted file. kubelet gives the file to root with group 10001 at mode 0440, which the server accepts only when its effective group is 10001. The server cannot see who belongs to that group, and every member can read the file, so give group 10001 no other members. Without `fsGroup` the file belongs to group root and uid 10001 cannot open it. Secrets are unencrypted in etcd unless the cluster enables encryption at rest. The `extenddb encryption-key` commands that need every server stopped run as a Job that mounts the same Secret while the Deployment has 0 replicas.

To upgrade on Kubernetes, run one replica with the Deployment strategy `Recreate`, and apply the new release's Deployment together with a migration Job that uses the serving Secret. On PostgreSQL with `[auth.encryption] key_file` set, the Job also mounts the KEK Secret and sets `EXTENDDB__AUTH__ENCRYPTION__KEY_FILE` and the `securityContext` as the Deployment does. `migrate` opens the catalog's `data_database_connection_string` row with that KEK. The Job runs the preview first, which takes no lock, and `migrate --yes` only when the preview exits 3. Its container runs this as its `command`, with `CONFIG` set to the path of the config file:

```sh
sh -c 'extenddb migrate --config "$CONFIG"; rc=$?; [ "$rc" -eq 3 ] || exit "$rc"; exec extenddb migrate --config "$CONFIG" --yes'
```

On a release with nothing to apply, the preview exits 0, so the Job succeeds even when a pod of the new release is already serving; `migrate --yes` would wait for that server and exit 6. When migrations are pending, the Job's `migrate --yes` waits for the old pod's registration to end while that pod finishes its termination grace period, for up to its `--lock-timeout`. That timeout, 60 seconds by default, has to be longer than the old pod takes to stop. A pod of the new release that starts before the Job finishes exits 3, and Kubernetes restarts it after its CrashLoopBackOff delay, which grows up to 5 minutes.

Do not run the Job as a Helm pre-upgrade hook: Helm runs the hook while the old pod still serves, so from 0.1.15 on its `migrate --yes` would exit 6 on every release that has a migration to apply, and on the upgrade from 0.1.14 or an earlier release it would migrate the catalog under the old server. Do not migrate in the pod either. Leave the `migrate` line out of the entrypoint above, and leave `catalog_upgrade` at its default, `refuse`, with no `EXTENDDB__SERVER__CATALOG_UPGRADE` in the pod's environment: the port accepts no connection while the server migrates, so a liveness probe would fail and restart the pod during a long migration. The [upgrade manual](07-upgrade-manual.md#deployment-recipes) describes the recipe and the upgrade from 0.1.14 and earlier releases.

### Air-Gapped

ExtendDB requires no internet connectivity. All functionality is self-contained in the binary. Build on a connected host, transfer the binary and `extenddb.toml` to the air-gapped environment, and run.

Requirements in the air-gapped environment:
- A supported storage backend, reachable from the ExtendDB host
- The `extenddb` binary (statically linked or with matching libc)
- The KEK file, when the deployment encrypts its stored secrets under one (`[auth.encryption] key_file`), delivered by one of the routes in the admin guide's [Encryption Key](05-admin-guide.md#encryption-key) section, with a copy kept away from the host; no key source depends on a network key service

## Configuring PostgreSQL

This section applies to the PostgreSQL backend. For Cassandra, see
[Cassandra setup](../cassandra-setup.md); for MongoDB, see
[MongoDB setup](../install-from-source.md#install-mongodb).

### Remote and separated databases

Point ExtendDB at a remote PostgreSQL server at init time:

```bash
extenddb init \
  --pg-host db.example.com \
  --pg-pass
```

Configure the connection string in `extenddb.toml`:

```toml
[storage.postgres]
connection_string = "postgresql://extenddb:<password>@db.example.com:5432/extenddb_catalog?sslmode=require"
pool_size = 20
```

Use `sslmode=require` (or `verify-full` with a CA certificate) for encrypted
database connections.

The Cassandra backend connects in plaintext unless `[storage.cassandra.tls]`
is set; see [Cassandra Connection Encryption](#cassandra-connection-encryption)
below.

### Managed PostgreSQL services

ExtendDB works with any PostgreSQL 14+ service:

- **Amazon RDS for PostgreSQL** / **Amazon Aurora PostgreSQL**
- **Google Cloud SQL for PostgreSQL**
- **Azure Database for PostgreSQL**
- **Self-managed PostgreSQL** with streaming replication

```bash
# Amazon RDS / Aurora example
extenddb init \
  --pg-host mydb.cluster-abc123.us-east-1.rds.amazonaws.com \
  --pg-user extenddb_admin \
  --pg-pass
```

### Transaction isolation

ExtendDB's PostgreSQL statements are written for `READ COMMITTED`. The server sets `default_transaction_isolation` to `read committed` before the first statement of each connection of the pools that serve requests and run background work, and of the session that holds a backup or restore job's claim. That setting replaces a default from `postgresql.conf`, `ALTER DATABASE`, `ALTER ROLE` or the connection string's `options`. The `settings` and `backup` commands, and `encryption-key status`, `rewrap` and `set-data-connection`, set it on the pools they read and write settings, accounts and items through. `verify` sets it on the connection it checks the catalog with. The serving registration is the catalog session that keeps one transaction open while a server or a command runs, so that no migration can run. It opens that transaction with `BEGIN ISOLATION LEVEL READ COMMITTED`, so it holds no snapshot between its statements, and `VACUUM` can remove the rows that die while it runs. The migration runner's sessions, `init`, `destroy` and `catalog-check` keep the server's default. So do `encryption-key switch`, `rotate` and `reset`, which take the migration lock and write through the migration runner's catalog session while every server is stopped. A transaction that needs one snapshot, such as TransactGetItems or the read of a backup, names its own level.

Behind a connection pooler in transaction mode (PgBouncer with `pool_mode = transaction`), the setting reaches only the server connection that runs it. It stays on that server connection for the pool's later clients. Behind such a pooler, keep `default_transaction_isolation` at `read committed`, PostgreSQL's default, for the role and the database ExtendDB connects as and to.

## Production Checklist

### Authentication

- [ ] Set `auth.provider = "builtin"` in `extenddb.toml`
- [ ] Change the admin password from the auto-generated one
- [ ] Create named accounts and IAM users with least-privilege policies
- [ ] Leave credential import off unless you need it. The server refuses imports unless `allow_credential_import` is `true`. If you enabled it to import keys, turn it off again: `extenddb settings set allow_credential_import false`
- [ ] Encrypt stored secrets under a KEK file: `extenddb encryption-key switch --key-file <path> --yes` with every server stopped, then set `[auth.encryption] key_file`, and keep a copy of the KEK away from the host (the admin guide's [Encryption Key](05-admin-guide.md#encryption-key) section)

### Transport

- [ ] TLS is always on; the server refuses to start with `tls.enabled = false`. Confirm the certificate and key paths in `extenddb.toml`
- [ ] Replace the self-signed certificate with a CA-signed certificate
- [ ] Encrypt the connection to the storage backend. For PostgreSQL, use `sslmode=require` or `sslmode=verify-full` in the connection string. For Cassandra, set `[storage.cassandra.tls]` ([Cassandra Connection Encryption](#cassandra-connection-encryption))

### Network

- [ ] Set `bind_addr` to the interface your clients reach. Bind `0.0.0.0` only inside a container, where the container runtime's port mapping decides who reaches it, or behind a load balancer that is the only route to the server
- [ ] Firewall: allow only necessary ports (the ExtendDB port, the storage backend port)
- [ ] Consider a reverse proxy (nginx, HAProxy) for TLS termination, rate limiting, and access logging. Unless the proxy preserves the client address, login limits count the proxy's address as the source for every caller behind it (see the security model manual).

### Database (PostgreSQL)

- [ ] Use a dedicated PostgreSQL user for ExtendDB with minimal privileges
- [ ] Configure PostgreSQL `max_connections` ≥ `2 * pool_size + catalog_pool_size + max_concurrent_jobs`, plus one per overlapping vector index build and one during a schema migration
- [ ] Enable PostgreSQL TLS
- [ ] Set up automated backups that copy the catalog and data databases as one copy: a base backup with WAL archiving or managed service snapshots of the instance (either covers one instance, so only when both databases are on one PostgreSQL instance), or `pg_dump` of both with the server stopped, under `umask 077` (the admin guide's [Data Recovery](05-admin-guide.md#data-recovery) entry)
- [ ] Configure `[backup.store]` (S3 for production) per the [Backup and Restore manual](14-backup-and-restore.md)
- [ ] Monitor PostgreSQL disk usage, connection count, and query performance

### Monitoring

- [ ] Poll `/metrics` with an admin user's credentials (HTTP Basic auth) for JSON snapshots and forward to your monitoring system (the response is custom JSON, not Prometheus exposition format; convert as needed)
- [ ] Forward syslog to a log aggregation service
- [ ] Set up alerts on health check failures (`/health`)
- [ ] Monitor ExtendDB process with systemd, supervisord, or equivalent

### Upgrades

- [ ] Test upgrades in a staging environment first
- [ ] Run `extenddb migrate --config extenddb.toml --yes` after the binary upgrade, or start the new server once with `extenddb serve --migrate --config extenddb.toml` ([Upgrade Manual](07-upgrade-manual.md#applying-migrations-at-startup))
- [ ] Verify catalog version matches: `extenddb verify --config extenddb.toml`

## systemd Service

Example unit file for Linux. `Type=forking` expects `serve` to daemonize, so
leave `[server] foreground` unset or `false` in the file the unit names. The
`serve` flag has no negative form; when that file must set the key to `true`
for another use, add `Environment=EXTENDDB__SERVER__FOREGROUND=0` under
`[Service]`, which overrides it. Otherwise the server does not fork, systemd
times the start out and stops it, and `Restart=on-failure` repeats that.

```ini
[Unit]
Description=ExtendDB
After=postgresql.service
Requires=postgresql.service

[Service]
Type=forking
ExecStart=/usr/local/bin/extenddb serve --config /etc/extenddb/extenddb.toml
ExecStop=/usr/local/bin/extenddb stop --config /etc/extenddb/extenddb.toml
# PID file path: {run_dir}/extenddb-{port}.pid
# Default run_dir is ~/.extenddb/run (~ expands to $HOME of the User= below)
# Adjust if run_dir or port are overridden in extenddb.toml
PIDFile=/home/extenddb/.extenddb/run/extenddb-18443.pid
User=extenddb
Group=extenddb
Restart=on-failure
RestartSec=5
# The locked key store that holds the encryption key and the cached signing
# keys needs about 640 KiB for the default [auth.cache] max_entries. Kernels
# before 5.16 default the memlock limit to 64 KiB (the admin guide's Memory
# locking section).
# With upstream commit 97d34aa65c29, the memfd_secret pages of every process
# that runs as the extenddb user count together against this limit.
LimitMEMLOCK=16M
# On a host that backs up tables of large items, one malloc arena keeps a
# backup job's high-water mark at the pipeline's terms whatever the number of
# large items it reads (the admin guide's [backup] max_concurrent_jobs row
# gives the figures). It costs the request path a few percent (3.5 to 9.2%
# on GetItem, Query and Scan on SQLite, about 2% on PostgreSQL (the scans,
# 2.1%)), so the line is left to the operator. On SQLite it also lowers
# the peak of a restore of tables whose items are larger than a few
# hundred bytes, of any attribute types (the Backup and Restore manual
# gives the figures):
#Environment=MALLOC_ARENA_MAX=1

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable extenddb
sudo systemctl start extenddb
```

To keep the stored secrets under a key-encryption key (KEK) file instead of the catalog key (the admin guide's [Encryption Key](05-admin-guide.md#encryption-key) section), on a host with systemd 250 or later and a TPM 2.0 chip, seal the KEK to the TPM and let systemd decrypt it at each start of the unit. Keep a copy of the KEK away from the host first: the sealed file opens only with that TPM and is lost with the host.

```bash
systemd-creds encrypt --with-key=tpm2 --name=extenddb-kek kek /etc/credstore.encrypted/extenddb-kek
```

Then add two lines to the `[Service]` section above:

```ini
LoadCredentialEncrypted=extenddb-kek:/etc/credstore.encrypted/extenddb-kek
Environment=EXTENDDB__AUTH__ENCRYPTION__KEY_FILE=%d/extenddb-kek
```

Run `extenddb encryption-key switch --key-file <path> --yes` with the unit stopped, through the admin guide's [`systemd-run` example](05-admin-guide.md#delivering-the-kek-file), which runs it as `extenddb` with the credential and gives the path under `/run/credentials/extenddb-keys.service/`, and then start the unit. The plaintext `kek` written under `umask 077` is root's at mode 0600, so the server's user cannot open it, and `/run/credentials/extenddb.service/` does not exist while the unit is stopped. systemd decrypts the credential into `/run/credentials/extenddb.service/` and unmounts that directory when the unit stops. On a ramfs the `extenddb` user owns the file at mode 0400; systemd 254 or later on Linux 6.4 or later uses a tmpfs, where root owns the file and an ACL entry lets the user read it. The server accepts both. With `LimitMEMLOCK=` in the unit the locked key store fits on every kernel; without `key_file` a server that cannot lock its memory warns and starts, with it the server refuses unless `require_locked_memory = false` is set.

With this unit only the `extenddb` user and root can read export files: the server creates them with mode 0600, and the import and export roots and account directories it creates with mode 0700, which the daemon's umask (027) can only narrow; before v0.1.15 that umask gave the `extenddb` group read access (see [the v0.1.15 entry](07-upgrade-manual.md#v0115-export-files-are-created-0600-and-the-import-and-export-directories-the-server-creates-0700) of the upgrade manual). To give a group access to a root, for example to put import files into it, create the root before the first start with that group and the mode you want, since an existing directory keeps its mode; export files in it are still created 0600. Import files go under `<root>/<account id>`. When one directory is both an import and an export root (the deprecated `import_export_root`, or the same path under `[import]` and `[export]`), the first export of an account creates that directory 0700, so also create each `<root>/<account id>` beforehand with the group and mode you want, or use separate import and export roots. Keep each parent directory of a root writable by its owner only (root or `extenddb`): the server logs a warning at startup for a parent directory that group or others can write to without the sticky bit, since a user who can write to it could replace the root.

## Multi-Instance Considerations

Run one ExtendDB instance per catalog. Multiple instances behind a load balancer are not supported:

- Credentials, policies, and table metadata are cached in each process (see the cache TTLs in the admin guide). Nothing invalidates a cache on another instance, so a key revoked or a policy changed through one instance stays in force on the others until the TTL expires.
- Every instance runs every background worker (TTL expiry, GSI backfill, stream retention, control-plane transitions). The workers are safe to run twice, but the work is duplicated.
- `/health` is a liveness check that does not query the database, so a load balancer cannot use it to take an instance with a broken database connection out of rotation. It does report the backup store: `components.backup_store` is `unhealthy` and `status` is `degraded` while the configured store cannot be reached or fails its identity check, with HTTP 200 kept, so a store outage never drains a replica.
- Instances that share a catalog must share one backup store root (`[backup.store]`: one S3 bucket and prefix, or one shared mount that supports hard links, which the store's conditional create needs; some CIFS and FUSE mounts refuse `link(2)` with `EPERM`, and the server then reports the store as having failed validation, with the `link` error in the log line). A host-local directory configured at the same path on each host is not one root: once the catalog has rows for the root, the second instance finds the root's identity file missing or the newest backup's manifest absent and starts with the store unhealthy. While the catalog has no rows for the root (a fresh deployment, or one whose backups were purged), nothing tells the two directories apart: each instance creates its own identity file and store id and both start healthy, and the first backups then split the rows between two ids, which the next check reports as an identity mismatch. `backup purge`, plain `backup sync` and `--prune-missing` all refuse while the store is unhealthy, and `--forget-store` refuses the one root label both directories share. To clear it, keep one directory: remove each row that carries the other directory's store id with `extenddb backup sync --forget-backup <arn>` (`backup list` prints each row's `store_id`; the command runs on the unhealthy store and deletes no object), copy that directory's account directories, without its `extenddb-store.json`, into the kept one as the server's user, keeping directories `0700` and files `0600` (`cp -rp` or `rsync -a`; `backup sync` exits 1 on a directory left `0755`), point every instance at the kept directory over a shared mount, and run plain `backup sync`, which adopts them; or restore the catalog from a copy taken before the split, keep the directory whose store id the restored rows carry, and copy the other directory's account directories into it the same way before `backup sync` (the backups that the other directory's instance took after the catalog's copy are otherwise unknown to it). The [Backup and Restore manual](14-backup-and-restore.md#configuration) gives both, with the case of a `DELETING` row among them. Point every instance at one root before the first backup. To change the root later without losing the backups, reconfigure every instance to the new root, copy the old root's tree there without its `extenddb-store.json` (the new root has its own once the instances restart) and run `extenddb backup sync --move-store <old root>` ([Moving a store to a new root](14-backup-and-restore.md#moving-a-store-to-a-new-root)). Each instance on a host needs its own `spool_path`; the spool's `.lock` refuses a second instance. An existing spool directory must be owned by the server's user with mode `0700`, as the root must; a spool created `0755` stops startup naming it.

On SQLite this limit is enforced: `extenddb serve` holds an exclusive lock on `<database>.lock` and a second server on the same file refuses to start. On PostgreSQL, MongoDB, and Cassandra it is not enforced. On PostgreSQL, if you start a second instance anyway, size `pool_size × instance_count + 3 × instance_count ≤ PostgreSQL max_connections`.

## Performance Tuning (PostgreSQL)

This section covers the PostgreSQL backend.

### Connection Pool

The `storage.postgres.pool_size` setting (default: 20, minimum: 10) sizes the connections used for DynamoDB data operations. It sizes **two** pools, not one: a deployment created by `extenddb init` keeps its catalog and its data in separate databases, and the engine opens a pool of `pool_size` against each. Both count against the same server-wide `max_connections`, because that limit is per cluster rather than per database. Each in-flight request that touches the database holds one connection for the duration of its transaction. Values below 10 are clamped at startup with a warning.

The `storage.postgres.catalog_pool_size` setting controls the maximum number of concurrent connections for the management/catalog pool (authorization queries, IAM operations, console). Defaults to `pool_size` if not set, minimum: 10. With auth enabled (`provider = "builtin"`), each DynamoDB request makes concurrent authorization queries against this pool, size it to match expected concurrency. Values below 10 are clamped at startup with a warning.

**When to increase:** If you see elevated latency under concurrent load, the pool may be saturated. Requests queue at the pool level when all connections are in use. Increase `pool_size` (and `catalog_pool_size` if auth is enabled) to allow more concurrent transactions.

**Relationship to PostgreSQL `max_connections`:** The total connection footprint is `2 * pool_size + catalog_pool_size + [backup] max_concurrent_jobs`, plus one connection per vector index build running on the server and one while a schema migration runs. The `max_concurrent_jobs` term (default 4) is one dedicated connection per running backup or restore job, outside every pool, which holds the job's session-level advisory lock (its claim). The doubled term is the catalog pool and the data pool, both sized by `pool_size`; the third pool is the management pool sized by `catalog_pool_size`. A deployment whose catalog and data share one database is the only shape where the two `pool_size` pools collapse into one, and `extenddb init` does not produce it. Those extra sessions are opened outside both pools on purpose, for two different reasons. A build's ownership lock is session-scoped, so it needs a session that ends when the build does: a pooled connection would return to the pool still holding the lock. The migration lock is transaction-scoped, and needs a pinned connection because its explicit transaction has to retain one PostgreSQL backend until COMMIT, which is what stops a transaction-pooling proxy from letting the lock move between backends. PostgreSQL's default `max_connections` is 100, and the defaults already need 64 of it. Ensure `2 * pool_size + catalog_pool_size + max_concurrent_jobs`, plus the number of vector index builds you expect to overlap, does not exceed your PostgreSQL `max_connections` setting.

**Example:** To support 50 concurrent data operations with auth enabled, set both pools to 50 in `extenddb.toml`. That configuration can open 154 connections (the default `max_concurrent_jobs` of 4 included), so PostgreSQL needs `max_connections` raised to at least 154 plus headroom for overlapping vector index builds. The default of 100 is not enough for it: an operator who sizes for 100 here meets `FATAL: sorry, too many clients already` at exactly the concurrency the setting was chosen to support.

```toml
[storage.postgres]
pool_size = 50
catalog_pool_size = 50
```

Backup and restore work is bounded per server by `[backup] max_concurrent_jobs` (default 4): `CreateBackup` and `RestoreTableFromBackup` jobs together, on every backend, and a request that finds every slot held waits up to 30 s for one, holding nothing meanwhile, and is then refused with `LimitExceededException` and creates nothing. On PostgreSQL each running job holds one pooled connection for its copy plus one dedicated connection outside the pool for its claim, and startup raises `pool_size` and `catalog_pool_size` to at least `2 * max_concurrent_jobs + 10` with a warning naming both numbers (the admin guide's `[backup]` table). On SQLite a `CreateBackup` also holds its snapshot connection for its duration, and a server admits at most `pool_size / 2 - 1` of them at once (between 1 and 16; 4 for the default `pool_size` of 10), so that half the pool stays free for ordinary requests, and raises a smaller `pool_size` to `2 * (max_concurrent_jobs + 1)`, at most 34, so that bound refuses no job `max_concurrent_jobs` admits (the admin guide's `max_concurrent_jobs` row; above 16 jobs the slot refuses the seventeenth); a `CreateBackup` over that bound is refused at once with the same `LimitExceededException`. A MongoDB restore request that is not registered within 60 seconds answers an internal error while the restore goes on in the background; the MongoDB driver does not enforce `waitQueueTimeoutMS`, so the admission bound is what keeps a flood of restores from holding every pooled connection.

### Contention Characteristics

- **Different items:** Fully concurrent up to `pool_size`. No contention.
- **Same item:** Concurrent writes to the same item serialize on PostgreSQL's row lock (`SELECT ... FOR UPDATE`). All updates succeed, but throughput for a single hot item is bounded by single-row transaction rate.
- **Reads:** GetItem and Query do not acquire row locks and proceed concurrently with writes.

### Auth/authz Caching

Each DynamoDB request normally issues about 6 catalog queries during auth/authz plus a 7th for the table's key schema; the in-memory stale-while-revalidate caches configured under `[auth.cache]` remove that round-trip in steady state. The keys, defaults, invalidation timing and the `/management/auth-cache-metrics` endpoint are documented in the `[auth.cache]` section of the [Administration guide](05-admin-guide.md).

### Cassandra Connection Pool

The Cassandra backend opens `max_connections` connections per node (default 10)
and scatters requests across them:

```toml
[storage.cassandra]
max_connections = 10  # connections per node
```

Keep this above 1. A single connection serializes every request's protocol
stream id onto one socket and leaves no headroom if that socket drops. Spreading
requests over several connections also divides the stream-id space, which eases a
driver-level stream-id reuse hazard seen under sustained load with a slow
statement in flight.

### Cassandra Connection Encryption

Without `[storage.cassandra.tls]` the server connects to the nodes over plain
TCP. On a network that is not private to the servers and the cluster, turn on
`client_encryption_options` on the nodes and set the section:

```toml
[storage.cassandra.tls]
ca_path = "/etc/extenddb/cassandra-ca.pem"   # the CA that signed the node certificates
# server_name = "cassandra.example.internal"  # default: a contact point's host name, else each node's IP address
# client_cert_path = "/etc/extenddb/cassandra-client.pem"       # for require_client_auth
# client_key_path = "/etc/extenddb/cassandra-client-key.pem"    # the KEK file's owner, mode and ACL checks
```

The node certificate and the server name are always checked, and TLS 1.2 is
the lowest version. [Connection encryption](../cassandra-setup.md#connection-encryption)
in the Cassandra setup guide has each key and the node side.

### PostgreSQL Tuning

Key PostgreSQL settings for ExtendDB workloads:

- `shared_buffers`: 25% of available RAM
- `effective_cache_size`: 75% of available RAM
- `work_mem`: 64MB (for sort operations in Query/Scan)
- `max_connections`: ≥ `2 * pool_size + catalog_pool_size + max_concurrent_jobs`, plus one per vector index build you expect to overlap and one during a schema migration. `pool_size` sizes both the catalog and the data pool, each backup or restore job holds one claim connection outside every pool, and `max_connections` is per cluster, so the default pool sizes and the default `max_concurrent_jobs` of 4 need 64 of PostgreSQL's default 100

### Monitoring Queries

```sql
-- Active connections from extenddb
SELECT count(*) FROM pg_stat_activity WHERE usename = 'extenddb';

-- Table sizes
SELECT relname, pg_size_pretty(pg_total_relation_size(oid))
FROM pg_class WHERE relname LIKE 'ddb_%' ORDER BY pg_total_relation_size(oid) DESC;

-- Slow queries
SELECT query, mean_exec_time, calls
FROM pg_stat_statements WHERE usename = 'extenddb'
ORDER BY mean_exec_time DESC LIMIT 10;
```

### Process Memory

The memory the metrics hold does not grow with the number of requests served.
Counter metrics are held for at most two minutes before they are flushed to the
catalog. So the memory they occupy scales with the request rate and not with
uptime. A GetItem adds five or seven 40-byte points (seven when it returns an
item), held for 60 to 120 seconds.
Per-operation latency segments are summed into time buckets per account and
operation. A bucket is 64 bytes and covers one second of the last five minutes
or one minute of the last day. A bucket exists only for a second or minute in
which the account sent that operation. An operation the account sends every
second holds the most buckets, 1,742, which is 111,488 bytes (109 KiB). An
operation the account sends once a day holds two buckets. With its keys and
map entries that is 286 to 429 bytes when the account sends 3 to 40
operations. The cost steps up each time the account's map of operations grows.
It is about 475 bytes with 2 operations, and about 810 bytes when the account
sends only that operation. These figures come from a release build with a counting
allocator and 1,000 accounts, on 24 November 2026. With the 40
operations the server dispatches, an account that sends every operation every
second holds about 4.46 MB (4.25 MiB) of buckets. An account that sends each
operation once a day holds about 14 KB. The memory of an operation's buckets
does not shrink when the account sends it less often. The operation keeps the
largest allocation it reached, up to 111,488 bytes, until a day passes with no
request for it. Then the five-minute metrics prune drops its buckets, and it
drops the account once the account holds no operation. That happens 1,440 to
about 1,446 minutes after the last request. The buckets return to the
allocator. The process's resident size can
stay at the high-water mark the allocator reached. So the segments grow with
the number of accounts that sent a request in the last day. They also grow with
the seconds and minutes in which each of those accounts was active. Below one
request a second per operation, they grow with the request rate. Above it, and
with the table count or uptime, they do not grow.

With `throttling_enabled = true` the throttle manager keeps a read and a write
token bucket for each account, table name and partition key value. The
partition key value is the value of the table's partition key attribute in the
`Key` or `Item` of a GetItem, PutItem, UpdateItem or DeleteItem. An `N` value
is normalized, so `10`, `10.0` and `1E1` share a pair. An `S` or `B` value keys
its pair by its text, so an `S` or `B` of `""` keys it on the empty string. A
request takes no pair when its `Key` or `Item` leaves out a key attribute or
gives one a type other than the declared type, or when its `Key` has another
member. A request for a table that does not exist, or that names its table by
ARN, takes no pair either.

The throttle manager adds a pair before dispatch, so a request that the engine
then refuses for another reason still adds one. It never drops a pair, even
when the table is deleted. Resident memory then grows with the number of
accounts, tables and partition key values those requests carry. With the table
name `orders` and a 10-character value, a pair took 229 bytes at 100,000 values
and 349 bytes at a million, so 100,000 partition key values of one table hold
about 23 MB, and a million about 350 MB. The figure for one pair moves with the
map, which doubles its capacity as it grows. Each further character of the
value adds one byte, as measured with a 36-character value, and each further
character of the table name adds one byte, as the key holds a copy of the name.
These figures are the bytes allocated, measured on a release build with a
counting allocator on 8 December 2026. The process's resident size can be
larger, by the allocator's own overhead.

Every release through 1.0.0 kept one latency segment record per request that
reaches dispatch in memory for 24 hours. The upgrade manual's
[v1.1.0 entry](07-upgrade-manual.md#v110-latency-segments-are-summed-into-time-buckets)
lists what the change does to the `segments` that `/metrics` returns. A record
takes about 190 bytes through 0.1.14, and about
250 from 0.1.15 on, which also stores the account id. On those releases resident
memory grows for the first 24 hours. It then holds at the level set by the
busiest 24-hour window the process saw, and it does not come down short of a
restart. To run one of those releases until you upgrade, size the memory limit
as

```
limit >= baseline + bytes_per_request * requests_per_24h * 1.3
```

where `bytes_per_request` is 190 through 0.1.14 and 250 from 0.1.15 on. The
factor 1.3 is a modelled allowance for allocator overhead, not a measured
figure. At 274 requests per second, 23.7 million requests per day, the rule
gives about 5.5 GiB plus baseline on 0.1.14. On 1.0.0 it gives about 7.2 GiB
plus baseline. Or restart the process before the limit is reached.
Stop with SIGTERM or `extenddb stop` so the last partial minute of counter
metrics is flushed. Only the in-memory latency segments are lost on restart;
counter metrics are in the catalog.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
