---
description: "Running an ExtendDB server: lifecycle, the configuration file, IAM administration, the web console, monitoring and troubleshooting."
---

# Administration

> See [NOTICE](https://github.com/ExtendDB/extenddb/blob/main/docs/NOTICE.md) for important disclaimers.

This guide covers running an ExtendDB server day to day: starting and stopping it, the configuration file, IAM administration (accounts, users, access keys, groups, roles, policies), the web console, monitoring and troubleshooting.

## Server Lifecycle

### Starting

```bash
./target/release/extenddb serve --config extenddb.toml
```

ExtendDB always runs as a daemon. On startup it:

1. Reads `extenddb.toml` configuration
2. Binds the TCP socket (port conflicts are reported before forking)
3. Forks to background
4. Initializes syslog logging
5. Connects to PostgreSQL (catalog + data databases)
6. Verifies catalog version matches the binary
7. Starts the HTTP server
8. Spawns background tasks (log level polling, stream cleanup, TTL expiry, bulk operation workers)

The `extenddb serve` that started the daemon returns once the daemon answers `GET /health`, and exits 1 when the daemon exits first. Before it answers, the daemon connects to its storage backend and runs its startup recovery, such as an index rebuild after a crash. A daemon that has not answered within 60 seconds is reported started with a warning, and it goes on starting. `extenddb healthcheck` reports when it answers. `serve --foreground` runs the server itself and does not wait.

### Checking Status

```bash
./target/release/extenddb status --config extenddb.toml
# extenddb is running on port 18443 (pid 12345)
```

### Stopping

```bash
./target/release/extenddb stop --config extenddb.toml
```

Or manually:

```bash
kill <pid>
```

ExtendDB handles SIGTERM and SIGINT gracefully: it drains active connections for up to 5 seconds (the TLS listener and the plain-HTTP listener of a dev-mode build alike), then waits up to 30 seconds for the requests still running (a request runs to its end even after its connection closed; while one may still run, the serving registration is kept, to expire by itself), then waits up to 30 seconds for its running backup jobs to end (a job the stop cancels runs its failure path, which marks its row FAILED and deletes what it wrote to the store; on a large S3 prefix that takes longer than the other bounds), then up to 10 seconds for its registration supervisor to return, up to 16 seconds to stop its background workers (5 seconds for them to return, 1 second for the ones then aborted, and 10 seconds more behind a stop the supervisor was still running), up to 10 seconds to give up its serving registration (kept, to expire by itself, while a background worker or a backup job may still run), and 5 seconds for its runtime's blocking threads, and exits. With no backup job running the job wait ends at once, and in an ordinary stop the supervisor, the workers and the release each take moments. A `CreateBackup` that is still waiting in its snapshot open or row insert when the stop begins runs on after the drain, for up to 30 seconds more, while its client sees the connection closed by the drain. If the open returns in that time, the request writes its row: an in-catalog backup is copied and becomes `AVAILABLE` (measured on PostgreSQL: an open released 10 s after SIGTERM left an `AVAILABLE` backup, 2 of 2 runs), and a store-backed backup's job is then stopped by the job drain, which marks it `FAILED` with reason `shutdown` and deletes its objects (measured on SQLite, 2 of 2 runs); if it is still waiting when the 30 seconds end, the server exits with no row written and keeps its serving registration, to expire by itself (measured: the server exited 35.0 s after SIGTERM, 6 runs). The jobs' token, which turns such a request into `ServiceUnavailable` "The server is shutting down. Retry the request.", is cancelled after these waits, so that answer reaches a client only after a registration loss, when the token is cancelled while the listener still serves. `extenddb stop` waits up to 106 seconds, the sum of these bounds, before it reports that the server did not exit.

A bulk operation running at that moment writes the rows it has staged,
checkpoints, and releases its lease, so the next process to claim it resumes
it at once. The server waits 1 second for its runs to do this. A run that
has not stopped by then, such as one inside a database or bulk store call
or one held by the write pacer, keeps its lease until the lease runs out,
and the next claim then resumes it from its last checkpoint. The rows it
committed are recorded, so the resume does not write them again.

Note that `extenddb stop` reads the PID file, which a server started with
`serve --foreground` or `[server] foreground = true` does not write by default. Stop a foreground server through
whatever supervises it (container runtime, systemd, your shell) or send it
SIGTERM directly. Alternatively start it with
`serve --foreground --write-pid-file`, which writes the PID file to the usual
`run_dir` path so `stop` and `status` work as they do in daemon mode.
`stop`, `status` and `catalog-check` resolve a relative `run_dir` against the
directory they run in, so run them in the directory `serve` was started in.

### Health Check

```bash
curl --cacert ~/.extenddb/tls/cert.pem https://127.0.0.1:18443/health
# {"components":{},"status":"healthy"}
# (the order of the keys depends on the build: the default PostgreSQL build
# writes "status" first, the SQLite build "components" first; read the keys)
# with a backup store configured:
# {"components":{"backup_store":{"kind":"filesystem","status":"healthy"}},"status":"healthy"}
# while it cannot be reached:
# {"components":{"backup_store":{"kind":"s3","reason":"unreachable","status":"unhealthy"}},"status":"degraded"}
# right after startup, before an S3 store's first check has returned:
# {"components":{"backup_store":{"kind":"s3","status":"checking"}},"status":"healthy"}
```

`status` is `healthy`, or `degraded` when a component is unhealthy; the HTTP
status stays 200 either way, because a component problem never takes the data
plane out of rotation. The one component is `backup_store`, present whenever
the server has a store: one `[backup.store]` configures, or the default root
beside a file-backed SQLite database when the section is absent (absent when
no store is configured, when `kind = "disabled"`, and when a default root
failed its check with no rows for it); its `reason` is the problem's category in
one or two words (`unreachable`, `permission denied`, `failed validation`,
`identity file unreadable`, `identity file missing`, `identity mismatch`,
`owned by another catalog`, `manifest probe failed`, `catalog unreadable`) and
nothing else: the endpoint is unauthenticated, so the ids, ARNs and table
names a problem involves are in the server's log line only. An S3 store's
first check runs after the listener is up (the next section); until it
returns the component is `checking`, with the server `healthy`. The
reconciler re-runs the store's checks every `reconcile_interval_secs`, each
run bounded (5 s for a filesystem root, 30 s for a bucket, after which the
check is abandoned and the store is `unreachable` until a later check
answers), and the component recovers on its own.

Or without `curl`, useful inside a minimal container image, and what a Docker
`HEALTHCHECK` should call:

```bash
./target/release/extenddb healthcheck --config extenddb.toml
echo $?   # 0 = healthy, 1 = not
```

`healthcheck` reads the port from the config file, or takes an explicit
`--endpoint https://host:port`. It accepts the server's self-signed certificate.

This checks liveness, not readiness. `/health` does not query the database, so
it reports healthy even when the database has become unreachable since startup. That is intentional for a liveness probe: one that
failed on a database outage would restart every replica at once and prolong the
outage. A database that is unreachable at startup stops the server from listening
at all, so that case is still caught.

There is no readiness endpoint, so nothing drains traffic from a replica whose
backend is gone. Gate on `/health` for restarts only, and rely on client retries
for backend failures.

## Configuration Reference

### extenddb.toml: Static Configuration

Every key of `extenddb.toml`, its default and what it controls is listed on the [Configuration](../configuration.md) page, which is generated from `extenddb.sample.toml` and checked against the configuration structs by the test suite. These settings take effect at the next server start. Scalar keys, the numeric keys of `[storage.sqlite]` and `[storage.cassandra]` included, can also be set through an environment variable. Its name takes the `EXTENDDB__` prefix and `__` between levels (`EXTENDDB__SERVER__PORT=9000`). A list key (`import.paths`, `export.paths`, `storage.cassandra.contact_points`) takes one comma-delimited string (`EXTENDDB__IMPORT__PATHS="/data/in,/data/shared"`). Precedence, highest first, is environment variables, the configuration file, then the built-in defaults; `extenddb serve --port` overrides `server.port` on top of all three.

When the name or value of an `EXTENDDB__` variable is not UTF-8, `extenddb serve` and the other commands that load the configuration stop with an error that names the variable. `extenddb stop` and `extenddb status --port` show no error in that case, as for any other configuration error. `stop` then uses port 18443 unless `--port` gives another, and signals the process named in the default PID file of that port. `status --port`, when that port is in use, reads the default PID file of that port.

#### PostgreSQL connection budget and restores

The `pool_size` key of `[storage.postgres]` sizes two pools, one against the catalog database and one against the data database; the Configuration page gives the connection arithmetic. Restores draw on the same pool.

Backup and restore jobs are bounded per server process by `[backup] max_concurrent_jobs` (default 4, on the [Configuration](../configuration.md) page), not per account; a request that finds every slot held waits up to 30 s for one and is then refused with `LimitExceededException`. The server raises `pool_size` and `catalog_pool_size` to at least `2 * max_concurrent_jobs + 10` and logs the raise with both numbers, so every job the bound admits has a connection. Each running restore holds one connection from this pool for its whole copy, plus one dedicated connection outside the pool for its claim.

A `StartBulkPutItems` on PostgreSQL waits at most 200 ms at a time for its account's lock and does not wait for its table's row: when another transaction holds the row, the start returns its connection to this pool and tries again. `UpdateTable`, `DeleteTable`, `UpdateTimeToLive`, the TTL index build and the size refresh every 300 seconds each hold the row for a few statements. Starts that wait behind such a request therefore do not hold every connection it needs, do not delay the account's starts on other tables, and do not keep the request waiting. A start that has not got both locks after 30 seconds answers `ServiceUnavailable`, which SDKs retry.

`RestoreTableFromBackup` on PostgreSQL holds a session-level advisory lock (the job's claim) for the whole copy, so ExtendDB must reach the catalog database directly or through a session-mode pooler. Behind a transaction-mode pooler (for example PgBouncer with `pool_mode = transaction`) the lock lands on a pooled server connection and is not released with the job, so later jobs can be refused as already claimed; do not run backups or restores through one.

#### Backup store and the extenddb backup commands

The store CreateBackup writes to on PostgreSQL, SQLite and MongoDB, and the one restores and deletes of store-backed backups read. The section's keys, defaults and the refusals of a bad value are the backup store crate's (`crates/backup-store/src/config.rs`); the [Configuration](../configuration.md#backupstore) page lists the keys, and this section is what the server adds. One definition of the shape exists, so an unknown key anywhere under `[backup]` is refused at load.

When the section is absent, the backend decides: on file-backed SQLite it is a filesystem store at `backups/` beside the database file, created `0700` if missing, whose validation or identity-check failure is a logged warning that leaves the store unconfigured rather than a startup error or an unhealthy store while the catalog has no backup rows for that root (so an upgrade never stops a server that never configured backups, and CreateBackup keeps working on one); once the catalog has rows for the default root, the root has been used and is handled as a configured one: a failure of its identity check or manifest probe is an unhealthy store (reported on `/health`, its rows' restores and deletes refused, `backup purge` refusing on it rather than reporting no store), and a refusal of its `open` or validation a startup error naming the root; on PostgreSQL, MongoDB, Cassandra and an in-memory SQLite database there is no default and the store is unconfigured, logged at startup. `kind = "disabled"` leaves it unconfigured on purpose on any backend. Without a configured store, CreateBackup writes the in-catalog backup format and logs a deprecation warning naming `[backup.store]` on each call. With one configured, CreateBackup on PostgreSQL, SQLite and MongoDB writes the backup to the store: the request takes the table's snapshot (after its checks and after any wait for a job permit, up to 30 s, so the backup is the table at that open and a write acknowledged during the wait is in it), writes the catalog row and answers `CREATING`, and a job of the server uploads gzip data files and the manifest under `<account id>/<table name>/<backup id>/` below the root and marks the row `AVAILABLE` (the job's log lines carry the ARN: `backup <arn>: started, <n> items in the table as last counted by the stats pass, key-ordered` (or `unordered`, for a table whose key shape or column collation has no format order) at the start, the stats pass's count, which is 0 on a table the pass has not reached, and `backup <arn>: AVAILABLE, <n> items, <bytes> bytes written in <s> s` at the end, with the backup's own count); Cassandra, which has no table snapshot, keeps the in-catalog create with a store configured. Backups of either format stay listable, describable, deletable and restorable: a store-backed backup is restored by the restore job (the differences document's "How `RestoreTableFromBackup` runs" row; the `spool_path` key on the Configuration page and the `remove-target` command below are its operator surface), an in-catalog one by the previous path.

Startup opens the configured store and, for a filesystem store, validates it and checks its identity before the listener is up (bounded by 5 s: a mount that stops answering after the root is opened leaves the server starting with the store `checking`; a root that does not answer at startup holds the server before the listener, as the database directory would, with the port bound and silent); an S3 store's validation and identity check are requests to the endpoint, and run after the listener is up, in the reconciler's first cycle, so an endpoint that stalls never holds the data plane down (the component is `checking` until the first result, and the operations that touch the store refuse meanwhile as they do while it is unhealthy). A configuration error, every one decided without a request to the store, stops startup with the key, path or bucket in the message: a root that does not exist or fails the owner-only rule, a filesystem root another user can reach, a filesystem root that is or contains the database directory, a bucket name the SDK routes to S3 Express, a bad part size or prefix, an insecure endpoint, an S3 store without `spool_path` on a backend with no default, a `spool_path` that breaks its placement rule, that another live instance holds or that exists with a mode other than `0700`. A transport failure (no region, no credentials, an endpoint that refuses connections or does not answer within the check's bound), a missing or denied bucket, an I/O failure of a filesystem root's probe write or resolution (a full or read-only disk, a stale network handle), or a failed identity check leaves the server running with the store unhealthy: the problem is logged once at error, `/health` reports the `backup_store` component unhealthy (status `degraded`), CreateBackup (where it writes to the store) and the restore and delete of a store-backed backup are refused with a `ValidationException` that names the store's kind and the problem's category and not its root, the reconciler acts on no row of the store, and the check runs again each `reconcile_interval_secs` until it passes, at which point the server logs `is healthy again` and resumes without a restart. Each check's store calls are bounded (5 s for a filesystem root, 30 s for a bucket); the catalog's own reads (the catalog id, the rows' store ids, the newest AVAILABLE row) run beside the calls and not under the bound, so a slow catalog costs the check time and never marks the store unhealthy. A store that has stopped answering costs a reconciler cycle that bound and nothing more, the cycle's other duties run as before, and the abandoned check is logged; on a filesystem root the abandoned check's call stays parked on one thread until the mount answers, no later cycle starts a check while it is (logged each cycle, the store staying `unreachable`), a root's calls run one at a time so that calls started before the first reached its bound (two `DeleteBackup` requests together, a `DeleteBackup` beside a check) wait for it under the bound, then have the bound for their own call (a slow call behind another finishes, where one bound over both would abandon it), and park no thread of their own, and `stop` or SIGTERM still ends the server, the runtime giving that thread 5 s before the process exits without it (after the job wait of up to 30 s when a backup job is running; see Stopping). The deletions `DeleteBackup` and the reconciler run against the store go through the same bound and rule: `DeleteBackup` answers the description with `BackupStatus` `DELETED` once its DELETING write has committed, and a deletion the store does not answer within the bound, or that leaves an object under the prefix, leaves the row DELETING for the reconciler and is logged, never an error to the client. A default SQLite root whose startup checks did not finish starts `checking` with its rule kept: a first check that fails while the catalog has no rows for it is the same warning and leaves the store unconfigured. CreateBackup on Cassandra is not refused by an unhealthy store: its in-catalog create touches no store.

The store identity. The root carries `extenddb-store.json`: a random store id and the id of the catalog that owns the root. Startup creates it when the root has no file and the catalog has no rows for the root, and otherwise reads it and compares: a file naming another catalog, a store id that differs from the one the catalog's rows for the root carry, a root with no file while rows exist, or rows carrying more than one id each mark the store unhealthy. Instances that share a catalog must share one store root (one S3 bucket and prefix, or one shared mount): host-local roots configured at the same path give each instance different bytes under one root label, so each check also `head`s the manifest of the newest AVAILABLE backup and marks the store unhealthy when it is absent, which is what a second instance with a local copy of the directory sees. The file is left by `backup purge` and by every deletion; remove it only when retiring the root, or after `extenddb destroy`: a catalog re-created with `init` has a new id, and the old root's file names the old one, so the re-initialised server reports the store owned by another catalog until `extenddb backup sync --adopt-store` makes the new catalog its owner (below), the file is removed or a new root configured (on the default SQLite root, that is the logged warning above for the server, which keeps CreateBackup on the in-catalog path, while `backup sync` handles that root as configured, so `--adopt-store` adopts it). `destroy` leaves the config file as well, which `init` refuses; `init --overwrite` regenerates the whole file from defaults, keeping only the storage connection settings (a `port`, TLS path or limit edited in the default sections reverts too) and dropping `[backup]`, `[backup.store]` and every other added section, so copy the file aside before `init` and put the copy back whole, apart from the storage settings, before the server starts: without `[backup.store]` a PostgreSQL, MongoDB or Cassandra server has no store and `--adopt-store` exits 1, and a SQLite server takes the default root, which for a store configured elsewhere is new and empty, so `--adopt-store` adopts nothing. A root that has to change (a new volume, a new bucket) keeps its backups' rows when its tree is copied under the new root and `extenddb backup sync --move-store <old root>` re-points them (below). The default root, `backups` beside the database file, is shared by every database file in that directory: `--adopt-store` on it takes the root from whichever catalog wrote its file, so give each database its own `[backup.store]` when several share a directory. A server on an in-memory SQLite database writes the file with `ephemeral_catalog: true`; at its next start it adopts a root whose file names another catalog and carries that marker, and no other, so it never takes a durable catalog's root, and then syncs the root's backups into its new catalog (the `path` row above: until that sync's log line, the earlier backups answer `BackupNotFoundException`). A catalog whose root another catalog adopted (by `--adopt-store`, or a second in-memory server's start) keeps acting on the root until a later check that can read the catalog finds it owned by another catalog, at the earliest one reconciler interval after the cycle in progress ends (a check whose catalog read fails leaves the health as it was), with one exception, its deletion fence: right before it deletes a backup's objects (DeleteBackup, the reconciler's deletions, a failed backup job's cleanup, `purge`), removes a FAILED or DELETED row, before a CreateBackup's row (at the request) and again in the backup job right before its first object, and also before DeleteBackup and `purge` change the row (`purge` reads it once before the row change and its two deletions), a server or `purge` re-reads `extenddb-store.json`, and when the file names another catalog, names this catalog under another store id than the one the store's check settled (a root replaced by another root of this catalog), or the root has none, it deletes nothing and refuses the request. The read records on the store what the next check would record, so the store is unhealthy at once: `owned by another catalog`, `identity mismatch`, `identity file missing` for a root with no file, and, for a file the store refuses to serve or that does not parse, what the check would report (`failed validation` for a file a filesystem root may not read, such as one at mode 000; `permission denied` for an S3 denial; `identity file unreadable` for one that does not parse; `failed validation` too for an S3 server error the SDK's retries did not clear, such as a 503 `SlowDown`, which leaves the store unhealthy until a check passes (the next runs one reconciler interval later)); a CreateBackup refused there answers the unhealthy-store `ValidationException`, and one whose job meets the refusal before its first object is `FAILED` with no object written. The read has a call slot of its own on a filesystem root, so a DeleteBackup's deletion of a prefix of many objects does not hold a CreateBackup's read behind it. Only a read that fails in transport (the store unreachable, the read past the store's 5 s bound) records nothing and leaves the decision to the next check: CreateBackup then answers `InternalServerError`, and DeleteBackup takes it at the read before the row is changed as it takes a store that does not answer: it writes DELETING and answers `DELETED`, the read before the deletion refuses it, and the row stays DELETING for the reconciler, whose deletion runs the fence again. `--prune-missing`'s removal of a row is not fenced: it deletes no object. A refusal at the read before the row is changed (the file names another catalog or another store id) leaves the row as it was, so DescribeBackup still answers AVAILABLE. One at the read before the deletion (an adoption landed between the two) leaves an AVAILABLE row DELETING with nothing deleted (DeleteBackup and DescribeBackup there answer `DELETED`), which this catalog's reconciler finishes only if this catalog owns the root again, and a dead CREATING row that `purge` already removed has its prefix kept. The read narrows the window to the gap between it and the deletion; on S3 that gap is a listing and a `DeleteObjects`, each under the SDK's retries, so seconds when the store throttles. A check that read the file before the adoption and ends after a fence's refusal records the store healthy again until the next cycle's check: each deletion stays fenced in that time, but a restore is accepted. A backup job of the previous owner that fails after the adoption leaves its partial prefix (no manifest, and no row of the new owner) under the root, which no duty or command of the new owner removes. A write that has already passed that read still lands, so stop every server of the catalog a file names before adopting its root. While the catalog has no AVAILABLE backup for a root, two host-local directories at one path cannot be told apart (each instance creates its own file and id, and a file copied from one directory to the other gives both one id), and the manifest probe has nothing to probe: a backup one instance completed under its own directory looks, to the other instance's reconciler, like a dead owner's row with no manifest, which it marks FAILED, and the first instance's restart then deletes the only copy. Point every instance at one shared root before the first backup; copying `extenddb-store.json` between directories defeats the check rather than satisfying it. The identity file is read up to 64 KiB; a larger object under its key is reported unreadable.

`extenddb destroy` removes the databases and leaves the store untouched: it is the copy that survives destroy. `extenddb backup list [--failed]` prints the catalog's rows for the configured store's root, every store id they carry, with each row's `store_root` and `store_id`; it is a read that runs beside a server (on SQLite it takes no serve lock), reads the identity file without creating one, and runs on an unhealthy store, naming the problem in its header. It lists backups only, never restore jobs: a restore's record is the job's log line, not a `backup list` row. `extenddb backup purge --confirm` deletes every backup of the configured store, each backup's objects (its own prefix, never a whole account prefix, so a prefix the catalog has no row for survives) and its catalog row outright, leaving no tombstone, and leaves `extenddb-store.json` and the `exports/` component; it needs the store healthy. It takes the catalog-level maintenance claim first and heartbeats it for the command's whole run, waits up to `2 * stale_job_after_secs` until no store-backed CreateBackup is running on any instance (a CREATING or FAILED row with a heartbeat within `stale_job_after_secs` on the catalog database's clock) and no restore is RUNNING, refuses and releases the claim if they have not finished, deletes a CREATING row the wait saw no live owner for as it deletes any other row, finishes any DeleteBackup left in progress as part of the purge (a backup a DeleteBackup finishes while the purge runs is counted as deleted, not left), and logs each deletion under the `extenddb::audit` target with the account and the ARN. While the claim is held, CreateBackup and RestoreTableFromBackup on every instance answer `LimitExceededException` saying that a backup maintenance command holds the catalog's maintenance claim (the message does not say which command; the second command's refusal and the claim's row do), and a second maintenance command fails at once naming the holder. Without `--confirm` it prints the plan, changes nothing and exits 0. `--config` is accepted before or after the subcommand. None of the backup commands runs the startup recovery a server runs (on PostgreSQL the vector index rebuild, the control-plane recovery and the GSI queue workers; on MongoDB the key-repair pass; on Cassandra the control-plane transitions; on SQLite the interrupted-restore and index passes): that work belongs to the servers, and a command that ran it could exit with it half done. RUNNING restores are read by status, with no age, so a restore whose record was stamped this instant holds the wait too. On SQLite `purge --confirm` opens the database as `serve` does and so takes the serve lock: stop the server first (while one runs on the file the command refuses with exit 6, as a second `serve` does); under that lock it first resolves what the stopped server left (a RUNNING restore is failed and its target removed, the CREATING target of a FAILED restore removed, an in-catalog CREATING backup removed, a DELETING row finished) and deletes a CREATING or FAILED row whatever its heartbeat says, a heartbeat stamped ahead of the clock by a backward clock step included (the server that wrote it is stopped, so the zero window the command passes selects by status alone), so such a job never makes it wait or refuse. That includes a RUNNING restore from a backup store, which a server would resume: under the serve lock the command fails it and removes its target, as for an in-catalog restore (a resume is a job, which the maintenance claim excludes), except one that recorded no progress while its target holds items, which is failed `target_not_empty` and its target left for `extenddb backup remove-target`. A server starting on the file removes a claim a killed purge left, so no job is refused for the stale window, as a purge run again after the killed one takes its claim over. On the other backends it runs beside live servers, and a claim whose holder died expires after `stale_job_after_secs`. On PostgreSQL, MongoDB and Cassandra the backup commands (`list`, `purge`, and `sync`, `migrate-legacy` and `remove-target` below) open the catalog as a server does and hold a serving registration for their run, named after the command (`extenddb backup list`, `extenddb backup purge`, `extenddb backup sync`, `extenddb backup migrate-legacy`, `extenddb backup remove-target`: on PostgreSQL the session's `application_name`, on MongoDB the `command` field of its `extenddb_servers` document, on Cassandra the `release` column of its `extenddb_servers` row, after the release and ` as `), and release it when they exit: `extenddb migrate --yes` waits for them as for a server and names them while it waits, and while a migration runs they refuse at once (exit 6). On a catalog `serve` would refuse they exit with `serve`'s code and message: 3 with migrations pending (with the `extenddb migrate --yes` advice), 4 on a catalog a later release migrated with a breaking migration, and 5 on one that needs attention (the upgrade manual's [catalog status](07-upgrade-manual.md#the-catalog-status) table). On every backend Ctrl-C or `SIGTERM` makes the command release what it holds and exit: the serving registration after the open, if the signal came during it; the claim at once while it waits, and before its next backup while it deletes (the release itself is bounded by 10 s, past which the claim is left to the stale rule), so an interrupted purge leaves no half-deleted backup and no claim to wait out; run it again for the rest. The dry run on an unhealthy store lists the rows and says that `--confirm` refuses until the store's check passes.

`extenddb backup sync [--adopt-store] [--prune-missing]` (or with one of `--move-store <old root>`, `--forget-store <root>` and `--forget-backup <arn>`, below) rebuilds the catalog's rows from the configured store: after a lost or re-created catalog, or after a backup's prefix was copied under the root from another deployment or another backend. It reads the catalog's rows for the root (of every status and every store id they carry), then lists the whole root and handles each `<account>/<table>/<backup id>/` prefix as the listing passes it, checking it against those rows before it reads anything under it. Sync holds one prefix's object list at a time and the prefix of each manifest it saw; a filesystem store builds its listing of the whole root in memory first (about 72 bytes plus the key per object), an S3 store lists a page at a time. The report keeps an entry per prefix for the whole run, and it lists every prefix the catalog already has a row for among the skipped ones, so on a root of small backups the per-prefix term dominates: about 350 bytes per prefix at one object per prefix (62 MiB of peak RSS at 50,000 such prefixes and 112 MiB at 200,000, against 45 MiB for an empty root; about 165 bytes per object at 100 objects per prefix), measured on a SQLite debug build with a filesystem root and no rows. Of the catalog's rows it keeps each row's status, store id and table, and the key of each AVAILABLE row of the configured store, but every backend reads the rows whole before sync sees the first, so the read is the larger cost and grows with the rows of the root, tombstones within their retention included: about 22.5 KiB per row of a table with five GSIs (1,452 bytes of source table description per row; 610 MiB of peak RSS at 25,000 rows and 1,144 MiB at 50,000, against 47 MiB with none; 148 MiB at 50,000 rows whose description is `{}`), measured on a SQLite debug build on a 16-core x86_64 Linux host with glibc's default arenas. `backup list` peaks the same over those rows. A prefix with no row gets an AVAILABLE row under the configured store's identity when its manifest and sidecar verify, every data file the manifest lists is under the prefix at its recorded size, and the manifest's ARN names the prefix's account, table and backup id; an ARN of another region is adopted under this server's region and logged (requests find it under either spelling), and one of another partition than `aws` is skipped, since every request refuses such an ARN. The row carries the manifest's backup name, size, item count and source table, and the backup id's instant as its creation time. It never adopts a prefix with a row of any status (CREATING, DELETING, DELETED, FAILED or AVAILABLE), one whose manifest, sidecar or data files are missing or do not match, one whose manifest names another backup, or anything under `exports/` or a table's `changelog/`, and prints each with its reason. Before the insert it reads the row under both spellings of the ARN (this server's region and the manifest's), and the insert happens only if no row exists: a CreateBackup whose row landed after sync read the rows keeps its row, as does a row of another root, account or table holding the backup id, and sync changes no existing row. It also prints the AVAILABLE rows whose manifest the listing does not hold, and, once the listing has reached its end, the rows of the other stores (below). It exits 0 once it ran, skipped prefixes included, and 1 when a prefix was skipped because a store read or a catalog call failed (the run is incomplete, and its summary line says `incomplete`; a second run adopts it), when the listing failed part-way (the backups adopted before the failure keep their rows), when a signal stopped it, when the rows of the other stores could not be read, or when `--prune-missing` left a row it may remove on a later run (a store or catalog call failed, its manifest's `head` included, or a restore is reading the backup: run the command again once the restore ends). A row `--prune-missing` leaves because its manifest is back or another writer moved it is reported, and the exit stays 0:

```
=== extenddb backup sync ===
Store:  filesystem <root> (store id <store id>)

--- Adopted (an AVAILABLE row inserted for each):
  <backup arn>

--- Skipped (not adopted):
  <account>/<table>/<backup id>/: not a complete backup: no manifest

--- AVAILABLE rows whose manifest is not in the store (the rows were AVAILABLE when the catalog was read):
  (none)

--- Rows of other stores (left as they are; sync reads and changes none of them):
  filesystem /srv/backups/old (store id <store id>): 41 AVAILABLE, 1 DELETING, 2 DELETED
    DELETING <backup arn> (account <account>)
  (to keep a root's backups, copy its tree under the configured root and run extenddb backup sync --move-store <root>; to drop its rows, extenddb backup sync --forget-store <root>)

=== extenddb backup sync complete: 1 backup(s) adopted, 1 prefix(es) skipped, 0 AVAILABLE row(s) whose manifest is gone ===
```

Sync needs the store healthy: on an unhealthy store it refuses, exit 1, naming the problem and changing no row. That covers an empty root under existing rows, which is what an unmounted volume shows ("the root has no extenddb-store.json but the catalog has rows for it"; `--forget-backup` leaves that root's rows and `--forget-store` refuses the configured root, below), a root whose file carries another store id and a root without the newest AVAILABLE row's manifest, which a root not shared by every server (another host's directory at the same path) shows too. When the newest AVAILABLE row's own manifest is gone, the store is unhealthy for the same reason, so plain sync and `--prune-missing` both refuse; put the prefix (or its manifest) back and run the command again, or, when that backup is gone for good, remove its row with `--forget-backup <arn>` (below), which runs on the unhealthy store. On PostgreSQL, MongoDB and Cassandra every sync takes the maintenance claim and heartbeats it, so no `purge` runs between its read of the rows and its insert while the claim is held. Each command that holds the claim reads it lost once no heartbeat confirmed it for two heartbeat periods, and sends one heartbeat of its own right before each step it cannot undo (sync's insert, `--prune-missing`'s removal, `--adopt-store`'s rewrite of the identity file, `purge`'s removal of a dead CREATING row and of that row's prefix, `--move-store`'s resolution of a dead CREATING row, its finished deletion of a DELETING row and its rewrite, each removal, DELETED write and finished deletion of `--forget-store` and `--forget-backup`, and `--forget-store`'s sweep of the status entries), stopping when the claim is lost: on MongoDB and Cassandra a command stopped for `stale_job_after_secs` (a suspended process, a paused VM) can have its claim taken over by another, and then stops before that step. A call the command had already sent when it was stopped still lands when it resumes. Plain sync waits for no job, and while it holds the claim CreateBackup and RestoreTableFromBackup are refused, as during `purge`. A sync killed while it holds the claim (`SIGKILL`, a lost host) leaves it held until its heartbeat is `stale_job_after_secs` old (300 s by default): until then every instance refuses CreateBackup and RestoreTableFromBackup. On PostgreSQL the claim is a session's advisory lock, so the next maintenance command (the sync or `purge` run again) takes a killed command's claim over at once and ends that window; MongoDB and Cassandra take it over only once it is stale. `--prune-missing` and `--adopt-store` also wait for running jobs as `purge` does. A first Ctrl-C or `SIGTERM` stops any sync before its next prefix (or the wait at once), releases the claim it holds and exits 1; the backups adopted before the stop keep their rows. `--prune-missing` removes each AVAILABLE row whose manifest is gone outright, one line per row, and deletes nothing in the store: no DELETING or DELETED row is left for a deletion duty to act on, so on host-local roots (each instance's root at one path holding other bytes) a prune on the instance that lacks a backup's bytes removes its row for every instance of the catalog and leaves the bytes on the other host: the backup answers `BackupNotFoundException` on every instance, the one holding the bytes included, until a sync on that instance adopts them again. A row a restore is reading, or one another writer moved meanwhile, is reported and left (the first exits 1). The objects a removed row's prefix still holds stay until an operator deletes the prefix by hand: `purge` deletes only the prefixes of rows, and every later sync reports the prefix as not a complete backup. `--adopt-store` is the way a durable catalog takes a root whose `extenddb-store.json` names another catalog (plain sync refuses such a root, naming the option; a server on an in-memory database adopts, at startup, a root another in-memory catalog wrote, as the identity paragraph says): under the claim it first runs the check the server would run on the root once this catalog owns it (this catalog's rows for the root against the file's store id, and the manifest of this catalog's newest AVAILABLE backup of the root) and refuses, with nothing written and the file still naming its owner, a root that check fails (a backup of this catalog whose manifest is gone from the root, say); then it logs its intent under `extenddb::audit`, rewrites the file's catalog id and backend, keeping the store id and creation time, reads the file back and logs the outcome (adopted, or the race lost when another adopter's write landed between the two), and syncs. Each store call runs under the store's 5 s bound (the catalog's reads and the claim's heartbeat do not count against it), and a store that stops answering ends the command with exit 1 naming the step that did not finish (the first read, the rewrite, whose outcome the audit log's intent line then leaves open, or the re-read). Every sync, plain or adopting, reads the file once more at the end and fails, exit 1, naming the owner, when another catalog adopted the root during the run: the rows it inserted are then rows of a root this catalog does not own, inert until this catalog adopts the root again. A write that lands after that read is found by this catalog's next check. It refuses when this catalog's rows for the root carry another store id, and on a root this catalog already owns it says so and syncs. Stop every server of the catalog the file names before running it: the previous owner finds the store owned by another catalog only at a later check that can read its catalog, and until then its deletion fence (the identity paragraph) refuses each deletion and CreateBackup once it re-reads the file, but a write already past that read lands. A second maintenance command while one holds the claim fails at once. On SQLite every form takes the serve lock: stop the server first (beside a running server it exits 6). Plain sync there resolves nothing the stopped server left: the lock already keeps every server and command off the file, so a CREATING or DELETING backup and a RUNNING restore the server left are rows sync skips, and the next server start resolves them and resumes the restore. `--prune-missing` and `--adopt-store` take the claim and first resolve what the stopped server left, as `purge` does, which fails a store-backed restore the server left RUNNING and removes its target; each prints what it resolved. Sync never changes a row of another store (another kind or root, or the configured root under another store id): a prefix whose backup id such a row holds is skipped naming that row's status and store, and the report's section of other stores, printed once the listing has reached its end and skipped when the run stopped, gives each other store with its rows per status and each of its CREATING and DELETING rows by ARN (the rows the reconciler of the configured store leaves alone), then the two options that act on them (a store of the configured root under another store id, which both options refuse, names `--forget-backup <arn>` on its line instead); on Cassandra the summary counts status entries, which a write that stopped part-way, a status change whose entry batch failed, or a deleter whose entry batch landed after a move of its row, can leave with no row of their status behind them, so each count is checked against the root's listing (which finds a row whatever status its entry is under, and counts it under its own) and what no row of its status stands behind is printed as status entries (with no row of the root left, `--forget-store <root>` removes them).

`extenddb backup sync --move-store <old root>` re-points the rows of a root whose tree was copied under the configured root, so the backups keep their ARNs (the backup manual's [Moving a store to a new root](14-backup-and-restore.md#moving-a-store-to-a-new-root) gives the procedure: reconfigure every server first, copy the tree without the old root's `extenddb-store.json`, which would turn every running server's store unhealthy, and finish the copy before the move). The old root is given as the catalog stores it and as the report of other stores prints it, and matches byte for byte (a trailing `/`, or an S3 root's `?endpoint=` suffix, makes another root); a root with no rows is refused, printing the stores the catalog holds rows for, and so is the configured root. It needs the configured store healthy, takes the maintenance claim on every backend (on SQLite under the serve lock as well) and waits, as `purge` does, for the running jobs of the configured store and of every store id the catalog records for the old root. It then checks each row of the old root against the configured store: a CREATING row whose owner is dead is resolved AVAILABLE when the copy holds its complete backup, and otherwise stops the move with no status written (the copy proves nothing about the old root's prefix, and a FAILED row would have the reconciler delete the copy: a reconciler on the old root resolves it there, or `--forget-backup` removes it), and one with a live owner stops the move; a DELETING row whose copied prefix holds no verified manifest has its deletion finished in the configured store, behind the deletion fence; a DELETING, DELETED or FAILED row whose copied prefix holds a verified manifest stops the move, naming `--forget-backup`, since moving the tombstone would have the reconciler delete a complete backup; an AVAILABLE row needs its prefix complete under the configured root (the manifest and its sidecar, the row's ARN, every data file at its recorded size, the row's size and item count); every row of the old root that would give an account two rows of one backup id (with a row of the configured root, or, on Cassandra, with another spelling of its ARN among the moved rows) stops it, all of them set aside before any row is checked, so none of them is resolved or has its deletion finished. Every row that stops the move is printed with its reason in one run, and while any does no row moves and the command exits 1 (the rows resolved AVAILABLE and the finished deletions keep their new status; a second run sees them). Otherwise the identity file is re-read once, so no row moves into a root another catalog adopted since the check, the rows' store is rewritten (only rows still of the old root and not CREATING) in slices of 500 keys (on Cassandra, which rewrites key by key, one key per call), the claim confirmed with a beat before each 500 keys and its state read, with no write, before every call, so a move whose claim another command took over (on MongoDB and Cassandra, a move stopped past `stale_job_after_secs`) writes nothing after the one call it had sent or was about to send when it stopped (one key on Cassandra, one statement of up to 500 keys on MongoDB) and exits 1 with the earlier calls' rows moved and the rest listed under the old root, for a second run; a first Ctrl-C or `SIGTERM` during the rewrite stops it the same way before its next call; each moved row is logged under `extenddb::audit`; on PostgreSQL the rewrite runs in batches of at most 5,000 keys (a slice is one), each one statement in a transaction of its own under a 3 s lock timeout (up to three attempts) and a 30 s statement timeout (on the host above a batch of 5,000 keys took 0.23 to 0.29 s over a catalog of 400,000 rows, where one statement over 200,000 keys took 16.4 and 16.9 s); then the old root is listed again (a row still there, as a CreateBackup of a server left on the old root leaves it, exits 1: its prefix was written after the copy, so reconfigure that server, copy the prefix under the new root or remove the row with `--forget-backup`, and run the move again; a row the old root no longer lists is counted as moved only when its row, read by its ARN, names the configured store, and one that names no such store is reported as gone), and a plain sync of the configured root follows with its report; a row of the old root in that report's section of other stores is named and the command exits 1 ("a row landed under the old root during the move"). A CreateBackup reads the maintenance claim once more right before its row's insert and a restore right before its registration, so one whose read comes after the move took the claim lands no row; one whose read came before lands its row whenever its insert does, from that read on: during the move's wait (which lists it), before the rewrite (which skips CREATING rows, and the re-list reports it), during the move's sync (its closing report names it if the insert lands before that report), or after the command (only a later plain sync reports it). Before deleting the old root, run plain sync and check that its report of other stores names no row of it. Nothing under the old root is read or changed, and no object is copied; the reconciler then cleans the leftovers of the moved FAILED and DELETED rows under the configured root. Its peak memory grows with the rows of both roots, since every backend reads a listing's rows whole: it reads the old root's rows, which it keeps without their parsed description, and the configured root's rows, for the check of one backup id per account (it keeps their account and backup id; the plain sync after the move reads them again), and after the rewrite it reads each moved row by its ARN, 16 at a time, rather than listing the configured store. Each read is about 23 KiB per row on PostgreSQL and 27 on SQLite, above about 50 MiB, at 1,452 bytes of table description per row (the figure grows with the description): a move of 20,000 rows of a table with five GSIs into an empty store peaked at 569 MiB on a SQLite debug build and 500 MiB on a PostgreSQL debug build (51 and 49 MiB at 50 rows), 37 s each, and a move of 50 rows on the PostgreSQL debug build at 49 MiB into an empty store and 231 MiB into a store of 8,000 rows (1,569 bytes of description per row; 1.8 and 5.8 s), on the 16-core host above with filesystem roots on a local disk.

`--forget-store <root>` removes every row of a root other than the configured one outright, of any status, leaving no DELETED tombstone; if the root is configured again later, sync adopts its backups again. `--forget-backup <arn>` does the same for one backup of any status and any store, and can be given more than once (the ARNs are taken in order, up to the first that is refused; an ARN no row and no in-catalog backup carries is reported as having nothing to remove and counts as done, so a command line can be run again after a stop; every ARN's form is checked before the claim is taken). The removals delete no object and read no store, so both run on a store in any state and with no store configured (`kind = "disabled"` included), though a configured root that cannot be opened (a directory that does not exist) stops them before the claim, as it stops plain sync, and `kind = "disabled"` then runs them; both take the maintenance claim on every backend and wait for running jobs as `purge` does (over the configured root's store ids too when its identity is not known). They open the store writing nothing to it: the identity file is read, never created, and when it agrees with the rows the store's check runs once without writing (no `validate` probe file). A reconciler's FAILED-prefix, DELETED-prefix and tombstone duties read the claim again right before each deletion and start none while it is held; each deletion that read it free ends 30 s after that read was sent (a read answered later starts nothing, and the store checks the deadline before each removal, or each request on S3), and on PostgreSQL, MongoDB and Cassandra the command waits 60 s from taking the claim (the 30 s and one store call's 30 s) before its first removal of a FAILED or DELETED row, printing the wait; on SQLite the serve lock excludes every server and nothing waits. What a duty can still do to a removed row's bytes is the one removal, or one S3 request (up to 1,000 keys), in flight at its deadline, and only a server process paused past the wait (`SIGSTOP`, a frozen container, a VM pause) between its last check and that step runs it after the removal: the bound, like every lease of the design, assumes the server keeps running. A DELETING row of the configured store is the exception: before removing it the command waits as for a DELETED row, then finishes its deletion behind the deletion fence, the deletion its DeleteBackup asked for, which needs the store's check to have passed (a stop during the wait leaves the row DELETING and its objects untouched); with the store unhealthy or its id unknown the row is refused ("let a server finish the DeleteBackup, or run again once the store's check passes"). When the check failed on an identity mismatch that the row's own store id takes part in (the backup manual's copied `extenddb-store.json`), the refusal says so and names the way out: run the same command with `[backup.store] kind = "disabled"`, which removes the row and keeps its bytes, then, with the store configured again, let a sync (the move's own, in the manual's procedure) adopt the backup once the check passes, and DeleteBackup it again. The per-row line says when the command deleted the objects (on SQLite the command's own pass over what the stopped server left may finish it first, under the claim, and the line says so too). A DELETING row of another store keeps its bytes unless a server configured with that store finishes the deletion (the deletion its DeleteBackup asked for), and a sync of that root after its return with the bytes adopts the backup again. Because they wait for running jobs first, as `purge` does, any running job holds the command, not only the jobs of the rows it removes: a CREATING or FAILED row of a store the wait covers whose job is live, and any running restore, whichever backup it reads; the wait lasts up to twice `stale_job_after_secs` (600 s at the default), and the command refuses, exit 1, if a job is still running when it ends; a row whose heartbeat, written after the wait, is within `stale_job_after_secs` (its job perhaps still writing under the prefix), or one of a store the wait does not cover (a `--forget-backup` of another store's row), is left, as is a row a restore target is being restored from (as DeleteBackup refuses it: wait for the restore to end, or, once it failed or its owner is dead, remove the target with `extenddb backup remove-target --account <id> <table>`), and the command exits 1 naming each. `--forget-store` matches the root as `--move-store` does and refuses the configured root (`purge` and `--prune-missing` are the configured store's removals); on Cassandra it then sweeps the root's status entries under the claim, each checked against its row: one whose row is gone or names another store (a deleter whose entry batch landed after a move of its row, or the earlier-status entry of a row removed above) is deleted, and one whose row is of the root under another status (a status change whose entry batch failed, or whose writer died before it) is written again under the row's status; it reports both counts, and then the store ids the catalog still records for the root (entries written after the root was listed, by a writer still configured with it). `--forget-backup` takes the ARN as the row carries it: a row under another spelling of the ARN (another region) is named and left, and an earlier release's in-catalog backup is reported as one with nothing changed (DeleteBackup removes it). While the configured root has no `extenddb-store.json` and the catalog holds rows for it (an unmounted volume, say), or, on SQLite, the default root is missing while the catalog holds rows for it (moved away, or a symbolic link to a volume that is gone; the command's header then says so), `--forget-backup` refuses every row of that root and changes nothing for it ("mount it, or point `[backup.store]` at the root that holds these backups, then run again"): a running server's check creates the file at a root the catalog has no rows for and reports the store healthy, so removing the root's last rows would have the next CreateBackup write to the empty mount point. After `--forget-backup`, when a store is configured, the store's check runs once, writing nothing to the root (no identity file is created; when the root had no `extenddb-store.json` as the command opened it, the check is not run and the command says so), and its outcome is printed: the check passing, or the problem it finds, which for a missing manifest names the next backup and the command for it; the exit stays 0 once the rows were removed. That is the way out of the unhealthy store a restored catalog is left with when its newest AVAILABLE backup was deleted after the catalog's backup: remove that row, and the next one the check names, then run `--prune-missing`; each running server finds the store healthy at its own next check. The three options conflict with each other, with `--adopt-store` and with `--prune-missing` (exit 2), and each row they change is logged under `extenddb::audit`:

```
=== extenddb backup sync ===
Store:  filesystem <root> (unhealthy: <problem>; the removals read no store; the check after them does)
Took the maintenance claim as "extenddb backup sync on <host> (pid <pid>)".

--- --forget-backup (rows removed outright; no object is deleted, but a DELETING row of the configured store has its deletion finished first):
  <backup arn>: removed: the row (AVAILABLE) is gone, and no object was deleted

=== extenddb backup sync --forget-backup complete: 1 row(s) removed, 0 not ===

The configured store's check passes (store id <store id>); each server finds it so at its next reconciler cycle.
```

`extenddb backup migrate-legacy <arn>` or `--all` (exactly one) copies in-catalog backups into the configured store under their own ARNs, names, backup ids and creation times, and replaces each by its catalog row, AVAILABLE and unowned as a row `backup sync` inserts (the backup manual's [Legacy backups](14-backup-and-restore.md#legacy-backups) section gives what it refuses and the way out for each). `<arn>` is checked as a backup ARN before anything is opened (exit 2) and matched as written and rebuilt in this server's region; `--all` takes every in-catalog backup of every account that is not deleted, oldest first, and then the deleted ones. It needs the configured store healthy, opens the catalog as `serve` does (on SQLite under the serve lock: stop the server first; beside it the command exits 6), takes the maintenance claim on every backend for its whole run and waits as `purge` does, so CreateBackup and RestoreTableFromBackup answer `LimitExceededException` on every instance until it ends. Per backup it refuses a backup id of the 13-digit shape that 0.1.14 and earlier releases issued (every backup those releases took) before it reads anything; streams the items through the backup job's writer, each checked with the item validator under this instance's `[limits]`, into data files under the backup's prefix, then the DynamoDB manifests and `extenddb-manifest.json` (`snapshot.kind` `legacy_in_catalog`, no marker, `item_order` `unordered`, `source_backend` and `source_extenddb_version` this binary's), each object written only if its key holds nothing (an object there stops the run, left as it is; on Cassandra the items are read at consistency `ALL`); runs the deletion fence before its first put, before the manifest's write, before the replacement and before each deletion of a copy (a root whose `extenddb-store.json` names another catalog stops the run with the copy and the in-catalog backup kept); reads the prefix back as sync does and checks the item count against the in-catalog backup's twice; and only then replaces the in-catalog backup with its row in one step. Objects under a backup's prefix with no catalog row of its backup id (under any ARN) are an earlier run's when the manifest there, if any, names the backup, and are deleted through the fence before the copy is written again (a walk of the prefix that starts no removal more than two heartbeat periods after the claim's last confirmed beat; a copy the run itself deletes is deleted object by object, only what it wrote); a row of the id under another ARN, or a manifest naming another backup, refuses the backup with nothing under the prefix deleted. Under the prefix of a deleted in-catalog backup they are deleted, and once the store lists nothing there the deleted backup's in-catalog record is removed and the backup reported `deleted`; while the record is there `backup sync` does not adopt the prefix. Before the manifest's write, each deletion under a prefix, the replacement and a record's removal the command waits for one heartbeat of its claim. Each line is `migrated`, `finished` (an earlier run had written its row; what was left of the in-catalog backup is removed), already in the store, `deleted` (the backup was deleted: nothing to migrate; a note says when a stopped run's copy was deleted or the record removed), `refused` (with its reason and way out), `skipped` (CREATING, DELETING, or deleted meanwhile, during the copy included; on SQLite the command first removes a CREATING in-catalog backup, whose create is dead under the serve lock, as `purge` does, and logs that removal under `extenddb::audit`) or `failed` (a later run tries again), with its notes indented under it; a `refused` or `failed` line says "Its in-catalog backup is kept" only where one is (not for a deleted backup, nor after a replacement call whose answer did not come, nor once the claim is lost). Each backup the command deleted or replaced anything for is logged under `extenddb::audit` with the account and the ARN, whatever its line says (a `refused`, `skipped` or `failed` backup whose earlier copy it deleted, and on Cassandra every finish, included), a line that changed nothing is not, and the command's log lines go to standard output with its own. `--all` goes on past a backup it does not migrate and exits 1 at the end with the counts; a lost claim (no heartbeat confirmed within two periods counts as lost; on SQLite a beat parked on the command's own write lock still confirms), a store the writer finds unhealthy, a failed listing or catalog call and a signal (acted on before the next backup and, inside a copy, at the writer's next step, the objects recorded for the copy in progress deleted and named in a note; a replacement under way finishes first) stop it, exit 1, the claim released (the stop says the claim is released only when its release succeeded, otherwise it waits out `stale_job_after_secs` on PostgreSQL, MongoDB and Cassandra; after a lost claim it says the run no longer holds the claim, which another command may hold). A second signal exits at once with status 130 and leaves what a kill leaves: the copy in progress, which the next run deletes, and on PostgreSQL, MongoDB and Cassandra the claim held until its heartbeat is older than `stale_job_after_secs`. A store call under way when the process is stopped (SIGSTOP, a paused VM) completes on resume; the backup manual's legacy section says what it can still do. It exits 0 when every backup it reached is in the store or deleted. While an in-catalog backup holds an ARN, in any status, `backup sync` skips a prefix whose manifest names that ARN, naming the command (a prefix with no manifest yet, which a run stopped before its manifest leaves, is reported "not a complete backup: no manifest"). Its peak memory does not grow with the backup on PostgreSQL, MongoDB and Cassandra (48 to 75 MiB measured on PostgreSQL debug builds for 1,000 and for 100,000 items, 75 once beside a running server, 56 and 55 MiB on MongoDB and Cassandra measured on an earlier revision of the command, on the 16-core host above); on SQLite it measured 55 to 149 MiB for 1,000 to 250,000 items, the page cache of its connections, at most about 32 MB times `pool_size`:

```
<INFO log line of the store check>
=== extenddb backup migrate-legacy ===
Store:  filesystem <root> (store id <store id>)
Took the maintenance claim as "extenddb backup migrate-legacy on <host> (pid <pid>)".
Until the command ends every backup and restore job of this catalog answers LimitExceededException.
(SQLite) <the reconciler's INFO line and the lines of the dead-owner pass>
migrated <backup arn> (account <account>): 303 items, 3158 bytes
refused <backup arn> (account <account>): 3 item(s) cannot be restored; first: key {"pk":{"S":"a"},"sk":{"N":"1"}}, attribute amount: Number overflow. Attempting to store a number with magnitude larger than supported range (#618); restore it (RestoreTableFromBackup), correct the items the log names, and take a new backup of the restored table, which has a new ARN. Its in-catalog backup is kept

=== extenddb backup migrate-legacy complete: 1 migrated, 0 finished, 0 already in the store, 0 deleted, 1 refused, 0 skipped, 0 failed ===
Error: 1 backup(s) were not migrated; see above
```

Every `extenddb backup` command refuses an in-memory SQLite database (`[storage.sqlite] path = ":memory:"`, or no path on a `sqlite-memory` build) before it opens the catalog, exit 1: it would open a new, empty catalog that ends with the command. A server on such a database syncs with its store at every start instead (the `path` row above).

`extenddb backup remove-target --account <account> <table>` removes a restore target that `DeleteTable` refuses (a `CREATING` table) together with its restore record: the target of a `FAILED` restore whatever the reason (`target_not_empty` included: the state a resume leaves when it finds no recorded progress and more items in the target than the backup holds, which a catalog restored from a dump can produce when it names a restore that finished and was written to since; an ordinary crash before the first progress record on Cassandra leaves no more items than the backup holds and is resumed, not failed; until the command runs a `target_not_empty` target keeps its backup in use, so `DeleteBackup` and a second restore of the backup are `BackupInUseException` and the name is held; `owner dead: taken over 5 times by one instance without the restore ending` is the reason of a record one server's reconciler resumed five times without the restore ending, whose target the reconciler removes itself), the target of a `RUNNING` restore whose owner is dead (no heartbeat within `stale_job_after_secs` on the database's clock, the listing the reconciler uses; on SQLite under the serve lock every owner is dead), and a legacy (in-catalog) restore's target the same way. It refuses a `RUNNING` restore with a live owner ("stop it or wait for it"), a `DONE` restore and a table no restore record names, the latter two as "not a restore target", and exits 1. It needs no store (it runs whether or not `[backup.store]` is configured, and creates neither the default root nor its identity file), takes the catalog-level maintenance claim first as `purge` does and releases it before it returns, logs the removal under `extenddb::audit` with the account, the table and the backup's ARN, and prints what it did:

```
=== extenddb backup remove-target ===
Taking the maintenance claim as "extenddb backup remove-target on <hostname> (pid <pid>)".
removed the restore target <table> (account <account>, table id <table id>) and its record: its store-backed restore from <backup arn> was FAILED (target_not_empty)
The maintenance claim is released.
```

The third line's tail names the record's state: `was FAILED (<reason>)` or `was RUNNING with a dead owner`, after `its store-backed restore from <arn>` or `its in-catalog restore from <arn>` for the record's kind. A refusal is one `Error:` line on stderr (`<table> (account <account>) is not a restore target: no restore record names it`; `... its restore from <arn> is DONE (the table is ACTIVE, or awaits its index backfill)`; `the restore into <table> (account <account>) from <arn> is RUNNING with a live owner (a heartbeat within stale_job_after_secs); stop it or wait for it`; on PostgreSQL, `the restore into <table> (account <account>) from <arn> is a CREATING restore target (table id <id>) whose owner's lock is still held: its owner's session is alive though its heartbeat is stale; wait for the owner to stop, or stop it, and run the command again`, the owner's claim session holding the target's advisory lock, a frozen process for instance; `the maintenance claim is held by "<holder>"; one maintenance command runs at a time, and a claim whose holder died expires after stale_job_after_secs (<n> s)`). On SQLite it opens the database as `serve` does and takes the serve lock: stop the server first, as for `purge`; under that lock every owner is dead, so a `RUNNING` record's target is removed too. After it, `DescribeTable` of the name is `ResourceNotFoundException`, `DeleteBackup` of the backup succeeds and a new restore into the name runs.


#### Auth cache statistics and invalidation timing

Statistics are exposed at `/management/auth-cache-metrics` (JSON, admin-authenticated). The per-cache `pass_through` flag distinguishes "cache disabled" from "cache cold." The report includes every authorization sub-cache, among them the two principal creation-time caches (`user_created_at`, `role_created_at`) consulted on each user and role-session request to derive `aws:userid` and `aws:TokenIssueTime`.

**Invalidation timing**:

- **Single-key invalidations** (e.g. `DeleteAccessKey`, `PutUserPolicy`) drop the cached entry immediately; the next request sees the post-mutation state.
- **Fanout invalidations** (e.g. `DeleteAccount`, `DeleteRole` session sweep, `DeleteGroup` member fanout) also take effect when the API returns. The account and role sweeps register a predicate with moka, and moka's `get` applies it, so matching entries are not served once the call returns; moka removes them from its map during later cache operations. The group fanout drops each member's entries in turn. If a group change cannot list the group's members, the server logs a warning and those members' entries wait for `ttl_seconds`.
- **Off-instance changes** (multi-node deployments, or direct catalog writes) wait up to `ttl_seconds` to be observed locally.

#### AWS credentials for S3

Every S3 store the server opens, such as the bulk store with
`[bulk] store = "s3"`, signs its requests with the server's own AWS
credentials, whoever the caller is. Each store's own section lists the
permissions it needs and what its callers see when S3 refuses a request.

The server reads the credentials from the standard credential chain of the
AWS SDK for Rust, in this order: the `AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN` environment variables; the
shared config and credentials files (`AWS_PROFILE`, `AWS_CONFIG_FILE`,
`AWS_SHARED_CREDENTIALS_FILE`), including profiles that assume a role, sign
in through IAM Identity Center, use a login session from `aws login`, or run
a `credential_process`; web identity (`AWS_WEB_IDENTITY_TOKEN_FILE` with
`AWS_ROLE_ARN`); container credentials
(`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI` or
`AWS_CONTAINER_CREDENTIALS_FULL_URI`); and the EC2 instance metadata
service, which `AWS_EC2_METADATA_DISABLED=true` turns off. The first source
that holds credentials is used. The configuration file holds no
credentials: an `access_key_id`, `secret_access_key`, or `session_token` key
in an S3 section such as `[bulk.s3]`, or the same key with an `aws_` prefix,
refuses startup with a message naming the credential chain, even when that
section's store is not selected.

A store signs for the `region` of its section, or `[server] region` when
that is unset; `AWS_REGION` and a profile's region do not change it. It
sends its requests to the `endpoint_url` of its section, or to AWS S3 for
the region when that is unset. An endpoint set in `AWS_ENDPOINT_URL`,
`AWS_ENDPOINT_URL_S3`, or a profile is ignored, so the endpoint the clients
use for ExtendDB never redirects a store.

At startup the server resolves the credentials once, waiting up to five
seconds, and logs the outcome: `S3 bulk store credentials resolved`, or a
warning that they cannot be resolved or were not resolved within five
seconds. The server starts either way, and the store's requests fail until
the credentials resolve. Keys in the environment variables or the shared
files resolve without a request to AWS, so resolving does not show whether
AWS accepts them; a role, web identity, IAM Identity Center, `aws login`, and
container or instance credentials resolve through a request. On AWS S3,
with no `endpoint_url`, the server then asks AWS STS whose credentials they
are, waiting up to five seconds without holding up startup, and logs one of
these lines:

- `S3 bulk store signs as {arn} (AWS account {account})`
- `AWS refused the S3 bulk store credentials ({code}): {message}. Its S3 requests fail until the server restarts with credentials AWS accepts`,
  with `InvalidClientTokenId` for an access key ID AWS does not know or a
  session token altered or left out, `SignatureDoesNotMatch` for a wrong
  secret key, or `ExpiredToken` for a session token past its expiry
- `S3 bulk store credentials could not be checked with AWS STS: the server clock is more than 15 minutes off ({code}): {message}`,
  when STS refuses the time the request was signed at
- `S3 bulk store credentials could not be checked with AWS STS: {cause}`,
  when STS gives no answer within five seconds, as on a network with no path
  to STS, or answers with any other code, such as a server error or a
  throttling error; the store then works as it would without the check

The STS call, GetCallerIdentity, needs no IAM permission. Against a
configured `endpoint_url` the server makes no STS call. The call goes to
STS's regional hostname for the store's region, or to the endpoint named in
`AWS_ENDPOINT_URL_STS` or in a profile's `services` entry for `sts`, such as
an STS interface endpoint. The global endpoint, `AWS_ENDPOINT_URL` or a
profile's `endpoint_url`, is never used, and an STS endpoint equal to it is
ignored. With `AWS_ENDPOINT_URL` set, the SDK reads it before a profile's
`services` section, so the profile's `sts` entry has no effect.

The AWS SDK reads the shared config and credentials files once, at startup,
so a file created or changed after that is read at the next restart. Until
the credentials resolve, the environment, web identity, container, and
instance metadata providers are asked again for each request that needs
credentials. Once they resolve, the SDK keeps them until they expire, or for
15 minutes when they carry no expiry.

The store signs with the first credentials the chain finds, so the server
must start without the ExtendDB access key the clients sign with. The chain
asks the environment variables first: an ExtendDB key exported as
`AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`, as the [First requests](../first-requests.md)
page exports it for the AWS CLI, reaches the store even when `AWS_PROFILE` names a
profile with the server's AWS credentials. With no key in the environment, an
`AWS_PROFILE` that selects the clients' profile gives the store the key that
profile holds. S3 answers `InvalidAccessKeyId` for a key ExtendDB created, so
the store's requests fail. A key imported with
`extenddb manage import-access-key` that is active in AWS is accepted by S3,
and the store then reads and writes as the AWS identity the key belongs to.
In both cases the server logs at startup
`The S3 bulk store credentials are an access key this server also accepts from its clients. S3 refuses a key ExtendDB created, and accepts an imported AWS key as that key's identity. Start the server without the clients' AWS variables or profile`.
To start the server from such a shell, remove the clients' variables from
the server's environment. With the server's credentials in a profile:

```bash
env -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN \
    AWS_PROFILE={server profile} ./target/release/extenddb serve --config extenddb.toml
```

When the server's credentials come from web identity, a container, or the
instance, remove `AWS_PROFILE` as well. The chain reads the `default` profile
before those sources, so keys in that profile are used first:

```bash
env -u AWS_ACCESS_KEY_ID -u AWS_SECRET_ACCESS_KEY -u AWS_SESSION_TOKEN \
    -u AWS_PROFILE ./target/release/extenddb serve --config extenddb.toml
```

A relative path in `AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE`, or
`AWS_WEB_IDENTITY_TOKEN_FILE` resolves against the server's working
directory: the directory `serve` was started in, or `/` for a daemon when
`serve` cannot enter that directory. Give these paths as absolute paths.

The SDK renews credentials before they expire, for as long as their source
stays valid, when they come from web identity, from container or instance
credentials, or from a profile that assumes a role, signs in through IAM
Identity Center or `aws login`, or runs a `credential_process`. It does not
renew keys given in the environment variables or written into the shared
config or credentials files, such as temporary keys copied from the AWS
access portal or written by a credential tool. Once those expire, S3 answers
`ExpiredToken` and the store's requests fail until the server restarts with
new keys. Credentials that carry a session token and no expiry are such
keys, and the server warns about them at startup:
`The S3 bulk store credentials are temporary keys the AWS SDK cannot renew. When they expire, its S3 requests fail until the server restarts with new keys. Give the server a role, web identity, IAM Identity Center or a credential_process profile instead`.
Keys a `credential_process` prints without an expiry get no warning: the SDK
keeps them for 15 minutes and then runs the process again.

The AWS SDK's credential loader logs under the target `aws_config`, whose
level the server sets to `warn` whatever `log_level` is: at `info` the
loader writes the access key ID on each credential load, and for a profile
that assumes a role, the role ARN and the session name. Its warnings, such
as a credential load that failed, are still logged.

#### Bulk operation store

The bulk put operations read their input and write their error reports
through one store, independent of `[import]` and `[export]`: the S3 store,
which reads and writes the buckets the requests name in AWS S3 or an
S3-compatible service, or the filesystem store, one directory tree beneath a
root on the server.

The [Configuration](../configuration.md#bulk) page lists the keys of
`[bulk]`, `[bulk.filesystem]` and `[bulk.s3]` and their defaults. This
section says what the server does with them.

`store = "s3"` with no `[bulk.s3]` section takes every default. A
`[bulk.s3]` section is checked whatever `store` selects, so a credential key
or an `endpoint_url` the checks refuse stops startup beside the filesystem
store too, before a later `store = "s3"` would read it. Otherwise the
section of the store not selected is ignored, with one line in the log, so
`EXTENDDB__BULK__STORE` switches stores without an edit to the file. An
unknown key in either section refuses startup. `store` defaults to
`filesystem`, so a `[bulk.s3]` section with no `store` line and no
`[bulk.filesystem]` section refuses startup with a message that names both
fixes: set `store = "s3"` in `[bulk]`, or add `[bulk.filesystem]`.

With no `[bulk]` section the feature is disabled: `StartBulkPutItems`
returns `Bulk operations are disabled. Configure [bulk] in extenddb.toml to
enable.` and the bulk operation worker idles. An idle worker checks for an
operation to claim with one read and takes no write transaction (on SQLite,
not the write lock), with or without a `[bulk]` section. In dev mode with no `[bulk]`
section, the filesystem store is enabled at `./.extenddb/buckets`, relative
to the directory `serve` was started in; the dev-mode banner and the startup log
name the path. An explicit `[bulk]` section is honoured in dev mode,
`store = "s3"` included, and the banner then names the S3 store. The banner
prints after the `[bulk.s3]` checks pass; a section they refuse stops
startup before the banner, with a message that does not repeat the value.

An operation is read and written only through the store it started on.
After `store` changes with operations in flight, a worker that claims an
operation started on the other store ends it without reading it: `FAILED`
with `InternalServerError` when it was `IN_PROGRESS`, and `CANCELLED` when it
was `CANCELLING`. The log line names the store the operation started on.
Let the operations finish, or cancel them, before changing `store`.

On the filesystem store the layout beneath the root is
`{path}/{account id}/{S3Bucket}/...`. The
`S3Bucket` field of a request names a directory inside the caller's account
subtree, and the `S3KeyPrefix` fields name paths beneath that directory.
A key is a file path, so on a filesystem that folds letter case, such as a
default macOS volume, two keys that differ only in case (`b.json` and
`B.json`) are one file, where S3 keeps two objects.
Every path is canonicalized and must resolve inside the account subtree, and
symbolic links that escape it are rejected. At startup the server creates
`path` if it is missing, logs its canonical form, and creates
`{path}/{account id}` for every account. If `path` names an existing regular
file the server refuses to start with `Cannot resolve bulk store path
{path}: File exists (os error 17)`. `POST
/management/accounts` creates the new account's directory, and the first
claim of an operation creates it if it is missing. The caller creates the
bucket directories: an operation naming a bucket directory that does not
exist ends `FAILED` with `FailureCode` `S3NoSuchBucket`. Account deletion
leaves the directory and its files in place.

Whoever can write beneath `{path}/{account id}` can feed data into any
table that account starts a load on, so an account's subtree is as trusted
as the mechanism that populates it. The symlink defenses do not cover hard
links: a writer able to hard-link a file into its subtree on the same
filesystem gets that file's rows written into its table and echoed into its
report. Keep the root on its own filesystem or populate the subtrees
through a trusted transfer mechanism, and leave the kernel's
`fs.protected_hardlinks` setting at `1`.

The filesystem store writes report files without encryption.
`S3SseAlgorithm` and `S3SseKmsKeyId` are recorded and returned in the
description and have no effect on the files. The S3 store applies them to
every report object and the manifest.

Report files hold item values. The filesystem store creates report objects
and the manifest with mode 0600, and the directories it creates for them,
from the first `S3KeyPrefix` segment down, with mode 0700, owned by the
user the server runs as, so reading them takes that user or root. A
directory that already exists keeps its mode, and so does the bucket
directory, which the caller creates. Files that `ExportTableToPointInTime`
writes keep the modes the umask gives them.

#### S3 store

`store = "s3"` reads the input objects, and writes the reports and the
manifest, in the buckets the requests name, with the server's own AWS
credentials. No account directories exist on this store, and
`POST /management/accounts` creates none. The startup log names the store
it built, for example `Bulk store: s3 (region us-east-1, endpoint AWS S3,
virtual-hosted-style)`. A configured endpoint is named by its scheme, host,
and port, such as `endpoint https://objects.example.internal:9000`, in the
log line and in the dev-mode banner.

The store signs with the server's AWS credentials and takes its signing
region and endpoint from `[bulk.s3]`.
[AWS credentials for S3](#aws-credentials-for-s3) describes where the
credentials come from and the lines the server logs about them at startup,
which this store logs under the name `S3 bulk store`. Until the credentials
resolve, `StartBulkPutItems` answers `InternalServerError`; what a Start and
a running operation see when S3 refuses the credentials is described below.

The server's credentials need these permissions:

| Permission | Resource |
|------------|----------|
| `s3:ListBucket` | Each input bucket |
| `s3:GetObject` | The input objects, and the report keys in each output bucket for the check after a lost completion answer (see below) |
| `s3:PutObject` | The report and manifest keys in each output bucket. It covers the multipart upload calls as well as PutObject |
| `s3:AbortMultipartUpload` | The report and manifest keys in each output bucket |
| `kms:Decrypt` | The KMS keys of SSE-KMS input objects, and the key an output configuration names with `KMS` |
| `kms:GenerateDataKey` | The key an output configuration names with `KMS` |

S3 evaluates these for the server's principal, whoever the caller is. A
denial S3 returns names that principal, for example
`arn:aws:sts::{AWS account}:assumed-role/{server role}/{session}`, and its
text reaches the caller in `FailureMessage` with S3's request ids. A bucket
owner needs that ARN to write a bucket policy for the server, and every
caller who meets such a denial learns it.

S3 error codes about the server's own credentials, account, or clock are
answered as an internal error: `SignatureDoesNotMatch`,
`InvalidAccessKeyId`, `ExpiredToken`, `InvalidToken`,
`TokenRefreshRequired`, `RequestTimeTooSkewed`, `CredentialsNotSupported`,
`InvalidSecurity`, `MissingSecurityHeader`, `AccountProblem`, and
`NotSignedUp`. A Start that meets one answers `InternalServerError` and
creates no operation, and a running operation ends `FAILED` with
`InternalServerError`. The server logs an ERROR line with S3's code and
message, `S3 {call} failed: S3 refused the server's own credentials,
account or clock; the caller is answered InternalServerError`.
`AllAccessDisabled` reaches the caller as `S3AllAccessDisabled`. An S3 4xx
code the store does not map to a `FailureCode` is answered the same way,
with `InternalServerError` and `Internal server error` for the caller, and
S3's code and message appear only in the server's ERROR line,
`S3 {call} failed`.

Only two controls separate ExtendDB accounts on this store: ExtendDB
evaluates `s3:ListBucket`, `s3:GetObject`, and `s3:PutObject` against each
caller's ExtendDB policies (see the [Security Model](10-security-model.md)),
and the server's credentials reach only the buckets they are granted. The
store has no per-account namespace, and an `S3BucketOwner` names an AWS
account, which an ExtendDB account id is not. A caller whose policies allow
those actions on a bucket can load from it and write reports to it,
whatever ExtendDB account the caller is in, when the server's credentials
reach that bucket. A policy that grants the S3 actions on `*` keeps
accounts apart on the filesystem store, where each account's buckets are
directories in its own subtree, and on the S3 store reaches every bucket
the server's credentials reach. Grant each caller the S3 actions on its own
account's buckets only, for example by a bucket name prefix per account
such as `arn:aws:s3:::acct-111122223333-*`, and grant the server's
credentials the buckets the deployment serves and no others. Developer mode
evaluates no policy, so there every caller reaches every bucket the
server's credentials reach.

For an S3-compatible service, set `endpoint_url` to the service's URL, and
`force_path_style = true` for a service that does not serve buckets as host
names. Against a configured endpoint the store computes and checks
checksums only when an operation requires them, and its multipart uploads
declare no checksum algorithm, because several S3-compatible services refuse
the trailing checksums the SDK sends by default; it follows no region
redirect. A request naming another bucket owner carries
`x-amz-expected-bucket-owner` to every endpoint; whether a service other
than AWS S3 checks it, and whether its error codes and messages match AWS
S3's, depends on that service. A service that sends no `x-amz-id-2` header
leaves `null` in the extended request id of a `FailureMessage`.

An `http` endpoint sends requests, signed but not encrypted, in clear
text. The server accepts an `http` endpoint only when its host is one of
the loopback forms `127.x.y.z` (`127.0.0.0/8` in dotted-quad form), an
IPv6 address equal to `::1` (`[::1]`), or `localhost` (any case). Other
spellings of a loopback address (`127.1`, `localhost.`,
`[::ffff:127.0.0.1]`) are refused. Any other `http` endpoint refuses
startup, whatever `store` selects, unless `allow_insecure_endpoint = true`,
which accepts it and logs a warning at startup. The store's requests and
responses, which carry the input objects and the reports, then cross the
network unencrypted.

The store's endpoint comes from `endpoint_url` alone. With it unset, the
store sends its requests to AWS S3 for the region, and an endpoint named
by `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL`, a profile's `endpoint_url`,
or a profile's `services` section is not used. A server started from a
shell that sets `AWS_ENDPOINT_URL` to point DynamoDB clients at ExtendDB
still sends the store's requests to AWS S3.

A service that ignores `Range` and answers a GET with the whole object is
read only when the object fits in the first range, 8 MiB. For a larger
object the operation ends `FAILED` with `InternalServerError`, and the
server logs `S3 read failed`.

On AWS S3 a bucket outside `s3.region` answers the first request with a
redirect naming its region (a 301 or 307, or a 400
`AuthorizationHeaderMalformed`, carrying `x-amz-bucket-region`). The store
sends the request once more to that region and remembers the region for the
bucket, for up to 1,024 buckets, after which it starts over. Input and
output buckets can be in different regions from each other and from the
server.

Each attempt of an S3 request has a connect timeout of 3.1 seconds and
waits up to 60 seconds for the response's status and headers. A response
body that stops arriving is ended by the AWS SDK's stalled-stream
protection once it has made no progress for 5 seconds. The SDK makes up to
three attempts. A call that still fails with a connection failure, a
timeout, HTTP 429, 500, 502, 503, or 504, or the code `SlowDown`,
`RequestTimeout`, `InternalError`, or `ServiceUnavailable` is sent again by
the store after 1 second, the wait doubling up to 30 seconds, until 120
seconds have passed since the call began. A ranged GET whose body is cut
off is requested again for the same range with the same `If-Match`, and
those requests count toward the call's 120 seconds. Each retry logs a WARN
line with its wait. A retry that starts before the 120 seconds have passed
runs all three attempts, so a call that gets no answer at all ends after
about three minutes. The calls an operation's first claim makes before it
reads a row (the input bucket check, each page of the listing, and the
encryption check of an SSE-KMS output) run under the same 120 seconds. When
a running operation's call still fails after 120 seconds, the operation
stays `IN_PROGRESS` and the next claim resumes it from its last checkpoint,
or lists the input again when no listing was recorded, under the limit of
ten resumes without progress described under
`bulk_operation_lease_seconds` on the
[Configuration](../configuration.md#limits) page. The server logs an ERROR line naming the
call and the bucket. Other 4xx answers are not sent again.

While an input object's open or read waits on S3, the runner checkpoints
every third of `bulk_operation_lease_seconds` (20 seconds by default), so
the operation keeps its lease through the wait and a cancel takes effect
within that time. When such a checkpoint ends the read (a cancel, a lost
lease, the table deleted or the caller's permission removed), the GET in
flight is dropped and its retries are not sent. The check at the first
report record, the report writes and the manifest write renew the lease the
same way while they wait on S3. A cancel or a deleted table seen during the
check at the first report record ends the check within a third of the
lease. The report and manifest writes run after the operation has read its
input, so their renewals act only on a lost lease: a cancel that arrives
during them is recorded when the operation ends, and every report and the
manifest are still written.

When the answer to a `CompleteMultipartUpload` that S3 carried out is lost,
the request is sent again and S3 answers `NoSuchUpload`. The store then
looks for the report object with a `HeadObject` and, when an object of the
size the upload sent is in place, logs a WARN line and goes on. An object
of another size at the key is not taken as the report, and the operation
ends `FAILED` with `S3NoSuchUpload`. The server's credentials need
`s3:GetObject` on the report keys for that check; without it the
operation ends `FAILED` with `S3NoSuchUpload`. A `HeadObject` that still
fails with a retryable error after 120 seconds leaves the operation to
resume, as other calls do.

A report object is a multipart upload until the reports are written at the
end of the operation, and the check at the first report record starts an
upload and aborts it. A server that stops between that check's start and
its abort leaves one empty upload, and one that stops while it writes the
reports leaves up to one upload per report object, holding the parts sent
so far, up to 200 MiB each. An abort that fails (logged as a warning) also
leaves its upload. S3 keeps the parts of an incomplete multipart upload, and
charges for their storage, until it is aborted. Give every output bucket a
lifecycle rule that aborts incomplete multipart uploads:

```json
{
  "Rules": [
    {
      "ID": "abort-incomplete-multipart-uploads",
      "Status": "Enabled",
      "Filter": { "Prefix": "" },
      "AbortIncompleteMultipartUpload": { "DaysAfterInitiation": 7 }
    }
  ]
}
```

```bash
aws s3api put-bucket-lifecycle-configuration --bucket {output bucket} \
  --lifecycle-configuration file://lifecycle.json
```

The runner that holds an operation's lease writes its reports and its
manifest, and it keeps the lease while each write waits. A runner that
stops, for example a paused process, can outlast its lease during a write
and then complete a report object and write the manifest after the process
that claimed the operation next has written them and ended the operation.
Both render the same checkpointed records, so the content is the same, but
the objects' `LastModified` changes after the operation is terminal, a
versioned bucket keeps a second version of each key written twice, and the
bucket's event notifications fire twice.

#### Reclaiming bulk report files

On the filesystem store an operation that names an output bucket writes its
error report beneath the caller's subtree:

```
{path}/{account}/{S3Bucket}/{S3KeyPrefix}/AWSDynamoDB/BulkOperation/{account}:{operation id}-0/output/errors/output-00000.json.gz
{path}/{account}/{S3Bucket}/{S3KeyPrefix}/AWSDynamoDB/BulkOperation/{account}:{operation id}-0/output/condition-check-failures/output-00000.json.gz
{path}/{account}/{S3Bucket}/{S3KeyPrefix}/AWSDynamoDB/BulkOperation/{account}:{operation id}/manifest-files.json
```

A report whose compressed output passes 200 MiB continues in `output-00001.json.gz`
and so on within the same directory, so one operation can leave several objects
per kind.

The retention worker purges the operation record and its ledger rows after
`bulk_operation_retention_days`. It does not remove these files. The files
stay under the account subtree with no record the server tracks, so disk use
grows with the number of operations that produced a report. There is no
per-account or aggregate bound on the total.

Reclaim the files with a find by age under the store root. On the filesystem
store each report lives in a directory named `{account}:{operation id}-0`,
and its modification time is when the report was written:

```bash
find "{path}" -type d -path '*/AWSDynamoDB/BulkOperation/*-0' -mtime +45 -print
```

Inspect the list, then remove the directories it names once the operations
are past use. A customer can still read a report through `DescribeBulkOperation`
output paths after the operation record is purged, so set the age well beyond
`bulk_operation_retention_days` and beyond how long a customer keeps reading a
finished operation's report.

On the S3 store the reports and the manifest stay in the output bucket under
`{S3KeyPrefix}/AWSDynamoDB/BulkOperation/`, and the retention worker does not
remove them either. Reclaim them with an S3 lifecycle rule whose `Expiration`
applies to that prefix, with the age chosen on the same grounds.

### Runtime Settings

Managed via `extenddb settings set`. Changes take effect within 30 seconds without restart. A running server logs, under no audit target, when it applies a new `log_level`, `sqlx_log_level` or `throttling_enabled` value.

| Setting | Default | Description |
|---------|---------|-------------|
| `log_level` | `info` | Log level: trace, debug, info, warn, error |
| `sqlx_log_level` | `warn` | Log level for sqlx query traces, independent of `log_level`: trace, debug, info, warn, error |
| `control_plane_delay_seconds` | `0.25` | Delay for table status transitions, in seconds (0 = instant). PostgreSQL and SQLite write 0.25 into the catalog when it is created; MongoDB and Cassandra use 0.25 when the setting is absent. On PostgreSQL and SQLite a value below 1 makes DeleteTable remove the table in the request; on PostgreSQL, if a session holds a lock on the table's data (a reader, an open write transaction, an index build), DeleteTable returns `DELETING` instead (after at most about a second), the drop finishes in the background within about a second of that session's release, and a CreateTable of the same name is refused until then. |
| `allow_credential_import` | `false` | Whether `import-access-key` is allowed. Only `true` enables it |
| `index_propagation_delay_ms` | `10` | Delay before an asynchronous GSI update is applied (0 = synchronous). The pre-rename key `gsi_propagation_delay_ms` is still accepted and writes to the same row |
| `throttling_enabled` | `false` | Enforce provisioned throughput limits with a token bucket per table and partition |
| `search_inequality_filters` | every account | The accounts whose `SearchVectors` requests accept the extended `SearchConditionExpression` grammar, which DynamoDB accepts on the accounts and regions measured (us-east-1, eu-north-1, ap-southeast-2): `all`, `off`, or a comma-separated list of 12-digit account IDs. An absent or empty value is every account. A malformed value in the catalog, which the CLI and the management API refuse to write, is no account. With `off`, or for an account the list does not name, a search condition is an AND of equalities. A server reads the setting only for a search whose answer depends on the grammar, and at most once a second, so a change applies within about a second without a restart. When a read fails or does not end within two seconds, the server uses the value of its last read that answered; before any read has answered, such a search answers `ServiceUnavailable` (HTTP 503). The [upgrade manual](07-upgrade-manual.md) says which searches read it |
| `vector_backfill_batch_delay_ms` | `0` | **Test-oriented.** Milliseconds to pause between batches while a vector index backfills. Zero in production. A test sets it so a write is guaranteed to land while the index is still building. The pause is outside the batch transaction, so writes are still accepted throughout, but it does extend the per-table propagation hold: no index on that table advances while the build runs, GSIs included, and the accepted range goes up to 60 s per batch. |
| `vector_allocation_phase_delay_ms` | `0` | **Test-oriented.** Milliseconds to hold a new vector index in the resource-allocation phase (`CREATING` with `Backfilling: false`) before the scan starts. Zero in production. Without it the phase lasts only from the `UpdateTable` transaction, which inserts the row as `CREATING` with `Backfilling: false`, until the detached build task flips the flag, which is a window no client can time reliably rather than one that cannot exist. |

```bash
# View all settings
./target/release/extenddb settings --config extenddb.toml list

# View one setting
./target/release/extenddb settings --config extenddb.toml get log_level

# Change a setting
./target/release/extenddb settings --config extenddb.toml set log_level debug
```

`list` and `get` mask secret values (`encryption_key`, `encryption_key_ring`, and any key whose name
contains `connection_string`, `password`, `secret` or `token`) as `••••••••`,
the same mask the management API and the console print. To print the stored
value of a secret setting, pass `--show-secret` to `get`:

```bash
./target/release/extenddb settings --config extenddb.toml get --show-secret encryption_key
```

The value is written to standard output in full, so keep it out of shell
history, CI logs and pasted transcripts. `set` refuses `encryption_key` and
`encryption_key_ring`; the [Encryption Key](#encryption-key) commands are the
one way to change them.

#### sqlx log separation

sqlx query traces are suppressed by default (level `warn`) so they don't flood the main log stream. The sqlx log level is independently configurable via the `sqlx_log_level` runtime setting:

```bash
# Enable sqlx debug logging for query troubleshooting
./target/release/extenddb settings --config extenddb.toml set sqlx_log_level debug

# Restore default (suppress most sqlx output)
./target/release/extenddb settings --config extenddb.toml set sqlx_log_level warn
```

When sqlx logging is enabled, messages appear in the `extenddb` syslog with `sqlx::query` as the target. Filter them:

```bash
# Exclude sqlx messages
journalctl -t extenddb | grep -v sqlx

# Show only sqlx messages
journalctl -t extenddb | grep sqlx
```

#### Control plane delay

By default, control plane operations (CreateTable, DeleteTable) emulate the service's asynchronous behavior: tables transition through CREATING to ACTIVE and DELETING to removed states over a configurable delay (default: 0.25 seconds). Adjust with:

```bash
# Set to 0 for instant transitions (useful for fast test cycles)
./target/release/extenddb settings --config extenddb.toml set \
    control_plane_delay_seconds 0

# Set to 10 seconds for more realistic behavior
./target/release/extenddb settings --config extenddb.toml set \
    control_plane_delay_seconds 10
```

#### Warm throughput

`WarmThroughput` on `CreateTable`, `UpdateTable` and `GlobalSecondaryIndexUpdates` is stored and reported on `DescribeTable` with the shape, defaults (12000 read and 4000 write units on an on-demand table, the provisioned units on a provisioned one) and validation of Amazon DynamoDB, and `Status` reads `UPDATING` for the control plane delay after a change, then `ACTIVE`. Nothing acts on the values: there is no pre-warming and no scaling at the database level, and they have no effect on throughput, throttling or storage.

#### GSI propagation delay

On PostgreSQL, SQLite and Cassandra, GSI updates are applied asynchronously after a configurable delay, simulating the DynamoDB service's eventually consistent GSI behavior. The system-wide default is 10 ms, and each GSI can override it with a per-index `propagation_delay_ms` stored in the catalog. MongoDB maintains GSIs in the write itself and reads no delay.

```bash
# Set system-wide default to 0 for synchronous GSI updates (fast tests)
./target/release/extenddb settings --config extenddb.toml set \
    index_propagation_delay_ms 0

# Set to 50ms for more realistic eventual consistency
./target/release/extenddb settings --config extenddb.toml set \
    index_propagation_delay_ms 50
```

#### Throttling

ExtendDB enforces provisioned throughput limits using a token bucket per table and partition, matching DynamoDB's burst and refill behavior. Throttling is disabled by default. The `throttling_enabled` key in the `[server]` section of `extenddb.toml` sets the value the server starts with; once the runtime setting has been written it takes precedence.

```bash
# Enable throttling (production-like behavior)
./target/release/extenddb settings --config extenddb.toml set \
    throttling_enabled true

# Disable throttling (useful for bulk loading)
./target/release/extenddb settings --config extenddb.toml set \
    throttling_enabled false
```

#### TTL deletion

Expired items are removed by a TTL sweeper that runs every 60 seconds. Each sweep finds expired items through the table's TTL index and deletes up to 100 per table on PostgreSQL, MongoDB and SQLite (1,000 on Cassandra), so a table with a small backlog is cleared within about a minute of expiry and a larger backlog drains at that rate per table per minute. The interval is fixed: there is no `ttl_deletion_target_seconds` runtime setting, and `extenddb settings set` rejects that key.

## IAM Management

The management API is available at `/management/*` on the running ExtendDB server. The `extenddb manage` CLI subcommand is a thin client that calls these endpoints.

Admin commands require admin credentials (the username and password printed during `extenddb init`). IAM user self-service commands accept `account_id/user_name` as the `--user` value.

**Note:** The `--password` flag is visible in process listings (`ps aux`) and shell history. For sensitive environments, leave out `--password` and set the `EXTENDDB_PASSWORD` environment variable instead, with `read -rs EXTENDDB_PASSWORD && export EXTENDDB_PASSWORD`, which keeps the password out of shell history. `extenddb manage` reads the password from `EXTENDDB_PASSWORD`, and it prints a warning on stderr when it gets `--password`. An empty `EXTENDDB_PASSWORD` counts as unset: with no `--password`, the command stops with "No password provided" and sends nothing. `--admin-password`, `--new-password`, `--user-password` and `--secret-access-key` have no environment variable.

### Using a custom endpoint

By default, `extenddb manage` reads the server address from `extenddb.toml` (`--config` selects another file). To target a different server:

```bash
./target/release/extenddb manage --user admin --password <pw> \
    --endpoint 127.0.0.1:9000 list-admins
```

### Command index

Every `extenddb manage` subcommand, grouped as in the sections below.

| Command | Purpose |
|---------|---------|
| `manage create-admin` | Create a new admin user |
| `manage list-admins` | List admin users |
| `manage delete-admin` | Delete an admin user |
| `manage change-admin-password` | Change an admin user's password |
| `manage create-account` | Create a new account |
| `manage list-accounts` | List accounts |
| `manage delete-account` | Delete an account |
| `manage create-user` | Create an IAM user |
| `manage list-users` | List IAM users in an account |
| `manage delete-user` | Delete an IAM user |
| `manage change-user-password` | Change an IAM user's password (self-service or admin) |
| `manage create-access-key` | Create an access key (self-service or admin) |
| `manage list-access-keys` | List access keys (self-service or admin) |
| `manage delete-access-key` | Delete an access key (self-service or admin) |
| `manage import-access-key` | Import an existing access key |
| `manage create-group` | Create an IAM group |
| `manage list-groups` | List IAM groups in an account |
| `manage delete-group` | Delete an IAM group |
| `manage add-group-member` | Add a user to a group |
| `manage remove-group-member` | Remove a user from a group |
| `manage create-role` | Create an IAM role |
| `manage list-roles` | List IAM roles in an account |
| `manage delete-role` | Delete an IAM role |
| `manage assume-role` | Assume an IAM role and get temporary credentials |
| `manage put-user-policy` | Put a user policy (creates or replaces) |
| `manage list-user-policies` | List user policies |
| `manage delete-user-policy` | Delete a user policy |
| `manage put-group-policy` | Put a group policy (creates or replaces) |
| `manage list-group-policies` | List group policies |
| `manage delete-group-policy` | Delete a group policy |
| `manage put-role-policy` | Put a role policy (creates or replaces) |
| `manage list-role-policies` | List role policies |
| `manage delete-role-policy` | Delete a role policy |
| `manage set-user-boundary` | Set a user permissions boundary |
| `manage get-user-boundary` | Get a user permissions boundary |
| `manage delete-user-boundary` | Delete a user permissions boundary |
| `manage set-role-boundary` | Set a role permissions boundary |
| `manage get-role-boundary` | Get a role permissions boundary |
| `manage delete-role-boundary` | Delete a role permissions boundary |
| `manage tag-user` | Tag an IAM user |
| `manage untag-user` | Untag an IAM user |
| `manage list-user-tags` | List tags for an IAM user |
| `manage tag-role` | Tag an IAM role |
| `manage untag-role` | Untag an IAM role |
| `manage list-role-tags` | List tags for an IAM role |
| `manage cache` | Cache management (admin-only break-glass invalidation) |

### Admin Users

Admin users authenticate to the management API and web console. They have full access to all management operations.

```bash
# List admins
./target/release/extenddb manage --user admin --password <pw> list-admins

# Create admin
./target/release/extenddb manage --user admin --password <pw> \
    create-admin --admin-name ops --admin-password secret123

# Change password
./target/release/extenddb manage --user admin --password <pw> \
    change-admin-password --admin-name admin --new-password newpw

# Delete admin
./target/release/extenddb manage --user admin --password <pw> \
    delete-admin --admin-name ops
```

### Accounts

Account IDs must be 12-digit numeric strings (matching AWS format). If `--account-id` is omitted on `create-account`, a random ID is auto-generated and printed.

```bash
# Create (auto-generated account ID)
./target/release/extenddb manage --user admin --password <pw> \
    create-account --account-name dev-team

# Create (explicit account ID)
./target/release/extenddb manage --user admin --password <pw> \
    create-account --account-id 123456789012 --account-name dev-team

# List
./target/release/extenddb manage --user admin --password <pw> list-accounts

# Delete (must have no tables)
./target/release/extenddb manage --user admin --password <pw> \
    delete-account --account-id 123456789012
```

Deleting an account also deletes its users, groups and roles with everything they hold, so their access keys and sessions stop working and its users cannot log in. An account created later with the same ID starts empty.

### IAM Users

```bash
# Create (with optional console password)
./target/release/extenddb manage --user admin --password <pw> \
    create-user --account-id 123456789012 \
    --user-name alice --user-password secret

# List
./target/release/extenddb manage --user admin --password <pw> \
    list-users --account-id 123456789012

# Delete (also removes its keys, memberships, tags, policies and boundary)
./target/release/extenddb manage --user admin --password <pw> \
    delete-user --account-id 123456789012 --user-name alice

# Change password (self-service or admin)
./target/release/extenddb manage --user 123456789012/alice --password secret \
    change-user-password --account-id 123456789012 \
    --user-name alice --new-password newsecret
```

Deleting a user also removes its access keys, group memberships, tags, inline policies, permissions boundary and failed login attempts. A user created later with the same name starts with only the default `SelfServicePolicy`, and is not refused for the failed logins of the deleted one.

If `--user-password` is provided, the user can authenticate to the management API for self-service operations. A default self-service policy is automatically attached, allowing the user to create and delete their own access keys and change their own password.

### Access Keys

IAM users create their own access keys by authenticating with `account_id/user_name:password`. When authenticating as an IAM user, `--account-id` and `--user-name` are inferred automatically. The secret key is shown once and cannot be retrieved later.

```bash
# Create (self-service: account_id and user_name inferred from --user)
./target/release/extenddb manage --user 123456789012/alice --password secret \
    create-access-key

# Create (admin, on behalf of any user)
./target/release/extenddb manage --user admin --password <pw> \
    create-access-key --account-id 123456789012 --user-name alice

# List
./target/release/extenddb manage --user 123456789012/alice --password secret \
    list-access-keys --account-id 123456789012 --user-name alice

# Delete
./target/release/extenddb manage --user 123456789012/alice --password secret \
    delete-access-key --account-id 123456789012 \
    --user-name alice --access-key-id AKIAEXTENDDB...

# Import existing credentials (refused unless allow_credential_import is true)
./target/release/extenddb settings --config extenddb.toml set \
    allow_credential_import true
./target/release/extenddb manage --user admin --password <pw> \
    import-access-key --account-id 123456789012 --user-name alice \
    --access-key-id AKIAIOSFODNN7EXAMPLE \
    --secret-access-key wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY --yes
```

Generated access keys carry ExtendDB-specific prefixes that distinguish them from AWS credentials:
- Long-lived keys: `AKIAEXTENDDB` + 8 random chars (20 total)
- Temporary credentials (AssumeRole): `ASIAEXTENDDB` + 8 random chars (20 total)
- Secret keys: `extenddb` + 32 random chars (40 total)

`import-access-key` imports AWS credentials (or any AKIA* key) into ExtendDB. This enables the "change only the endpoint URL" workflow: the same credentials work against ExtendDB and the DynamoDB service. Both `--secret-access-key` and `--yes` are required. `--secret-access-key` and `--password` are visible in `ps` output and shell history; for sensitive environments, set the password with `read -rs EXTENDDB_PASSWORD && export EXTENDDB_PASSWORD` and leave out `--password`. `--secret-access-key` has no environment variable. Credential import is gated by the `allow_credential_import` runtime setting (default: `false`; see [Runtime Settings](#runtime-settings)): enable it before the first import, as above, and set it back to `false` to refuse further imports. Keys already imported keep working. Credential import is not audit-logged (see [Audit Logging](#audit-logging)).

### Groups

```bash
# Create
./target/release/extenddb manage --user admin --password <pw> \
    create-group --account-id 123456789012 --group-name developers

# Add member
./target/release/extenddb manage --user admin --password <pw> \
    add-group-member --account-id 123456789012 \
    --group-name developers --user-name alice

# Remove member
./target/release/extenddb manage --user admin --password <pw> \
    remove-group-member --account-id 123456789012 \
    --group-name developers --user-name alice

# List
./target/release/extenddb manage --user admin --password <pw> \
    list-groups --account-id 123456789012

# Delete (also removes its policies and memberships)
./target/release/extenddb manage --user admin --password <pw> \
    delete-group --account-id 123456789012 --group-name developers
```

A group created later with the same name starts with no policies and no members.

### Roles

```bash
# Create with trust policy
./target/release/extenddb manage --user admin --password <pw> \
    create-role --account-id 123456789012 --role-name data-reader \
    --trust-policy '{
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Principal": {
          "AWS": "arn:aws:iam::123456789012:user/alice"
        },
        "Action": ["sts:AssumeRole", "sts:TagSession"]
      }]
    }'

# List
./target/release/extenddb manage --user admin --password <pw> \
    list-roles --account-id 123456789012

# Assume role (generates temporary ASIA* credentials)
./target/release/extenddb manage --user admin --password <pw> \
    assume-role --account-id 123456789012 --role-name data-reader \
    --caller-arn arn:aws:iam::123456789012:user/alice \
    --session-name test-session

# Assume role with optional session tags, session policy and duration
# (--duration-seconds defaults to 3600)
./target/release/extenddb manage --user admin --password <pw> \
    assume-role --account-id 123456789012 --role-name data-reader \
    --caller-arn arn:aws:iam::123456789012:user/alice \
    --session-name test-session \
    --session-tags '{"Project":"Alpha"}' \
    --session-policy '{
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Action": "dynamodb:GetItem",
        "Resource": "*"
      }]
    }' \
    --duration-seconds 1800

# Delete (also removes its policies, boundary, tags and sessions)
./target/release/extenddb manage --user admin --password <pw> \
    delete-role --account-id 123456789012 --role-name data-reader
```

The trust policy must allow the caller ARN for `assume-role` to succeed.

Deleting a role also removes its inline policies, permissions boundary, tags and sessions: credentials issued by `assume-role` stop working. A role created later with the same name starts with none of them.

#### What a trust-policy Deny matches

A role's trust policy decides who may assume the role. It is evaluated in IAM
order: a matching explicit `Deny` blocks assumption before any `Allow` is
considered, and with no matching `Allow` assumption is implicitly denied. The
decision is made for each STS action the call exercises: `sts:AssumeRole`
always, and `sts:TagSession` as well when the call passes session tags. Passing
session tags to a role whose trust policy does not allow `sts:TagSession` is
denied with 403 `Caller is not authorized to assume this role`. ExtendDB does
not implement source identity, so `sts:SetSourceIdentity` is never part of the
decision.

A statement matches when its `Principal` matches the caller, its `Action` (or
`NotAction`) covers the action, and all `Condition` blocks pass. `Effect` is
compared case-insensitively (`"deny"` works). A `Principal` matches on an exact
ARN, a list of ARNs, `{"AWS": "*"}`, a bare account id, or an account root ARN
(`arn:aws:iam::<account>:root`); the last two match every caller in that
account, for both `Allow` and `Deny`.

Principal ARNs are matched case-sensitively: a `Deny` naming `user/Alice` does
not block a caller asserted as `user/alice`. Assume authorizes on the trust
policy alone. The endpoint is admin-only and the admin asserts the caller ARN;
unlike IAM, ExtendDB does not also evaluate the caller's identity policy for
`sts:AssumeRole`, so a role that trusts an account root grants assumption to an
in-account caller on the strength of the trust policy by itself.

What a trust-policy `Deny` does not do:

- A statement whose `Condition` uses an operator ExtendDB does not implement
  fails closed: a `Deny` blocks assumption and an `Allow` grants nothing, rather
  than the operator being ignored. ExtendDB resolves every global key STS
  populates for an `AssumeRole` call, so no documented key fails closed:
  `aws:PrincipalTag/<key>` (tag key matched case-insensitively), `sts:ExternalId`,
  `aws:PrincipalArn`, `aws:PrincipalAccount`, `aws:ResourceAccount`,
  `aws:RequestTag/<key>`, `aws:TagKeys` (from the passed session tags),
  `aws:SecureTransport`, `aws:RequestedRegion`, `aws:CurrentTime`, `aws:EpochTime`,
  `aws:PrincipalType`, `aws:username` (for a user caller), `aws:userid`
  (`AIDA...` for a user, `<role-id>:<session-name>` for a role session),
  `aws:SourceIp` (the `AssumeRole` connection peer address), `aws:UserAgent` (the
  `User-Agent` header), `aws:ViaAWSService` and `aws:PrincipalIsAWSService`. The
  organization keys (`aws:PrincipalOrgID`, `aws:PrincipalOrgPaths`) and every
  other `aws:` global key the service does not populate for a direct caller (the
  VPC, federation, MFA and source-service keys) are absent, as on a standalone
  AWS account, and keep absent-key semantics. `IpAddress` and `NotIpAddress` are
  evaluated as IPv4 and IPv6 CIDR membership; `BinaryEquals` is accepted at role
  creation (IAM accepts it) but is not evaluated, so a statement using it fails
  closed. See the classified key list below.
- `NotPrincipal` is not allowed in a trust policy and is rejected when the role
  is created.
- A `Resource` field is not allowed in a trust policy and is rejected at create.
- An `Action` outside the STS trust set (`sts:AssumeRole`, `sts:TagSession`,
  `sts:SetSourceIdentity`), including `sts:*`, is rejected at create.
- A bare `"*"` principal string, or a wildcard inside a principal ARN
  (`user/dev-*`), is rejected at create. A principal naming a user or role that
  does not exist is accepted; the statement simply matches no caller (an `Allow`
  on it grants nothing, a `Deny` on it blocks no one).

### Policies

Inline policies can be attached to users, groups, and roles. The user, group
or role must exist: a policy or permissions boundary put on a name with no
principal is refused with HTTP 404 (`IAM user not found`, `IAM group not found`
or `IAM role not found`), as IAM answers `NoSuchEntity`.

```bash
# User policy
./target/release/extenddb manage --user admin --password <pw> \
    put-user-policy --account-id 123456789012 \
    --user-name alice \
    --policy-name ReadOnly \
    --policy-document '{
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Action": "dynamodb:GetItem",
        "Resource": "*"
      }]
    }'

# Group policy
./target/release/extenddb manage --user admin --password <pw> \
    put-group-policy --account-id 123456789012 \
    --group-name developers \
    --policy-name FullAccess \
    --policy-document '{
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Action": "dynamodb:*",
        "Resource": "*"
      }]
    }'

# Role policy
./target/release/extenddb manage --user admin --password <pw> \
    put-role-policy --account-id 123456789012 \
    --role-name data-reader \
    --policy-name ReadOnly \
    --policy-document '{
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Action": "dynamodb:GetItem",
        "Resource": "*"
      }]
    }'

# List policies
./target/release/extenddb manage --user admin --password <pw> \
    list-user-policies --account-id 123456789012 --user-name alice
./target/release/extenddb manage --user admin --password <pw> \
    list-group-policies --account-id 123456789012 --group-name developers
./target/release/extenddb manage --user admin --password <pw> \
    list-role-policies --account-id 123456789012 --role-name data-reader

# Delete policies
./target/release/extenddb manage --user admin --password <pw> \
    delete-user-policy --account-id 123456789012 \
    --user-name alice --policy-name ReadOnly
./target/release/extenddb manage --user admin --password <pw> \
    delete-group-policy --account-id 123456789012 \
    --group-name developers --policy-name FullAccess
./target/release/extenddb manage --user admin --password <pw> \
    delete-role-policy --account-id 123456789012 \
    --role-name data-reader --policy-name ReadOnly
```

The policy document must be valid JSON with `Version` and `Statement` fields. `put-*-policy` creates or replaces the named policy.

#### Condition keys in identity policies

Identity-policy conditions on DynamoDB requests follow the same rule as trust
policies. A condition key the request resolves is evaluated normally. A key that
is absent follows IAM absent-key semantics, including that a negated operator
(`StringNotEquals`, `StringNotLike`, `ArnNotEquals`, `NotIpAddress`) on an
absent single-valued key matches, so a `Deny` gated on one applies when the
caller omits the key. ExtendDB resolves `aws:PrincipalArn`, `aws:PrincipalAccount`,
`aws:ResourceAccount`, `aws:PrincipalType`, `aws:username` (for a user caller),
`aws:userid`, `aws:SourceIp`, `aws:UserAgent`, `aws:SecureTransport`,
`aws:RequestedRegion`, `aws:CurrentTime`, `aws:EpochTime`, `aws:ViaAWSService`,
`aws:PrincipalIsAWSService`, `aws:PrincipalTag/<key>` and `aws:ResourceTag/<key>`
(tag keys matched case-insensitively) on a
data-plane request. On the operations that carry a tag set it also resolves
`aws:RequestTag/<key>` and `aws:TagKeys`: `TagResource` and `CreateTable` populate
both from `Tags`, `UntagResource` populates `aws:TagKeys` from `TagKeys`, and
every other operation leaves both absent. Every other `aws:` global key is
absent, which is what the service does for a key it does not populate for this
caller and for an unknown key.

#### Global condition key resolution

The complete list of AWS global condition keys, classified by how ExtendDB
resolves each for its callers (a signed IAM-user or assumed-role DynamoDB
request, or an `AssumeRole` call). ExtendDB behaves as a standalone AWS account
reached directly over its endpoint.

Resolved (evaluated against the request value):

- `aws:PrincipalArn`, `aws:PrincipalAccount`, `aws:PrincipalType`,
  `aws:username` (user caller only), `aws:userid`.
- `aws:ResourceAccount`.
- `aws:SourceIp` (connection peer address; `IpAddress` and `NotIpAddress` do
  IPv4 and IPv6 CIDR membership). This is the address of the TCP connection the
  request arrived on. Behind a reverse proxy or load balancer that is the
  proxy's address for every caller, and ExtendDB does not read `X-Forwarded-For`
  (the header is caller-supplied and spoofable), so an `aws:SourceIp` condition
  is meaningful only when clients connect to ExtendDB directly.
- `aws:UserAgent` (`User-Agent` header).
- `aws:SecureTransport`, `aws:RequestedRegion`, `aws:CurrentTime`,
  `aws:EpochTime`.
- `aws:ViaAWSService` and `aws:PrincipalIsAWSService` (both false for a direct
  caller).
- `aws:PrincipalTag/<key>`, `aws:ResourceTag/<key>`,
  `sts:ExternalId` (trust path).
- `aws:RequestTag/<key>` and `aws:TagKeys`: from the session tags on the trust
  path, and from the request's tags on a DynamoDB request that carries a tag set
  (`TagResource` and `CreateTable` populate both keys, `UntagResource` populates
  `aws:TagKeys`). Absent on every other operation.
- Role-session only (absent for an IAM user, matching the service):
  `aws:TokenIssueTime` (the session issue time) and
  `aws:MultiFactorAuthPresent` (`false` for a session assumed without MFA).

Absent (keep IAM absent-key semantics, as the service leaves them unset for
this caller):

- Organization keys: `aws:PrincipalOrgID`, `aws:PrincipalOrgPaths`,
  `aws:ResourceOrgID`, `aws:ResourceOrgPaths`, `aws:SourceOrgID`,
  `aws:SourceOrgPaths` (a standalone account has no organization). An ExtendDB
  account belongs to no organization, so a condition on an organization key
  behaves as it does for a standalone AWS account: the key is absent, a `Deny`
  that tests `aws:PrincipalOrgID` with a positive operator does not match (and
  so does not block), and a negated operator on it matches. Do not carry an
  organization-scoped `Deny` over from AWS expecting it to block on ExtendDB.
- Role-session and federation keys ExtendDB does not model:
  `aws:MultiFactorAuthAge`, `aws:FederatedProvider`,
  `aws:SourceIdentity`, `aws:AssumedRoot`, `aws:SignInSessionArn`.
  (`aws:TokenIssueTime` and `aws:MultiFactorAuthPresent` are resolved for a
  role session; see the resolved list above.)
- Network keys for VPC endpoints: `aws:SourceVpc`, `aws:SourceVpcArn`,
  `aws:SourceVpce`, `aws:VpcSourceIp`, `aws:VpceAccount`, `aws:VpceOrgID`,
  `aws:VpceOrgPaths`, `aws:Ec2InstanceSourceVpc`,
  `aws:Ec2InstanceSourcePrivateIPv4`.
- Service-principal and cross-service keys: `aws:PrincipalServiceName`,
  `aws:PrincipalServiceNamesList`, `aws:SourceAccount`, `aws:SourceArn`,
  `aws:CalledVia`, `aws:CalledViaFirst`, `aws:CalledViaLast`, `aws:referer`,
  and the service-prefixed keys (`ec2:`, `glue:`, `codebuild:`, `lambda:`,
  `ssm:`, `identitystore:`).
- Any `aws:` key AWS defines that is not in the resolved set, and any unknown
  `aws:` key, which the service also treats as absent.

Fail closed (a statement using one does not evaluate): none. The resolved and
absent sets cover every documented global key for ExtendDB's callers. The
evaluator keeps an explicit, currently empty, fail-closed list so a future
global key the service begins populating before ExtendDB resolves it can be
added rather than silently granting through a negated operator. An operator the
evaluator does not implement (for example `BinaryEquals`) still fails closed.

`aws:TokenIssueTime` is populated by the service for a role session and absent
for an IAM user. ExtendDB resolves it for a role session from the session issue
time and leaves it absent for an IAM user, matching the service. A policy that
gates on its presence or compares it with a `Date` operator behaves as it does
on AWS for a role session. This resolution is on the DynamoDB request path; in a
trust policy evaluated during `AssumeRole` the key is absent, as it is on the
service for an `AssumeRole` caller using long-term credentials.

`aws:MultiFactorAuthPresent` is populated by the service for a role session
(`false` for a session assumed without MFA) and absent for an IAM user with
long-term keys. ExtendDB resolves it to `false` for a role session and leaves it
absent for an IAM user, so the common deny-without-MFA guard
(`Deny if Bool aws:MultiFactorAuthPresent=false`) applies to a role session and
is inert for an IAM user, matching the service. `aws:MultiFactorAuthAge` stays
absent, as the service leaves it unset for a non-MFA session. Like
`aws:TokenIssueTime`, `aws:MultiFactorAuthPresent` is resolved on the DynamoDB
request path only; in a trust policy it is absent, as on the service for an
`AssumeRole` caller using long-term credentials.

### Resource-level authorization

Every operation is authorized against the specific resource ARN, matching
DynamoDB. The `Resource` element of a policy is matched field by field, and a
`*` or `?` in the resource part of the ARN spans the `:` and `/` inside it.

| Operation | Resource ARN authorized |
|-----------|-------------------------|
| Item and table operations (GetItem, PutItem, Query and Scan on the base table, CreateTable, UpdateTable, DescribeTable, and so on) | `table/<name>` |
| Query and Scan with an `IndexName` | `table/<name>/index/<index>` |
| SearchVectors | `table/<name>/index/<index>` (the vector index searched) |
| TagResource, UntagResource, ListTagsOfResource | the `ResourceArn` (a table or stream ARN) |
| DescribeStream, GetShardIterator | the `StreamArn` |
| GetRecords | the stream the shard iterator reads |
| ListStreams | `table/<name>/stream/*` when a table is named, else `table/*/stream/*` |
| DescribeBackup, DeleteBackup | the `BackupArn` |
| CreateBackup, DescribeContinuousBackups, UpdateContinuousBackups | `table/<name>` |
| ExportTableToPointInTime | the source `table/<name>` |
| ImportTable | the new `table/<name>` |
| RestoreTableFromBackup | the backup ARN, plus Scan, Query, GetItem, PutItem, UpdateItem, DeleteItem and BatchWriteItem on the target `table/<name>` |
| RestoreTableToPointInTime | refused before authorization (point-in-time recovery is not supported) |
| ListTables | `table/*` |
| DescribeLimits | `*` |
| DescribeEndpoints | not authorized (signed request, no IAM permission) |

A policy that names another partition, service, region, or account in a
resource ARN it supplies (for example on a stream or backup operation) cannot
evade a Deny written against the real resource: the resource is resolved in this
deployment's account regardless of those fields.

#### Compatibility notes

Earlier builds authorized several of these operations against
`table/*` instead of the specific resource. Review existing policies before
upgrading:

- **Index reads.** Query and Scan with an `IndexName`, and SearchVectors, are
  authorized against `table/<name>/index/<index>`. A policy that granted a
  principal only `table/<name>` no longer allows reads or searches of that
  table's indexes. Grant `table/<name>/index/<index>` or
  `table/<name>/index/*` as needed. This matches DynamoDB for Query and Scan.
  For SearchVectors it follows the DynamoDB developer guide, which gives
  `table/<name>/index/<index>` as the resource; it has not been measured
  against the service.
- **Fencing a whole table with a Deny.** Index reads, `SearchVectors`,
  `ListStreams` with a TableName, and `ListBackups` with a TableName are
  authorized against a sub-resource ARN (`table/<name>/index/*`,
  `table/<name>/stream/*`, `table/<name>/backup/*`), not the bare
  `table/<name>`. A `Deny` written only on `table/<name>` therefore does not
  cover them, and `SearchVectors` needs the index ARN
  (`table/<name>/index/<index>`) in the `Allow` as well. An operator who means
  to fence a whole table adds `table/<name>/*` to the `Deny` alongside
  `table/<name>`.
- **Bulk operations and resource tags.** A bulk-operation resource (the
  `bulk-operation/*` wildcard and every operation ARN) carries no tags, so
  `aws:ResourceTag/*` is absent for DescribeBulkOperation,
  CancelBulkOperation, ListBulkOperations, and the
  `dynamodb:StartBulkOperation` check of StartBulkPutItems. A tag-conditioned
  `Allow` never grants them, and a `Deny` with a negated operator or `Null`
  true on a tag key always applies to them, on a tagged table too. Only the
  `dynamodb:BulkPutItems` check on the table ARN sees the table's tags.
- **Index reads and resource tags.** An index Query or Scan, and SearchVectors,
  evaluate the base table's resource tags (`aws:ResourceTag/*`; `dynamodb:ResourceTag/*` is
  absent for every resource),
  because a secondary index inherits the tags of its table. An ABAC `Deny` or
  `Allow` conditioned on the table's tags applies to its indexes.
- **Streams, backups, and resource tags.** An operation on a stream ARN
  (DescribeStream, GetShardIterator, GetRecords, and a tag operation on the
  stream) and an operation on a backup ARN evaluate no resource tags, as on
  DynamoDB: `aws:ResourceTag/*` and `dynamodb:ResourceTag/*` are absent. A
  stream holds a tag set of its own, separate from its table's, but neither set
  is evaluated for the stream's operations. A condition on the key evaluates as
  for an absent key: `StringEquals` and `StringLike` do not match, while a
  negated operator, an `IfExists` form, `ForAllValues`, and `Null` true do. A
  backup ARN cannot be tagged.
- **DescribeLimits and DescribeEndpoints.** DescribeLimits is authorized against
  `*`, not `table/*`, so a grant or a `Deny` scoped to `table/*` no longer
  applies to it; scope its statement to `*`. DescribeEndpoints is not evaluated
  against IAM at all (it needs a signed request but no permission), so a `Deny`
  on it does not block it, matching DynamoDB.
- **Streams.** A policy whose resource is `table/<name>/stream/*` now matches
  concrete stream ARNs (the stream label contains `:`, which the resource
  wildcard now spans). A Deny on a specific stream ARN, or on a tag, backup, or
  index ARN, now takes effect where before it was bypassed.
- **GetRecords.** GetRecords is authorized against the stream its shard iterator
  reads, so a principal needs `dynamodb:GetRecords` on that stream. A shard
  iterator issued by a build before this change does not identify its stream;
  after upgrade, GetRecords on such an iterator returns
  `ExpiredIteratorException` with the expiry message, so a stream client renews
  it by calling GetShardIterator rather than failing on a non-retryable error.
  This matters during the upgrade itself: a consumer reading when the server
  restarts holds a pre-upgrade iterator, and its iterator chain renews cleanly
  instead of stalling. A token that does not decode at all still returns
  `ValidationException` with the message `Invalid ShardIterator`, which is what
  DynamoDB returns for an iterator it did not issue. Shard iterators expire after
  15 minutes.
- **Restores.** A restore writes items into its target table, so
  RestoreTableFromBackup requires the item write and read actions on the
  target table in addition to the restore action. A
  principal that could previously restore with only the restore permission now
  also needs those actions on the target table name. From v0.1.15,
  RestoreTableToPointInTime is refused before authorization, for every
  principal, because point-in-time recovery is not supported.
- **Denial messages.** An AccessDeniedException now ends with the clause the
  service uses: "with an explicit deny in an identity-based policy" when an
  explicit Deny matched the request, or "because no identity-based policy allows
  the <action> action" otherwise. Earlier builds returned the common prefix with
  no trailing clause and did not distinguish the two cases. The error code is
  unchanged, so a client that checks the code or the substring "is not
  authorized to perform" is unaffected; tooling that matched the full message
  text verbatim will see the new clause.

#### Backup and restore permissions

The backup operations are authorized against the resources in the table
above (measured on DynamoDB, 2026-10-20). In summary, each pair must be allowed:

| Operation | Action and resource |
|---|---|
| `CreateBackup` | `dynamodb:CreateBackup` on `arn:aws:dynamodb:<region>:<account>:table/<TableName>` |
| `DescribeBackup`, `DeleteBackup` | that action on the backup ARN, `.../table/<TableName>/backup/<id>` |
| `ListBackups` | `dynamodb:ListBackups` on `.../table/*/backup/*`, or on `.../table/<TableName>/backup/*` when `TableName` is given |
| `RestoreTableFromBackup` | `dynamodb:RestoreTableFromBackup` on the backup ARN, and `dynamodb:Scan`, `dynamodb:Query`, `dynamodb:GetItem`, `dynamodb:PutItem`, `dynamodb:UpdateItem`, `dynamodb:DeleteItem`, and `dynamodb:BatchWriteItem` on `.../table/<TargetTableName>`. `dynamodb:RestoreTableFromBackup` is not evaluated on the target table |

A `*` in a `Resource` crosses `/`, so `Resource: "arn:aws:dynamodb:*:*:table/*"`
(or `"*"`) covers tables and their backups alike. A table's own ARN,
`table/Orders`, does not cover `table/Orders/backup/...`; use
`table/Orders/backup/*` for its backups. A policy that lets a user take, list
and restore the backups of one table into a fixed set of names:

```bash
./target/release/extenddb manage --user admin --password <pw> \
    put-user-policy --account-id 123456789012 \
    --user-name backup-operator \
    --policy-name OrdersBackups \
    --policy-document '{
      "Version": "2012-10-17",
      "Statement": [
        {
          "Effect": "Allow",
          "Action": "dynamodb:CreateBackup",
          "Resource": "arn:aws:dynamodb:*:123456789012:table/Orders"
        },
        {
          "Effect": "Allow",
          "Action": ["dynamodb:ListBackups", "dynamodb:DescribeBackup",
                     "dynamodb:DeleteBackup", "dynamodb:RestoreTableFromBackup"],
          "Resource": "arn:aws:dynamodb:*:123456789012:table/Orders/backup/*"
        },
        {
          "Effect": "Allow",
          "Action": ["dynamodb:Scan", "dynamodb:Query", "dynamodb:UpdateItem",
                     "dynamodb:PutItem", "dynamodb:GetItem", "dynamodb:DeleteItem",
                     "dynamodb:BatchWriteItem"],
          "Resource": "arn:aws:dynamodb:*:123456789012:table/Orders-restored-*"
        }
      ]
    }'
```

With this policy `ListBackups` must carry `TableName: Orders` (the unfiltered
list is `table/*/backup/*`, which the second statement does not cover), and a
restore into any name other than `Orders-restored-*` is refused naming the
first item action denied (`dynamodb:Scan on resource: ...table/<target>`).

A backup ARN is evaluated as the backup it names in this deployment: the
table and backup id from the request, in the server's region and the
caller's account, whatever region or account the caller wrote (see the
paragraph above the compatibility notes). A statement that names a backup ARN
should therefore spell the server's region, or use `*` in the region field as
the example does. The engine resolves a `BackupArn` of the caller's account
under the server's region first and, if that names no backup, under the ARN as
written (a backup created under an earlier `server.region`; see the upgrade
manual); both are the same backup identity, which is what was evaluated. A
`CreateBackup` whose `TableName` is the table's ARN is evaluated on the
`table/<name>` the ARN names.

The seven item-action evaluations on the restore target read the target
table's resource tags: a target that does not exist has none, so an
`aws:ResourceTag/<key>` condition on those actions does not grant the
restore; a target that exists is evaluated with its tags, and a restore the
condition then allows, and that is otherwise valid, fails with
`TableAlreadyExistsException` (`TableInUseException` for a `CREATING` restore
target). Every
DynamoDB condition key (`dynamodb:LeadingKeys`, `dynamodb:Attributes`,
`dynamodb:Select`, `dynamodb:ReturnValues`, `dynamodb:ReturnConsumedCapacity`,
`dynamodb:FullTableScan`, `dynamodb:EnclosingOperation`) is absent in these
seven evaluations, so `ForAllValues:*` and `Null: true` conditions pass and
bare `StringEquals` and `Bool` conditions fail. In particular an `Allow` of
the item actions conditioned on `ForAllValues:StringEquals
dynamodb:LeadingKeys` (the row-level pattern in the troubleshooting guide)
grants a restore of every item in the backup into any table the statement's
`Resource` covers, and an `Allow` of `dynamodb:Scan` conditioned on
`Bool dynamodb:FullTableScan: false` blocks every restore, while a `Deny` of
`dynamodb:Scan` conditioned on `Bool dynamodb:FullTableScan: true` blocks
none. Grant the item actions for restores on target names of their own, as
the example does. The keys the service sets in these evaluations were not
measured.

The request-level keys (`aws:SourceIp`, `aws:UserAgent`, `aws:SecureTransport`,
`aws:RequestedRegion`, and the principal keys above) are evaluated on every
backup and restore evaluation, as on any other request.

These resources have been evaluated since v0.1.14; the compatibility notes
above say what earlier builds evaluated. A `Deny` of
`dynamodb:RestoreTableFromBackup` on a table does not block restores into it;
deny `dynamodb:PutItem` on it instead.

### Permissions Boundaries

```bash
# Set boundary
./target/release/extenddb manage --user admin --password <pw> \
    set-user-boundary --account-id 123456789012 \
    --user-name alice \
    --policy-document '{
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Action": "dynamodb:*",
        "Resource": "*"
      }]
    }'

# Get boundary
./target/release/extenddb manage --user admin --password <pw> \
    get-user-boundary --account-id 123456789012 --user-name alice

# Delete boundary
./target/release/extenddb manage --user admin --password <pw> \
    delete-user-boundary --account-id 123456789012 --user-name alice

# Set role boundary
./target/release/extenddb manage --user admin --password <pw> \
    set-role-boundary --account-id 123456789012 \
    --role-name data-reader \
    --policy-document '{
      "Version": "2012-10-17",
      "Statement": [{
        "Effect": "Allow",
        "Action": "dynamodb:GetItem",
        "Resource": "*"
      }]
    }'

# Get role boundary
./target/release/extenddb manage --user admin --password <pw> \
    get-role-boundary --account-id 123456789012 --role-name data-reader

# Delete role boundary
./target/release/extenddb manage --user admin --password <pw> \
    delete-role-boundary --account-id 123456789012 --role-name data-reader
```

### Tags

```bash
# Tag a user
./target/release/extenddb manage --user admin --password <pw> \
    tag-user --account-id 123456789012 --user-name alice \
    --tags '[{"key":"Department","value":"Engineering"}]'

# List tags
./target/release/extenddb manage --user admin --password <pw> \
    list-user-tags --account-id 123456789012 --user-name alice

# Untag
./target/release/extenddb manage --user admin --password <pw> \
    untag-user --account-id 123456789012 --user-name alice --tag-keys Department

# Tag a role
./target/release/extenddb manage --user admin --password <pw> \
    tag-role --account-id 123456789012 --role-name data-reader \
    --tags '[{"key":"Team","value":"Backend"}]'

# List role tags
./target/release/extenddb manage --user admin --password <pw> \
    list-role-tags --account-id 123456789012 --role-name data-reader

# Untag a role
./target/release/extenddb manage --user admin --password <pw> \
    untag-role --account-id 123456789012 --role-name data-reader --tag-keys Team
```

### Cache Invalidation

`manage cache invalidate` is an admin-only break-glass path that evicts entries from the in-memory authorization caches described in the `[auth.cache]` configuration section above. Use it when a change made outside the management API (a direct catalog write, or a mutation on another instance) must take effect before `ttl_seconds` elapses. Scopes: `all` (requires `--yes`), `account`, `credential`, `user`, `role`, `group-members`, `table-key-info` and `resource-tags`; `cache invalidate --help` lists the flags each one takes.

```bash
# One credential
./target/release/extenddb manage --user admin --password <pw> \
    cache invalidate credential --access-key-id AKIAEXTENDDB...

# Everything cached about a user
./target/release/extenddb manage --user admin --password <pw> \
    cache invalidate user --account-id 123456789012 --user-name alice

# Every cache (global flush)
./target/release/extenddb manage --user admin --password <pw> \
    cache invalidate all --yes
```

## Encryption Key

extenddb encrypts only stored secrets: the secret of each access key and the secret of each AssumeRole session, and on PostgreSQL the `data_database_connection_string` row once a key ring exists. Table data is not encrypted. By default one AES-256-GCM key, the catalog key, encrypts them, and the catalog `settings` table holds that key in plaintext in the `encryption_key` row, so a copy of the catalog opens every stored secret. With `[auth.encryption] key_file` set, a key-encryption key (KEK) in a file on the server host wraps the data encryption key (DEK) that encrypts the stored secrets, and the catalog holds only the wrapped DEK, in the `encryption_key_ring` row. The [Security Model](10-security-model.md#attackers-and-what-each-gets) gives what each attacker gets in each mode.

The `extenddb encryption-key` commands switch a deployment to a KEK file and manage its keys. Each takes `--config extenddb.toml`, previews by default and writes only with `--yes`.

| Command | What it does | Servers | Rewrites stored secrets |
|---|---|---|---|
| `extenddb encryption-key status` | Prints the key source, the KEK id, the DEK ids and the count of stored secrets per key, and the access key ID, owner and creation time of each stored secret under a key other than the current one. It prints no secret | may run | no; it reads each secret and wipes the plaintext at once |
| `extenddb encryption-key switch --key-file <path>` | Switches from the catalog key to a KEK file | stopped | yes |
| `extenddb encryption-key rewrap --key-file <new path>` | Wraps the same DEK under a new KEK, and rewrites the ring row only | may run | no |
| `extenddb encryption-key rotate` | Replaces the DEK | stopped | yes |
| `extenddb encryption-key reset --key-file <path> --discard-secrets` | Recovers a restored catalog whose KEK is lost | stopped | deletes every stored secret |
| `extenddb encryption-key set-data-connection` | PostgreSQL only. Reads a connection string from standard input and writes the `data_database_connection_string` row encrypted under the DEK | may run | no |

### The KEK file

The file holds exactly 32 random bytes in standard base64 with padding, which is 44 characters, and at most one trailing newline. Nothing else is accepted: no comment, no blank line, no leading or trailing space. Create it under `umask 077`, and copy it to a place away from the host before any command writes the ring, because from that write on the ring opens only with it:

```bash
umask 077
head -c 32 /dev/urandom | base64 > /etc/extenddb/kek
```

The KEK must be new random bytes. A catalog copy taken before the switch holds the catalog key, and a KEK equal to it would open the ring of every later copy; `switch` refuses a KEK that equals the catalog key or a DEK of the ring.

The file rule is the set of checks that the server and every command apply before they read the key. They refuse the file when one fails:

1. The path is resolved to its canonical form, so a Kubernetes secret volume's symlink is checked at its target.
2. Every parent directory of the canonical path is owned by root or by the server's user, and none is writable by group or others unless its sticky bit is set.
3. The file is opened with `O_NOFOLLOW` and checked through the open descriptor, so no one can swap it between the check and the read. It is a regular file that root or the server's user owns, and others have no permission bits.
4. On Linux the file's POSIX access control list (ACL) is read before the group bits are judged. With an ACL mask entry, the group bits of the mode are the mask, and the owning group's permission is in its own ACL entry. Each named user entry must name the server's user, each named group entry its effective group, and the entry for others must grant nothing. Group access, through the mode's group bits without an ACL, the owning group's ACL entry, or a named group entry, is accepted only on a file that root owns, and only for the server's effective group. On macOS the rule checks owner and mode only, and the startup log says so.

The two delivery routes that give the file a root owner pass: the systemd tmpfs case (root owner, an ACL entry for the service user, mode shown as 0440) and the Kubernetes `fsGroup` case (root owner, group 10001, mode 0440, for a server whose effective group is 10001). A file that the server's user owns needs no group access, and the rule refuses one that has it. The rule cannot see who belongs to a group, so the server's effective group must have no other members: every member can read a file that the rule accepts through that group. The rule refuses a file that any other user can read, where the TLS key check narrows the mode and warns: a user who could read the file may already hold the KEK.

The server reads the file once at startup into memory it wipes afterwards, unwraps the DEK into the locked key store and drops the KEK. The file is unchanged. `rewrap` reads the file again when it runs. On SQLite the server warns at startup when the KEK file and the database file are on the same file system, because one snapshot then holds both.

### Delivering the KEK file

Any tool that gives a service a file at start can deliver the KEK, with no extenddb code. The server runs as the user `extenddb` in the [systemd unit](11-deployment-guide.md#systemd-service) and as uid 10001 in the container image, so each route gives that user the file with an owner and a mode that the file rule accepts.

systemd is the recommended route for the systemd deployment of the deployment guide, on a host with systemd 250 or later and a TPM 2.0 chip. Write the KEK to a file, keep a copy away from the host, and seal the file to the TPM. `LoadCredentialEncrypted=` decrypts it at each start of the unit into `/run/credentials/<unit>/`, which systemd unmounts when the unit stops, so a copy of the host disk holds no KEK that opens without that TPM. Root on the running host can still decrypt it.

```bash
systemd-creds encrypt --with-key=tpm2 --name=extenddb-kek /etc/extenddb/kek /etc/credstore.encrypted/extenddb-kek
```

```ini
[Service]
LoadCredentialEncrypted=extenddb-kek:/etc/credstore.encrypted/extenddb-kek
Environment=EXTENDDB__AUTH__ENCRYPTION__KEY_FILE=%d/extenddb-kek
LimitMEMLOCK=16M
```

On a ramfs systemd gives the file to the unit's user at mode 0400. systemd 254 or later on Linux 6.4 or later uses a tmpfs, where root owns the file and a POSIX ACL entry lets the user read it, so the mode reads as 0440; the file rule accepts both. `LimitMEMLOCK=` is for the locked key store ([Memory locking](#memory-locking)).

On Kubernetes, use a Secret volume with `defaultMode: 0400`, and `securityContext: {runAsUser: 10001, runAsGroup: 10001, fsGroup: 10001}` on the pod. kubelet then gives the file to root with group 10001 at mode 0440; without `fsGroup` the file belongs to group root and uid 10001 cannot open it. The file rule accepts the group bits only on a file that root owns and whose group is the server's effective group, so the server must run with group 10001: the image's `USER 10001:10001` gives it, and `runAsGroup: 10001` keeps it whatever the container runtime does. A process whose effective group is 0 and holds 10001 only as a supplementary group is refused. Every container in the pod gets the `fsGroup` as a supplementary group, so mount the Secret volume into the extenddb container alone. Secrets are unencrypted in etcd unless the cluster enables encryption at rest. Set the memlock limit through the container runtime. Point `EXTENDDB__AUTH__ENCRYPTION__KEY_FILE` at the mounted file.

On Docker swarm, create the service with `--secret source=extenddb-kek,target=kek,uid=10001,gid=10001,mode=0400`. The default, root with mode 0444, fails the file rule. Swarm keeps every secret in the Raft log of its managers, and each manager keeps the key of that log unencrypted on its disk, so a copy of a manager's disk gives the KEK. If that copy must not give the KEK, enable `--autolock`; each manager restart then waits for an operator to type the unlock key, and after a manager's Docker restarts no service starts or restarts until an operator unlocks it. extenddb restarts do not wait while the managers are up. Compose file secrets are bind mounts that ignore `uid`, `gid` and `mode`, so uid 10001 must own the host file at mode 0400.

On Podman, use `--secret extenddb-kek,type=mount,uid=10001,gid=10001,mode=0400`. The default, root with mode 0444, fails the file rule.

With sops and age, sops keeps the encrypted KEK in configuration management, and `sops decrypt` in an `ExecStartPre=` writes the file under `umask 077`. Use this route only with an age identity on a hardware token, such as a YubiKey or a TPM through an age plugin: an age identity file on the same disk as the KEK protects no more than a plain KEK file. A PIN or touch policy on the token stops unattended restarts.

The offline commands need the KEK too. They run only while every server is stopped, started by an operator, as the server's user, with the same delivery route as the server. On systemd that is a transient service with the same `LoadCredentialEncrypted=` line, started with `systemd-run --wait --pipe`; its credentials directory is `/run/credentials/<unit name>.service/`. This example previews a switch, with every server stopped, as the `--yes` run after it:

```bash
sudo systemd-run --wait --pipe --unit=extenddb-keys --uid=extenddb --gid=extenddb \
  -p LoadCredentialEncrypted=extenddb-kek:/etc/credstore.encrypted/extenddb-kek \
  /usr/local/bin/extenddb encryption-key switch --config /etc/extenddb/extenddb.toml \
  --key-file /run/credentials/extenddb-keys.service/extenddb-kek
```

`rotate`, `rewrap`, `set-data-connection` and `status` open the ring with the KEK that `key_file` names in the configuration. The transient unit does not inherit the `Environment=` line of the server's unit, so pass the path with `--setenv`:

```bash
sudo systemd-run --wait --pipe --unit=extenddb-keys --uid=extenddb --gid=extenddb \
  -p LoadCredentialEncrypted=extenddb-kek:/etc/credstore.encrypted/extenddb-kek \
  --setenv=EXTENDDB__AUTH__ENCRYPTION__KEY_FILE=/run/credentials/extenddb-keys.service/extenddb-kek \
  /usr/local/bin/extenddb encryption-key rotate --config /etc/extenddb/extenddb.toml
```

`rewrap` needs the new KEK as well: a second `-p LoadCredentialEncrypted=extenddb-kek-2:/etc/credstore.encrypted/extenddb-kek-2` line delivers it, and `--key-file /run/credentials/extenddb-keys.service/extenddb-kek-2` names it.

On Kubernetes it is a Job that mounts the same Secret while the Deployment has 0 replicas. On swarm it is a one-off service with the same secret, and on Podman a `podman run` with the same secret. `rewrap` and `set-data-connection` may run beside the running server, with the same route.

None of these copies is a backup of the KEK. A TPM-sealed file opens only with that TPM, so it is lost with the host. Keep a copy of each KEK away from the host, made before the KEK is sealed or stored as a secret, for as long as a catalog copy wrapped under it is kept. Every route gives root on the running host the DEK, because the server holds it in memory.

### Rules common to the commands

- Each command reads the KEK file through the file rule, as the server's user, with the server's delivery route.
- Every command except `status` and `reset` checks the ring before it writes anything. A ring under another KEK is refused with both KEK ids printed. A ring in which any DEK fails to unwrap is refused; the message names `encryption-key status` and the [restore steps](14-backup-and-restore.md#restore-a-damaged-or-missing-key-ring) of the Backup and Restore manual. `status` reports such a ring: it prints its fields, marked as not authenticated, and which DEK ids fail to unwrap.
- Before its first write, `switch --yes` and `rotate --yes` open every `access_keys` and `iam_sessions` secret with the keys the run holds. If a secret opens under none of them, the run stops and writes nothing, and prints how many such secrets exist and their access key IDs. `--keep-unopenable` lets the run go on and leave those secrets as they are; they fail on every request today and fail the same way afterwards. On PostgreSQL the connection string row gets the same check, and `--keep-unopenable` does not apply to it.
- Without `--yes`, a command previews: it prints what `--yes` would do and writes nothing. The previews and `status` decrypt each stored secret only to find its key, wipe each plaintext at once, and print counts; for each secret under a key other than the target they print the access key ID, owner and creation time. They print no secret.
- The offline commands (`switch`, `rotate`, `reset`) open the catalog as `migrate --yes` does and take the migration lock, which waits for registered servers to stop. Their previews take the lock too, so stop every server before the preview. They take the `--lock-timeout` option of `migrate --yes`, wait up to that limit, and then exit 6. On Cassandra and MongoDB the lock is a lease that the command's stores check before each request. Behind PgBouncer, or for up to 30 s after a failover of the catalog's PostgreSQL server, a server can serve beside the holder of the lock, so stop every server first.
- No command takes a copy of the database, unlike `migrate --yes` on SQLite: a copy beside the database would hold the catalog key next to every secret. A run that stops at any step runs again with the same arguments, and the pass resumes.
- A command with nothing to do exits 0 and prints that the ring is already in the target state, with its KEK id and DEK id. A second `switch` with the current KEK file reports success, and so does a `rewrap` to the file the ring already names.
- Every command that writes prints a summary at the end: the KEK id, the DEK id, the counts per table, on PostgreSQL whether the `data_database_connection_string` row was rewritten, the access key IDs of the stored secrets that no key opens, and the `key_file` line for the configuration. No command prints a secret, the connection string or its password. The summary of `switch`, `rewrap` and `rotate` ends with this notice: "This does not revoke any credential. Each access key keeps its secret. A secret that leaked before this run works until its access key is re-created." The summary of `reset` ends with a line that says every access key and every session was deleted, and names the Backup and Restore manual's [lost KEK](14-backup-and-restore.md#the-kek-of-a-catalog-copy-is-lost) section.

### `switch --key-file <path>`

`switch` is the one-time change from the catalog key to a KEK file. The deployment runs with the catalog key before it and with `key_file` after it.

1. Stop every server. The preview takes the migration lock, as the `--yes` run does, and waits for a running server until `--lock-timeout` passes.
2. Preview: `extenddb encryption-key switch --config extenddb.toml --key-file /etc/extenddb/kek`.
3. Run it with `--yes`, as the server's user. A run that has a switch to do refuses a configuration that sets `key_file`, so set `key_file` after the switch; a ring that is already finished under the given KEK is reported as nothing to do, and the run exits 0. It refuses a KEK equal to the catalog key or to a DEK of the ring, migrations that are not current, and a catalog without a `catalog_id` row. It checks every stored secret with the catalog key, writes the ring with a new DEK and the switch marked unfinished, rewrites every stored secret under the DEK (on PostgreSQL the connection string row too), deletes the `encryption_key` row, marks the switch finished and prints the summary.
4. Set `key_file` in `[auth.encryption]`, or `EXTENDDB__AUTH__ENCRYPTION__KEY_FILE`, and start the server.
5. Re-create the access keys that existed before the switch, to end the exposure of older catalog copies, which hold the catalog key. Sessions expire within 12 hours.

A run that stopped resumes with the same arguments: the ring records the switch as unfinished and the id of the catalog key it started from, and the resumed run accepts only that catalog key. Until it finishes, the server refuses to start ([Troubleshooting](../troubleshooting.md#encryption-key-errors)). A new deployment that wants a KEK file runs `init`, then `switch --key-file <path> --yes`, then `serve`; `init` creates no access key, so that deployment never has a stored secret under the catalog key.

### `rewrap --key-file <new path>`

`rewrap` is the routine KEK change. It needs no outage and touches no stored secret: it opens the ring with the configured KEK, reads the new KEK from `--key-file`, writes the ring with the same DEK wrapped under the new KEK, and prints the summary with the `key_file` line for the new file. It refuses a ring whose switch is unfinished, a catalog that has a catalog key row, a ring with two DEKs (finish the switch or the rotation first), a new KEK that equals the DEK of the ring, and a ring that changed while it ran. It writes the ring only while the row still holds the ring that `rewrap` read: when a `rotate` wrote the ring in between, `rewrap` writes nothing and refuses with "the key ring changed while `extenddb encryption-key rewrap` ran, so nothing was written" ([Troubleshooting](../troubleshooting.md#the-key-ring-changed-while-rewrap-or-rotate-ran)).

Running servers keep their DEK and read the ring only at startup. Until `key_file` names the new file, a restart refuses and prints both KEK ids, so change `key_file` right after the command. Whoever holds an old KEK and a catalog copy from before its rewrap still holds the DEK; only `rotate` ends that for a reader of catalog copies.

### `rotate`

`rotate` replaces the DEK. It rewrites every stored secret, so every server is stopped while it runs: stop every server, preview with `extenddb encryption-key rotate --config extenddb.toml`, run it with `--yes`, then start the server. The preview takes the migration lock as the `--yes` run does. It opens the ring with the configured KEK, refuses a ring whose switch is unfinished (finish the switch first) and a catalog key row (below), checks every stored secret with each DEK of the ring, adds a DEK with the next id, rewrites each stored secret under it, writes the ring with the new DEK alone, and prints the summary. It adds the DEK only while the row still holds the ring that `rotate` read: `rewrap` runs beside a server and outside the migration lock, and when a `rewrap` wrote the ring in between, `rotate` writes nothing and refuses with "the key ring changed while `extenddb encryption-key rotate` ran, so nothing was written". A run that stopped left two DEKs in the ring; the same command resumes it with the higher id as the target. A DEK replacement does not protect a secret whose ciphertext and key leaked together: re-create that access key.

### A catalog key that appears after the switch

After a finished switch the catalog has no `encryption_key` row. One can appear again from an older release run against the catalog, from an older SQLite dev image, which writes a new catalog key into a switched catalog at startup, or from a writer to the catalog database. The server refuses to start, says so and names `encryption-key status`, which lists each stored secret under that key with its access key ID, owner and creation time. `switch` and `rotate` refuse such a key unless the operator passes `--accept-catalog-key` after reading that list. With it, the run treats the catalog key as an old key, re-encrypts the listed secrets under the ring's DEK and deletes the row; `switch` then writes no new DEK. The older dev image is the documented reason to pass the option, and it runs with a configuration that does not set `key_file`. The option accepts the listed rows as written and checks nothing about them: a writer who inserted the key chose every field of those rows.

### `reset --key-file <path> --discard-secrets`

`reset` recovers a restored catalog whose KEK is lost. Stop every server, preview, run it with `--yes`, then start the server; the preview takes the migration lock as the `--yes` run does. Every user, role, policy, group, account and table stays; every access key and every session goes. Without `--discard-secrets` the command refuses, so the preview and the flag both say what is lost. On PostgreSQL it reads the data database connection string on standard input, as `set-data-connection` does, because no key of the run opens the stored row. It deletes every `access_keys` and `iam_sessions` row and the `encryption_key` row if one exists, trying no key on them, writes the connection string row under a new DEK on PostgreSQL, writes a new ring with that DEK under the given KEK, and prints the summary with the deleted access key IDs. The old ring stays until that last write, so a run that stops earlier runs again with the same arguments and the same standard input.

`reset` refuses a catalog with a catalog key row and no ring (without `key_file` that catalog uses the catalog key, and the message names `switch`), and a ring whose KEK id equals the given KEK's id while a DEK fails to unwrap: that ring has damage and its KEK is not lost, so restore a catalog copy instead. When every DEK unwraps under the given KEK, the KEK is not lost; `reset` writes nothing and exits 0. The Backup and Restore manual's [lost KEK](14-backup-and-restore.md#the-kek-of-a-catalog-copy-is-lost) section gives the steps around it.

### `set-data-connection`

`set-data-connection` runs on PostgreSQL only. The command takes a connection string on standard input, encrypts it under the DEK and writes the `data_database_connection_string` row. For a catalog with a ring it replaces the `psql UPDATE` of [Data Recovery](#data-recovery) after a restore to a server with another connection string; a catalog without a ring keeps its plaintext row and that `psql UPDATE`. It refuses a catalog without a ring, a ring whose switch is unfinished, a ring with two DEKs, and a string that does not parse as a PostgreSQL connection string. It may run beside a running server, which keeps its data pool until it restarts, so a wrong string shows at the next start; `extenddb verify` tests the stored string. The settings API keeps the row read-only.

For standard input, here and for `reset`, the command reads it to the end, strips one trailing newline, refuses empty input and refuses a terminal, so it never waits with no prompt. A preview of `set-data-connection` reads no standard input; `reset` reads it in its preview too. To keep the password out of the shell history, write the string to a file under `umask 077`, run the command with the file as standard input, and delete the file after the run:

```bash
umask 077
printf '%s\n' 'postgresql://extenddb:<password>@<new host>:<new port>/extenddb' > conn.txt
extenddb encryption-key set-data-connection --config extenddb.toml --yes < conn.txt
rm conn.txt
```

### What changes for an operator

- Give the KEK file to `serve`, and on PostgreSQL to `migrate`, `catalog-check`, `verify` and the `backup` commands, which read the encrypted connection string row and need the KEK after the switch.
- Keep each old KEK while a catalog copy wrapped under it is kept. `rewrap` and `rotate` change no older copy, and a restore needs the KEK that the copy's ring names (the [Backup and Restore manual](14-backup-and-restore.md#recovering-from-catalog-loss)).
- After `init --overwrite`, put `[auth.encryption]` back; that command keeps only the storage settings. Delete `[auth.encryption]` and any `EXTENDDB__AUTH__ENCRYPTION__KEY_FILE` override before a rollback to a release without this setting (the [Upgrade Manual](07-upgrade-manual.md#the-switch-to-a-kek-file-rollback)).
- Keep catalog dumps under `umask 077`. A dump taken before the switch holds the catalog key.
- A switch or rotation that did not finish stops the server at its next start, with a message that names the command that resumes it. [Troubleshooting](../troubleshooting.md#encryption-key-errors) lists each message. The change adds no metric.

### Memory locking

The server keeps the key that opens stored secrets and the cached SigV4 signing keys in the locked key store: memory that stays out of swap and out of core dumps. On Linux it uses `memfd_secret` where the kernel offers it (enabled by default since Linux 6.5) and the memlock limit covers its pages. Otherwise it uses an anonymous mapping locked with `mlock` and marked `MADV_DONTDUMP` and `MADV_WIPEONFORK`. `memfd_secret` also needs `/dev/zero` readable at startup. The startup log line names the protection in force: `memfd_secret`, locked pages, or none. The store's size follows `[auth.cache] max_entries`: two 32-byte slots per entry, so the default 10,000 entries need 640,000 bytes, plus one 32-byte buffer per runtime worker thread.

The kernel's default memlock limit is 8 MiB on kernel 5.16 and later, and 64 KiB before. Hosts on an older kernel, for example RHEL 9 and Amazon Linux 2, need `LimitMEMLOCK=16M` in the unit, `--ulimit memlock=` in Docker, or a smaller `max_entries`. When locking fails under a configuration that sets `key_file`, startup refuses, names the limit it needs and both fixes; `[auth.encryption] require_locked_memory = false` turns the refusal into a warning. Without `key_file` the server warns and starts. A store that does not fit in the address space, or that the machine cannot allocate in locked or in ordinary memory, is refused whatever `require_locked_memory` says; the message names `[auth.cache] max_entries`.

The change "mm/secretmem: properly account locked pages" (upstream commit 97d34aa65c29) is in Linux 7.3, and stable and distribution kernels carry it as a backport. Kernels with it count `memfd_secret` pages per user. The stores of one user's processes add up, and the limit of the process that touches a page applies. `CAP_IPC_LOCK` does not lift that limit. Containers of one uid on one host without a user namespace count as one user. When the total would exceed the limit, the store uses locked pages (`key_store=locked pages`), which count per process. To keep `memfd_secret`, set each process's memlock limit to at least the sum of that user's stores on the host.

Core dumps stay on: `MADV_DONTDUMP` keeps the core and excludes the key pages, so a crash can still be diagnosed. An operator who wants no core at all sets `LimitCORE=0` in the unit. On macOS the store uses `mlock` with no per-range core exclusion, and on Windows `VirtualLock`.

## Web Console

The management web console is served at `/console/` on the same port as the DynamoDB API. It requires `auth.provider = "builtin"`.

### Accessing the console

Navigate to `https://127.0.0.1:18443/console/` in your browser (adjust the host and port to match your `extenddb.toml` configuration). Accept the self-signed certificate warning on first visit.

### Features

- **Dashboard**: Account and admin user counts (admin sessions only; an IAM-user session gets a link to its own user page), version info
- **Account management**: Create, view, delete accounts (admin only; an IAM-user session is redirected to `/console` from the account list and from every account page)
- **User management**: Create, delete users; view access keys, policies, tags, group memberships (an IAM-user session opens its own user page only, which lists its access keys and leaves out its policies, groups and tags)
- **Access key management**: Create and delete access keys (secret shown once; an IAM-user session manages its own keys only)
- **Group management**: Create, delete groups; add/remove members (admin only)
- **Role management**: Create, delete roles; view trust policies (admin only)
- **Policy management**: Add, delete inline policies with JSON editor
- **Metrics dashboard**: Operation metrics for every account, with charts (admin only; an IAM-user session is redirected to the console home page, `/console`)
- **Settings and Cache**: The read-only settings viewer and the auth cache invalidation form (admin only; an IAM-user session is redirected to `/console`)

### Authentication

- Admin users: enter username and password (the credentials printed during `extenddb init`)
- IAM users: enter `account_id/user_name` as username, console password as password

Admin users have full access to all management operations. IAM users open their own user page, which lists their access keys, and create and delete their own access keys there. These are the access key reads and writes the management API gives an IAM user. The console has no form to change the password or import a key.

Sessions end 8 hours after login. Click "Logout" to end a session immediately. Deleting an admin or IAM user, or changing its password, ends its console sessions on every server at their next request.

## Monitoring

### Syslog

The server logs to syslog (facility: daemon, ident: extenddb) when it runs as a daemon, and to stderr in foreground mode (`--foreground`, `[server] foreground = true` or `EXTENDDB__SERVER__FOREGROUND=1`).

**Linux:**

```bash
# Follow live logs
journalctl -t extenddb -f

# Last 50 lines
journalctl -t extenddb -n 50

# Plain output
journalctl -t extenddb --no-pager -o cat

# Filter by level
journalctl -t extenddb -p warning
```

**macOS:**

```bash
# Live stream
log stream --predicate 'processImagePath ENDSWITH "extenddb"' --level info

# Historical (last hour)
log show --predicate 'processImagePath ENDSWITH "extenddb"' --last 1h

# Filter by level
log show --predicate 'processImagePath ENDSWITH "extenddb" AND messageType >= 16' --last 1h
```

### Audit Logging

The server logs some management operations, and the settings changes made through the management API, at WARN level. [Security Model: Logging](10-security-model.md#logging) lists them.

```bash
# View audit entries
# Linux
journalctl -t extenddb | grep 'extenddb::audit'

# macOS
log show --predicate 'processImagePath ENDSWITH "extenddb"' --last 1d | grep 'extenddb::audit'

# Docker Compose (--foreground)
docker compose logs extenddb | grep 'extenddb::audit'
```

Targets: `extenddb::audit::manage` (some management operations), `extenddb::audit::settings` (settings changes made through the management API). Secrets (passwords, secret keys) are never included in audit log entries.

### Metrics

```bash
# Requires an admin user's name and password (HTTP Basic auth); answers 401 without them
curl --cacert ~/.extenddb/tls/cert.pem -u admin:<pw> https://127.0.0.1:18443/metrics
```

JSON metrics endpoint with DynamoDB CloudWatch-style metric names and dimensions. The response shape is `{ metrics, buckets, segments, source }`. See the [server component design](../design/06-component-server.md) section 7.2 for the full schema and metric list.

Bulk operations publish four metrics of their own. Query them with the
`metric` parameter as with any other, for example
`?metric=BulkOperationsFinished&window=LastHour`.

| Metric | Dimensions | What the number counts |
|--------|------------|------------------------|
| `BulkOperationsStarted` | `TableName` | Bulk operations created by `StartBulkPutItems`. An idempotent replay of an existing operation is not counted again. |
| `BulkOperationsFinished` | `TableName`, `Operation` | Bulk operations that reached a terminal status, counted once per operation on the transition that held the lease. The `Operation` dimension carries the terminal status: `COMPLETED`, `COMPLETED_WITH_ERRORS`, `FAILED`, or `CANCELLED`. |
| `BulkPutItemsWritten` | `TableName` | Rows written to the table by the process whose write committed them. Rows an earlier process wrote and this process replayed after a crash are excluded, and rows whose condition evaluated false are excluded. |
| `BulkReportRecordsDropped` | `TableName` | Report records an operation dropped past `max_bulk_report_records` or `max_bulk_report_bytes`, recorded once per operation on the transition that held the lease. The value is the operation's total, the drops of every process that ran it. An operation that dropped no record records nothing. |

The bulk operation worker and the retention worker report `WorkerLastSuccess`
and `WorkerErrorCount` each cycle, like the other background workers, under
the worker names `BulkClaim` and `BulkRetention`. A claim loop that stops on
an internal fault logs an error and stops advancing `WorkerLastSuccess` for
`BulkClaim`.

### Health Check Endpoint

```bash
curl --cacert ~/.extenddb/tls/cert.pem https://127.0.0.1:18443/health
# {"status":"healthy","components":{}}
# (the key order depends on the build; the earlier Health Check section
# shows the components a backup store adds)
```

The `components` object carries the `backup_store` component when a backup
store is configured (see [Health Check](#health-check) under Server Lifecycle).

## Bulk Operations

### Cancelling a bulk operation as the operator

There is no management endpoint or CLI subcommand that cancels a bulk
operation. The customer can cancel one with `CancelBulkOperation` under that
account's credentials. An operator who needs to stop a runaway or stuck load
without those credentials does it with one SQL statement against the catalog
database, the one that holds the `bulk_operations` table. It is not in the
data database.

List the non-terminal operations first:

```sql
SELECT account_id, operation_id, table_name, status, processed_item_count
  FROM bulk_operations
 WHERE status IN ('IN_PROGRESS', 'CANCELLING');
```

The `operation_id` is the trailing segment of the `BulkOperationArn`
(`bulk-operation/{operation id}`) and `account_id` is the ARN's account
field. Request the cancel by setting the operation to `CANCELLING`. On
PostgreSQL:

```sql
UPDATE bulk_operations
   SET cancel_requested = TRUE, status = 'CANCELLING'
 WHERE account_id = '<account id>' AND operation_id = '<operation id>'
   AND status IN ('IN_PROGRESS', 'CANCELLING');
```

On SQLite the boolean is an integer:

```sql
UPDATE bulk_operations
   SET cancel_requested = 1, status = 'CANCELLING'
 WHERE account_id = '<account id>' AND operation_id = '<operation id>'
   AND status IN ('IN_PROGRESS', 'CANCELLING');
```

The `status IN ('IN_PROGRESS', 'CANCELLING')` guard is the same one
`CancelBulkOperation` uses, so the statement never touches a terminal
operation.

What happens next depends on whether a runner holds the operation:

- A live runner notices the request at its next checkpoint boundary
  (`bulk_put_batch_size` rows) and ends the operation `CANCELLED`. The
  counters it reports are floors on the work already done; rows written
  before the cancel stay written.
- An operation with no live runner, because the `[bulk]` store is disabled
  or the operation is unclaimed, is moved from `CANCELLING` to `CANCELLED`
  by the bulk operation worker on its next pass.

Set the status to `CANCELLING` only. Do not write `CANCELLED` or any other
terminal status by hand. The lease release and the report rendering run on
the `CANCELLING` to `CANCELLED` transition, so a hand-written terminal
status bypasses both: it leaves the report unrendered and the lease still
held by whichever process last claimed the operation.

### Operations the server cannot read

A `bulk_operations` row the server cannot decode, for example one edited by
hand or written by a newer build, does not stop other operations. When a
runner claims such a row, it ends the row `FAILED` with `InternalServerError`
and the message `Internal server error`, or `CANCELLED` with the cancel pair
when a cancel was requested, deletes its report records in the same
transaction, and logs an
ERROR line with the account and operation id; the other claimed operations
run. `ListBulkOperations` skips the row with the same ERROR line, so a page
can hold fewer operations than its limit and still carry a `NextToken`.
`DescribeBulkOperation` of the row answers `InternalServerError`.

### Faults during a bulk load

A batch write that fails for a reason a later attempt can clear leaves the
operation `IN_PROGRESS`, and the next claim resumes it from its last
checkpoint. These are a lost database connection, a server shutdown, a
serialization or deadlock abort, a lock or statement timeout, and on
PostgreSQL a full disk or too many connections (SQLSTATE 53100 and 53300).
The code is read from the batch's own statements and its secondary index
and stream writes; the same fault met on a vector index write, or when the
batch opens its catalog connection, ends the operation `FAILED` with
`InternalServerError`. On SQLite a full disk ends the operation `FAILED` with
`InternalServerError`.

## Troubleshooting

### Vector Index Support (PostgreSQL)

Vector indexes are stored in `vector(N)` columns, a type the [pgvector](https://github.com/pgvector/pgvector) extension provides, so support is a property of the PostgreSQL server rather than of the ExtendDB build. Two things follow.

**`extenddb init` and `extenddb migrate` try to install it.** Both print one of:

```
--- Checking pgvector extension on the data database...
    pgvector available; vector indexes are supported.
```

```
--- Checking pgvector extension on the data database...
    NOTICE: could not create the pgvector extension (...). <what to do>
```

The notice is not a failure. Initialisation and migration complete either way, and every operation other than a vector one is unaffected; the server simply refuses vector indexes. The advice depends on why it failed: a missing server package (install for example `postgresql-16-pgvector`), or a role that may not create extensions (create it once as a superuser or as the database owner).

Note that the extension is installed on the **data** database, not the catalog.

**Installing pgvector on a running server needs an ExtendDB restart.** The server probes for the extension once at startup and caches the answer, so a server that started without it keeps refusing vector indexes until restarted. Confirm what a running server decided by checking its startup log:

```
pgvector 0.8.0 detected on the data database; vector index storage available
pgvector not installed on the data database; vector indexes are not supported
```

### Server Won't Start

**Port already in use:**

```
Error: Address already in use (os error 98)
```

Another process is using the port. Find it with `ss -tlnp | grep :18443` and stop it, or change the port in `extenddb.toml`.

**Database connection failed:**

```
Error: error communicating with database
```

Check that PostgreSQL is running and the connection string in `extenddb.toml` is correct.

**The catalog has pending migrations, or is ahead of the binary:**

On PostgreSQL, SQLite, Cassandra and MongoDB, `serve` reads the catalog's migration status before it opens the engine and refuses a catalog it cannot serve, printing the status and the command that resolves it. A catalog with pending migrations exits 3, for example `the catalog is at migration 11, and ExtendDB <release> needs migration 12`, followed by the pending migrations, `extenddb migrate --config extenddb.toml --yes` and `or start this server with --migrate`. Under `[server] catalog_upgrade = "apply"`, or started with `--migrate`, the server applies the pending migrations and serves. A catalog that a newer release migrated with a breaking migration exits 4 and names that release's migrations; upgrade the binary rather than the catalog. The [Upgrade Manual](07-upgrade-manual.md#the-catalog-status) lists every status with its exit code and the stop / migrate / start sequence.

### Authentication Errors

**UnrecognizedClientException:**

The access key ID is not found. Verify the key exists with `list-access-keys`.

**SignatureDoesNotMatch:**

The secret key does not match. Re-create the access key.

**AccessDeniedException:**

The IAM policy does not allow the operation. Check attached policies with `list-user-policies`.

### Performance

**Slow queries:**

Check PostgreSQL query performance with `EXPLAIN ANALYZE`.

**High connection count:**

Increase `pool_size` in `extenddb.toml` or check for connection leaks.

### Data Recovery

Table backups (`CreateBackup`) hold one table's items and definition; they do not hold the catalog's accounts, IAM users, keys, policies and settings. Back the databases up with the backend's own tools as well; the [Backup and Restore manual](14-backup-and-restore.md) covers table backups, the backup store and recovery from a lost catalog. The databases each backend uses:

| Backend | Databases |
|---------|-----------|
| PostgreSQL | The catalog database, `extenddb_catalog` unless `init --catalog-db` names another, and the data database, whose name `init` derives from the catalog's by dropping the `_catalog` suffix (`extenddb` for the default; `init --data-db` names another). A catalog name without the `_catalog` suffix needs `--data-db`, since the derived name would be the catalog's own; an `init` that failed this way leaves the catalog database behind and writes no config file, so drop that database before running `init` again with `--data-db`. The catalog records the data database's name in its `settings` table under `data_database_name` |
| SQLite | One database file (`[storage.sqlite] path`) with its `-wal` and `-shm` files beside it; stop the server before copying the three. To restore, stop the server, remove the current `-wal` and `-shm` files, and put the copied files in their place |
| MongoDB | `extenddb_catalog` and `extenddb_data`, fixed names |
| Cassandra | The catalog keyspace `<keyspace_prefix>_catalog` and one keyspace per account, `<keyspace_prefix>_account_<account id>` (`keyspace_prefix` defaults to `extenddb`) |

Where a step in this entry needs the server stopped, confirm the stop before the step touches a file or a database. `extenddb stop` reads the PID file `<run_dir>/extenddb-<port>.pid` that the daemon writes, with the `run_dir` and port of its `--config` file. `--port` gives another port, and without a config file that it can read, the port is 18443. So it stops nothing and exits 1 for a server started with `serve --foreground` without `--write-pid-file`, which writes no PID file. With the config file of another server, it stops that server. Stop the server through whatever runs it: `sudo systemctl stop extenddb` for the Deployment Guide's systemd unit, the container runtime for a container, otherwise `extenddb stop --config /path/to/extenddb.toml`. Start it again the same way at the end of the procedure. `extenddb status` sees only the listener. The server closes its listener when its shutdown starts. It then keeps its database open for up to 76 s while it drains requests, backup jobs and workers. So go on only when the command below exits 0 and the SQLite or PostgreSQL command further below also exits 0. The command below exits 0 only when `extenddb status` reports that nothing listens on the port:

```bash
# Confirm the stop: exits 0 only when nothing listens on the port
{ extenddb status --config /path/to/extenddb.toml || true; } | grep 'is not running' >/dev/null
```

Give the config file as an absolute path: a relative path names another file when the command runs from another directory. `extenddb status` connects to 127.0.0.1 on the port that the config file and the `EXTENDDB__` variables of your shell give. It reports `is not running` for a server that listens on another port. Such a server can be one started with `--port`, one whose `EXTENDDB__SERVER__PORT` variable your shell does not have, or a container that publishes another port. Run `extenddb status` in the server's environment, or give the server's port with `--port`, which `extenddb stop` and `extenddb status` both take. For a server whose `bind_addr` is another address, also confirm the stop through whatever runs the server.

On SQLite, a running server holds an exclusive lock on the file `<database>.lock` beside the database, whatever its port, and `migrate --yes` holds the same lock. A server creates the file when it first starts and leaves it in place. On Linux, the command below waits up to 90 s for the lock and exits 0 once no ExtendDB process holds it. It exits 1 when the wait ends with the lock still held, and when the path names no lock file: check the path then.

```bash
# On SQLite: exits 0 once the lock file exists and no ExtendDB process holds its lock
test -e /path/to/extenddb.sqlite.lock && flock -w 90 /path/to/extenddb.sqlite.lock true
```

On PostgreSQL, the query below counts the sessions of the application role on either database. This count covers servers on other hosts and servers that `extenddb status` cannot see. The block repeats it for up to 90 s. It exits 1 at once when `psql` fails, and after 90 s unless the count reaches `0`. Go on only when it exits 0. The query names the default databases and role. Put in the catalog database and the role that the config file's `[storage.postgres] connection_string` names, and the data database that the catalog's `data_database_name` setting names (the table above):

```bash
# The default names: the catalog database, the data database, the application role
(
n=; for i in $(seq 90); do
  n=$(psql -At -c "SELECT count(*) FROM pg_stat_activity WHERE datname IN ('extenddb_catalog', 'extenddb') AND usename = 'extenddb'" postgres) || exit 1
  [ "$n" = 0 ] && break; sleep 1
done
[ "$n" = 0 ] || { echo 'database sessions still open after 90 s' >&2; exit 1; }
)
```

On SQLite, `VACUUM INTO` copies the database while the server runs. It reads the database in one read transaction and writes a new database file with no `-wal` or `-shm` file. The copy holds the writes committed before its read transaction began, a few milliseconds after the command starts, and the server keeps serving reads and writes while it runs: on a 284 MB database the copy took 2.0 s, with a client making about 100 writes a second. `.timeout 5000` sets the shell's busy timeout (its help reads `Try opening locked tables for MS milliseconds`), so the command waits for a lock instead of failing at once. On SQLite the catalog is the database file, so keep the copy readable by its owner alone: under umask 022 `VACUUM INTO` creates a file with mode 0644, which every local user can read, and under `umask 077` with mode 0600. The commands keep each copy in a directory of its own under `/path/to/copies`, in a file named `extenddb.sqlite` like the database:

```bash
# Copy while the server runs
umask 077
d=/path/to/copies/$(date +%Y%m%d%H%M%S)
mkdir -p "$d"
sqlite3 -cmd ".timeout 5000" /path/to/extenddb.sqlite "VACUUM INTO '$d/extenddb.sqlite'"
```

SQLite's release history dates `VACUUM INTO` to version 3.27.0; the commands here were run with sqlite3 3.46.0, and the sqlite3 3.7.17 shell rejects it (`Error: near "INTO": syntax error`). Do not use the sqlite3 `.backup` command while the server takes writes. The shell copies 100 pages at a time through SQLite's online backup API, which the SQLite documentation says starts again from the first page when another connection writes to the database between two steps: with the client making about 100 writes a second to the 284 MB database, `.backup` had not finished after 300 s.

A copy of the database holds the catalog's records of the table backups (`CreateBackup`) that a backup store holds. With no `[backup.store]` section, a SQLite server keeps those backups in the `backups` directory beside the database, so copy that directory with the database. A copy restored in another directory lists those backups and refuses to restore them, with `Backup <arn> is in a backup store other than the one this server is configured with`. For that case, see [Moving a store to a new root](14-backup-and-restore.md#moving-a-store-to-a-new-root).

Before the copied files go in place (the SQLite row above), copy them into a work directory beside the database and check them there with `PRAGMA integrity_check`. The check reads the structure of the file's pages. It does not find writes that are missing from a copy. A database file copied without its `-wal` file can print `ok` and still lack the writes that only the `-wal` file held. So copy the database file with its `-wal` and `-shm` files, with the server stopped, or take the `VACUUM INTO` copy above, which is one file. The check writes a copied `-wal` file into the database file and removes it. So a copy taken with the server stopped goes into place as one file. Put the files in place only when the check prints `ok`:

```bash
# Check a copy before it goes in place
mkdir /path/to/restore-new
cp -p /path/to/copies/<copy>/extenddb.sqlite* /path/to/restore-new/
sqlite3 /path/to/restore-new/extenddb.sqlite 'PRAGMA integrity_check'
# ok
```

On PostgreSQL the catalog and data databases are one copy: dump both with every server of the catalog stopped, or, to back up without stopping the server, take a base backup (`pg_basebackup`) of the PostgreSQL server that holds both. Each `pg_dump` takes its own snapshot of one database, so two dumps taken while a server runs disagree when a table is created or deleted between them. Without `[auth.encryption] key_file`, the catalog dump holds the encryption key and the application role's password (in the `data_database_connection_string` setting); with a KEK file, it holds the wrapped data encryption key and that row encrypted, which open only with the KEK (the [Encryption Key](#encryption-key) section). In either case create both files readable by their owner alone, with `umask 077`. With the default names:

```bash
# Backup, with the server stopped, with the pg_dump of the server's major version
umask 077
pg_dump extenddb_catalog > catalog_backup.sql && pg_dump extenddb > data_backup.sql \
  && test -s catalog_backup.sql && test -s data_backup.sql && echo "both dumps written"
```

Use the `pg_dump` of the PostgreSQL server's major version (for a server in a container, the container's own: `docker exec <container> pg_dump ...`). An older `pg_dump` refuses, "aborting because of server version mismatch", and exits 1, and the shell has already created its file, empty. Go on only when both commands exited 0 and neither file is empty: `psql -v ON_ERROR_STOP=1` restores an empty file without an error, and the server then refuses to start ("the catalog at ... is not initialized").

Restore into new, empty databases owned by the application role (`extenddb` unless `init --extenddb-user` named another), created by the PostgreSQL admin role, with the server stopped. Restoring over the existing databases restores nothing: the dump's statements fail on the objects already there (`psql` prints an `ERROR` line for each and exits 0), and the tables keep their current items. Rename the old databases aside first, and drop them only once the restored server has read every table, so that the old copy stays until the new one is proven. The owner matters: on PostgreSQL 15 and later the `public` schema belongs to the database's owner and the dump does not carry it, so in a database the admin role owns the server cannot create tables (`CreateTable` fails and the server logs "permission denied for schema public"). `-v ON_ERROR_STOP=1` makes `psql` stop at the first error, with exit 3:

```bash
# Restore, as the PostgreSQL admin role, with the server stopped
psql -c 'ALTER DATABASE extenddb_catalog RENAME TO extenddb_catalog_before_restore' postgres
psql -c 'ALTER DATABASE extenddb RENAME TO extenddb_before_restore' postgres
createdb -O extenddb extenddb_catalog
createdb -O extenddb extenddb
psql -v ON_ERROR_STOP=1 -f catalog_backup.sql extenddb_catalog
psql -v ON_ERROR_STOP=1 -f data_backup.sql extenddb
# Start the server and read every table, then
psql -c 'DROP DATABASE extenddb_catalog_before_restore' -c 'DROP DATABASE extenddb_before_restore' postgres
```

On a new PostgreSQL server (the old one lost with its databases) create the application role first: a dump holds no roles, and without it `createdb -O extenddb` fails, `role "extenddb" does not exist`. Give it the password that the catalog dump's `data_database_connection_string` row carries (`postgresql://extenddb:<password>@<host>:<port>/extenddb`), the one the config file's `[storage.postgres] connection_string` names as well: `psql -c "CREATE USER extenddb WITH PASSWORD '<password>'" postgres`. In a catalog with a key ring that row is encrypted and the dump no longer gives the password; take it from the config file's `connection_string`, which names the same role. That row also records the data database's host and port, and the server connects to the data database there. On a server at another address, point the config file's `connection_string` at it and, after the restore and before the server starts, set the row. For a catalog without a key ring (no `[auth.encryption] key_file`): `psql -c "UPDATE settings SET value = 'postgresql://extenddb:<password>@<new host>:<new port>/extenddb' WHERE key = 'data_database_connection_string'" extenddb_catalog`. For a catalog with a key ring, the row is encrypted under the data encryption key, so write it with `extenddb encryption-key set-data-connection`, which reads the new string on standard input and needs the KEK file on the new host (the [Encryption Key](#encryption-key) section). Without that the server connects to the old address: it fails to start once nothing answers there, and while the old server still answers, the tables created then keep their items in the old server's data database while the new catalog lists them.

The base backup steps below cover a PostgreSQL server whose only tablespaces are `pg_default` and `pg_global`, the two that every server has. Before the backup, run `psql -At -c 'SELECT spcname FROM pg_tablespace' postgres`. Go on only when it prints those two names and no other. For each other tablespace, `pg_basebackup -Ft` writes one more tar, named after the tablespace's object identifier (OID), and the restore below extracts only `base.tar`. The restored server links each other tablespace to its directory at the time of the backup. Where that directory is gone, its databases and tables do not come back. Where that directory remains, the server opens the files in it as they are now. On a server with another tablespace, use the dumps above, or follow PostgreSQL's own procedure, which extracts each tar into its tablespace's directory.

To back up without stopping the server, take a base backup. `init` creates both databases on one PostgreSQL server, and `pg_basebackup` copies that server as of one instant, so the two databases in the copy agree. The archive holds every database and role of that PostgreSQL server, with the write-ahead log that makes them consistent. It also holds the configuration files in the server's data directory: `postgresql.conf`, `postgresql.auto.conf`, `pg_hba.conf` and `pg_ident.conf`. A 147 MB archive took 3.0 s while a client wrote. The archive holds the catalog, so create it readable by its owner alone. The command writes `base.tar` and `backup_manifest` into a new directory. Go on only when it exits 0: a refused backup exits 1 and leaves no directory.

```bash
# Base backup, while the server runs, as a role with the REPLICATION attribute
umask 077
pg_basebackup -D /path/to/base-backups/$(date +%Y%m%d%H%M%S) -Ft -X fetch -c fast
```

To restore it, replace the data directory of the PostgreSQL server with the archive. This replaces every database and role of that server, and the configuration files in its data directory. Choose it only when you want all of them back. Stop the ExtendDB server and then the PostgreSQL server. Run the commands below as the operating-system user that runs PostgreSQL, on a PostgreSQL server of the same major version:

```bash
# Restore a base backup, with the ExtendDB server and the PostgreSQL server stopped
mv /path/to/pgdata /path/to/pgdata.before-restore
mkdir -m 0700 /path/to/pgdata
tar -xf /path/to/base-backups/<backup>/base.tar -C /path/to/pgdata
# Start PostgreSQL, then the ExtendDB server, and read every table
```

`/path/to/pgdata` is the server's data directory (`SHOW data_directory`). At its start PostgreSQL replays the write-ahead log of the archive, logs `consistent recovery state reached`, and accepts connections. Keep `/path/to/pgdata.before-restore` until the restored server has read every table.

The PostgreSQL documentation for `pg_basebackup` sets these requirements:

- The role that runs it is a superuser or has the `REPLICATION` attribute.
- The server's `wal_level` is `replica` (the default) or `logical`.
- `max_wal_senders` leaves a WAL sender free for the backup. The default is 10.
- `pg_hba.conf` allows a replication connection from your host. A line for database `all` does not match a replication connection; it needs `replication` in the database column. The `pgvector/pgvector:pg16` image allows replication connections from the loopback address only: a connection from the container's own non-loopback address failed with `no pg_hba.conf entry for replication connection from host`, and worked once a `host replication all <address>/32 scram-sha-256` line was added and the server reloaded its configuration.
- With `-X fetch`, the server must still hold all the write-ahead log written during the backup when the backup ends, or the backup fails and is unusable. Set `wal_keep_size` high enough for the log the server writes while the backup runs.

A bulk operation keeps its cursor in the catalog and the rows it wrote
beside the table's items. So restore the catalog and the data to the same
point. A `VACUUM INTO` copy of SQLite and a base backup of PostgreSQL each
hold the catalog and the data as of one instant. Two `pg_dump` runs taken
while a server runs hold them at two points. Take the dumps with every
server stopped, as above, or cancel every non-terminal operation first. See
the Upgrade Manual, Bulk Operations During Backup and Restore.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
