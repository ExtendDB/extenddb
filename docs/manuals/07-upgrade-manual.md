---
description: "Upgrading an ExtendDB deployment from one version to the next, with the catalog migrations each release requires."
---

# Upgrading

> See [NOTICE](https://github.com/ExtendDB/extenddb/blob/main/docs/NOTICE.md) for important disclaimers.

## Current Status

1.1.0 carries the same catalog migrations as 0.1.15 and 1.0.0, 1 to 12, adds no configuration key and writes backups in the format 1.0.0 reads. A catalog that 1.0.0 served is Current under 1.1.0, so a deployment on 1.0.0 stops its servers and starts the 1.1.0 binary with no `migrate` step, and a rollback to 1.0.0 starts the 1.0.0 binary on the same catalog and configuration (see the [Rollback Procedure](#rollback-procedure)). The answers that change are listed under [Behavior Changes by Release](#behavior-changes-by-release) with a `v1.1.0:` heading. Among them, Query refuses a malformed number in `ExpressionAttributeValues` before it looks the table up, and checks the types of its key condition values before it reads any item ([the v1.1.0 entry](#v110-query-checks-its-values-against-the-number-rules-and-the-key-schema)). On PostgreSQL, `extenddb catalog-check --fix` of 1.0.0 drops the data tables of live tables, and the 1.1.0 command does not ([the v1.1.0 entry](#v110-catalog-check-on-postgresql-names-the-data-tables-as-the-server-does-and---fix-keeps-live-tables)). Before upgrading a PostgreSQL deployment, check `PGHOSTADDR` and the `.pgpass` passwords that ExtendDB reads, since 1.1.0 reads them as libpq does ([the v1.1.0 entry](#v110-postgresql-connections-read-pghostaddr-hostaddr-and-pgpass-as-libpq-does-and-a-source-build-needs-rust-1940)). A deployment on 0.1.15 also takes the steps that the next paragraph gives for 1.0.0.

1.0.0 carries the same catalog migrations as 0.1.15, 1 to 12. A catalog that 0.1.15 migrated is Current under 1.0.0, so a deployment on 0.1.15 stops its servers and starts the 1.0.0 binary with no `migrate` step, and a rollback to 0.1.15 starts the 0.1.15 binary on the same catalog and configuration while the deployment has not run `extenddb encryption-key switch`. 1.0.0 also refuses to start on a catalog key that is not 32 bytes in base64 (0.1.15 started on one and failed every signed request), keeps the key in locked memory, and adds an optional KEK file outside the catalog (see [the v1.0.0 entry](#v100-the-catalog-key-is-checked-at-startup-and-kept-in-locked-memory-a-kek-file-is-optional)). On Cassandra, 1.0.0 reads and writes at `LOCAL_QUORUM` where 0.1.15 read many of its rows at `ONE`, so a request fails while fewer than a quorum of its keyspace's replicas are up, which at a replication factor of 2 means one replica down: use a replication factor of 3 before the upgrade (see [the v1.0.0 entry](#v100-cassandra-reads-and-writes-at-local_quorum)). The paragraphs below on catalog migrations 1 to 12, and on a rollback to 0.1.14 or an earlier release, are for a deployment on 0.1.14 or an earlier release. The notes on `[backup.store]` and on backups taken by 0.1.14 and earlier releases apply to every deployment.

This release versions the PostgreSQL, SQLite, Cassandra and MongoDB catalogs by a migration ledger and carries catalog migrations 1 to 14, which `extenddb migrate --list` prints. **Every deployment created by 0.1.14 or an earlier release runs `extenddb migrate --yes` once** before a server of this release starts on it, or starts that server once with `extenddb serve --migrate` ([Applying migrations at startup](#applying-migrations-at-startup)): by default a server refuses a catalog with pending migrations. Migration 1 brings the catalog of every earlier release to migration 1's schema, migration 5 drops `continuous_backups`, a table and on MongoDB a collection (see [Catalog 0.0.5](#catalog-005)), and migration 6 adds the backup catalog index and the restore job records ([below](#migration-6-the-backup-catalog-index)). Migration 7 adds the `stream_pending` table to the PostgreSQL data database, where a write stores its stream record until the record gets its sequence number after the write commits; it does not apply to the other backends. Migration 8 adds the `restore_progress` table to the PostgreSQL data database, where a store-backed restore records each data file it applied; it does not apply on the other backends either.

Migration 9, `warm_throughput`, adds a nullable `warm_throughput` column to the `tables` and `indexes` catalog tables on PostgreSQL, SQLite and Cassandra. It holds the `WarmThroughput` a client sets on a table or a global secondary index, which `DescribeTable` reports; nothing acts on the value (see [Differences from DynamoDB](../differences-from-dynamodb.md)). Tables created before the migration report the defaults for their billing mode. On MongoDB it changes nothing, since the catalog collections have no validator, and the ledger records it as not applicable. Migration 9 is breaking: to go back to a release without it, restore the backup taken before the upgrade (see [Rollback Procedure](#rollback-procedure)).

Migration 10, `account_metrics`, replaces the catalog's `metrics` table (on MongoDB, collection) with `account_metrics`, whose rows record the account they were recorded for. On SQLite, PostgreSQL and Cassandra the account is part of each row's key. Two accounts that each have a table of the same name now keep their own metrics rows, where before they wrote to one (see [Metrics carry their account](#v0115-metrics-carry-their-account-catalog-migration-required)). The rows of `metrics` are dropped, not copied: they carry no account, and the server keeps metrics for a day, so `/metrics` and the console dashboard show no history from before the upgrade. On Cassandra with `auto_snapshot` on (Cassandra's default), dropping `metrics` keeps a snapshot of it on disk; `nodetool clearsnapshot` removes it. Migration 10 is breaking: a server of an earlier release writes and reads `metrics`, so stop every server of an earlier release before running `extenddb migrate --yes`, and to go back restore the backup taken before the upgrade (see [Rollback Procedure](#rollback-procedure)).

Migration 11 rewrites the attribute names that a PostgreSQL deployment stores in its catalog, so that a name can hold U+0000. It does not apply to the other backends (see step 4 of the [general upgrade procedure](#general-upgrade-procedure)).

Migration 12, `unique_access_key_ids`, gives the MongoDB `access_keys` collection a unique index on the access key ID (see step 4 of the [general upgrade procedure](#general-upgrade-procedure)); it does not apply on the other backends.

1.2.0 adds migration 13, `escape_control_chars`, which re-encodes the item documents that a PostgreSQL deployment stored before it, so that a document can hold U+0000, and runs only with every server of an earlier release stopped (see v1.2.0: U+0000 in strings on PostgreSQL and MongoDB in [Behavior Changes by Release](#behavior-changes-by-release)). It does not apply on the other backends, where `extenddb migrate --yes` records it as not applicable. A deployment on 0.1.15, 1.0.0 or 1.1.0 runs `extenddb migrate --yes` once for it, on every backend.

Migration 14, `bulk_operations`, adds the bulk put items tables on PostgreSQL and SQLite; Cassandra and MongoDB record it as not applicable.

Migration 14 is breaking on PostgreSQL and SQLite. A 1.1.0 server refuses the migrated catalog (`AheadIncompatible`), so a rollback to 1.1.0 restores the backup taken before the upgrade. MongoDB and Cassandra record the migration as not applicable, and 1.1.0 serves their migrated catalogs with a warning.

Configure `[backup.store]` before the release that stops creating in-catalog backups. The [Backup and Restore manual](14-backup-and-restore.md) covers choosing and securing a store, the recovery figures, the restore drill, catalog-loss recovery and what to do with in-catalog backups. This section says what the upgrade changes. In this release, CreateBackup and RestoreTableFromBackup work as follows:

- On PostgreSQL, SQLite and MongoDB, CreateBackup writes to the configured store. There it is asynchronous, as on the service. The response is `CREATING`, and the backup becomes `AVAILABLE` when the upload ends. So a client that creates a backup and then deletes it has to poll DescribeBackup first. 0.1.14 and earlier releases returned `AVAILABLE`.
- Without a store, CreateBackup writes the in-catalog format and logs a deprecation warning that names `[backup.store]` on each call. A later major release's CreateBackup refuses without one.
- Cassandra writes the in-catalog format with or without a store.
- `kind = "disabled"` under `[backup.store]` keeps a deployment on the in-catalog format on purpose. CreateBackup still logs the deprecation warning on each call. `kind = "disabled"` is no longer needed to keep a deployment able to restore the backups it takes.
- A store-backed backup is listed, described, deleted and restored like any other. `RestoreTableFromBackup` of a backup in the configured store runs the restore job from the store on every backend (PostgreSQL, SQLite, MongoDB and Cassandra). In-catalog backups, those of 0.1.14 and earlier releases included, restore as before.

`extenddb backup migrate-legacy <arn>` or `--all` carries in-catalog backups into the configured store under their own ARNs (see the Backup and Restore manual's Legacy backups section). On SQLite, stop the server for it. On every backend, each backup and restore job answers `LimitExceededException` while it runs. It refuses a backup whose id has the 13-digit shape that 0.1.14 and earlier releases issued, which is every backup those releases took. It also refuses a backup with an item the item check refuses, and a SQLite backup taken before catalog 0.0.4. To carry such a backup forward, restore it and take a new backup of the restored table, which has a new ARN. Run `migrate-legacy --all` again after the last DeleteBackup of an in-catalog backup. It deletes what a stopped migration left under a deleted backup's prefix, and then the deleted backup's record. The release that removes the in-catalog reader refuses its migration while such a record, whose backup id has the 14-digit shape, remains.

An S3 store needs `spool_path` set on every backend except file-backed SQLite, where it defaults to `backup-spool/` beside the database file. The restore downloads into that directory, which must be a directory of its own, not the database directory. A filesystem store needs no spool.

Migration 8 adds the `restore_progress` table to the PostgreSQL data database. Run `extenddb migrate --yes` before you start the new binary. If you restore the PostgreSQL data database from a dump taken before migration 8, run `extenddb migrate --yes` again. That dump has no data table for the target of a store-backed restore that was running. The reconciler marks such a restore `FAILED` and removes its target, so run the restore again.

If a store-backed restore whose server stopped has no recorded progress, the reconciler starts it again from its first data file. It marks the restore `FAILED` as `target_not_empty` only when the target holds more items than the backup. To restore that backup again, run `extenddb backup remove-target --account <account> <table>`. It removes the target and its record (see the admin guide's [backup store section](05-admin-guide.md#backup-store-and-the-extenddb-backup-commands)). `backup remove-target` writes the catalog, so on SQLite stop the server for it, as for `purge`.

A rollback to 0.1.14 or an earlier release restores the catalog from the pre-upgrade backup (see [Migration 6](#migration-6-the-backup-catalog-index)), so a store-backed restore in flight loses its job record. A binary of those releases resumes no restore. Quiesce restores before a downgrade.

On file-backed SQLite, an absent `[backup.store]` section is a filesystem store at `backups/` beside the database file, created `0700` at startup. That root must be owned by the extenddb user, with mode `0700`. Each directory above it must be owned by root or by that user, with no write access for group or others. A directory that carries the sticky bit can be writable by group or others.

- A default root can break this rule, for example when the database file is in a group-writable directory. Its `extenddb-store.json` can also name another catalog, for example after `destroy` and `init` re-created the catalog under the old root. In both cases the server logs a warning at startup: `backup store: the default root ... failed its check`. It leaves the store unconfigured, not unhealthy. So the upgrade never stops a server that never configured backups, and CreateBackup keeps working on it. `kind = "disabled"` silences this warning. The same root configured explicitly is a startup error or an unhealthy store.
- The warning applies only while the catalog has no backup rows for the default root. That is the case after an upgrade, on a new deployment, and on a catalog re-created by `destroy` and `init`. Once a server has written rows for it, the default root is handled as a configured one. Its backups then never vanish behind a warning. A failed identity check is then an unhealthy store, reported on `/health`. A root that can no longer be opened is a startup error.

More than one server on one catalog is not supported in this release. Instances that share a catalog must still share one store root, as the Backup and Restore manual's [Configuration](14-backup-and-restore.md#configuration) section says. The admin guide's `[backup.store]` section describes the store checks.

`extenddb destroy` leaves the store, and `extenddb backup purge --confirm` deletes its backups. A catalog re-created with `init` finds the old root's `extenddb-store.json` naming the old catalog. The store is then unhealthy until `extenddb backup sync --adopt-store` makes the new catalog its owner. On file-backed SQLite with the default root, the server logs the warning above instead, and the store stays unconfigured. The Backup and Restore manual's [The catalog is lost and re-created](14-backup-and-restore.md#the-catalog-is-lost-and-re-created) section gives the procedure.

A backup that 0.1.14 or an earlier release took can restore without its global and local secondary indexes: a SQLite backup taken by 0.1.14 records only the table's key schema and attribute definitions, and its restore creates the table with its items and no index. Take a new backup of each table after upgrading to 0.1.15 or later, and keep the earlier backups for their items only. `extenddb backup migrate-legacy` refuses these backups on their ids, which have the 13-digit shape that 0.1.14 and earlier releases issued, so a restore and a new backup is also their way into the store.

The [general upgrade procedure](#general-upgrade-procedure) gives the sequence. The [version history](#version-history) records the catalog versions of 0.1.14 and earlier and what those binaries print, and [Behavior Changes by Release](#behavior-changes-by-release) what each release changes in behavior.

This page covers a server built from source ([General Upgrade Procedure](#general-upgrade-procedure)) and a deployment running the published container images ([Upgrading a container deployment](#upgrading-a-container-deployment)). For installing either, see [Install from source](../install-from-source.md), [Docker Compose with PostgreSQL](../local-dev-docker-compose.md) and [Development image](../dev-image.md).

## How Catalog Upgrades Work

### The Migration System

Every backend shares one numbered list of catalog migrations, in `crates/storage/src/migrations/registry.rs`. For each id a backend declares the body it runs in each of its stores, a SQL file under `crates/storage-<backend>/migrations/` or code, or why the id does not apply to it. `extenddb migrate --yes` applies the pending bodies in id order, catalog store first, and commits each body with a row in that store's ledger, the `extenddb_migrations` table: the id, name, kind, checksum, notes, time, and the release that applied it. On PostgreSQL the catalog database and the data database each have a ledger; on SQLite the database file has one. On MongoDB the bodies are code, and the catalog database and the data database each have a ledger collection: there a body's requests are each safe to send again, and its ledger row and, in the catalog, the `catalog_version` row commit in one transaction after the body, so a migrator stopped part way runs the body again. On Cassandra the bodies are CQL files and code, and the catalog keyspace and each account keyspace have a ledger table. Cassandra has no transactions: every statement of a body is safe to send again and a body's ledger row is written after it, so a run that stopped or failed part way, for example with `no answer within 20 s` from a loaded node, finishes when `migrate --yes` runs again.

The catalog's version is the highest id such that it and every lower id are recorded in every store its bodies touch. The `catalog_version` row in `settings` holds the same integer, written with each catalog row, for tools that read it; on Cassandra a stopped run can leave it one ahead of the ledger, or one behind after migration 1's last account keyspace, until `migrate --yes` runs again. The `schema_history` tables of PostgreSQL catalogs that 0.1.14 or an earlier release created stay in place and are not read.

Running `extenddb migrate --yes` on an up-to-date catalog changes nothing.

### The Catalog Status

`serve`, `migrate` and `verify` read the catalog's status from the ledgers, take no lock to do it, and act on it with the same exit codes:

| Status | Meaning | `serve` | `migrate` | `migrate --yes` | `verify` |
|--------|---------|---------|-----------|-----------------|----------|
| Current | Every migration this binary carries is recorded | serves | 0 | 0 | 0 |
| Behind | Migrations are pending | 3; applies them and serves under `catalog_upgrade = "apply"` or `--migrate` | 3 | applies them, 0 | 3 |
| AheadCompatible | The catalog has migrations this binary does not know, all additive | serves, with a warning | 0 | 0 | 0 |
| AheadIncompatible | The catalog has a migration this binary does not know that is breaking | 4 | 4 | 4 | 4 |
| NeedsAttention | A pending migration found data that a person must fix; each item is named | 5 | 5 | 5 | 5 |
| Changed | A recorded checksum differs from this binary's body | 5 | 5 | 5 | 5 |
| WrittenByOlderRelease | A release before 0.1.15 wrote to the catalog after it was migrated | 5 | 5 | 5; `--yes --reconverge` repairs it | 5 |
| Uninitialized | Not a catalog; `extenddb init` creates one | 1 | 1 | 1 | 1 |

Exit status 6 means the migration lock, or a running server, was still held when `--lock-timeout` ran out (for `serve`, `[server] catalog_upgrade_lock_timeout`), or that a migration held the lock when `serve` registered; run the command again once it is free. Every refusal prints the command that resolves it. A dev build's `serve` applies a Behind catalog at startup instead of refusing it, because `apply` is a dev build's default, and creates a catalog in a missing or empty database file. `serve` has the same codes in daemon mode, which is the default, and with `--foreground`: [Exit codes of serve](#exit-codes-of-serve) gives the one case where they differ.

`verify` also checks the connection to the data database. When that check fails, `verify` exits 1 on a Behind catalog instead of 3, because `migrate --yes` cannot apply the pending migrations while the data database cannot be reached. It still exits 4 or 5 for the statuses that need a person.

A migration is additive when the previous release serves the catalog correctly with it applied, and breaking otherwise. Migrations 1 to 7 and 9 to 14 are breaking. Migration 8 creates a table in the PostgreSQL data database that the previous release never reads; on PostgreSQL it is declared breaking only because the job that proves an additive declaration against the old binary does not yet exist (CONTRIBUTING, step 4 of adding a migration), and on SQLite, MongoDB and Cassandra it does not apply (`migrate --list` prints it as not applicable, and `migrate` counts it as additive). Do not run a server of 0.1.14 or an earlier release against a migrated catalog. A binary of those releases that writes to a migrated catalog (its `migrate --yes`, or a SQLite dev server) leaves it WrittenByOlderRelease. `migrate --yes --reconverge` repairs it by running the convergent migrations again. Migration 2, which rewrites stored policies, migration 11, which rewrites stored attribute names on PostgreSQL, and migration 13, which re-encodes stored strings on PostgreSQL, are not convergent: the repair skips them and prints a line for each that says so (see the v0.1.14 notes below).

### Migration 6: the backup catalog index

A backup of a table that holds an `N` value the wire did not validate, or an attribute name over the limit, fails on the store-backed path where 0.1.14 and earlier releases backed it up. Four write paths stored such a value (`1E126`, `abc`) unvalidated (#618: BatchWriteItem, TransactWriteItems, UpdateItem on an absent item in the key it creates, ImportTable), UpdateItem and a TransactWriteItems Update of releases before #433 stored an attribute name over 65,535 bytes unchecked, and the store-backed job validates every item with the rule the restore applies, so no backup that no restore can load is reported `AVAILABLE`. This meets file-backed SQLite without a `[backup.store]` section (the defaulted root) and any deployment once a store is configured. The client sees `CREATING` and then `BackupNotFound`; the reason reaches the operator only: `extenddb backup list --failed` prints the FAILED row with the count of refused items and the first one, and the server log names each refused item's key and attribute path beside the backup ARN (up to 1,000 per backup), which a tenant's support case can cite (every tenant-supplied text in the line is written as a JSON string's content, control characters and the Unicode line separators U+0085, U+2028 and U+2029 escaped, so a newline or a line separator in an attribute name or a number value cannot forge a second log record). The way out is to rewrite or delete each named item through the wire, which validates the value (an item whose key itself holds such a number cannot be rewritten or deleted through the wire, since a PutItem or a DeleteItem with that key is refused; #982 tracks a way to remove it); the in-catalog create of a server without a store still backs such a table up.

Migration 6 adds the catalog index of backups kept in a backup store, turns each restore registration into a restore job record, adds the maintenance claim record (`backup_maintenance`) and writes the catalog's random id (`settings.catalog_id`). On SQLite and PostgreSQL the index is the `backup_index` table and the job record is new columns of `table_restores`; on MongoDB the index is the `backup_index` collection and the job record a `restore_job` field of each restore target's `tables` document; on Cassandra the index is new columns of `backups_by_arn` and the `backup_index_by_status` table, and the job record new `restore_*` columns of `tables`. Stop every server built before this migration before running `extenddb migrate --yes`: such a server neither reads the index nor marks the restore registrations it writes, so a restore it ran during the upgrade would be owned by nobody. A restore in flight at that stop is left as a RUNNING job record whose owner is dead; the first reconciler pass of the new server (within `backup.reconcile_interval_secs`, default 60 s) marks it FAILED and removes its CREATING target, so the name is free again and the table has to be restored anew. On Cassandra the backfill reads `tables` with a filtered scan and writes each registration with a lightweight transaction, which takes seconds on a catalog of ordinary size. On Cassandra and MongoDB, which have no transaction around a body, every write of the migration is safe to send again: a `migrate --yes` that fails part way leaves migration 6 unrecorded, `serve` keeps refusing the catalog, and the next `migrate --yes` runs the body again and finishes.

A rollback to 0.1.14 or an earlier release needs two things: the catalog restored from the pre-upgrade backup (a binary of those releases does not read the migration ledger: on PostgreSQL, `serve --foreground` of 0.1.14 and of 0.1.10 on a catalog that 0.1.15 created stops with exit status 1 and `invalid catalog version '12'`), and the `[backup]` section removed from the configuration file, which that binary refuses as an unknown field before it reaches the catalog (`unknown field 'backup'`). The pre-upgrade backup predates every backup this release wrote to the store, so a restored catalog has no `backup_index` row for them while the store keeps their bytes under its root; that binary serves neither (it does not read the store). After the upgrade is run again, `extenddb backup sync --adopt-store` gives them rows: the store's identity file names the pre-rollback catalog, so the re-upgraded catalog finds the store owned by another catalog until the command makes it the owner (on SQLite's default root the server instead logs a warning and leaves the store unconfigured, so `/health` has no `backup_store` component until then), and the command then adopts every backup under the root. On SQLite `backup sync`, with or without its options, takes the serve lock as `backup purge` does, so the server is stopped while it runs; on PostgreSQL, MongoDB and Cassandra it runs beside the servers under the maintenance claim. In-catalog backups taken after it are lost with the rows, as before. A backup that `migrate-legacy` carried into the store after the upgrade has its bytes under the root like any other backup this release wrote, and `backup sync --adopt-store` adopts it.

### The switch to a KEK file: rollback

A deployment that moved its stored secrets under a key-encryption key (KEK) file with `extenddb encryption-key switch` (the admin guide's [Encryption Key](05-admin-guide.md#encryption-key) section) has no `encryption_key` row in its catalog: the switch deleted it, and the catalog holds the data encryption key wrapped under the KEK in the `encryption_key_ring` row instead. The change adds no catalog migration, and a deployment that keeps the catalog key needs no `migrate --yes` run for it. A binary of 0.1.15 or an earlier release started on a switched catalog refuses with `MissingEncryptionKey`. On PostgreSQL it stops before that, because the switch also encrypted the `data_database_connection_string` row: the 0.1.15 server exits 1 with `the catalog's data_database_connection_string row is not a PostgreSQL URL`. To run such a binary again, restore a catalog copy taken before the switch, which holds the catalog key; every catalog write since that copy is lost, and on Cassandra this manual has no tested rollback. Also delete `[auth.encryption]` and any `EXTENDDB__AUTH__ENCRYPTION__KEY_FILE` override from the configuration: that binary refuses an unknown field in `[auth]`, as it refuses `[backup]` above. The locked key store and the signing-key cache change no stored byte, so they need no rollback step.

1.0.0 and later releases serve a switched catalog with the same `[auth.encryption]` section, so a rollback from 1.1.0 to 1.0.0 needs none of these steps.

A SQLite dev image of 0.1.15 or an earlier release started on a switched catalog writes a new `encryption_key` row into it and serves with that key, so every request signed with a credential under the DEK fails with HTTP 500. A server of this release then refuses to start on that catalog, and `extenddb encryption-key switch --key-file <path> --accept-catalog-key --yes`, run with a configuration that does not set `key_file`, re-encrypts the secrets under the DEK and deletes the row.

## Writing a New Migration

Writing a catalog migration is contributor work. The procedure, with a worked example and the tests to run on each backend, is in the [catalog migration section](https://github.com/ExtendDB/extenddb/blob/main/CONTRIBUTING.md#adding-a-catalog-migration) of `CONTRIBUTING.md` in the repository root. `extenddb migrate --list` prints the migrations the binary carries, with each one's kind on its backend.

## General Upgrade Procedure

For releases that include catalog changes. An upgrade from 0.1.14 or an earlier release to 1.1.0 takes every step. From 0.1.15 or 1.0.0, step 4's `migrate` prints `Up to date` and exits 0, and `migrate --yes` changes nothing. From 0.1.15 or an earlier release, before step 1, check the catalog key as [the v1.0.0 entry](#v100-the-catalog-key-is-checked-at-startup-and-kept-in-locked-memory-a-kek-file-is-optional) describes: `migrate` and `verify` do not check it, and `serve` refuses one that is not 32 bytes. On Cassandra, from 0.1.15 or an earlier release, before step 1, raise each keyspace with a replication factor below 3 as [Keyspace replication](../cassandra-setup.md#keyspace-replication) describes ([v1.0.0](#v100-cassandra-reads-and-writes-at-local_quorum) reads and writes at `LOCAL_QUORUM`). From 1.0.0 neither check is needed: 1.0.0 already refuses such a key and reads and writes at `LOCAL_QUORUM`. On PostgreSQL, from any release, before step 1, make the checks that [the v1.1.0 entry](#v110-postgresql-connections-read-pghostaddr-hostaddr-and-pgpass-as-libpq-does-and-a-source-build-needs-rust-1940) lists under **Before upgrading**. The names below in angle brackets are the ones chosen at `extenddb init`: `<catalog-db>` and `<data-db>` (`--catalog-db`, `--data-db`; defaults `extenddb_catalog` and `extenddb`) and `<owner>`, the application role (`--extenddb-user`, default `extenddb`). `<admin>` is the PostgreSQL role `init` connected as (`--pg-user`).

1. **Stop the server, and confirm it is down**

   `extenddb stop` reads the PID file `<run_dir>/extenddb-<port>.pid` that the daemon writes, with the `run_dir` and port of its `--config` file. `--port` gives another port, and without a config file that it can read, the port is 18443. So it stops nothing and exits 1 for a server started with `serve --foreground` without `--write-pid-file`, which writes no PID file. With the config file of another server, it stops that server. Run as a user other than the one that started the server, it may report the server as not running. Stop the server through whatever runs it: `sudo systemctl stop extenddb` for the Deployment Guide's systemd unit, the container runtime for a container, otherwise `extenddb stop --config extenddb.toml`. Start it again the same way at the end of the procedure.

   The exit status of `extenddb stop` does not show whether the server is down, so confirm with `extenddb status` before you back up, migrate or touch a file. The block below runs in a subshell, so it reports and stops without closing your shell when the server still answers. `extenddb status` connects to 127.0.0.1 on the port that the config file and the `EXTENDDB__` variables of your shell give. It reports `is not running` for a server that listens on another port. Such a server can be one started with `--port`, one whose `EXTENDDB__SERVER__PORT` variable your shell does not have, or a container that publishes another port. Give such a server's port with `--port`, which `extenddb stop` and `extenddb status` both take. For a server whose `bind_addr` is another address, or one on another host, confirm the stop through whatever runs it instead.

   `extenddb status` sees only the listener. The server closes its listener when its shutdown starts, then keeps its database open while it drains requests, backup jobs and workers. A server of 0.1.15 or a later release takes up to 76 s for this. An earlier release sets no overall limit. So `is not running` can come while the process still runs, and the checks below wait on what the process holds.

```bash
(
extenddb stop --config extenddb.toml
{ extenddb status --config extenddb.toml || true; } | grep 'is not running' >/dev/null \
  || { echo 'server not confirmed stopped; stop it through whatever runs it' >&2; exit 1; }
)
```

   On PostgreSQL, also count the sessions of `<owner>` on the two databases. The count does not depend on the port, and it covers servers on other hosts. The block below repeats the count for up to 90 s. It exits 1 at once when `psql` fails, and after 90 s unless the count reaches `0`:

```bash
(
n=; for i in $(seq 90); do
  n=$(psql -h <host> -U <admin> -At -c "SELECT count(*) FROM pg_stat_activity WHERE datname IN ('<catalog-db>', '<data-db>') AND usename = '<owner>'" postgres) || exit 1
  [ "$n" = 0 ] && break; sleep 1
done
[ "$n" = 0 ] || { echo 'database sessions still open after 90 s' >&2; exit 1; }
)
```

   On SQLite, a server of 0.1.14 or a later release holds an exclusive lock on `<database>.lock` beside the database while it runs. The lock does not depend on its port, and the server leaves the file in place when it stops. On Linux, run `test -e /path/to/extenddb.sqlite.lock && flock -w 90 /path/to/extenddb.sqlite.lock true`. It waits up to 90 s for the lock and exits 0 once no ExtendDB process holds it. It exits 1 when the wait ends with the lock still held, and when the path names no lock file: check the path then. A server of 0.1.13 or an earlier release takes no lock, so this check does not apply to it. For such a server, and on Cassandra and MongoDB, check through whatever runs the server that its process is gone, for example with `ps`. If you cannot, wait 90 s after the status check. A server of 0.1.14 or an earlier release can take longer.

2. **Back up the databases** (PostgreSQL; for SQLite see [SQLite](#sqlite) below, for Cassandra see the [rollback procedure](#rollback-procedure))

```bash
umask 077
d=$(date +%Y%m%d)
pg_dump -h <host> -U <admin> <catalog-db> > catalog_backup_$d.sql \
  && pg_dump -h <host> -U <admin> <data-db> > data_backup_$d.sql \
  && test -s catalog_backup_$d.sql && test -s data_backup_$d.sql && echo "both dumps written"
```

The catalog dump holds the encryption key and the application role's password, or, for a deployment on a KEK file, the wrapped data encryption key and the encrypted connection string row, so `umask 077` creates both files readable by their owner alone.

`pg_dump` refuses to dump a server of a newer major version than itself ("aborting because of server version mismatch"), exits 1 and leaves its file empty; use the client of the server's version. Go on only when the command prints "both dumps written": `psql` restores an empty file without an error.

3. **Build the new version**

```bash
git pull
cargo build --release
```

4. **See what is pending, then apply it**

```bash
extenddb migrate --config extenddb.toml
extenddb migrate --config extenddb.toml --yes
```

The server can apply them instead: start it in step 6 with `extenddb serve --migrate --config extenddb.toml`, which applies the pending migrations as `migrate --yes` does before it serves, and run the `verify` of step 5 once it has started ([Applying migrations at startup](#applying-migrations-at-startup)).

`migrate` connects as the application role in the config file, which does all the schema work. On PostgreSQL that role must own every table, view and sequence in the public schema of both databases, and may create tables there, as it does after `init`. A catalog restored by another role (for example from a `pg_dump --no-owner` dump loaded by an admin) is not owned by it, and such a dump carries no grants, so the role cannot read the restored tables either: the preview, `verify` and `migrate --yes` exit 1 with the database's `permission denied for table settings` followed by the catalog database's note. The data database's name is a row of the catalog's `settings`, which the role cannot read, so the commands do not guess it and print a line saying so after the note. Run the catalog database's statements first, and the next run prints the data database's note, or pass `migrate --data-db <name>` to see both notes at once. When the role can read the tables but does not own them, the preview and `verify` print a note per database, and `migrate --yes` refuses with exit status 1 before it takes the lock, printing one note per line. Each note names the objects the role does not own, with their owners, and the statements to run in that database, numbered in the order they run, each with the role that runs it. For each owner a `DO` block, run by that owner or by a superuser, changes the owner of that owner's objects with `ALTER ... OWNER TO` and of nothing else. Where no superuser exists, as on a managed service, PostgreSQL lets an owner give an object only to a role it is a member of, and only when that role may create objects in the object's schema. Call the role that owns the restored objects `<restoring role>`. When it is not a superuser, the note first prints `GRANT "<owner>" TO "<restoring role>"`, run by an administrator that may grant the application role (on PostgreSQL 16, a role with `ADMIN OPTION` on it, which the role that created it holds; the application role cannot grant itself to `<restoring role>`). Then it prints `GRANT CREATE ON SCHEMA public TO "<owner>"` when the application role may not create tables there, run by the public schema's owner, then the `DO` blocks, and last `REVOKE "<owner>" FROM "<restoring role>"`, which takes back the membership the `DO` blocks needed. Skip that last statement if `<restoring role>` was already a member of `<owner>`. A superuser can run every statement as printed. The note does not use `REASSIGN OWNED BY`, which would also give the role the old owner's other databases and its objects in other schemas. A migration that still fails on a privilege (`must be owner of table ...`) stops, commits nothing in that database, and prints the same note. `--pg-user <admin>`, with the password in `EXTENDDB_PG_PASSWORD`, names an admin role for one step only, creating the pgvector extension in the data database, on that database's server; without it `migrate --yes` reports whether pgvector is available and goes on.

`migrate` finds the data database through the name `init` recorded in the catalog's `settings` (`data_database_name`), and connects to it with the connection string `init` recorded beside it (`data_database_connection_string`), which the server connects with. A catalog that has no recorded name falls back to the catalog database name without its `_catalog` suffix. `--data-db <name>` overrides both and uses that database on the recorded connection string's server. When the two rows name different databases and `--data-db` is not given, `migrate`, `verify` and `serve` refuse with exit status 1 and name both; correct the row that is wrong.

The PostgreSQL commands and `serve` work through PgBouncer in transaction mode and in session mode: no session sets a parameter at login other than `application_name`, which PgBouncer passes on to the server, and every other setting is sent inside the transaction that needs it, except `default_transaction_isolation`. Behind PgBouncer in transaction mode, keep the role's and the database's `default_transaction_isolation` at `read committed`, as [Transaction isolation](11-deployment-guide.md#transaction-isolation) in the deployment guide describes.

`migrate --yes` finds running servers through the key each one holds on the catalog database while it serves. In two layouts the key does not match the servers that run, and stopping every server before the upgrade (step 1) covers both:

- Behind PgBouncer, the TCP keepalives the serving session sets (30 s) run on the database's connection to PgBouncer, which stays up when a serving host dies. The database keeps that host's key until PgBouncer closes the dead host's connection, which PgBouncer's own keepalive settings decide: by default the operating system's, two hours idle on Linux. Until then `migrate --yes` exits 6 naming the dead server. Set `tcp_keepalive = 1`, `tcp_keepidle = 10`, `tcp_keepintvl = 5` and `tcp_keepcnt = 4` in PgBouncer's `[pgbouncer]` section for the same 30 s, or end the session with `SELECT pg_terminate_backend(<pid>)` on the pid `migrate` names.
- After a failover of the catalog's server, the new primary holds no server's key, while a server that served through the old primary goes on serving through connections that reconnect to the new primary, until it counts its key as lost, at most 30 s after its last renewal, and registers again on the new primary. A `migrate --yes` in those 30 s does not see that server. Wait 30 s after a failover before you run `migrate --yes`, or stop the servers first.

A server notices at its next renewal, within 15 s, that the database ended the session holding its key: a restart or failover of the catalog's server, `SELECT pg_terminate_backend(<pid>)`, or a pooler that closed the connection. From then on it answers each new request, `/health` included, with `ServiceUnavailable` (HTTP 503), which the AWS SDKs retry, lets the requests already running finish, and stops its background workers, aborting the ones still running after 5 s. Work that requests started in the background goes on until it ends or the server exits: a RestoreTableFromBackup's item copy on every backend, an UpdateTimeToLive backfill on Cassandra and PostgreSQL, and a GSI or vector index build on PostgreSQL. It tries to register again on a new session at once and then every second, and once it holds the key and the catalog's status is the one it started with, it starts its background workers again and serves. When a migration holds the migration lock or waits for the servers to stop, when the status changed, when 30 s pass without a registration, or when a background worker could not be stopped, the server stops the way SIGTERM stops it, finishing the requests in flight and removing its PID file, and exits 1. Until the renewal that finds the session gone, the server serves as before, so a `migrate --yes` that was waiting for the servers can start beside it in those seconds: stop every server before you migrate, as the steps above say.

The two transactions that hold the keys, the server's registration and the migration lock, turn off `idle_in_transaction_session_timeout` for themselves, and `transaction_timeout` on PostgreSQL 17 and later, so a role or database setting of either does not end them. PgBouncer's `idle_transaction_timeout` is a setting of PgBouncer, which a transaction cannot change. Each holder runs `SELECT 1` every 15 s, so set `idle_transaction_timeout` to 0, its default, or to 30 s or more. A value under 15 s closes the server's connection between two renewals, and the server then registers again every time. Each time it also stops its background workers and starts a new set, and each worker waits its interval before its first run, so a worker whose interval is longer than the 15 s between two renewals never runs: among them the TTL scan (60 s), the table size refresh (300 s), and the idempotency token and stream record cleanups (600 s and 3600 s).

On PostgreSQL, migration 11, `attribute_name_escape`, rewrites the stored documents that carry attribute names. DynamoDB accepts U+0000 in an attribute name, and PostgreSQL `jsonb` cannot hold it. So a server of this release stores U+0000 in these documents as U+0001 U+0001, and U+0001 as U+0001 U+0002. It reverses the change when it reads them. Earlier releases stored the documents as written. In such a document, a name that holds U+0001 followed by U+0001 or U+0002 would read back as another name. A table keyed on that name would no longer find its items. Migration 11 applies the escape once to each document that holds U+0001 and leaves the others as they are. The documents are `tables.key_schema`, `tables.attribute_definitions`, `indexes.key_schema`, `indexes.projection`, `backups.key_schema`, `backups.attribute_definitions`, `backups.vector_indexes`, `backup_definitions.definition`, `vector_indexes.vector_attribute`, `vector_indexes.search_schema`, `vector_indexes.projection` and `backup_index.source_table_details_json` in the catalog database, and `gsi_pending.index_context` in the data database, which holds the index updates a stopped server left queued. Items are not rewritten. `migrate --yes` prints a note for each column it rewrote, for example `tables.key_schema: 1 document rewritten`, and the ledger keeps the notes. Each database's body commits in one transaction with its ledger row. A second run would change the names written since the first, so migration 11 is not convergent: `migrate --yes --reconverge` skips it. Migration 11 does not apply to SQLite, Cassandra and MongoDB. SQLite and Cassandra store these documents as JSON text, where U+0000 is the six characters `\u0000`, and MongoDB's BSON strings hold U+0000.

On MongoDB, `migrate` connects with the connection string in the config file, which the server uses too. A user with the `readWrite` role on `extenddb_catalog` and on `extenddb_data` and no other role can run `init`, `migrate --yes`, `verify` and `serve`. `migrate --yes` takes the migration lock, a document in the catalog's `settings` collection, and then waits for the registration every running server keeps in the catalog's `extenddb_servers` collection, and after `--lock-timeout` exits 6 naming each server's host and pid. A server renews its registration every 5 s, and every second after a renewal failed, and deletes it when it stops, once every background worker has ended (it leaves it to expire when one could not be stopped); a server that was killed leaves it until it expires, at most 45 s after its last renewal. A server whose registration was deleted, or that has not renewed it for 30 s, for example because the primary stopped answering, answers new requests with `ServiceUnavailable` and registers again, as a PostgreSQL server does after its session ends (above): it serves again once it holds a new registration and the catalog's status is the one it started with, and it stops with exit 1 when a migration holds the lock, when the status changed, or when 30 s pass without a registration. The lock and the registrations expire by the clock of the replica set's primary, so keep the clocks of its members in sync with NTP. Migration 1 deletes the `resource_tag_migration` settings document in the transaction that records its catalog step, so a 0.1.14 server refuses the migrated catalog, and a run that fails before that transaction leaves the document in place. 0.1.12 and 0.1.13 servers read neither that document nor the catalog version, so they start on a migrated catalog and serve it: do not run them against it. To go back to 0.1.14 or an earlier release, restore the backup taken before `migrate --yes`. The `migrate` of those releases on a migrated catalog reports a pending change, and its `--yes` writes the settings document back; this release's status then reports the catalog as written by an older release, and `migrate --yes --reconverge` repairs it.

On MongoDB, migration 12 gives the catalog's `access_keys` collection a unique index on `access_key_id`; PostgreSQL, SQLite and Cassandra key their `access_keys` table by that ID. Before migration 12, every import of an access key stored a document, also under an access key ID that another document held. A credential lookup read the first of those documents its query plan met: the first in the collection's natural order when the plan scans the collection forward, as it does with no index on `access_key_id` and no query settings for the lookup's query. A delete of the key deleted one of them, so a key imported more than once still authenticated after a delete and was still listed among the user's access keys. Where one user holds every document of an ID, the migration keeps the document a credential lookup reads, deletes the others, and records a note that names the ID and the `_id` of each document it kept and deleted, which `verify` prints. To find that document, it asks the server for the lookup's query plan for each such ID. When the plan scans the collection forward, the migration keeps the first document in natural order; with any other plan, such as one through an index on `access_key_id`, it sends the lookup's own query. It also prints a warning with the same names before each delete, because a `migrate --yes` that stops after its deletes and before the index exists records no note when it runs again. A key that was imported twice and then deleted once before the upgrade has one document left, from the later import: no note names it, and it authenticates with the secret of that import. After the upgrade, review each user's access keys and delete any the user had deleted before.

Migration 12 cannot decide what to keep when the documents of an ID belong to more than one user, when two or more documents have no access key ID or share one that is not a string, or when a document's access key ID is an array, which a credential lookup reads for each ID in it. Then the preview, `verify` and `migrate --yes` exit 5, change nothing, and name each document with its `_id`, account, user and creation time, with the `_id` a credential lookup reads for an ID of more than one user. In `mongosh`, delete or correct the documents as the output says, with the command it prints, then run `migrate --yes` again. The index build commits once a majority of the replica set's data-bearing voting members have built it, so it does not wait for a member that is down.

An index that an operator adds to `access_keys`, other than the unique index `access_key_id_1` that the next paragraph creates, can make the index build fail. On `mongo:7` and `mongo:8.0` replica sets, a non-unique index named `access_key_id_1` made `migrate --yes` exit 1 with the server's error. A unique index on `access_key_id` under another name also made it exit 1. When the build fails, the run has already deleted the extra documents of each ID that one user holds. Only its warnings name them, so keep its output. With either index dropped, the next `migrate --yes` applied migration 12.

Migration 12 groups the documents of `access_keys` in one request, and the runner gives each request 10 s. On a local `mongo:7` replica set, the preview took 8 s on a collection of 1 million keys, and on a collection of 2 million the preview, `verify` and `migrate --yes` stopped after 10 s with `no answer within 10 s`. On a collection that large, delete the extra documents and create the index in `mongosh`, which sets no such limit. This command lists each access key ID stored more than once, with its owners: `db.getSiblingDB("extenddb_catalog").access_keys.aggregate([{ $group: { _id: "$access_key_id", n: { $sum: 1 }, owners: { $addToSet: { account: "$account_id", user: "$user_name" } } } }, { $match: { n: { $gt: 1 } } }], { allowDiskUse: true })`. For an ID of more than one user, delete each document that is not the key owner's, as above. For an ID of one user, keep the document that `findOne({ access_key_id: "<ID>" })` returns, which a credential lookup reads, and delete the others. No note records these deletes. Then create the index with `db.getSiblingDB("extenddb_catalog").access_keys.createIndex({ access_key_id: 1 }, { unique: true }, "majority")`, which fails with a duplicate key error that names an ID while one is still stored more than once. Once the index is built, migration 12 reads only the documents whose access key ID is an array. While the build runs, migration 12 groups every document, so run `migrate --yes` after the command returns.

On Cassandra, `migrate` connects as the role the config file names, which the server connects as too. `--cassandra-user <role>` connects as another role, with its password in `EXTENDDB_CASSANDRA_PASSWORD` or `--cassandra-pass`; a wrong password is reported as a connection timeout. Migration 1 adopts a catalog that 0.1.14 or an earlier release created: it keeps every setting except the `resource_tag_migration` row, which it deletes, and records itself in a ledger in the catalog keyspace and in every account keyspace. On a cluster that runs `CassandraAuthorizer`, `init` grants the application role SELECT, MODIFY, CREATE and ALTER on the catalog keyspace, those four and DROP on the default account's keyspace, and CREATE ON ALL KEYSPACES, which CreateAccount needs to create a keyspace per account and which also lets the role create tables in every keyspace on the cluster; a run of `migrate --yes --cassandra-user <role>` that creates a missing account keyspace grants the application role the five permissions on it. The `init` of 0.1.14 and earlier granted the application role nothing, so a deployment created before 0.1.15 on such a cluster needs the statements below before `migrate`. `migrate --yes` takes the migration lock, a row in the catalog's `settings` table written by lightweight transactions, and then waits for the registration every running server of this release keeps in the catalog's `extenddb_servers` table, and after `--lock-timeout` exits 6 naming each server. A server renews its registration every 5 s, and every second after a renewal failed, and deletes it when it stops, once every background worker has ended (it leaves it to expire when one could not be stopped); a server that was killed leaves it until it expires, at most 45 s after its last renewal. A server tries its renewals for 30 s after the last one that succeeded, so it keeps serving through an outage of 25 to 30 s, depending on when the outage starts, for example while the only replica of the catalog restarts. After that, 30 to 35 s after its last successful renewal, it answers new requests with `ServiceUnavailable` and registers again, as a PostgreSQL server does after its session ends (above), and stops with exit 1 when a migration holds the lock, when the status changed, or when 30 s pass without a registration. A migration needs every replica of the catalog keyspace reachable: the lock is written at `SERIAL`, the registrations are read at `ALL`, and after each schema statement the runner waits until every live node reports the same schema version. `serve` refuses a catalog with pending migrations, exiting 3 with the pending migrations and the `extenddb migrate --config <config> --yes` command to run, unless it runs under `catalog_upgrade = "apply"` or `--migrate`. A server of 0.1.14 or an earlier release refuses a migrated catalog.

On a deployment created before 0.1.15 on a cluster that runs `CassandraAuthorizer`, this release's `migrate`, `verify` and `serve`, connected as the application role, fail with `Unauthorized ... has no SELECT permission on <table <prefix>_catalog.accounts>` until the role holds its permissions. With every server stopped, run the statements below in `cqlsh` as a superuser; the application role cannot grant them to itself. `<role>` and `<prefix>` are `username` and `keyspace_prefix` under `[storage.cassandra]` in the config file. Each account has its own keyspace, so list the accounts first:

```
SELECT account_id FROM <prefix>_catalog.accounts;
```

Grant on the catalog keyspace and on all keyspaces:

```
GRANT SELECT ON KEYSPACE <prefix>_catalog TO '<role>';
GRANT MODIFY ON KEYSPACE <prefix>_catalog TO '<role>';
GRANT CREATE ON KEYSPACE <prefix>_catalog TO '<role>';
GRANT ALTER ON KEYSPACE <prefix>_catalog TO '<role>';
GRANT CREATE ON ALL KEYSPACES TO '<role>';
```

Then, for each account id whose keyspace `<prefix>_account_<account id>` exists:

```
GRANT SELECT ON KEYSPACE <prefix>_account_<account id> TO '<role>';
GRANT MODIFY ON KEYSPACE <prefix>_account_<account id> TO '<role>';
GRANT CREATE ON KEYSPACE <prefix>_account_<account id> TO '<role>';
GRANT ALTER ON KEYSPACE <prefix>_account_<account id> TO '<role>';
GRANT DROP ON KEYSPACE <prefix>_account_<account id> TO '<role>';
```

A GRANT on an account keyspace that does not exist fails with `Resource ... doesn't exist`; skip that account, and `migrate --yes` creates its keyspace. A statement for a permission the role already holds prints `Role '<role>' was already granted ...` and changes nothing, so a role granted some of these by hand runs the whole list.

Without `--yes`, `migrate` reads the [catalog status](#the-catalog-status), prints each pending migration, and changes nothing; it takes no lock, so it runs beside a server. While migration 2 is pending, the preview also prints the number of stored policies migration 2 rewrites and names the first 20 of them, each with its account, principal, policy name and number of keys, followed by the number of the others. To list them, it reads the catalog's policies a second time. With `--yes` it takes the migration lock, waiting up to `--lock-timeout` seconds (60 by default) for running servers and other migrations, reads the status again under the lock, and applies what is pending. One `--lock-timeout`, counted from the start, bounds the wait for the lock and the wait for the servers together. On PostgreSQL, Cassandra and MongoDB it holds the migration lock while it waits for the servers, so a server that starts in that time exits 6. It refuses a store that is not a catalog with exit status 1 and the advice to run `extenddb init`; on Cassandra it refuses a keyspace that holds another program's tables with a message that names them. The exit statuses are those in the status table; a script under `set -e` can run the preview as `extenddb migrate ... || [ $? -eq 3 ]`.

On PostgreSQL `migrate --yes` can also print:

- `Waiting up to <n> s for the statements of an earlier migrator that stopped`: a migrator that was killed left a statement running in a database. The run waits until it ends, and after `--lock-timeout` exits 6 naming each session with `SELECT pg_cancel_backend(<pid>)` to end it; a statement that waits for a lock does not end by itself. The run looks for them in each database through its own connection to it, so a data database on another server is covered.
- A line naming an index statement and the sessions it waits for: migration 4 builds its indexes with `CREATE INDEX CONCURRENTLY`, which waits for every transaction on the table. After 5 s it cancels the build and tries again, three times, and then stops naming the sessions; end them and run again.
- `could not lock a table ... within 5 s, 4 times`: other sessions held locks on the tables a migration changes, which it names. Nothing of that migration was committed; stop those sessions and run again.
- `after migration 1 the database <name> differs from migration 1's schema in <n> place(s)`: the first run of migration 1 on that database found objects that differ from migration 1's schema, such as a column added by hand or a changed default, and committed nothing there. Each following line names an object and its table, what the database has, what migration 1 has, and the change to make. Make each change, then run `migrate --yes` again.

On PostgreSQL one `--lock-timeout` bounds every wait of a run together: the wait for another migrator's lock, the wait for running servers, and the wait for an earlier migrator's statements. Each wait gets the time the earlier ones left, and its line prints the seconds left. With `--lock-timeout 0` a run makes one attempt at each: it exits 6 at once when another migrator or a running server holds its key, or when an earlier migrator's statement is still running.

Exit 3 for a pending preview is the behaviour of a binary built from this tree. The published tags up to `0.1.14` print `Error: --yes is required to apply migrations. Pending: ...` and exit 1 instead; see [Upgrading a container deployment](#upgrading-a-container-deployment).

5. **Verify**

```bash
extenddb verify --config extenddb.toml
```

`verify` prints the catalog status, and on a Behind catalog the policies migration 2 rewrites, as the preview does. For each migration that recorded notes in the ledger, such as the policies migration 2 rewrote, it prints the number of notes and the first 5; `verify --all-notes` prints every note.

6. **Start the server**

   Start it through whatever runs it, as step 1 stopped it: `sudo systemctl start extenddb` for the Deployment Guide's systemd unit, the container runtime for a container, otherwise:

```bash
extenddb serve --config extenddb.toml
```

SQLite deployments follow the same sequence, backing up the database files as [SQLite](#sqlite) describes. MongoDB deployments track their own catalog version, and a release states whether it changes; the Behavior Changes section below still applies to them.

## Upgrading a container deployment

The published images carry the same binary as a source build, so the catalog rules above apply unchanged: `migrate` must run once per deployment before the new server starts, and an older binary refuses a newer catalog. What differs is where `migrate` runs and how the version is chosen: the version is the image tag, and the repository's Compose files run `migrate` for you in the `extenddb-bootstrap` service. That service runs the preview first (`extenddb migrate --config ...`, which takes no lock) and runs `migrate --yes` only when the preview exits 3, so an `up` on a current catalog exits 0 without taking the migration lock. A preview that exits with another status ends the service with that status, and the server does not start.

Published tags are listed on Docker Hub for [`extenddb/extenddb-postgres`](https://hub.docker.com/r/extenddb/extenddb-postgres/tags), [`extenddb/extenddb-dev`](https://hub.docker.com/r/extenddb/extenddb-dev/tags) and [`extenddb/extenddb-mongodb`](https://hub.docker.com/r/extenddb/extenddb-mongodb/tags). `docker run --rm <image> version` prints the catalog version an image expects. The newest published tag, `1.0.0`, reports `catalog migration 12` and the name of its backend. `0.1.15` and `1.0.0` carry the migration ledger this page describes, with migrations 1 to 12. `0.1.14`, the last tag before the ledger, reports `catalog 0.0.3 (postgres)`, `catalog 0.0.3 (sqlite)` and `catalog 0.0.2 (mongodb)`. The PostgreSQL tags `0.1.5` to `0.1.10` report `catalog 0.0.2 (postgres)`, and every `extenddb-dev` tag up to `0.1.14` reports `catalog 0.0.3 (sqlite)`. The commands and output below were run on the PostgreSQL stack upgraded from `0.1.14` (catalog 0.0.3) to `1.0.0` (catalog migration 12), so they show a volume initialised before the migration ledger being migrated. <!-- version-literal-ok: names the measured tags -->

### Docker Compose (PostgreSQL)

This is the stack started as described in [Docker Compose with PostgreSQL](../local-dev-docker-compose.md): the repository's `docker-compose.yml`, run from the directory that holds it, with the image chosen by `EXTENDDB_IMAGE`. The catalog lives in the `postgres` container's `postgres-data` volume; the config file and TLS material live in the `extenddb-state` volume. Neither volume is touched by changing the image tag, so an upgrade keeps the tables, items, users and access keys.

Every `docker compose` command below needs the same `EXTENDDB_IMAGE` the stack was started with, until the step that changes it. Setting it on each command works; so does putting `EXTENDDB_IMAGE=extenddb/extenddb-postgres:0.1.14` in a `.env` file beside the Compose file, which Compose reads on every command, in which case the upgrade is one edit to that file.

1. **Back up the catalog and data databases.** `pg_dump` runs inside the `postgres` container; the PostgreSQL superuser is `PG_ADMIN_USER` (default `postgres`) and the database names are the Compose defaults.

```bash
docker compose exec -T postgres pg_dump -U postgres extenddb_catalog > catalog_backup_$(date +%Y%m%d).sql
docker compose exec -T postgres pg_dump -U postgres extenddb > data_backup_$(date +%Y%m%d).sql
```

A catalog at 0.0.3 holding one table dumped to 780 non-empty lines; the dump's `settings` rows include `catalog_version\t0.0.3`, which is how to check what a dump holds.

2. **Change the tag, pull, and start.** Compose compares the image of every service against the running containers, recreates `extenddb-volume-init`, `extenddb-bootstrap` and `extenddb` from the new image (which stops the server), runs the two bootstrap services to completion and starts the server. The server is stopped before `extenddb-bootstrap` starts, so `migrate` runs with no server on the catalog.

```bash
export EXTENDDB_IMAGE=extenddb/extenddb-postgres:1.0.0
docker compose pull extenddb
docker compose up -d
```

```
 Container extenddb-postgres-dev-postgres-1  Running
 Container extenddb-postgres-dev-extenddb-volume-init-1  Recreate
 Container extenddb-postgres-dev-extenddb-volume-init-1  Recreated
 Container extenddb-postgres-dev-extenddb-bootstrap-1  Recreate
 Container extenddb-postgres-dev-extenddb-bootstrap-1  Recreated
 Container extenddb-postgres-dev-extenddb-1  Recreate
 Container extenddb-postgres-dev-extenddb-1  Recreated
 Container extenddb-postgres-dev-extenddb-volume-init-1  Started
 Container extenddb-postgres-dev-postgres-1  Healthy
 Container extenddb-postgres-dev-extenddb-volume-init-1  Exited
 Container extenddb-postgres-dev-extenddb-bootstrap-1  Started
 Container extenddb-postgres-dev-extenddb-bootstrap-1  Exited
 Container extenddb-postgres-dev-extenddb-1  Started
```

Compose also prints `Starting` and `Waiting` lines, left out above.

3. **Read the bootstrap log.** `extenddb-bootstrap` finds the config file written by the first start in `/var/lib/extenddb/extenddb.toml`, runs the preview `extenddb migrate --config /var/lib/extenddb/extenddb.toml`, and when that exits 3 runs `extenddb migrate --config /var/lib/extenddb/extenddb.toml --yes --pg-user $PG_ADMIN_USER`, with `EXTENDDB_PG_PASSWORD` taken from `PG_ADMIN_PASSWORD`. On a first start, when the file does not exist, the same service runs `extenddb init` instead.

```bash
docker compose logs extenddb-bootstrap
```

```
bootstrap: existing config detected; running migrations
=== extenddb migrate ===
Config:           /var/lib/extenddb/extenddb.toml
Catalog:          postgresql://extenddb_app:***@postgres:5432/extenddb_catalog (postgres)

Stop every server that uses this catalog before applying: a server of a release before 0.1.15 is not detected while it runs.
The catalog has no migration ledger (a release before 0.1.15 created it); this binary carries migrations 1 to 12.
Pending:
  1 baseline (catalog, breaking): create the catalog schema, or bring a released catalog to it
  1 baseline (data, breaking): create the catalog schema, or bring a released catalog to it
  ...
  12 unique_access_key_ids (catalog, additive): make every access key ID unique, which the MongoDB catalog did not enforce
Migration 2 rewrites no stored policy.

Nothing was changed; back up both PostgreSQL databases, the catalog database extenddb_catalog and the data database extenddb, then run again with --yes to apply (exit status 3: migrations pending).
=== extenddb migrate ===
Config:           /var/lib/extenddb/extenddb.toml
Catalog:          postgresql://extenddb_app:***@postgres:5432/extenddb_catalog (postgres)

--- Taking the migration lock (waiting up to 60 s for a server or another migration)...
  Applied 1 baseline in extenddb_catalog
  Applied 1 baseline in extenddb
  Applied 2 resource_tag_condition_keys in extenddb_catalog
  ...
  Applied 11 attribute_name_escape in extenddb
  Recorded 12 unique_access_key_ids in extenddb_catalog as not applicable

=== extenddb migrate complete ===
Catalog: no ledger -> migration 12
```

The log is shortened to its first and last migration lines. On a volume whose catalog already matches the new image, the preview prints `Up to date: the catalog is at migration 12, the latest this binary carries. No migrations needed.` and the service exits 0 without running `migrate --yes`. The `pgvector` notice described under [Catalog 0.0.3](#catalog-003) appears in this log on the Compose stack, because the `postgres` image carries no `vector` extension.

4. **Check the server.** `docker compose ps -a` shows `extenddb-bootstrap` as `Exited (0)` and `extenddb` as `(healthy)` after 10 to 20 seconds, both on the new image. The first lines of the server's log after the banner name the version and catalog it started with:

```bash
docker compose logs extenddb
```

```
extenddb 1.0.0 (catalog migration 12) starting on 0.0.0.0:18443
  storage: postgres (postgresql://extenddb_app:***@postgres:5432/extenddb_catalog)
  backup store: none ([backup.store] is absent); CreateBackup writes in-catalog backups
```

A table created and an item written under `0.1.14` were listed and read back unchanged through the `1.0.0` server with the same access key; `select value from settings where key = 'catalog_version'` on the catalog database returned `12`, the catalog database's `extenddb_migrations` ledger listed migrations 1 to 12 and the data database's ledger 1, 4, 7, 8 and 11. The `schema_history` table of the older release keeps its three rows and is not read.

#### Running migrate as a one-off step

To see or apply the migration separately from starting the server, stop the server and run the bootstrap service on its own. It runs the preview and then, when the preview exits 3, the same `migrate --yes`, and exits with the exit status of `migrate`; `--rm` removes the one-off container.

```bash
docker compose stop extenddb
EXTENDDB_IMAGE=extenddb/extenddb-postgres:1.0.0 docker compose run --rm extenddb-bootstrap
echo $?
```

On a catalog at 0.0.3 this printed the plan, applied migrations 1 to 12, printed `Catalog: no ledger -> migration 12` and exited 0. To preview without applying, override the entrypoint and leave `--yes` off; a pending migration prints the plan and exits 3:

```bash
EXTENDDB_IMAGE=extenddb/extenddb-postgres:1.0.0 docker compose run --rm --entrypoint extenddb \
  extenddb-bootstrap migrate --config /var/lib/extenddb/extenddb.toml --pg-user postgres
```

```
Nothing was changed; back up both PostgreSQL databases, the catalog database extenddb_catalog and the data database extenddb, then run again with --yes to apply (exit status 3: migrations pending).
```

The Compose files of this release upgrade to `0.1.15` or later only. The `migrate` of a tag up to `0.1.14` exits 1 on a pending catalog, so with such a tag as the target the bootstrap service exits 1 and the server is not started. On a catalog that tag is already at, its preview exits 0 (`Everything is up to date (catalog version 0.0.3). No migrations needed.`) and the stack starts.

`docker compose run --rm extenddb-bootstrap` does not stop a running server first: run while the `1.0.0` server was up on a current catalog, it printed `Up to date: the catalog is at migration 12, the latest this binary carries. No migrations needed.` and exited 0. Stop the server before a run that applies a migration, as step 1 of the general procedure does and as `docker compose up -d` does. After the one-off run, `docker compose up -d` recreates the server from the new image; its own `extenddb-bootstrap` run then reports nothing pending.

#### What a downgrade shows

Pointing `EXTENDDB_IMAGE` at the older tag and running `docker compose up -d` fails at the Compose level. The older image's `extenddb-bootstrap` runs its preview against the newer catalog, reads `Current version: 12`, and exits 1; the catalog is not changed. Compose stops there: `docker compose up -d` prints `service "extenddb-bootstrap" didn't complete successfully: exit 1` and exits 1, `docker compose ps -a` shows `extenddb-bootstrap` as `Exited (1)` and `extenddb` as `Created` on the older image, the server never starts, and the port answers nothing. The refusal is in the bootstrap's log, shown without its table key and resource-tag check lines:

```bash
docker compose logs extenddb-bootstrap
```

```
bootstrap: existing config detected; running migrations
=== extenddb migrate ===
Config:           /var/lib/extenddb/extenddb.toml

--- Loading defaults from /var/lib/extenddb/extenddb.toml
--- Checking current catalog version...
  Current version: 12
--- Checking data migrations...
  Data migrations up to date.
Error: --yes is required to apply migrations. Pending: catalog 12 -> 0.0.3; record the resource-tag migration marker.
```

Setting `EXTENDDB_IMAGE` back to the newer tag and running `docker compose up -d` brought the server back with its data: the table and item written under `0.1.14` were listed and read back. To run the older version on the data written before the upgrade, follow [Rollback Procedure](#rollback-procedure) against the `postgres` container (`docker compose exec -T postgres psql -U postgres -d postgres -c ...` and `docker compose exec -T postgres psql -U postgres -d extenddb_catalog < catalog_backup_YYYYMMDD.sql`), then start the older image.

### Docker Compose (MongoDB)

`docker-compose.mongodb.yml` has the same `extenddb-bootstrap` service; its image variable is `EXTENDDB_MONGODB_IMAGE` and its `migrate` takes no admin flags. The upgrade is the same three commands with `-f docker-compose.mongodb.yml` and the MongoDB variable. Upgrading from `extenddb/extenddb-mongodb:0.1.14` to `1.0.0` applied migrations 1 to 12 in the bootstrap log (`Catalog: no ledger -> migration 12`; on MongoDB migrations 3, 4, 7, 8, 9 and 11 are recorded as not applicable) and the server started with `extenddb 1.0.0 (catalog migration 12) starting on 0.0.0.0:18443`. The table and item written under `0.1.14` were still there, but the access key created under `0.1.14` answered `UnrecognizedClientException` through the `1.0.0` server, and `manage list-accounts` listed no account. The account document that `init` writes on MongoDB has no `account_id` field, which this release's credential lookup and account listing read ([#643](https://github.com/ExtendDB/extenddb/issues/643)). Until that is fixed, set the field on the account documents after the upgrade, then check `manage list-accounts`:

```bash
docker compose -f docker-compose.mongodb.yml exec -T mongodb mongosh --quiet extenddb_catalog \
  --eval 'db.accounts.find({account_id: {$exists: false}}).forEach(a => db.accounts.updateOne({_id: a._id}, {$set: {account_id: a._id}}))'
```

With the field set, `manage list-accounts` listed the account and the same `0.1.14` access key listed and read the table through the `1.0.0` server. A key that the server refused less than 5 seconds earlier stays refused until that time passes (`[auth.cache] negative_ttl_seconds`). The MongoDB container's notes are in [docker/README-mongodb.md](https://github.com/ExtendDB/extenddb/blob/main/docker/README-mongodb.md).

### The development image

`extenddb/extenddb-dev` (see [Development image](../dev-image.md)) has no bootstrap service and no config file: `serve` creates the SQLite database in `/var/lib/extenddb` on first start and opens it on later starts. Upgrading is replacing the container with one from the new tag on the same volume. With `docker run`:

```bash
docker pull extenddb/extenddb-dev:1.0.0
docker rm -f <container>
docker run -d -p 127.0.0.1:18080:18080 -v extenddb:/var/lib/extenddb extenddb/extenddb-dev:1.0.0
```

With the repository's `docker-compose.dev.yml`, where the image is `EXTENDDB_DEV_IMAGE`:

```bash
EXTENDDB_DEV_IMAGE=extenddb/extenddb-dev:1.0.0 docker compose -f docker-compose.dev.yml pull extenddb-dev
EXTENDDB_DEV_IMAGE=extenddb/extenddb-dev:1.0.0 docker compose -f docker-compose.dev.yml up -d extenddb-dev
```

Both were run from `0.1.14` to `1.0.0`, with a table and an item written on the first version. The second start copies the database file aside (to `extenddb.sqlite.pre-migration-<from>-to-<to>-<time>` beside it), applies the pending catalog migrations, and logs the new version, the existing file and the backup store it defaults beside the file; the table was listed and the item read back afterwards, with the seeded key pair (the `DEVELOPER MODE` line is left out):

```
extenddb 1.0.0 (catalog migration 12) starting on 0.0.0.0:18080
  storage: sqlite (/var/lib/extenddb/extenddb.sqlite)
  backup store: filesystem /var/lib/extenddb/backups (the default beside the database file)
--- Copying the database (319488 bytes) to /var/lib/extenddb/extenddb.sqlite.pre-migration-legacy-to-12-20261125T121450Z...
--- Copied the database in 0.0 s
```

To see what a new tag will apply before you start it, run its preview against the volume; it reads `EXTENDDB__STORAGE__SQLITE__PATH` from the image and needs no config file:

```bash
docker run --rm -v extenddb:/var/lib/extenddb extenddb/extenddb-dev:1.0.0 migrate
```

It exits 3 and lists the pending migrations, or exits 0 when the volume is current (`Up to date: the catalog is at migration 12, the latest this binary carries. No migrations needed.`). To roll back, stop the container, remove `extenddb.sqlite-wal` and `extenddb.sqlite-shm`, put the copied file back in place of `extenddb.sqlite`, and start the older tag: run this way, the `0.1.14` image started on the volume and listed the table written before the upgrade.

## Rollback Procedure

The upgrade is not reversible in place when it applies a breaking migration, and every migration in this release is breaking (see [The Catalog Status](#the-catalog-status)). An upgrade from 1.0.0 to 1.1.0 applies no migration and adds no configuration key: to roll it back, stop the 1.1.0 servers and start the 1.0.0 binary on the same catalog and configuration, with `[auth.encryption]` and a switched catalog included. 1.1.0 writes items, catalog rows, access keys, stream records, metrics rows and store-backed backups in the formats 1.0.0 reads. After the rollback, each change under a `v1.1.0:` heading goes back to the 1.0.0 answer, with one addition: a `ClientRequestToken` that 1.1.0 stored for a `TransactWriteItems` or `ExecuteTransaction` request with `ReturnConsumedCapacity` `TOTAL` or `INDEXES`, or `ReturnItemCollectionMetrics` `SIZE`, answers `IdempotentParameterMismatchException` to every retry under 1.0.0 while the backend keeps the token: 10 minutes on PostgreSQL, SQLite and MongoDB, with no expiry on Cassandra ([the v1.1.0 entry](#v110-a-clientrequesttoken-retry-compares-returnconsumedcapacity-and-returnitemcollectionmetrics)). The `catalog-check --fix` of 1.0.0 drops live tables on PostgreSQL, so do not run it. An upgrade from 0.1.15 to 1.0.0 or 1.1.0 applies no migration either: to roll it back, stop the server and start the 0.1.15 binary, with any `[auth.encryption]` section deleted from the configuration. After `extenddb encryption-key switch`, the 0.1.15 binary refuses the catalog: see [The switch to a KEK file: rollback](#the-switch-to-a-kek-file-rollback). A Cassandra keyspace whose replication factor was raised for 1.0.0 can keep it under 0.1.15. If an upgrade fails or must be undone (PostgreSQL; for SQLite see [SQLite](#sqlite) below):

1. Stop the server and confirm it is down, as in step 1 of the General Upgrade Procedure
2. Restore both databases from the backups into new databases, connected as `<admin>` to the `postgres` database, with the upgraded databases renamed aside rather than dropped:

```bash
psql -h <host> -U <admin> -d postgres -c "ALTER DATABASE <catalog-db> RENAME TO <catalog-db>_before_rollback;"
psql -h <host> -U <admin> -d postgres -c "ALTER DATABASE <data-db> RENAME TO <data-db>_before_rollback;"
psql -h <host> -U <admin> -d postgres -c "CREATE DATABASE <catalog-db> OWNER <owner>;"
psql -h <host> -U <admin> -d postgres -c "CREATE DATABASE <data-db> OWNER <owner>;"
psql -h <host> -U <admin> -d <catalog-db> -v ON_ERROR_STOP=1 -f catalog_backup_YYYYMMDD.sql
psql -h <host> -U <admin> -d <data-db> -v ON_ERROR_STOP=1 -f data_backup_YYYYMMDD.sql
```

`-v ON_ERROR_STOP=1` makes `psql` stop at the first error, with exit 3; go on only when both restores exited 0. The catalog and data databases are one copy, so restore both; every write made after the dumps is lost. A catalog restored alone beside the newer data database is a catalog older than the tables; the Backup and Restore manual's [catalog restore](14-backup-and-restore.md#the-catalog-is-restored-from-a-database-backup) section says what that gives.

3. Rebuild the previous version and start it
4. Once the previous version has read every table, drop the renamed databases:

```bash
psql -h <host> -U <admin> -d postgres -c "DROP DATABASE <catalog-db>_before_rollback;" -c "DROP DATABASE <data-db>_before_rollback;"
```

Until then they hold the upgraded copy: if a restore fails, drop the new, partly restored database and rename the old one back.

This manual has no tested rollback for Cassandra. Before migrating, with every server stopped, take a snapshot of the catalog keyspace and every account keyspace on every node with your usual Cassandra tooling; a rollback restores those snapshots, again with every server stopped, before the previous binary starts.

Data written after the upgrade in schema shapes the previous version cannot represent is lost with the restore.

## Applying Migrations at Startup

`serve` reads the catalog's status before it opens the catalog. The `[server]` key `catalog_upgrade` sets what it does with a catalog that is behind it:

| Value | A catalog behind the binary |
|-------|-----------------------------|
| `refuse` | `serve` exits 3. The message lists the pending migrations, says which servers to stop and what to back up, gives the `migrate --yes` command, and ends with `or start this server with --migrate`. The default in a production build |
| `apply` | `serve` applies the pending migrations, then serves. The default in a dev build, which the dev image and the npm launcher run |

`serve --migrate` sets `apply` for one run. `EXTENDDB__SERVER__CATALOG_UPGRADE` sets the key from the environment and overrides the config file, as it does for every key. `serve` refuses any other value with a configuration error.

Under `apply`, `serve` migrates the catalog before it opens it, through the same run as `migrate --yes`:

1. On PostgreSQL it reads the ownership notes before it takes the lock, as `migrate --yes` does. When the application role does not own every table, view and sequence in the public schema of both databases, `serve` exits 1 and prints the same notes, before any change. Step 4 of the [general upgrade procedure](#general-upgrade-procedure) describes the statements each note prints.
2. It takes the migration lock, which waits for another migration and for running servers to stop. On SQLite it reads the status before each new attempt. On PostgreSQL it tries the lock only after a read finds no session that holds it and a status read finds the catalog still behind. On Cassandra and MongoDB it reads the status once it holds the lock, before it waits for the servers. A read that finds the catalog Current or AheadCompatible means that another process migrated it. The server then ends the wait, releases the lock if it holds it, and starts, having written nothing. On PostgreSQL the session of a server's lock has the name `extenddb serve (startup migration)`, and the session of the lock of `migrate --yes` has the name `extenddb migrate`. When a server refuses to start because a migration holds the lock, its message names that session. On PostgreSQL the run also waits for any statement an earlier migrator left running. On every backend `[server] catalog_upgrade_lock_timeout` bounds the time the run spends in all of these waits together, 60 seconds by default and at most 86400 seconds. On PostgreSQL the status reads before the attempts also count against this timeout. With a timeout of 0 the run tries each once. `EXTENDDB__SERVER__CATALOG_UPGRADE_LOCK_TIMEOUT` sets the timeout from the environment.
3. It reads the status again under the lock. When the catalog is Current or AheadCompatible by then, because another process migrated it while this one waited, the server releases the lock and starts, having written nothing.
4. It runs the `detect` step of every pending code migration. When one finds items, `serve` exits 5 and names them, having written nothing.
5. On SQLite it copies the database, as `migrate --yes` does.
6. It applies the migrations, releases the lock, registers as the catalog's server, and serves.

When the wait reaches the timeout, the server reads the status once more. It starts on a catalog that another process migrated in the meantime, and exits 6 on any other.

Two servers started together under `apply` migrate the catalog once. One of them applies the migrations. The other finds nothing to apply when it reads the status after that run, and starts without a wait for the first server's registration. On PostgreSQL it reads the status before it takes the lock again, so the first server registers without a refusal, unless its whole run falls inside one status read of the other server. On Cassandra and MongoDB it can take the lock after the first server releases it and before that server registers. The first server then exits 6, and comes back under its restart loop. On SQLite one of them serves and the other exits 6, because one server at a time can hold the database file. On PostgreSQL, Cassandra and MongoDB both can end up serving the catalog, and this release supports one server per catalog ([Multi-Instance Considerations](11-deployment-guide.md#multi-instance-considerations)), so start one.

`serve` prints progress lines on stderr, each starting with `catalog migration: `. At every start, the first line says that it reads the catalog status. Before a run the lines name the catalog's migration and the pending migrations, and say that the server is taking the lock. While the run goes on, a line every 5 seconds says how long it has taken so far. When the run ends, a line names each migration applied, and the last line names the migration the catalog is at. On PostgreSQL the lines that say what the run waits for go to stdout, without the prefix. On SQLite the two lines about the copy of the database, which start with `--- Copying the database` and `--- Copied the database`, have no prefix either. The npm launcher's startup timeout of 15 seconds counts from the last of the prefixed lines.

`serve` binds its port after the status read and the run, so the port accepts no connection while the catalog migrates. It still binds before it forks, so in daemon mode a port that is in use is reported to the invoking shell, after the migrations have been applied. On a platform without daemon mode, `serve` without `--foreground` fails before it reads the catalog.

`apply` changes only what `serve` does with a Behind catalog. Under both values `serve` serves a Current or AheadCompatible catalog, and refuses every other status with its code from the [status table](#the-catalog-status) before it takes the lock: NeedsAttention, Changed and WrittenByOlderRelease with 5, AheadIncompatible with 4, and Uninitialized with 1, except that a dev build creates a catalog in a missing or empty database file. No setting or flag makes `serve` open a catalog in any of these states.

`serve` connects with the credentials in the config file, as `migrate` does, and that role does all the schema work. It takes no admin role. When it applies migrations on PostgreSQL, it also tries to create the pgvector extension as the application role, as `migrate --yes` does without `--pg-user`, and prints the result. When the extension needs a role that may create it, the note names the command to run, `extenddb migrate --yes --pg-user <role>`.

On PostgreSQL, Cassandra and MongoDB, and on SQLite with a server older than 0.1.14, neither `serve --migrate` nor `migrate --yes` detects a running server of a release before 0.1.15. Stop every server before the upgrade from 0.1.14 or an earlier release, as step 1 of the [general upgrade procedure](#general-upgrade-procedure) says.

### Deployment Recipes

- Single host: stop the server and take the backup the general upgrade procedure describes, then start the new binary with `extenddb serve --migrate --config extenddb.toml`, or run `extenddb migrate --config extenddb.toml --yes` before `serve`.
- Docker Compose: no change. The `extenddb-bootstrap` service runs `migrate --yes` before the server starts.
- Kubernetes: one replica, the Deployment strategy `Recreate`, and a migration Job applied in the same release as the new Deployment, as below.

On Kubernetes the migration Job uses the serving Secret. On PostgreSQL with `[auth.encryption] key_file` set, the Job also mounts the KEK Secret and sets `EXTENDDB__AUTH__ENCRYPTION__KEY_FILE` and the `securityContext` as the Deployment does ([Containerized](11-deployment-guide.md#containerized)). `migrate` opens the catalog's `data_database_connection_string` row with that KEK. It runs the preview first, which takes no lock, and `migrate --yes` only when the preview exits 3. Its container runs this as its `command`, with `CONFIG` set to the path of the config file:

```sh
sh -c 'extenddb migrate --config "$CONFIG"; rc=$?; [ "$rc" -eq 3 ] || exit "$rc"; exec extenddb migrate --config "$CONFIG" --yes'
```

On a release with nothing to apply, the preview exits 0, so the Job succeeds even when a pod of the new release is already serving; `migrate --yes` would wait for that server and exit 6. When migrations are pending, the Job can start while the old pod is still in its termination grace period, because `migrate --yes` waits for that server's registration to end, for up to its `--lock-timeout`. That timeout, 60 seconds by default, has to be longer than the old pod takes to stop. A pod of the new release that starts before the Job finishes exits 3, and Kubernetes restarts it after its CrashLoopBackOff delay, which grows up to 5 minutes, so the new server can start up to 5 minutes after the Job ends.

Do not run the Job as a Helm pre-upgrade hook. Helm runs that hook while the old pod still serves, so from 0.1.15 on its `migrate --yes` would exit 6 on every release that has a migration to apply, and on the upgrade from 0.1.14 or an earlier release it would migrate the catalog while the old server still serves it, because `migrate --yes` cannot see a server of 0.1.14 or an earlier release on PostgreSQL, Cassandra or MongoDB. Run the Job rather than `serve --migrate` in the pod: the port accepts no connection while the catalog migrates, so a liveness probe fails and Kubernetes restarts the pod during a long migration.

### Exit Codes of serve

`serve` exits with the codes of the [status table](#the-catalog-status): 1 for an error, for a store that is not a catalog in a production build, and under `apply` on PostgreSQL when the ownership notes refuse the run; 3 for a catalog behind it under `refuse`; 4 and 5 as listed there; and 6 under `apply` when the lock or a running server outlasted `catalog_upgrade_lock_timeout`. Under both values a server also exits 6, without waiting, when a migration holds the lock as it registers.

In daemon mode, the default, `serve` reads the status before it forks, and under `apply` it migrates before it forks too, so the invoking shell receives these codes and the message on stderr. After the fork the server registers, then reads the lock and the status again. A server that stops there, for example with 6 because a `migrate --yes` started between the two reads of the status, writes its message to syslog. The invoking shell then sees exit status 1 when the server stopped within about 3 seconds of the fork, and 0 when it stopped later. Under `--foreground` every code and message reaches the caller.

## Bulk Operations During Backup and Restore

A bulk operation's progress lives in both databases. The catalog holds its
row in `bulk_operations` and its input files in `bulk_operation_input_files`:
status, counters, resume cursor, and lease. The data database holds the rows
the operation wrote, the `bulk_row_outcomes` ledger, which records each row
written past the last checkpoint with its outcome and what it replaced, and
the `bulk_write_owners` record that names the claim allowed to write. The
two are a matched pair: the cursor names how far the data rows and the
ledger have advanced.

Dumps taken while an operation is running hold whatever rows were committed
when each `pg_dump` read began. That is some prefix of the load unrelated to
any checkpoint, and the catalog dump holds the cursor as of its own read. If
the two dumps are not taken at one quiet moment they are already a
mismatched pair. A base backup of PostgreSQL and a `VACUUM INTO` copy of
SQLite hold the catalog and the data as of one instant. The Admin Guide
gives both in Data Recovery.

On restore, bring both databases back to the same point. Restoring them to
different points leaves a runner to resume against a mismatched pair. A
resumed runner reads the input from the cursor forward and never re-reads the
rows behind it:

- Catalog behind the data (the rollback procedure above restores only the
  catalog). The cursor moves back, so the runner applies the input rows
  after it again. The ledger keeps only the rows past the latest checkpoint,
  so it does not cover them. A plain put writes the same item again. A
  condition row is evaluated again against the item now in the table, so it
  can fail where it passed before, and the operation's counters and reports
  come from the second evaluation.
- Data behind the catalog. The cursor stays ahead of the rows the data
  restore removed, so the runner starts past them and never writes them
  again. Those rows are missing from the table while the catalog counters
  report them as processed. This loses data with no error.

Before dumps you intend to restore from, stop every server, or quiesce bulk
operations first.
Cancel every non-terminal operation (see the Admin Guide, Cancelling a bulk
operation as the operator), or lower `max_concurrent_bulk_operations` to stop
new starts and let the running operations finish. Then back up both
databases, and on restore bring both back to the same point.

## Version History

The catalog versions below are those of 0.1.14 and earlier releases, and the commands, output and procedures in them are those of their binaries. This release upgrades the catalog of any of those releases with the [general upgrade procedure](#general-upgrade-procedure): its migration 1 applies the changes catalogs 0.0.2 to 0.0.4 made, and its migration 5 the change catalog 0.0.5 made. <!-- version-literal-ok: history -->

### Catalog 0.0.5

Removes the storage of the per-table point-in-time recovery flag, which only `DescribeContinuousBackups` read; the engine now answers the three point-in-time recovery operations without storage (see [Point-in-time recovery is reported as unsupported](#v0115-point-in-time-recovery-is-reported-as-unsupported-catalog-migration-required) under Behavior Changes for the wire change and the per-backend `extenddb migrate` steps):

- PostgreSQL: migration `004_drop_continuous_backups.sql` drops the `continuous_backups` table.
- SQLite: the re-applied catalog schema drops the `continuous_backups` table.
- Cassandra: catalog migration `V006__drop_continuous_backups.cql` drops the `continuous_backups` table.
- MongoDB: the catalog version stays at its own value; `extenddb migrate --yes` drops the `continuous_backups` collection from a catalog an earlier build created.

From 0.1.15, migration 5, `drop_continuous_backups`, drops the table on PostgreSQL, SQLite and Cassandra and the collection on MongoDB.

The upgrade is not reversible in place: a 0.0.4 PostgreSQL or SQLite binary refuses to start against a 0.0.5 catalog (`Catalog version mismatch: expected 0.0.4, found 0.0.5`). Roll back by restoring what you saved before the upgrade. <!-- version-literal-ok: history -->

### Catalog 0.0.4

Adds the table definition a backup records and the registration of a running restore:

- PostgreSQL: new `backup_definitions` table, one row per backup, holding the source table's global and local secondary indexes, billing mode and provisioned throughput, table class, encryption settings, on-demand throughput, TTL, and stream specification. RestoreTableFromBackup recreates the indexes and settings; DescribeBackup reports them as `SourceTableFeatureDetails`. New `table_restores` table: one row per table created by RestoreTableFromBackup, naming the source backup, the source table ARN, and the backup's creation time. DescribeTable reports it as `RestoreSummary` while the table is `CREATING`, and DeleteBackup is refused with `BackupInUseException` while a restore from the backup is running.
- SQLite: the same two tables, and `backup_items` is rebuilt (see [SQLite](#sqlite)).
- Cassandra: `V005__backup_definitions_and_restore_registration.cql` adds columns only: `definition` and `active_restores` on `backups_by_arn`, and the restore source, time, owner, and heartbeat columns on `tables`.

A backup taken before this upgrade has no recorded definition. It restores with its keys, items, and billing mode but no secondary indexes; a provisioned one restores with 5/5 throughput on PostgreSQL and SQLite and with its recorded throughput on Cassandra. On PostgreSQL a pre-upgrade backup of a table with vector indexes is refused at restore; on SQLite it restores without the vector indexes. Tables restored before this upgrade have no registration and report no `RestoreSummary`.

The upgrade is not reversible in place: a 0.0.3 PostgreSQL or SQLite binary refuses to start against a 0.0.4 catalog (`Catalog version mismatch: expected 0.0.3, found 0.0.4`). Roll back by restoring what you saved before the upgrade. Backups live in the catalog, so that also removes every backup created after the upgrade (this is the in-catalog format; a backup in a `[backup.store]` store of a later catalog is outside the database, and a catalog restored from a pre-upgrade dump loses its `backup_index` rows while the store keeps the bytes). <!-- version-literal-ok: history -->

#### PostgreSQL

```bash
(
extenddb stop --config extenddb.toml
{ extenddb status --config extenddb.toml || true; } | grep 'is not running' >/dev/null \
  || { echo 'server not confirmed stopped; stop it through whatever runs it' >&2; exit 1; }
# The server can run on after it closes its port: wait until it has no session (step 1)
n=; for i in $(seq 90); do
  n=$(psql -h <host> -U <admin> -At -c "SELECT count(*) FROM pg_stat_activity WHERE datname IN ('<catalog-db>', '<data-db>') AND usename = '<owner>'" postgres) || exit 1
  [ "$n" = 0 ] && break; sleep 1
done
[ "$n" = 0 ] || { echo 'database sessions still open after 90 s' >&2; exit 1; }
umask 077
pg_dump -h <host> -U <admin> <catalog-db> > catalog_backup_$(date +%Y%m%d).sql
export EXTENDDB_PG_PASSWORD='<admin password>'
extenddb migrate --config extenddb.toml --pg-user <admin>          # exit 3, prints the plan
extenddb migrate --config extenddb.toml --pg-user <admin> --yes    # applies 003_backup_definitions.sql
# Then start the server through whatever runs it, as in step 6 of the General Upgrade Procedure
)
```

The preview reports the version change and the unapplied migration file, `Pending: catalog 0.0.3 -> 0.0.4; data migrations [catalog 003_backup_definitions.sql].`, and exits 3; after `--yes`, a second preview reports everything up to date and exits 0. `migrate` treats any catalog migration file that the catalog's ledger does not record as pending, even when the stored catalog version already matches the binary, and applies it with `--yes`; such files are listed under `data migrations` as `catalog <file>`. <!-- version-literal-ok: names both ends of the upgrade -->

`extenddb serve` refuses to start on a catalog whose ledger does not record a catalog migration file this binary carries, naming the file, for example `` the catalog does not record these catalog migration files as applied: 003_backup_definitions.sql; stop the servers and run `extenddb migrate --yes` with the admin credentials ``. The stored version alone does not show this case: another migration of the same number can have stamped the same version.

A PostgreSQL catalog created by a pre-release build of 0.0.4 (whose `table_restores` has no `source_table_arn` column) is partly converged automatically: `extenddb serve` adds the column at startup and logs a warning. It waits at most 5 seconds for the table lock; if another session holds it (an earlier server still serving a request), the server refuses to start with `could not lock the table within 5 s` and the advice to stop the servers and run `extenddb migrate --yes`. `serve` does not remove the pre-release default on `restore_date_time`, because an earlier-build server still running relies on it; `extenddb migrate` reports `catalog: drop the default of table_restores.restore_date_time` (and `catalog: add table_restores.source_table_arn` if serve has not added it) and applies them with `--yes`. <!-- version-literal-ok: names the pre-release shape -->

On its first control-plane pass after the upgrade (at startup), the server removes any table that the old restore bug left in `CREATING` with no scheduled transition, and logs each one at warn by name, for example `removed abandoned restore target <table> (<table id>) in account <account>, restoring from <no table_restores row>: its restore did not finish and no process owns it`. Operators will see those names disappear from `ListTables`; that cleanup is the intended outcome.

#### SQLite

The database is one file plus its `-wal` and `-shm` files beside it. Stop the server before copying them: `migrate --yes` and `serve` take the same exclusive lock on `<database>.lock`, so while a server is up `migrate --yes` waits for up to `--lock-timeout` seconds (60 by default) and then exits 6 (`another extenddb process is already using ...`). `migrate` without `--yes` takes no lock, writes nothing, and runs beside a server. Before its first change `migrate --yes` copies the database to `<database>.pre-migration-<from>-to-<to>-<UTC time>`, readable by its owner only (mode 0600) whatever the database's mode, and prints the copy's path and the database's size before it copies and the time the copy took after. It takes the copy with SQLite's online backup API, which reads the database file and the committed frames of its WAL in one read transaction, so the copy holds every committed write, and its time grows with the database's size. The copy is in rollback-journal mode, so it can be read without a `-shm` file beside it, also from a directory the reader may not write to. A run that stops before it commits anything removes its copy, since the database is unchanged; a run that stops after a step committed keeps its copy and names it in its error. A run that is killed after its copy is complete and before it commits anything leaves the copy; the next run whose own copy has the same bytes removes it once that copy is complete, and names it, also in its error when that run then stops before its first change, unless a `-wal` or `-journal` file beside it shows that a process opened it or the file is a link to the database. Every other copy stays until you remove it. `<database>.lock` stays beside the database after every run and server, also after a refused `serve` or `migrate --yes`. Do not remove it while an ExtendDB process may have it open: a process that then creates and locks a new file of that name does not exclude the process that holds the old one. A stopped server can leave a non-empty `-wal` file, so copy all three.

```bash
(
extenddb stop --config extenddb.toml
{ extenddb status --config extenddb.toml || true; } | grep 'is not running' >/dev/null \
  || { echo 'server not confirmed stopped; stop it through whatever runs it' >&2; exit 1; }
# The server can run on after it closes its port (step 1). 0.1.14 holds the lock;
# 0.1.13 and earlier take none and leave no lock file, so wait 90 s for them.
if [ -e /path/to/extenddb.sqlite.lock ]; then
  flock -w 90 /path/to/extenddb.sqlite.lock true || { echo 'lock still held after 90 s' >&2; exit 1; }
else
  sleep 90
fi
mkdir pre-upgrade && cp -p /path/to/extenddb.sqlite* pre-upgrade/
extenddb migrate --config extenddb.toml          # exit 3, prints the plan
extenddb migrate --config extenddb.toml --yes
# Then start the server through whatever runs it, as in step 6 of the General Upgrade Procedure
)
```

The upgrade rebuilds `backup_items` with a stable restore cursor, copying every row into a new table inside one write transaction; the database is locked for writes until it finishes. From 0.1.15, migration 1 makes this rebuild on a database whose `backup_items` has no `id` column. The preview lists migration 1 and does not name the rebuild. `--yes` prints the rebuild as a note under migration 1, and `verify` prints the same note from the ledger:

```
  Applied 1 baseline
    rebuilt backup_items with an id column, copying 80 row(s); the old table's pages stay free inside the database file until a VACUUM
```

The binaries of 0.1.14 and earlier named the rebuild in the preview, as `Pending: catalog 0.0.3 -> 0.0.4; data migrations [rebuild backup_items (80 rows)].`, and logged its start and end at info.

To roll back, stop the server and confirm it is down (step 1 of the General Upgrade Procedure), put the copied files back in place of the current ones (remove the current `-wal` and `-shm` first), and start the previous binary the same way.

On SQLite, `extenddb serve` reads the catalog's migration ledger before it opens the database and refuses a catalog with pending migrations, exiting 3 with each pending migration and the `extenddb migrate --config <config> --yes` command to run; started with `--migrate`, and in a dev build by default, it applies them at startup instead, taking the same copy.

The `extenddb migrate` command that `serve`, `migrate` and `verify` advise names the config file by its absolute path, quoted for a POSIX shell, so it can be pasted as printed. A relative `path` in `[storage.sqlite]`, such as the `extenddb.sqlite` that `init` writes, resolves against the directory a command runs in. So when the config file names the database by a relative `path`, or names none, the advised command starts with `EXTENDDB__STORAGE__SQLITE__PATH=<absolute path>`, and it reaches the same database from any directory.

On startup the SQLite server ages every RUNNING restore record to the epoch, which is only safe because one server at a time can hold the file, and its reconciler's first cycle then fails an in-catalog restore that a server stopped mid-copy and removes its `CREATING` target (the cycle runs beside the listener, so a request can still see the target `CREATING` until it ends); a restore from a backup store is resumed instead, from its recorded progress, and its target stays `CREATING` until it finishes. A backup keeps a WAL read snapshot open while it copies; checkpoints cannot reclaim pages needed by that snapshot, so allow disk headroom for WAL growth proportional to the backup duration and concurrent write volume. Set `pool_size` to 3 or more (see the Admin Guide); the server runs at most `pool_size / 2 - 1` backups at once (4 with the default of 10) and answers `LimitExceededException` at once to a `CreateBackup` that finds no slot free. Running backups hold one connection each for their read snapshot plus one shared writer (`n` backups hold `n + 1` connections), so from `pool_size` 4 up a flood of backups leaves at least half the pool to other requests; with a `pool_size` of 2 or 3 the one admitted backup holds two of them. A GSI added by `UpdateTable` with `ProvisionedThroughput` on a `PROVISIONED` table made every `DescribeTable` of that table fail on earlier builds (`Internal("index pt: missing field NumberOfDecreasesToday")`); this build writes the index's throughput in the shape `DescribeTable` reads and reads the shape earlier builds wrote (as the same units with `NumberOfDecreasesToday` 0), so such a table is describable again after the upgrade without any change to the database file.

#### Cassandra

```bash
(
extenddb stop --config extenddb.toml
{ extenddb status --config extenddb.toml || true; } | grep 'is not running' >/dev/null \
  || { echo 'server not confirmed stopped; stop it through whatever runs it' >&2; exit 1; }
sleep 90   # the server can run on after it closes its port (step 1)
export EXTENDDB_CASSANDRA_PASSWORD='<password>'
extenddb migrate --config extenddb.toml --cassandra-user <admin>          # exit 3
extenddb migrate --config extenddb.toml --cassandra-user <admin> --yes    # applies V005
# Then start the server through whatever runs it, as in step 6 of the General Upgrade Procedure
)
```

`<admin>` is the role `init` used (`--cassandra-user`). `EXTENDDB_CASSANDRA_PASSWORD` keeps the password out of process arguments; `--cassandra-pass` still works and wins if both are given. Without a user and password `migrate` connects as the operating-system user with no password, which a cluster using `PasswordAuthenticator` refuses; the error reports a connection timeout.

The 0.0.4 server had no startup version gate on Cassandra. A 0.0.4 server started before `extenddb migrate --yes` serves every table and item operation normally; CreateBackup, RestoreTableFromBackup, and DeleteBackup are refused with a `ValidationException` ("Backups are unavailable until the ExtendDB catalog is migrated: ... Run `extenddb migrate --yes` with the admin credentials.") until the catalog is migrated; a running server notices the migration without a restart, and the 0.0.4 server logs an abandoned-restore sweep error (`Undefined column name restore_source_backup_arn`) at startup and every 15 seconds (this release's server has no such sweep, and does not start on a catalog with pending migrations: see [Current Status](#current-status)). ListBackups and DescribeBackup work and show backups taken before the upgrade. V005 only adds columns. This manual has no tested rollback for Cassandra; take a snapshot of the catalog and account keyspaces with your usual Cassandra tooling before migrating.

Upgrade every server to 0.0.4 before restoring a backup. A 0.0.3 server still running against the migrated catalog does not know about restores in progress: its DeleteTable deletes a table that is being restored and its DeleteBackup deletes a backup a restore is copying from, and that restore then fails and its target table is removed. <!-- version-literal-ok: names both ends of the upgrade -->

On Cassandra, `extenddb serve` does not apply asynchronously propagated GSI writes, in 0.0.4 as in earlier versions: GSI writes made with a non-zero `index_propagation_delay_ms` (the default is 10 ms) are queued and never applied, so GSI queries miss them. Set `extenddb settings set index_propagation_delay_ms 0` to write GSIs synchronously; already-queued writes stay unapplied. Tracked in issue #407.

#### MongoDB

No catalog change; `extenddb version` reports `catalog 0.0.2 (mongodb)` for this release and no migration is needed.

ExtendDB now reads the MongoDB catalog from the primary with read concern `local` regardless of the connection string; the connection string must use `readPreference=primary` (any other read preference is refused at startup). The connection string must leave the write concern at the server default or set `w=majority`: `w=0`, a numeric or tagged `w`, and `journal=false` are refused at startup, because a backup claim acknowledged under a weaker write concern can be rolled back by a primary failover. The catalog and the `$out` copies of CreateBackup and RestoreTableFromBackup are written with `w: majority` whatever the server default is.

### Catalog 0.0.3

Adds vector index metadata:

- New `vector_indexes` table: one row per vector index, holding its dimensions, distance function, vector attribute, search schema, projection, and build state.
- New `vector_indexes` column on `backups`: a snapshot of the source table's vector index configuration, taken when the backup is created.

**Every PostgreSQL deployment must apply this**, whether or not it uses vector indexes, because the server refuses to start against a catalog version it was not built for.

Upgrade sequence:

```bash
(
extenddb stop --config extenddb.toml
{ extenddb status --config extenddb.toml || true; } | grep 'is not running' >/dev/null \
  || { echo 'server not confirmed stopped; stop it through whatever runs it' >&2; exit 1; }
# The server can run on after it closes its port: wait until it has no session (step 1)
n=; for i in $(seq 90); do
  n=$(psql -h <host> -U <admin> -At -c "SELECT count(*) FROM pg_stat_activity WHERE datname IN ('<catalog-db>', '<data-db>') AND usename = '<owner>'" postgres) || exit 1
  [ "$n" = 0 ] && break; sleep 1
done
[ "$n" = 0 ] || { echo 'database sessions still open after 90 s' >&2; exit 1; }
extenddb migrate --yes --config extenddb.toml
# Then start the server through whatever runs it, as in step 6 of the General Upgrade Procedure
)
```

Run `extenddb migrate` without `--yes` first to see what is pending; it reports `catalog 0.0.2 -> 0.0.3` and changes nothing.

The upgrade is not reversible in place: a 0.0.2 binary refuses to start against a 0.0.3 catalog, by the same check in the other direction. Roll back by restoring the catalog backup taken before the upgrade, as described above. Downgrading is safe for data written before the upgrade; vector indexes created afterwards are not representable in 0.0.2 and are lost with the restore.

During the upgrade the migration also attempts to install the pgvector extension on the data database. Failure is reported as a notice and does not stop the upgrade: vector indexes are then refused at request time, and every other operation is unaffected. See the Admin Guide for what the notice means and what to do about it.

### Catalog 0.0.2 (Initial Release)

Complete schema: accounts, tables, indexes, tags, streams, IAM (users, groups, roles, policies, access keys, sessions, permissions boundaries), idempotency tokens, metrics, login attempts, backups, continuous backups, TTL support, settings.

The first release, so all 0.0.2 deployments were fresh installs.

---

## Behavior Changes by Release

Catalog upgrades change the schema; behavior changes alter how the running server
interprets existing data or configuration. Review these before upgrading a live
deployment, even when no catalog migration is required.
The notes for the next release are in `docs/manuals/upgrade-notes/` and move
into this section when the release is made.

### v1.1.0: latency `segments` are summed into time buckets

**What changed** (#398). The latency `segments` that `/metrics` and the console's `/console/metrics-data` return come from time buckets per account and operation. 1.0.0 kept one record per request for 24 hours. Each operation's count and means are still exact over the requests that the window covers. Four things change:

- A window of `W` seconds returns at least the last `W` seconds and at most one bucket width more: up to 1 second more for `LastMinute` and `Last5Minutes`, and up to 60 seconds more for `LastHour` and `LastDay`. 1.0.0 cut each window exactly `W` seconds before the query.
- `AllTime` returns the same as `LastDay`. 1.0.0 returned every record it held, 24 hours to 24 hours and 5 minutes of requests.
- The operations are sorted by name. 1.0.0 returned them in no fixed order.
- The segment memory is bounded: at most 111,488 bytes of buckets for each operation of each account that sent it in the last day, about 4.46 MB for an account that sends all 40 operations every second. 1.0.0 kept about 250 bytes for each request that reached dispatch in the last 24 hours, so the per-request sizing rule that the deployment guide's [Process Memory](11-deployment-guide.md#process-memory) section gives for 1.0.0 and earlier releases stops applying after the upgrade.

**Who is affected.** Tools that read the `segments` of `/metrics` or of `/console/metrics-data`, and operators who size the server's memory for the segment records. No catalog migration or configuration change is required.

### v1.1.0: `GetShardIterator` takes `AT_TIMESTAMP` and checks its parameters as DynamoDB Streams does

**What changed** (#468). `GetShardIterator` accepts the `AT_TIMESTAMP` iterator type with a `Timestamp` on every backend; 1.0.0 answered `SerializationException` for it. [Differences from DynamoDB](../differences-from-dynamodb.md#streams) describes it. The checks it comes with change the answers to requests that 1.0.0 also served:

- `AFTER_SEQUENCE_NUMBER` without a `SequenceNumber` answers `One or more parameter values were invalid: SequenceNumber cannot be null`, where 1.0.0 answered `SequenceNumber is required for AFTER_SEQUENCE_NUMBER iterator type`.
- `TRIM_HORIZON` or `LATEST` with a `SequenceNumber` answers `One or more parameter values were invalid: SequenceNumber should not be passed for this iterator type` once the shard is found. Each type other than `AT_TIMESTAMP` answers `One or more parameter values were invalid: Timestamp should not be passed for this iterator type` for a `Timestamp`. 1.0.0 ignored both members there.
- An absent, null or empty `StreamArn` answers `Invalid StreamArn`. A missing or unknown `ShardIteratorType`, a short `SequenceNumber`, and a missing or short `ShardId` answer one `ValidationException` that names every violated constraint after `N validation errors detected`. 1.0.0 answered a missing member or an unknown type with `SerializationException` and serde's text, and a short `ShardId` before a short `SequenceNumber`, alone.
- A body that does not deserialize gets `SerializationException` with the prefix `Start of structure or map found where not expected: `, as on the other operations. A `SequenceNumber` or `Timestamp` of the wrong JSON type gets DynamoDB's text, such as `NUMBER_VALUE cannot be converted to String`.

**Who is affected.** A stream consumer that sends these parameters or matches the earlier text. No catalog migration is required.

### v1.1.0: on MongoDB, an unreachable deployment answers 503 to item requests

**What changed** (#486). On MongoDB, a data-plane request such as GetItem, PutItem, Query or BatchGetItem reads the table's key schema from the catalog before it runs, and the server's authorization path reads it too. When that read cannot reach the deployment, the request answers 503 `ServiceUnavailable` with `Service is temporarily unavailable`, as on PostgreSQL. 1.0.0 answered 500 `InternalServerError`. The read cannot reach the deployment when server selection times out, the connection fails or a name lookup gets no answer, or when the server answers a code in the driver's retryable-read set. Only this read changes. The server keeps a caller's access key and a table's key schema for 60 seconds. A request whose access key the server must read again fails at authentication, and one that finds the key schema kept fails at the item read. Both answer 500 as before. UpdateTable also still answers 500 (#1451).

**Who is affected.** Clients, alarms and dashboards that read the status of answers from a MongoDB deployment during an outage. No catalog migration or configuration change is required. The other backends are not affected.

### v1.1.0: SQLite keeps stream records for the full 24 hours

**What changed** (#503). On SQLite, the hourly stream retention sweep deletes the records created more than 24 hours before it runs. It compares each record's creation time, stored as text with three fraction digits, with a cutoff written in the same form. 1.0.0 dropped the trailing zeros of the cutoff's fraction. When two fraction digits or fewer were left, the sweep also deleted the records created at or after the cutoff in the same hundredth, tenth or second, up to 9, 99 or 999 ms before their 24 hours ended. The 1.0.0 cutoff kept the clock's digits below the millisecond, so a fraction that short was rare. GetRecords now returns a record at least until its 24 hours end. PostgreSQL, MongoDB and Cassandra are not affected.

**Who is affected.** SQLite stream consumers that read records near the end of their 24 hours. No catalog migration is required.

### v1.1.0: a `ClientRequestToken` retry compares `ReturnConsumedCapacity` and `ReturnItemCollectionMetrics`

**What changed** (#526). `TransactWriteItems` decides whether a request with a known `ClientRequestToken` is a replay. It compares a fingerprint of the request with the fingerprint stored for the token. Before this release the fingerprint covered `TransactItems` only. It now also covers `ReturnConsumedCapacity` when the value is `TOTAL` or `INDEXES`, and `ReturnItemCollectionMetrics` when the value is `SIZE`. A retry that keeps the token and the items but changes either field now answers `IdempotentParameterMismatchException`, as Amazon DynamoDB does (measured 2026-10-24). Earlier releases served it as a replay. The mismatch message of `TransactWriteItems` is now the service's, `Specified idempotent token was used with different request parameters within the idempotency window`, which `ExecuteTransaction` already sent. Earlier releases sent `The request uses the same client token as a previous, but different, request.` A request with neither field, or with both set to `NONE`, has the same fingerprint as in earlier releases. An `ExecuteTransaction` write uses the same fingerprint with the request's `ReturnConsumedCapacity`, and the service answers its retries the same way (measured 2026-11-10).

**Who is affected.** Clients that retry a `TransactWriteItems` or `ExecuteTransaction` request with the same token across an upgrade or a downgrade. The change affects requests that set `ReturnConsumedCapacity` to `TOTAL` or `INDEXES`, or `ReturnItemCollectionMetrics` to `SIZE`. 0.1.15 and 1.0.0 serve `ExecuteTransaction` with the earlier fingerprint. A token that either release stored for an `ExecuteTransaction` write therefore gets the same answers as one stored for a `TransactWriteItems` request.

**Impact.** After an upgrade, a token that the earlier release stored for such a request answers `IdempotentParameterMismatchException` to an identical retry. The server replays a retry without the field. After a downgrade, a token that this release stored for such a request answers `IdempotentParameterMismatchException` to every retry. This includes an identical retry and a retry without the field. A token for a request with neither field, or with both set to `NONE`, replays in both directions. On PostgreSQL, MongoDB and Cassandra nothing stops servers of both releases from sharing one database during a rolling upgrade (see the deployment guide's [Multi-Instance Considerations](11-deployment-guide.md#multi-instance-considerations)). A retry that reaches a server of the other release then gets the same answers. On SQLite, run the two releases one after the other. On Linux and macOS a second server refuses to start while another process holds the lock on `<database>.lock`. On Windows the server takes no lock (#642). PostgreSQL, SQLite and MongoDB keep a token for 10 minutes. On those backends every token that the release you upgrade or downgrade from stored expires at most 10 minutes after its last server stops. The Cassandra backend does not expire tokens, so there a later retry with such a token gets these answers at any time. No catalog migration is required.

### v1.1.0: `Query` checks its values against the number rules and the key schema

**What changed** (#544). `Query` checks the values of `ExpressionAttributeValues` before it looks the table up, and checks its key condition values against the key schema of the table or index it reads, as DynamoDB does. On every backend:

- An `N` value that is not a number answers `ValidationException` `The parameter cannot be converted to a numeric value: <value>`, or the overflow, underflow or 38-digit text. The check reads every value of the map, `NS` members and values inside `L` and `M` included, whether the key condition, the `FilterExpression` or nothing reads it. 1.0.0 did not check them: `{"N": "bob"}` as the partition key value on an `S` key answered `One or more parameter values were invalid: Condition parameter type does not match schema type`, on a table that does not exist it answered `ResourceNotFoundException`, and in the filter alone the request succeeded. The [v0.1.15 entry](#v0115-numbers-and-table-names-are-checked-as-dynamodb-checks-them-and-expression-depth-is-limited) says that Query inputs are not checked. From 1.1.0 they are; Scan inputs still are not.
- These checks run in DynamoDB's order, before the table lookup: `Limit`, `ReturnConsumedCapacity`, the mix of expression and non-expression parameters, `ExpressionAttributeNames`, the numbers, then `Select`. So `Limit` 0 on a table that does not exist answers `1 validation error detected: Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1`, where 1.0.0 answered `ResourceNotFoundException`.
- The server runs the same checks before the IAM decision. A caller under a `dynamodb:LeadingKeys` condition that sends `{"N": "bob"}` as the key value gets the numeric `ValidationException`, where 1.0.0 answered `AccessDeniedException` or the schema type text.
- A value that is null, or holds no known type descriptor or more than one, answers `ExpressionAttributeValues contains invalid value: <reason> for key <placeholder>`. `{"X": "1"}` answers `ExpressionAttributeValues contains invalid value: Supplied AttributeValue is empty, must contain exactly one of the supported datatypes for key :z`, where 1.0.0 answered `SerializationException`.
- On a single-attribute key schema, a key condition value of the wrong type gets the schema type text after the missing key, `FilterExpression`, `ProjectionExpression`, unused value and `Select` checks, and before the `ExclusiveStartKey` check. `sk = :s` with `:s` set to `{"N": "5"}` and no partition key condition answers `Query condition missed key schema element: pk`, where 1.0.0 answered the schema type text.
- `begins_with` in a `KeyConditionExpression` on a single-attribute key schema is refused by the type of its value. A value of a type other than `S` or `B`, such as `N`, `BOOL`, `NULL`, a set, a list or a map, answers `Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: <type>` on a sort key of any type. An `S` or `B` value on a sort key of another type answers the schema type text, as in 1.0.0. 1.0.0 answered the `operand type: N` text only for an `N` value on an `N` sort key, and the schema type text for every other value whose type was not the sort key's. On a multi-attribute key schema and in legacy `KeyConditions`, the value's type is checked against the sort key first, so the answers are those of 1.0.0.

**Who is affected.** A client that sends a malformed number in a Query, or a `begins_with` value that is not `S` or `B`, or that matches the earlier text. A malformed number now gets `ValidationException` before the table lookup, and a key value of the wrong type gets it after the lookup, in the order the bullets above give. A Query can no longer name such a number in its key condition, so an item that an earlier release stored under a partition key holding one can now be read only by Scan. No catalog migration is required.

### v1.1.0: an unknown expression character, Scan values without a filter, and two error bodies answer as on DynamoDB

**What changed.** On every backend:

- A character outside the expression grammar, such as `é`, `$` or `@`, answers `Syntax error; token: "<character>", near: "<window>"` with DynamoDB's window (#567). The window runs from the start of the token before the character to the end of the token after it, or from the start or to the end of the expression when there is no such token: `#v = ééé` answers `token: "é", near: "= éé"`. 1.0.0 answered five bytes on each side of the character in conditions and filters, and the character with the character after it in key condition, update and projection expressions. 1.1.0 also drops U+0000 from the token and the window, as DynamoDB does: `#v = \u0000x` answers `token: "", near: "= x"`. This covers `ConditionExpression`, `FilterExpression`, `KeyConditionExpression`, `UpdateExpression` and `ProjectionExpression`. The status, 400, and the `ValidationException` code do not change.
- A Scan with `ExpressionAttributeValues` and no `FilterExpression` answers `ExpressionAttributeValues can only be specified when using expressions`, where 1.0.0 added `: FilterExpression is null` (#765). Query already answered the shorter text.
- `TransactionCanceledException` and `IdempotentParameterMismatchException` carry their message under `Message`, the key DynamoDB sends for them, where 1.0.0 sent `message` (#774). Every other error keeps `message`. botocore reads either key. A client that reads the raw body of these two errors finds the text under `Message`.

**Who is affected.** A client that matches these texts, or that reads `message` from the raw body of the two errors. No catalog migration is required.

### v1.1.0: `begins_with` on a string sort key returns the keys that continue with U+10FFFF

**What changed** (#588). A Query key condition `begins_with(sk, :p)` on a string sort key, of a table or an index, returns every key that starts with `:p`, as DynamoDB does. 1.0.0 read it on PostgreSQL, SQLite and Cassandra as the range from `:p` up to `:p` followed by U+10FFFF, so it left out each key that continues the prefix with U+10FFFF, such as `:p` followed by U+10FFFF and `b`. The upper bound is now the prefix with its trailing U+10FFFF characters dropped and its last character replaced by the next Unicode scalar value (U+E000 after U+D7FF). A prefix made only of U+10FFFF characters has no upper bound. MongoDB already computed the bound this way and does not change.

**Who is affected.** A table or index whose string sort keys hold U+10FFFF after a queried prefix. Such a Query now returns those items, so its `Count` and its pages can differ from 1.0.0. No catalog migration is required.

### v1.1.0: UpdateExpression `ADD` on a nested path creates no missing map

**What changed** (#596). An `ADD` on a nested path, such as `ADD #z.#a :one`, needs every element above the leaf to exist with the type the next element needs: a map for a name, a list for an index. This is what DynamoDB requires. 1.0.0 created each missing map on the way: on an item without `z` it stored `z: {a: 1}`, and on a key that held no item it created the item with that map. Now such an update answers `ValidationException` `The document path provided in the update expression is invalid for update` and writes nothing, the request's other actions included, and on a missing key it creates no item. In TransactWriteItems the Update is cancelled with a `ValidationError` reason that carries the same text. An index past the end of a list above the leaf gets the same text, where 1.0.0 answered `The provided expression refers to an attribute that does not exist in the item`. A failing `ConditionExpression` is still reported first. The change applies on every backend.

**Who is affected.** A client that relied on `ADD` to create a nested map. Create the parent map first, for example with `SET #z = :emptyMap` in an earlier request, as on DynamoDB. No catalog migration is required.

### v1.1.0: `catalog-check` on PostgreSQL names the data tables as the server does, and `--fix` keeps live tables

**What changed** (#690). `extenddb catalog-check` compares the data database's `_ddb_` relations with the relations that the catalog's table, index and vector index rows name, for rows in every status. It computes those names from the catalog ids, with the functions the server uses. 1.0.0 expected names built from the account and table names, which the server does not use. So it reported every live data table as orphaned and names that do not exist as missing, and `--fix` dropped the data tables of live tables: GetItem then answered `ResourceNotFoundException` while DescribeTable still reported the table `ACTIVE`. The 1.0.0 troubleshooting guide said not to run `--fix` for this reason. Now `--fix` waits up to 30 s for the index changes in flight, reads the catalog again, and drops only relations that no row names, each in its own transaction with a 1 s lock wait. It prints `Dropped`, `Already gone`, `Kept` with the reason, or `FAILED` with the error for each one. The command no longer prints `Connected to data database.`, and prints `Compared data relations with the catalog.` after the comparison. Each line under `Checking for missing data tables` now names the relation and, in parentheses, the table, index or vector index it belongs to, such as `table 123456789012/orders`. As in 1.0.0, a catalog switched to a KEK file needs the configuration that sets `key_file`: the command reads the KEK as `verify` does, to open the encrypted connection string row. The command still refuses to run while it finds the server's PID file. [Data tables without a catalog row](../troubleshooting.md#data-tables-without-a-catalog-row-postgresql-separate-data-database) in the troubleshooting guide describes the check.

**Who is affected.** PostgreSQL operators who run `catalog-check`, and scripts that read its output. Run the 1.1.0 binary's `catalog-check`. Do not run `catalog-check --fix` of 1.0.0 or an earlier release, also after a rollback to 1.0.0. The other backends are not affected. No catalog migration is required.

### v1.1.0: UpdateTable refuses `TableClass` beside a stream change and answers an index `Update` beside one as DynamoDB does

**What changed** (#963). An UpdateTable that carries `StreamSpecification` answers the changes beside it as DynamoDB does (measured 2026-11-11). On every backend:

- `TableClass` beside a stream change answers `One or more parameter values were invalid: TableClass modification must be the only operation in the request`, before the table is read. 1.0.0 applied both changes, and answered `ResourceNotFoundException` for a table that does not exist.
- A `GlobalSecondaryIndexUpdates` `Update` beside a stream change no longer answers `One or more parameter values were invalid: You cannot create or delete index while changing stream status`. An `Update` that carries `WarmThroughput` answers `One or more parameter values were invalid: WarmThroughput must be the only operation in the request`. Any other `Update` gets the stream state check first, `Table has no stream to disable: TableName: <table>` or `Table already has an enabled stream: TableName: <table>`, as in 1.0.0, and then the answer it gets without the stream change, such as `UpdateGlobalSecondaryIndex is not yet supported`. A `Create` or `Delete` still answers the index sentence.

On SQLite, a second disable of a table's stream answers `Table has no stream to disable: TableName: <table>` and writes nothing. 1.0.0 gave the same answer but stored the request's `OnDemandThroughput` and `TableClass`.

**Who is affected.** Clients that send `TableClass` or an index `Update` in the same UpdateTable as `StreamSpecification`. Send each in its own request, as DynamoDB requires. No catalog migration is required.

### v1.1.0: `ExecuteStatement` reads `Limit` from any JSON number

**What changed** (#1144). `ExecuteStatement` reads `Limit` as DynamoDB does: from a JSON number, with its fraction truncated toward zero and a value outside the int32 range saturated. 1.0.0 read it only from a JSON integer, and ran a statement with `1.0`, `1.5` or `"2"` as if it had no `Limit`. Now `1.0` and `1.5` read as 1. `0.5` reads as 0 and answers `1 validation error detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1`. A string, a boolean, an object or an array answers `SerializationException`, for example `STRING_VALUE cannot be converted to Integer`, before the constraint checks. This applies to every statement, so an `INSERT`, `UPDATE` or `DELETE` with a `Limit` of `"2"` or `0.5`, which 1.0.0 ran, is now refused. A null `Limit` still reads as no `Limit`, and a `BatchExecuteStatement` or `ExecuteTransaction` statement object with such a `Limit` still runs. The change applies on every backend.

**Who is affected.** A client that sends `Limit` as a string or as a number with a fraction. No catalog migration is required.

### v1.1.0: PostgreSQL connections read `PGHOSTADDR`, `hostaddr=` and `.pgpass` as libpq does, and a source build needs Rust 1.94.0

**What changed** (#1166). ExtendDB moves from sqlx 0.8.6 to 0.9.1, so the SQLite builds bundle SQLite 3.54.1 in place of 3.46.0. RUSTSEC-2026-0459 covers SQLite before 3.54.0. Five things change:

- A build from source needs Rust 1.94.0 or later. 1.0.0 needed 1.91.1.
- When the environment of the ExtendDB process sets `PGHOSTADDR` to an IP address, every PostgreSQL TCP connection goes to that address. This holds also when the connection string names a host. 1.0.0 read `PGHOSTADDR` only when the connection string named no host, and then used it as the host name.
- A connection string with `hostaddr=` connects to that address and keeps its host name for TLS. 1.0.0 used the address as the host. One connection differs: the migration runner opens an admin connection to create the pgvector extension. That connection goes to the host name. When the string names no host, it goes to the host in `PGHOST`, or to the default host (#1165).
- ExtendDB reads a password in `.pgpass` with libpq's escapes. A `.pgpass` password that contains `\` now reaches the server as another password. Write a literal backslash in `.pgpass` as `\\`.
- The text of an error that PostgreSQL returns now ends with ` at line <n>` in the ExtendDB log and in command output. `<n>` is a line in the PostgreSQL source code. 1.0.0 showed the text without it.

**Before upgrading** a PostgreSQL deployment, check that the environment of the ExtendDB process does not set `PGHOSTADDR`, unless every connection is to go to that address. Check that no `.pgpass` entry that ExtendDB reads has a `\` in its password. Check any log alert that matches the whole text of a PostgreSQL error. SQLite deployments get SQLite 3.54.1. MongoDB and Cassandra deployments see only the Rust version change, and only in a build from source. The upgrade needs no catalog migration and no configuration change.

### v1.1.0: Cassandra `destroy` and the workers use only the deployment's own keyspaces

**What changed** (#1173). On Cassandra:

- `extenddb destroy` drops only the catalog keyspace, `<prefix>_catalog`, and the account keyspaces, `<prefix>_account_` followed by a 12-digit account id. It prints the name of each other keyspace that starts with `<prefix>_` and leaves it in place. 1.0.0 dropped every keyspace whose name starts with `<prefix>_`, so `destroy` of the deployment `extenddb` also dropped the keyspaces of a deployment named `extenddb_test` and keyspaces made by hand. `destroy` now returns after the nodes agree on the schema, and returns an error when they do not within its wait ([Connection Details](../cassandra-setup.md#connection-details) in the Cassandra setup guide).
- The GSI, transaction recovery and TTL workers list account keyspaces by the same rule. 1.0.0 listed every keyspace that starts with `<prefix>_account_`, which also matches the keyspaces of a deployment whose prefix is `<prefix>_account`.
- `keyspace_prefix` in `[storage.cassandra]`, the prefix in a connection string and `init --keyspace-prefix` are lower-cased. Cassandra stores a keyspace name written without quotes in lower case, so with a prefix such as `Acme` the code of 1.0.0 that compares names with the cluster's keyspaces matched none of them.
- `init` refuses a prefix of more than 27 characters before it creates the role or any keyspace, since a longer prefix makes the account keyspace name longer than Cassandra's limit of 48 characters. `destroy` still accepts such a prefix.

**Who is affected.** A Cassandra cluster that holds more than one deployment, or keyspaces of its own that start with the prefix. Keyspace names do not change, so no catalog migration and no configuration change is required. Write the prefix in lower case so that a rollback to 1.0.0 reads it the same way. PostgreSQL, SQLite and MongoDB are not affected.

### v1.1.0: on PostgreSQL, a refused or failed backup maintenance command releases its lock

**What changed** (#1194). On PostgreSQL, `extenddb backup sync`, `purge`, `migrate-legacy` and `remove-target` take the backup maintenance claim under an advisory lock, on a database session of their own. When the take was refused because the previous holder's claim row was younger than `stale_job_after_secs`, or when it failed after it took the lock, 1.0.0 ended the session without releasing the lock. PostgreSQL frees the lock when the session's server process exits, which can come after the close returns. A CreateBackup or RestoreTableFromBackup in that interval found the lock held and answered `LimitExceededException` `A backup maintenance command holds this catalog's maintenance claim; backup and restore jobs are refused until it finishes`. 1.1.0 releases the lock before it closes the session. SQLite, MongoDB and Cassandra are not affected.

**Who is affected.** Clients that send CreateBackup or RestoreTableFromBackup to a PostgreSQL deployment at the moment such a command is refused or fails while it takes the claim. A command that took the claim released the lock when it finished in 1.0.0 too. While the claim row is younger than the server's `stale_job_after_secs`, these requests get the same answer from the row, so the change shows after a failed take, or when the command ran with a larger `stale_job_after_secs` than the server's. No catalog migration is required.

### v1.1.0: a request with no `Authorization` header answers `MissingAuthenticationTokenException`

**What changed** (#1290). A request with no `Authorization` header answers HTTP 400 with the type `MissingAuthenticationTokenException` and the message `Request is missing Authentication Token`, as DynamoDB does (measured 2026-11-21 in us-east-1). 1.0.0 sent the type `MissingAuthenticationToken` and the message `Missing Authentication Token`. The status does not change.

**Who is affected.** A client, a test or an alarm that matches the earlier type or message. No catalog migration or configuration change is required.

### v1.1.0: `init` takes an empty admin variable as unset on every backend

**What changed.** `extenddb init` takes an empty `EXTENDDB_ADMIN_USER` or `EXTENDDB_ADMIN_PASSWORD` as unset on every backend: it names the admin `admin`, or generates a password. On MongoDB, 1.0.0 took the empty string as the name or the password. On Cassandra, 1.0.0 took an empty password, and an empty name stopped `init` with an error. On Cassandra, `init` with `EXTENDDB_ADMIN_PASSWORD` set and `EXTENDDB_ADMIN_USER` not set no longer prints the supplied password (#1339).

**Who is affected.** MongoDB and Cassandra catalogs that `init` of an earlier release created with an empty `EXTENDDB_ADMIN_PASSWORD` or an empty `EXTENDDB_ADMIN_USER`, and Cassandra catalogs that it created with only `EXTENDDB_ADMIN_PASSWORD` set.

- An empty `EXTENDDB_ADMIN_PASSWORD` gave the admin an empty password. Log in with an empty `--password` and give the admin a password: `extenddb manage --user <name> --password '' change-admin-password --admin-name <name> --new-password <password>`. The command then prints its warning about `--password`; here that is expected. From the release that carries #917, an empty `EXTENDDB_PASSWORD` counts as unset, so only `--password ''` sends an empty password.
- On MongoDB, an empty `EXTENDDB_ADMIN_USER` gave the admin an empty name, and `list-admins` shows it as `"admin_name": ""`. That admin logs in with `--user ''`, and `change-admin-password --admin-name ''` changes its password. `delete-admin --admin-name ''` fails with `HTTP 404`. To delete the admin, first create another one: `extenddb manage --user '' create-admin --admin-name <name> --admin-password <password>`. If the admin with the empty name also has an empty password, add `--password ''` to that command, because an empty `EXTENDDB_PASSWORD` is not used as a password from the release that carries #917. Then delete the document of the admin with the empty name in `mongosh`: `db.getSiblingDB("extenddb_catalog").admin_users.deleteOne({_id: ""})`.
- On Cassandra, `init` with an empty `EXTENDDB_ADMIN_USER` stopped with `Error: Create admin user: Internal error: Database error` and wrote no admin, because Cassandra refuses an empty key. Run the same `init` command with this release. It finishes the catalog and creates the admin `admin`.

The output of a Cassandra `init` from an earlier release with only `EXTENDDB_ADMIN_PASSWORD` set holds that password, so change it if that output was kept. No catalog migration is required.

### v1.1.0: a `ClientRequestToken` is any 1 to 36 characters

**What changed** (#1375). `TransactWriteItems` and `ExecuteTransaction` take a `ClientRequestToken` of 1 to 36 characters of any kind, as DynamoDB does (measured 2026-11-23). 1.0.0 measured the token in bytes and refused every character outside `[a-zA-Z0-9-]`. On every backend:

- A token that holds `_`, a space, a control character, U+0000, a backslash or a character outside ASCII, such as 36 `é`, now passes and replays as any other token does. 1.0.0 refused it with `1 validation error detected: Value at 'clientRequestToken' failed to satisfy constraint: Member must satisfy regular expression pattern: [a-zA-Z0-9-]+`, or with the length text when it held more than 36 bytes. `ExecuteTransaction` refused it with the same texts once it found the statements' tables.
- `TransactWriteItems` names the member `ClientRequestToken` in its refusals, and answers an empty token with `1 validation error detected: Value at 'ClientRequestToken' failed to satisfy constraint: Member must have length greater than or equal to 1`. 1.0.0 named `clientRequestToken` and answered an empty token with the `less than or equal to 36` text. `ExecuteTransaction` keeps its own texts for an empty token and one of more than 36 characters.

**Who is affected.** Clients that send a token outside `[a-zA-Z0-9-]` or match these texts. A token of `[a-zA-Z0-9-]` is stored as before, so the tokens that 1.0.0 stored still replay after the upgrade. A retry that reaches a 1.0.0 server, after a rollback or during a rolling upgrade, with a token that only 1.1.0 accepts gets the 1.0.0 refusal. No catalog migration is required.

### v1.1.0: SearchVectors serves the extended `SearchConditionExpression` grammar

**What changed** (#1449). A `SearchConditionExpression` takes the comparators `<>`, `<`, `<=`, `>` and `>=`, `BETWEEN`, `IN`, `OR`, `NOT`, parentheses, `attribute_exists` and `attribute_not_exists`, and more than one condition on an attribute, up to 50 conditions. DynamoDB accepts this grammar on the accounts and regions measured (us-east-1, eu-north-1, ap-southeast-2), although its API reference documents only `=`. Earlier releases accepted only an AND of equalities, at most 19, and refused the other forms with `ValidationException`. A Number in a condition on an inline filter attribute now compares as the nearest binary64 value of each side, as on DynamoDB, so `9007199254740992` and `9007199254740993` are equal. The equality on a Number HASH attribute still compares exactly, as on DynamoDB: with an item whose HASH attribute and inline filter attribute are both `9007199254740992`, the HASH equality with `9007199254740993` returns no item, and the inline filter equality with `9007199254740993` returns it. Earlier releases compared every Number in the condition exactly.

The `search_inequality_filters` runtime setting selects the accounts that get the grammar: `all`, `off`, or a comma-separated list of 12-digit account IDs. An absent or empty value is every account. With `off`, or for an account the list does not name, a search condition is an AND of equalities, compared as in earlier releases. A server reads the setting only for a search whose answer depends on the grammar, and at most once a second, so a change applies within about a second without a restart. A search depends on the grammar when one grammar refuses its condition and the other accepts it or refuses it with another message, or when both accept it and would give the backend different searches. An AND of equalities on String and Binary attributes, at most 19 and written as earlier releases accepted them, never reads it. Other ANDs of equalities do: one on a Number inline filter attribute, one in parentheses such as `(Country = :c) AND Cat = :s`, one with the value first such as `:s = Cat`, one with an attribute twice, and one of 20 or more conditions. Earlier releases refused all of these but the first, and an account the setting leaves out gets those refusals. When a read fails or does not end within two seconds, the server uses the value of its last read that answered; before any read has answered, such a search answers `ServiceUnavailable` (HTTP 503), which the AWS SDKs retry. A malformed value in the catalog, which the CLI and the management API refuse to write, is logged once per change and enables no account. The [admin guide](05-admin-guide.md) lists the setting.

For an account that gets the grammar, these requests that earlier releases served are now refused, as DynamoDB refuses them (measured 2026-11-25 in eu-north-1, each request twice):

- A condition on an inline filter attribute whose name has a character outside `[A-Za-z0-9_]`, or starts with a digit or `_`, written without `ExpressionAttributeNames`: `Country = :c AND cat-x = :a` answers `Invalid SearchConditionExpression: Syntax error; token: "-", near: "cat-x"`, and `Catégorie`, `_cat` and `9lives` get the same kind of error. Through `ExpressionAttributeNames` the same names are served.
- Whitespace other than space, tab, CR and LF between tokens: a form feed, a vertical tab, U+00A0 or U+2003 answers a syntax error.
- A condition longer than 4096 bytes answers `Invalid SearchConditionExpression: Expression size has exceeded the maximum allowed size;`.

**Who is affected.** A client that sent one of the new forms got `ValidationException` and now gets the items the condition selects. A client whose condition compares Numbers on an inline filter attribute that differ only after the 15th significant digit can get other items. A client that sent one of the refused forms above gets `ValidationException`. To keep the earlier grammar, run `extenddb settings --config extenddb.toml set search_inequality_filters off` after the upgrade; under `off` the requests above are served as before, and a search that depends on the grammar still reads the setting, so before any read has answered it can answer `ServiceUnavailable`. A build without the `search-inequality-filters` Cargo feature reads no setting. MongoDB and Cassandra refuse SearchVectors, as before, now ahead of the IAM decision (see below). No catalog migration is required.

### v1.1.0: SearchVectors refuses a malformed `ExpressionAttributeNames` map

**What changed** (#1449). SearchVectors refuses an `ExpressionAttributeNames` key that is not `#` followed by letters, digits and underscores, such as `n` or `##n`, with `ValidationException` `ExpressionAttributeNames contains invalid key: Syntax error; key: "n"`. It also refuses an empty map, a key longer than 255 bytes and an empty attribute name, with the messages GetItem gives. SearchVectors also refuses an empty key, an `ExpressionAttributeValues` key longer than 255 bytes (`ExpressionAttributeValues contains invalid key: The expression attribute map contains a key that is too long;`, where earlier releases served a search with two 2102-byte keys), an attribute name of 65536 bytes or more, an empty `ExpressionAttributeValues` map or a malformed key in it, either map without an expression that reads it, and a name that no expression uses. An empty attribute name or a name of 65536 bytes or more answers ahead of a bad key. These checks run after the `IndexName`, `SearchVector` and `TopK` checks and ahead of the table lookup. DynamoDB answers SearchVectors with the same messages in the same order. It answered an `IndexName` of two characters, an empty `SearchVector` and a `TopK` of 0 ahead of a bad key (measured 2026-11-21), and an empty or a too large attribute name ahead of a bad key (measured 2026-11-24). Earlier releases served such requests: a search with `ProjectionExpression` `#n` and the key `n` or `##n` returned the attribute the key named. `dynamodb:Attributes` did not hold that attribute, so a `Deny` on it did not refuse the search.

Under `off`, for an account the setting leaves out, and in a build without the `search-inequality-filters` Cargo feature, a name written only inside parentheses in the `SearchConditionExpression` counts as unused. `Country = :c AND (#k) = :s` with `#k` naming `Cat` answers `Value provided in ExpressionAttributeNames unused in expressions: keys: {#k}`, where earlier releases answered `SearchConditionExpression must not contain any attributes that is not in SearchSchema. Invalid attribute: (#k)`. `(#h) = :c AND (Cat) = :s` with `#h` naming the HASH attribute answers the same message for `#h`, where earlier releases answered `SearchConditionExpression must have all HASH attributes in configured SearchSchema`. Both answers are `ValidationException`. With the extended grammar both searches return the items they select, as on DynamoDB (measured 2026-11-25 in eu-north-1, each request twice).

**Who is affected.** A client that sends SearchVectors with such a map gets `ValidationException`, as it does on the other operations that take the map. No catalog migration is required.

### v1.1.0: SearchVectors sets no `dynamodb:Attributes` value and checks its request before the policy

**What changed** (#1449). A `SearchVectors` request carries no `dynamodb:Attributes` value, whatever its `ProjectionExpression` and `SearchConditionExpression` name, as on DynamoDB. Earlier releases put the attributes in `ProjectionExpression` in the key. SearchVectors also makes the checks that need no table, of the request body, `IndexName`, `SearchVector`, `TopK`, the expression maps, `ProjectionExpression` and `SearchConditionExpression`, before the IAM decision, as DynamoDB does. A table name outside the pattern `[a-zA-Z0-9_.-]+` answers first, and no length check applies to the table name. Earlier releases made the IAM decision first. Under every setting, a build without the feature included, a malformed `ProjectionExpression` now answers ahead of a missing table, a missing index and a `SearchVector` of the wrong dimension, as on DynamoDB (measured 2026-11-25 in eu-north-1, each request twice): `ProjectionExpression` `id,,Cat` on a missing table answers `Invalid ProjectionExpression` where earlier releases answered `ResourceNotFoundException`, `#nope` with no such name and `IndexName` `nope` answers that the name is not defined where they answered `The table does not have the specified index: nope`, and the reserved word `bucket` with a 2-element vector on a 4-dimension index answers `Attribute name is a reserved keyword; reserved keyword: bucket` where they answered `Input search vector dimension 2 does not match vector index dimension 4`. On a backend without vector search (MongoDB, Cassandra, and PostgreSQL without pgvector), the refusal `SearchVectors is not supported by this storage backend` also comes before the IAM decision.

**Who is affected.** A deployment with a policy that gates `SearchVectors` on `dynamodb:Attributes`. A `Deny` on an attribute no longer refuses a search that projects it, and a `Deny` gated on `Null` `true` refuses every search, a projected one included. DynamoDB answers both the same way (measured 2026-11-21). An `Allow` gated on `ForAllValues` now grants every search its `Action` covers, because the key is absent. A bare negated operator over the key, such as `StringNotEquals` `{"dynamodb:Attributes": "x"}`, now matches every search, as IAM matches one on an absent key: a `Deny` gated on it refuses every search, a projected one included, and an `Allow` gated on it grants every search its `Action` covers. Earlier releases matched it on no search. This answer follows from the two measurements above and was not sent to DynamoDB under such a policy. A caller that a policy denies and that sends a request failing one of the checks gets `ValidationException` where it got `AccessDeniedException`, and on a backend without vector search a denied caller gets that refusal where it got `AccessDeniedException`. No catalog migration is required.

### v1.1.0: the `memfd_secret` key store falls back to locked pages where 1.0.0 died with a bus error

**What changed** (#1522). On Linux kernels with upstream commit 97d34aa65c29 ("mm/secretmem: properly account locked pages"), `memfd_secret` pages count per user against the memlock limit, and `CAP_IPC_LOCK` does not lift it. Linux 7.3 has the commit, and stable and distribution kernels carry it as a backport. When the key stores of one user's processes together exceed the limit, the kernel refuses a page. 1.0.0 wrote to that page and died with SIGBUS before its startup line: exit status 135, or `status=7/BUS` under systemd. 1.1.0 fills the store with reads from `/dev/zero`. On a refused page it uses locked pages (`mlock`), as on a kernel without `memfd_secret`. The server then starts with `key_store=locked pages` when the process's own limit covers its store. Otherwise it refuses to start with `key_file` set and warns without it, as [The locked key store cannot be locked](../troubleshooting.md#the-locked-key-store-cannot-be-locked) describes. `memfd_secret` also needs `/dev/zero` readable at startup, and without it the store uses locked pages.

**Who is affected.** Linux deployments on such a kernel where several ExtendDB processes run as one uid on one host, containers of one uid without a user namespace included. To keep `memfd_secret`, set each process's memlock limit to at least the sum of that user's stores ([Memory locking](05-admin-guide.md#memory-locking)). No catalog migration or configuration change is required.

### v1.1.0: a role session's policy, tags and issue time are read by its access key

**What changed** (#1523). A request signed with a role session's credentials is authorized with the session policy, the session tags and the issue time (`aws:TokenIssueTime`) of the session whose access key signed it. Earlier releases read them by account, role and session name. AssumeRole stores a new session for every call, so once a session name had been used more than once, which session's data a request read could depend on row order.

**Who is affected.** A deployment where a role has been assumed more than once under one session name, and a SQLite, PostgreSQL or MongoDB deployment that read a role session's data from the store for a request authenticated just before the session expired: there the read compared the session's expiry again, a moment after authentication had, and on PostgreSQL with the database's clock in place of the server's. No catalog migration or configuration change is required.

### v1.1.0: `[storage.cassandra]` refuses unknown keys; every key has an environment form

**What changed.** `[storage.cassandra]` refuses a key the struct does not have, as every other section already did. A hand-edited key such as `replication_factr` or `pasword`, or a variable such as `EXTENDDB__STORAGE__CASSANDRA__KEYSPACE`, started v1.0.0 with the default in force; `serve`, `verify`, `migrate` and `init` now stop with `unknown field` and the key named. Files `init` wrote carry only known keys and are unaffected. `import.paths`, `export.paths` and `storage.cassandra.contact_points` accept one comma-delimited string as well as an array, and `storage.sqlite.pool_size`, `storage.cassandra.replication_factor` and `storage.cassandra.max_connections` accept their string form, so each has an environment override. A value of the wrong type in a `[storage.<backend>]` table is reported with its key in front, on one line: `Failed to parse sqlite config: pool_size: invalid u32 value "-1": invalid digit found in string`.

**Rollback.** The previous binary refuses a file that writes a list key as one string (`expected a sequence`) or one of the three numeric keys as a quoted number (`invalid type: string "4", expected u32`). Before a rollback, write those keys as an array or a bare integer again, and unset the matching `EXTENDDB__` variables.

### v1.0.0: Cassandra reads and writes at `LOCAL_QUORUM`

**What changed.** The Cassandra backend runs its reads and writes at `LOCAL_QUORUM`. 0.1.15 ran many of them at `ONE`, the driver's default, in each area: items (the reads of GetItem, Query and Scan among them), transactions, TTL, streams, the catalog, IAM and `init`. A read with `ConsistentRead` `false` also runs at `LOCAL_QUORUM`. A lightweight transaction runs Paxos at `LOCAL_SERIAL` and commits at `LOCAL_QUORUM`. 0.1.15 ran many of its lightweight transactions at those levels already, and others, among them the admin user creation and most IAM writes, at the driver's defaults, `SERIAL` and `ONE`. Batches ran at `LOCAL_QUORUM` before and still do. No setting changes these levels (#945).

**Who is affected.** A Cassandra deployment while fewer than a quorum of a keyspace's replicas in the datacenter are up: at a replication factor of 2, one replica down; at 3, two down. At a replication factor of 1 both levels need the one replica, so nothing changes. 0.1.15 kept answering those reads with one replica up; 1.0.0 fails them with HTTP 500 (`InternalServerError`). On one node, with an account keyspace at a replication factor of 2, 0.1.15 answered GetItem, Query and Scan and 1.0.0 answered each with HTTP 500; PutItem got HTTP 500 on both releases.

**Before upgrading**, give the catalog keyspace and every account keyspace a replication factor of 3 on at least three nodes, as [Keyspace replication](../cassandra-setup.md#keyspace-replication) in the Cassandra setup guide describes, and set `replication_factor` in `[storage.cassandra]` to match. PostgreSQL, SQLite and MongoDB are not affected. No catalog migration is required, and a rollback to 0.1.15 starts the 0.1.15 binary on the same catalog and configuration.

### v1.0.0: the catalog key is checked at startup and kept in locked memory; a KEK file is optional

**What changes with no configuration change** (#1003). Without `[auth.encryption] key_file`, the stored format and the catalog key stay as they are: 1.0.0 reads the access key and session secrets that 0.1.15 stored, stores new ones in the same format, and writes no settings row at startup. On a PostgreSQL catalog that the 0.1.15 image created, an access key made by 0.1.15 and one made by 1.0.0 each signed requests under both releases, before and after 1.0.0 served the catalog. What an operator sees:

- The server and each `extenddb backup` command refuse a catalog key, the `encryption_key` settings row, that is not base64 or does not decode to 32 bytes. `serve` exits 1 with `Encryption key in settings table is not valid: <reason>. Restore the original key: every stored access key and session secret is encrypted under it` ([Troubleshooting](../troubleshooting.md#encryption-key-errors)). 0.1.15 started on such a key, answered `/health` with 200 and failed every signed request with HTTP 500. `migrate` and `verify` do not check the key.
- The catalog key and the cached SigV4 signing keys live in a locked key store: `memfd_secret` where the kernel has it, otherwise pages locked with `mlock`. At the default `[auth.cache] max_entries` of 10,000 it needs about 640 KB of locked memory (643,072 bytes on a 16-core host), and the kernel's default memlock limit before Linux 5.16 is 64 KiB. When the store cannot be locked, the server logs a warning that names the limit it needs (`cannot lock <n> bytes of memory for the key store ...; raise the memlock limit ...`) and starts with the keys in ordinary memory. The startup line ends with `key_store=memfd_secret`, `key_store=locked pages` or `key_store=none` ([Memory locking](05-admin-guide.md#memory-locking)).
- Each start without `key_file` logs a warning that the stored secrets are encrypted under the catalog key, which the catalog holds, and names `extenddb encryption-key switch`.

**New and opt-in.** `[auth.encryption] key_file`, or `EXTENDDB__AUTH__ENCRYPTION__KEY_FILE`, names a key-encryption key (KEK) file outside the catalog, and the `extenddb encryption-key` commands (`status`, `switch`, `rewrap`, `rotate`, `reset`, `set-data-connection`) move the secrets under it and manage its keys. The admin guide's [Encryption Key](05-admin-guide.md#encryption-key) section gives the file rule, the delivery routes and the procedure. With `key_file` set, a server that cannot lock its key store refuses to start unless `require_locked_memory = false`, and a server whose catalog has not been switched refuses to start and changes nothing.

**Before upgrading**, check the catalog key. If signed requests to the 0.1.15 server succeed, the key passes. On PostgreSQL, `SELECT value ~ '^[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=$' FROM settings WHERE key = 'encryption_key';` in the catalog database prints `t`; on the other backends the value must match that pattern: 44 characters of base64 ending in `=`, with no space or line break. The key that `extenddb init` writes passes. A key that fails was changed after `init`: restore its original value before starting 1.0.0, since every stored secret is encrypted under it.

**Rollback.** Without a switch, 0.1.15 starts on the same catalog: a configuration that sets `key_file` makes 0.1.15 exit 1 with ``unknown field `encryption` ``, so delete the `[auth.encryption]` section. After `encryption-key switch`, follow [The switch to a KEK file: rollback](#the-switch-to-a-kek-file-rollback).

### v0.1.15: Cassandra `serve` warns of keyspaces at another replication

**What changed.** At start-up, `serve` compares the replication of each of the
deployment's keyspaces with `replication_factor` and `datacenter` in
`[storage.cassandra]`. It logs a warning for each keyspace that differs, and
starts anyway. A `[storage.cassandra]` section with no `replication_factor`
line still means 3, so `serve` warns about each keyspace that `init` created
at another replication factor; add the line with the keyspaces' replication
factor.

**Deployments that v0.1.14 `init --overwrite` created.** v0.1.14 `init
--overwrite` created the catalog keyspace and the default account's keyspace
at the `replication_factor` in the file, and then wrote
`replication_factor = 1` to the file. Each account created after that got a
keyspace at 1. On such a deployment, `serve` warns about the catalog keyspace
and the default account's keyspace. To fix it:

1. Stop every ExtendDB server of the deployment.
2. Set `replication_factor` in `extenddb.toml` to the catalog keyspace's
   replication factor. `DESCRIBE KEYSPACE <keyspace_prefix>_catalog` in
   `cqlsh` shows it.
3. Run `ALTER KEYSPACE` on each account keyspace at 1, to the same
   replication factor (see "Keyspace replication" in
   [cassandra-setup.md](../cassandra-setup.md)).
4. Run `nodetool repair -full` on each node, then start the servers.

### v0.1.15: a deleted principal or account leaves nothing behind

**What changed.** Deleting a user, group, role or account now removes
everything it owns, on every backend:

- A user's access keys, group memberships, tags, inline policies and
  permissions boundary. Before, SQLite and PostgreSQL kept its inline policies
  and boundary, and MongoDB and Cassandra kept its boundary and, on MongoDB,
  its tags.
- A group's inline policies and memberships. Before, every backend kept its
  inline policies, and MongoDB and Cassandra kept its memberships.
- A role's inline policies, boundary, tags and sessions. Before, every backend
  kept its inline policies and boundary, and MongoDB and Cassandra kept its
  tags and sessions.
- On MongoDB and Cassandra, an account's users, groups, roles and all they
  own. Before, only the account record (and on Cassandra its backups) was
  removed, and the rest stayed in the catalog.
- A user's failed login attempts, which the login rate limit counts by
  sign-in name (`account_id/user_name`), and on an account's delete those of
  every sign-in name in the account. Before, every backend kept them until they
  aged out, so a user created with the name within the 15-minute window could
  be refused with HTTP 429 on its first correct password.

A user, group or role created later with the same name got what the deleted
one left, and so its permissions. Now creating a user, group or role also
removes anything stored under its name, and creating an account on MongoDB or
Cassandra removes anything stored under its id, so records an earlier release
left behind are cleared when the name or id is used again. On MongoDB and
Cassandra a user, access key, session or role of an account that no longer
exists is treated as unknown.

The management API and the console also refuse an inline policy or
permissions boundary put on a user, group or role that does not exist, with
HTTP 404 and `IAM user not found` (or `group`, `role`), where they answered
204 and stored it under the name. On MongoDB, `create-account` refuses an
account ID that is already in use with `Account already exists`, as the other
backends do; before, it created a second account with that ID.

**Who is affected.** A script that attaches a policy or boundary before it
creates the principal now gets HTTP 404 and must create the principal first.
A deployment that relied on a deleted principal's policies coming back when it
was created again must attach them again. No catalog migration is required.

---

### v0.1.15: metrics carry their account (catalog migration required)

**What changed.** The metrics of a request (capacity, latency, errors, throttles, returned items and bytes, `RequestCount`), and the TTL metrics of a table, now carry the account they were recorded for. The catalog stores the account with each metrics row (migration 10, `account_metrics`), so two accounts that each have a table of the same name keep their own rows: before this release they wrote to one row, and the counts and latencies `/metrics` reported for that name were the two tables' added together. `/metrics` and the console's `/console/metrics-data` report the account as an `AccountId` dimension, beside `TableName`, `GlobalSecondaryIndexName` and `Operation`, and `/metrics` takes an `account_id` query parameter that returns one account's metrics only. Metrics of the whole deployment, such as the connection pool, worker, storage query and backup job metrics, have no `AccountId` dimension, and the `account_id` filter leaves them out. The filter also applies to the latency `segments` of the response. `AccountId` is ExtendDB's own dimension, not one of CloudWatch's DynamoDB dimensions. The console dashboard still serves admin sessions only and shows every account's metrics: its raw metrics table names each row's account, and its charts add the accounts together.

**Who is affected.** A reader of `/metrics` that groups rows by their dimensions now gets one row per account where it got one row per table name, and a deployment with one account gets an `AccountId` dimension on every request metric. A reader that sums the rows of a table name across accounts gets the same totals as before for tables whose names no other account uses.

**Migration.** Run `extenddb migrate --yes`. Migration 10 drops the `metrics` rows, which carry no account; metrics recorded before the upgrade are not shown afterwards. Stop every server of an earlier release first: such a server writes its metrics to `metrics`, which no longer exists, so they are lost (on MongoDB its first write creates the collection again, and `account_metrics` never sees those rows).

---

### v0.1.15: Streams: disabling closes the shards, enabling creates a new stream

**What changed.** `UpdateTable` with `StreamEnabled: false` now closes the
stream's shards (each gets an `EndingSequenceNumber`), and `StreamEnabled: true`
afterwards creates a new stream with a new ARN and four new shard ids, as on
DynamoDB. Before 0.1.15 a disable left the shards open and a re-enable
kept the same ARN. Each stream's shard ids carry its identity, so the change
needs no catalog migration of its own. On MongoDB its one new index comes with
migration 1 (below).

**Servers of the earlier release.** A server of the earlier release must not
run against the migrated catalog, because this release carries breaking
migrations (see [The Catalog Status](#the-catalog-status)). Such a server does
not know closed shards. It writes records past a shard's
`EndingSequenceNumber`, and it re-enables a disabled stream under its old ARN
instead of creating a new one.
A stream that the earlier release disabled keeps its four shards open under
the new release. The first `UpdateTable` that sets a `StreamSpecification` on
the table closes them: an enable, or a disable, which the server refuses as
before.

**MongoDB.** Migration 1 creates the `{table_id: 1, shard_id: 1}` index on the
data database's `stream_shards`: `extenddb init` runs it on a new deployment,
and `extenddb migrate --yes` runs it on a deployment that 0.1.14 or an earlier release created.
A deployment that a build without the index has already migrated gets it from
`extenddb migrate --yes --reconverge`, which runs migration 1 again.

**Rollback.** Going back to the earlier release means restoring the
pre-upgrade database as in [Rollback Procedure](#rollback-procedure); the
earlier release does not read the closed shards' ending numbers or the labelled
shard ids the new release writes.

---

### v0.1.15: Point-in-time recovery is reported as unsupported (catalog migration required)

**What changed.** `UpdateContinuousBackups` no longer accepts an enable request, and `DescribeContinuousBackups` no longer reports point-in-time recovery `ENABLED` with a 35-day window. Point-in-time recovery is reported as unsupported: describe answers `PointInTimeRecoveryStatus: DISABLED`, an enable request returns `ContinuousBackupsUnavailableException`, and every `RestoreTableToPointInTime` returns `PointInTimeRecoveryUnavailableException`. Both carry "Point-in-time recovery is not supported by this storage backend" and come after authentication and before authorization. They read only the operation name and, for `UpdateContinuousBackups`, `PointInTimeRecoveryEnabled`, so every caller gets them, with or without permissions; earlier builds denied a caller with no policy on `dynamodb:RestoreTableToPointInTime` on the source table. An `UpdateContinuousBackups` whose `PointInTimeRecoveryEnabled` is not `true` or `"true"` goes to authorization and the request's checks. A refused request is logged at WARN as "Point-in-time recovery refused" with the request id, the operation and the principal, where a denied one was logged as "Authorization denied". A table that does not exist is `TableNotFoundException` on `DescribeContinuousBackups` and on a disable, where `DescribeContinuousBackups` and `UpdateContinuousBackups` answered `ResourceNotFoundException`, and `UpdateContinuousBackups` without `PointInTimeRecoverySpecification` is a `ValidationException`, where it was taken as disabling. See [Differences from DynamoDB](../differences-from-dynamodb.md) for the full surface. The catalog migration removes the storage of a per-table enable flag that only the description read.

**Who is affected.** Any client or infrastructure template that enables point-in-time recovery (for example a Terraform resource with `point_in_time_recovery = true`) now receives `ContinuousBackupsUnavailableException` and must stop requesting it. A restore attempt now receives `PointInTimeRecoveryUnavailableException` instead of a generic `ValidationException`.

**Migration.** Use on-demand backups (`CreateBackup`, `RestoreTableFromBackup`) instead; they are supported on every backend. `extenddb migrate --yes` removes the flag's storage on each backend:

- PostgreSQL: migration `004_drop_continuous_backups.sql` drops the `continuous_backups` table.
- SQLite: the re-applied catalog schema drops the `continuous_backups` table.
- Cassandra: catalog migration `V006__drop_continuous_backups.cql` drops the `continuous_backups` table. Until it runs, CreateBackup, RestoreTableFromBackup, and DeleteBackup are refused, as on any catalog with a pending migration (see [Cassandra](#cassandra)). Stop every server of an earlier build first: an earlier build's DeleteTable, its account deletion, and its removal of `DELETING` tables write to `continuous_backups` and fail once it is gone, and its `DescribeContinuousBackups` and `UpdateContinuousBackups` answer HTTP 500.
- MongoDB: the catalog version does not change. `extenddb migrate` reports `catalog: drop the continuous_backups collection`, and `--yes` drops it. `extenddb serve` drops nothing, and a new catalog does not create the collection. Stop every server of an earlier build first: an earlier build starts against the migrated catalog (MongoDB has no startup version check), accepts an enable request with `ENABLED` and a 35-day window, and recreates the collection, which the next `extenddb migrate` reports as pending again.

From 0.1.15, migration 5, `drop_continuous_backups`, drops the table on PostgreSQL, SQLite and Cassandra and the collection on MongoDB.

An earlier PostgreSQL or SQLite binary refuses to start against the migrated catalog; roll back by restoring what you saved before the upgrade, as described under [Rollback Procedure](#rollback-procedure).

---

### v0.1.15: IAM policy variables expand in `Resource` and `NotResource`

**What changed.** In a `2012-10-17` policy document, a `${key}` variable in a
`Resource` or `NotResource` pattern is now expanded from the request before the
pattern is matched, as IAM does. Before this release the pattern was compared as
literal text and matched no table. Text from a variable value or a default is
matched literally, a variable whose key the request does not carry, with no
default, makes the pattern match nothing, and a `2008-10-17` document, or one
with no `Version`, still matches the pattern as written. With a default, the
default is used: `table/${aws:PrincipalTag/team, 'none'}` matches `table/none`
when the request has no `team` tag (measured with the IAM policy simulator,
issue #533). Four decisions change for stored policies:

1. A pattern with a variable now matches the table it names. `Allow
   table/${aws:username}` now grants the caller's own table, where it granted
   nothing. `Deny table/${aws:PrincipalTag/team}` now denies the team's table,
   where it denied nothing. `Deny NotResource table/${aws:PrincipalTag/team}` now
   spares the team's table, where it denied every table, and an `Allow
   NotResource` written that way no longer grants the team's table.
2. A condition value naming a multivalued key, such as `${dynamodb:LeadingKeys}`
   or `${aws:TagKeys}` in a trust policy, is no longer expanded to the key's first
   value. In a `2012-10-17` document the value now matches nothing when the
   request carries the key, and a written default is used only when the request
   does not carry it; a `2008-10-17` document, or one with no `Version`, compares
   the text as written (item 1 of the next entry). Under a positive operator such
   as `StringEquals` the condition no longer matches, and under a negated operator
   such as `StringNotEquals` it now matches. For example, an `Allow` with the
   condition `StringNotEquals` on `aws:PrincipalTag/team` and the value
   `${dynamodb:LeadingKeys}` now grants a caller tagged `team=blue` whose request
   has the leading key `blue`, where it did not, and a `Deny` with that condition
   now applies to the same request.
3. A condition value written as `${key, 'default'}` in a `2012-10-17` document
   now expands, under the string and ARN operators, to the request's value for
   `key`, or to `default` when the request does not carry `key`. `Null` and
   `Bool` read such a value as the boolean `false` whatever the default (item 6
   of the next entry), and the numeric and date operators compare it as written,
   as does a `2008-10-17` document or one with no `Version`; IAM does not read
   the default form there either (measured with the IAM policy simulator).
   Before, the whole text was compared as written. For example, an `Allow` with
   the condition `StringEquals` on `aws:ResourceTag/owner` and the value
   `${aws:username, 'anon'}` now grants `alice` a table tagged `owner=alice`, and
   a caller with no user name a table tagged `owner=anon`; before, it granted
   neither. A user, group or role policy or boundary write refuses an
   `IpAddress` value written as a variable as a malformed CIDR, as before. A
   role trust policy follows its own `Version`.
4. Spaces, and the other code points up to U+0020, around the key name of a
   variable are now ignored, in `Resource` and `NotResource` patterns and in the
   condition values item 3 covers. An `Allow` with the condition `StringEquals`
   on `aws:ResourceTag/owner` and the value `${ aws:username }` now grants
   `alice` a table tagged `owner=alice`. Before, the spaces were part of the
   key name, so the variable named a key no request carries, the value was
   compared as written, and the `Allow` granted nothing.

**Policy writes check `Version`.** Writing a user, group or role policy or a
permissions boundary, through the management API or the console, now refuses a
document whose `Version` is not the string `2012-10-17` or `2008-10-17`, for
example `"2012-10-18"` or the number `20121017`, with `Invalid policy document:
policy parse error: invalid Version ...`, or for a permissions boundary `Invalid
permissions boundary document: policy parse error: invalid Version ...`. A
document already stored with such a value keeps evaluating, with its `Resource`
patterns matched as written, but sending it again unchanged is refused with the
same message. A stored `Deny` whose `Resource` or `NotResource` holds a variable
in such a document keeps denying what the pattern as written matches, which for
`table/${aws:PrincipalTag/team}` is nothing, until its `Version` is changed to
`2012-10-17`. To find such documents before upgrading, list the stored policies
and boundaries with the commands under **Who is affected** below and check each
document's `Version`. A session policy passed to `AssumeRole` is checked only
for its `Version` and `Statement` members.

**Who is affected.** Any deployment with a stored policy whose `Resource`,
`NotResource` or condition values contain `${`: inline user, group and role
policies, permissions boundaries and session policies, and, for the condition
value changes in items 2 to 4, role trust policies. Search the stored policies for `${`
(`extenddb manage list-user-policies`, `list-group-policies` and
`list-role-policies` print inline policies, `get-user-boundary` and
`get-role-boundary` permissions boundaries, and `list-roles` trust policies) and
check each match against the cases above before upgrading, in particular an
`Allow` that now grants (a `Resource` pattern with a variable, or a negated
condition whose value names a multivalued key), a `Deny` that now applies (the
same two forms), and a `Deny NotResource` that now spares a table. No catalog
migration is required.

---

### v0.1.15: IAM policy variables in condition values

**What changed.** Policy variables in condition values now follow IAM's rules (issue #534), as measured with the IAM policy simulator for the string, ARN, numeric, `Bool` and `Null` operators in `2012-10-17` documents and for `StringEquals` in `2008-10-17` and no-`Version` documents; the date and address operators follow the numeric case. Only a `2012-10-17` document expands a variable, and in that document only the string and ARN operators do. Decisions change for stored policies in these cases:

1. A `2008-10-17` document, or one with no `Version`, no longer expands a variable in a condition value: `${aws:username}` is the literal text. This covers user, group and role policies, permissions boundaries, session policies and role trust policies. In such a document a `Deny` with the condition `StringEquals` on `aws:ResourceTag/owner` and the value `${aws:username}` no longer applies to the caller's own table, and the same `Deny` written with `StringNotEquals` now applies to it.
2. `${*}`, `${?}` and `${$}` now stand for the characters `*`, `?` and `$`, and the result is not expanded again. Before, the escape was compared as its text, so `StringEquals` with the value `${*}` matched the text `${*}`; now it matches `*`. In `StringLike`, `ArnLike` and `ArnEquals` the escaped character matches only itself, while a `*` or `?` written in the policy is still a wildcard.
3. A `*` or `?` that comes from a variable value is now matched as that character in `StringLike`, `ArnLike` and `ArnEquals`, where it was a wildcard. A `Deny` with `StringLike` on `aws:ResourceTag/owner` and the value `${aws:PrincipalTag/team}` no longer applies to a caller tagged `team=a*` on a table tagged `owner=abc`.
4. A variable with no default whose key the request does not carry now matches nothing. Before, its text `${...}` was compared, so the decision changes only for the request values that text matched: a positive operator such as `StringEquals` no longer matches them, and a negated operator such as `StringNotEquals` now holds for them. Under `StringEquals` those are the request values equal to the text. Under `StringLike`, `ArnLike` or `ArnEquals`, when a `*` or `?` is also written in the value, such as `${aws:username}*`, they are every request value the text matches as a pattern.
5. A numeric or date value written as a variable is no longer expanded and is compared as written, which matches no request value. A `Deny` with `NumericGreaterThan` on `aws:MultiFactorAuthAge` and the value `${aws:PrincipalTag/maxAge}`, or with `DateGreaterThan` on `aws:CurrentTime` and the value `${aws:PrincipalTag/expiry}`, no longer applies. Outside role trust policies an IP address value written as a variable does not parse, as before, because it is not a CIDR. In a role trust policy it is no longer expanded and matches no request.
6. A `Bool` or `Null` value written as a variable is no longer replaced by the variable's value. IAM reads the text as the boolean `false` whatever the variable holds, and ExtendDB now does the same: `Null` holds when the key is present, and `Bool` holds when the request value is `false`. A `Deny` with `Null` on `aws:PrincipalTag/team` and the value `${aws:PrincipalTag/flag}` now applies to every caller that has a `team` tag, and a `Deny` with `Bool` on `aws:SecureTransport` and the same value now applies to every request made without TLS. Before, both decisions followed the value of the caller's `flag` tag, and with no `flag` tag neither `Deny` applied.
7. In an `Arn*` operator, a value that contains `${` needs the five `:` that separate an ARN's six fields written in the policy, as in `arn:aws:iam::123456789012:user/${aws:username}`. The IAM policy simulator refuses a `2012-10-17` policy whose value has fewer, such as `${aws:ResourceTag/blockedPrincipal}`, and ExtendDB now fails that condition closed in a document of any `Version`, since IAM checks a value's fields whatever the `Version`. A `Deny` with it applies to every request its action, resource and other conditions match, and an `Allow` with it grants nothing. Before, the substituted ARN was compared as a whole, so such a `Deny` applied only to the principal the tag named, and an `Allow` written with `ArnNotLike` granted every other principal. Only the `ArnLike` `Deny` and the `ArnNotLike` `Allow` in `2012-10-17` documents were sent to the simulator; the `ArnEquals` and `ArnNotEquals` forms, the forms with a set qualifier or `IfExists`, and `2008-10-17` and no-`Version` policies follow the same rule without a measurement. To compare a principal with an ARN stored whole in a tag, use `StringEquals`, which compares the expanded text in a `2012-10-17` document.

**Who is affected.** Any deployment with a stored policy whose condition values contain `${`: user, group and role policies, permissions boundaries, session policies and role trust policies. Search the stored policies for `${` (`extenddb manage list-user-policies`, `list-group-policies` and `list-role-policies` print inline policies, `get-user-boundary` and `get-role-boundary` permissions boundaries, and `list-roles` trust policies) and check each match against the cases above before upgrading. The shapes that change are a variable in a `2008-10-17` or no-`Version` document, an escape, a variable under `StringLike`, `ArnLike` or `ArnEquals`, a string or ARN value with a variable that has no default and whose key a request may not carry, a numeric, date, `Bool` or `Null` value written as a variable, and an `Arn*` value that contains `${` and has fewer than five written `:`. No catalog migration is required.

---

### v0.1.15: IAM policy variable references are checked at write and read quoted defaults as IAM does

**What changed.** Policy writes now refuse a `${...}` reference that IAM refuses, and evaluation reads a quoted default as IAM reads it (issue #834). Both were measured on IAM on 2026-11-09 and 2026-11-10. No catalog migration is required.

- A policy write refuses a reference in a condition value or in a `Resource` or `NotResource` pattern that no `}` closes, such as `a${`, `a$${` or `a${aws:username, '}'`, and one whose text is not an escape, a key name, or a key name, a `,` and one quoted default, such as `a${}`, `a${'x'}`, `a${a,b}`, `a${aws user}`, `a${aws:username, 'x' 'y'}` or `a${a$b, 'x'}`. This covers inline user, group and role policies, user and role permissions boundaries, the console policy form, create role and the console role form. A session policy passed to AssumeRole is not checked. The management API answers 400 and the console forms show the error on the page. The text carries `MalformedPolicyDocument`, IAM's message and the value: `Syntax errors in policy.` for an identity policy with `Version` `2012-10-17`, `Variable declaration is not well-formed.`, `The policy failed legacy parsing`, or a `Resource ... must be in ARN format` or `Partition ... is not valid` message for one with `Version` `2008-10-17`, and `Policy contains one or more invalid variable declarations` for a role trust policy with `Version` `2012-10-17`. A trust policy with `Version` `2008-10-17` or none stores such a value and refuses it in an `Arn*` value only when no `}` follows the `${`, with `value used for ARN condition is incorrect type`, or, with ExtendDB's own message that names the key and the value, when the value does not have the six fields of an ARN. In an identity policy with `Version` `2008-10-17`, an `IpAddress` or `NotIpAddress` value with `${` gets ExtendDB's malformed CIDR message, as before, where IAM answers `The policy failed legacy parsing`. Values IAM accepts are still accepted, including `a${}}` and `a${aws:username, '}x'}`.
- In a reference that a write accepts, a `}` inside the quotes of a default no longer ends the reference, a doubled `''` in a default stands for one `'`, and an escape with a default is the escape. With no `aws:username` in the request, `StringEquals` with `a${aws:username, '}x'}` now matches `a}x`, and with `aws:username` `bob` it matches `abob`; before, it matched neither. With no `aws:username`, `a${aws:username, 'x''y'}` matches `ax'y`, and `a${*, 'x'}` matches `a*` and not `ax`.

**Who is affected.** A deployment with a stored policy, permissions boundary, session policy or role trust policy whose condition values or `Resource` or `NotResource` patterns contain `${` and either a `'` inside the braces or an escape followed by a `,`.

- A stored value that holds a reference the write now refuses keeps its decision: it is read as before, with each `${` ending at the next `}`. Writing an identity policy, boundary or trust policy with the same text again is now refused.
- A stored value with a quoted `}`, a doubled `''` in a default, or an escape with a default now decides as IAM does, except an `Arn*` value whose expansion has two to five fields, or six fields and a first field that holds `${`, which fails its condition closed (see the entry on Arn condition values). An `Allow` with `a${aws:username, '}x'}` that granted nothing now grants for `a}x` and for `a` followed by the caller's user name, and a `Deny` with `a${*, 'x'}` that applied to `ax` now applies to `a*` instead.

Before upgrading, search the stored documents for `${` with `extenddb manage list-user-policies`, `list-group-policies`, `list-role-policies`, `get-user-boundary`, `get-role-boundary` and `list-roles`, and check each match that has a `'` after the `${`.

---

### v0.1.15: access key import is refused unless `allow_credential_import` is `true`

**What changed.** `extenddb manage import-access-key`, and the management API
route it calls, `POST /management/accounts/{id}/users/{name}/access-keys/import`,
import a key only when the runtime setting `allow_credential_import` is `true`.
When the catalog has no row for the setting, the server refuses the import with
HTTP 403 and `Credential import is disabled (allow_credential_import = false)`.
Before this release the server allowed the import when the row was missing. No
release writes the row, so every deployment that never set it accepted imports.
An import stores an access key ID and secret that the caller chooses. With the
feature off by default, only deployments that turn it on accept caller-chosen
keys. The console settings page already showed `false` as the default. The
setting does not affect keys imported before the upgrade, or the credentials a
dev-mode server seeds at startup.

**Who is affected.** Deployments that import access keys and never set
`allow_credential_import`. A deployment that set it to `true` or `false` keeps
its behavior.

**Migration.** Before upgrading, enable the setting on each deployment that
imports keys:

```bash
extenddb settings --config extenddb.toml set allow_credential_import true
```

The command writes the row to the catalog. The server reads the row on each
import, so the command works with the earlier release and needs no restart. No
catalog migration is required.

---

### v0.1.15: export files are created 0600 and the import and export directories the server creates 0700

**What changed.** On Unix, `ExportTableToPointInTime` creates its file with
mode 0600, and the server creates the directories that hold import and export
files with mode 0700: a configured import or export root that does not exist
at startup, and the account directory (`<export root>/<account id>`) that the
first export of an account creates. Missing parent directories of a root are
created 0755, so no directory the server creates is writable by group or
others. Before this release these files and directories took their modes from
the server's umask. Under umask 022, the usual umask of a shell or a container
running `serve --foreground`, the directories were 0755 and the files 0644, so
any local user could list the account directories and read every export. A
server started as a daemon (`serve` without `--foreground`) runs with umask
027, which gave 0750 and 0640, so the server user's group could. Now only the
server's user and root can: the umask can only narrow these modes. A directory
that already exists keeps its mode, and directories and export files created
before the upgrade keep theirs. At startup the server logs a warning for each
root that has an existing parent directory writable by group or others without
the sticky bit, naming that directory and its mode, and starts: a user who can
write to such a directory can rename the root away and put a directory of their
own in its place.

**Who is affected.** Anyone who reads export files as another user than the
server's: a member of the server user's group under the systemd unit in the
deployment guide (`User=extenddb`, `Group=extenddb`, `Type=forking`), or a host
user who reads exports through a bind mount while the container runs as uid
10001 (`Dockerfile`) or 65532 (`Dockerfile.dev`). On the import side, a server
under umask 002 used to create a missing import root 0775, so members of the
server user's group could put import files into it. A root the server creates
is now 0700, so they cannot, unless they can write to a parent directory of the
root (the startup warning above). An operator who relies on that access creates
the root before the first start, with the group and mode wanted; an existing
root keeps its mode.

When the import root is also an export root (the deprecated
`import_export_root` key, or one path listed under both `[import]` and
`[export]`), that is not enough. Import files go under `<root>/<account id>`,
and the first export of an account creates that directory 0700 when it does not
exist, so the group can no longer put import files into it; before this release
a server under umask 002 created it 0775. Create each `<root>/<account id>`
before the account's first export, with the group and mode wanted (a directory
that already exists keeps its mode), or configure separate import and export
roots. Export files in such a root are still created 0600.

**Migration.** Nothing is required. To remove group and other access from the
export files and directories written before the upgrade, run as the server's
user or as root, for each export root:

```bash
find <export root> -mindepth 1 -maxdepth 1 -type d \
  -name '[0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9][0-9]' \
  -exec chmod -R go-rwx {} +
```

The command clears the group and other bits of each account directory (a
directory directly under the root whose name is a 12-digit account id) and of
every directory and file under it, and leaves the owner's (0755 becomes 0700,
0644 becomes 0600). It leaves alone the root itself and every other entry in
it: files directly under the root, and directories with other names, such as
another application's in a shared temporary directory. When the export root is
also an import root, the command removes group and other access to the import
files in the account directories as well, including the group access that the
previous paragraph sets up. No catalog migration is required.

---

### v0.1.15: a LeadingKeys-fenced Query with a non-equality partition key condition gets AccessDeniedException

**What changed.** A `Query` whose key condition names the partition key with
an operator other than equality is a shape the engine rejects with
`ValidationException`: a `KeyConditionExpression` such as `pk > :v`, or a legacy
`KeyConditions` entry for the partition key with one operand under an operator
other than `EQ` (`LE` or `BEGINS_WITH`, for example). Before 0.1.15,
authorization bound no `dynamodb:LeadingKeys` value for these requests, so every
principal, however its LeadingKeys condition was written, got the
`ValidationException`. Now LeadingKeys is bound to that one operand and the
policy is evaluated before the shape is rejected, as DynamoDB does: a principal
whose LeadingKeys condition does not cover the operand gets
`AccessDeniedException`, and the table owner and a principal fenced to the
operand still get `ValidationException`.

A key condition that also has an equality on the partition key is decided by
that equality, as before, even when its value cannot be read. A condition with
two non-equality partition clauses, a `BETWEEN` or `IN` partition clause, or a
condition that does not parse still binds no LeadingKeys value. No catalog
migration is required.

---

### v0.1.14: LeadingKeys enforced on Query, batch and transaction operations

**What changed.** `dynamodb:LeadingKeys` is now evaluated on `Query`,
`BatchGetItem`, `BatchWriteItem`, `TransactGetItems` and `TransactWriteItems`.
Before this release those five operations carried no LeadingKeys value, so a
`ForAllValues:StringEquals dynamodb:LeadingKeys` condition on them was satisfied
vacuously and a principal fenced to its own partition could read or write any
partition through them. The item operations (`GetItem`, `PutItem`, `UpdateItem`,
`DeleteItem`) already enforced the key; they change only for a numeric (`N`)
partition key, which is now normalized (see below). Before this release the
item operations compared the number exactly as the request spelled it.

Details of how the key is bound, matching DynamoDB:

- A `Query` on the base table or a local secondary index binds LeadingKeys to
  the partition key value in the key condition (an LSI shares the base table's
  partition key).
- A `Query` on a global secondary index binds LeadingKeys to the queried
  index's partition key value (its first HASH attribute), not the base table's.
- `BatchGetItem` and `BatchWriteItem` are authorized per table over the set of
  keys that table receives; `TransactGetItems` and `TransactWriteItems` are
  authorized per item. A `ForAnyValue` condition therefore passes a mixed batch
  but not a mixed transaction.
- `Scan` and `SearchVectors` carry no LeadingKeys, because they target no single
  partition. A `ForAllValues` condition does not fence them (it is satisfied
  vacuously); fence a full-table read with `ForAnyValue:StringEquals` or a
  `Null` guard (`"Null": {"dynamodb:LeadingKeys": "false"}`) on the statement.
- A numeric (`N`) partition key is written into LeadingKeys the way the
  service writes it, which depends on the operation. `GetItem`, `PutItem`,
  `UpdateItem`, `DeleteItem`, `Query` and `BatchGetItem` use the normalized
  number, so `10`, `010`, `10.0` and `1E1` all compare as `"10"`.
  `BatchWriteItem`, `TransactGetItems` and `TransactWriteItems` keep the scale
  the request was written with, as Java's `BigDecimal` prints it: `010` and
  `1.0E1` compare as `"10"`, `10.0` as `"10.0"` and `1E1` as `"1E+1"`. The
  policy value is matched as written. Under a fence of `["10"]`, a client that
  sends `10.0` or `1E1` is allowed on the first group and denied on the second,
  as on DynamoDB.
- A request outside the count limits of the batch and transaction operations
  returns `ValidationException` before any policy is evaluated, as on DynamoDB:
  a `TransactWriteItems` or `TransactGetItems` with no items or more than 100,
  a `BatchGetItem` or `BatchWriteItem` with an empty `RequestItems` or a table
  with no keys or requests, a `BatchGetItem` with more than 100 tables or keys
  and a `BatchWriteItem` with more than 25 tables or requests. Before this
  release a principal without permission on the table received
  `AccessDeniedException` for each of these requests except an empty
  `TransactItems` or `RequestItems`.

**Who is affected.** Any deployment with a principal whose policy fences
`dynamodb:LeadingKeys` with `ForAllValues:StringEquals` and whose Query, batch or
transaction requests previously crossed its own partition. After upgrade those
cross-partition requests return `AccessDeniedException`. Own-partition access is
unchanged, except for numeric partition keys.

A principal with a numeric LeadingKeys fence sees a change on the item
operations even if it never uses Query, batch or transactions. Under a fence of
`["10"]`, a `GetItem` on `010`, `10.0` or `1E1` was denied and is now allowed.
Under a fence written in a non-canonical form, such as `["010"]` or `["1E1"]`,
a request spelled the same way was allowed and is now denied: the policy value
is matched as written and no request is normalized to it.

**Migration.** No catalog migration is required. Before upgrading, audit
LeadingKeys policies with `extenddb manage list-user-policies` /
`list-role-policies` and confirm:

- A fence intended to cover reads and writes names the partition values the
  principal legitimately uses on Query, batch and transaction, not only item
  operations.
- Any policy relying on `Scan` or `SearchVectors` being fenced by a
  `ForAllValues` LeadingKeys condition is rewritten to `ForAnyValue` or adds a
  `Null` guard, since neither operation is fenced by `ForAllValues`.
- A numeric LeadingKeys value is written in the form each operation compares
  (see the numeric partition key item above). A fence of `["10"]` covers every
  spelling of 10 on the item operations, Query and BatchGetItem, and the
  spellings `10`, `010`, `+10` and `1.0E1` on batch writes and transactions. A
  fence value written as `010`, `10.0` or `1E1` matches nothing on the item
  operations, Query and BatchGetItem; rewrite it as `10`.

---

### IAM: operations authorize against their specific resource ARN

**What changed.** Every operation is now authorized against the specific resource
it acts on, resolved through one parser shared by authorization and the engine,
rather than a `table/*` wildcard or the raw request string. A `Deny` or a narrow
`Allow` written against a specific table, index, stream, or backup now takes
effect where it was previously bypassed.

**Who is affected and what to change** (no catalog migration is required):

- **Index reads need an index grant.** Query and Scan with an `IndexName`, and
  SearchVectors, are authorized against `table/<name>/index/<index>`. A policy
  granting only `table/<name>` no longer allows that table's index reads or
  SearchVectors; grant `table/<name>/index/<index>` or `table/<name>/index/*`.
- **Fencing a whole table with a Deny.** Index reads, SearchVectors,
  `ListStreams` with a
  TableName, and `ListBackups` with a TableName are authorized against a
  sub-resource ARN (`table/<name>/index/*`, `table/<name>/stream/*`,
  `table/<name>/backup/*`), not the bare `table/<name>`. A `Deny` on
  `table/<name>` does not cover them, so it no longer blocks SearchVectors: add `table/<name>/*` to the `Deny`
  alongside `table/<name>` to fence the whole table.
- **Index reads and resource tags.** An index Query or Scan, and SearchVectors,
  evaluate the base table's resource tags, because an index inherits its table's tags. An ABAC
  `Deny` or `Allow` conditioned on the table's tags now applies to its indexes.
- **ListStreams, ListBackups, and resource tags.** ListStreams and ListBackups
  with a TableName are authorized against the table's `stream/*` or `backup/*`
  sub-resource, which carries no resource tags, as on DynamoDB. Before this
  release they evaluated the table's tags. A condition on `aws:ResourceTag/*`
  for these calls now evaluates as for an absent key: `StringEquals` no longer
  matches, and a negated operator or `Null` true now does.
- **DescribeLimits and DescribeEndpoints.** DescribeLimits is authorized against
  `*`, not `table/*`, so a grant or `Deny` scoped to `table/*` no longer applies
  to it; scope its statement to `*`. DescribeEndpoints is not evaluated against
  IAM at all, so a `Deny` on it does not block it.
- **GetRecords across the upgrade.** A shard iterator issued before this release
  does not identify its stream. GetRecords on such an iterator now returns
  `ExpiredIteratorException` with the expiry message, so a consumer reading when
  the server restarts renews its iterator by calling GetShardIterator instead of
  failing on a non-retryable `ValidationException`. A token that does not decode
  at all still returns `ValidationException` `Invalid ShardIterator`.
- **Restores.** RestoreTableFromBackup requires the item read and write actions
  on the target table in addition to the restore action, because a restore
  writes into the target. From v0.1.15,
  RestoreTableToPointInTime is refused before authorization (see the
  point-in-time recovery entry under v0.1.15).
- **Export.** `ExportTableToPointInTime` requires `TableArn` to be exactly a
  table ARN. An ARN carrying a sub-resource or an extra `table/` segment is
  rejected with `ValidationException` before authorization.

---

### v0.1.15: `server.region` is part of every backup ARN

`server.region` (default `us-east-1`) is baked into the ARN of every backup the
server creates (`arn:aws:dynamodb:<region>:<account>:table/<name>/backup/<id>`),
and the backends store and look up that exact string. Changing `server.region`
on a deployment that already has backups does not move them: `ListBackups` keeps
reporting them with the region they were created under. `DescribeBackup`,
`DeleteBackup`, and `RestoreTableFromBackup` resolve a `BackupArn` of the
caller's account in two steps: first the ARN rebuilt in the server's current
region, then, if that names no backup and the caller wrote a different ARN, the
ARN as written. So the ARN `ListBackups` reports for a pre-change backup keeps
working; the same backup's ARN rewritten with the new region does not (it is
`BackupNotFoundException`). `ListBackups` pages past such a backup: an
`ExclusiveStartBackupArn` in another region is accepted when it is the stored
ARN of a listed backup, which is what `LastEvaluatedBackupArn` hands out, and
refused with `ValidationException` "does not match the region" otherwise (including
when that backup is deleted between two pages; start the listing again). IAM
policies are evaluated on the backup ARN in the server's current region, whatever
region the caller wrote, so after a change a statement must name the new region
(or use `*` in the region field) to cover the backups created before it (the
admin guide covers this).

Keep `server.region` within `[a-z0-9-]`. The `BackupArn` parser accepts only
that class, as the service does, so under a region such as `LOCAL`, `us_east_1`,
or `dev.local` no backup ARN can be formed: `CreateBackup` is refused with
`ValidationException` naming `server.region`, every backup an earlier release
issued under such a region keeps an ARN that is `ValidationException` "Invalid
Request: BackupArn is not valid" on `DescribeBackup`, `DeleteBackup`, and
`RestoreTableFromBackup`, and `ListBackups` refuses a cursor that is such an ARN
(a listing of backups created under a valid region pages). The server starts
with such a region and logs a warning naming the consequence at startup.

### v0.1.6: IAM bare operators on multivalued condition keys are no-ops

**What changed.** A **bare** condition operator (no `ForAnyValue:` / `ForAllValues:`
qualifier) applied to a *multivalued* condition key, `dynamodb:Attributes` or
`dynamodb:LeadingKeys`, now **never matches**, matching AWS IAM exactly. Before
v0.1.6, ExtendDB evaluated a bare operator as an implicit AND across the request's values,
so such a condition could match and appear to enforce a restriction.

**Who is affected.** Any deployment with an IAM policy that uses a bare operator (e.g.
`StringEquals`) on `dynamodb:Attributes` or `dynamodb:LeadingKeys`. A common pattern is a
denylist that *appeared* to protect an attribute:

```json
{ "Effect": "Deny", "Action": "dynamodb:GetItem", "Resource": "*",
  "Condition": { "StringEquals": { "dynamodb:Attributes": ["ssn"] } } }
```

Under the old behavior this could deny a single-attribute request; after the upgrade it is a
no-op (as it always was on the DynamoDB service). **This is a security-relevant change: policies relying
on the old semantics no longer restrict access.**

**Migration.** Rewrite affected policies to use a set qualifier before upgrading:

- Denylist (block if the request touches *any* listed attribute):
  `"ForAnyValue:StringEquals": { "dynamodb:Attributes": ["ssn"] }`
- Allowlist (allow only when *every* requested attribute is listed):
  `"ForAllValues:StringEquals": { "dynamodb:Attributes": ["pk", "sk"] }` on an `Allow`.

The same applies to `dynamodb:LeadingKeys`. Audit existing policies with
`extenddb manage list-user-policies` / `list-role-policies` and update any that use bare
operators on these keys. No catalog migration is required for this change.

### IAM: `aws:TokenIssueTime` on MongoDB role sessions created before the upgrade

**What changed.** ExtendDB now resolves `aws:TokenIssueTime` for a role session from
the session's recorded creation time. On the MongoDB backend the session store did not
record a creation time before this release.

**Who is affected.** MongoDB deployments only. A role session established before the
upgrade has no stored creation time, so `aws:TokenIssueTime` is absent for that session
until it expires and is re-established. The three SQL and the Cassandra backends already
recorded the session creation time and are not affected.

**Impact.** The direction is over-deny only and self-heals: a policy that gates on
`aws:TokenIssueTime` (a presence check or a `Date` comparison) denies a pre-upgrade
MongoDB session that it would grant, and resolves correctly once the session is
re-established. No catalog migration is required; new sessions record the creation time
automatically.

### IAM: a malformed CIDR in an identity policy is rejected at write

**What changed.** A condition value for `IpAddress` or `NotIpAddress` that is not a
valid CIDR or address (for example `10.0.0.0/33`, `999.0.0.0/8`, `not-a-cidr`,
`10.0.0.0/`) is now rejected when an identity policy or a permissions boundary is
written, with a `MalformedPolicyDocument`-class error, matching the service. Before
this release the value was accepted and the statement silently did nothing (an
`IpAddress` or `NotIpAddress` `Deny` never blocked).

**Who is affected.** Any deployment that stored an identity policy or permissions
boundary with a malformed CIDR. New writes with a malformed value now fail. A policy
already stored with a malformed value evaluates fail closed: it no longer parses, so the
request is denied rather than the statement being ignored. Audit stored policies with
`extenddb manage list-user-policies` / `list-role-policies` and correct any malformed CIDR
before upgrading so a legitimate request is not denied.

**What a stored malformed-CIDR policy does after upgrade.** The failure is
whole-document and scoped to the principal that owns the policy. Every request by
that principal is denied until the policy is corrected, including a request that a
different, valid policy of the same principal would allow (the malformed document
fails the request closed before the valid policy can grant). The caller receives
`AccessDeniedException` with the message "Not authorized to perform this action
(policy evaluation error)", not a server error: a parse failure on the authorization
path is mapped to a deny, not to `InternalServerError`. A different principal whose
policies are all well formed is unaffected.

**Trust policies are unchanged.** The live service accepts a malformed CIDR in a trust
policy at write and drops the statement at evaluation; ExtendDB matches this, so a trust
policy is not rejected for a malformed CIDR. No catalog migration is required.

### IAM: condition key names and tag keys, and more CIDR forms

**Condition key names and tag keys fold under Unicode on the request path.** A
stored identity policy whose condition key name or tag key contains a non-ASCII
letter that folds to a resolvable key (for example the long s folding to `s`, the
st ligature to `st`, or the sharp s to `ss`) now resolves that key on a DynamoDB
request, matching the service. For such a stored policy a `Deny` gated on the
Unicode-spelled key now applies where it previously did not, and a negated `Allow`
gated on it no longer grants. A policy using only ASCII key names is unaffected.
The trust (`AssumeRole`) path matches key names and tag keys ASCII-case only and
does not fold, as the service does; a trust policy whose condition key name or tag
key contains a non-ASCII letter has that key read as absent on the trust path.

**Tag keys that fold to the same string resolve deterministically.** If a
principal carries two tag keys that fold to the same string (for example `mass`
and `ma\u{00df}`), `aws:PrincipalTag/<key>` now resolves to the byte-exact stored
key, then to the smallest fold-matching key by code point, every time, rather
than at random. A policy naming one of the keys exactly is unaffected.

**Tag write rules match the service.** `TagUser`, `TagRole` and `AssumeRole`
session tags now reject a tag key or value outside IAM's grammar
`[\p{L}\p{Z}\p{N}_.:/=+\-@]`: any Unicode Letter (Lu, Ll, Lt, Lm, Lo), Number
(Nd, Nl, No) or Separator (Zs, Zl, Zp) by general category, plus the listed
symbols. A combining mark (such as U+0345, category Mn), `#`, `!` and other
punctuation, a key over 128 or value over 256 characters, the reserved `aws:`
key prefix, and two keys that differ only in ASCII case are all rejected. Only
the tags named in a given request are validated, so a tag already stored that
the new rule would reject stays in place and keeps evaluating, and does not
block setting other tags on the same principal; it is rejected only when a later
request includes it again. Live IAM behaves the same way: a tag request
validates only its own tags.

**Policy Sid charset.** A policy `Sid` is now accepted only when it is empty or
entirely ASCII letters and digits, on both the trust write (`CreateRole`) and
the identity-policy write (`PutUserPolicy`), matching the service, which rejects
any other `Sid` (a hyphen, underscore, space, dot or non-ASCII character) with
`MalformedPolicyDocument`. The `Sid` is a statement label and does not affect
evaluation, so a policy already stored with a non-conforming `Sid` keeps
evaluating unchanged; only a new write is checked.

**More CIDR forms.** `IpAddress`/`NotIpAddress` now accept a leading-zero octet
and read it as decimal (`010.0.0.0/8` is `10.0.0.0/8`, not octal), matching the
service, and reject an IPv4-mapped IPv6 literal (`::ffff:a.b.c.d`) at the identity
and boundary write (the service rejects it; accepting it would store an
`IpAddress` `Deny` that silently never matched). No catalog migration is required
for any of these changes.

---

### v0.1.14: IAM resource tags evaluate only as `aws:ResourceTag/`

**What changed.** ExtendDB now resolves resource tags only as `aws:ResourceTag/<key>`, matching the live service. `dynamodb:ResourceTag/<key>` is left absent (the live service never populates it). Before v0.1.14, ExtendDB filled `dynamodb:ResourceTag/<key>` from the target table's tags, so a condition on that key evaluated against the tag value instead of being treated as absent. `aws:ResourceTag/<key>` is unaffected and keeps resolving from the table's tags, case-insensitively on the key.

**Who is affected.** Any deployment with an IAM policy that uses a `dynamodb:ResourceTag/` condition key or a `${dynamodb:ResourceTag/...}` policy variable: inline user, group and role policies, user and role permissions boundaries, and session policies. A policy that uses `aws:ResourceTag/` is not affected. Role trust policies are not affected: the AssumeRole path never resolved `dynamodb:ResourceTag/`, so a trust policy that names it behaved then as it does now.

**Migration is required.** `extenddb serve` refuses to start on a catalog that has not been migrated, with an error that names `extenddb migrate --yes`. Run `extenddb migrate --yes` once per deployment before starting the new binary. On PostgreSQL, the 0.1.14 `migrate` connects as the admin user, so pass `--pg-user <admin>` and set `EXTENDDB_PG_PASSWORD`, as for `init`; from 0.1.15 the rewrite is catalog migration 2, which `migrate --yes` applies as the application role. The migration rewrites every stored `dynamodb:ResourceTag/<key>` condition key and `${dynamodb:ResourceTag/...}` policy variable to the `aws:ResourceTag/` form, keeping the operator, the tag key and the value unchanged. The rewrite preserves the decision of each policy that a release before 0.1.14 stored, because `aws:ResourceTag/` resolves from the same table tags the old `dynamodb:ResourceTag/` key read. A policy that names `dynamodb:ResourceTag/` and that 0.1.14 stored after its last `migrate --yes` had no effect on 0.1.14, which leaves that key absent; migration 2 rewrites it with the others, so it takes effect after the upgrade to 0.1.15 or later. The one difference is a `${dynamodb:ResourceTag/<key>}` policy variable on a table without that tag: neither form expands, and the literal text in the comparison changes from `${dynamodb:ResourceTag/<key>}` to `${aws:ResourceTag/<key>}`. The decision changes only for a request value equal to one of those literals. A freshly initialised deployment needs no migrate step: 0.1.14's `init` records the catalog as migrated, and from 0.1.15 `init` applies migration 2 with the others.

**What `migrate` prints.** Without `--yes`, `migrate` lists each policy it would rewrite, one line per policy with the account, the principal, the policy name and the number of condition keys, and writes nothing. With `--yes`, it rewrites and records that the migration is complete. It runs on every `migrate`, so an interrupted run is finished by the next one. If a policy lookup fails, or a policy needs attention (below), `migrate` reports it, exits non-zero, and does not record completion, so a later run retries. Policy bodies are never printed. From 0.1.15 the preview of a catalog with migration 2 pending prints the number of policies migration 2 rewrites and names the first 20 of them in that form, followed by the number of the others, and `migrate --yes` prints a line for each policy it rewrote, which the ledger keeps as notes of migration 2. A failed lookup is named with the account and principal it was reading and the error's text, and the run exits 1 without recording migration 2; a policy that needs attention makes the run exit 5.

**Both forms on one key.** If one operator block in a policy holds both `aws:ResourceTag/<key>` and `dynamodb:ResourceTag/<key>` for the same tag key with the same value, the two were one condition before the upgrade, and `migrate` drops the `dynamodb:` key. With different values they cannot share one JSON key. `migrate` then leaves the policy unchanged, lists it as `NEEDS ATTENTION` with the account, the principal and the policy name, exits non-zero, and does not record the migration as complete, so `serve` keeps refusing the catalog. Fix the policy with the previous version still serving the catalog (keep one of the two forms), then run `migrate --yes` with the new binary. A session policy that does not parse is reported in the log and skipped; it cannot be evaluated under either form.

**What each statement shape does for a policy that was not migrated.** An operator who writes a policy by hand after the upgrade, for example from an old template, needs to know that the `dynamodb:ResourceTag/` form has no effect. With the key absent, standard IAM absent-key semantics apply:

| Statement shape on `dynamodb:ResourceTag/env` | Outcome for an unmigrated policy |
|---|---|
| `StringEquals` (bare positive) | Never matches; an `Allow` stops granting, a `Deny` stops blocking |
| `StringNotEquals` (bare negated) | Always matches on the absent single-valued key; an `Allow` grants, a `Deny` blocks |
| `StringEqualsIfExists` | Passes (the key is absent), so the statement applies on the key alone |
| `ForAllValues:StringEquals` | Vacuously true on the absent key, so the statement applies on the key alone |
| `ForAnyValue:StringEquals` | False on the absent key, so an `Allow` does not grant |
| `Null` with value `true` | Matches (the key is absent) |
| `Null` with value `false` | Does not match (the key is absent) |
| `${dynamodb:ResourceTag/env}` policy variable in a value | Does not expand; the literal text `${dynamodb:ResourceTag/env}` is compared, which no request value equals |

To get the intended behaviour, write the condition on `aws:ResourceTag/<key>`.

**`--reconverge` and policies written after the upgrade.** From 0.1.15 the rewrite is catalog migration 2, which runs once. `migrate --yes --reconverge` skips it, so a policy written after the upgrade keeps its `dynamodb:ResourceTag/` keys and its decision. This includes a policy that a SQLite dev build from v0.1.7 to v0.1.13 wrote to the catalog after the upgrade: that build evaluated the key against the table's tags, and 0.1.15 and later leave the key absent, as the table above describes. Rewrite such a policy to the `aws:ResourceTag/` form by hand. A v0.1.14 `migrate --yes` runs its rewrite whenever it finds the `dynamodb:` form, including in policies written through the API after the upgrade, so do not run it against a migrated catalog.

**Sessions issued before the migration.** Session policies are stored in the catalog, so `migrate` rewrites them along with the identity policies. A session issued before the upgrade is evaluated with its rewritten policy once `migrate --yes` has run, and it does not need to be issued again. The new binary does not serve an unmigrated catalog, so no request is evaluated against the old policy text under the new rules.

### v0.1.15: IAM: `ArnEquals` and `ArnNotEquals` honour wildcards

**What changed.** `ArnEquals` and `ArnNotEquals` now match `*` and `?` in each ARN field, as `ArnLike` and `ArnNotLike` already did and as IAM evaluates all four. Before 0.1.15 the two Equals operators compared strings exactly. An Arn condition over a context value that is not an ARN (fewer than six `:`-separated fields) is now false under every operator, including `ArnNotEquals` and `ArnNotLike`, and in `ForAnyValue:` and `ForAllValues:` forms it is false when any value in the set is not an ARN and the policy lists at least one value (`ForAllValues:ArnNotEquals` or `ForAllValues:ArnNotLike` with an empty value list stays true, as in IAM). No catalog migration is required.

**Who is affected.** A policy that uses an Arn operator in an identity policy, a permissions boundary, a session policy or a role trust policy, in these cases:

- A `Deny` with a wildcarded `ArnEquals` now blocks the callers it names, and an `Allow` gated on one now grants to them.
- A `Deny` with a wildcarded `ArnNotEquals` now exempts the callers the wildcard matches; before, it applied to every caller.
- A bare `*` value matches no ARN, as IAM evaluates it. An `Allow` gated on `ArnEquals: "*"` or `ArnLike: "*"` never grants, and a `Deny` gated on it never applies. A `Deny` gated on `ArnNotEquals: "*"` or `ArnNotLike: "*"` applies whenever the key holds an ARN or is absent, and an `Allow` gated on it grants then. Identity policy writes accept a bare `*`, as IAM does; a role trust policy write rejects it. The next section, "IAM: Arn condition values are matched and checked at write as IAM does", describes the other short values.
- An Arn operator over a key whose value is not an ARN, such as `aws:ResourceTag/<key>`, is now false, so a `Deny` written that way no longer applies and an `Allow` gated on one no longer grants.
- `dynamodb:LeadingKeys`, `dynamodb:Attributes` and `aws:TagKeys` hold values the caller or the admin chooses: the partition key values in a request (every key in a batch), the attribute names in a request, and the session tag keys in an AssumeRole call. Each value can be ARN-shaped or not. A `ForAnyValue:` or `ForAllValues:` Arn condition over one of these keys is now false while any value in the set is not an ARN and the policy lists at least one value. A `Deny` gated on `ForAnyValue:ArnNotLike` with `arn:aws:dynamodb:us-east-1:123456789012:table/Z*` on `dynamodb:LeadingKeys` no longer applies to a request whose partition key values include one that is not an ARN, and `ForAnyValue:ArnLike` with `j*` on the same key no longer holds for the partition key value `junk`.

A policy whose Arn values are literal ARNs, applied to a context value that is an ARN, evaluates as before.

### v0.1.15: IAM: Arn condition values are matched and checked at write as IAM does

**What changed.** The four Arn operators (`ArnEquals`, `ArnLike`, `ArnNotEquals` and `ArnNotLike`, with their `ForAllValues:`, `ForAnyValue:` and `IfExists` forms) now match a policy value shorter than an ARN as IAM does, and policy writes reject the Arn values IAM rejects. Both rules were measured on IAM on 2026-10-30. No catalog migration is required.

- A value of two to five `:`-separated fields whose first field is `arn` is compared over the fields it has, so `arn:aws:iam:*` and `arn:aws:iam` match every ARN of the `iam` service in the `aws` partition. A one-field value matches nothing, a bare `*` included, and so does a shorter value whose first field is not `arn`. As for every Arn value since v0.1.15, only a `*`, `?` or `:` written in the policy is a wildcard or a field separator; one that comes from a policy variable is matched as that character.
- An identity policy write (inline user, group and role policies, user and role permissions boundaries, the console policy form, and the session policy of an AssumeRole call) rejects a value whose first field does not match `arn` (for example `""`, `foo:*` or `ARN:aws:iam::123456789012:user/alice`), whose partition or service field is empty (`arn:`, `arn::dynamodb:us-east-1:123456789012:table/t`), whose partition, service, region or account field holds `/` or `${` (`arn:aws:iam:*:role/x`, `arn:aws:iam::${aws:PrincipalAccount}:user/alice`), or whose service field holds an upper-case letter (`arn:aws:IAM::123456789012:root`). The error names the condition key, the value and the field, for example `Arn condition on aws:PrincipalArn holds "": its first field does not match arn`. IAM answers these writes with `MalformedPolicyDocument` and "The policy failed legacy parsing". Values shorter than an ARN that IAM accepts, such as `*`, `*:*` and `arn:aws:iam:*`, are accepted.
- An identity policy write also rejects a value of two to five fields whose first field holds a wildcard, such as `*:aws:iam:*` or `ar?:aws:iam`, other than `*:*`. IAM accepts these, but how IAM evaluates them was not measured, so ExtendDB does not accept them. This is a deviation from IAM.
- A role trust policy write (create role on the management API and the console role form) rejects a value that does not split into six fields, a JSON number or boolean included. The error names the key and the value, for example `Arn condition on aws:PrincipalArn holds "*", which does not have the six fields of an ARN`.
- AssumeRole refuses a session policy that does not load, such as one with a malformed CIDR. It also refuses one that holds an Arn value an identity policy write rejects. For both it answers `400` with `MalformedPolicyDocument` and issues no credentials. Before, it issued credentials for both: every request with them failed for the first, and the second worked. The `Version` and `Sid` checks of a policy write do not apply to a session policy.

**Who is affected.** A deployment with a stored identity policy, permissions boundary, session policy or role trust policy that uses an Arn operator with a value shorter than an ARN. Values IAM accepts now evaluate as IAM evaluates them:

- `ArnEquals` and `ArnLike` with `*` matched every ARN and now match none. `ArnNotEquals` and `ArnNotLike` with `*` now hold for every ARN.
- A value of two to five fields that starts with `arn`, such as `arn:aws:iam:*`, matched nothing and now matches the ARNs whose leading fields match it. An `Allow` gated on `ArnNotEquals: "arn:aws:iam:*"` granted every IAM principal and now grants none, and a `Deny` gated on `ArnEquals: "arn:aws:iam:*"` now applies to them. An `Allow` gated on `ArnNotEquals: "arn:aws:dynamodb:*"` still grants every IAM principal, as on IAM, because that value names another service.

**A stored value that the write checks now reject.** The write checks do not run when a stored policy loads, so every stored identity policy, boundary and session policy keeps loading after the upgrade, and no principal is locked out by a policy that fails to parse. Most such values evaluate as written, as before the upgrade. That includes the "only me" shape `"ArnEquals": {"aws:PrincipalArn": "arn:aws:iam::${aws:PrincipalAccount}:user/${aws:username}"}`, which keeps matching the caller's own ARN, and values with an empty partition, which match no ARN. A few values fail their condition closed instead: a `Deny` holding one applies to every request its action, resource and other conditions match, and an `Allow` holding one grants nothing. They are a value whose first field holds no `${` and does not match `arn`, `""` included, and a value of two to five fields whose first field holds a wildcard, other than `*:*`. A value with `${` and fewer than five written `:` fails closed as before, `${aws:PrincipalArn}` included. In a `2012-10-17` document, a value with a reference that holds a `}` followed by a `:`, as a quoted default can, also fails closed when its expansion has two to five fields. An example is `arn:aws:iam::${aws:PrincipalAccount, '}:'}`, which expands to `arn:aws:iam::<account id>`. In a `2012-10-17` document, a value whose first field holds `${` also fails closed when its expansion has six fields, as `${aws:PrincipalTag/kind, 'arn'}:aws:iam::123456789012:user/*` has. Its first field then comes from the variable. How IAM evaluates these values was not measured. A value whose references hold every `:`, such as `${x, '}:::::'}`, expands to one field and matches nothing, as the IAM policy simulator answered. To find these values before the upgrade, read the stored policies: `extenddb manage list-user-policies`, `list-group-policies` and `list-role-policies` return each inline policy with its document, and `get-user-boundary` and `get-role-boundary` return the permissions boundaries. A rewrite of a policy goes through the write checks, so a policy that holds the "only me" shape has to change it when it is next written, for example to `"ArnLike": {"aws:PrincipalArn": "arn:aws:iam::<account id>:user/${aws:username}"}`, which puts the variable in the resource field, or to `"StringEquals": {"aws:username": "<user name>"}`.

**Trust policies.** A stored trust policy is evaluated statement by statement, so a value the trust write check rejects fails its own statement closed: a `Deny` holding it blocks every caller and an `Allow` holding it grants no one. A six-field value whose first field holds no `${` and does not match `arn`, such as `ARN:aws:iam::123456789012:user/alice`, is accepted at write. IAM accepted a value of the form `ARN:aws:iam::...` in a trust policy. Its statement fails closed in the same way. So does the statement of a value such as `arn:aws:iam::${aws:PrincipalAccount, '}:'}` or `${aws:PrincipalTag/kind, 'arn'}:aws:iam::123456789012:user/*` in a trust policy with `Version` `2012-10-17`, which the write check accepts. Each AssumeRole call on such a role logs a `WARN` line naming the role, the account, the key and the value. A role created before the upgrade with `"ArnEquals": {"aws:PrincipalArn": "*"}` in its trust policy, which the old matcher matched for every caller, cannot be assumed through that statement after the upgrade. ExtendDB has no route that replaces a stored trust policy, so the only repair is `extenddb manage delete-role` followed by `create-role` with a corrected trust policy. Deleting a role removes its tags and ends its active sessions, so record the tags before deleting it and add them again after. Its inline policies and its permissions boundary stay in the catalog under the role's name and apply to the role created again with that name.

**Custom `AuthorizationStore` implementations.** `AuthorizationStore::fetch_user_group_policies` now returns each policy document with the name of its group, as `(group_name, policy_document)` pairs, so the server can name the group when a group policy fails to load. The SQLite, PostgreSQL, Cassandra and MongoDB stores are updated. An implementation outside this repository has to return the pairs.

---

### v0.1.15: console account pages serve an IAM user its own account only

**What changed.** Every console page and form under `/console/accounts/{account_id}` now redirects an IAM-user session to `/console` when `{account_id}` is not the session's own account, and the answer is the same whether or not an account has that ID. Before this release the account, user, group and role pages checked only that a console session existed. An IAM user who requested another account's ID read that account's name, the names of its users, groups and roles, each user's access key IDs, inline policy names, groups and tags, and each role's trust policy. The forms under that path already refused IAM users, except the access key forms, which accept an IAM user's own keys. A refused form for another account now redirects to `/console`. Before this release 8 of the 17 forms redirected to a page of that account (the forms that create and delete users, groups and roles, and that add and remove group members), the delete account form redirected to `/console/accounts`, and the 2 access key forms and 6 policy forms redirected to `/console`. The console home page now shows the deployment's account count and admin count to admin sessions only.

**Who is affected.** IAM users who opened another account's pages in the console. They are redirected to `/console`. Every page an admin session sees is unchanged.

No catalog migration is required.

---

### v0.1.15: console pages serve an IAM user its own user page and access keys only

**What changed.** In its own account an IAM-user console session now opens only its own user page and the forms that create and delete its own access keys. These are the access key reads and writes the management API gives the same user. The console has no form to change the password or import a key. Every other page under `/console/accounts/{account_id}` redirects the session to `/console`: the account page, the pages of the account's other users, every group page, every role page, and the new user, new group, new role and policy forms. The account list at `/console/accounts` also redirects it, and the navigation bar shows the Accounts link to admin sessions only. Each handler makes its check before it reads the account, user, group or role in the path, so another user's name and a name that no user has get the same answer. The only read before the check is the session check, which reads the password hash of the session's own principal. Before this release an IAM-user session read every page of its own account. The account page named every user, group and role, a user page showed that user's access key IDs, inline policy names, groups and tags, a group page showed its members and inline policy names, and a role page showed its trust policy, inline policy names and tags. The account list showed the account's name. The management API answered the same reads with HTTP 403.

An IAM user's own user page now lists its access keys, with the forms that create and delete them, and leaves out the user's inline policies, groups and tags, which the management API does not give the user either. The console home page now links an IAM-user session to its own user page instead of the account page.

The forms that change users, groups, roles and policies already refused IAM users. A refused form now redirects to `/console`. Before this release, in an IAM user's own account, the 8 forms that create and delete users, groups and roles and that add and remove group members redirected to the account page or the group page, and the delete account form redirected to `/console/accounts`. The new account form and its submission, `GET` and `POST /console/accounts/new`, also sent an IAM user to `/console/accounts`. The policy forms already redirected to `/console`.

**Who is affected.** IAM users who opened pages of their own account other than their own user page, or who read their own policies, groups or tags on that page. They are redirected to `/console`, or no longer see those sections. Admin sessions see every page as before.

No catalog migration is required.

---

### v0.1.15: IAM tag condition keys apply to TagResource, UntagResource and CreateTable

**What changed.** `aws:TagKeys` and `aws:RequestTag/<key>` now resolve on the three operations that carry a tag set, as the AWS service authorization reference lists them. `TagResource` and `CreateTable` populate both keys from `Tags`: `aws:RequestTag/<key>` holds the value of the tag named `<key>`, and `aws:TagKeys` lists the tag keys in request order. `UntagResource` populates `aws:TagKeys` from `TagKeys` and leaves `aws:RequestTag/<key>` absent. Every other operation leaves both keys absent, `ListTagsOfResource` included, and so does a request whose tag list is empty. Before this release both keys were absent on every data-plane request, so a statement that named either key did not depend on the tags of a tag operation.

`aws:TagKeys` is a multivalued key. A bare operator on it, one with no `ForAnyValue:` or `ForAllValues:` prefix, never matches while the key is present, as for `dynamodb:Attributes` and `dynamodb:LeadingKeys`. Tag names in `aws:RequestTag/<key>` match without regard to case, under Unicode case folding. That folding also equates the sharp s with `ss`, which the service does not (measured 2026-10-27), so a `Deny` on `aws:RequestTag/STRASSE` applies to a tag named `Straße` on ExtendDB and not on the service, and an `Allow` gated on `aws:RequestTag/STRASSE` grants a request carrying `Straße` on ExtendDB where the service would not (inferred from the same measurement; the Allow direction was not run). A request that names one tag under two spellings that fold to one name, with differing values, fails the statement closed: a `Deny` that reads the key blocks and an `Allow` that reads it does not grant. The variable `${aws:TagKeys}` in a condition value has no value, because a multivalued key has no single value to put there: a positive operator such as `StringEquals` is false against it and a negated one such as `StringNotEquals` true, even for a request value equal to its text, as IAM evaluates it (measured with the IAM policy simulator on 2026-10-31).

**Who is affected.** Any deployment with a policy statement that names `aws:TagKeys` or `aws:RequestTag/<key>` in a condition: inline user, group and role policies, user and role permissions boundaries, and session policies. Role trust policies already resolved both keys from the session tags of the `AssumeRole` call. One trust-policy case changes: the variable `${aws:TagKeys}` in a condition value has no value there too, where it used to expand to one session tag key in hash order. A statement that was inert on tag operations now applies to `TagResource`, `UntagResource` and `CreateTable`:

- A `Deny` written to block a tag key or tag value now blocks the requests that carry it. `ForAnyValue:StringEquals` on `aws:TagKeys` and `StringEquals` on `aws:RequestTag/<key>` did not match before.
- An `Allow` gated on `ForAllValues:StringEquals` on `aws:TagKeys` used to grant for any tag keys, because the absent key satisfied it. It now grants only when every tag key in the request is in the list.
- `Null` with value `true` on `aws:TagKeys` matched every request before. It no longer matches a request that carries tag keys, and `Null` with value `false` now matches it.
- A bare negated operator on `aws:TagKeys` (`StringNotEquals`, `StringNotLike`) matched on the absent key before. It no longer matches a request that carries tag keys. It still matches every operation that leaves the key absent, as IAM does (measured with `iam simulate-custom-policy` on 2026-10-24), so an `Allow` gated on it stops granting the tag requests and keeps granting the other operations.
- A `Deny` gated on a bare negated operator on `aws:RequestTag/<key>` (`StringNotEquals`) matched on the absent key before, so it blocked every request its `Action` covered. It now stops blocking a `TagResource` or `CreateTable` request whose tag carries an allowed value, and still blocks a request that omits the tag.

This change needs no catalog migration of its own. Before upgrading a deployment that restricts tagging, check the policies of each account for the statements above.

### v0.1.15: IAM: `?` and `*` count UTF-16 code units

**What changed.** `?` in a policy pattern matches one UTF-16 code unit and `*` matches any number of them, as in IAM. Before 0.1.15 both counted bytes of the value's UTF-8 encoding. The rule applies to `Action`, `NotAction`, `Resource` and `NotResource` patterns and to the `StringLike`, `StringNotLike`, `ArnLike` and `ArnNotLike` condition operators. ASCII values evaluate as before.

**Who is affected.** A policy whose pattern uses `?` against a request value with a character outside ASCII. A character up to U+FFFF, such as `é` or `日`, is one unit and now takes one `?`; before this release it took one `?` per byte (two for `é`, three for `日`). A character above U+FFFF, such as an emoji, is two units and takes `??`, where it took four. A pattern written with one `?` per byte stops matching such a value and a pattern with one `?` per unit starts matching it, so a `Deny` or an `Allow` that relies on such a pattern can change its decision. Review policies that use `?` on condition keys that carry caller data, such as `dynamodb:LeadingKeys` and `dynamodb:Attributes`. No catalog migration is required.

### v0.1.15: `dynamodb:Attributes` holds the attributes every item request names

**What changed.** `dynamodb:Attributes` now holds the top-level names of the attributes a request names on `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan`, `SearchVectors`, `BatchGetItem`, `BatchWriteItem`, `TransactGetItems` and `TransactWriteItems`, as the security model manual lists them per operation. Before this release the key was read from `ProjectionExpression` alone, on single-table requests only, and a projected document path was compared as the whole path: the key was absent on `PutItem`, `UpdateItem` and `DeleteItem`, on reads that use `AttributesToGet`, and on every batch and transaction request, and a projection of `secret.a` held `secret.a` instead of `secret`. The key now also holds the attributes a condition or filter expression reads, the target of each update expression action, the legacy `Expected`, `AttributeUpdates`, `QueryFilter` and `ScanFilter` names, `ExclusiveStartKey`, the attributes in a `Query` key condition, and on every item operation other than `SearchVectors` the key attributes of the table and of the index a `Query` names. The first page of a `Scan` of an index holds the table's key attributes and not the index's (measured on DynamoDB 2026-11-09 for the keys of a global secondary index and the sort key of a local secondary index). A later page carries an `ExclusiveStartKey` that holds the table's and the index's key attributes, and the key holds them. DynamoDB does the same: it refused a later page of a `Scan` of a global and of a local secondary index under an `Allow` whose `ForAllValues` list holds only the table's keys, and under a `Deny` on the global secondary index's partition key or the local secondary index's sort key (measured 2026-11-10). The key does not hold the attributes a `SET` value reads.

**Who is affected.** Any deployment with a policy statement that names `dynamodb:Attributes` in a condition. On a table that exists, every item request other than `SearchVectors` now carries the key, holding at least the table's key attributes, so a `ForAllValues` condition no longer holds vacuously on an absent key, a `ForAnyValue` condition can match, `Null` with value `true` stops matching and `Null` with value `false` starts matching. A `SearchVectors` still holds only the names in its `ProjectionExpression` and leaves the key absent when it has none. Statements of these shapes now decide differently:

- A `Deny` gated on a `ForAnyValue:String*` operator that matches an attribute's name (`StringEquals`, `StringLike`, `StringEqualsIgnoreCase`) now applies to writes that name the attribute, to update actions that target it, to `AttributesToGet` reads, to projections of a path inside it, to conditions and filters that read it, and to batch and transaction requests. It did not apply to them before.
- A `Deny` gated on a negated `ForAnyValue:String*` operator (`StringNotEquals`, `StringNotLike`, `StringNotEqualsIgnoreCase`) now applies to every item request whose names fall outside its list, the key attributes included, so the list must hold the key attributes of the table and, for a `Query` of an index or a later page of a `Scan` of an index, of every index the statement covers (the `Query` rule measured on DynamoDB 2026-11-09 on a global secondary index, and the later-page rule on 2026-11-10 on a global and a local secondary index). A list that omits them now refuses every `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan`, batch and transaction request on the table.
- An `Allow` gated on `ForAllValues:StringEquals` used to grant every request that left the key absent, whatever attributes it named, because the absent key satisfied it. It now grants only when every name the request holds is in the list. A list that omits the table's key attributes stops granting `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan` and the batch and transaction requests (measured on DynamoDB 2026-11-01 for `GetItem`, `Query`, `Scan`, `UpdateItem`, `DeleteItem` and a `BatchWriteItem` `DeleteRequest`); add the key attributes of the table and, for a `Query` of an index or a later page of a `Scan` of an index, of every index the statement covers. A `Query` of an index holds the index's full key schema, its sort key included, and the first page of a `Scan` of an index holds the table's key attributes only (measured on DynamoDB 2026-11-09 on a global secondary index). A later page of a `Scan` of an index holds the index's key attributes from its `ExclusiveStartKey`, and DynamoDB refused such a page under an `Allow` whose list holds only the table's keys (measured 2026-11-10 on a global and a local secondary index).
- An `Allow` gated on a `ForAnyValue:String*` operator now grants every item request its `Action` covers that holds a name the list matches. Before, it granted only a single-table request whose `ProjectionExpression` named one. A `BatchWriteItem` is evaluated once per table, with the union of that table's item names, so an `Allow` of `BatchWriteItem` over `["name"]` grants a batch that puts `{pk, name}` and `{pk, ssn}` on one table and writes both items, and refuses a batch that puts `{pk, ssn}` alone, as on DynamoDB (measured 2026-11-01). A list that holds a key attribute grants every item request other than `SearchVectors` that the `Action` covers, because each holds the table's key attributes; DynamoDB puts them in the key on `GetItem`, `Query`, `Scan`, `UpdateItem`, `DeleteItem` and a `BatchWriteItem` `DeleteRequest` (measured 2026-11-01). An `Allow` of `GetItem` over `["pk"]`, on a table keyed on `pk`, grants every `GetItem` on the table, one with no projection included, which returns the whole item.
- An `Allow` of `PutItem` gated on `ForAnyValue:StringNotEquals` over `["ssn"]` granted no `PutItem` before, and now grants one of `{pk, ssn}`, because `pk` is outside the list. An `Allow` of `PutItem` gated on `ForAllValues:StringNotEquals` over `["ssn"]` granted every `PutItem` before, because the absent key satisfied it, and now refuses one of `{pk, ssn}` and grants one of `{pk, name}`.
- `Null` with value `true` matched every request that left the key absent before. A statement gated on it no longer matches any item request except a `SearchVectors` with no `ProjectionExpression` and, on a table that does not exist, a `GetItem`, transaction `Get` or `BatchGetItem` that names no attribute outside its keys, a `Query` whose key condition the key condition parser refuses and that names none elsewhere, and a `Scan` that names none. A `Deny` gated on it stops refusing the other item requests and an `Allow` gated on it stops granting them, as on DynamoDB (measured 2026-11-01 on `GetItem` and `Scan`).
- `Null` with value `false` matched only a single-table request with a `ProjectionExpression` before, and now matches every item request that carries the key. An `Allow` gated on it, written to require that a read names its attributes, now grants each of these requests that its `Action` covers, a read with no projection and its whole item included, and a `Deny` gated on it now refuses them.

A `DeleteItem` and a read with no projection hold only the names the request gives, not those of the stored item, so a `Deny` on an attribute blocks neither deleting an item that holds it nor reading the item with no projection, as on DynamoDB (measured 2026-10-31). Nor does it stop an `UpdateItem` from copying the attribute's value into another attribute through a `SET` value such as `SET #n = ssn`, as on DynamoDB (measured 2026-11-01). No catalog migration is required. Before upgrading, check the policies of each account for the statements above.

---

### v0.1.15: the console metrics dashboard is admin only, and admin-only console pages redirect IAM users

**What changed.** The console metrics dashboard (`/console/metrics`) and its data feed (`/console/metrics-data`) now serve admin sessions only. An IAM-user session that opens the dashboard is redirected to `/console`, the data feed answers it with HTTP 403 and no metric data, and the navigation bar no longer shows IAM users the Metrics link. Before this release any console session could read the feed. The metrics table had no account column then, so the feed held the table names, index names, operations, request counts and latencies of every account. The page put an IAM user's account id in a script variable that no script read, and the server sent every row. The Settings and Cache pages already served admin sessions only. They now redirect an IAM-user session to `/console` instead of answering HTTP 403, and the navigation bar no longer shows IAM users the Settings and Cache links.

**Who is affected.** IAM users who opened the console's metrics dashboard. They lose the dashboard. A client that expected HTTP 403 from the Settings page, the Cache page or the cache form for an IAM-user session now gets a redirect to `/console`. Admin sessions get the same dashboard and data as before, and the admin-authenticated `/metrics` endpoint is unchanged.

No catalog migration is required.

---

### v0.1.15: Streams: a `StreamArn` with another partition is refused

DescribeStream and GetShardIterator now refuse a client-built `StreamArn` with the `arn:aws-cn:` or `arn:aws-us-gov:` partition with `ValidationException` "Invalid StreamArn", also on a deployment whose `server.region` is a China or GovCloud region. The server issues every stream ARN as `arn:aws:`, so a `StreamArn` taken from DescribeTable or ListStreams is not affected. No catalog migration is required.

---

### v0.1.15: numbers and table names are checked as DynamoDB checks them, and expression depth is limited

**What changed.** Four changes refuse requests that earlier releases accepted or answered with another error. Each answers `ValidationException`: for numbers, names and ARNs with the message DynamoDB returns; the expression depth limit is ExtendDB's own, and what DynamoDB does with deeply nested expressions was not measured.

- Numbers on every key and item path (#620). Before this release only the PutItem item and UpdateItem's update values were checked. Every other path stored or looked up an `N` or `NS` value such as `abc` or `1E126` as written. Now the keys of GetItem, DeleteItem, UpdateItem, BatchGetItem and TransactGetItems, the items and keys of BatchWriteItem and TransactWriteItems, the `ExpressionAttributeValues` and legacy `Expected` values of PutItem, DeleteItem and UpdateItem, and the `ExpressionAttributeValues` of a TransactWriteItems Update and of a Put or Delete with a `ConditionExpression` are checked: an `N` value `abc` in a key is refused. A refused batch or transaction writes nothing, where earlier releases stored the whole request. In ImportTable, a value that is not a number ends the import of its file and a number out of range skips its row, and an import that refused a row ends `FAILED` with `ItemValidationError`, where earlier releases reported `COMPLETED`. A number in `ExpressionAttributeValues` that is refused no longer gets the `ExpressionAttributeValues contains invalid value: ... for key :v` wrapper. Query and Scan inputs are not checked yet, and zeros such as `0E126` are still stored as `0`.
- Number exponents (#619). An exponent between the 32-bit and 64-bit limits answers `Number overflow` or `Number underflow`, where earlier releases answered `cannot be converted to a numeric value`: `1E2147483648` is now `Number overflow`. The values refused are the same; only the message changes.
- Table names, index names and ARNs (#830). They are checked before authorization. A name outside `[a-zA-Z0-9_.-]+`, or one that holds U+0000, gets `ValidationException`, where PostgreSQL answered HTTP 500 "Internal error during authorization". A caller with no permission now gets the `ValidationException` for a bad name, as on DynamoDB, and `AccessDeniedException` for the name of a table that exists. A malformed ARN in a name field or an ARN field gets the sentence DynamoDB gives for that field, such as "Invalid StreamArn" or "Invalid Backup ARN".
- Expression nesting depth (#1000). Each parenthesis and each `if_not_exists` or `list_append` call in an `UpdateExpression`, and each nested `size` call in a condition or filter, counts one level against `max_expression_depth` under `[limits]` (default 150). Past it the request gets `ValidationException` "Invalid UpdateExpression: expression nesting depth exceeded" (or "Invalid ConditionExpression: ..." or "Invalid FilterExpression: ..."), and nothing is written. Earlier releases had no limit there, and a debug build of the server stopped with a stack overflow on 681 nested parentheses in a `SET` value. PartiQL, new in this release, applies the same limit: at the default, a PartiQL `UPDATE` with 76 or more nested `if_not_exists(a, a + ...)` steps gets `ValidationException` "expression nesting depth exceeded".

**Who is affected.** A client that sends malformed numbers, names or ARNs, or deeply nested expressions, and relied on the earlier answer: it now gets `ValidationException`, and its batch or transaction writes nothing. A client that matches error text changes for the messages above. An item stored under an invalid number key before the upgrade can be read only by Scan or Query, which do not check the number yet, and removed only with its table. No catalog migration is required.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
