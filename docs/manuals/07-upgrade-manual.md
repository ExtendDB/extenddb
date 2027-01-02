---
description: "Upgrading an ExtendDB deployment from one version to the next, with the catalog migrations each release requires."
---

# Upgrading

> See [NOTICE](https://github.com/ExtendDB/extenddb/blob/main/docs/NOTICE.md) for important disclaimers.

## Current Status

1.3.0 carries catalog migrations 1 to 15 and adds no configuration key. A deployment on 1.2.0 stops every server and runs `extenddb migrate --yes` of the 1.3.0 binary once, which applies migration 15. Then it starts the 1.3.0 servers (see the paragraph on migration 15 below and the [General Upgrade Procedure](#general-upgrade-procedure)). Migration 15 is breaking on PostgreSQL, SQLite and Cassandra. A rollback to 1.2.0 there restores the pre-upgrade backups: both databases on PostgreSQL, the database copy on SQLite and the snapshots on Cassandra. On MongoDB the migration counts as additive, so a rollback there starts the 1.2.0 binary on the same catalog. On every backend, a rollback keeps the configuration (see the [Rollback Procedure](#rollback-procedure)). The answers that change are listed under [Behavior Changes by Release](#behavior-changes-by-release) with a `v1.3.0:` heading. A deployment on 1.1.0, 1.0.0 or 0.1.15 stops every server and runs `extenddb migrate --yes` of the 1.3.0 binary once, which applies migrations 13, 14 and 15. The next paragraph says where migrations 13 and 14 are breaking, and what a rollback to those releases takes.

1.2.0 carries catalog migrations 1 to 14 and adds configuration keys. A deployment on 1.1.0, 1.0.0 or 0.1.15 stops every server and runs `extenddb migrate --yes` of the 1.2.0 binary once, which applies migrations 13 and 14. Then it starts the 1.2.0 servers (see the paragraphs on migrations 13 and 14 below and the [General Upgrade Procedure](#general-upgrade-procedure)). Migration 13 is breaking on PostgreSQL, so a rollback to an earlier release there restores both databases from the backups taken before the upgrade. Migration 14 is breaking on Cassandra, so a rollback to an earlier release there restores the snapshots taken before the upgrade. On every backend, a rollback deletes from the configuration each key that 1.2.0 added (see the [Rollback Procedure](#rollback-procedure)). The answers that change are listed under [Behavior Changes by Release](#behavior-changes-by-release) with a `v1.2.0:` heading. A deployment on 1.0.0 or 0.1.15 also takes the steps that the next paragraph gives for 1.1.0.

1.1.0 carries the same catalog migrations as 0.1.15 and 1.0.0, 1 to 12, adds no configuration key and writes backups in the format 1.0.0 reads. A catalog that 1.0.0 served is Current under 1.1.0, so a deployment on 1.0.0 stops its servers and starts the 1.1.0 binary with no `migrate` step, and a rollback to 1.0.0 starts the 1.0.0 binary on the same catalog and configuration (see the [Rollback Procedure](#rollback-procedure)). The answers that change are listed under [Behavior Changes by Release](#behavior-changes-by-release) with a `v1.1.0:` heading. Among them, Query refuses a malformed number in `ExpressionAttributeValues` before it looks the table up, and checks the types of its key condition values before it reads any item ([the v1.1.0 entry](#v110-query-checks-its-values-against-the-number-rules-and-the-key-schema)). On PostgreSQL, `extenddb catalog-check --fix` of 1.0.0 drops the data tables of live tables, and the 1.1.0 command does not ([the v1.1.0 entry](#v110-catalog-check-on-postgresql-names-the-data-tables-as-the-server-does-and---fix-keeps-live-tables)). Before upgrading a PostgreSQL deployment, check `PGHOSTADDR` and the `.pgpass` passwords that ExtendDB reads, since 1.1.0 reads them as libpq does ([the v1.1.0 entry](#v110-postgresql-connections-read-pghostaddr-hostaddr-and-pgpass-as-libpq-does-and-a-source-build-needs-rust-1940)). A deployment on 0.1.15 also takes the steps that the next paragraph gives for 1.0.0.

1.0.0 carries the same catalog migrations as 0.1.15, 1 to 12. A catalog that 0.1.15 migrated is Current under 1.0.0, so a deployment on 0.1.15 stops its servers and starts the 1.0.0 binary with no `migrate` step, and a rollback to 0.1.15 starts the 0.1.15 binary on the same catalog and configuration while the deployment has not run `extenddb encryption-key switch`. 1.0.0 also refuses to start on a catalog key that is not 32 bytes in base64 (0.1.15 started on one and failed every signed request), keeps the key in locked memory, and adds an optional KEK file outside the catalog (see [the v1.0.0 entry](#v100-the-catalog-key-is-checked-at-startup-and-kept-in-locked-memory-a-kek-file-is-optional)). On Cassandra, 1.0.0 reads and writes at `LOCAL_QUORUM` where 0.1.15 read many of its rows at `ONE`, so a request fails while fewer than a quorum of its keyspace's replicas are up, which at a replication factor of 2 means one replica down: use a replication factor of 3 before the upgrade (see [the v1.0.0 entry](#v100-cassandra-reads-and-writes-at-local_quorum)). The paragraphs below on catalog migrations 1 to 12, and on a rollback to 0.1.14 or an earlier release, are for a deployment on 0.1.14 or an earlier release. The notes on `[backup.store]` and on backups taken by 0.1.14 and earlier releases apply to every deployment.

This release versions the PostgreSQL, SQLite, Cassandra and MongoDB catalogs by a migration ledger and carries catalog migrations 1 to 15, which `extenddb migrate --list` prints. **Every deployment created by 0.1.14 or an earlier release runs `extenddb migrate --yes` once** before a server of this release starts on it, or starts that server once with `extenddb serve --migrate` ([Applying migrations at startup](#applying-migrations-at-startup)): by default a server refuses a catalog with pending migrations. Migration 1 brings the catalog of every earlier release to migration 1's schema, migration 5 drops `continuous_backups`, a table and on MongoDB a collection (see [Catalog 0.0.5](#catalog-005)), and migration 6 adds the backup catalog index and the restore job records ([below](#migration-6-the-backup-catalog-index)). Migration 7 adds the `stream_pending` table to the PostgreSQL data database, where a write stores its stream record until the record gets its sequence number after the write commits; it does not apply to the other backends. Migration 8 adds the `restore_progress` table to the PostgreSQL data database, where a store-backed restore records each data file it applied; it does not apply on the other backends either.

Migration 9, `warm_throughput`, adds a nullable `warm_throughput` column to the `tables` and `indexes` catalog tables on PostgreSQL, SQLite and Cassandra. It holds the `WarmThroughput` a client sets on a table or a global secondary index, which `DescribeTable` reports; nothing acts on the value (see [Differences from DynamoDB](../differences-from-dynamodb.md)). Tables created before the migration report the defaults for their billing mode. On MongoDB it changes nothing, since the catalog collections have no validator, and the ledger records it as not applicable. Migration 9 is breaking: to go back to a release without it, restore the backup taken before the upgrade (see [Rollback Procedure](#rollback-procedure)).

Migration 10, `account_metrics`, replaces the catalog's `metrics` table (on MongoDB, collection) with `account_metrics`, whose rows record the account they were recorded for. On SQLite, PostgreSQL and Cassandra the account is part of each row's key. Two accounts that each have a table of the same name now keep their own metrics rows, where before they wrote to one (see [Metrics carry their account](#v0115-metrics-carry-their-account-catalog-migration-required)). The rows of `metrics` are dropped, not copied: they carry no account, and the server keeps metrics for a day, so `/metrics` and the console dashboard show no history from before the upgrade. On Cassandra with `auto_snapshot` on (Cassandra's default), dropping `metrics` keeps a snapshot of it on disk; `nodetool clearsnapshot` removes it. Migration 10 is breaking: a server of an earlier release writes and reads `metrics`, so stop every server of an earlier release before running `extenddb migrate --yes`, and to go back restore the backup taken before the upgrade (see [Rollback Procedure](#rollback-procedure)).

Migration 11 rewrites the attribute names that a PostgreSQL deployment stores in its catalog, so that a name can hold U+0000. It does not apply to the other backends (see step 4 of the [general upgrade procedure](#general-upgrade-procedure)).

Migration 12, `unique_access_key_ids`, gives the MongoDB `access_keys` collection a unique index on the access key ID (see step 4 of the [general upgrade procedure](#general-upgrade-procedure)); it does not apply on the other backends.

1.2.0 adds migration 13, `escape_control_chars`, which re-encodes the item documents that a PostgreSQL deployment stored before it, so that a document can hold U+0000, and runs only with every server of an earlier release stopped (see [the v1.2.0 entry](#v120-u0000-in-strings-on-postgresql-and-mongodb-catalog-migration-13)). It does not apply on the other backends, where `extenddb migrate --yes` records it as not applicable. A deployment on 0.1.15, 1.0.0 or 1.1.0 runs `extenddb migrate --yes` once for it, on every backend.

1.2.0 adds migration 14, `principal_creation_seconds`, which sets the stored creation times of Cassandra users and roles to whole seconds (see [the v1.2.0 entry](#v120-on-cassandra-creation-times-are-read-to-the-millisecond-so-a-user-or-role-recreated-in-the-same-second-gets-a-new-awsuserid-catalog-migration-14)). Each user and role then keeps its `aws:userid`. It does not apply on the other backends, where `extenddb migrate --yes` records it as not applicable. The same `extenddb migrate --yes` run applies it.

Migration 15, `table_class_updates`, adds a nullable `table_class_updates` column to the `tables` catalog table on PostgreSQL, SQLite and Cassandra. It holds the times of a table's `TableClass` changes of the last 30 days. UpdateTable counts them. After two changes it refuses a `TableClass` that names `STANDARD` or `STANDARD_INFREQUENT_ACCESS` with no other member, the class in force included. It serves a `TableClass` beside another member as before, and it does not count it. The note for #2013 in [Behavior Changes by Release](#behavior-changes-by-release) has the details. Tables created before the migration have no recorded change. On MongoDB it changes nothing, since the catalog collections have no validator, and the ledger records it as not applicable, which counts as additive. Migration 15 is breaking on PostgreSQL, SQLite and Cassandra: to go back to a release without it there, restore the backup taken before the upgrade. On MongoDB a 1.2.0 server serves the migrated catalog, so a rollback there needs only the 1.2.0 binary (see [Rollback Procedure](#rollback-procedure)).

Migration 16, `idempotency_token_ttl`, gives the MongoDB `idempotency_tokens` collection a TTL index of 600 s, `created_at_-1`, in place of the 540 s index `created_at_1` that migration 1 created. A `TransactWriteItems` token is then kept for 10 minutes, as on the service. It does not apply on the other backends, where `extenddb migrate --yes` records it as not applicable. On MongoDB, migration 16 is breaking: to go back to a release without it, restore the backup taken before the upgrade (see [Rollback Procedure](#rollback-procedure)).

Migration 17, `login_attempts_by_source`, replaces the Cassandra catalog's `login_attempts` table with `login_attempts_by_principal` and `login_attempts_by_source`. Each failed login is a row of `login_attempts_by_principal`, and a failed login that has a source address is also a row of `login_attempts_by_source`. The key of a row is its millisecond and a random `attempt_id`, so two failures in the same millisecond are two rows. The login rate limiter counts the failures of a source address in one partition of `login_attempts_by_source`, where before it read every partition of `login_attempts`. Both tables have a `gc_grace_seconds` of 960, the age in seconds past which the server's sweep deletes a failed login. So the sweep's reads count only the tombstones of the last 16 minutes. These tables need no `nodetool repair` within those 960 seconds. If a replica misses a delete, the row can come back after 960 seconds. It is then older than the 15 minutes the limiter counts, if the clocks of the ExtendDB servers and Cassandra nodes agree within 60 seconds. `attempted_at` is the server's time, and a node counts the 960 seconds of a tombstone by its own clock. The next sweep deletes the row. The migration empties `login_attempts` with TRUNCATE and keeps the empty table. After the migration, no release reads or writes it. Cassandra runs a TRUNCATE only while every node of the cluster is up. `init` of a new catalog does not send it: the table that migration 1 creates in that `init` is empty. `migrate --yes`, `serve --migrate` and `migrate --yes --reconverge` need every replica of the catalog keyspace, as for every catalog migration. With a node down that holds a replica, they apply no migration. At a replication factor of 3 they exit 6 when the lock timeout ends. At a replication factor of 2, they exit 1 at the read of the ledger. Some nodes hold no replica of the catalog keyspace, such as the nodes of a datacenter that the keyspace does not replicate to. With such a node down, the three commands exit 1 at migration 17 with `Error during truncate: Cannot achieve consistency level ALL`. Run the command again when every node is up. On a cluster that runs `CassandraAuthorizer`, the application role that `init` creates has no DROP permission on the catalog keyspace. `migrate --yes` and `serve --migrate` run as that role, so the migration cannot drop the table. The limits count from zero when the new servers start, because the migration copies none of the failures recorded before it. It does not apply on the other backends, where `extenddb migrate --yes` records it as not applicable. On Cassandra, migration 17 is breaking: to go back to a release without it, restore the backup taken before the upgrade (see [Rollback Procedure](#rollback-procedure)).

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

A migration is additive when the previous release serves the catalog correctly with it applied, and breaking otherwise. Migrations 1 to 7 and 9 to 17 are breaking. Migration 8 creates a table in the PostgreSQL data database that the previous release never reads; on PostgreSQL it is declared breaking only because the job that proves an additive declaration against the old binary does not yet exist (CONTRIBUTING, step 4 of adding a migration), and on SQLite, MongoDB and Cassandra it does not apply (`migrate --list` prints it as not applicable, and `migrate` counts it as additive). On MongoDB migration 15 does not apply, and `migrate` counts it as additive. Migration 16 applies on MongoDB only, and migration 17 on Cassandra only. On the other backends each of them does not apply, and `migrate` counts it as additive. Do not run a server of 0.1.14 or an earlier release against a migrated catalog. A binary of those releases that writes to a migrated catalog (its `migrate --yes`, or a SQLite dev server) leaves it WrittenByOlderRelease. `migrate --yes --reconverge` repairs it by running the convergent migrations again. Migration 2, which rewrites stored policies, migration 11, which rewrites stored attribute names on PostgreSQL, migration 13, which re-encodes stored strings on PostgreSQL, and migration 14, which sets the creation times of Cassandra users and roles to whole seconds, are not convergent: the repair skips them and prints a line for each that says so (see the v0.1.14 notes below).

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

For releases that include catalog changes. An upgrade from any earlier release to 1.3.0 takes every step. From 1.2.0, step 4's `migrate` lists only migration 15 as pending and exits 3, and `migrate --yes` applies it. On PostgreSQL, SQLite and Cassandra it adds the `table_class_updates` column ([the v1.3.0 entry](#v130-updatetable-refuses-a-tableclass-after-two-class-changes-of-a-table-in-30-days-catalog-migration-15-breaking-on-postgresql-sqlite-and-cassandra)), and on MongoDB it records migration 15 as not applicable. From 0.1.15, 1.0.0 or 1.1.0, step 4's `migrate` lists migrations 13, 14 and 15 as pending and exits 3. `migrate --yes` applies migration 15 as it does from 1.2.0, and migrations 13 and 14 as the next sentences say. On PostgreSQL it re-encodes the stored strings, with the checks that [the v1.2.0 entry](#v120-u0000-in-strings-on-postgresql-and-mongodb-catalog-migration-13) describes, and records migration 14 as not applicable. On Cassandra it sets the creation times of users and roles to whole seconds ([the v1.2.0 entry](#v120-on-cassandra-creation-times-are-read-to-the-millisecond-so-a-user-or-role-recreated-in-the-same-second-gets-a-new-awsuserid-catalog-migration-14)) and records migration 13 as not applicable. On SQLite and MongoDB it records both migrations as not applicable. From 0.1.15 or an earlier release, before step 1, check the catalog key as [the v1.0.0 entry](#v100-the-catalog-key-is-checked-at-startup-and-kept-in-locked-memory-a-kek-file-is-optional) describes: `migrate` and `verify` do not check it, and `serve` refuses one that is not 32 bytes. On Cassandra, from 0.1.15 or an earlier release, before step 1, raise each keyspace with a replication factor below 3 as [Keyspace replication](../cassandra-setup.md#keyspace-replication) describes ([v1.0.0](#v100-cassandra-reads-and-writes-at-local_quorum) reads and writes at `LOCAL_QUORUM`). From 1.0.0 or 1.1.0 neither check is needed: both releases already refuse such a key and read and write at `LOCAL_QUORUM`. On PostgreSQL, from 1.0.0 or an earlier release, before step 1, make the checks that [the v1.1.0 entry](#v110-postgresql-connections-read-pghostaddr-hostaddr-and-pgpass-as-libpq-does-and-a-source-build-needs-rust-1940) lists under **Before upgrading**. From 1.1.0 or an earlier release, before step 1, take the steps that these v1.2.0 entries give before upgrading: [tags](#v120-tagresource-untagresource-and-createtable-check-tag-keys-and-values-against-dynamodbs-rules), [policy condition keys](#v120-dynamodbselect-dynamodbreturnvalues-and-dynamodbreturnconsumedcapacity-hold-a-value-when-the-request-omits-the-parameter) and [account limits](#v120-createtable-importtable-and-updatetable-enforce-the-table-quota-and-the-provisioned-capacity-maxima). From those releases, for a SQLite database on a read-only mount or owned by another user, take the steps of [the v1.2.0 entry on file modes](#v120-sqlite-database-files-are-created-0600-and-the-commands-that-open-them-set-them-to-0600). The `stop` of 1.2.0 and 1.3.0 does not stop a server that 1.1.0 or an earlier release started with `serve --foreground --write-pid-file` ([the v1.2.0 entry on PID files](#v120-stop-and-status-trust-a-pid-file-only-while-a-server-holds-its-lock)). In step 1, stop such a server with the `extenddb stop` of that release or with `kill <pid>`. The names below in angle brackets are the ones chosen at `extenddb init`: `<catalog-db>` and `<data-db>` (`--catalog-db`, `--data-db`; defaults `extenddb_catalog` and `extenddb`) and `<owner>`, the application role (`--extenddb-user`, default `extenddb`). `<admin>` is the PostgreSQL role `init` connected as (`--pg-user`).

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

On Cassandra, `migrate` connects as the role the config file names, which the server connects as too. `--cassandra-user <role>` connects as another role, with its password in `EXTENDDB_CASSANDRA_PASSWORD` or `--cassandra-pass`; with a wrong password the connect fails at once, and the error asks you to verify the username and password. Migration 1 adopts a catalog that 0.1.14 or an earlier release created: it keeps every setting except the `resource_tag_migration` row, which it deletes, and records itself in a ledger in the catalog keyspace and in every account keyspace. On a cluster that runs `CassandraAuthorizer`, `init` grants the application role SELECT, MODIFY, CREATE and ALTER on the catalog keyspace, those four and DROP on the default account's keyspace, and CREATE ON ALL KEYSPACES, which CreateAccount needs to create a keyspace per account and which also lets the role create tables in every keyspace on the cluster; a run of `migrate --yes --cassandra-user <role>` that creates a missing account keyspace grants the application role the five permissions on it. The `init` of 0.1.14 and earlier granted the application role nothing, so a deployment created before 0.1.15 on such a cluster needs the statements below before `migrate`. `migrate --yes` takes the migration lock, a row in the catalog's `settings` table written by lightweight transactions, and then waits for the registration every running server of this release keeps in the catalog's `extenddb_servers` table, and after `--lock-timeout` exits 6 naming each server. A server renews its registration every 5 s, and every second after a renewal failed, and deletes it when it stops, once every background worker has ended (it leaves it to expire when one could not be stopped); a server that was killed leaves it until it expires, at most 45 s after its last renewal. A server tries its renewals for 30 s after the last one that succeeded, so it keeps serving through an outage of 25 to 30 s, depending on when the outage starts, for example while the only replica of the catalog restarts. After that, 30 to 35 s after its last successful renewal, it answers new requests with `ServiceUnavailable` and registers again, as a PostgreSQL server does after its session ends (above), and stops with exit 1 when a migration holds the lock, when the status changed, or when 30 s pass without a registration. A migration needs every replica of the catalog keyspace reachable: the lock is written at `SERIAL`, the registrations are read at `ALL`, and after each schema statement the runner waits until every live node reports the same schema version. `serve` refuses a catalog with pending migrations, exiting 3 with the pending migrations and the `extenddb migrate --config <config> --yes` command to run, unless it runs under `catalog_upgrade = "apply"` or `--migrate`. A server of 0.1.14 or an earlier release refuses a migrated catalog.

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

The upgrade is not reversible in place when it applies a breaking migration (see [The Catalog Status](#the-catalog-status)). An upgrade from 1.2.0 to 1.3.0 applies migration 15 ([the v1.3.0 entry](#v130-updatetable-refuses-a-tableclass-after-two-class-changes-of-a-table-in-30-days-catalog-migration-15-breaking-on-postgresql-sqlite-and-cassandra)). On PostgreSQL, SQLite and Cassandra migration 15 is breaking, and a 1.2.0 server refuses the migrated catalog with exit status 4. There the rollback restores the backups taken before the upgrade. On PostgreSQL it restores both databases with the steps below. On SQLite it restores the copy of the database files, as [SQLite](#sqlite) below says. On Cassandra it restores the snapshots, as the paragraph on Cassandra below says. On MongoDB, where migration 15 counts as additive, the rollback stops the 1.3.0 servers and starts the 1.2.0 binary on the same catalog. The 1.2.0 `serve`, `migrate` and `verify` accept the catalog and print a warning that names migration 15. 1.3.0 writes items, access keys, stream records, metrics rows and backups in the formats that 1.2.0 reads. A 1.2.0 server keeps the `table_class_updates` field, so after the next upgrade 1.3.0 counts the changes that 1.3.0 recorded before the rollback. The v1.3.0 entries on [transaction tokens](#v130-a-transaction-sent-again-under-its-clientrequesttoken-in-another-form-replays) and [warm throughput](#v130-updatetable-keeps-the-highest-warm-throughput-of-a-provisioned-table-after-a-capacity-change) say what the 1.2.0 server answers for values that 1.3.0 stored. On every backend, the rollback keeps the configuration, because 1.3.0 adds no configuration key. A stream consumer that holds an iterator or a sequence number from 1.3.0 takes the steps of the entries on [shard iterators](#v130-a-shard-iterator-is-the-stream-arn-1-and-a-checked-third-segment-joined-by-) and [sequence numbers](#v130-describestream-reports-a-stream-shards-start-as-100010000000000000000-below-its-records). A rollback to 1.1.0, 1.0.0 or 0.1.15 also takes the steps that the next sentences give for a rollback from 1.2.0. An upgrade from 1.1.0, 1.0.0 or 0.1.15 to 1.2.0 applies migrations 13 and 14, and those three releases treat them in the same way. On PostgreSQL migration 13 is breaking, and a server of those releases refuses the migrated catalog ([the v1.2.0 entry](#v120-u0000-in-strings-on-postgresql-and-mongodb-catalog-migration-13)). There the rollback takes the steps below. On Cassandra migration 14 is breaking, and a server of those releases refuses the migrated catalog ([the v1.2.0 entry](#v120-on-cassandra-creation-times-are-read-to-the-millisecond-so-a-user-or-role-recreated-in-the-same-second-gets-a-new-awsuserid-catalog-migration-14)). There the rollback restores the snapshots taken before the upgrade, as the paragraph on Cassandra below says. On SQLite and MongoDB the ledger records both migrations as not applicable, which counts as additive. A server of those releases serves such a catalog and logs a warning that names both migrations. On MongoDB, it does not decode the names of an item that 1.2.0 stored with U+0000 in an attribute name or a map key. It returns the names of such an item as stored. Each U+0000 in them reads as U+0001 U+0001, and each U+0001 as U+0001 U+0002. Before the servers of the earlier release start, delete each key that 1.2.0 added from the configuration file and the `EXTENDDB__` variables. Those releases refuse to start with any of these keys: `foreground`, `dev_allowed_hosts`, `catalog_upgrade` and `catalog_upgrade_lock_timeout` in `[server]`, and `max_expression_operators`, `max_expression_values_bytes` and `max_resolved_expression_bytes` in `[limits]`. They also refuse the string forms that 1.2.0 accepts for list and number keys ([the v1.2.0 entry](#v120-storagecassandra-refuses-unknown-keys-and-every-key-has-an-environment-form)). They ignore `[storage.cassandra.tls]`, so a Cassandra server of those releases connects without TLS, or fails to connect to nodes that accept only TLS ([the v1.2.0 entry](#v120-cassandra-connections-use-tls-when-storagecassandratls-is-set)). A rollback to 1.0.0 or 0.1.15 also takes the steps that the next sentences give for a rollback to that release. An upgrade from 1.0.0 to 1.1.0 applies no migration and adds no configuration key: to roll it back, stop the 1.1.0 servers and start the 1.0.0 binary on the same catalog and configuration, with `[auth.encryption]` and a switched catalog included. 1.1.0 writes items, catalog rows, access keys, stream records, metrics rows and store-backed backups in the formats 1.0.0 reads. After the rollback, each change under a `v1.1.0:` heading goes back to the 1.0.0 answer, with one addition: a `ClientRequestToken` that 1.1.0 stored for a `TransactWriteItems` or `ExecuteTransaction` request with `ReturnConsumedCapacity` `TOTAL` or `INDEXES`, or `ReturnItemCollectionMetrics` `SIZE`, answers `IdempotentParameterMismatchException` to every retry under 1.0.0 while the backend keeps the token: 10 minutes on PostgreSQL, SQLite and MongoDB, with no expiry on Cassandra ([the v1.1.0 entry](#v110-a-clientrequesttoken-retry-compares-returnconsumedcapacity-and-returnitemcollectionmetrics)). The `catalog-check --fix` of 1.0.0 drops live tables on PostgreSQL, so do not run it. An upgrade from 0.1.15 to 1.0.0 or 1.1.0 applies no migration either: to roll it back, stop the server and start the 0.1.15 binary, with any `[auth.encryption]` section deleted from the configuration. After `extenddb encryption-key switch`, the 0.1.15 binary refuses the catalog: see [The switch to a KEK file: rollback](#the-switch-to-a-kek-file-rollback). A Cassandra keyspace whose replication factor was raised for 1.0.0 can keep it under 0.1.15. If an upgrade fails or must be undone (PostgreSQL; for SQLite see [SQLite](#sqlite) below):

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

In daemon mode, the default, `serve` reads the status before it forks, and under `apply` it migrates before it forks too, so the invoking shell receives these codes and the message on stderr. After the fork the server registers, then reads the lock and the status again. A server that stops there, for example with 6 because a `migrate --yes` started between the two reads of the status, writes its message to syslog. The server answers `GET /health` only after these reads, so the invoking shell then sees exit status 1. `serve` waits up to 60 seconds for that answer. When the server stops after that wait, the shell has already seen exit status 0 and a warning. Under `--foreground` every code and message reaches the caller.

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

`<admin>` is the role `init` used (`--cassandra-user`). `EXTENDDB_CASSANDRA_PASSWORD` keeps the password out of process arguments; `--cassandra-pass` still works and wins if both are given. Without a user and password `migrate` connects as the operating-system user with no password, which a cluster using `PasswordAuthenticator` refuses; the connect fails at once, and the error asks you to verify the username and password.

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

### v1.4.0: Query reports the first key condition fault in written order

**What changed** (#1007). `Query` reports the first fault of its `KeyConditionExpression` in written order, as Amazon DynamoDB does (measured 2026-12-24). The faults in that order are a bare reserved word, an undefined `#name` or `:value`, a list index out of range and an operand of the wrong type. A syntax error or redundant parentheses come first, also ahead of a reserved word, and an `OR`, a `NOT`, an `IN`, the operator count and the key condition rules come after these faults. For example, `pk = :nope AND name = :s` now gets `Invalid KeyConditionExpression: An expression attribute value used in expression is not defined; attribute value: :nope`, `pk = :p OR #u = :s` gets the undefined `#u` text, and `name = :p =` gets the syntax error. An operand of the wrong type, as in `pk = :p AND sk < :t` with a BOOL `:t`, now gets `Incorrect operand type for operator or function; operator or function: <, operand type: BOOL`. Before this change, ExtendDB sent the reserved word text for every key condition with a reserved word, the `OR`, `NOT` or `IN` text ahead of an undefined `#name` or `:value`, and the key schema type text for an operand of the wrong type.

The same checks now run on every key condition, so some requests get a new answer (measured 2026-12-30):

- `BETWEEN` bounds in the wrong order, as in `pk = :p AND sk BETWEEN :h AND :l` with `:h` "z" and `:l` "b", get `Invalid KeyConditionExpression: The BETWEEN operator requires upper bound to be greater than or equal to lower bound; ...`. Before this change, ExtendDB could answer such a `Query` with 200 and no items on SQLite and PostgreSQL. A client whose `Query` succeeded can now get a 400.
- `BETWEEN` bounds of two types, as in `sk BETWEEN :s AND :n` with an S and an N value, get `The BETWEEN operator requires same data type for lower and upper bounds; ...` in place of `Condition parameter type does not match schema type`.
- A path compared with itself, as in `pk = pk`, `sk = sk`, `begins_with(sk, sk)` or `sk BETWEEN sk AND :s`, gets `The first operand must be distinct from the remaining operands for this operator or function; ...` in place of `key condition values must be expression attribute value placeholders`.
- A wrong operand count, as in `begins_with(sk)`, gets `Incorrect number of operands for operator or function; operator or function: begins_with, number of operands: 1` in place of `expected ','`.
- A bad type name, as in `attribute_type(sk, :s)` with `:s` "c", gets `Invalid attribute type name found; type: c, valid types: {S,SS,N,NS,B,BS,BOOL,NULL,L,M}` in place of `Invalid operator used in KeyConditionExpression`.

**Who is affected.** Clients and tests that expect the earlier texts from `Query`. No catalog migration or configuration change is required.

### v1.4.0: A request body is read up to the end of its first JSON value

**What changed** (#1008). On a server, the bytes after the first JSON value of a request body are handled as DynamoDB handles them (measured 2026-12-23 to 2026-12-30). Before this change any byte other than white space after a complete value got a `SerializationException` with no message, before or after authentication.

- After a top-level object, the bytes are ignored on every operation except `SearchVectors`. A signed PutItem with ` tail`, `{}` or a second PutItem after its object stores the first item only, and answers as that object alone does. A tail that names another table does not change the table the request acts on or the table its authorization checks. One case differs before authentication: the tail counts toward the 127 level depth of the #1433 check. Unsigned, a first object with `\u12G4` in a string gets `SerializationException` alone, and `MissingAuthenticationTokenException` with a tail of 6,000 `[`. DynamoDB gives `MissingAuthenticationTokenException` to both.
- After a top-level array, the bytes are ignored before authentication only. Unsigned, `[] x` gets `MissingAuthenticationTokenException`. Signed, it still gets a `SerializationException` with no message.
- After a top-level string, number, `true`, `false` or `null`, one byte is ignored before authentication, and two or more bytes get a `SerializationException` with no message. Unsigned, `1x` gets `MissingAuthenticationTokenException`. Signed, it still gets a `SerializationException` with no message.
- The 16 MiB limit counts the bytes after the value, and the signature covers them.
- `SearchVectors` keeps its earlier answer. Its body is not read before authentication, and signed, any byte other than white space after its object gets a `SerializationException` with no message.

The entry for v1.2.0 lists "bytes other than white space after a complete JSON value" (#1008) among the bodies DynamoDB answers in another way. That item no longer applies. The WebAssembly build still refuses every byte after the value (#1471).

**Who is affected.** A client or test that sends bytes after a request body's object and expects a `SerializationException`. It now gets the answer of the object alone. No catalog migration or configuration change is required.

### v1.4.0: BatchGetItem leaves keys of large items in UnprocessedKeys

**What changed** (#2321, refs #1022). BatchGetItem used to answer every key of a request and always returned an empty `UnprocessedKeys`. It now stops reading when a table of 21 keys or more has returned its limit of items (about 14 for 21 keys, 17 for 40 keys of 389 KB), or, in a request of several tables, when the items returned by the request reach 6,000,000 bytes. A request of one table of 20 keys or fewer is read whole, whatever the size of its items. It lists the keys it did not read in `UnprocessedKeys` under their table, with the request fields of that table. A key that the table's own limit leaves over costs one minimum read of capacity. A table with every key left over is absent from `Responses` and `ConsumedCapacity`. Amazon DynamoDB answers a request this way, and the byte limits are fitted to measurements of items of 389 KB.

**Who is affected.** A client that reads `Responses` and does not send `UnprocessedKeys` again gets fewer items than before for a request of large items. No catalog migration or configuration change is required. After a rollback to 1.3.0, the server answers every key again.

### v1.4.0: Redundant parentheses are reported before a refused character

**What changed** (#1037, #2755). When an expression has redundant parentheses before a character that the expression grammar refuses, ExtendDB now sends `The expression has redundant parentheses;`. Amazon DynamoDB sends the same text for each such request measured on 2026-12-24 and 2026-12-31. A refused character is a character outside the grammar, a bare `#`, a bare `:` or a name that starts with `_`. Before this change, ExtendDB sent the syntax error for that character, such as `Invalid UpdateExpression: Syntax error; token: "$", near: ") $"` for `SET a = ((:v)) $`. The change applies to `UpdateExpression` on `UpdateItem` and `TransactWriteItems`, `ConditionExpression` on `PutItem`, `UpdateItem`, `DeleteItem` and `TransactWriteItems`, `FilterExpression` on `Query` and `Scan`, and `KeyConditionExpression` on `Query`. A group that the grammar has not settled when it reaches the refused character, such as `((a)) $`, still gets the syntax error for the character. A syntax error at the token after the group, such as `((a)) AND $`, also still gets the syntax error for the refused character, where DynamoDB reports the token after the group (#2681). `ProjectionExpression` answers as before.

**Who is affected.** Clients and tests that match the syntax error text for such an expression. No catalog migration or configuration change is required.

### v1.4.0: PartiQL lists the valid types of an attribute_type refusal in the service's order

**What changed** (#1040). A PartiQL statement whose `attribute_type` call names a type outside the ten type codes gets `Invalid attribute type name found; type: X, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}`, as Amazon DynamoDB sends it (measured 2026-12-24 in `ExecuteStatement`, `ExecuteTransaction` and `BatchExecuteStatement`). Before this change, ExtendDB listed the types as `{S,SS,N,NS,B,BS,BOOL,NULL,L,M}`. A condition or filter expression keeps that order, as DynamoDB does.

**Who is affected.** Clients and tests that expect the earlier text from a PartiQL statement. No catalog migration or configuration change is required.

### v1.4.0: TransactWriteItems refuses a member condition over 300 operators

**What changed** (#1045). `TransactWriteItems` counts the operators and functions of the `ConditionExpression` of each member, as Amazon DynamoDB does (measured 2026-12-24). A member condition with more than 300 operators gets `Invalid ConditionExpression: The expression contains too many operators; operator count: <n>` before the transaction runs. The count follows the semantic pass and comes before the `UpdateExpression`, the unused names and values, the condition size and every table lookup. An `UpdateExpression` is not counted. `max_expression_operators` now covers transactions. Before this change, ExtendDB ran such a transaction.

**Who is affected.** Clients that send a `TransactWriteItems` member whose condition has more than 300 operators. They get a `ValidationException` and the transaction does not run. No catalog migration or configuration change is required.

### v1.4.0: A query after IN is refused for its operands

**What changed** (#1062). `SELECT * FROM "t" WHERE pk IN (SELECT pk FROM "t")` in a PartiQL statement now answers `IN operator must have a left hand argument of type Variable Reference and right hand argument of type Seq with at least one member`, the text DynamoDB gives, in place of `Statement wasn't well formed, can't be processed: Unexpected keyword`. Both are a `ValidationException`. The same holds for `NOT IN`, and in the WHERE of an UPDATE, a DELETE and a transaction EXISTS. What the query holds does not change the answer: an alias, a table name outside the name rule, an unknown function or a WHERE that is not a boolean inside it no longer give their own refusal (`Aliasing is not supported`, the table name rule, `Unrecognized function`), and the statement's own table is the one checked. A syntax fault in the query is the answer with its own text, as `Unexpected term` for `pk IN (SELECT)`, in a group of the query as well, and a syntax fault after the query, as `Unexpected operator` for `pk IN (SELECT pk FROM "t") AND b = = 1`, wins over the refusal. A comparison, `BETWEEN`, `LIKE` or `IN` straight after the query is the exception: `pk IN (SELECT pk FROM "t") = 1` answers the IN text, and `= = 1` there answers `Unexpected operator`. A query that is never closed, `pk IN (SELECT pk FROM "t"`, now answers `Expected RIGHT_PAREN` in place of `Unexpected keyword`. The query is read less fully than the service reads it, so a fault at a `?`, a sign or a parenthesis in its select list is not reported as a fault: those statements answer the IN text, or `Expected RIGHT_PAREN` when the query is never closed.

**Who is affected.** Clients that match on the old message text of these statements. No other answer changes, and no catalog migration or configuration change is required.

### v1.4.0: CreateTable refuses an index key on one attribute and words a second HASH key as DynamoDB does

**What changed** (#1073). `CreateTable` refuses a global or local secondary index whose key schema names one attribute as its HASH key and as its RANGE key, in either order. `ImportTable` refuses such a global secondary index; its `TableCreationParameters` have no local secondary indexes. The answer is `ValidationException` `Both the Hash Key and the Range Key element in the KeySchema have the same name`, as Amazon DynamoDB answers (measured 2026-12-24). Before this change, ExtendDB created the table. A table key schema of two HASH elements now gets `Invalid KeySchema: The second KeySchemaElement is not a RANGE key type`, where ExtendDB answered `Second KeySchemaElement is not a RANGE type`. A restore of a recorded table skips the index rule, so a backup of such a table still restores.

**Who is affected.** Clients that create a table with such an index or import a table with such a global secondary index, and tests that match the earlier table key text exactly. No catalog migration or configuration change is required.

### v1.4.0: The Exists faults, an empty entry and an unknown operator of an Expected entry get DynamoDB's texts

**What changed** (#1077). `PutItem`, `UpdateItem` and `DeleteItem` refuse these legacy `Expected` entries with the text that Amazon DynamoDB sends, after `1 validation error detected: ` (measured 2026-12-24 in us-east-1, on a table that exists and on one that does not, each request twice):

| Entry `a` | Text after `1 validation error detected: ` |
|---|---|
| `Exists` beside a `ComparisonOperator` | `One or more parameter values were invalid: Exists and ComparisonOperator cannot be used together for Attribute: a` |
| `Exists` false beside a `Value` | `One or more parameter values were invalid: Value cannot be used when Exists is false for Attribute: a` |
| `Exists` true with no `Value` | `One or more parameter values were invalid: Value must be provided when Exists is true for Attribute: a` |
| `{}` | `One or more parameter values were invalid: Value must be provided when Exists is null for Attribute: a` |
| an unknown `ComparisonOperator` such as `FOO` | `Value 'FOO' at 'expected.a.member.comparisonOperator' failed to satisfy constraint: Member must satisfy enum value set: [IN, NULL, BETWEEN, LT, NOT_CONTAINS, EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]` |

Before this change, ExtendDB sent these texts with no prefix and no attribute name. It sent `Value or ComparisonOperator must be specified` for `{}` and `unknown ComparisonOperator: FOO` for an unknown operator. It read `Exists` true with no `Value` as `attribute_exists(a)` and ran the write: a PutItem whose item held `a` was written, and a table that does not exist got `ResourceNotFoundException`. The request is now refused before the table lookup, and the write does not run.

When the `Expected` values make the request 128 JSON levels deep or more, DynamoDB sends the four `Exists` and empty entry texts without `1 validation error detected: `, and ExtendDB does the same when the request has no `ExpressionAttributeValues`. In that form DynamoDB checks one entry after another in the order of a Java `HashMap` built from the entries, so a value of 33 or more nested levels in an entry comes ahead of these faults in a later entry. Before this change, ExtendDB answered an empty entry, `Exists` false with a `Value` or `Exists` beside a `ComparisonOperator` in the later entry there, and ExtendDB now answers the nesting text.

`UpdateItem` now checks the depth of its `AttributeUpdates` values ahead of the `Expected` entries and the table lookup, as DynamoDB does (measured 2026-12-31 in us-east-1, each request twice). A value of 32 to 61 nested maps now gets the nesting text after `1 validation error detected: `. Before this change it got the nesting text with no prefix. On a table that does not exist, a value of 32 maps or more now gets the nesting text. Before this change that request got `ResourceNotFoundException`.

**Who is affected.** Clients that send `{"Exists": true}` with no `Value`: the request is now refused. Clients that send an `UpdateItem` value of 32 maps or more, which get the new prefix, or the nesting text in place of `ResourceNotFoundException`. Clients and tests that match the old texts. No catalog migration or configuration change is required.

### v1.4.0: BillingModeSummary after a switch from PAY_PER_REQUEST to PROVISIONED

**What changed** (refs #1082). After an `UpdateTable` switches a table from `PAY_PER_REQUEST` to `PROVISIONED`, its answer and every later `DescribeTable` report `BillingModeSummary` with `BillingMode` `PROVISIONED`. Its `LastUpdateToPayPerRequestDateTime` is the instant that the table's last switch to `PAY_PER_REQUEST` applied, or its `CreationDateTime` if there was none. `TableThroughputModeSummary` reports the same mode and time. Amazon DynamoDB reports both members this way (measured 2026-12-18 and 2026-12-19). Earlier releases sent neither member for a `PROVISIONED` table, on every backend. A switch to `PAY_PER_REQUEST` now adds the time that it applies to the table's stored throughput record, on every backend.

**Who is affected.** A client that reads either member of a table switched to `PROVISIONED`, or that takes the presence of `BillingModeSummary` as a sign of `PAY_PER_REQUEST`. No catalog migration and no configuration change is required.

Tables that an earlier release changed. One that 1.2.0 or 1.3.0 switched to `PROVISIONED` reports both members, with its `CreationDateTime` as the time. It reports neither if that release then raised its units, or if 1.2.0 lowered them, and neither does one that a release before 1.2.0 switched. Each reports both members after its next switch to `PROVISIONED`. One that an earlier release switched to `PAY_PER_REQUEST` reports its `CreationDateTime` after that next switch.

A rollback to an earlier release. On MongoDB, earlier releases refuse this catalog, because catalog migration 16 is breaking there. On SQLite, PostgreSQL and Cassandra, 1.3.0 serves it, and 1.2.0 refuses it because migration 15 is breaking there. Under 1.3.0, every `UpdateTable` that sets the units of a table rewrites its stored throughput record, also when it sets the same units. The new record lacks the two fields that this release stores for both members. Take a table that either release switched to `PROVISIONED` and whose units 1.3.0 then set. After the return to this release, it reports both members with its `CreationDateTime` as the time, also where it reported a switch time before. If its units were raised after that switch, under either release, it reports neither member. Release 1.3.0 writes no record when it switches a table to `PAY_PER_REQUEST`. After that table's next switch to `PROVISIONED`, it reports the time of its last switch to `PAY_PER_REQUEST` under this release, or else its `CreationDateTime`. These answers held in two runs on SQLite on 2027-01-01.

### v1.4.0: CreateTable and UpdateTable list their member constraint faults in one message

**What changed** (#1109). `CreateTable` and `UpdateTable` now list the member constraint faults of the request in one `ValidationException` "N validation errors detected" message, at most 10, in the order Amazon DynamoDB uses. These faults are an enum value outside its set, a missing member inside a structure, an index or key attribute name of a bad length or outside the pattern, an empty `KeySchema`, `NonKeyAttributes` of a bad size or with a bad name, and a capacity figure that is missing or below 1. A member of the wrong JSON type still answers `SerializationException` first, and a table name of a bad length answers alone. Some answers change. A GSI `NonKeyAttributes` of `["", <256 characters>]` got HTTP 500 `InternalServerError` and now gets the `nonKeyAttributes` clause. An `UpdateTable` GSI `Create` without `Projection` or `KeySchema`, or a `Delete` without `IndexName`, got `SerializationException` "missing field" and now gets `ValidationException`. An `UpdateTable` GSI `Create` with capacity 0 got "ReadCapacityUnits and WriteCapacityUnits must both be greater than or equal to 1 for index: <name>" and now gets the member path clause. `BillingMode`, `TableThroughputMode` and a missing `StreamEnabled` no longer answer alone. A capacity figure of the table or of a GSI is read from its text, as Amazon DynamoDB reads it. So `9.3e18` got `Given value 9223372036854775807 for ReadCapacityUnits is out of bounds` and now gets the member constraint with `Value '-9146744073709551616'`. An `UpdateTable` GSI `Update` with a figure below the 64-bit range, such as `-1e19`, on a table that does not exist got `ResourceNotFoundException` and now gets `ValidationException`. A `ReplicaUpdates` `Create` without a `RegionName`, `ReplicaUpdates: []` and a replica `ProvisionedThroughputOverride` below 1 still answer as before (#2862, #2863). Amazon DynamoDB gave these answers on 2026-12-24 and 2026-12-30.

**Who is affected.** Clients and tests that match the text or the type of these refusals. No catalog migration or configuration change is required.

### v1.4.0: CreateTable refuses `SSESpecification` values that DynamoDB refuses, and CreateTable and UpdateTable refuse a `TableClass` outside its set

**What changed** (#1114). Each refusal below is an HTTP 400 `ValidationException` with DynamoDB's text (measured 2026-11-13 to 2026-11-18, for an empty `KMSMasterKeyId` on 2026-12-14, and for a `KMSMasterKeyId` beside `AES256` on 2026-12-18). Before this change, CreateTable created the table for each of the `SSESpecification` requests.

- An `SSEType` outside `[AES256, KMS]` and a `KMSMasterKeyId` that is empty or of more than 2048 characters are member faults. They go into one `N validation errors detected` message with the `ProjectionType` faults of the secondary indexes and the `StreamViewType` fault.
- `{"Enabled": true, "SSEType": "AES256"}` gets `One or more parameter values were invalid: SSEType AES256 is not supported`. With a `KMSMasterKeyId`, it gets `One or more parameter values were invalid: KMSMasterKeyId is only supported for KMS encryption type`.
- An `SSEType` with `Enabled` false gets `One or more parameter values were invalid: SSEType can not be specified if Enabled is false`. A `KMSMasterKeyId` with `Enabled` false gets the same sentence with `KMSMasterKeyId` in place of `SSEType`.
- A `KMSMasterKeyId` with `Enabled` true and no `SSEType` gets `One or more parameter values were invalid: SSEType KMS is required if KMSMasterKeyId is specified`.
- On CreateTable and UpdateTable, a `TableClass` outside `[STANDARD, STANDARD_INFREQUENT_ACCESS]` gets `Invalid table-class parameter provided. Please try again with a valid table-class value: [STANDARD, STANDARD_INFREQUENT_ACCESS].` A member of the wrong JSON type anywhere in the request gets `SerializationException` first, as on DynamoDB (measured 2026-12-19). Before this change, ExtendDB created or updated the table with that value, or answered another fault.

The `SSESpecification` sentences come ahead of a key schema, attribute definition, index or stream fault in the same request, as on DynamoDB (measured 2026-12-18).

CreateTable also reads an `Enabled` written as a string. In any ASCII case, `"true"`, `"t"`, `"yes"`, `"y"` and `"1"` are true, and `"false"`, `"f"`, `"no"`, `"n"` and `"0"` are false. So `{"Enabled": "true", "SSEType": "KMS"}` creates a table with encryption, where ExtendDB created one without before this change. Another string, such as `"on"`, gets `SerializationException` with `Unexpected token received from parser`. This is how DynamoDB's UpdateTable read these strings. On 2026-12-02 it read `"TRUE"`, `"true"`, `"t"` and `"1"` as true, read `"FALSE"`, `"False"`, `"false"`, `"no"`, `"f"`, `"0"` and `"N"` as false, and refused `""`, `"on"` and `"maybe"`. On 2026-12-03 it read `"yes"` and `"y"` as true and `"n"` as false. The other ASCII cases of the ten strings come from other boolean members that DynamoDB reads the same way, such as `ConsistentRead` (measured 2026-11-10 to 2026-11-23). DynamoDB's CreateTable refused `"on"` the same way on 2026-12-14. On 2026-12-18 it read `"TRUE"` and `"true"` as true and `"no"` as false, and `{"Enabled": "TRUE", "SSEType": "KMS"}` created a table with `SSEDescription` `ENABLED` and `KMS`.

With `Enabled` absent or null, CreateTable reads the other members to decide whether the specification asks for encryption. The note for #1122 describes that.

**Who is affected.** A client that sends one of these requests, or that sends `Enabled` as a string. A table that an earlier release created with a `TableClass` outside the set keeps it after the upgrade. No catalog migration or configuration change is required. After a rollback, these requests get the answers of the earlier release again.

### v1.4.0: UpdateTable of a missing table refuses a stream change beside another change

**What changed** (#1115, #2739). `UpdateTable` of a table that does not exist, with a `StreamSpecification` beside another change, now answers `ValidationException` with the sentence for that pair, as Amazon DynamoDB does (measured 2026-12-24 and 2026-12-30). Before this change, ExtendDB answered `ResourceNotFoundException`. Beside `ProvisionedThroughput` the text is `You cannot modify stream status while updating table IOPS`. Beside an index `Create` or `Delete`, a vector index one included, it is `You cannot create or delete index while changing stream status`. Beside `DeletionProtectionEnabled` it is `DeletionProtection modification must be the only operation in the request`. Beside an index `Update` with `WarmThroughput` it is `WarmThroughput must be the only operation in the request`, and `... for index: <name>` when the request also sets `BillingMode` to `PAY_PER_REQUEST`. With `BillingMode` `PROVISIONED` and `ProvisionedThroughput`, an index `Create` or `Update` without `ProvisionedThroughput` gets `ProvisionedThroughput is not specified for index: <name>`. Each text starts with `One or more parameter values were invalid: `. On MongoDB and Cassandra, which have no vector indexes, a vector index change gets `Vector indexes are not supported by this storage backend` first. A stream change beside only `BillingMode` `PAY_PER_REQUEST`, beside an index `Update` that carries only `ProvisionedThroughput`, or alone still answers `ResourceNotFoundException`.

**Who is affected.** Clients and tests that expect `ResourceNotFoundException` from these requests. No catalog migration or configuration change is required.

### v1.4.0: `AccessDeniedException` uses the `com.amazon.coral.service` namespace and the `Message` key

**What changed** (fixes #1116). The `__type` of `AccessDeniedException` is now `com.amazon.coral.service#AccessDeniedException`, and the body carries its text under `Message`, as DynamoDB sends it (measured 2026-12-24). 1.3.0 sent `com.amazonaws.dynamodb.v20120810#AccessDeniedException` with the text under `message`. DynamoDB sends this body for `Access is denied`, which answers a resource of another account, and for a denial by an IAM policy. The HTTP status and the text do not change.

**Who is affected.** Clients that compare the whole `__type` string with the 1.3.0 value, and clients that read the text from the raw body under `message`. The AWS SDKs remove the part up to `#` and read either key, so the error code and message that they report do not change. No catalog migration or configuration change is required.

### v1.4.0: An empty table name in BatchGetItem and BatchWriteItem is refused before the lookup

**What changed** (fixes #1119). An empty `RequestItems` key of a `BatchGetItem` or `BatchWriteItem` now gets `ValidationException`, as Amazon DynamoDB answers it (measured 2026-12-24). The text is `1 validation error detected: Value at 'RequestItems.' failed to satisfy constraint: Member must have length greater than or equal to 1`. The message also lists each key over 1024 characters, a table ARN included, and in `BatchGetItem` each entry's empty `AttributesToGet` as `Value at 'RequestItems.<key>.member.AttributesToGet'` with the same constraint (measured 2026-12-31). It lists at most 10 clauses, the keys sorted, where the service varies the order. It comes ahead of the other table name faults of the request, an unknown `ReturnConsumedCapacity`, an unresolved `ProjectionExpression` placeholder and a mixed projection. ExtendDB gives the refusal before the IAM decision, as it gives the table name pattern fault. Before this change, ExtendDB answered `ResourceNotFoundException`, or the other fault first. `TransactWriteItems` answers an empty name in the same way since #1463 (see that note).

**Where it still differs.** A value that the handler's typed read refuses gets `SerializationException` first. That set is not the service's:

- A set element of another JSON type (`"SS": [5]`) gets the empty name text here, where the service answers `SerializationException` (#3124).
- A `BOOL` or `NULL` written as a string, an `S` of null, an unknown type descriptor and `ConsistentRead` written as a string get `SerializationException` here, where the service answers its map key sentence at `'requestItems'` (#1424, #1102, #629, #984).
- A missing or null required member gets `SerializationException` here, where the service lists both faults (#2775). A `BatchGetItem` table value with no `Keys` gets the empty name text instead (see the note for #1283).
- An attribute value with two type descriptors, with none, or a set with a null element gets the new text here, where the service answers its map key sentence at `'requestItems'` (#3124).
- An empty key beside a count fault is answered alone, where the service lists both: a `Keys` count, a `RequestItems` count over 100 in `BatchGetItem` or over 25 in `BatchWriteItem`, and a write request count of 26 or 0 (#2741).

**Who is affected.** Clients and tests that send an empty table name in these operations. No catalog migration or configuration change is required.

### v1.4.0: CreateTable reads an SSESpecification without Enabled as DynamoDB does

**What changed** (#1122). `CreateTable` reads an `SSESpecification` whose `Enabled` is absent or null as enabled when it names an `SSEType` or a `KMSMasterKeyId`, as Amazon DynamoDB does (measured 2026-12-24). `{"SSEType": "KMS"}` now creates a table that `DescribeTable` reports as `ENABLED` with `SSEType` `KMS`. `{"SSEType": "AES256"}` is refused with `SSEType AES256 is not supported`, and a `KMSMasterKeyId` with no `SSEType` is refused with `SSEType KMS is required if KMSMasterKeyId is specified`. `{}` still creates a table without encryption. Before this change, ExtendDB stored such a specification and reported no encryption.

**Who is affected.** Clients that send an `SSESpecification` without `Enabled`. A table that an earlier version created this way keeps its stored specification, and `DescribeTable` still reports no `SSEDescription` for it. A backup of such a table, and a table restored from that backup, also report no `SSEDescription`. No catalog migration or configuration change is required.

### v1.4.0: UpdateExpression refuses a sum in parentheses as a function operand

**What changed** (#1156). `UpdateItem` and `TransactWriteItems` refuse an `UpdateExpression` that puts a `+` or `-` inside parentheses that are an operand of a call with two or more operands, such as `SET a = if_not_exists(a, (:n + :n))`. The answer is the syntax error that Amazon DynamoDB sends, at the `+` or `-` (measured 2026-12-24). Parentheses around one function operand, such as `if_not_exists(a, (:n))`, and around a whole SET value, such as `SET a = (:n + :n)`, are still accepted. Before this change, ExtendDB ran the sum or answered another refusal. A call whose only operand is in parentheses, such as `if_not_exists((:n + :n))`, still answers that the expression has redundant parentheses (#2787). A PartiQL `UPDATE` with a sum in a function argument, such as `SET a = if_not_exists(q, (a + 1) + 1)`, still runs, as on the service.

**Who is affected.** Clients that send a sum in parentheses as a function operand in an `UpdateExpression`. No catalog migration or configuration change is required.

### v1.4.0: The single-item writes send value and name refusals as DynamoDB does

**What changed** (#1160, #1868, #2784). `PutItem`, `UpdateItem` and `DeleteItem` send a `NULL` of false and an empty `SS`, `NS` or `BS` with the prefix `1 validation error detected: `, as Amazon DynamoDB does (measured 2026-12-24). A set with duplicate members gets the same prefix, but the rest of its text still differs from the service's (#1360). This covers the item, the key, an `Expected` entry, an `AttributeUpdates` value and `ExpressionAttributeValues`. An empty name in `ExpressionAttributeNames` gets the prefix too.

The service reads the request in a later pass, and sends every refusal without the prefix, when a member of the operation holds a value it cannot read as one type (a JSON null, an empty value, a null payload, two type descriptors, another member beside one, or a null set member), or when an `Expected` entry, or an `AttributeUpdates` entry of `UpdateItem`, is a JSON null. On `PutItem` and `DeleteItem` a JSON null `AttributeUpdates` entry is not read and the prefix stays. In that pass:

- a fault in the item, the key, `AttributeUpdates` or `Expected` comes first, and in the item the attributes and the `Expected` entries are taken in the order the service visits them;
- then a fault of `ExpressionAttributeValues`, as `ExpressionAttributeValues contains invalid value: <text> for key <key>`, on every operation that reads the map through the common reader;
- then an empty name.

In `ExpressionAttributeValues` the key named is the first one with a fault in the order the service visits the map, whatever the kind of fault, so `{":a": {"NULL": false}, ":c": {}}` names `:c`. A null payload such as `{"S": null}` is named as an empty value, a null `NS` or `BS` member gets the service's own text, and a value with two descriptors names a fault in its payloads first. A value of the wrong JSON type, such as `{"BOOL": "yes"}`, is not a fault of this pass. When such a value comes ahead of the fault, ExtendDB still answers SerializationException (#1424). `Query` and `Scan` keep their own order of these checks (#2785). The service also reads the request in the later pass when an `ExpressionAttributeNames` name is null; ExtendDB does not yet (#1662).

Before this change, ExtendDB sent these texts without the prefix, named the first fault in map order and answered some of them with another text.

**Who is affected.** Clients and tests that expect the earlier texts. No catalog migration or configuration change is required.

### v1.4.0: UpdateExpression refuses a sum in parentheses as an operand of a sum

**What changed** (#1177). `UpdateItem` and `TransactWriteItems` refuse an `UpdateExpression` whose `+` or `-` has an operand that is a sum in parentheses, such as `SET a = s + (z + :v)` or `SET a = (z + :v) + s`. The answer is the syntax error that Amazon DynamoDB sends, at the `+` or `-` it names (measured 2026-12-25). Parentheses around one operand, such as `SET a = (n) + :v`, and around a whole SET value, such as `SET a = (n - :v)`, are still accepted. Before this change, ExtendDB ran the sum or answered another refusal. Nested groups such as `SET qty = (qty + (qty + :v))` now answer the syntax error at any depth, as on the service, instead of the nesting depth refusal past 150 levels. A PartiQL `UPDATE` with such a sum, such as `SET a = (n + 1) + 1`, still runs, as on the service.

**Who is affected.** Clients that send a sum in parentheses as an operand of `+` or `-` in an `UpdateExpression`. No catalog migration or configuration change is required.

### v1.4.0: A string with an invalid UTF-8 byte or a lone surrogate escape goes to authentication first

**What changed** (fixes #1196). On a server, a request body whose strings hold an invalid UTF-8 byte or a lone surrogate escape (such as `\ud800`) now goes to authentication first, as on DynamoDB (measured 2026-12-24 and 2026-12-25). With no signature, the answer is `MissingAuthenticationTokenException`. Signed for an access key that does not exist, it is `UnrecognizedClientException`, and with a wrong secret it is `InvalidSignatureException`. Before, each of these requests got `{"__type":"com.amazon.coral.service#SerializationException"}` with no message.

A signed body whose first value is an object with an invalid UTF-8 byte in a string still gets `SerializationException`. It now carries the message `malformed input around byte N`, where N is the offset DynamoDB names, also in a body nested past the parse limit. Before, it had no message. A body whose first value is not an object keeps the answer with no message.

These bodies still get another answer than DynamoDB gives:

- a lone surrogate escape, the bytes ED A0 to ED BF, or a bad byte in a member the operation does not read, which DynamoDB serves (#2868)
- a number outside the double range in a member the operation does not read (#2077)
- `\u12G4`, NUL, VT or FF in a body of 127 levels or less with no bad string before it, which is refused before authentication (#1433)

**Who is affected.** A client, a test or an alarm that matches the old answer to these bodies. No catalog migration or configuration change is required.

### v1.4.0: UpdateTable reports LastDecreaseDateTime and NumberOfDecreasesToday

**What changed** (#1197). An `UpdateTable` that lowers `ReadCapacityUnits` or `WriteCapacityUnits` of a `PROVISIONED` table now sets `ProvisionedThroughput.LastDecreaseDateTime`, and counts the decrease in `NumberOfDecreasesToday` once the table is `ACTIVE` again. The count starts again each UTC day. The UpdateTable answer and `DescribeTable` report both, as Amazon DynamoDB does. Earlier releases sent no instant and a count of 0. The table record gains four members for this, on every backend.

**Who is affected.** A client that reads `LastDecreaseDateTime` or `NumberOfDecreasesToday`. No catalog migration and no configuration change is required.

A downgrade to an earlier version, and a rolling upgrade with several servers on one catalog. A server of an earlier version describes the table without error, and then drops the instant and the count at its next capacity `UpdateTable`, The count of that day then starts again.

### v1.4.0: RestoreTableFromBackup reports the target's billing mode

**What changed** (#1200). The `RestoreTableFromBackup` response now carries `BillingModeSummary` with the mode of the target table, `PROVISIONED` or `PAY_PER_REQUEST`, with no `LastUpdateToPayPerRequestDateTime`. For a `PROVISIONED` target, the `ProvisionedThroughput` of the table and of each global secondary index has `NumberOfDecreasesToday` 0. For an on-demand target, neither has it. The response has no `TableThroughputModeSummary`. Amazon DynamoDB answers the same way (measured 2026-12-24). Before this change, ExtendDB sent no `BillingModeSummary` for a `PROVISIONED` target, removed `NumberOfDecreasesToday` from the table in both modes, kept it on each index in both modes, and sent `TableThroughputModeSummary` for an on-demand target. `DescribeTable` does not change.

**Who is affected.** Clients and tests that read the billing members of the `RestoreTableFromBackup` response. No catalog migration or configuration change is required.

### v1.4.0: ExecuteStatement answers the first member of the wrong JSON type in written order

**What changed** (#1202). `ExecuteStatement` checked the JSON type of `Parameters` before every other member, and read a number `NextToken` as no token. It now checks `Parameters`, `Limit`, `Statement`, `NextToken`, `ConsistentRead`, `ReturnConsumedCapacity` and `ReturnValuesOnConditionCheckFailure` in the order the request writes them and answers the first of the wrong type with a `SerializationException`. A `Statement`, `NextToken`, `ReturnConsumedCapacity` or `ReturnValuesOnConditionCheckFailure` that is not a string or null is refused with `NUMBER_VALUE` or `DECIMAL_VALUE` `cannot be converted to String`, `TRUE_VALUE`/`FALSE_VALUE cannot be converted to String`, `Start of structure or map found where not expected` for an object, and a `SerializationException` with no message for an array. DynamoDB was measured for every JSON type of `NextToken` (2026-12-14) and for `Statement: 5`, `Statement: {}`, `ReturnConsumedCapacity: true` and `ReturnValuesOnConditionCheckFailure: 5` (a reviewer, 2026-12-17); the other value types of the other three members use the same texts and are not measured. A `ConsistentRead` is refused when it is an object (the structure text), an integer (`NUMBER_VALUE cannot be converted to Boolean`), a decimal (`DECIMAL_VALUE cannot be converted to Boolean`), an array (a `SerializationException` with no message), or a string that is not a boolean text (`Unexpected token received from parser`); those were measured for `5`, `1.5`, `1e20`, `-0.0`, `1.`, `[]`, `"x"` and an object; other integers (`0`, `1`, `-0`, a large one) are not measured. A string the service reads as a boolean (`true`, `t`, `yes`, `y`, `1`, `false`, `f`, `no`, `n`, `0`, in any ASCII case) runs the statement as before and is now read as that boolean, so `"true"` is a strongly consistent read, as on the service (measured on a one-item table: 1.0 RCU for `"true"`, `"TRUE"`, `"yes"` and `"1"`, 0.5 for `"false"`, `"0"` and `"no"`); it was read as false. `null` is read as absent. The text for a number follows the token as written: `DECIMAL_VALUE` for any literal with a fraction or an exponent (`-0.0`, `1e20`, `-1.5e19`, `18446744073709551616.5`), and `NUMBER_VALUE` for the others (`-0`, `18446744073709551616`), as measured for `NextToken`. Digits that end in a `.` (`1.`) are a decimal, as the service reads them (measured for `NextToken` and `ConsistentRead`), though the server only parses such a body once it drops the `.`; `05`, `-` and `-05` stay `NUMBER_VALUE`. A `Parameters` that is not an array or null is refused with `Unexpected field type`, or the structure text for an object.

**Who is affected.** Clients that send an `ExecuteStatement` with a member of one of these types that is of the wrong JSON type, or with two such members. A `NextToken`, `ReturnConsumedCapacity` or `ReturnValuesOnConditionCheckFailure` that was a number, a boolean, an object or an array used to be read as absent or ignored, and the statement ran; it is now refused with status 400. A `Statement` of the wrong type used to be answered `ValidationException` `Statement is required` and is now a `SerializationException`. A `ConsistentRead` that is an object, a number or an array, or a string that is not a boolean text, used to run as false and is now refused; a boolean text such as `"true"` is now read as its boolean in `ExecuteStatement` only (a `BatchExecuteStatement` statement still reads it as false). A `Parameters` of the wrong type used to be answered as `Parameters must be a list` or by a later member, and a request with two members of the wrong type got the text of `Parameters` first. `BatchExecuteStatement` and `ExecuteTransaction` are unchanged: they do not check these members in written order (#2241), and `"NextToken": 5` there still runs. A request whose members have the right types is unchanged.

### v1.4.0: A write that leaves the item as it was records no stream event

**What changed** (#1229, #1735). A write whose item after the write equals the item before it now writes no stream record, as Amazon DynamoDB does (measured 2026-12-28 and 2026-12-29). This holds for PutItem, UpdateItem, BatchWriteItem, TransactWriteItems, ExecuteStatement, BatchExecuteStatement and ExecuteTransaction, in every stream view type and on every backend. Numbers compare by value, so `1.0` over `1` is no change. A string set or a map in another order is no change. A list in another order, or a value of another type, still records a `MODIFY`. In a transaction, only the items that changed record. Before this change, ExtendDB wrote a `MODIFY` record for each such write.

**Who is affected.** Stream consumers, such as Lambda triggers and Kinesis adapters, that acted on the `MODIFY` of an unchanged write no longer receive it. Tests that expect such a record. No catalog migration or configuration change is required.

### v1.4.0: TagResource and UntagResource refuse a request with no tags

**What changed** (#1237). `TagResource` with `Tags` empty, absent or null, and `UntagResource` with `TagKeys` empty, absent or null, now get `ValidationException`, as Amazon DynamoDB does (measured 2026-12-24). The text is `Atleast one Tag needs to be provided as Input.` on `TagResource` and `Atleast one Tag Key needs to be provided as Input.` on `UntagResource`, with `Atleast` as one word. On a table ARN the refusal comes before the IAM decision, the region check and the table lookup. On a stream ARN it comes after the IAM decision. The exception is a stream ARN with a bad table segment or U+0000 in the label: there an absent or null list gets the null text before the IAM decision (#2817). An absent or null list gets `1 validation error detected: Value null at 'tags' failed to satisfy constraint: Member must not be null` (`'tagKeys'` on `UntagResource`). An ARN of another account with a bad table segment or label keeps its earlier answer. Before this change, an empty list got HTTP 200 and changed nothing on an existing table, `ResourceNotFoundException` on an absent one, `ResourceInUseException` on the ARN of a `DELETING` table and HTTP 200 on that table's stream ARN, and an absent or null list got `SerializationException`.

**Who is affected.** Clients that send an empty tag list and expect HTTP 200. No catalog migration or configuration change is required.

### v1.4.0: TagResource, UntagResource and CreateTable refuse a repeated tag key

**What changed** (#1238, #1239). A request that names one tag key twice gets `ValidationException`, as Amazon DynamoDB answers (measured 2026-12-24): `Duplicate Tag Keys provided as input: Duplicate Tag Key found <key>` on `TagResource` and `CreateTable`, and `Duplicate Tag Keys provided as input: Duplicate Tag Key found, Key: <key>` on `UntagResource`. Keys are compared with case, so `env` and `Env` are two keys. Nothing is stored and no table is created. Before this change, `TagResource` stored the last value, `UntagResource` removed the key, and `CreateTable` answered HTTP 500 on SQLite and PostgreSQL and created the table on MongoDB and Cassandra.

**Who is affected.** Clients that send a tag key twice in one request. No catalog migration or configuration change is required.

### v1.4.0: TagResource and CreateTable refuse more than 50 tags

**What changed** (#1240). `TagResource` and `CreateTable` refuse a request that would leave a table or stream with more than 50 tag keys, with `ValidationException` `Number of Tags exceed the current limit for the provided ResourceArn`, as Amazon DynamoDB does (measured 2026-12-24). A key the resource holds changes its value and counts once. Before this change, ExtendDB accepted any number of tags.

**Who is affected.** Clients and tests that tag a resource with more than 50 keys. A resource that holds more than 50 tags from an earlier version keeps them, and `ListTagsOfResource` and tag based authorization still read all of them. Every later `TagResource` on it is refused, a value change of a held key included, until `UntagResource` brings it to 50 or fewer. No catalog migration or configuration change is required.

**Several servers on one database.** One server process counts and writes the tags of a table under a lock on that table. Servers that share one PostgreSQL, MongoDB or Cassandra database do not share that lock, so concurrent `TagResource` calls sent to different servers can leave more than 50 tags. The table then recovers as described above.

### v1.4.0: GetRecords on a closed shard read to its end leaves NextShardIterator out

**What changed** (#1244). `GetRecords` on a shard of a disabled stream always sent `NextShardIterator`, so a consumer that ends a shard on a missing `NextShardIterator` kept polling it. On PostgreSQL and SQLite, a page that reaches the last record of a closed shard now has no `NextShardIterator` when `Limit` is 100 or more or absent. DynamoDB answers the same at `Limit` 100, 200, 999 and 1000 and with no `Limit` (measured in us-east-1 on 2026-12-24 and 2026-12-26). A page that holds `Limit` records keeps it, and so does every page of an open shard. Below `Limit` 100 DynamoDB sometimes ends the shard the same way and sometimes keeps `NextShardIterator` on empty pages and on short pages with records, by no rule of `Limit` alone. ExtendDB keeps it on every page there, as before (#2875). MongoDB and Cassandra keep it on every page of a closed shard.

**Who is affected.** A stream consumer that polls a closed shard on PostgreSQL or SQLite. It now ends the shard on the missing member when it reads at `Limit` 100 or more. No catalog migration or configuration change is required.

### v1.4.0: BatchGetItem refuses a table value with no `Keys` at the member path of `Keys`

**What changed** (#1301, fixes #1283). A `BatchGetItem` table value with no `Keys`, such as `{}`, or with `"Keys": null`, now gets `ValidationException` with the text of Amazon DynamoDB: `1 validation error detected: Value null at 'requestItems.<table>.member.keys' failed to satisfy constraint: Member must not be null`. The server refuses it before the IAM decision, as it refuses a table with no key. These answers change from the earlier release:

- Such a request gets this `ValidationException` in place of `SerializationException` with the text of the deserializer.
- A principal with no policy gets this `ValidationException` in place of `AccessDeniedException`. When another table holds a `B` text that Amazon DynamoDB does not decode, such a principal gets `SerializationException` in place of `AccessDeniedException`. The answer of Amazon DynamoDB to such a principal is not measured.
- Beside more than 100 keys in all, such a request also gets the null clause of each such table in place of `SerializationException`. Amazon DynamoDB does not count the keys of all tables then, so the refusal does not give `Too many items requested for the BatchGetItem call`.

The same refusal names the other count faults of the request, at member paths of the same form. These are the table count over 100, which quotes the request map, and each table whose `Keys` list is empty or holds more than 100 keys. It lists at most 10 clauses. Amazon DynamoDB gave these answers on tables that do not exist (measured 2026-11-20 to 2026-12-07 and on 2027-01-02, each request twice). A value of another JSON type, or a `B` text that Amazon DynamoDB does not decode, in any table still gets `SerializationException` first. The WebAssembly build gives the same refusal.

**Where it still differs.**

- ExtendDB lists the tables in name order and lists the first 10 by name. It quotes a key as `Key` and a table value as `KeysAndAttributes`. Amazon DynamoDB orders and quotes them otherwise (see [Differences from DynamoDB](../differences-from-dynamodb.md)).
- Beside an unknown `ReturnConsumedCapacity`, the refusal lists the null clause alone, where Amazon DynamoDB lists the enum clause after it. A table name outside the pattern gets the map key clause of the server, where Amazon DynamoDB answers the null clause (#1300).
- Beside an empty table name, the server answers the empty name clause alone, and the WebAssembly build the null clause alone. Amazon DynamoDB lists its map key clause and the null clause (measured 2027-01-02, #2775).
- A table value of `null` still gets `SerializationException`, where Amazon DynamoDB answers `The list of keys in RequestItems for BatchGetItem is required: <table> has empty list` (#1646).

**Who is affected.** Clients and tests that send a table value with no `Keys` and match `SerializationException` or `AccessDeniedException` for it. No catalog migration or configuration change is required. After a rollback, the server answers such a request as before.

### v1.4.0: The `Date` header dates a request that has no `X-Amz-Date`

**What changed** (fixes #1289). The server now reads the request date as DynamoDB does (measured 2026-11-21 to 2026-12-03 and 2027-01-02 in us-east-1, each request twice). The request date is the `X-Amz-Date` value, or the `Date` value when the request has no `X-Amz-Date` header. An empty value is no date. The server reads each byte of the value as a Latin-1 character. These answers change:

- A signed request dated only by `Date` in the basic form `YYYYMMDDTHHMMSSZ` can now authenticate. The server checks it against the 15 minute window and the scope date. The earlier release refused a signed request dated only by `Date` with `IncompleteSignatureException` "Authorization header requires existence of 'X-Amz-Date' header".
- A date that is not in the basic form, or that has a byte above 0x7F, now gets `IncompleteSignatureException` "Date must be in ISO-8601 'basic format'. Got '<value>'. See http://en.wikipedia.org/wiki/ISO_8601", which gives the value. For an `X-Amz-Date` value of ASCII characters, the earlier release sent "Date must be in ISO 8601 basic format (YYYYMMDDTHHMMSSZ)". For a value with a byte above 0x7F, and for a `Date` value, it sent the `X-Amz-Date` text above.
- An empty `X-Amz-Date`, and an empty `Date` with no `X-Amz-Date`, now get the text that names a missing date header. The text is "Authorization header requires existence of either a 'X-Amz-Date' or a 'Date' header." and the hash of the `Authorization` value. The earlier release sent the basic format text for the first and the `X-Amz-Date` text for the second.
- The date check now runs after the check for missing `Authorization` parameters. It runs before the `Bearer` answer, the algorithm of a header read by key, and the form of the credential. The earlier release checked the date after the whole `Authorization` parse. So a request with a `Date` in the HTTP date form and `Credential=x` now gets the date text. The earlier release named the malformed credential. The same order holds for a date outside the 15 minute window.

**Who is affected.** Clients, tests and alarms that match the texts of the earlier release for these requests, and clients that sign a request dated only by `Date`. A request with a valid `X-Amz-Date` inside the window gets the same answer as before. No catalog migration or configuration change is required.

### v1.4.0: The management API checks the caller before it reads a request body

**What changed** (#1362). A management route that takes a body (`POST /management/admins`, `POST /management/accounts`, `PUT /management/settings/{key}`, the user, group, role, policy, permissions boundary, tag, access key import, password, AssumeRole and cache invalidation routes) checks the credentials before it reads the body. A request without valid credentials gets the 401 of the routes without a body, `Missing Authorization header` or the other credential refusals, whatever its body. Before this change most of these routes answered such a request with the error of its body first: 422 with the names of missing fields for a body of the wrong shape, 400 for a body that is not JSON, 415 without `Content-Type: application/json`, and 413 for a body over 2 MiB. The AssumeRole route did so only for a body over 2 MiB (413), and the cache invalidation route already answered 401 first. An IAM user that is not allowed to call the route now gets its 403 (`Admin access required`, or `Access denied` on another user's self-service route) for any body, where it got the body's error before. An admin, and the IAM user a self-service route names, get the same answers as before.

A wrong password counts toward the failed-login limits whatever the body, and a principal or address over a limit gets 429 before its body is read, where it got the body's error before. A caller whose password is changed to another value, or who is deleted, while its body is still arriving gets 401 `Invalid credentials`, the request does not take effect, and the attempt counts toward the failed-login limits, as before. A password set to the same value while the body arrives does not refuse the request, as before.

When a management request is refused with 401, 403 or 429 before its body is read, a route without a body answers at once and does not read the body, as before. A route that takes a body reads the rest of the body and drops it, without parsing or keeping it, if its first byte arrives within 100 milliseconds, up to 2 MiB and 1 second in all, and then answers. Once a byte has arrived, a pause between parts does not end the read, so a body that arrives in parts a round trip apart is read while the 1 second lasts. Over HTTP/1.1 a body read to its end keeps the connection alive, and a client that sends the whole body before it reads the answer gets the status. Any other refused body is answered with `Connection: close`: a body announced and no byte of it sent is answered after 100 milliseconds, a body still arriving after 1 second is answered then, and a body over 2 MiB is answered once 2 MiB are read; a client still sending it can see a send failure instead of the status. Before this change most routes answered such a body over 2 MiB with 413 and `Connection: close`. A client that sends `Expect: 100-continue` gets `100 Continue`, sends the body and then gets the refusal, as before. HTTP/2 answers every refusal on the open connection, as before.

**Who is affected.** Clients and scripts that send a management request without credentials, with a wrong password, or as an IAM user to an admin route, and read the 4xx status or text of a body error. They now get 401, 403 or 429. No catalog migration or configuration change is required.

### v1.4.0: Scan answers an expression fault ahead of an invalid `Select`

**What changed** (refs #1391). A `Scan` with an invalid `Select` and a fault found by the checks of the expression members now answers that fault, as DynamoDB does (measured 2026-12-29 and 2026-12-30, each request twice). Earlier releases answered the `Select` text. The server makes these checks before the IAM decision when the `Select` is invalid, so a caller without permission gets the same `ValidationException`. When the expression members pass, the `Select` text answers, as before. A `Select` of `SPECIFIC_ATTRIBUTES`, `ALL_ATTRIBUTES`, `ALL_PROJECTED_ATTRIBUTES` or `COUNT` that does not fit the projection or the index now answers after the unused name and value checks, as on DynamoDB. Earlier releases answered the `Select` text first.

**Who is affected.** Clients that send a `Scan` with more than one fault and read the error text. No catalog migration or configuration change is required.

### v1.4.0: Legacy KeyConditions no longer shadow request values named `:_kc_*`

**What changed** (#1399). A `Query` that uses the legacy `KeyConditions` parameter now returns the items Amazon DynamoDB returns when a `FilterExpression` uses a value named `:_kc_pk`, `:_kc_sk`, `:_kc_sk_lo`, `:_kc_sk_hi`, `:_kc_eq<i>` or `:_kc_ne<i>_*`. Before this change, ExtendDB replaced the request value with the value of the key condition, so the filter compared against the wrong value and the query returned other items. For example, with `KeyConditions` on `pk = alice`, `FilterExpression foo = :_kc_pk` and `:_kc_pk` set to `bob`, the old answer used `alice` and the new answer uses `bob`.

**Who is affected.** Clients that send `KeyConditions` together with a value named like this in a `FilterExpression`. No catalog migration or configuration change is required.

### v1.4.0: UpdateTimeToLive on a CREATING table answers as DynamoDB does

**What changed** (#1455). `UpdateTimeToLive` on a table that `CreateTable` is creating answers `ResourceNotFoundException` "Requested resource not found" for 2 seconds after the table's `CreationDateTime`, for an enable and for a disable. After that, an enable answers `ResourceInUseException` `Attempt to change a resource which is still in use: Table <name> is being created`, and a disable answers `TimeToLive is already disabled`, as before. A `CREATING` restore target answers both forms `ResourceInUseException` `Attempt to change a resource which is still in use`. Earlier versions answered an enable `ResourceInUseException` `Table <name> is not in ACTIVE state` in both cases, and a disable on a restore target `TimeToLive is already disabled`. DynamoDB answered a new table as missing for the first 1.4 to 2.9 seconds, then gave the answers above, and served an enable in the last second of `CREATING`, which ExtendDB does not model. It answered a restore target as missing for its first 15 to 35 seconds, which ExtendDB does not model either (#2157). Measured 2026-12-25 and 2026-12-30. On a table in an `UPDATING` window, `UpdateTimeToLive` is served, as before.

**Who is affected.** Clients and tests that match the earlier answer for a `CREATING` table. No catalog migration or configuration change is required.

### v1.4.0: TagResource and UntagResource that change no tag are served on a DELETING table

**What changed** (#1457). On a table that is `DELETING`, `UntagResource` of keys the table does not carry and `TagResource` of pairs the table already holds now answer 200 and write nothing, as Amazon DynamoDB does (measured 2026-12-24). A call that adds, changes or removes a tag still answers `ResourceInUseException`. An empty `Tags` or `TagKeys` list gets `ValidationException` (see the note for #1237). Before this change, ExtendDB refused every tag write on a `DELETING` table.

**Who is affected.** Clients and tests that expect `ResourceInUseException` for these calls. No catalog migration or configuration change is required.

### v1.4.0: SearchVectors names the position of a missing member

**What changed** (#1461). A `SearchVectors` body that lacks `TableName`, `IndexName`, `SearchVector` or `TopK` now answers 400 `ValidationException` with the message ``missing field `<member>` at line L column C``, as Amazon DynamoDB does (measured 2026-12-24). L and C are the line and byte column of the body's closing brace. Before this change, the message ended at the member name.

**Who is affected.** Clients and tests that match the full message text. No catalog migration or configuration change is required.

### v1.4.0: `SearchVectors` checks the table name and the index name as DynamoDB does

**What changed** (fixes #1462, measured in us-east-1 on 25 December 2026). A `SearchVectors` request now gets its member bounds first: an `IndexName` of fewer than 3 or more than 255 characters, a `SearchVector` of no element or more than 4096, a `TableName` that is empty or over 1024 characters (or over `max_table_name_length` when that is larger), and a `TopK` below 1. One `ValidationException` lists every bound that fails, under `N validation error(s) detected: `, in that order. Then a bare `TableName` outside the `[limits]` bounds (`min_table_name_length` and `max_table_name_length`, 3 to 255 characters by default) gets `Value '<name>' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3` (or `less than or equal to 255`), and a name outside the pattern the pattern clause. A table ARN gets the clause of the ARN rules, and an `IndexName` outside the pattern the pattern clause at `indexName`. Each of these answers has one clause and no count in front. They come ahead of `ReturnConsumedCapacity`, a `TopK` above 100, the `SearchVector` element types, the expression maps and the condition. On a backend without vector search, they also come ahead of the refusal `SearchVectors is not supported by this storage backend`.

Before this change, a bare name of a bad length inside the pattern, such as `ab`, went on to the table lookup and got `ResourceNotFoundException`. A name outside the pattern got its clauses under `1 validation error detected: ` or `2 validation errors detected: `, and that answer came ahead of the member bounds. An empty `TableName` went on to the table lookup. Two member bounds that failed together got the first one alone. The WebAssembly build now gives the same answers, except for a table ARN, which it still passes on.

**Who is affected.** A client or a test that sends `SearchVectors` with such a name and matches the earlier error type or text. A table that the deployment's `[limits]` let CreateTable accept can still be searched. The HTTP status of a refusal does not change. No catalog migration or configuration change is required.

### v1.4.0: TransactWriteItems checks the ClientRequestToken first

**What changed** (#1463, #2768). `TransactWriteItems` lists the length of its `ClientRequestToken`, the count of its `TransactItems` and each action's `TableName` that is empty or over 1024 characters in one message, at most ten clauses, as Amazon DynamoDB does (measured 2026-12-24). These come ahead of an invalid `ReturnConsumedCapacity` or `ReturnItemCollectionMetrics`, an action with two operations and a name outside the pattern. An action whose `TableName` is empty now gets `Value at 'TransactItems.<n>.member.<op>.TableName' failed to satisfy constraint: Member must have length greater than or equal to 1`, where ExtendDB answered `ResourceNotFoundException`. A table ARN over 1024 characters gets the same member clause, `... less than or equal to 1024`, where ExtendDB answered `Table name of ARN must have length less than or equal to 255`. Beside any of these faults, a member of another JSON type, such as `{"TransactItems": [], "ClientRequestToken": 5}`, gets `SerializationException`, where ExtendDB answered the count `ValidationException`. A missing member, a null action and an unknown member or type descriptor do not. `TransactGetItems` and `TransactWriteItems` write a count fault as `Value at 'TransactItems' failed to satisfy constraint: ...`, with no value. Before this change, ExtendDB checked the token after the count and the enum members, answered one fault at a time, and wrote the count fault as `Value '[...]' at 'transactItems'`.

**Who is affected.** Clients and tests that expect the earlier texts or order. No catalog migration or configuration change is required.

### v1.4.0: GetItem, PutItem, UpdateItem and DeleteItem answer a value of the wrong JSON type before the table name

**What changed** (#1479). A value of the wrong JSON type in one of these requests gets HTTP 400 `SerializationException` ahead of every check of the `TableName` and ahead of the IAM decision, as on DynamoDB (measured 2026-12-24). The value can be a string or a number in place of a map or a string, at the top level or in an attribute value, or a `B` text that does not decode. Before this change, PutItem answered a `TableName` that was absent, null or of a bad length with its `ValidationException` first. All four operations answered a `TableName` outside the pattern with its `ValidationException`, a table ARN of another account with `AccessDeniedException`, and a caller that the policy denies with `AccessDeniedException`.

GetItem, UpdateItem and DeleteItem now check a `TableName` that is absent, null or of a bad length before the rest of the body, as PutItem did. Such a request with an enum value outside its set, a `B` text without its `=` padding or an expression fault gets the `ValidationException` of the table name, as on DynamoDB. Before this change it got the answer of that other fault, and a request with no `TableName` got `SerializationException`. UpdateItem and DeleteItem now answer an empty name and a name over 1024 characters with "Value at 'TableName'" and the member's bound, as on DynamoDB. Before this change they quoted the name, or gave the 255 clause.

DynamoDB reads some bodies in an older form: one that holds a null attribute value (at any depth), an empty one, one with no known type descriptor or more than one, a `BOOL` or `NULL` text, a `B` text such as `Y=Q=` that only its second base64 reading decodes, an `Exists` text that reads as a boolean, or a GetItem `ConsistentRead` text that reads as a boolean (measured 2026-12-31). Beside a refused name, such a body now gets the answer of that form, as on DynamoDB: the name quoted at 'tableName', and the enum faults of PutItem, UpdateItem and DeleteItem listed with it in that form's order. An enum fault comes alone beside a name that only the later name checks refuse, such as `ab`. In that form a `B` text without its padding is a `SerializationException`. Before this change these requests got the member bound at 'TableName', the table name alone, or in several cases SerializationException (for example PutItem `ab` beside a deep `L` with `BOOL` `"true"` and `ReturnValues` `"BOGUS"`). UpdateItem and DeleteItem already quoted an empty name beside `{"B": "Y=Q="}`. A null `Value` in an `Expected` or `AttributeUpdates` entry, and an `Exists` or `AttributeValueList` in an `AttributeUpdates` entry, are read in the newer form, as on DynamoDB.

A null attribute value, an unknown or second type descriptor, an empty attribute value, a `BOOL`, `NULL`, `Exists` or `ConsistentRead` text that reads as a boolean, an enum value outside its set and an unknown member are not a value of the wrong JSON type. A `BOOL`, `NULL`, `Exists` or `ConsistentRead` text that reads as a boolean is read so only to order these errors: beside a valid name these requests are still refused with `SerializationException`, where DynamoDB accepts them (#1424, #1845). A `B` text without its `=` padding is a value of the wrong JSON type only when the `TableName` is absent or null. The text of the `SerializationException` is ExtendDB's own (#1012).

**Who is affected.** A client that sends a request with both faults. No catalog migration or configuration change is required. After a rollback, these requests get the answers of the earlier release again.

### v1.4.0: DescribeStream refuses an ExclusiveStartShardId over 65 characters as DynamoDB does

**What changed** (#1480). A `DescribeStream` whose `ExclusiveStartShardId` is longer than 65 characters now gets `ValidationException` "1 validation error detected: Value at 'exclusiveStartShardId' failed to satisfy constraint: Member must have length less than or equal to 65". The clause comes first in the message, before the `shardFilter.shardId`, `shardFilter.type` and `limit` clauses. Such an id is looked up among the stream's shards, and it gets the clause when the stream has no such shard; a storage fault on that lookup answers 500. Before this change, ExtendDB answered 200 with the shards that sort after such an id on an existing stream (all of them for an id that sorts before every shard id, none for one that sorts after), and `ResourceNotFoundException` on a missing one. An id that is a shard of the stream is still read: a stream from before v0.1.14 on PostgreSQL or SQLite has shard ids over 65 characters when the table name is over 40 characters (44 for v0.1.0 to v0.1.3), and `LastEvaluatedShardId` still pages through them. Amazon DynamoDB gave the new answer on 2026-12-25.

**Who is affected.** Clients and tests that send such a start id and match the earlier answer. No catalog migration or configuration change is required.

### v1.4.0: TransactWriteItems answers a bad member table name with the pattern clause first

**What changed** (#1488). When a `TransactWriteItems` member table name is outside `[a-zA-Z0-9_.-]+` and also shorter than 3 or longer than 255 characters, the `2 validation errors detected:` message now lists the pattern clause first and the length clause second, as Amazon DynamoDB does (measured 2026-12-28 and 2026-12-30, 31 of 31 sends). 1.1.0, 1.2.0 and 1.3.0 listed the length clause first. This holds for Put, Delete, Update and ConditionCheck, and members stay in request order. Other operations keep their order. `ListTables` `ExclusiveStartTableName` is unchanged, because the service answers it with either order.

**Who is affected.** Clients that match the full message text of a `TransactWriteItems` validation error for a name that fails both checks. Clients that match only the error class, or one clause, are not affected. No catalog migration or configuration change is required.

### v1.4.0: A ProjectionType outside its set or sent as null gets ValidationException in more operations

**What changed** (#1538). `RestoreTableFromBackup` and `ImportTable` answer a `ProjectionType` outside `[ALL, INCLUDE, KEYS_ONLY]` with a `ValidationException` that names the member path, as Amazon DynamoDB does (measured 2026-12-25). The restore lists a `ProvisionedThroughputOverride` member below 1, then `billingModeOverride`, then the LSI overrides, then the GSI overrides, in one message, after the checks of the target name and of the shape of the backup ARN. `ImportTable` lists the GSI clauses, then the `billingMode`, `sSEType`, `attributeType` and `keyType` clauses of `TableCreationParameters`, then `inputCompressionType` and `inputFormat`. `CreateTable` and `UpdateTable` answer a vector index `ProjectionType` outside its set with a `ValidationException` too. These clauses are not yet listed with every member clause the service lists beside them: the vector index member clauses and four `ImportTable` clauses still answer apart (#2947): a GSI `KeyType` outside its set, a `ProvisionedThroughput` figure below 1, a missing `InputFormat` and a `KMSMasterKeyId` of more than 2048 characters. `CreateTable`, `ImportTable`, an `UpdateTable` index Create and an `UpdateTable` vector index Create answer a `ProjectionType` sent as null or left out with `One or more parameter values were invalid: Unknown ProjectionType: null`. A member of the wrong JSON type, `InputFormatOptions` and `FileSource` of `ImportTable` included, still answers `SerializationException` first. A restore with a `PROVISIONED` `BillingModeOverride` and no `ProvisionedThroughputOverride` now answers a `TargetTableName` of bad length, a missing one and a `BackupArn` that is not an ARN first, where it answered `Must override ProvisionedThroughput if BillingMode is overridden to PROVISIONED` before. A null entry of an override list is skipped when the request has another such fault. Before this change, ExtendDB answered these requests with a `SerializationException`. `CreateTable` now checks the indexes in the service's order: the LSIs, then the GSIs, then the vector indexes, and for each index a repeated name, then the projection. A null `ProjectionType` answers before an undefined key of a later index. Before, it checked every repeated name first, and the GSIs before the LSIs, so a request with two such faults can now get the other fault in the answer.

**Who is affected.** Clients that match on the error type or text of these refusals. No catalog migration or configuration change is required.

### v1.4.0: ListBackups answers a bad TableName before a bad Limit, and a bad table name in a backup TableName ARN with the ARN clause

**What changed** (#1546). `ListBackups` now checks `TableName` before the `Limit` range, as Amazon DynamoDB does (measured 2026-12-25). Over HTTP, `{"TableName": "ab", "Limit": 0}` answered the `limit` clause and now answers the `tableName` clause. The same holds for an empty name, a name longer than 255 characters, a `TableName` of the wrong JSON type (now `SerializationException`) and a table ARN of another region (now `Invalid AWS region in '<arn>'`). In the WebAssembly build, a `ListBackups` `TableName` table ARN whose table name is shorter than 3 or longer than 255 UTF-16 code units, or outside the pattern, now gets one `Table name of ARN must ...` clause with the whole ARN as the value, as the server already answered over HTTP. A `:` in that table name is read as outside the pattern. In that build, a deployment with `[limits] max_table_name_length` above 255 can no longer name a longer table by its ARN; the plain name form keeps the raised bound.

**Who is affected.** Clients that send `ListBackups` with both a bad `TableName` and a bad `Limit`, and users of the WebAssembly build who send a table ARN as `TableName`. No catalog migration or configuration change is required.

### v1.4.0: a batch outside its counts with a `B` text that DynamoDB does not decode gets `SerializationException`

**What changed** (#2928, fixes #1549). The 1.3.0 entry for #1285 describes the `SerializationException` that refuses a `BatchWriteItem` or a `BatchGetItem` outside its table, key or request counts when the batch holds a value of another JSON type. ExtendDB now gives that answer also when the batch holds a `B` text or a `BS` member that Amazon DynamoDB does not decode. The value can be in any table, in an item, a key, an `M` or an `L`. The message is Amazon DynamoDB's text, such as `Buffer is too short for base64 encoding` for `!`, `Invalid last non-pad Base64 character dectected` for `YR==`, or no message for `==`. Before this change, ExtendDB answered such a batch with the `ValidationException` of its counts.

Amazon DynamoDB reads a text without its padding, such as `YQ`, so a batch whose only such value is `YQ` keeps the `ValidationException` of its counts. When a later text is refused, the answer is the length text of the first text without its padding, such as `Base64 encoded length is expected a multiple of 4 bytes but found: 2`. After a write request written as `[]` or as one or two nulls, a refused text gets no message, unless a text without its padding came ahead of that request. The values are read in the order the body holds them, so a value of another JSON type ahead of the text answers first. Amazon DynamoDB gave these answers on 2026-12-25, each request twice.

A server in developer mode and the WebAssembly build give the same answer.

**Who is affected.** A client or a test that sends such a batch outside its counts and matches the `ValidationException` of the counts. A batch within its counts gets the same answer as before. No catalog migration or configuration change is required. After a rollback, the server answers such a request as before.

### v1.4.0: GetRecords answers a member of the wrong JSON type as DynamoDB does

**What changed** (#1578). A `GetRecords` whose `ShardIterator` is a number, a boolean, an object or an array now gets `SerializationException` with the service's text: "NUMBER_VALUE cannot be converted to String", "DECIMAL_VALUE cannot be converted to String", "TRUE_VALUE cannot be converted to String", "FALSE_VALUE cannot be converted to String", "Start of structure or map found where not expected", or no message for an array. Before this change, the server sent `ValidationException` "Invalid ShardIterator". When the `ShardIterator` and the `Limit` are both of the wrong type, the member written first is answered. A `Limit` that is a string, a boolean, an object or an array beside a valid iterator now gets the service's text, such as "STRING_VALUE cannot be converted to Integer", where ExtendDB sent the text of its own body parser. A decimal `Limit`, such as `5.5` or `1e2`, beside a valid iterator is now truncated toward zero and served, where ExtendDB refused it: `2.9` returns at most 2 records, and `0.9` gets the "greater than or equal to 1" refusal. The answers for a member of the wrong type come before the caller's policy and the account of the iterator's stream are checked, so a caller that IAM denies, and an iterator for a stream in another account, get them too, in place of `AccessDeniedException`. A decimal `Limit` beside a valid iterator for a stream in another account still gets `AccessDeniedException`. Amazon DynamoDB gave these answers on 2026-12-25 and 2026-12-28.

**Who is affected.** Clients and tests that send such a request and match the earlier error type or text. No catalog migration or configuration change is required.

### v1.4.0: UpdateTable refuses an index Create whose key types are out of order or over their count

**What changed** (#1597). An `UpdateTable` `GlobalSecondaryIndexUpdates` `Create` whose key schema starts with a RANGE element now gets `ValidationException` "Invalid KeySchema: The first KeySchemaElement is not a HASH key type". A HASH element after a RANGE element gets "One or more parameter values were invalid: All HASH key attributes must precede RANGE key attributes in the KeySchema". A fifth HASH or a fifth RANGE element gets "One or more parameter values were invalid: The KeySchema exceeds the maximum allowed number of HASH key attributes", or the same text with RANGE. The elements are read in order, and the first fault answers. These checks run after the definition checks of the same `Create` and before the table is read. Before this change, ExtendDB created such an index. Amazon DynamoDB gave these answers on 2026-12-28.

**Who is affected.** Clients and tests that create such an index with `UpdateTable`. An index created this way before the upgrade stays as it is and serves reads and writes. A backup of its table cannot be restored, before and after this change (#3081). No catalog migration or configuration change is required.

### v1.4.0: [storage] refuses a key that is not `backend` or a backend section

**What changed** (#1638). Earlier releases read only `backend` and the installed backend's section from [storage] and dropped any other key or table without an error. A Cassandra TLS section written as [storage.tls] instead of [storage.cassandra.tls] was dropped that way, and the sessions connected in plaintext. [storage] now refuses any key other than `backend` and the [storage.postgres], [storage.sqlite], [storage.mongodb] and [storage.cassandra] sections, with `unknown key` and the key named. For a table that the installed backend has as a subsection, the message also names that subsection, for example `did you mean [storage.cassandra.tls]?` for [storage.tls] on Cassandra; the other backends have no TLS subsection, so they name none. For a key that reads as a misspelled backend name, such as [storage.postgresql], it names the installed backend's section, for example `did you mean [storage.postgres]?`. The sections of the other backends and the installed backend's own section are still accepted, and the binary ignores the sections of the other backends. An `EXTENDDB__STORAGE__<KEY>` variable whose key is not one of these is refused the same way.

**Who is affected.** An operator whose configuration file holds another key or table under [storage], such as a top-level key placed after the [storage] header or a backend's subsection written one level too high. The command stops at the configuration load with the key named. `extenddb init` checks the keys of [storage] in its `--config` file and the `EXTENDDB__STORAGE__` variables too, with `--backend` and when the file does not exist, and stops before any database or file work. `extenddb stop` exits 1 without signalling a server. `extenddb status --port` ignores the refused file and reads the default PID file of the port. Move the key to where it belongs or remove it. No catalog migration is required.

### v1.4.0: Answers for a table that CreateTable is still creating

**What changed** (fixes #1687). On Cassandra, a GSI that CreateTable creates with its table now has the status of the table. DynamoDB reports it so (measured 2026-12-18). The CreateTable answer reports each such GSI `CREATING` while the table is `CREATING`, and so does DescribeTable until the table is `ACTIVE`. Earlier versions reported the GSI `ACTIVE` while the table was `CREATING`. With a `control_plane_delay_seconds` of 0 the table is `ACTIVE` at once, and the answers report `ACTIVE` as before. The default is 0.25 seconds, so a deployment that does not set it sees the change. This does not change the GSIs of a restore target. DescribeTable answers them with no `IndexStatus` while the target is `CREATING` (#1813).

On all four backends, an UpdateTable of a `CREATING` table still answers `ResourceInUseException`. The message is now the one DynamoDB gives it, `Attempt to change a resource which is still in use: Table is being created: <name>` (measured 2026-12-18). Earlier versions answered `Table <name> is not in ACTIVE state`. A CreateTable of the name of a `CREATING` table gets the new message for 2 seconds after the table's `CreationDateTime`, and `Table already exists: <name>` after that, as in earlier versions. DynamoDB changed its answer between about 1.3 and 3 seconds after the first CreateTable answered (measured 2026-12-19). A CreateTable sent at the same moment as the CreateTable that creates the table gets the new message too, as on DynamoDB (measured 2026-12-19). A `CREATING` restore target keeps the earlier answers. An UpdateTable of it gets `Table <name> is not in ACTIVE state`. DynamoDB answers `ResourceNotFoundException` while the restore starts (about 3 seconds on one table, more than 20 seconds on another). Then it answers a refusal whose text depends on the change, such as `Table is being restored: <name>` (#2157). A CreateTable of its name gets `Table already exists: <name>`. DynamoDB answered `Attempt to change a resource which is still in use: Table is being used: <name>` up to 20 seconds after the restore, and `Table already exists: <name>` after 20 to 30 seconds.

**Who is affected.** A client or tool that reads `IndexStatus` from these answers on Cassandra and expects `ACTIVE` while the table is `CREATING`. A client that waits for each GSI to report `ACTIVE` now waits until the table is `ACTIVE`. A client that matches the text of the UpdateTable refusal, or of the refusal of a CreateTable in the first 2 seconds. No catalog migration or configuration change is required. The GSI rows in the catalog do not change. Servers of the earlier version and of this version can share one Cassandra cluster during a rolling upgrade. A server of the earlier version reports the GSIs `ACTIVE` while the table is `CREATING`.

### v1.4.0: The item operations read a malformed `Authorization` header by key unless it names a key ID

**What changed** (fixes #1740 and #2998). PutItem, GetItem, DeleteItem, UpdateItem, Query, Scan, BatchGetItem, BatchWriteItem, TransactGetItems and TransactWriteItems read the parts of the `Authorization` header by position only when the value starts with `AWS4-` and the first `Credential=` that follows a space is followed by a key ID and a `/`, as DynamoDB does (measured 2026-12-28, 2026-12-29 and 2026-12-31 in us-east-1, each request twice). The key ID is 20 characters: `AKIA`, `ASIA` or `APKA`, then an uppercase letter or a digit from `2` to `7`, then any 15 characters. Otherwise they read the parts by key, as the other operations do. Before this change, ExtendDB read the parts of every such header by position on the nine operations other than BatchWriteItem, and by key on BatchWriteItem.

So `AWS4-HMAC-SHA256 garbage, SignedHeaders=..., Signature=...` now gets `IncompleteSignatureException` "Invalid key=value pair (missing equal-sign) in Authorization header ...", where before this change ExtendDB named the missing `Credential`. A header whose credential follows a comma with no space, such as `AWS4-HMAC-SHA256 , ,Credential=..., Signature=..., SignedHeaders=...`, is now verified as the other operations verify it. A part with no `=` in a read by position now gets the missing equal-sign text when it is the first part and starts with `C`, or the second part and starts with `S`, and a parameter is missing. Other parts with no `=` now get the text that names the missing parameters, where before this change they got the missing equal-sign text: a first part that starts with `S`, as in `AWS4-HMAC-SHA256 SignedHeaders, Credential=..., Signature=...`, and a second part that starts with `C`, such as `Credential` or `Cred`. On BatchWriteItem, `AWS4-HMAC-SHA256 garbage, Credential=..., Signature=...` now names the missing `Credential` and `SignedHeaders`.

On a value read by position, the algorithm is checked before the parts are read, and the algorithm checked ends at its first comma. So `AWS4-HMAC-SHA256,` and `AWS4-HMAC-SHA256,x` pass the check, and another algorithm, such as `AWS4-X` or `AWS4-X,y`, gets "Unsupported AWS 'algorithm': 'AWS4-X'." A `Bearer` value is read by key. A read by key now splits the parts at the bytes A0 and 85, as at a space. On every operation, the byte A0 or 85 now ends the algorithm, as a space does. The refusal of a header beside an `X-Amz-Algorithm` query parameter names both only when the header names a key ID of the form above, so `AIDA` and `AROA` key IDs now get the refusal with no message, and BatchWriteItem now names both as the other item operations do.

**Who is affected.** Clients that send a malformed `Authorization` header and compare the error message. A well-formed header that the AWS SDKs send gets the same answer as before. An imported access key ID that does not have the form above is read by key on these operations. A part after its `Signature` with no `=` then gets the missing equal-sign text and not a signature mismatch. A part with an `=` is ignored, and a repeated `Credential` or `Signature` replaces the earlier one. No catalog migration or configuration change is required.

### v1.4.0: UpdateContinuousBackups answers the first member of the wrong JSON type in written order

**What changed** (#1778). `UpdateContinuousBackups` refused a `TableName` that was not a string or null with one text for every type, and checked the `TableName` pattern, length and ARN form, and the cross-account refusal, before the JSON type of `RecoveryPeriodInDays`. It checked the type of no other member. It now reads `TableName`, `PointInTimeRecoverySpecification`, `PointInTimeRecoveryEnabled` and `RecoveryPeriodInDays` in the order the request writes them and answers the first one of the wrong JSON type with a `SerializationException`, ahead of the table name, ARN, cross-account and specification checks and authorization. A `TableName` that is not a string or null gets `NUMBER_VALUE` or `DECIMAL_VALUE` `cannot be converted to String`, `TRUE_VALUE`/`FALSE_VALUE cannot be converted to String`, `Start of structure or map found where not expected` for an object, and no message for an array; it used to get `Start of structure or map found where not expected: TableName`. A `PointInTimeRecoverySpecification` that is a string, a number or a boolean gets `Unexpected field type`, and an array no message. A `PointInTimeRecoveryEnabled` that is a number gets `NUMBER_VALUE` or `DECIMAL_VALUE` `cannot be converted to Boolean`, an object the structure text, an array no message, and a string that is not a boolean text (`true`, `t`, `yes`, `y`, `1`, `false`, `f`, `no`, `n`, `0`, in any ASCII case) `Unexpected token received from parser`. A second `TableName`, `PointInTimeRecoverySpecification`, `PointInTimeRecoveryEnabled` or `RecoveryPeriodInDays` at the same level gets `Duplicate key found in payload`. A null member is read as absent. DynamoDB was measured for each of these in us-east-1 on 29 Dec 2026, two samples each.

**Who is affected.** Clients that send an `UpdateContinuousBackups` with one of these members of the wrong JSON type, or repeated. Such a request used to be answered by the table name or ARN check, by the cross-account refusal, or by the missing flag check, and the last copy of a repeated member was used; it now gets the `SerializationException`. A request whose members have the right types and are written once is unchanged. No catalog migration or configuration change is required.

### v1.4.0: MongoDB: a connection string with an `@` after its first `?` is shown without its hosts

**What changed** (#1795). When the text after the first `?` of a MongoDB connection string holds an unencoded `@`, the shown connection string ends at the last `@`, and the text after it is printed as `***`: `user:***@***`, or `***@***` when no user name stands before a `:`. Such an `@` may stand in a password that holds an unencoded `?` or `@`, or in an option value, so nothing in the string tells where its hosts start. `migrate` printed `mongodb://127.0.0.1:27017/?tlsCertificateKeyFilePassword=<a>@<b>` as `mongodb://127.0.0.1:***@<b>`, with part of the key file password in the place of a host, and it printed `mongodb://u:<a>@<b>?<c>@host/` as `mongodb://u:***@<b>?***`. Both are now printed with `@***` at the end. `mongodb://alice:<password>@host/?appName=x:y@z`, which was printed as `mongodb://alice:***@host/?appName=x:y@z`, is now printed as `mongodb://alice:***@***`. The check for a shown option value that holds another option decodes the value once, as the driver does, and also refuses a `%3B`, `%26` or `%3D` still present after that decoding. A value encoded three times, such as `replicaSet=rs0%25253B...`, is not refused: the driver reads it as `rs0%253B...`, and the connection string and the server selection error print it as an ordinary replica set name.

**Who is affected.** MongoDB operators whose connection string holds an unencoded `@` after its first `?`, and scripts that read the hosts from the connection string that these commands print. Write an `@` in a password or in an option value as `%40`, and a `?` in a password as `%3F`; the driver decodes both to the same value, and the string is then printed with its hosts. No catalog migration or configuration change is required.

### v1.4.0: MongoDB: the shown connection string hides option values that may hold a secret

**What changed** (#1795). `verify`, `catalog-check`, `migrate`, `serve`, `backup` and `encryption-key` print the MongoDB connection string, or the driver's error for it, with its password replaced by `***`. They printed every option with its value, so a session token in `authMechanismProperties=AWS_SESSION_TOKEN:<token>` reached their output, and `serve` wrote it to its log. Now an option that holds no secret, such as `replicaSet`, `directConnection`, `tls` or `authSource`, is printed as written. The value of `authMechanismProperties`, `tlsCertificateKeyFilePassword`, `proxyUsername` or `proxyPassword` is printed as `***`. An option the driver does not know, which may be a token pasted without its key, and a pair with no `=` are printed whole as `***`. Either hides everything after it, since an unencoded value may hold `&`. So does a shown option whose value holds `;`, `=` or `&`, raw or percent-encoded, since that value may hold another option. When the text after the first `?` holds an `@` and the text before it holds none, as with a password that holds an unencoded `?`, the user information is read to the last `@` and printed as `user:***@<hosts>`, or as `***@<hosts>` when no user name stands before a `:`. A shown option value with an `@` after hosts without user information, such as `127.0.0.1:27017/?appName=x:y@z`, is then hidden with the hosts before it (`127.0.0.1:***@z`), and a string with no `://` is printed as `***`. Two kinds of string are now refused by every command that connects, because the driver kept their text in an option and printed it whole in later errors (the server selection error, the error for a TLS file, the write concern refusal). One is a string whose shown option value holds a `;`, `&` or `=` after one percent-decoding, or still holds `%3B`, `%26` or `%3D`, such as `replicaSet=rs0;authMechanismProperties=...` or `replicaSet=rs0%253B...`; the message is `the MongoDB connection string option `replicaSet` holds a `;`, `&` or `=`, or one of them percent-encoded, in its value, ...`. Write each option as its own `&`-separated pair. A replica set name or file path that holds one of these characters is refused too, although the server accepts such a name; rename the file, or the set. The other is a string with an `@` only after its first `?`, which reads as a password that holds an unencoded `?`; the message is `the MongoDB connection string holds an `@` only after its first `?`, ...`. Write a `?` in a password as `%3F`, and an `@` in an option value as `%40` (`appName=x:y%40z`), which the driver decodes to the same value. `mongodb://h/?replicaSet=rs0&authMechanismProperties=AWS_SESSION_TOKEN:<token>&tls=true` is printed as `mongodb://h/?replicaSet=rs0&authMechanismProperties=***`. The driver's error for a string it cannot read quoted the part it refused, for example `got AWS_SESSION_TOKEN=<token>` or `'<value>' is not a valid read preference`. Each hidden value in it is now printed as `***`, in the case and escaping the driver uses. A hidden value shorter than 4 characters is not replaced in place: when the error quotes it, with no letter or digit next to it, the error is printed as `the MongoDB driver cannot read the connection string; its message is not shown because it may quote the password or a hidden option value`. A string without such an option is printed as before.

**Who is affected.** MongoDB operators whose connection string has a secret in an option, and scripts that read the connection string from the output of these commands. Saved output of these commands and the log of `serve` can hold the value. Delete those lines and change the secret. `init` still records the connection string with its option values in the catalog's `data_connection_string` setting, and `destroy` prints that string, so the value stays in the catalog database and in the output of `destroy`. No catalog migration or configuration change is required.

### v1.4.0: MongoDB: the write concern refusal no longer quotes a `w` tag

**What changed** (#1795). Every command that connects to MongoDB refuses a connection string whose write concern is weaker than `majority`. The refusal named the value it found, and for a tag it printed the tag: `w=dc` gave `(found w=dc)`. It now prints a tag as `w=***`, so `w=dc` gives `(found w=***)`. A node count and `journal=false` are named as before (`(found w=1)`, `(found journal=false)`). The driver reads a `w` tag to the next `&`, so for a password that holds an unencoded `@` and an unencoded `?`, such as `mongodb://u:<a>@<b>/?w=<c>@host/`, the tag is the rest of the password, and the refusal printed `found w=<c>@host/`.

**Who is affected.** MongoDB operators whose connection string sets `w` to a tag, and scripts that match the tag in this message. The refusal and the setting it refuses are unchanged; only the tag is no longer printed. No catalog migration or configuration change is required.

### v1.4.0: DescribeTable of a restore target answers its GSIs with no IndexStatus

**What changed** (fixes #1813). While RestoreTableFromBackup creates the target table, DescribeTable now answers each GSI of the target with no `IndexStatus`. DynamoDB answers so (measured 2026-12-29). The first DescribeTable after the restore has the table and each GSI `ACTIVE`, as before. Earlier versions reported each GSI `ACTIVE` in DescribeTable while the target was `CREATING` on PostgreSQL, SQLite and Cassandra, and `CREATING` on MongoDB. The RestoreTableFromBackup answer already had no `IndexStatus` on its GSIs.

**Who is affected.** A client or tool that reads `IndexStatus` of a GSI from DescribeTable while a restore target is `CREATING`. A client that waits for each GSI to report `ACTIVE` still works, since the status comes back when the table is `ACTIVE`. No catalog migration or configuration change is required.

### v1.4.0: UpdateItem SET appends to a list in index order

**What changed** (fixes #1935). The SET clauses of an `UpdateExpression` with no ADD can write several indexes past the end of one list. ExtendDB now appends their values in index order, as DynamoDB does. `SET l[99] = :x, l[98] = :y` on `[a, b, c, d, e]` stores `[a, b, c, d, e, y, x]`, where ExtendDB before this change stored `[a, b, c, d, e, x, y]`. `SET l[7] = :x, l[5] = :y` on a list of five elements appends both values, where it appended `x` and then replaced it with `y`. The note for #940 gives the same order to an expression with an ADD. The stored item changes the same way in TransactWriteItems and in a PartiQL `UPDATE` (ExecuteStatement, BatchExecuteStatement and ExecuteTransaction).

A SET path can go on through a list index past the end of the list. ExtendDB now refuses such a path before it reads the value of the clause, as DynamoDB does. The text is `The document path provided in the update expression is invalid for update`. This holds with or without another SET clause that appends to the list.

Before this change, ExtendDB read the value first, and an error in the value gave its own text. On `k = [4, 5]`, where the item has no `zz`, `SET k[5].x = zz` and `SET k[2].x = zz, k[5] = :m` answered `The provided expression refers to an attribute that does not exist in the item`. `SET k[5].x = l + :one`, where `l` is a list, answered the operand type text. `SET k[5].x = :big + :big`, where `:big` is `9E125`, answered the number overflow text. ExtendDB still reads the value of an earlier clause first: `SET a = zz, k[5].x = :v` answers that `zz` does not exist. DynamoDB refuses the path there (#2142).

**Who is affected.** A client gets a different stored item when an update writes several indexes past the end of one list out of increasing order. This applies to an expression with no ADD. Some clients and tests send a SET clause whose path goes through an index past the end and whose value has an error. They expect the text of that error, such as the absent attribute text or the operand type text. They now get the document path text. No catalog migration or configuration change is required.

### v1.4.0: `CreateTable` and `UpdateTable` refuse a vector index that projects more than 20 attributes

**What changed** (#1950). `CreateTable` and the vector index `Create` of `UpdateTable` now refuse a vector index that projects more than 20 attributes. The answer is `ValidationException` with DynamoDB's text `One or more parameter values were invalid: Number of projected attributes for a vector index exceeds limit of 20, number of projected attributes:<count>`. 1.2.0 created the index. A vector index with more than 20 names in its `NonKeyAttributes` gets this text too, with the count of the first index over the limit. DynamoDB answers the length constraint of that list first (#1824). The count is the number of distinct names among the `NonKeyAttributes`, the vector attribute and the `INLINE_FILTER` elements of the `SearchSchema`. A `HASH` element does not count. The text names the count of the first index over the limit. `CreateTable` makes the check after the member constraints of every vector index and the other checks of that index. It comes before the other checks of the next index. It also comes before a vector attribute in `AttributeDefinitions`, the budget of 100 projected attributes across all indexes and an unused attribute definition. It comes before the billing mode, the vector index count, the stream specification and a `WarmThroughput` fault as well. `UpdateTable` makes it before the table lookup and the budget. It comes after the billing mode, `ProvisionedThroughput` and `GlobalSecondaryIndexUpdates` rules, and after the attribute definition and `ProjectionType` checks of the index. The count of a second `Create` comes before the `LimitExceededException` for two index actions.

**Who is affected.** Clients that create a vector index that projects more than 20 attributes. Such an index that 1.2.0 or an earlier release created keeps working, and a backup of its table restores. No catalog migration or configuration change is required.

### v1.4.0: BatchGetItem refuses a key value of type NULL and checks table name lengths first

**What changed** (#2257, fixes #1951). BatchGetItem refuses a key that holds a top-level value of type NULL, `{"NULL": true}` or `{"NULL": false}`, with `ValidationException` and `The supplied Item contains a null AttributeValue`, as Amazon DynamoDB does (measured 2026-12-13 to 2026-12-17). It makes the check as it compares the keys of a table for duplicates. The check comes ahead of the key number check and the table lookup. It also comes ahead of the refusal of an empty set or of a set member given twice, and of the key schema check. Before this change, BatchGetItem gave these answers to such a key:

- `ResourceNotFoundException` on a table that does not exist, and `The provided key element does not match the schema` on a table that exists.
- `Null attribute value types must have the value of true` for `{"NULL": false}`.
- The text of a duplicate key, a malformed number, or a set that is empty or holds a member twice, when the request held one.

DynamoDB reads some bodies in a later pass, for example a body with the key value `{"S": "a", "X": "1"}` or the `B` text `_w==`. In such a body it does not refuse `{"NULL": true}`, and it answers `{"NULL": false}` with `Null attribute value types must have the value of true`. BatchGetItem now does the same (measured 2027-01-01). For example, `[{"pk": {"NULL": true}}, {"pk": {"S": "a", "X": "1"}}]` gets `ResourceNotFoundException`. `[{"pk": {"L": [{"NULL": false, "S": "a"}]}}, {"pk": {"NULL": true}}]` gets `Null attribute value types must have the value of true`. Before this change, BatchGetItem answered both with `Supplied AttributeValue has more than one datatypes set, must contain exactly one of the supported datatypes`. Some other faults in such a body still get another answer than the one DynamoDB gives. One of them is an empty set beside a member that is not a type descriptor.

BatchGetItem also checks the length of each table name right after the table and key counts. A name of a bad length now answers ahead of the parameter, projection, duplicate key, NULL key and number checks of every table. Before this change, it answered those faults first.

**Who is affected.** Clients that match `ResourceNotFoundException`, `Provided list of item keys contains duplicates`, `The parameter cannot be converted to a numeric value` or the other texts above for these requests. No catalog migration or configuration change is required.

### v1.4.0: UpdateTable keeps the on-demand ceiling that a request leaves out, and a table that goes `PROVISIONED` loses its ceilings

**What changed** (#2291, closes #1953). The `OnDemandThroughput` that UpdateTable stores changes, as DynamoDB gives it (measured 2026-11-13, 2026-11-14 and 2026-12-15):

- An UpdateTable whose `OnDemandThroughput` names one of `MaxReadRequestUnits` and `MaxWriteRequestUnits` changes that ceiling and keeps the stored value of the other one. v1.1.0 replaced the stored ceilings with the request's object, so the ceiling that the request left out was gone.
- UpdateTable stores a member that the request sets to -1 as absent. The UpdateTable answer reports the -1. DescribeTable and DescribeBackup leave the member out, and a table whose two members are absent reports no `OnDemandThroughput`. v1.1.0 stored the -1 and reported it.
- A switch to `PROVISIONED` drops the ceilings. A switch back to `PAY_PER_REQUEST` starts with only the ceilings that the request sends. v1.1.0 kept the ceilings through both switches.

**Who is affected.** A client that sends one member and expects the other ceiling to go must send that member as -1. A table that v1.1.0 switched to `PROVISIONED` keeps its stored ceilings, and reports them, until an UpdateTable names `BillingMode` or `OnDemandThroughput`. That request drops them, or replaces them with the ceilings it sends. A `PAY_PER_REQUEST` table that v1.1.0 stored with a -1 reports the -1 until an UpdateTable sends `OnDemandThroughput` or switches it to `PROVISIONED`. A backup taken while the table stores the -1 reports the -1 too, and so does a table restored from that backup. No catalog migration or configuration change is required. A table whose ceilings this version dropped stores an `OnDemandThroughput` whose two members are `null`. After a downgrade to v1.1.0, DescribeTable reports that value for such a table, and boto3 reads it as `{}`. DescribeBackup reports the same for a backup of it.

### v1.4.0: A PartiQL statement refuses a call with an operand of the wrong type before the table lookup

**What changed** (fixes #2132, #2126 and #2479, measured 2026-12-12, 2026-12-18, 2026-12-19 and 2027-01-01). ExtendDB now refuses a condition function call with an operand of the wrong type in the WHERE clause of a PartiQL statement. It does so before it looks up the table. It also refuses an `attribute_type` call with an unknown type name there. ExtendDB checks the calls in written order, each call ahead of the operand types of the comparison that takes it. This holds in `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction`. The texts are DynamoDB's, such as `Incorrect operand type for operator or function; operator or function: begins_with, operand type: N`. These requests get other answers than before this change:

- On a table that does not exist, `SELECT * FROM "t" WHERE pk = begins_with(a, 1)` gets the refusal for `begins_with`. Before this change, ExtendDB answered `ResourceNotFoundException`.
- In a `SELECT` that reads by key, `pk = 'p' AND begins_with(a, 1) AND samesk = sk` gets the refusal for `begins_with`, and `pk = 'p' AND size(size(a)) = sk` the refusal for `size`. Before this change, ExtendDB answered `Filter Expression can only contain non-primary key attributes: Primary key attribute: sk`.
- `size(true) < [1]`, `[1] < size(1)` and `size(1) = 1 AND b < true` get the refusal for `size`. Before this change, ExtendDB answered the operand type of `<`.
- `UPDATE "t" SET x = set_add(z, <<'a'>>) WHERE pk = 'a' AND begins_with(z, 1)` gets the refusal for `begins_with`. Before this change, ExtendDB answered the refusal of the `set_add` first argument.
- `SELECT * FROM "t" WHERE pk = 'w' AND begins_with(1, c) AND d = d` gets the refusal for `begins_with`. Before this change, ExtendDB answered the repeated first operand `[d]`.
- `SELECT a, a FROM "t" WHERE b < true` gets `Duplicate identifiers in select clause: a`. Before this change, ExtendDB answered the operand type of `<`. In `ExecuteStatement` ExtendDB now also checks the projection list before the table lookup. On a table that does not exist, ExtendDB answered `ResourceNotFoundException` before this change (#1900).
- In `ExecuteStatement`, a `SELECT` on a table that exists can name an identifier twice in its projection list, or hold two paths that overlap there. When the list also holds a call or a literal, the statement now gets the refusal of the call or the literal. For example, `SELECT a, a, COUNT(*) FROM "t"` gets `Unexpected path component at 1:14:5`. Before this change, ExtendDB answered `Duplicate identifiers in select clause: a`, or the refusal of the two paths that overlap.
- In `ExecuteStatement` and `BatchExecuteStatement`, `UPDATE "t" SET c = if_not_exists(b, b) WHERE pk = 'k1' AND sk = 's' AND begins_with(a, 1)` gets the refusal for `begins_with`. With `attribute_type(a, 'X')` in place of the `begins_with` call, it gets `Invalid attribute type name found; type: X, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}`. This holds on a table that exists and on one that does not. Before this change, ExtendDB answered the repeated first operand `[b]` of `if_not_exists`. In `ExecuteTransaction`, ExtendDB answered the refusal of the call before this change too.

These calls still get their refusal after the table lookup (#1407, #1415):

- a call with the wrong number of operands
- an `attribute_exists` or `attribute_not_exists` call whose operand is not a path
- a call other than `size` that `<`, `<=`, `>`, `>=` or `BETWEEN` takes
- a call other than `size` as the operand of another call, such as `begins_with(1, attribute_exists(c))` (#1434, #2517)

The calls and the `BETWEEN` bounds written after such a call get their refusal after the lookup too. So does a repeated first operand later in the same predicate, as in `x BETWEEN begins_with(1, c) AND contains(a, a)`. On a table that does not exist, ExecuteStatement answers that statement with `ResourceNotFoundException`, and ExecuteTransaction with `TransactionCanceledException` and the reason `ResourceNotFound` (#2587). Before this change, ExtendDB answered the repeated first operand `[a]` in both.

**Who is affected.** A client or a test that expects one of the earlier answers above. No catalog migration or configuration change is required.

### v1.4.0: a PartiQL statement refuses a path into a key attribute with the texts that DynamoDB gives

**What changed** (#2138). A PartiQL statement refuses a map member or a list element of a key attribute, such as `pk.leaf` or `pk[0]`, with the texts that DynamoDB gives them. A path into a key of a secondary index ends in `IndexKey: <name>`. A path into a key of the table ends in `Key: <name>`. A SET or REMOVE of such a path in an UPDATE keeps the answer `One or more parameter values were invalid: Cannot update attribute <name>. This attribute is part of the key`. In a SELECT, a WHERE path into a key of the table or index that it reads ends in `Key <name>`, with no colon. Such a path can follow another attribute that a comparison, BETWEEN, IN, begins_with or contains tests, as in `pk = sk.leaf` or `note IN [sk.leaf]`. The condition can also be under NOT or compared with false, as in `NOT note = sk.leaf` or `(note = sk.leaf) = false`. Then it ends in `Key: <name>` for a key of the table. For a key of an index it ends in `IndexKey: <name>`. In a SELECT that reads by key, such a path into a key of the table or index that it reads gets `Filter Expression can only contain non-primary key attributes: Primary key attribute: sk` instead, as `pk = 'p' AND note = sk.leaf` does. So does `pk = 'p' AND NOT note = sk.leaf`. A key attribute after another attribute under NOT gets that refusal too, as in `pk = 'p' AND NOT note = sk`, which the earlier release served. UPDATE and DELETE get these texts in BatchExecuteStatement and ExecuteTransaction too, and so does EXISTS in ExecuteTransaction. A SELECT in BatchExecuteStatement or ExecuteTransaction still serves a projection of such a path. The earlier release served some of these paths, and refused others with the texts of the expression APIs (#1896).

**Who is affected.** Clients that send a PartiQL statement with such a path. A statement that the earlier release served now gets `ValidationException`, and some refusals have another text. No catalog migration or configuration change is required.

### v1.4.0: A map or list in ExpressionAttributeValues over the item size limit is refused

**What changed** (#2251). A request whose `ExpressionAttributeValues` holds an `M` or `L` value of more than 409,600 bytes now gets `ExpressionAttributeValues contains invalid value: Item size has exceeded the maximum allowed size for key <placeholder>`, as Amazon DynamoDB answers (measured 2026-12-24). The value is sized as an item without its own 3 bytes of container and without the byte each of its own members adds. A top-level `S`, `B` or set is not checked. The check covers `UpdateItem`, `PutItem`, `DeleteItem`, `Query`, `Scan` and the items of `TransactWriteItems`. PartiQL statement parameters are not checked. Before this change, ExtendDB served such a value in a condition and gave the update size text for a value in an update. Three orders of checks change with it, as the service answers them (measured 2026-12-25 and 2026-12-31). A `PutItem` item over the size limit now answers its key size fault ahead of its size; a PartiQL `INSERT` still answers the item size first. A `TransactWriteItems` `Put` item over the size limit is checked after every table is known, in item order with the item's other checks, behind an earlier item's index key fault, and it is left out of the 4 MB request total. A `Query` answers its `ConsistentRead` refusal on a global secondary index after its `Select` checks and the absent key condition.

**Who is affected.** Clients and tests that send a map or list of this size in a condition, a filter or an update. No catalog migration or configuration change is required.

### v1.4.0: `CreateTable` and `UpdateTable` count vector indexes in the limit of global secondary indexes

**What changed** (fixes #1975, #2416 and #2432). A `CreateTable` whose global secondary indexes and vector indexes together are more than `limits.max_gsis_per_table` (20 by default) now gets `ValidationException` with the message `One or more parameter values were invalid: GlobalSecondaryIndex count exceeds the per-table limit of 20`, as Amazon DynamoDB answers. Before this change, ExtendDB counted only the global secondary indexes, and the message was `One or more parameter values were invalid: GlobalSecondaryIndexes count exceeds limit of 20`. An `UpdateTable` global secondary index `Create` that takes an ACTIVE table past the limit, its vector indexes included, now gets `LimitExceededException` with the message `Subscriber limit exceeded: Number of global secondary indexes exceeds per-table limit of 20`. While a global secondary index or a vector index of the table is not ACTIVE, that `Create` gets `LimitExceededException` with the message `Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table`, as DynamoDB answers while a vector index is being created. Before this change, ExtendDB created the index, or refused it for the budget of projected attributes. Both messages of the limit give the configured limit. A restore does not count the vector indexes of the recorded table. So the backup of a table that an earlier release created restores as before. An `UpdateTable` vector index `Create` is not counted yet. `UpdateTable` also answers three `WarmThroughput` rules first, as DynamoDB does. A table `WarmThroughput`, or the `WarmThroughput` of an index `Update`, below the current values now gets the answer of that rule ahead of an index `Update` that carries nothing. On a table at the limit, a GSI `Create` can have a `WarmThroughput` below the on-demand minimum. It gets the answer of that rule ahead of the limit, the budget of projected attributes and an index `Update` that carries nothing. On a PAY_PER_REQUEST table, an index `Update` that carries nothing now gets its answer ahead of the budget of projected attributes, as DynamoDB answers on a table at the limit.

**Who is affected.** A client that creates a table with more than 20 global secondary and vector indexes together. A client that adds a global secondary index to a table that has 20 such indexes. A client or a test that matches the old message. A client or a test that sends a refused `WarmThroughput` value beside an index `Update` that carries nothing. A client or a test that sends one in a GSI `Create` past the budget of projected attributes. A client or a test that sends an index `Update` that carries nothing to a PAY_PER_REQUEST table beside a GSI `Create` past that budget. No catalog migration or configuration change is required.

### v1.4.0: On MongoDB a TransactWriteItems token stays in use for 10 minutes (catalog migration 16)

**What changed** (fixes #2485 and #836). On MongoDB, ExtendDB keeps the `ClientRequestToken` of a `TransactWriteItems` for 10 minutes after the request that stored it, as Amazon DynamoDB does. Before, the TTL index of the `idempotency_tokens` collection let MongoDB delete a token from 540 seconds on. A retry of the same request inside the 10 minutes could then run again and write again. A token document older than 10 minutes that MongoDB had not deleted yet made a request with that token answer `TransactionCanceledException` with a `TransactionConflict` reason. Now a retry of the same request inside the 10 minutes replays, and a request with other parameters answers `IdempotentParameterMismatchException`. After the 10 minutes, a request with the token runs as a new one and uses the token for another 10 minutes.

**Who is affected.** MongoDB deployments with clients that send a `ClientRequestToken`. Catalog migration 16, `idempotency_token_ttl`, replaces the 540-second TTL index `created_at_1` of the data database's `idempotency_tokens` collection with a 600-second index `created_at_-1`. The ledger records it as not applicable on SQLite, PostgreSQL and Cassandra. Stop the servers, run `extenddb migrate --yes` with the new binary, then start the new servers. On MongoDB the migration is breaking: a server of an earlier release refuses the migrated catalog. To go back to such a release, restore the backup taken before the upgrade. On SQLite, PostgreSQL and Cassandra, migration 16 does not make an earlier release refuse the catalog. No configuration change is required.

### v1.4.0: PutItem, UpdateItem and DeleteItem serve a condition value nested 32 levels

**What changed** (#2498). `PutItem`, `UpdateItem` and `DeleteItem` serve an `ExpressionAttributeValues` value of 32 nested maps or lists when only the `ConditionExpression` reads it. Amazon DynamoDB serves it too (measured 2026-12-19). Earlier releases refused it with `Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit`. On `PutItem` and `DeleteItem` that text had `1 validation error detected: ` in front. A PartiQL `UPDATE` or `DELETE` that holds such a parameter only in its `WHERE` clause now runs too. `UpdateItem` still refuses a `SET` that stores a value of 32 levels, and now sends the text that DynamoDB sends, `Nesting Levels have exceeded supported limits`. A value of 33 levels or more gets the same refusal as before this change.

**Who is affected.** Clients and tests that expect the refusal of a 32-level condition value, or the longer text for a 32-level `SET` value. No catalog migration or configuration change is required.

### v1.4.0: `ExpiredTokenException` uses the `com.amazon.coral.service` namespace

**What changed** (fixes #2506). The `__type` of `ExpiredTokenException` is now `com.amazon.coral.service#ExpiredTokenException`, as DynamoDB sends it for a request signed with expired session credentials (measured 2026-12-10 and 2026-12-19). 1.2.0 sent `com.amazonaws.dynamodb.v20120810#ExpiredTokenException`. The HTTP status and the message do not change.

ExtendDB sends this error for a request signed with the credentials of a role session after the expiry time of the session. On MongoDB, it sends this error only until the TTL index on `expires_at` removes the session. A request after that gets `UnrecognizedClientException` (#2544).

**Who is affected.** Clients that compare the whole `__type` string with the 1.2.0 value. The AWS SDKs remove the part up to `#`, so the error code that they report does not change. No catalog migration or configuration change is required.

### v1.4.0: A write whose condition fails counts write units

**What changed** (fixes #2511). A DeleteItem, PutItem or UpdateItem whose condition fails now adds write units to the `ConsumedWriteCapacityUnits` metric of its table. It counts the units of the item stored at the key, or 1 unit for a key that holds no item. The item that the write would have stored does not count. Before, such a write counted nothing in the metric. The write throttle takes no units for such a write, as before. The Amazon DynamoDB metric counts the same units for each of the three operations, without `ReturnConsumedCapacity` and under `ReturnConsumedCapacity` `TOTAL` (measured in us-east-1 on 2026-12-19). It counts 3 units for a stored item of 3,000 bytes, and 1 unit for a key of 1,511 characters that holds no item. On a table of 1 write unit, Amazon DynamoDB took 300 back to back DeleteItems whose condition failed on an item of 2,996 bytes. It answered each with `ConditionalCheckFailedException`, throttled none, and counted 3 units for each in the metric. The answer does not change: `ConditionalCheckFailedException` carries no `ConsumedCapacity`, as on Amazon DynamoDB. ExecuteStatement and BatchExecuteStatement record no `ConsumedWriteCapacityUnits`, as before. All backends behave alike.

**Who is affected.** Operators who read the `ConsumedWriteCapacityUnits` metric. On a provisioned table, its sum can now pass the write capacity of the table while the server throttles no request. No catalog migration or configuration change is required.

### v1.4.0: Query reports a Select fault ahead of a key condition fault

**What changed** (#2515, #712). `Query` checks `Select` against `ProjectionExpression` and the index name before it checks the key condition, as Amazon DynamoDB does (measured 2026-12-18 and 2026-12-23). A request with both faults now gets the `Select` text, such as `1 validation error detected: Cannot specify the ProjectionExpression when choosing to get only the Count`. Before this change, ExtendDB sent the key condition text for it: a missing key schema element, a missing HASH equality, a wrong-typed key value, a clause outside the key schema, or a RANGE shape fault on a key schema with several RANGE attributes. On a vector index, the `Select` text now comes ahead of `Query operation not supported on this index type.` An empty legacy `KeyConditions` now gets `Conditions must be at least length 1`, on a table and on every index type. Before this change, ExtendDB sent `Query condition missed key schema element: <HASH attribute>` for it.

**Who is affected.** Clients and tests that expect the earlier texts from `Query`. No catalog migration or configuration change is required.

### v1.4.0: PutItem, UpdateItem and DeleteItem send the ConditionalOperator count refusals with the prefix

**What changed** (#2522, #1881). `PutItem`, `UpdateItem` and `DeleteItem` send `ConditionalOperator can only be used when Filter or Expected has two or more elements` and `ConditionalOperator cannot be used without Filter or Expected` with the prefix `1 validation error detected: `, as Amazon DynamoDB does (measured 2026-12-19). A `ConditionalOperator` outside `[AND, OR]`, such as `XOR`, beside one `Expected` entry or none now gets the count refusal. Before this change, ExtendDB sent `1 validation error detected: Value 'XOR' at 'conditionalOperator' failed to satisfy constraint: Member must satisfy enum value set: [AND, OR]` for it, and sent the count refusals without the prefix. Beside two or more entries, such a value still gets the value set refusal. `Query` and `Scan` send the count refusals without the prefix, as before and as DynamoDB does.

**Who is affected.** Clients and tests that expect the earlier texts from these three writes. No catalog migration or configuration change is required.

### v1.4.0: a batch outside its table counts gets DynamoDB's answer for an empty write request

**What changed** (#2588, refs #2570). The 1.3.0 entry for #1266 describes the `SerializationException` that refuses a `BatchWriteItem` outside its table counts when the batch holds a value of another JSON type. 1.3.0 reads `[]` in place of a write request as a request with no members, and answers such a batch with the `ValidationException` of its counts. It answers `[null]` or `[null, null]` there with `SerializationException` and the deserializer's text `invalid type: sequence, expected a map`. ExtendDB now reads an array of one or two nulls as it reads `[]`, as Amazon DynamoDB does. An array of three nulls or more is still a fault.

Amazon DynamoDB answers `SerializationException` with no message to a batch that holds such an empty write request and one of these values:

- a null in a list or as a map value, such as a null table value, a table's list `[null]` or an item `{"pk": null}`
- a `PutRequest` without its `Item` or a `DeleteRequest` without its `Key`, such as `{"PutRequest": {}}` or `"Item": null`
- an attribute value that does not hold exactly one of its members with a value other than null, such as `{"S": null}`, `{}`, `{"S": "a", "N": "1"}` or `{"X": "a"}`
- a string where a boolean goes, such as `{"BOOL": "true"}`

ExtendDB now gives that answer too when the batch holds no value of another JSON type. A null or unknown member of the request, a write request, a `PutRequest` or a `DeleteRequest` is not one of these values, apart from a null `Item` or `Key`. A batch can hold a null `PutRequest` or a null `ReturnConsumedCapacity` beside the empty write request and none of these values. Such a batch keeps the `ValidationException` of the counts, as on Amazon DynamoDB. Amazon DynamoDB gave these answers on 2026-12-19 and 2026-12-20. With `[]` as the empty write request, 1.3.0 answered these batches with the `ValidationException` of the counts. With `[null]` or `[null, null]`, it answered the `SerializationException` above.

**Who is affected.** A client or a test that sends such a batch outside its table counts and matches the 1.3.0 error type or text. A batch within its table counts gets the same answer as before. No catalog migration or configuration change is required. After a rollback to 1.3.0, the server answers such a request as 1.3.0 did.

### v1.4.0: An if_not_exists whose second operand repeats its first answers 400

**What changed** (#2715). An `if_not_exists` call in a SET value whose second operand is the same document path as its first, as in `SET c = if_not_exists(b, b)` or `SET c = if_not_exists(m.x, m.#x)`, is now refused with a `ValidationException` and the text `The first operand must be distinct from the remaining operands for this operator or function; operator: if_not_exists, first operand: [b]`, as Amazon DynamoDB does. The rule holds at any depth of a SET value. `UpdateItem` and `TransactWriteItems` prefix the text with `Invalid UpdateExpression:`. `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction` give it before the table lookup and the checks of the WHERE key, so a missing table or a WHERE without the key equality gets this refusal too. Earlier builds wrote the item, or answered `ConditionalCheckFailedException`, `ResourceNotFoundException` or a WHERE refusal.

**Who is affected.** Clients that send such a call. The call gives the same value as its first operand alone, so `if_not_exists(b, b)` can be written as `b`. No catalog migration or configuration change is required.

### v1.4.0: An unknown legacy ComparisonOperator gets the enum value set text

**What changed** (#2799). An unknown `ComparisonOperator` in a Scan `ScanFilter`, a Query `QueryFilter` or a Query `KeyConditions` entry got `One or more parameter values were invalid: Invalid comparison operator`. It now gets `ValidationException` with `Value '<operator>' at '<field>.<name>.member.comparisonOperator' failed to satisfy constraint: Member must satisfy enum value set: [IN, NULL, BETWEEN, LT, NOT_CONTAINS, EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]`, with no `1 validation error detected: ` prefix, as DynamoDB answers (measured in us-east-1 on 2026-12-24). `<field>` is `scanFilter`, `queryFilter` or `keyConditions`, and `<name>` is the attribute name as the request writes it. The refusal still comes before the table lookup and after the number check of the entry's values. An `Expected` entry on PutItem, UpdateItem and DeleteItem is unchanged.

**Who is affected.** A client, a test or an alarm that matches the old text. No catalog migration or configuration change is required.

### v1.4.0: TransactGetItems refuses an empty key value with a ValidationException

**What changed** (fixes #3214). A `TransactGetItems` member whose key holds an empty string or binary value now gets the top-level `ValidationException` that Amazon DynamoDB answers (measured 2027-01-02). The text is `One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: <name>`, with `binary` in place of `string` for a binary value. The check runs after every table lookup and takes the members in order, so a key fault of an earlier member still cancels the transaction. Inside a member, ExtendDB checks the attribute count of the key first. Then it checks each key attribute in schema order: its type, an empty value, then its size. Before this change, ExtendDB cancelled the transaction and gave the text as the member's `ValidationError` reason. A partition key over its size now gives the size text as the cancellation reason even when the sort key has the wrong type. The same holds when another attribute takes the place of the sort key. Before this change, ExtendDB gave `The provided key element does not match the schema` for those keys. A PartiQL read in `ExecuteTransaction` with an empty key value still cancels the transaction, as DynamoDB does.

**Who is affected.** Clients and tests that send an empty key value in `TransactGetItems`. No catalog migration or configuration change is required.

### v1.4.0: An ExecuteTransaction read gives the schema reason for an empty key value

**What changed** (fixes #3218, measured 2027-01-02). In an `ExecuteTransaction` of `SELECT` statements, a member whose empty string or binary key value cancels the transaction now gets the reason `The provided key element does not match the schema`, as in Amazon DynamoDB. A key value of the wrong type gets the same reason. Before this change, ExtendDB gave the text `One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: <name>` as the reason, with `binary` in place of `string` for a binary value.

**Who is affected.** Clients and tests that read the cancellation reasons of an `ExecuteTransaction` read with an empty key value. No catalog migration or configuration change is required.

### v1.4.0: On Cassandra the login rate limiter reads one partition for the count of an address, and keeps each failed login (catalog migration 17)

**What changed** (fixes #696 and #2089). On Cassandra, the login rate limiter counted the failed logins of a source address with a read of every partition of the catalog's `login_attempts` table. The limiter makes this count for each console login and each request to the management API. Cassandra stops such a read at the node's `range_request_timeout`, 10 seconds by default. On a loaded node the read timed out, and the request got HTTP 500, also when its password was right. The table also kept one row for each principal and millisecond. So two failures of a principal in the same millisecond were one row, and the limiter counted fewer failures than the clients made. Catalog migration 17, `login_attempts_by_source`, replaces the table with `login_attempts_by_principal` and `login_attempts_by_source`. Each failed login is a row of `login_attempts_by_principal`, and a failed login that has a source address is also a row of `login_attempts_by_source`. The key of a row is its millisecond and a random `attempt_id`. The count of an address's failures reads the address's partition of `login_attempts_by_source`. Both tables have a `gc_grace_seconds` of 960, the age in seconds past which the server's sweep deletes a failed login. So the sweep's reads count only the tombstones of the last 16 minutes. These tables need no `nodetool repair` within those 960 seconds. If a replica misses a delete, the row can come back after 960 seconds. It is then older than the 15 minutes the limiter counts, if the clocks of the ExtendDB servers and Cassandra nodes agree within 60 seconds. `attempted_at` is the server's time, and a node counts the 960 seconds of a tombstone by its own clock. The next sweep deletes the row.

**Who is affected.** Cassandra deployments. Stop the servers, run `extenddb migrate --yes` with the new binary, then start the new servers. If a run of `extenddb migrate --yes` stops before it ends, run it again. The migration empties `login_attempts` with TRUNCATE and keeps the empty table. After the migration, no release reads or writes it. Cassandra runs a TRUNCATE only while every node of the cluster is up. `init` of a new catalog does not send it: the table that migration 1 creates in that `init` is empty. `migrate --yes`, `serve --migrate` and `migrate --yes --reconverge` need every replica of the catalog keyspace, as for every catalog migration. With a node down that holds a replica, they apply no migration. At a replication factor of 3 they exit 6 when the lock timeout ends. At a replication factor of 2, they exit 1 at the read of the ledger. Some nodes hold no replica of the catalog keyspace, such as the nodes of a datacenter that the keyspace does not replicate to. With such a node down, the three commands exit 1 at migration 17 with `Error during truncate: Cannot achieve consistency level ALL`. Run the command again when every node is up. On a cluster that runs `CassandraAuthorizer`, the application role that `init` creates has no DROP permission on the catalog keyspace. `migrate --yes` runs as that role, so the migration cannot drop the table. The limits count from zero when the new servers start, because the migration copies none of the failures recorded before it. A script that reads or deletes rows of `login_attempts` must use the two new tables. On Cassandra the migration is breaking: a server of an earlier release refuses the migrated catalog. To go back to such a release, restore the backup taken before the upgrade. The ledger records migration 17 as not applicable on SQLite, PostgreSQL and MongoDB, where it does not make an earlier release refuse the catalog. No configuration change is required.

### v1.4.0: an arithmetic value for an index key names the number types and the index as DynamoDB does

**What changed** (#702). An `UpdateExpression` or a PartiQL `UPDATE` that
writes an arithmetic value (`a + b`, `a - b`) to a secondary index key of
another type is refused with `ValidationException`
`Type mismatch for Index Key ... Expected: S Actual: {N,HD,DOUBLE,FLOAT}`, as
Amazon DynamoDB answers. `ExecuteStatement` names five types and
`ExecuteTransaction` and `BatchExecuteStatement` name six. 1.3.0 wrote a bare `N`.
When an `UpdateItem` or `TransactWriteItems` request gives two index keys a
value of the wrong type, the answer names the first index in name order, and
the first key attribute of that index in key schema order, whatever the order of
the actions. 1.3.0 named the index of the first action.

**Who is affected.** Clients that match the text after `Actual:` or the index
name of this refusal. The request is refused as before and nothing is written.
No catalog migration or configuration change is required.

### v1.4.0: DescribeStream and GetRecords answer a missing StreamArn or ShardIterator as DynamoDB does

**What changed** (#2661, #757). A `DescribeStream` whose `StreamArn` is absent or null now gets `ValidationException` "Invalid StreamArn". Before this change, ExtendDB sent `SerializationException` with "missing field `StreamArn`" or "invalid type: null, expected a string". A `GetRecords` whose `ShardIterator` is absent or null now gets `ValidationException` "Invalid ShardIterator: Missing ShardIterator", beside a `Limit` that is absent, null or any JSON number. Before this change, the server sent "Invalid ShardIterator" for it. A `GetRecords` whose `ShardIterator` is absent, null or does not decode, beside a `Limit` of another JSON type, now gets `SerializationException` "STRING_VALUE cannot be converted to Integer" for a string and "TRUE_VALUE cannot be converted to Integer" for true, with the service's text for each other JSON type. Before this change, the server sent `ValidationException` "Invalid ShardIterator" for it. Amazon DynamoDB gave these answers on 2026-12-18 and 2026-12-23.

**Who is affected.** Clients and tests that send such a request and match the earlier error type or text. No catalog migration or configuration change is required.

### v1.4.0: On PostgreSQL and SQLite, a GSI read right after a write finds the item

**What changed** (fixes #762). The default of `index_propagation_delay_ms` on PostgreSQL and SQLite is now 0, so a write applies its GSI and vector index rows in the write itself. Earlier versions used 10 ms, and a GSI `Query` sent right after a `PutItem` missed the item for 396 of 400 writes (measured 2026-12-24). DynamoDB found the item in the first read for 514 of 550 writes and for 385 of 400 in a second run (measured 2026-10-29 and 2026-12-24). A positive delay of 1 ms found it for 55 to 58 percent of writes, so 0 is the closest setting. Cassandra keeps 10 ms.

**Who is affected.** A catalog that v0.1.14 or an earlier release created holds the row `index_propagation_delay_ms = 10`, which these releases wrote at `init`. That row keeps its value. To take the new default, run `extenddb settings set index_propagation_delay_ms 0`. A catalog that 0.1.15 through 1.3.0 created holds no row, so it switches to 0 with no action. To keep the old behaviour, run `extenddb settings set index_propagation_delay_ms 10`. A test that relies on a stale GSI read right after a write sets a positive delay. No catalog migration is required.

### v1.4.0: PutItem on Cassandra under contention on one key

**What changed** (refs #802). On Cassandra, a PutItem whose last attempt loses its version check to another writer of the same key now answers 503 `ServiceUnavailable` with `Service is temporarily unavailable`. Earlier versions answered 400 `TransactionConflictException`. DynamoDB answered 200 to each of 2,016 unconditional puts from 32 writers on one key of a table with a GSI, with client retries off (measured 2026-12-23, twice), so the 503 is still a divergence. The SDKs retry a 503 with backoff, so a client with the default retry mode sees fewer failed puts, but a put can still fail after the SDK's retries. Some puts under the same contention answer 500 on a Paxos write timeout (#1401). In a BatchWriteItem such a put is still returned in `UnprocessedItems`, and a batch that applied no request after such a put answers 503, where builds with #965 answered 500. A put whose last attempt finds the item held by a transaction, by another writer's TTL claim or by a large DeleteItem answers as before.

**Who is affected.** A client on Cassandra that catches `TransactionConflictException` from PutItem. An operator who alerts on the `TransactionConflict` metric or on system errors: a shed put now counts as a system error, and the server logs one warning line for it. No catalog migration or configuration change is required.

### v1.4.0: PutItem, UpdateItem and DeleteItem send the nesting refusal with the prefix, ahead of the table lookup

**What changed** (#814, #2671). `PutItem`, `UpdateItem` and `DeleteItem` send `Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit` with the prefix `1 validation error detected: ` for an `Item`, a `Key` or an `AttributeUpdates` value nested 32 levels or more, as Amazon DynamoDB does (measured 2026-12-18). The check runs ahead of the table lookup, so a table that does not exist now gets this `ValidationException` where ExtendDB sent `ResourceNotFoundException`. A `DeleteItem` or `UpdateItem` key with an empty attribute name, such as `{"pk": {"S": "a"}, "": {"S": "x"}}`, now gets `1 validation error detected: Empty attribute name` on any table, where ExtendDB sent `The provided key element does not match the schema` or `ResourceNotFoundException`. A request nested 128 JSON levels or more gets the nesting text without the prefix, and there `ExpressionAttributeValues` or `ExpressionAttributeNames` with no expression, and expression and non-expression parameters in one request, get `ExpressionAttributeValues can only be specified when using expressions: ConditionExpression is null` (or `UpdateExpression and ConditionExpression are null` on `UpdateItem`), `ExpressionAttributeNames can only be specified when using expressions` and `Can not use both expression and non-expression parameters in the same request: ...` first, without the prefix. These checks, and the nesting of an `AttributeUpdates` value at that depth beside a key with no fault, now run before authorization, so a caller without write permission gets these texts where ExtendDB sent `AccessDeniedException`, as Amazon DynamoDB does (measured 2026-12-30 and 2026-12-31). At that depth an `AttributeUpdates` `ADD` or `DELETE` of 32 maps gets the nesting text ahead of the action's type text. A `DeleteItem` or `UpdateItem` key attribute name of 65,536 bytes or more now gets `1 validation error detected: Attribute name is too large, must be less than 65536 bytes` at any depth of its value in a request nested fewer than 128 JSON levels, where ExtendDB sent the nesting text, `The provided key element does not match the schema` or `ResourceNotFoundException`. At 128 JSON levels or more the key, or the item on `PutItem`, is read one attribute at a time in the order in which Amazon DynamoDB reads it, which is not the order of the body and changes with the number of attributes (measured 2026-12-31): a value nested 32 levels or more that is read ahead of the long name, or under it, gets the nesting text without the prefix, and a long name that is read first gets the name size text without the prefix. On `PutItem` and `DeleteItem` a `ReturnValues` of `ALL_NEW` or `UPDATED_NEW` gets `ReturnValues can only be ALL_OLD or NONE` ahead of the nesting text. A value of the wrong JSON type at that depth gets `SerializationException` ahead of the other checks of that form.

**Who is affected.** Clients and tests that expect the earlier error type or text from these three writes. No catalog migration or configuration change is required.

### v1.4.0: A Query, Scan or ExecuteStatement page keeps the item that takes it to 1 MB

**What changed** (fixes #815). A Query or Scan page now evaluates the item that brings the bytes it has evaluated to 1 MB, keeps that item and ends on it, as DynamoDB does. Earlier versions left that item for the next page. So a page that reaches 1 MB holds one more item, and its `LastEvaluatedKey` names that item. Four items of 360,000 bytes in one partition give a first page of three items with the key of the third, where earlier versions gave two. A Scan whose page ends on that item always has a `LastEvaluatedKey`. A Query whose key condition ends its range on that item has none. ExtendDB ends the page on the item that brings it to 1,048,064 bytes or more. DynamoDB ends it on the item that reaches 1,048,575 or 1,048,576 bytes, and between about 1,024 and 256 bytes below 1,048,576 it varies from request to request (measured 2026-12-23). An ExecuteStatement that reads several partitions follows the same rule. When the item that takes its page to 1 MB is the last item of a partition, the page ends there with a `NextToken`.

**Who is affected.** A client that depends on how many items a page of a large read holds, or that compares `LastEvaluatedKey` values between releases. A client that reads every page until it gets no `LastEvaluatedKey` or `NextToken` gets the same items as before. No catalog migration or configuration change is required.

### v1.4.0: A refused role session is named by its STS ARN, with the policy type that refused it

**What changed** (#817). The AccessDeniedException text and the log line of a refused role session name the principal as `arn:aws:sts::<account>:assumed-role/<role>/<session>`, as Amazon DynamoDB does. Before this change they used `arn:aws:iam::<account>:assumed-role/...`. The clause at the end of the text now names the policy type that refused the request: an identity-based policy, a permissions boundary or a session policy. An explicit Deny gives "with an explicit deny in a <type>", and a missing Allow gives "because no <type> allows the <action> action". IAM users with a permissions boundary get the boundary clauses too.

**Who is affected.** Clients and tests that match the full AccessDenied text. No catalog migration or configuration change is required.

### v1.4.0: Scan sends the Select rule refusals with the prefix

**What changed** (#832). `Scan` sends the three `Select` refusals with the prefix `1 validation error detected: `, as Amazon DynamoDB does (measured 2026-12-23). The refusals are `Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES` and `Cannot specify the ProjectionExpression when choosing to get ...` for `ALL_ATTRIBUTES`, `ALL_PROJECTED_ATTRIBUTES` and `COUNT`. Before this change, ExtendDB sent these `Scan` refusals without the prefix. `Query` already sent them with it.

**Who is affected.** Clients and tests that match the earlier `Scan` texts exactly. No catalog migration or configuration change is required.

### v1.4.0: every expression syntax error gets DynamoDB's token and near text

**What changed** (fixes #839). A `ConditionExpression`, `FilterExpression`, `KeyConditionExpression`, `UpdateExpression` or `ProjectionExpression` that does not parse now answers `Invalid <Member>: Syntax error; token: "<token>", near: "<text>"` for almost every fault, as Amazon DynamoDB does. A bare `#` or `:` (#1419), and the cases tracked in #1507, #2681, #2732 and #1037, still answer another text. The token is the one where the grammar stops, or `<EOF>`. The near text runs from the token before it to the token after it. 1.3.0 gave this text only for an operator or a keyword out of place. For other faults it gave its own text, such as `expected ')'` for `(#v = :v`, `unexpected token at position 3` for `#v = :v )`, `expected '='` for `SET a, b = :v` and `expected numeric index in brackets` for `l[-1]`. A name that starts with a digit, as in `1 = :v`, `a.1 = :v` or `SET a = 1`, is now a syntax error at the digit. 1.3.0 read it as an attribute name, so a request such as Scan `1 = :v`, `a.1 = :v` or `a = 01` returned 200 with no items, the projection `a.1` returned `{}`, and `SET a = 1` read `1` as a name. A name that starts with a digit is no function name either: `1(a) = :v` stops at the `1`. When the faulty token is the last one, the near text runs to the end of the expression, trailing spaces included: `a b   ` answers `near: "a b   "`. A `0` is a number of its own, so `a = 01` answers `token: "0", near: "= 01"`, and `a[ 01 ] = :v` answers `token: "1", near: "01 ]"` with the spaces kept. 1.3.0 left the spaces out of that window.

A syntax error now comes ahead of a reserved word in a condition, filter, key condition or projection. `status` as a `ConditionExpression` answers `token: "<EOF>", near: "status"`, and `some-name` answers `token: "-", near: "some-name"`. 1.3.0 answered `Attribute name is a reserved keyword` for both. An expression that parses still answers the reserved word, as in `status = :v`. Redundant parentheses also come ahead of a reserved word: `((status = :v))` answers `The expression has redundant parentheses;`, where 1.3.0 answered the reserved word.

PutItem, UpdateItem and DeleteItem keep the `1 validation error detected: ` prefix on the condition and update messages.

**Who is affected.** Clients and tests that send an expression that does not parse and read the error text. No catalog migration or configuration change is required. After a rollback to 1.3.0, the server answers such a request as 1.3.0 did.

### v1.4.0: `Scan` and `Query` answer `Limit`, `Segment` and `TotalSegments` faults with DynamoDB's texts

**What changed** (#850, refs #563 and #1203). `Scan` reads `Limit`, `Segment` and `TotalSegments`, and `Query` reads `Limit`, as DynamoDB reads them. A range fault gets DynamoDB's text, in the form DynamoDB uses for the request, except for the numbers that #563 tracks (the fourth item below). DynamoDB gives the same answers (measured in us-east-1 between 2026-10-25 and 2027-01-02, each request twice). On every backend:

- The server reads a decimal in one of these members from the digits the request wrote. It truncates the value toward zero and saturates it to the int32 range, so `Limit: 1.5` reads as 1 and `Limit: 0.99999999999999999999` as 0. It saturates an integer outside the int32 range: `Limit: 2147483648` reads as 2147483647. The earlier release answered `SerializationException` for a decimal and for an integer outside the i64 range, and used any other integer as written.
- DynamoDB uses its newer form when each of these members is an int32 integer and it can read every value of the request. In that form one message lists every range fault, in the order `Limit`, `Segment`, `TotalSegments`. Each clause names the field with a capital letter and echoes no value, for example `Value at 'Segment' failed to satisfy constraint: Member must have value greater than or equal to 0`. On `Scan`, the earlier release answered one fault at a time. `Segment: -1, TotalSegments: 2` got `Value '-1' at 'segment' ...`, and `Segment: 0, TotalSegments: 0` got `The parameter TotalSegments should be greater than or equal to 1`.
- Otherwise the answer takes DynamoDB's older form: the field in lower camel case, with the value as DynamoDB reads it. With `Limit: -2147483649` the answer is `Value '-2147483648' at 'limit' ...`. An invalid `Select`, `ReturnConsumedCapacity` or `ConditionalOperator` adds its enum clause to the same message. A value that DynamoDB cannot read as one type, such as a null or an empty object in `ExpressionAttributeValues`, puts the request on this path too. The earlier release answered `Limit: -2147483649` with `Value at 'Limit' ...` on `Query` and on `Scan`.
- DynamoDB uses its older form when one of these members is an integer with a leading zero or a trailing dot, or a lone `-`. Such a request gets the newer form here. The measured requests include a `Limit` of `00`, `-01`, `-010`, `0.` or `-`, `"TotalSegments": -`, and `"Segment": 010` beside `"TotalSegments": 0`. With `"TotalSegments": 01000001` or `"TotalSegments": 1000001.` DynamoDB answers `Value '1000001' at 'totalSegments' ...`, and with `"Segment": -1., "TotalSegments": 2` it answers `Value '-1' at 'segment' ...`. The earlier release answered these three in the older form, as DynamoDB does. #563 tracks these numbers.
- On the older path an empty set or a set with a duplicate member in `ExpressionAttributeValues` gets DynamoDB's text, when an expression reads the values. A duplicate number set answers `ExpressionAttributeValues contains invalid value: Input collection contains duplicates for key :a`. The earlier release gave these sets the text of the deserializer, without the `ExpressionAttributeValues contains invalid value` part.
- One of these members of another JSON type answers DynamoDB's `SerializationException`, such as `STRING_VALUE cannot be converted to Integer`. The earlier release gave such a member the text of the deserializer.
- The [entry for the `Scan` value checks](#v130-scan-checks-its-values-against-the-number-rules-before-the-table-lookup-and-the-iam-decision) says that the `Segment` and `TotalSegments` texts do not change. They change with this note, and some requests get DynamoDB's older form of these texts, as the items above describe.

**Who is affected.** A client, a test or an alarm that matches the answers of the earlier release to these Scan and Query requests. A client that sends a decimal in `Limit`, `Segment` or `TotalSegments`. No catalog migration or configuration change is required. After a rollback, these requests get the answers of the earlier release again.

### v1.4.0: A PartiQL statement with two faults reports the first empty bag or SET call in written order

**What changed.** An empty bag in a `SET` value, an `INSERT` value or a `WHERE` condition, and a call in a `SET` value, are now reported ahead of the other refusals the parser keeps until the end of the statement or raises while it reads: a sign before a path, a negative zero decimal written after them, an `IS` test in a `SET` value, a map literal with a key twice, a `?` inside a literal, a bag with a member twice or two member types, and a call as an `INSERT` value. In a `WHERE` condition an empty bag is reported ahead of a number that breaks an item number rule, an arithmetic operator and an unknown function written after it. It is also reported ahead of a repeated first operand (`a = a`), an `IN` list of 101 members and an operator count over the limit. A number set with a member twice in value (`<<1.50, 1.5>>`) and a call as an `INSERT` value keep the place they are written in: the set is reported ahead of an empty bag written after it, listing its members as written, and an `INSERT` call is reported ahead of an empty bag in its own arguments. Before, ExtendDB reported the other refusal. DynamoDB reports the bag or the call (measured 2026-11-06 with `ExecuteStatement`; the repeated sets and the call on an empty bag 2026-12-10). An `INSERT` call whose arguments hold an empty bag followed by another refusal (`size(<<>>, <<'a','a'>>)`, `size(<<>>, <<1,'a'>>)`) is reported as the call; DynamoDB does the same (measured 2026-12-22). Arguments with no empty bag keep the refusal ExtendDB gave before; DynamoDB's answer for those is not measured.

A `RETURNING` clause of an `UPDATE` or a `DELETE` that does not start with `(MODIFIED | ALL) (NEW | OLD)` is a syntax error. It is reported first, ahead of an empty bag, a call or a repeated number set, and now also ahead of the alias, table-name and parameter-count refusals, which it used to follow. Its text is the service's `Statement wasn't well formed, can't be processed: Expected ( MODIFIED | ALL ) ( NEW | OLD ) in each returning element.`; before, an `UPDATE` or a `DELETE` with `RETURNING BOGUS`, `RETURNING ALL NEWX *` or an `UPDATE` with `RETURNING ALL` got `Invalid returning clause` (a `DELETE` already got the new text for `RETURNING ALL`). `RETURNING MODIFIED ALL NEW *` and `RETURNING MODIFIED ALL OLD *` are in that group: an `UPDATE` with the first used to run and write, and is now refused. `BatchExecuteStatement` and `ExecuteTransaction` take the same path; 13 statements through them answered as `ExecuteStatement` does (measured 2026-12-10).

**Who is affected.** A client that matches on the text of a `ValidationException` from a statement with two faults, or from an `UPDATE` or `DELETE` with a bad `RETURNING` clause, and a client that sends `RETURNING MODIFIED ALL NEW *` or `RETURNING MODIFIED ALL OLD *`, which no longer runs. A statement with one fault and no `RETURNING` clause gets the same answer as before. No catalog migration or configuration change is required.

### v1.4.0: A transacted Update over the statement size limit is refused with a top-level ValidationException

**What changed.** Issue #937, PR #2680. `TransactWriteItems` now sizes each `Update` by its statement. A statement over 409,600 bytes is refused with a top-level `ValidationException`, `Item size to update has exceeded the maximum allowed size`. The check comes after the item's own key schema fault and any earlier item's key fault, and ahead of every condition, the duplicate check and every later item. Before, such an `Update` ran, or was cancelled with a `ValidationError` reason, depending on the backend. A PartiQL `UPDATE` in `ExecuteTransaction` is unchanged and is sized by its finished item. DynamoDB gives the same answer (measured 2026-12-10, 2026-12-12 and 2026-12-23).

**Who is affected.** A client that sends a transacted `Update` with a statement over 409,600 bytes, or that matches on the cancellation reason such a request got before. Other requests get the same answer as before. No catalog migration or configuration change is required.

### v1.4.0: UpdateItem applies ADD at a list index

**What changed** (#940). An `ADD` whose path ends in a list index is applied in `UpdateItem`, `TransactWriteItems` and PartiQL `UPDATE`, including PartiQL `set_add` on a list element, as Amazon DynamoDB does (measured 2026-12-23). An `ADD` to a number adds, an `ADD` of a set joins an existing set, and an index at or past the end appends the value. The actions at such indexes apply in index order, whatever order they are written in, as do `SET` actions at those indexes when the expression holds an `ADD`. Before this change, ExtendDB refused every such `ADD` with `The document path provided in the update expression is invalid for update`. It also applied `SET` actions past the end of a list in written order when the expression held an `ADD` of a plain attribute, so `SET a[3] = :x, a[2] = :y ADD c :z` on `[5]` stored `[5, :x, :y]` where the service stores `[5, :y, :x]`. An expression that holds a `DELETE` at a list index and an `ADD` at a list index is still refused with that text.

**Who is affected.** Clients and tests that expect the earlier refusal. No catalog migration or configuration change is required.

### v1.4.0: PutItem sends the number refusals of its item with the prefix

**What changed** (#960). `PutItem` sends the refusal of a number in its `Item` with the prefix `1 validation error detected: `, as Amazon DynamoDB does (measured 2026-12-24). This covers a number that is malformed, out of range or has more than 38 significant digits, at the top level and inside an `NS`, `L` or `M`. An empty `N` gets `The parameter cannot be converted to a numeric value: `, with the colon and the space. Before this change, ExtendDB sent these texts without the prefix and sent an empty `N` without the colon.

**Who is affected.** Clients and tests that expect the earlier `PutItem` texts. No catalog migration or configuration change is required.

### v1.4.0: A BatchWriteItem that applies no request answers 500 after a conflict

**What changed** (#965). A `BatchWriteItem` in which no request applies, and every request was left over for a write conflict, now answers 500 `InternalServerError` with `Internal server error`, as Amazon DynamoDB does (measured 2026-12-23: 4 shapes, 150 batches each, two runs). Earlier builds answered 503 `ServiceUnavailable`. A batch in which a request was throttled and the others met a conflict now answers the first throttle error, as the service does (measured 2026-12-30), where earlier builds answered 503. The batch still answers 503 when a request was left over for a transient or connection fault of the backend.

**Who is affected.** Clients of the Cassandra backend that match the 503 of a batch that applied nothing: on a held item of a TTL table, an item that a large DeleteItem holds, or a lost race past the retries. A PutItem whose last attempt loses its version check is a transient fault on Cassandra (#802), so a batch that applied nothing after such a put still answers 503. On PostgreSQL and SQLite a write of a held item waits and applies, and on MongoDB a lost conflict counts as a transient fault and still answers 503, so their answers do not change. The SDKs retry each of these answers. No catalog migration or configuration change is required.

### v1.4.0: Query and Scan count an invalid ConditionalOperator beside an unreadable value

**What changed** (#978). When `ExpressionAttributeValues` holds a value that cannot be read as one type, `Query` and `Scan` send one counted `ValidationException`, as Amazon DynamoDB does (measured 2026-12-24 and 2026-12-30). The message names an invalid `ConditionalOperator` with the set `[OR, AND]`, after `ReturnConsumedCapacity` and ahead of `Limit`. On `Scan` it also names `TotalSegments` out of range (after `Select`, ahead of `ReturnConsumedCapacity`) and `Segment` out of range (after the operator). A `Limit`, `Segment` or `TotalSegments` with a fraction is named without the fraction, and one outside 32 bits is named as `2147483647` or `-2147483648`. In that message, a decimal `Limit`, `Segment` or `TotalSegments` is truncated as written, so `0.99999999999999999999` is read as 0, as the service reads it (measured 2026-12-31). A decimal `Limit` without an unreadable value still gets the `SerializationException` of #720. Before this change, ExtendDB left the operator out of this message, or sent `Can not use both expression and non-expression parameters in the same request: ...`, `The parameter TotalSegments should be greater than or equal to 1` or `Value at 'Limit' failed to satisfy constraint: ...` for these requests.

**Who is affected.** Clients and tests that match the earlier `Query` and `Scan` texts exactly. No catalog migration or configuration change is required.

### v1.3.0: a size() operand of type N, BOOL or NULL is refused

**What changed** (#1209). A `size()` call whose operand is a `:value` of type N, BOOL or NULL, or another `size()` call, now gets `ValidationException` before ExtendDB reads an item, as DynamoDB answers. The text is `Incorrect operand type for operator or function; operator or function: size, operand type: <type>`, and the type of a `size()` call is `N`. The refusal applies to the conditions of PutItem, UpdateItem, DeleteItem and TransactWriteItems, and to the filters of Query and Scan. It also applies to the `WHERE` clause of a PartiQL statement on a table that exists. There the operand is a literal or a parameter of these types, or another `size()` call. A Query `KeyConditionExpression` gets it for such a call as the first operand of `begins_with`, as in `begins_with(size(:n), :b)` and `begins_with(size(size(sk)), :b)`, and when over the operator count. A key condition clause that starts with such a call, as in `size(:n) = :b`, gets it too (#2476). It comes ahead of the operator count and of the check for unused names and values. In a condition and a filter, it also comes ahead of the operand types of a comparison around the call, as in `size(:b) < :l`. In a PartiQL statement, such a comparison still answers its own operand type first, as in `size(true) < [1]` (#2479). In a PartiQL statement, the refusal comes ahead of a repeated first operand written after the call. It also comes ahead of the fault of a later call that is an operand, as in `b = contains(a, a)`. The same holds for a later `begins_with` or `attribute_type` with a refused operand or type name. A later `attribute_exists(1)` or `begins_with(c)` still answers its own refusal. It also comes ahead of the bounds of a later `BETWEEN`. 1.2.0 evaluated such a call in a condition, a filter and a PartiQL statement. A write answered `ConditionalCheckFailedException`, and TransactWriteItems answered `TransactionCanceledException` with the reason `ConditionalCheckFailed`. A Query or Scan returned no item, and so did a PartiQL `SELECT`. A PartiQL `UPDATE` or `DELETE` answered `ConditionalCheckFailedException`. BatchExecuteStatement gave such a statement the code `ConditionalCheckFailed`, and ExecuteTransaction cancelled with that reason. When the request also failed a later check, 1.2.0 answered that check. It answered `operator count: 304` for a filter, `302` for a key condition and `301` for a PartiQL statement. For an unused `#v` or `:u`, or an undefined `:q`, it named that reference. For `size(:b) < :l` it named `<` with `L`, and in PartiQL it answered the repeated first operand or the fault of the later call. `begins_with(size(:n), :v)` with an N `:n` and `begins_with(size(size(sk)), :b)` answered `Invalid KeyConditionExpression: expected ','`, and both now name `size`. The #2123 note gives the 1.2.0 answer to such a key condition, and the #2476 note the 1.2.0 answer to such a clause. A `size()` call of an S, B, L, M or set `:value` is still evaluated.

**Who is affected.** Clients and tests that send such a condition, filter, key condition or statement. No catalog migration or configuration change is required.

### v1.3.0: UpdateExpression SET through a list index past the end answers that the document path is invalid

**What changed** (fixes #1216, measured in us-east-1 from 2026-11-20 to 2026-12-18). A SET path can go on through a list index past the end of the list, such as `k[5].x` or `k[5][0]` on `k = [4, 5]`. Such an update now answers `ValidationException` with `The document path provided in the update expression is invalid for update`, as DynamoDB does. ExtendDB before this change answered `The provided expression refers to an attribute that does not exist in the item`. ExtendDB can still answer with that absent attribute text when a SET value of the request reads an attribute that the item does not have. An example is `SET k[5].x = zz` (#2142). A SET path through an element that an earlier SET clause of the same request appends gets the same answer, such as `k[2].x` in `SET k[5] = :m, k[2].x = :v` on `k = [4, 5]`. Before this change, ExtendDB wrote into the appended element when its type fit the path. In both cases the update writes nothing. TransactWriteItems and ExecuteTransaction cancel the transaction with a `ValidationError` reason that carries the same text. ExecuteStatement answers the same `ValidationException`, and BatchExecuteStatement gives the statement a `ValidationError` response with the text. An index past the end as the last element of a SET path still appends the value. The change applies on every backend.

**Who is affected.** A client or a test that expects the absent attribute text for such a path. A client that writes through an element that another SET clause of the same request appends. No catalog migration or configuration change is required.

### v1.3.0: Backup operations refuse a `BackupArn` or `TableName` of another JSON type first

**What changed** (#1291, fixes #1263). A `BackupArn` on RestoreTableFromBackup, DescribeBackup and DeleteBackup, and a `TableName` on DescribeContinuousBackups and UpdateContinuousBackups, get `SerializationException` when the value is neither a JSON string nor null. The text is `Start of structure or map found where not expected: ` followed by the member's name, `BackupArn` or `TableName`. DynamoDB answers such a value with SerializationException too (measured on 21 November and 3 December 2026). This answer comes before every check of a member's value, on an UpdateContinuousBackups that enables point-in-time recovery too. On RestoreTableFromBackup, a `TargetTableName` of another JSON type is answered first. A null member is still an absent member.

Before this change, the server read such a value as an absent member. A `BackupArn` got `1 validation error detected: Value null at 'backupArn' failed to satisfy constraint: Member must not be null`, and a `TableName` got `The parameter 'TableName' is required but was not present in the request`, unless another check of the request answered first.

**Who is affected.** A client or a test that sends one of these members with another JSON type and matches the earlier error type or text. The HTTP status does not change. No catalog migration or configuration change is required. After a rollback, the server answers such a request as before.

### v1.3.0: a batch outside its table counts with a value of another JSON type gets `SerializationException`

**What changed** (#1285, refs #1266). The 1.2.0 entry for #1268 describes the `ValidationException` that refuses a `BatchWriteItem` or a `BatchGetItem` outside its table counts. Such a batch has more than 25 tables (`BatchWriteItem`) or more than 100 tables (`BatchGetItem`). A batch with no table is outside its counts too. So is one whose table has no request or key, or more than 25 requests or 100 keys. When such a batch also holds a value of another JSON type than its member takes, ExtendDB now answers `SerializationException`. The value can be in any table and at any element of a list. Examples are a number in place of a table's list of write requests and `{"Keys": 1}`. An array where an object goes is one too, apart from `[]` as a write request. Others are an attribute value `{"S": 1}` and a `ConsistentRead` of `"x"` or `"may not be empty"`. Amazon DynamoDB answers `SerializationException` to these requests over the table count (measured 2026-11-20, 2026-11-21, 2026-12-02 and 2026-12-19). The message is `Start of structure or map found where not expected: ` and the deserializer's text, which is not the text of Amazon DynamoDB (#1012). 1.2.0 answered such a batch with the `ValidationException` of its counts.

These values keep the `ValidationException` of the counts, as on Amazon DynamoDB (measured 2026-11-20, 2026-11-21, 2026-11-25, 2026-12-02 and 2026-12-19):

- a null, which is an absent member, such as the attribute value `{"S": null}`
- a string where a boolean goes that Amazon DynamoDB reads as a boolean, such as a `ConsistentRead` of `"true"`, `"TRUE"`, `"1"` or `"false"`
- an empty array `[]` as a write request, which Amazon DynamoDB reads as one with no members
- a member that the request does not name, such as `X` in the attribute value `{"X": "a"}`

**Who is affected.** A client or a test that sends such a batch and matches the 1.2.0 error type or text. The HTTP status 400 does not change. A batch within its table counts gets the same answer as before. No catalog migration or configuration change is required. After a rollback to 1.2.0, the server answers such a request as 1.2.0 did.

### v1.3.0: more malformed `Authorization` headers get DynamoDB's error type and text

**What changed** (#1295, refs #1270). More requests with a malformed `Authorization` header get the error type and text that DynamoDB gives (measured in us-east-1 on 2026-11-20, 2026-11-21, 2026-12-02 and 2026-12-03). The text names each missing `Credential`, `Signature` and `SignedHeaders` parameter and a missing date header in one message, followed by a hash of the header value. 1.2.0 named the first missing parameter alone, as in `Authorization header requires 'Signature' parameter`. It read a header with a byte outside ASCII as no `Authorization` header, and now each such byte reads as a Latin-1 character. So a header of `AWS4-HMAC-SHA256 garbag` and the byte E9 gets `IncompleteSignatureException` in place of `MissingAuthenticationTokenException`. A value that starts with neither `AWS4-` nor `Bearer `, in any ASCII case, gets `MissingAuthenticationTokenException` with `Request is missing Authentication Token`. 1.2.0 answered `garbage` and `Basic abc` with `IncompleteSignatureException` and `Authorization header requires 'AWS4-HMAC-SHA256' algorithm`. `AWS4-HMAC-SHA256 =x` gets a text that starts with `Invalid key=value pair (missing key)`, in place of `Authorization header requires 'Credential' parameter`. The HTTP status stays 400.

**Who is affected.** A client or a test that matches the error type or text for a malformed `Authorization` header. No catalog migration or configuration change is required.

### v1.3.0: `UnrecognizedClientException` uses the `com.amazon.coral.service` namespace

**What changed** (#1330, fixes #1303). The `__type` of `UnrecognizedClientException` is now `com.amazon.coral.service#UnrecognizedClientException`, as DynamoDB sends it for an access key that it does not know (measured 2026-11-21 and 2026-12-13). 1.2.0 sent `com.amazonaws.dynamodb.v20120810#UnrecognizedClientException`. The HTTP status and the message do not change.

ExtendDB sends this error for an access key that it does not know, an inactive key and a temporary key with no session token. It also sends it for a session token that does not resolve, for a role session removed between authentication and authorization (#1524), and for an `X-Amz-Date` more than 15 minutes from the server clock. For the last of these, DynamoDB sends `com.amazon.coral.service#InvalidSignatureException`. Its message starts with `Signature expired:` for a date before the clock and with `Signature not yet current:` for a date after it (measured 2026-12-13). #805 tracks that difference.

**Who is affected.** Clients that compare the whole `__type` string with the 1.2.0 value. The AWS SDKs remove the part up to `#`, so the error code that they report does not change. No catalog migration or configuration change is required.

### v1.3.0: ListStreams answers its member checks as DynamoDB does

**What changed** (#1333, #1334, #1335). `ListStreams` now lists the failed member constraints of one request together, `limit` first, under `2 validation errors detected`. DynamoDB Streams gives the same list for `Limit` below 1 beside an `ExclusiveStartStreamArn` of fewer than 37 characters (measured in us-east-1 on 2026-11-21) and beside one of more than 1024 characters, with the members sent in either order (measured on 2026-12-12). Both used to get the `limit` sentence alone when the gate passed the start ARN. When its table segment was outside the pattern, or U+0000 was in the table segment or the label, they got `Invalid StreamArn`. An `ExclusiveStartStreamArn` of fewer than 37 characters whose table segment is outside the pattern, or that holds U+0000 in the table segment or the label, used to get `Invalid StreamArn`. It now gets the length sentence, `Member must have length greater than or equal to 37`, like any other value of that length. An `ExclusiveStartStreamArn` of more than 1024 characters is now refused with `Member must have length less than or equal to 1024`, whatever its table segment or label. Before, a stream ARN with characters appended past 1024 returned a page of streams, and other values got `Invalid StreamArn`. A value of 37 to 1024 characters is answered as before. A caller without `dynamodb:ListStreams` permission still gets the validation answer before the permission decision for a start ARN of fewer than 37 or more than 1024 characters with a table segment outside the pattern, or U+0000 in the table segment or the label, now with the length sentence. Other values of that length reach the permission decision first, as before. No authorization decision changes.

**Who is affected.** Clients that read the text of these refusals, clients that send a start ARN of more than 1024 characters and expect a page of streams, and callers without `ListStreams` permission that send such a start ARN, who now see the length sentence where they saw `Invalid StreamArn`. No catalog migration or configuration change is required.

### v1.3.0: ExtendDB reads a `B` value with `=` or another character inside as DynamoDB reads it

**What changed** (#1355). DynamoDB stores bytes for some `B` values that the standard base64 decoder refuses, such as a value with `=` or another character inside (measured 2026-11-21 and 2026-11-22). ExtendDB now reads such a value in the same way. This applies to an item, a key, an expression attribute value, a PartiQL parameter and a BatchWriteItem request. 1.2.0 refused each such value with a `SerializationException` with no message.

- `Y=Q=` and `A=Q=` store the bytes FF F4, the value `//Q=`, and `=YQ=` stores FD 84, the value `/YQ=`.
- Of the values that DynamoDB refuses, `A=B=` and `Y=R=` get `Invalid last non-pad Base64 character dectected`, and `Y=QA` and `Y!Q=` get no message.
- A value whose length is a multiple of 4, with bytes in `[A-Za-z0-9+/]` and then five or more `=`, gets no message, as on DynamoDB. `YQ======` and `Y=======` are examples. 1.2.0 sent `Invalid last non-pad Base64 character dectected` for such a value. With one to four `=` at the end, such as `YR==` and `Y===`, the value still gets that text.
- A request can hold such a value beside a `B` value or `BS` member without its full `=` padding, such as `Y=Q=` beside `AA` in one item. That request gets the length text of the value without its padding, as on DynamoDB (measured 2026-12-15 and 2026-12-16). For `AA` the text is `Base64 encoded length is expected a multiple of 4 bytes but found: 2`. When ExtendDB meets an empty set, a set with duplicates or an invalid `ReturnValues` before it reaches `Y=Q=`, it answers that fault. It also answers the `Limit` fault of a Query with a `Limit` of 0 when `AA` follows an empty set in the `ExclusiveStartKey`. DynamoDB answers the length text in each of these requests (#2313). A value of the wrong JSON type or with an unknown type descriptor after `AA` gets the length text from DynamoDB, also in a request without `Y=Q=`. ExtendDB answers the `SerializationException` of that value (#2330).
- When such a value repeats the bytes of another member of a `BS`, the duplicates text lists each member as the base64 of its bytes. `["Y=Q=", "//Q="]` gets `One or more parameter values were invalid: Input collection [//Q=, //Q=]of type BS contains duplicates.`
- The echo of a BatchExecuteStatement or ExecuteTransaction list past its limit prints the `B` parameter `Y=Q=` as `java.nio.HeapByteBuffer[pos=0 lim=2 cap=2]`. 1.2.0 refused the list with `SerializationException`.

ImportTable still refuses such a value, as DynamoDB's import does.

**Who is affected.** A client or a test that expects the refusal of such a value, or that matches the 1.2.0 texts. An IAM policy with a `dynamodb:LeadingKeys` condition on `B` partition key values. Except in PartiQL, the condition compares a key's text as sent. An Allow or a Deny on one spelling therefore does not cover another spelling of the same bytes. For example, a Deny on `//Q=` does not stop a PutItem on `Y=Q=`, which now writes the `//Q=` item. The unpadded values of #1313, such as `YQ` for `YQ==`, have the same effect. In PartiQL, the condition compares the base64 of the key's bytes, so a Deny on `//Q=` stops an ExecuteStatement on `Y=Q=`. Neither comparison was measured on DynamoDB. No catalog migration or configuration change is required, and the stored data does not change. After a rollback to 1.2.0, the server refuses such a value again. On MongoDB, the items that this release wrote with such a value keep the decoded bytes, which 1.2.0 reads as any other `B` value. On PostgreSQL, SQLite and Cassandra, the rollback restores the backups taken before the upgrade, which hold no item that this release wrote.

### v1.3.0: a request signed by a role session that is no longer stored is refused

**What changed** (#1524). A request signed with a role session's credentials
is refused when authorization finds the session no longer stored, which
happens when the session is removed between authentication's read of the key
and authorization's read of the session: by a DeleteRole on this server or on
another that shares the catalog, or on MongoDB by the TTL index on a database
clock ahead of the server's. A server that holds the session in its caches
when another server deletes the role evaluates with the session's own cached
data until those entries refresh (with the default cache settings, 30
seconds under traffic and 60 at most), and then authentication refuses the
key. The answer is
`UnrecognizedClientException` with `The security token included in the
request is invalid.`, the answer authentication gives once it no longer finds
the key, and the answer Amazon DynamoDB gives for a session access key that
does not resolve. 1.2.0 evaluated such a request with the role's policies and
tags alone, without the session policy, the session tags and
`aws:TokenIssueTime`, so it could allow a request the session policy denied.
When the role was created again under its name, it evaluated the request with
the new role's policies.

**Who is affected.** Clients that keep using a role session's credentials
after the session's role was deleted, or after MongoDB removed the session.
Such a request that 1.2.0 allowed, or refused with `AccessDeniedException`,
is now answered with `UnrecognizedClientException`. A request signed by a
session that is still stored is answered as before. No catalog migration or
configuration change is required.

### v1.3.0: on Cassandra, a large item's write or delete runs as several batches

**What changed** (fixes #1729). On Cassandra, a write's index rows, GSI queue rows, TTL rows and stream record went to the node in one logged batch. Cassandra refuses a batch that writes more than one partition key once its data passes `batch_size_fail_threshold` (50 KiB by default) with "Batch too large". A PutItem, UpdateItem or DeleteItem of a large item then answered 500 when two of the batch's rows on different partition keys carried the item: on a table with a stream and an index or TTL, with a GSI and an LSI, or with a GSI and TTL, from an item of about 25 KB (for example a GSI that projects the item and a stream). A table with only one of them, or with an LSI and TTL, was not affected. On a table without TTL a write left the item stored without its index rows and stream record, and a delete left the deleted item's index rows in place with no REMOVE record. On a table with TTL the write stored nothing and the delete left the item stored. A store-backed or in-catalog restore of such an item failed. These requests now succeed up to the 409,600-byte item limit, with the index rows and the stream record written. BatchWriteItem, PartiQL `INSERT`, `UPDATE` and `DELETE`, ImportTable, the TTL sweep and the GSI queue worker take the same paths.

A request whose statements total at most 24,000 bytes (statement text plus bound values) sends the one batch it sent before. Past that, its statements run as several batches in a fixed order, one after another, and a request dropped part way, as when its client disconnects, still runs its remaining batches. That includes requests between 24,000 and 51,200 bytes, which Cassandra accepted as one batch before. Every copy of the item counts, so on a table with an index, a stream and TTL the split starts at an item of a few KB.

- **A write without TTL** commits its base row first, then the index rows, the GSI queue rows and the stream record last.
- **A write with TTL** keeps its claim on the item from the base row to its last batch, then releases it with a lightweight transaction, as a write within the budget does. Past the budget, a write whose new item has an expiry first records a TTL repair marker, and hands it to the TTL worker at the end. While the claim is held, another writer of the item and the TTL sweep wait. A claimed write past the budget costs one more round trip for each batch and three for the marker.
- **A delete** first holds the item. Without TTL a lightweight transaction takes the item if it is still the one the delete read. The delete then removes the item with its index rows and GSI queue rows in one batch, writes the REMOVE record, and deletes the row, which ends the hold. The row's delete carries the write time of the hold, and the first batch and the record carry that time or, when later, the write time of the item's cells. The index tombstones carry the version the delete read. A later write of the item carries a later timestamp, so these steps leave the item; as within the budget, its index rows can fall under the delete's index tombstones when its host's clock trails the nodes'. With TTL the delete's claim is the hold, and the delete removes the item's cells as a claimed delete within the budget does: no lower than their write times and the time it pinned from its host's clock after the claim. It removes them with the index rows, GSI queue rows and TTL queue row in one batch, writes the REMOVE record, waits for the coordinator's clock to pass the cells' deletes (at most 1 s), and releases the claim. A claimed write carries its host's clock, so a later claimed write whose clock is at or below the time the delete removed the cells at is hidden by the delete, at every item size. A delete stopped before its first batch leaves the item stored with its index rows, and the hold until it expires. A delete stopped after its first batch leaves the item deleted and the hold until it expires, and the key then takes a write, or a TransactWriteItems Put, as an absent item's. While the item is held, a writer of the item waits, and a TransactWriteItems or TransactGetItems that includes it is canceled with a `TransactionConflict` reason.

A writer that meets a claim or a hold on every attempt answers 400 `TransactionConflictException`. A failure between two batches answers with an error and leaves the earlier batches applied:

- A write leaves the item stored with its later index rows, queue rows or stream record unwritten. Without TTL a failure after the base row's write left the same state before. On a TTL table the marker repairs the item's TTL queue row. A missing index row stays missing until the item's next write, and nothing writes a missing stream record.
- A delete that fails before its first batch leaves the item stored with its index rows and its TTL queue row, and a retry deletes it. A delete that fails after it and before its REMOVE record leaves the item deleted with no REMOVE record, and nothing writes that record later. A delete that fails after the hold, or whose request is dropped after it, releases it. A hold whose answer was lost, a release that fails twice, or a process that stops while it holds an item, leaves the hold for up to 120 seconds, and a write of the item until then answers `TransactionConflictException`.

TransactWriteItems and PartiQL `ExecuteTransaction` still send each member's index rows in one batch, with its stream record in that batch or, when the two together pass the budget, in a second batch (#1764), and the GSI backfill of UpdateTable still sends a page of index rows in one batch (#1765). They still answer "Batch too large" for large items. Raising `batch_size_fail_threshold` in `cassandra.yaml` lets those paths commit larger items; it does not change the split paths.

**Who is affected.** Clients that store items larger than about 25 KB on Cassandra tables that combine a stream with an index or TTL, a GSI with an LSI, or a GSI with TTL, and operators who watch Cassandra's batch metrics: a request past the budget now sends several smaller batches in place of one. No catalog migration or configuration change is required.

### v1.3.0: A whitespace-only expression is a syntax error

**What changed** (#2103, fixes #1817). An expression member that holds only spaces, tabs, line feeds or carriage returns now answers `Invalid <Member>: Syntax error; token: "<EOF>", near: "<the whole input>"`, for example `near: " "` for an expression of one space. ExtendDB answered the parser's own text for a filter, key condition, condition or update expression. It served a `ProjectionExpression` of only spaces, tabs, line feeds or carriage returns and returned an empty item for each hit, and no item on TransactGetItems. PutItem, UpdateItem and DeleteItem carry the `1 validation error detected: ` prefix on the condition and update messages, as before.

**Who is affected.** Clients that send an expression of only spaces, tabs, line feeds or carriage returns and read the error text or expect the request to succeed (a `ProjectionExpression` of that kind on Query, Scan, GetItem, BatchGetItem, TransactGetItems and SearchVectors). Such a `ProjectionExpression` now answers ahead of other faults in the same request, such as unused `ExpressionAttributeNames`, a wrong key, or on Query a wrong `Select`, in the order ExtendDB already uses for any other projection syntax error. On Scan, an invalid `Select` still answers first (#1391). On SearchVectors the refusal comes before the authorization decision, as for an empty `ProjectionExpression` or another projection syntax error, so a caller without permission gets `ValidationException` where it got `AccessDeniedException`. On the other operations the request is still answered after the authorization decision, so that caller gets `AccessDeniedException` as before. A caller without permission still gets `ValidationException` for a Query with an invalid `Select`, because ExtendDB answers that request before the authorization decision. The text is now the syntax error of the whitespace member in place of the `Select` text or the parser's text. No catalog migration or configuration change is required.

### v1.3.0: `PutItem`, `UpdateItem` and `DeleteItem` list each member fault of a deep request

**What changed** (refs #1858). DynamoDB reads a `PutItem`, `UpdateItem` or `DeleteItem` in an older form when the members that the operation reads hold 128 JSON levels or more. These members are the `Item` of a `PutItem`, the `Key` of an `UpdateItem` or `DeleteItem`, the `Value` of each `AttributeUpdates` entry of an `UpdateItem`, the `Value` and `AttributeValueList` of each `Expected` entry, and `ExpressionAttributeValues`. ExtendDB now checks such a request in the same way. The request gets one `ValidationException` that lists each member fault, in the order that DynamoDB gives for the operation, as `2 validation errors detected: A; B`. An enum fault names its member and the full value set, for example `Value 'BOGUS' at 'returnValues' failed to satisfy constraint: Member must satisfy enum value set: [ALL_NEW, UPDATED_OLD, ALL_OLD, NONE, UPDATED_NEW]`. The `ComparisonOperator` of each `Expected` entry and the `Action` of each `AttributeUpdates` entry are in the list too, at paths such as `expected.<entry>.member.comparisonOperator`. They come in the iteration order of a Java `HashMap` of the entries, not in the order of the request. A missing or null `Item` or `Key` is a fault in that list. So is a `TableName` that is missing, null or empty, or longer than 1024 code points. When no member fails, a `TableName` longer than 1024 UTF-16 code units gets that length fault alone. Otherwise ExtendDB checks the length and the pattern of a table name that is not a table ARN. It makes this check before any other check of the request. It counts the length in UTF-16 code units. Before this change ExtendDB answered the first fault, or the faults of its first check. It used the texts that it gives for a request that is not as deep. Such a request with a value of the wrong JSON type, at any depth of an operation member, gets `SerializationException`, as on DynamoDB. So does a `B` text or `BS` member without its full `=` padding, such as `YQ` or `YQ=`. ExtendDB skips an unknown type descriptor such as `X` and finds such a value before or after it. An `X` alone keeps the member faults. A null payload of a type descriptor is not such a value, nor is a null value of an `M`, `Item`, `Key` or `ExpressionAttributeValues`. The same holds for a null item of an `L` or `AttributeValueList` and a null entry of `Expected` or `AttributeUpdates`. These nulls keep the member faults, as on DynamoDB. A value of the wrong JSON type after such a null still gets `SerializationException`. A table ARN of another account that passes the table name rules still gets `AccessDeniedException`. ExtendDB makes none of these checks for a table ARN of another account. So such an ARN with 600 U+1F600 after `table/` gets `Table name of ARN must have length less than or equal to 255`, where DynamoDB lists the member faults or gives the 1024 length fault alone (#2444).

**Who is affected.** Clients that send such a request with a member fault or a table name that fails the name rules. No catalog migration or configuration change is required.

### v1.3.0: an Expected map over the item size limit is refused

**What changed** (#1874). `PutItem`, `UpdateItem` and `DeleteItem` refuse an
`Expected` map larger than 409,600 bytes, as Amazon DynamoDB does. The map is
sized as an item is: the bytes of every attribute name, plus the size of every
`Value` and `AttributeValueList` member. The answer is `ValidationException`
with `Item size has exceeded the maximum allowed size`, and nothing is written.
The refusal follows the table lookup and the key checks and comes before the
condition is evaluated. A map of 409,600 bytes is evaluated. 1.2.0 set no limit
on the map. `ScanFilter` and `QueryFilter` keep no such limit.

**Who is affected.** Clients that send an `Expected` map of more than 409,600
bytes. A write that 1.2.0 applied, or answered with
`ConditionalCheckFailedException`, is now refused. A map of 100,000 entries
aborted the 1.2.0 server with a stack overflow. On a MongoDB table with no
stream and no GSI, 1.2.0 sent the condition of an `UpdateItem` or `DeleteItem`
to MongoDB as a filter. It did so only when MongoDB could evaluate each entry,
as it can `Exists: false` and a string value. MongoDB refused the filter of a
map of 100 such entries or more, and of some maps of 99, and 1.2.0 answered
HTTP 500. This release refuses such a map when it is over 409,600 bytes and
evaluates it otherwise. No catalog migration or configuration change is
required.

### v1.3.0: a Scan of a secondary index reports its units on the index under `ReturnConsumedCapacity` `INDEXES`

**What changed** (fixes #1878). A Scan with an `IndexName` and `ReturnConsumedCapacity` `INDEXES` now reports `Table.CapacityUnits` 0 and puts the units under `GlobalSecondaryIndexes.<name>` or `LocalSecondaryIndexes.<name>`. `CapacityUnits` repeats them. Before, ExtendDB put all the units under `Table` and sent no index member. A Query of an index already answered this way. An ExecuteStatement `SELECT` that reads a whole secondary index runs as such a Scan and gets the same arms. The table reads that it adds for an attribute that a local secondary index does not project stay on the `Table` arm. Amazon DynamoDB puts the units on these arms (measured in us-east-1 on 2026-12-17). A Scan with `TOTAL` and a Scan of the table keep their answers. The number of units does not change, and it differs from the number DynamoDB reports (#2038, #1706). An LSI Scan that names an attribute the index does not project reads the index alone. DynamoDB also reads the table for it and puts those units on `Table` (#1812). All backends behave alike.

**Who is affected.** Clients and billing tools that read `ConsumedCapacity.Table` from a Scan of an index with `INDEXES`. No catalog migration or configuration change is required.

### v1.3.0: CreateTable refuses an empty VectorIndexes list and counts vector indexes in the budget of projected attributes

**What changed** (fixes #1902). `CreateTable` refuses an empty `VectorIndexes` list with `ValidationException` and `One or more parameter values were invalid: List of VectorIndexes is empty`, where 1.2.0 created the table. The budget of 100 projected attributes across all indexes now counts each vector index that projects `INCLUDE` or `KEYS_ONLY`. Such an index adds the names of its `NonKeyAttributes`, its vector attribute and its `INLINE_FILTER` elements, each name once. A vector index that projects `ALL` adds nothing. `UpdateTable` counts them too, beside a GSI or vector index it creates. Over the budget, both operations answer `One or more parameter values were invalid: Number of projected attributes in all indexes exceeds limit of 100, number of projected attributes:<n>`, where 1.2.0 answered `... projected: <n>` or created the index. On a table with a global, local or vector index, an attribute definition that no key uses gets `One or more parameter values were invalid: Some AttributeDefinitions are not used. AttributeDefinitions: [<names>], keys used: [<names>]`. 1.2.0 answered `Number of attributes in KeySchema does not exactly match number of attributes defined in AttributeDefinitions: <table>`. `CreateTable` answers these checks, the stream rule, the vector index checks and the GSI count in the order of Amazon DynamoDB. Amazon DynamoDB gives these answers.

**Who is affected.** A client or a test that creates a table with an empty `VectorIndexes` list. A `CreateTable` over 100 projected attributes once its vector indexes count is refused too. So is an index `Create` that takes a table with vector indexes over 100. Code that reads the texts above, or the answer to a request with two faults, sees the new answers. 1.2.0 already refused an unused attribute definition, so only its text changes. A table that 1.2.0 created keeps working. Its backup in a backup store restores, because a restore leaves the vector indexes out of the count. Without a backup store, `CreateBackup` refuses a table with a vector index, before and after this change. No catalog migration or configuration change is required.

### v1.3.0: UpdateItem REMOVE paths name the item as it was before the update

**What changed** (fixes #1908). The REMOVE paths of an `UpdateExpression` now name places in the item as it was before the update. `REMOVE l[0], l[1]` on a list of two elements leaves an empty list, where ExtendDB before this change left the second element. `REMOVE l[0], l[2]` on `[a, b, c, d]` leaves `[b, d]`, where it left `[b, c]`. A REMOVE of the index that a SET past the end of the list appended to removes nothing. An ADD or DELETE through an element that existed before the update acts on that element even when a REMOVE of a lower index runs in the same request: `REMOVE l[0] ADD l[1].n :v` adds to the element that was at index 1, where the ADD or DELETE acted on the element after it, or, when there was none, the ADD was refused and the DELETE changed nothing. A REMOVE, ADD or DELETE through an element that only a SET of the same request appended, at any depth below that element, as in `SET l[3] = :m ADD l[1].n :v`, `SET l[5] = :m REMOVE l[1].n` or `SET l[5] = :m REMOVE l[1].a.b` on a list of one, is now refused with `ValidationException`, where the request succeeded and stored the appended element. (An ADD more than one level below the appended element was already refused.) The stored item changes the same way in TransactWriteItems and in a PartiQL UPDATE. `UPDATED_OLD` and `UPDATED_NEW` answer the touched elements of one list as one list in index order, where they answered only the element of the clause written last.

**Who is affected.** A client that removes several elements of one list in one update, or combines such a removal with SET, ADD or DELETE on the same list, gets a different stored item and different return values after the upgrade. A client that appends with SET and removes, adds or deletes through the appended element in the same request gets `ValidationException`. No catalog migration or configuration change is required.

### v1.3.0: a transaction sent again under its ClientRequestToken in another form replays

**What changed** (fixes #1916). TransactWriteItems and ExecuteTransaction compare a request sent again under a `ClientRequestToken` with the first request by what it writes. A retry that writes the same members in another form replays the first request, as DynamoDB does (measured 2026-12-17). Such a retry can have:

- a number spelt `1.0` or `1e0` in place of `1`, or a binary value without its `=` padding
- set members or update actions in another order
- other spacing, keyword case or placeholders in an expression
- the last terms of an `AND` or `OR` chain in parentheses, as in `a AND (b AND c)` for `a AND b AND c`, or parentheses around one term or around the whole condition
- `ReturnValuesOnConditionCheckFailure` `NONE` in place of no setting
- `ExpressionAttributeNames` or `ExpressionAttributeValues` on a member with no expression. Beside an expression, DynamoDB and ExtendDB refuse a name or a value that the expression does not use.

An ExecuteTransaction statement compares as DynamoDB reads it. The `WHERE` counts without its key equality and as written, with each `AND` and `OR` chain nested from the left, and `NOT` and a comparison with `TRUE` or `FALSE` as written. An `UPDATE` counts as `attribute_exists` of the partition key `AND` that, and a `DELETE` or an `EXISTS` as that alone. So these retries replay:

- `INSERT INTO t VALUE {'pk': 'k', 'a': 1}`, sent again as a `Put` of the item with `attribute_not_exists(pk)`
- `UPDATE t SET c = 'z' WHERE pk = 'k' AND a = 'x' AND b = 'y' AND n = 5`, sent again as an `Update` with `attribute_exists(pk) AND ((a = :v AND b = :w) AND n = :o)`
- `UPDATE ... WHERE pk = 'k' AND a IS NOT MISSING`, sent again as an `Update` with `attribute_exists(pk) AND NOT attribute_not_exists(a)`
- `DELETE FROM t WHERE pk = 'k' AND a = 'x'`, sent again as a `Delete` with `a = :v`

Before this change, each of these retries answered `IdempotentParameterMismatchException`. Other retries still answer `IdempotentParameterMismatchException`, as on DynamoDB. Examples are a retry with another value, and a retry with the terms of a condition in another order. Another example is a retry with the first terms of a chain in parentheses, as in `(a AND b) AND c`. A statement with `(a = 'x') = TRUE` sent again as a member with `a = :v` gets it too.

Some ExecuteTransaction retries replayed before this change and now answer `IdempotentParameterMismatchException`, as on DynamoDB. Examples are a retry with the `WHERE` of a statement grouped another way, as in `a = 'x' AND (b = 'y' AND n = 5)` for `a = 'x' AND b = 'y' AND n = 5`, and a retry with `NOT zz IS NOT MISSING` written as `zz IS MISSING` (#2410). Another example is a retry with `(a = 'x') = TRUE` written as `a = 'x'`.

**Who is affected.** A client or a test that expects `IdempotentParameterMismatchException` or a replay for one of these retries. During an upgrade, a token that the other version stored can answer `IdempotentParameterMismatchException` to an identical retry while the backend keeps the token. On MongoDB the same holds during a downgrade. This applies to a request with any of these:

- a `ConditionExpression` or an `UpdateExpression`
- an `ExpressionAttributeNames` or `ExpressionAttributeValues` map
- a number spelt other than as stored, or a `B` or `BS` value without its `=` padding
- a set out of order, or `ReturnValuesOnConditionCheckFailure` `NONE`

So it applies to every ExecuteTransaction write with an `INSERT`, `UPDATE` or `EXISTS` statement, or with a `DELETE` that has a condition beyond its key. PostgreSQL, SQLite and MongoDB keep a token for 10 minutes, and Cassandra keeps it with no expiry (#936). No catalog migration or configuration change is required.

### v1.3.0: ExtendDB refuses a PartiQL BETWEEN with refused bounds before the table lookup

**What changed** (#2332, refs #1920, fixes #2224). ExtendDB checks the bounds of each `BETWEEN` in the `WHERE` condition of a PartiQL statement before it looks up the table. It makes this check with the other checks of the statement. It refuses a `BETWEEN` whose two bounds are values of two types, or whose lower bound is above its upper bound, with the text DynamoDB gives. ExecuteStatement, BatchExecuteStatement and ExecuteTransaction make the check.

Three answers change. On a table whose sort key `sk` is a number, `SELECT * FROM "t" WHERE pk = 'a' AND sk BETWEEN 9 AND 1` answered HTTP 200 with no items before this change, and now gets `ValidationException` with `The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound operand: AttributeValue: {N:9}, upper bound operand: AttributeValue: {N:1}`. A refused `BETWEEN` on a table that does not exist gets the bounds refusal instead of `ResourceNotFoundException`. A statement with more than one fault can get another one of its refusals. For example, `score BETWEEN 9 AND 1 AND a = a` now gets the bounds refusal. Before this change, ExtendDB named the repeated operand `a`.

**Who is affected.** A client or a test that expects one of the earlier answers:

- HTTP 200 for a `BETWEEN` on a sort key whose bounds are out of order.
- `ResourceNotFoundException` for a refused `BETWEEN` on a table that does not exist.
- The earlier refusal of a statement with more than one fault.

No catalog migration or configuration change is required.

### v1.3.0: a batch over its total count gets the fault of the request body first

**What changed** (fixes #1924). ExtendDB answers a batch over its total count
as Amazon DynamoDB does. Such a batch is a `BatchGetItem` of more than 100
keys or a `BatchWriteItem` of more than 25 write requests, in all its tables.
Each of its tables is under its own limit. ExtendDB checks the request body
first.
It answers `Too many items requested for the <operation> call` only when the
body has none of these faults:

- a value of another JSON type
- an unknown `ReturnConsumedCapacity` or `ReturnItemCollectionMetrics`
- a `ProjectionExpression` that does not parse, or that names a `#name` that
  is not defined
- an `ExpressionAttributeNames` entry that the expression does not use, or
  that comes with no expression
- expression and non-expression parameters in one request
- a `BatchGetItem` key listed twice in one table
- a `BatchGetItem` key value with two type descriptors
- a number that cannot be read
- an empty set
- an attribute name over the size limit
- a `B` value that Amazon DynamoDB does not read, such as `!`, `YR==` or
  `!!!!`

Amazon DynamoDB finds three faults while it counts the keys or write requests,
in a table order of its own. They are a number that cannot be read, an empty
set and a `BatchWriteItem` value with two type descriptors. It answers the
count for such a fault past the limit in that order, and the fault's text
otherwise (#2406). ExtendDB answers a number and an empty set with their own
text wherever they sit in that order. ExtendDB reads some `B` values that the
standard base64 decoder refuses, such as `Y,Q=` or `_w==`, as Amazon DynamoDB
does (#1307). In a body with such a value, a number anywhere and an empty set
after the value get their own text. 1.2.0 answered the count to both.
ExtendDB gives the count to two type descriptors in a `BatchWriteItem`, as
1.2.0 did.

The count still comes ahead of a table that does not exist and a key that
does not match the schema. It also comes ahead of a `BatchWriteItem` key listed
twice. A `B` value that Amazon DynamoDB reads and the standard base64 decoder
refuses, such as `_w==` or `Y=Q=`, gets the count when it is the only fault.
Amazon DynamoDB reads such a value when it ends in `=` and holds only bytes
from `(` to DEL. The value must also decode once each byte outside the base64
alphabet in its last group of four reads as `/`. A `B` value that leaves out
its `=` padding, such as `YQ`, also gets the count when it is the only fault.

Some faults make ExtendDB read the values of the body again, in request
order. It answers the first fault of that second read, as Amazon DynamoDB
does. These faults are a `B` value that ExtendDB refuses, a value of another
JSON type and an unknown type descriptor. They are also two type descriptors,
a value with no type descriptor and an `SS` member that is null. In the second
read, a `B` value such as `YQ` gets `Base64 encoded length is expected a
multiple of 4 bytes but found: 2`. A `B` value that Amazon DynamoDB reads
passes, and any other refused `B` value gets its own text. A value of another
JSON type gets its type fault. So `Y,Q=` and then `YQ` get the length text,
and `_w==` and then `{"S": 1}` get the type fault. After `YQ`, an unknown enum
value, an empty set, a `NULL` of false and a set member listed twice keep their
own text. The server gives these answers before authorization, where it gave
the count. 1.2.0 answered the count first.

A dev-mode build of 1.2.0 answered the faults that its request deserializer
and its `B` padding check find ahead of the count. So a dev-mode client that
sent `YQ` over the total with no other fault got the base64 length text, and
it now gets the count.

**Who is affected.** Clients that send a batch over its total count with
another fault in the body. They get the other fault instead of the count.
Dev-mode clients that send a `B` value such as `YQ` over the total get the
count instead of the base64 length text. No catalog migration or
configuration change is required.

### v1.3.0: A shard iterator is the stream ARN, `1` and a checked third segment, joined by `|`

**What changed** (#1936). `GetShardIterator` and the `NextShardIterator` of `GetRecords` give a shard iterator in the form that DynamoDB gives: the stream ARN, `1`, and a third segment, joined by `|`. The third segment holds the shard, the position and the creation time with a checksum. `GetRecords` answers an edited iterator with `ValidationException` `Invalid ShardIterator`, as DynamoDB does (measured 2026-12-16). An earlier release gave one base64 string. `GetRecords` now answers such an iterator with `ExpiredIteratorException` `Shard iterator has expired`, the answer that DynamoDB gives to an iterator older than 15 minutes. A stream consumer then calls `GetShardIterator` again.

**Who is affected.** A stream consumer that holds an iterator across the upgrade gets `ExpiredIteratorException`. Renew it with `GetShardIterator`, `AFTER_SEQUENCE_NUMBER` and the sequence number of the last record that the consumer read. From that iterator, the consumer loses no record and reads none twice. After a rollback, `GetRecords` answers an iterator of this release with `ValidationException` `Invalid ShardIterator`. On MongoDB, a server of the earlier release gives this answer during a rolling upgrade too. Restart each consumer that gets this error with `GetShardIterator`, at the position that [the v1.3.0 entry on sequence numbers](#v130-describestream-reports-a-stream-shards-start-as-100010000000000000000-below-its-records) gives for the backend. A client that decoded an iterator to read the shard or the position must now decode the third segment only. That segment is base64 of fields joined by `|`, the shard first and the position third, followed by a 4-byte checksum. No catalog migration or configuration change is required, and the stored data does not change.

### v1.3.0: SearchVectors returns the numbers of a projected vector in DynamoDB's text

**What changed** (fixes #1937). A SearchVectors whose `ProjectionExpression` names the vector attribute returns each component as the shortest decimal that reads back as the stored 32-bit float. DynamoDB returns the same text (measured 2026-12-16). The text is plain with at least one fraction digit when the decimal exponent of those digits is between -6 and 12, for example `1.0`, `16777216.0` and `0.000001`. Otherwise it is scientific, with no `+` and no `.0`, for example `9.9e-7`, `1e13` and `3.4028235e38`. When two shortest decimals are equally near the stored value, the last digit is even: `2097152.25` reads back as `2097152.2`. A negative zero, which a component such as `-1e-46` narrows to, reads back as `-0.0`. Earlier releases returned an integral component with no fraction digit (`1`, `16777216`), returned every component in plain notation (`0.00000099`, `10000000000000`, `340282350000000000000000000000000000000`), and returned a negative zero as `0`.

**Who is affected.** A client that compares the text of a projected vector's numbers. Each new text reads back as the 32-bit float that the index stores. GetItem, Query and Scan return the item's numbers as before. No catalog migration or configuration change is required.

### v1.3.0: `UpdateTable` refuses three vector index changes that DynamoDB refuses

**What changed** (fixes #1938). `UpdateTable` now refuses a `VectorIndexUpdates` element that carries neither `Create` nor `Delete`, with `ValidationException` and the text `One or more parameter values were invalid: One of VectorIndexUpdate.Create or VectorIndexUpdate.Delete must not be null`. Before this change ExtendDB ignored the element and answered the table description. A vector index `Create` whose `Projection` fails the rule that `CreateTable` applies, for example `KEYS_ONLY` with `NonKeyAttributes`, now gets the `ValidationException` that `CreateTable` gives, where ExtendDB created the index. A global secondary index `Create` or `Delete` beside a vector index `Create` or `Delete` now gets `LimitExceededException` with `Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table`, where ExtendDB applied both actions.

ExtendDB checks these rules in DynamoDB's order. A switch to `PROVISIONED` beside a vector index `Create` or `Delete` gets `One or more parameter values were invalid: Tables with vector indexes must be in PAY_PER_REQUEST mode` before the table lookup, also on a table that does not exist. Then come the element rule, the attribute definition rules and the projection rule, element by element, before the stream rules. So an undefined `SearchSchema` attribute beside a billing mode fault or a global secondary index fault now gets that fault's text. A vector index `Create` or `Delete` beside a stream enable, or beside a stream disable on a table with a stream, now gets `One or more parameter values were invalid: You cannot create or delete index while changing stream status`. Before this change ExtendDB applied a `Create`, or the `Delete` of an existing index, together with the stream change. On a table without a stream, a stream disable beside a vector index `Create` still gets `Table has no stream to disable: TableName: <name>`, where DynamoDB answers the stream change text (#2384). The one online index limit comes after the stream rules and the table lookup. So two index actions on a table that does not exist get `ResourceNotFoundException` with ExtendDB's text `Requested resource not found`. For two vector index actions this is new: ExtendDB answered `LimitExceededException`. The limit does not count a request with a table `ProvisionedThroughput`. On a `PAY_PER_REQUEST` table such a request gets the text of the billing mode rules. On a `PROVISIONED` table a vector `Delete` gets `ResourceNotFoundException`, and a vector `Create` gets `Vector indexes are only supported for PAY_PER_REQUEST tables`.

**Who is affected.** Clients that send such an `UpdateTable` request. No catalog migration or configuration change is required.

### v1.3.0: SearchVectors computes each score in single precision

**What changed** (fixes #1952). `SearchVectors` computed each `Score` in double precision from the stored 32-bit components. It now computes the score in 32-bit arithmetic, as Amazon DynamoDB does, and returns the 32-bit result. Most scores change in their last digits: for example, a cosine distance of `0.3999999904632572` is now `0.3999999761581421`. A Euclidean distance or dot product past the 32-bit range is now `3.4028234663852886e38` with its sign, as the service answers. A dot product whose 32-bit terms reach both infinities is now `-3.4028234663852886e38`. The PostgreSQL backend returned `1e308` above the range and `null` for a dot product below it. The SQLite backend returned the double-precision value. A cosine whose 32-bit squared norm is zero is now `1`, `0` or `2`, as the service answers. At 1 dimension a cosine is now `0` or `2`. Below 4 dimensions, a cosine whose 32-bit squared norm overflows next to a normal one is now `1`. On PostgreSQL, a cosine at 4 or more dimensions whose norms overflow changes from `1` to the true distance, for example `0` for `[1, 0, 0, 0]` against `[3e19, 0, 0, 0]`.

On PostgreSQL, the score of each hit now comes from the stored vector and not from pgvector. A search reads the rows by a bound around pgvector's value and scores the rows that the bound cannot rule out. It keeps the best `TopK`, as on SQLite. So an answer no longer leaves out a row that scores better than a hit it returns.

**Who is affected.** A client that compares `Score` values with values that an earlier release returned, or that stores them. Two hits whose scores differ by less than one unit in the last place of a 32-bit float can change order. On one host, with release builds, 128 dimensions and `TopK` 10, the median of 20 COSINE searches on PostgreSQL with 100,000 items was as follows. The host load was 24 to 33. A search took 70 to 100 milliseconds, against 52 to 87 before the change. A query scaled by 1e19 took 68 to 116 against 52 to 95. With a condition that 5 items match, it took 528 to 777 against 834 to 943 milliseconds. With 30,000 vectors of zeros among 50,000 items, it took 51 to 88 against 60 to 71 milliseconds. In medians of 12 searches at a host load of 9 to 13, a EUCLIDEAN search took 53 to 56 milliseconds against 48 to 66. A DOT_PRODUCT search took 54 against 47 to 49. In the same runs, a COSINE search of the 30,000 vectors of zeros took 44 to 53 milliseconds against 38 to 40. With 100,000 items of 3 dimensions, a COSINE search took 63 to 65 against 59. On SQLite with 10,000 items of 1,024 dimensions a COSINE search took 120 to 147 against 114 to 210 milliseconds. On a second host, 16 clients searched 100,000 COSINE rows on PostgreSQL. They got 45.1 and 53.0 searches per second, against 61.0 and 65.5 before the change.

On PostgreSQL, some searches score every row of the partition. These are a EUCLIDEAN query whose norm is above about `4.6e18`, and a DOT_PRODUCT query above about `7.6e22`. They are also a COSINE query whose 32-bit squared norm is zero or, below 4 dimensions, overflows. Medians of 12 searches with 100,000 items at a host load of 9 to 13, against the times before the change, were as follows. The test query scaled by 1e19 took 300 to 301 milliseconds under EUCLIDEAN, against 47 to 49. Scaled by 1e23 under DOT_PRODUCT it took 215 to 217, against 46 to 53. Scaled by 1e-30 under COSINE it took 304 to 307, against 50 to 51. A COSINE overflow at 3 dimensions took 212 to 216, against 60 to 77. Where every row ties, as in the measured EUCLIDEAN and COSINE searches, the search reads every row twice. The bound also cannot rule out a row tied with the `TopK`-th score. So 21,800 copies of one vector among 23,415 rows took 122 to 133 milliseconds under COSINE and 122 to 128 under EUCLIDEAN. Before the change both took 27 to 28. Under DOT_PRODUCT, where the copies do not tie with the 10th hit, they took 30 to 34 against 24 to 27. With a condition that 100 of those rows match, each function took 147 to 156 against 109 to 128. Under EUCLIDEAN the vectors of zeros of a partition tie for an ordinary query. With 30,000 of them among 50,000 items, single searches took 270 to 333 milliseconds against 45 to 63. Those searches ran with and without a condition that 100 rows match. A DOT_PRODUCT query whose scores differ by less than about `1.7e-21` at 128 dimensions gets a bound that rules out no row. On that partition, single searches with the query scaled by 1e-30 took 325 to 367 milliseconds against 42 to 119, with and without the condition. A EUCLIDEAN query far from the data also gets a bound that rules out no row, because the bound grows with the distance. On a second host with 100,000 items, a query scaled by 1e3 took 91 to 93 milliseconds. Scaled by 1e4 it took 359 to 367, and by 1e16 436 to 465. Each took 18 to 23 before the change. A row whose stored norm is above about `1.1e15`, or for cosine below about `8.9e-16` and not all zeros, is always scored. No catalog migration or configuration change is required.

### v1.3.0: UpdateTable lists a deleted GSI at DELETING in its answer

**What changed** (refs #1962). An `UpdateTable` that deletes a global secondary index now answers with the index in `GlobalSecondaryIndexes` at `IndexStatus` `DELETING`, in the place the table listed it. The entry has only `IndexArn`, `IndexName`, `IndexSizeBytes`, `IndexStatus`, `ItemCount` and `ProvisionedThroughput`. Its `ProvisionedThroughput` has the index's `ReadCapacityUnits` and `WriteCapacityUnits`, with `NumberOfDecreasesToday` 0. DynamoDB answers the same way (measured 2026-12-18). Earlier releases left the index out of the answer, and left out `GlobalSecondaryIndexes` when the index was the table's only one. `DescribeTable` does not change: it no longer lists the index right after the request, where DynamoDB lists it `DELETING` until the index is gone.

**Who is affected.** A client that reads the `UpdateTable` answer of an index delete, for example to check that the index is gone. A client that expects every listed index to carry `KeySchema` and `Projection`. No catalog migration and no configuration change is required.

### v1.3.0: a write of an item outside a vector index's search schema reports no `VectorIndexes` charge

**What changed** (fixes #1980). The change covers PutItem, UpdateItem, DeleteItem, and ExecuteStatement with an `INSERT`, `UPDATE` or `DELETE` statement. Under `ReturnConsumedCapacity` `INDEXES`, they now report `VectorWriteRequestBytes` for a vector index only when the item is in the index before or after the write. An item is in the index when it has the vector attribute and, if the index's `SearchSchema` has a HASH element, the HASH attribute. Before, ExtendDB also charged a write of an item that has the vector attribute and lacks the HASH attribute before and after the write. It charged at least 1,024 bytes when the write changed an attribute that the index projects. An overwrite with an identical item was not charged. The answer now has no `VectorIndexes` member, as Amazon DynamoDB answers for items written while the index exists (measured in us-east-1 on 2026-12-16 and 2026-12-17). ExtendDB checks that the attributes are present, not their values. An item stored before the index existed can have a malformed vector, or a HASH value of another type or an empty one. ExtendDB still charges a write to such an item, where DynamoDB reports no `VectorIndexes` (#2373). A write that removes the HASH attribute from an item in the index is now charged the size of the old item. Before, ExtendDB charged the size of the new item. A write that adds the HASH attribute is charged the size of the new item, as before. An `INLINE_FILTER` attribute is not needed for an item to be in the index. PostgreSQL and SQLite behave alike. MongoDB and Cassandra have no vector indexes.

**Who is affected.** Clients and billing tools that read `VectorIndexes` from `ConsumedCapacity` on a table whose vector index has a `SearchSchema` HASH element. No catalog migration or configuration change is required.

### v1.3.0: an item lists the members of a number set in numeric order

**What changed** (fixes #1981). GetItem, Query, Scan, BatchGetItem, TransactGetItems and SearchVectors list the members of a number set (`NS`) in numeric order in the items they return. DynamoDB does the same (measured 2026-12-15 and 2026-12-16). The `Attributes` of PutItem, UpdateItem and DeleteItem, and the item of a failed condition of these writes and of TransactWriteItems, use the same order. For example, a set written as `["10", "9", "-1", "1e2"]` comes back as `["-1", "9", "10", "100"]`. Items that an earlier release stored come back in this order too. In 1.2.0, the members came back in the byte order of their texts, so `-0.5` came before `-1` and `100` came before `9`. PartiQL answers and stream records keep that order.

**Who is affected.** A client or a test that reads the members of a number set from these operations in the order that 1.2.0 returned. A client that reads them as a set sees no change. No catalog migration or configuration change is required.

### v1.3.0: A vector index that UpdateTable adds reports Backfilling false first

**What changed** (fixes #1983 and #2375). On PostgreSQL and SQLite, a vector index that `UpdateTable` adds now has the two `CREATING` phases DynamoDB reports (measured 2026-12-16).

- First, `DescribeTable` reports it with `Backfilling` false for `control_plane_delay_seconds` (default 0.25), like the `UpdateTable` answer. Earlier versions reported `Backfilling` true from the first `DescribeTable` on SQLite, and after about 40 to 70 ms on PostgreSQL (local measurements). `SearchVectors`, `Query` and `Scan` with this index name answer `ValidationException` "The table does not have the specified index: <name>" (measured 2026-08-20 for `Query` and `Scan`). Those two previously answered so only until the build task started. A `PutItem`, `UpdateItem` or `DeleteItem` with `ReturnConsumedCapacity` `INDEXES` has no `VectorIndexes` member for it (measured 2026-12-16 and 2026-12-17), where earlier versions charged it.
- Then it reports `Backfilling` true until `ACTIVE`, for at least 1 s, no longer counted from the `UpdateTable`. `SearchVectors` now answers `ValidationException` "Cannot search backfilling vector index: <name>" here, where earlier versions kept the first answer. DynamoDB reported `Backfilling` false again for about 1 to 2 s before `ACTIVE` on 5 of 14 tables polled to the end (measured 2026-12-17). ExtendDB does not.

`vector_allocation_phase_delay_ms` now lengthens the first phase only when it is longer than `control_plane_delay_seconds`.

**Who is affected.** A client that reads `Backfilling` or the `VectorIndexes` member of `ConsumedCapacity`. A client that matches the message of a refused search, query or scan on an index that is not `ACTIVE`. A client that deletes an index right after adding it: for `control_plane_delay_seconds`, `UpdateTable` refuses that `Delete` with a `ResourceInUseException` saying "Index creation is in resource allocation phase". Earlier versions on SQLite accepted a `Delete` sent 0.01 s after the add. With a `control_plane_delay_seconds` of 0, the `UpdateTable` answer still reports `Backfilling` false. SQLite then reports `Backfilling` true from the first `DescribeTable`, as before. PostgreSQL reports false until its build task starts, under 80 ms after the request locally, and refuses a `Delete` meanwhile. A client reading a global secondary index right after a first-phase write. That write reaches it once the vector index is `ACTIVE`: 4.0 s later at a `control_plane_delay_seconds` of 3, measured locally. No catalog migration or configuration change is required.

### v1.3.0: BatchWriteItem, TransactWriteItems and ExecuteTransaction report the `VectorIndexes` charge of their writes

**What changed** (fixes #2007). Under `ReturnConsumedCapacity` `INDEXES`, the `ConsumedCapacity` entry of a BatchWriteItem, TransactWriteItems or ExecuteTransaction now has a `VectorIndexes` member when the request writes to a vector index. Each written item costs the `VectorWriteRequestBytes` that a PutItem, UpdateItem or DeleteItem of that item costs. The entry of each table gives the sum for each of its vector indexes. A ConditionCheck adds nothing. While a vector index that `UpdateTable` adds reports `Backfilling` false, a write charges that index nothing, as a PutItem does. Before, these entries had no `VectorIndexes` member. A BatchExecuteStatement entry still has none. Amazon DynamoDB answers the same way (measured in us-east-1 on 2026-12-17). PostgreSQL and SQLite behave alike. MongoDB and Cassandra have no vector indexes.

**Who is affected.** Clients and billing tools that read `VectorIndexes` from the `ConsumedCapacity` of a BatchWriteItem, TransactWriteItems or ExecuteTransaction on a table with a vector index. No catalog migration or configuration change is required.

### v1.3.0: UpdateTable keeps the highest warm throughput of a provisioned table after a capacity change

**What changed** (#2010). An UpdateTable that sets `ProvisionedThroughput` now stores the table's `WarmThroughput`. Each side is the highest of four values: the stored value, the value the table reports, its units before the change and the new units. DynamoDB keeps the value the same way (measured 2026-12-16). Earlier releases reported the units of a table that never set `WarmThroughput`, so a decrease lowered the value. A switch from `PAY_PER_REQUEST` to `PROVISIONED` keeps 12000 read and 4000 write units, where earlier releases reported the new units. For `control_plane_delay_seconds` after the change, the UpdateTable answer and DescribeTable report the values from before it with `Status: ACTIVE`. UpdateTable checks a `WarmThroughput` request against those values. A capacity change sent while a `WarmThroughput` change reads `UPDATING` leaves that window unchanged.

**Who is affected.** No catalog migration and no configuration change is required. The value goes into the stored `warm_throughput` record that a `WarmThroughput` request already writes. ExtendDB keeps no history of the units. The first capacity change after the upgrade starts from what the table reports and its units at that time. A table created at 5/7 with `WarmThroughput` 30/35 and raised to 40/10 before the upgrade reads 40/35 after a decrease to 4/6. A table lowered from 5/7 to 4/6 before the upgrade reads 4/6 after later decreases, where DynamoDB reads 5/7.

On MongoDB, a rollback to an earlier release keeps the stored values, and that release does not raise them when the units go up. The table then reports a warm throughput below its units. For example, a table created at 5/7 and lowered to 4/6 stores 5/7. After the rollback, a raise to 25/30 reports `WarmThroughput` 5/7 with units 25/30. An UpdateTable with `WarmThroughput` 25/30 raises the stored value to the units, and so does the first capacity change after the next upgrade. An earlier release reports the window of a capacity change, at most `control_plane_delay_seconds` long, with `Status: UPDATING`.

### v1.3.0: UpdateTable refuses a TableClass after two class changes of a table in 30 days (catalog migration 15, breaking on PostgreSQL, SQLite and Cassandra)

**What changed** (fixes #2013). ExtendDB records the time of each change of a table's `TableClass`. After two changes in 30 days, UpdateTable refuses a `TableClass` that names `STANDARD` or `STANDARD_INFREQUENT_ACCESS` with no other member, the class in force included, with `LimitExceededException` and `Subscriber limit exceeded: Updates to TableClass are limited to 2 times in 30 day(s).`. The table keeps its class. A `TableClass` sent while a class change applies gets `ResourceInUseException` and `Attempt to change a resource which is still in use: Can't update table class when a table class update is in progress. Table: <name> TableClassUpdateInProgress: <class>`, where `<class>` is the class being applied, and the limit comes after this check. A `TableClass` equal to the class in force is not counted, and the class that CreateTable sets is not counted. Amazon DynamoDB gives these answers. ExtendDB stops counting a change 30 days after it, and a class change applies for `control_plane_delay_seconds`. Amazon DynamoDB refuses a class outside its set and a `TableClass` beside another member. ExtendDB serves them as 1.2.0 did and does not count them. Amazon DynamoDB also refuses a `TableClass` sent while a billing mode change applies. ExtendDB counts it and limits it as any other. 1.2.0 served each `TableClass` change. ExtendDB counts only the changes made after the upgrade.

**Who is affected.** A client or a test that changes the class of one table more than two times in 30 days. Also a client or a test that sends a `TableClass` while a class change of the table applies. Catalog migration 15, `table_class_updates`, adds a nullable `table_class_updates` column to the `tables` catalog on SQLite, PostgreSQL and Cassandra, and the ledger records it as not applicable on MongoDB. Stop the servers, run `extenddb migrate --yes` with the new binary, then start the new servers. The migration is breaking on SQLite, PostgreSQL and Cassandra, where a server of an earlier release refuses the migrated catalog. On MongoDB, where it counts as additive, a 1.2.0 server serves the migrated catalog and logs a warning that names the migration. So a rollback there runs the 1.2.0 binary on the same catalog. That server applies each `TableClass` change and does not record it. After the next upgrade, ExtendDB does not count the changes that the 1.2.0 server made. No configuration change is required.

### v1.3.0: BatchWriteItem lists each item collection once in ItemCollectionMetrics

**What changed** (fixes #2025). With `ReturnItemCollectionMetrics` `SIZE`, BatchWriteItem lists each item collection that the batch writes once in the table's `ItemCollectionMetrics` list, however many Puts and Deletes of the batch reach it. DynamoDB does the same (measured 2026-12-17). Earlier releases added one entry for each write, so a batch with two writes into one item collection listed that collection twice. Each entry keeps `SizeEstimateRangeGB` `[0.0, 1.0]`.

**Who is affected.** A client or a test that counts the entries of `ItemCollectionMetrics`, or that expects one entry for each write of a BatchWriteItem. No catalog migration or configuration change is required.

### v1.3.0: A `TransactWriteItems` replay with `ReturnItemCollectionMetrics` `SIZE` lists the item collections

**What changed** (#2026). A `TransactWriteItems` request sent again with the same `ClientRequestToken` and the same parameters is not applied a second time. With `ReturnItemCollectionMetrics` `SIZE`, the answer to that replay now has `ItemCollectionMetrics`, as on DynamoDB. It lists the item collections of the replay's write members. An earlier release answered the replay without the member. A request can have no member that writes to a table with a local secondary index. Its replay answers without the member, as before and as on DynamoDB.

A table of the request can be deleted and created again under its name between the first send and the replay. The replay leaves out each table created after the first send. DynamoDB does the same when the table had no local secondary index at the first send. When the table had one and the new table has none, DynamoDB lists its item collections and the replay does not (#2405). A new table with a local secondary index again was not measured. On Cassandra, a token does not expire (#1759). A replay there more than about 10 minutes after the first send answers the listed item collections and writes nothing. DynamoDB applies the write again.

**Who is affected.** A client that reads `ItemCollectionMetrics` from the answer to a retried `TransactWriteItems`. No catalog migration or configuration change is required.

### v1.3.0: `DescribeStream` reports a stream shard's start as 100010000000000000000, below its records

**What changed** (#2029). `DescribeStream` reports the `StartingSequenceNumber` `100010000000000000000` (10^20 + 10^16) for a shard whose stored start is zero, where an earlier release reported zero. On PostgreSQL, SQLite and MongoDB that is every shard. On Cassandra it is each shard of a table created with its stream. On Cassandra, `UpdateTable` starts a stream's shards one above the server's clock, in 23 digits, as before. On PostgreSQL, SQLite and MongoDB, `GetRecords` and `DescribeStream` report a record's number as 10^21 plus the stored number, in 22 digits, for example `1000000000000000000042`. The records that an earlier release stored get the same form. On Cassandra a record's number is its clock value, as before. `GetShardIterator` with `AT_SEQUENCE_NUMBER` or `AFTER_SEQUENCE_NUMBER` reads a number from 10^19 up to 10^21 from the shard's first record. The start minus 1, `100009999999999999999`, is in that range, so it reads from the first record, as it does on DynamoDB. It has 21 digits, the shortest `SequenceNumber` that `GetShardIterator` accepts. A number below 10^19 is one that an earlier release reported, and an iterator at it reads the same records as before the upgrade.

**Who is affected.** A client that expects a shard to start at zero, or that compares a record's number with a number that an earlier release reported. The stored numbers do not change. On MongoDB a rollback restores no backup, so the earlier release reads and writes the streams as before and reports the stored numbers. There, an iterator at a number that this release reported reads no record of an open shard on the earlier release. On a closed shard, `AT_SEQUENCE_NUMBER` with such a number reads only the shard's last record, and `AFTER_SEQUENCE_NUMBER` reads none. A server of the earlier release gives the same answers during a rolling upgrade on MongoDB. A consumer there calls `GetShardIterator` with `AFTER_SEQUENCE_NUMBER` and the last number that this release reported to it, minus 10^21 and zero-padded to 21 digits. From that iterator, the consumer loses no record and reads none twice. On PostgreSQL and SQLite a rollback restores the backups taken before the upgrade, which hold the stream counters. The earlier release then gives new records the stored numbers of records that the restore removed. A consumer there drops the iterators and numbers that it got from this release, and starts from `TRIM_HORIZON` or `LATEST`. On Cassandra a record's number comes from the server's clock in both releases, so the snapshots hold no counter. A consumer there uses `AFTER_SEQUENCE_NUMBER` with the sequence number of the last record that it processed. No catalog migration or configuration change is required.

### v1.3.0: `UpdateTable` answers an index `Create` of a taken name with DynamoDB's text

**What changed** (fixes #2113). An `UpdateTable` whose global secondary index or vector index `Create` names an index that the table already has now gets `ValidationException` with the message `Attempting to create an index which already exists`, as Amazon DynamoDB answers. Before this change the message was `One or more parameter values were invalid: Index already exists: <name>`. The new message names no index. It is the same whichever ACTIVE index of the table holds the name: a global secondary index, a local secondary index or a vector index. When an index that is still CREATING holds the name, ExtendDB answers this `ValidationException` too, where DynamoDB answers `ResourceInUseException` (#2378). The error type and the HTTP status stay as they were, and the table does not change.

**Who is affected.** A client or a test that matches the old message. No catalog migration or configuration change is required.

### v1.3.0: An `ExecuteTransaction` member's refusal names its position

**What changed** (fixes #2122 and #2001, measured 2026-12-18). In `ExecuteTransaction`, a refusal of a write member's SET values, WHERE condition or update expression starts with `Validation failed in TransactStatements[<i>]: `, where `<i>` is the member's position. It has no `Invalid ConditionExpression: ` or `Invalid UpdateExpression: ` label. DynamoDB answers the same. Before this change, ExtendDB gave these refusals the label of its `TransactWriteItems` step, or no prefix. These refusals change:

- An arithmetic operand that is not a number, for example `SET n = n + [1]`. The text was `Incorrect operand type for operator or function; operator or function: +, operand type: L` and is now `Validation failed in TransactStatements[0]: Incorrect operand type for operator or function; operator or function: +, operand type: L`.
- A `set_add` or `set_delete` parameter that is not a set.
- A `list_append` operand that is not a list, for example `list_append(l, 1)`. The text started with `Invalid UpdateExpression: `.
- A number as the first operand of `begins_with` in the WHERE of an `UPDATE`, for example `begins_with(1, s)`. The text started with `Invalid ConditionExpression: `.
- A condition function as an operand of `<` in the WHERE of an `UPDATE`, a `DELETE` or an `EXISTS` member, for example `b < attribute_exists(a)`. The text started with `Invalid ConditionExpression: `.

The order changes too. A refusal of a member's condition or update expression now comes ahead of the refusal of a later member's arithmetic operand. For example, `b < attribute_exists(a)` in one member comes ahead of `SET n = n + [1]` in the next one. Such a refusal also comes ahead of these answers for another member, before it or after it. Before this change, ExtendDB checked these expressions after it translated every member, so these answers came first:

- A missing table cancelled the request with `TransactionCanceledException` and the reason `ResourceNotFound` for that member.
- A key value of the wrong type cancelled the request with the reason `ValidationError`.
- A value nested 32 levels deep in an `INSERT` cancelled the request with the reason `ValidationError`.
- An item over 400 KB in an earlier member got `Item size has exceeded the maximum allowed size`.

DynamoDB answers the member's refusal in each case. A refusal from the parse or the parameters of a later member still comes first, where DynamoDB answers the earlier member. Examples are an empty bag `<<>>` and an empty set parameter in the later member.

`ExecuteStatement`, `BatchExecuteStatement` and `TransactWriteItems` keep their answers.

**Who is affected.** A client or a test that matches the old `ExecuteTransaction` texts, or that expects one of the answers in the list above beside such a refusal. No catalog migration or configuration change is required.

### v1.3.0: a key condition begins_with with a :value or a size() call first and a path or a :value second gets the DynamoDB operand checks

**What changed** (#2123). In a Query `KeyConditionExpression`, `begins_with` can have a `:value`, or a `size()` call of a path or of a `:value`, as its first operand. When its second operand is a path or a `:value`, the Query now gets the `ValidationException` texts that DynamoDB gives for these operands. A `:value` of a type other than S or B gets `Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: <type>`. A `size()` call of a path, or of an S, B, L, M or set `:value`, gets the same text with the type `N`. For `size()` of an N, BOOL or NULL `:value`, the text names `size` and the type of the value (#1209). An S or a B `:value` gets `Invalid condition in KeyConditionExpression: begins_with operator must have the key attribute as its first operand`. This refusal comes ahead of a `<>` or a `contains` clause. It also comes ahead of a nested path or a second condition on a key attribute after the `begins_with`. When the expression also has a `:value` or a `#name` that the request does not define, the request gets the refusal of that reference instead. A nested path before the `begins_with` gets the nested path refusal. DynamoDB answers the operand type text to two such requests: `begins_with(:n, sk) AND pk = :q` and `pk.x = :a AND begins_with(:n, sk)`, with `:n` a number and `:q` undefined. ExtendDB also refuses a later undefined `#name`, or a later clause such as `attribute_exists(pk)`, first, where DynamoDB answers the operand type text (#2458). ExtendDB 1.2.0 answered `Invalid KeyConditionExpression: expected attribute path` for a `:value` and `Invalid KeyConditionExpression: expected ','` for a `size()` call. Both versions refuse the request before they look up the table.

**Who is affected.** Clients and tests that expect the 1.2.0 texts. No catalog migration or configuration change is required.

### v1.3.0: A PartiQL `SELECT` read by key refuses `contains` with a key attribute second

**What changed** (fixes #2127, measured 2026-12-18). In a PartiQL `SELECT` that reads by key, `contains(a, sk)` has another attribute first and a key attribute second. ExtendDB now reads it as it reads `a = sk`, and reads `contains(size(a), sk)` as it reads `size(a) = sk`. So ExtendDB refuses such a statement with `ValidationException` and the message `Filter Expression can only contain non-primary key attributes: Primary key attribute: <key>`, as DynamoDB does. Before this change, ExtendDB ran it as a scan and returned the matching items. For example, `SELECT * FROM "t" WHERE pk = 'p' AND contains(samesk, sk)` answered HTTP 200 with items, and now gets the refusal for `sk`. With a value or a key attribute first, `contains('x', sk)` and `contains(sk, samesk)` still run as a scan. A `SELECT` with no key condition keeps its answer, and so does the WHERE of an `UPDATE` or a `DELETE`.

Inside an OR, the answer depends on the other conditions of the OR. ExtendDB and DynamoDB give these answers:

- `pk = 'p' AND (a = b OR contains(samesk, sk))` gets the same refusal for `sk`.
- `pk = 'p' AND (contains(samesk, sk) OR sk = 'r1')` and `pk = 'p' AND (a = b OR contains(size(a), sk))` get `ValidationException` with the message `Overlapping conditions with range keys are not supported in where clause`.
- `pk = 'p' AND contains(samesk, sk) OR pk = 'q'` returns the items of partition `q` and a `NextToken`. The request with that `NextToken` gets the refusal for `sk`.

For an `ExecuteStatement` request, ExtendDB authorizes such a statement as a read by key, as it authorizes `a = sk`. So `dynamodb:LeadingKeys` holds its partition key values, and `dynamodb:FullTableScan` is false. Before this change, ExtendDB authorized it as a scan, with `dynamodb:FullTableScan` true and no `dynamodb:LeadingKeys`. DynamoDB's IAM answer for such a statement is not measured. `ExecuteTransaction` and `BatchExecuteStatement` refuse such a `SELECT` before and after this change, because its WHERE does not hold the full primary key.

**Who is affected.** A client or a test that expects items from such a statement, and a caller under a `dynamodb:LeadingKeys` or `dynamodb:FullTableScan` condition that sends one. No catalog migration or configuration change is required.

### v1.3.0: A GSI created with its table is CREATING until the table is ACTIVE

**What changed** (fixes #2129). On PostgreSQL and SQLite, a GSI that CreateTable creates with its table now has the status of the table. DynamoDB reports it so (measured 2026-12-18). The CreateTable answer reports each such GSI `CREATING` while the table is `CREATING`, and so does DescribeTable until the table and its GSIs turn `ACTIVE` together. Earlier versions reported the GSI `ACTIVE` while the table was `CREATING`. With a `control_plane_delay_seconds` of 0 the table is `ACTIVE` at once, and the answers report `ACTIVE` as before. The default is 0.25 seconds, so a deployment that does not set it sees the change. The GSIs of a restore target keep the status that earlier versions gave them.

**Who is affected.** A client or tool that reads `IndexStatus` from these answers and expects `ACTIVE` while the table is `CREATING`. A client that waits for each GSI to report `ACTIVE` now waits until the table is `ACTIVE`, and its next request is then served. No catalog migration or configuration change is required.

### v1.3.0: A condition function as an argument of `contains` or `attribute_type` in PartiQL

**What changed** (fixes #2131, measured 2026-12-18). In a PartiQL WHERE, `contains` takes a condition function other than `size` as either operand, and `attribute_type` takes one as its first operand. Examples are `contains(attribute_exists(a), 1)` and `attribute_type(attribute_exists(a), 'BOOL')`. The call is the BOOL that its condition gives. DynamoDB answers the same for each of the changes below:

- `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction` run such a statement. A write fails its condition or makes its change, and a `SELECT` returns the items whose condition holds. Before this change, each refused the statement with `The function is not allowed to be used this way in an expression; function: attribute_exists`.
- `begins_with` refuses such a call as either operand, and `attribute_type` refuses one as its second operand. The text is `Incorrect operand type for operator or function; operator or function: begins_with, operand type: BOOL`, with the name of the function. Before this change, the text was the one above.

The operand of `size` keeps the refusal `The function is not allowed to be used this way in an expression`, where DynamoDB names `size` and BOOL (#1434). A classic `ConditionExpression` keeps the refusal too, as on DynamoDB.

**Who is affected.** A client or a test that expects the refusal of these statements. No catalog migration or configuration change is required.

### v1.3.0: A refused condition in `BatchExecuteStatement` names no table

**What changed** (fixes #2133, measured 2026-12-18). In `BatchExecuteStatement`, ExtendDB checks the WHERE condition and the update expression of an `UPDATE` or a `DELETE` statement when it translates the statement. Examples of a refusal are `begins_with(1, s)` and `b < attribute_exists(a)` in the WHERE, and `list_append(l, 1)` in the SET. DynamoDB answers the same for each of the changes below:

- The statement's `Responses` entry has the `Error` and no `TableName`. Before this change, the entry had `"TableName"` too.
- The statement counts as neither a read nor a write. A `SELECT` beside it runs. Before this change, the request failed with `Read and write requests together in the same batch is not supported.`
- The statement is not in the check for two statements on one item. Another write of the same item runs. Before this change, the request failed with `Provided list of item keys contains duplicates`.
- The refusal comes ahead of a key attribute update such as `SET pk = 'z'` and an index key value of the wrong type. It also comes ahead of a path into a key attribute such as `NOT pk.c = 1`. Before this change, each of those refusals came first, with `TableName`.

The statement checks and the translation of the WHERE and the SET still come ahead of the refusal, where DynamoDB answers the refusal first (#2491). A missing table and a key value of the wrong type are two of them. `ExecuteStatement` and `ExecuteTransaction` keep their answers to these refusals.

**Who is affected.** A client or a test that reads `TableName` from the entry of such a statement, or that expects one of the request failures above. No catalog migration or configuration change is required.

### v1.3.0: PutItem, UpdateItem and DeleteItem check the numbers of an Expected value right before its depth

**What changed** (#2135, #2177). `PutItem`, `UpdateItem` and `DeleteItem` check the numbers of a legacy `Expected` value right before its nesting depth. They check one value after another in list order, as Amazon DynamoDB does (measured 2026-12-18). ExtendDB 1.2.0 checked the numbers of every `Expected` value before the other checks of the `Expected` map and before the faults below. A number that does not parse now comes after these faults:

- a value of 33 nested maps or lists ahead of it in the same `AttributeValueList`, which gets `1 validation error detected: Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit`
- a field fault in any entry: `Exists` beside a `ComparisonOperator`, `Exists` false beside a `Value`, a `Value` beside an `AttributeValueList`, an `AttributeValueList` with no `ComparisonOperator`, or a `ComparisonOperator` with no value
- an entry with neither a `Value` nor a `ComparisonOperator`
- in an entry whose name sorts earlier: 33 levels, a wrong count of values, or a type the operator refuses
- a `ConditionalOperator` beside one entry
- `ExpressionAttributeValues` or `ExpressionAttributeNames` without an expression, and `ExpressionAttributeValues` over 2 MiB
- on `UpdateItem`, a number that does not parse in `ExpressionAttributeValues`, and an `AttributeUpdates` `ADD` or `DELETE` of a type the action refuses
- on `UpdateItem`, an `AttributeUpdates` `PUT` or `ADD` with no `Value`, and an unknown action

A number inside a value of 33 levels still gets the number text. At 128 JSON levels or more, DynamoDB sends the nesting text instead (#1858). When two entries hold faults, DynamoDB answered either one from one request to the next. ExtendDB answers the entry that sorts first, except an unknown operator, which still follows other entries' numbers, as in 1.2.0. Since #2527 it also follows the depth of their values. DynamoDB also put the entry with neither field ahead of a number. ExtendDB sends the `ConditionalOperator` text without the `1 validation error detected: ` prefix that DynamoDB sends (#1881). The `Exists` faults, the unknown operator and the entry with neither field get the texts of #1077. A `PUT` or `ADD` with no `Value` gets the text of #1899.

**Who is affected.** Clients and tests that expect the number text for a request that also has one of these faults. No catalog migration or configuration change is required.

### v1.3.0: Vector components above 3.4028235E38 refused on scoped writes and backfills

**What changed** (#2205, #2206). `PutItem`, `TransactWriteItems` `Put`, and whole-attribute bare-placeholder `SET <vector attr> = :v` assignments in `UpdateItem` and `TransactWriteItems` `Update` now enforce DynamoDB's exact inclusive decimal bound `[-3.4028235E38, 3.4028235E38]` on vector components, refusing values such as `3.40282356E38` that round to `f32::MAX`. Other write paths (`BatchWriteItem`, PartiQL `INSERT`/`UPDATE`/`BatchExecuteStatement`/`ExecuteTransaction`, element-path updates, arithmetic, `list_append`, `if_not_exists`, and attribute copies) keep the finite-`f32` rule, matching DynamoDB.

In classic `UpdateItem`, bare-placeholder `SET <vector attr> = :v` validation now runs ahead of index-key, key-path, 32-level nesting, and condition evaluation, so type, size, and range faults on the vector placeholder are reported ahead of `ConditionalCheckFailedException` and those later checks (matching DynamoDB). Vector index backfills also leave stored items whose components exceed `3.4028235E38` out of newly created indexes until a subsequent write indexes them.

**Who is affected.** Clients sending vector components between `3.4028235E38` and `f32::MAX` via `PutItem`, `TransactWriteItems`, or whole-attribute `UpdateItem`; callers expecting `ConditionalCheckFailedException` or a later validation message ahead of an invalid bare-placeholder vector `SET` in `UpdateItem`; and tables backfilling a new vector index over previously stored items outside `[-3.4028235E38, 3.4028235E38]`. No catalog migration or configuration change is required.

### v1.3.0: refusals order the names of a bucket that becomes a red-black tree as Amazon DynamoDB does

**What changed** (fixes #2447). Some refusals list the members of a request map, or name one member, in the order of a Java `HashMap` of the map. When a name joins a bucket that holds eight names or more, Amazon DynamoDB doubles a table of fewer than 64 buckets. In a table of 64 buckets or more, it makes the bucket a red-black tree and lists the root of the tree first. A map of 25 members or more starts at 64 buckets. A smaller map starts with fewer buckets and can get to 64 by these doublings. So a map of 11 to 24 members can get a tree too. For example, the 11 names `acf`, `agj`, `akn`, `aor`, `asv`, `awz`, `bac`, `beg`, `bik`, `bmo` and `bqs` share one bucket. The ninth and tenth of them double a table of 16 buckets to 32 and then 64, and the eleventh makes the tree. ExtendDB now gives that order in these answers:

- the echo of a statement list that `BatchExecuteStatement` or `ExecuteTransaction` refuses as too long
- the first faulty value of `ExpressionAttributeValues`
- the first faulty member of a PartiQL parameter map
- the two lists of the `CreateTable` text `Some AttributeDefinitions are not used`

ExtendDB checks the keys of both placeholder maps and the empty or null names in that order too, by its own choice. Their refusals can change in the same way. 1.2.0 listed the names of such a bucket in the order of the request. For example, an `UpdateItem` with 30 values, twelve of them empty and in one bucket of 64, now names `:arf`, as Amazon DynamoDB does. 1.2.0 named `:acw`, the first of the twelve in the request.

**Who is affected.** A client or a test that reads one of these texts for such a map. The order changes only when a name joins a bucket that holds eight names or more while the table has 64 buckets or more. A map or list of 10 names or fewer never gets there. No catalog migration or configuration change is required.

### v1.3.0: A delete of a key that holds no item costs 1 write unit

**What changed** (fixes #2454 and #2488). Under `ReturnConsumedCapacity` `TOTAL` or `INDEXES`, a DeleteItem of a key that holds no item reports `CapacityUnits` 1, and `Table.CapacityUnits` 1 under `INDEXES`. Before, ExtendDB billed the size of the key, so a key of more than 1 KB cost 2 units or more. ExecuteStatement and BatchExecuteStatement `DELETE` statements run as a DeleteItem and change the same way. Amazon DynamoDB bills 1 unit for these deletes (measured in us-east-1 on 2026-12-18, with partition keys of 11 and 1,511 characters). ExtendDB still bills a delete of a stored item by the size of the item.

For a DeleteItem, the `ConsumedWriteCapacityUnits` metric and the write throttle of the table now count the same units with or without `ReturnConsumedCapacity`. They count the size of the deleted item, or 1 unit for a key that holds no item. Before, a DeleteItem without `ReturnConsumedCapacity`, a stream or `ReturnValues` `ALL_OLD` counted the size of the key there, for a stored item too. Without `ReturnConsumedCapacity`, the Amazon DynamoDB metric counts 1 unit for each delete of a key of 1,511 characters that holds no item. It counts 3 units for each delete of an item of 3,000 bytes (measured in us-east-1 on 2026-12-18). ExecuteStatement and BatchExecuteStatement record no `ConsumedWriteCapacityUnits` and take no units from the write throttle, as before. All backends behave alike.

**Who is affected.** Clients and billing tools that read `ConsumedCapacity` from deletes of keys over 1 KB that hold no item. Operators who read the `ConsumedWriteCapacityUnits` metric of deletes, or whose provisioned tables throttle deletes. No catalog migration or configuration change is required.

### v1.3.0: MongoDB lists ProvisionedThroughput on each GSI in the CreateTable answer

**What changed** (fixes #2463). On MongoDB, the `CreateTable` answer of an on-demand table now lists `ProvisionedThroughput` on each global secondary index, with `ReadCapacityUnits` 0, `WriteCapacityUnits` 0 and `NumberOfDecreasesToday` 0. Amazon DynamoDB answers the same way (measured 2026-12-18), and so do `DescribeTable` on MongoDB and the `CreateTable` answers of the other backends. Earlier releases left the member off each such index in the MongoDB `CreateTable` answer.

**Who is affected.** A client on MongoDB that reads the `ProvisionedThroughput` of a GSI in the `CreateTable` answer of an on-demand table. No catalog migration and no configuration change is required.

### v1.3.0: MongoDB reports a GSI created with its table CREATING until the table is ACTIVE

**What changed** (fixes #2471). On MongoDB, a GSI that CreateTable creates with its table now has the status of the table. DynamoDB reports it so (measured 2026-12-18). The CreateTable answer reports each such GSI `CREATING` while the table is `CREATING`, and so does DescribeTable until the table and its GSIs turn `ACTIVE` together. Earlier versions reported the GSI `ACTIVE` while the table was `CREATING`. With a `control_plane_delay_seconds` of 0 the table is `ACTIVE` at once, and the answers report `ACTIVE` as before. The default is 0.25 seconds, so a deployment that does not set it sees the change. The GSIs of a restore target keep the status that earlier versions gave them.

The table turns `ACTIVE` after the delay ends and after CreateTable writes all of its GSIs. A CreateTable can stop before that, for example when one of its steps fails or the server process ends. Its table then turns `ACTIVE` 60 seconds after the end of the delay. Earlier versions made such a table `ACTIVE` at the end of the delay.

**Who is affected.** A client or tool that reads `IndexStatus` from these answers and expects `ACTIVE` while the table is `CREATING`. A client that waits for each GSI to report `ACTIVE` now waits until the table is `ACTIVE`, and its next request is then served. No catalog migration or configuration change is required.

A deployment with several servers on one MongoDB replica set, during a rolling upgrade. A server of an earlier version activates a table without the GSIs that a server of this version created with it. Those GSIs stay `CREATING` until the GSI backfill worker of a server builds them, and the worker runs every 5 seconds. Until every server runs this version, a server of an earlier version reports the GSIs of each table it creates `ACTIVE` while the table is `CREATING`.

A downgrade to an earlier version, for each table that is still `CREATING` when the earlier version starts. The GSI backfill worker of the earlier version builds the GSIs of such a table within about 5 seconds. If it builds them before the table is `ACTIVE`, the earlier version reports them `ACTIVE` while the table is `CREATING`. If the table turns `ACTIVE` first, its GSIs report `CREATING` until the worker builds them.

### v1.3.0: UpdateTable that lowers a raised table keeps its LastIncreaseDateTime

**What changed** (fixes #2473). After an `UpdateTable` raises the units of a `PROVISIONED` table, an `UpdateTable` that lowers a unit and raises none now keeps `ProvisionedThroughput.LastIncreaseDateTime`. Its answer and each later `DescribeTable` report the instant that `DescribeTable` reported before the request. Amazon DynamoDB keeps the instant the same way (measured 2026-12-18). Earlier releases left the member out of these answers until the next raise, on every backend.

**Who is affected.** A client that reads `LastIncreaseDateTime` after it lowers the units of a table that it raised before. No catalog migration and no configuration change is required.

### v1.3.0: a key condition clause that starts with size() gets the checks of a condition first

**What changed** (#2476). A Query `KeyConditionExpression` can have a clause that is a `size()` call or starts with one, as in `size(sk) = :b`. Such a key condition now gets the checks of a condition before the key condition rules, as DynamoDB answers. ExtendDB refuses the first fault in the order of the expression, and checks each node after its operands. The checks find an undefined name or value, a function name, the position of a call and an operand count. They catch a function that a condition does not allow, such as `if_not_exists`, and a `:value` operand of `attribute_exists`. An operand of the wrong type for `size()`, `begins_with`, a comparison or `BETWEEN` fails them. An unknown `attribute_type` type name, `BETWEEN` bounds of two types or out of order, and a repeated first operand fail them too. So `pk = :a AND size(:n) = :b` with an N `:n` gets `Invalid KeyConditionExpression: Incorrect operand type for operator or function; operator or function: size, operand type: N`. With an undefined `:q`, `pk = :q AND size(sk) = :b` names `:q`. Such a fault comes ahead of an `OR`, a `NOT` and another function before the clause. It also comes ahead of a nested path and a second condition on a key attribute there. Without these faults, a key condition keeps its 1.2.0 answer, as `pk = :a AND size(sk) = :b` keeps `Invalid KeyConditionExpression: KeyConditionExpressions cannot contain nested operations`. So does a `size()` call in the value position of a clause, as in `pk = size(:n)` (#1887). ExtendDB 1.2.0 gave the nested operation text to the other key conditions above. When an `OR`, `attribute_exists(pk)`, `attribute_not_exists(pk)` or `attribute_type(pk, :t)` came before the `size()` call, or a `NOT` stood before it, 1.2.0 answered `Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression`. With `begins_with(pk, :n)` or `contains(pk, :s)` before the call, 1.2.0 gave the nested operation text. Both versions refuse the request before they look up the table.

**Who is affected.** Clients and tests that expect the 1.2.0 texts. No catalog migration or configuration change is required.

### v1.3.0: UpdateItem lists the `AttributeUpdates` actions in DynamoDB's order when it refuses an action

**What changed** (#2494). An `UpdateItem` request with an `AttributeUpdates` entry whose `Action` is outside its set still gets a `ValidationException` with HTTP status 400. The message now ends `Member must satisfy enum value set: [ADD, DELETE, PUT]`, the order that Amazon DynamoDB lists (measured on 2026-12-19). 1.2.0 listed the actions as `[ADD, PUT, DELETE]`. ExtendDB accepts the same actions as before.

**Who is affected.** A client or a test that matches the full text of this message. No catalog migration or configuration change is required.

### v1.3.0: a `BatchExecuteStatement` statement that fails with a throttle, a limit or an internal server error carries the code that the API Reference lists for it

**What changed** (#536, which brought the commits of #529 to `main`). The
`BatchStatementError` type of the API Reference lists the codes that a
failed statement can carry. In a `BatchExecuteStatement` response, a
statement that fails with an error in the table below now carries the code
that the table gives for it. 1.2.0 gave each of them `ValidationError`.

| Error | `Code` |
|---|---|
| `InternalServerError` | `InternalServerError` |
| `ProvisionedThroughputExceededException` | `ProvisionedThroughputExceeded` |
| `ThrottlingException` | `ThrottlingError` |
| `RequestLimitExceeded` | `RequestLimitExceeded` |
| `ItemCollectionSizeLimitExceededException` | `ItemCollectionSizeLimitExceeded` |

The message does not change.

**Who is affected.** With the backends in this repository, the change applies
to a statement that fails with an internal server error. A client that reads
the `Code` of that statement finds `InternalServerError` where 1.2.0 sent
`ValidationError`. For a storage fault the message is `Internal server error`
in both releases. The other four errors reach a statement only from a backend
that returns them through `StorageError::Service`. No catalog migration or
configuration change is required.

### v1.3.0: `Scan` checks its values against the number rules, before the table lookup and the IAM decision

**What changed** (#562, fixes #545). `Scan` checks the values of `ExpressionAttributeValues` before it looks the table up, as `Query` does from 1.1.0. On every backend:

- An `N` value that is not a number answers 400 `ValidationException` `The parameter cannot be converted to a numeric value: <value>`, or the overflow, underflow or 38-digit text. The check reads every value of the map, `NS` members and values inside `L` and `M` included. It also reads a value that the `FilterExpression` does not read, and the values of a request with no expression. DynamoDB gives the same texts (measured in us-east-1 on 2026-10-24, 2026-11-23 and 2026-12-03, each request twice). Earlier releases did not check these values: `a = :n` with `:n` set to `{"N": "bob"}` matched no item and answered 200 with `Count: 0`. The same request on a table that does not exist answered `ResourceNotFoundException`. Earlier releases answered a value that the `FilterExpression` does not read with `Value provided in ExpressionAttributeValues unused in expressions: keys: {:n}`, and a request with no expression with `ExpressionAttributeValues can only be specified when using expressions`. The [v1.1.0 `Query` entry](#v110-query-checks-its-values-against-the-number-rules-and-the-key-schema) says that Scan inputs are not checked. Scan still does not check the numbers in a legacy `ScanFilter` or in `ExclusiveStartKey` (#564).
- These checks run before the table lookup, in the order that DynamoDB uses for a request whose values it can read (measured 2026-11-19 and 2026-11-23):
  1. the `Limit`, `Segment` and `TotalSegments` ranges
  2. `ReturnConsumedCapacity`
  3. the mix of expression and non-expression parameters
  4. `ExpressionAttributeNames`
  5. the numbers
  6. an empty set or a set with a duplicate member
  7. `Select`

  So a Scan with more than one fault can get another `ValidationException` than in earlier releases. Releases before #507 checked the ranges after the table lookup. Releases with #507 checked them after the `Select` and `ReturnConsumedCapacity` enums. `Limit` 0 answers `1 validation error detected: Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1`, the text that `Query` and DynamoDB give. Releases before #507 answered the same text with `Value '0' at 'limit'` in place of `Value at 'Limit'`, or `ResourceNotFoundException` on a table that does not exist. The `Segment` and `TotalSegments` texts do not change, and they differ from DynamoDB's (#563). The length check of a table ARN in `TableName` now comes right after the ranges, and the server makes it before the IAM decision. Before this change, ExtendDB made it after the IAM decision. It answered an invalid `Select` or `ReturnConsumedCapacity`, an empty `ExpressionAttributeNames` map, a duplicate set member or a value of an unknown type first. DynamoDB answers the table ARN text ahead of those faults (measured 2026-12-18). Beside an invalid `ReturnConsumedCapacity`, DynamoDB gives both texts in one message, and ExtendDB gives the table ARN text alone.
- The server runs the same checks before the IAM decision, as for `Query`. A request that fails one of the checks gets its answer also when the caller may not Scan the table. That answer is the check's `ValidationException`, the `SerializationException` of a member of the wrong JSON type, or the `SerializationException` of a `B` value that does not decode. Earlier releases answered such a caller with `AccessDeniedException`. DynamoDB made the checks ahead of the IAM decision for a role allowed only `dynamodb:DescribeTable` (measured 2026-11-19).
- When `ExpressionAttributeValues` holds two or more values that DynamoDB cannot read as one type, such as `{}` and `{"X": "1"}`, `Scan` and `Query` name the first of them in the order of a Java `HashMap` of the values. DynamoDB named that value in each such body measured on 2026-12-18. For example, `:a` set to `{}` beside `:b` set to `{"X": "1"}` names `:b`. Earlier releases of `Query` named the first of them by placeholder, `:a` in this example.
- In `Scan`, a `B` value without its padding such as `AA`, then an empty set, then `Y=Q=` in `ExpressionAttributeValues` gets the length text of `AA`, as on DynamoDB (measured 2026-12-19). For `Scan`, this answer replaces the set fault that the entry for #1355 gives for this order.

**Who is affected.** A client, a test or an alarm that matches the status codes or texts that earlier releases gave for these Scan requests, or the placeholder that a Query with two such values names. A client that relied on earlier releases to serve a Scan with a malformed number. No catalog migration or configuration change is required. After a rollback, these requests get the earlier answers again.

### v1.3.0: CreateTable and an UpdateTable index `Create` check the key schema against `AttributeDefinitions`

**What changed** (#595, fixes #554 and #555). CreateTable and an UpdateTable GSI `Create` now answer `ValidationException` with DynamoDB's texts for these requests:

- A name defined twice in `AttributeDefinitions` gets `Attribute Name is duplicated: <name>`, beside a table key schema that does not repeat a name. 1.2.0 accepted it, or answered another check.
- A key schema with more keys than there are definitions gets `Invalid KeySchema: Some index key attribute have no definition`. 1.2.0 gave this answer already for an UpdateTable GSI `Create`, and for a CreateTable key schema that names one attribute in two elements. For a CreateTable key schema that names each attribute once, it answered another text.
- A table key schema or an UpdateTable GSI `Create` whose HASH and RANGE elements name one attribute, in either order, gets `Both the Hash Key and the Range Key element in the KeySchema have the same name`. For the table key schema, 1.2.0 answered another text. For the GSI `Create`, it created the index.
- A key with no definition gets a list of every key of the key schema and every definition, in DynamoDB's order. For CreateTable, 1.2.0 named only the first key with no definition and listed the definitions in request order. For an UpdateTable GSI `Create`, it listed every key and every definition in request order.

These answers are for the default configuration, with `allow_multipart_table_keys` off. The multi-part table key preview changes two of them. With it on, the HASH and RANGE sentence does not apply to a table key schema whose two elements name one attribute. With fewer definitions than keys, CreateTable refuses such a schema with `Invalid KeySchema: Some index key attribute have no definition`, where 1.2.0 accepted it.

A request with more than one fault can get another error than from 1.2.0, in the order DynamoDB reports the faults. ImportTable checks its `TableCreationParameters` with the checks of CreateTable, so it gets the same answers. DynamoDB's answers to these ImportTable requests are not measured.

**Who is affected.** A client that sends one of these requests gets the new answer after the upgrade. A table that 1.2.0 or an earlier release created with a name defined twice, or with more index keys than definitions, keeps working. RestoreTableFromBackup restores the backups of such a table. No catalog migration or configuration change is required.

### v1.3.0: an expression document path of more than 32 elements is refused

**What changed** (#597). ExtendDB refuses a document path of more than 32 elements in an `UpdateExpression`, `ConditionExpression`, `ProjectionExpression`, `FilterExpression` or `KeyConditionExpression`, as Amazon DynamoDB does (measured in us-east-1 on 2026-10-26 and 2026-12-19). The answer is `ValidationException` with `Invalid <Kind>: The document path has too many nesting levels; nesting levels: <n>`. `<n>` is the number of elements of the path, and each attribute name and each list index counts as one. PutItem, UpdateItem and DeleteItem put `1 validation error detected: ` before the text, as DynamoDB does. 1.2.0 set no limit. It returned no attribute for such a path in a projection, and `attribute_exists` of it was false in a filter or a condition. A `SET` of it through a string, or a `SET` or `ADD` of it under a missing attribute, answered `The document path provided in the update expression is invalid for update`. A key condition on it answered `KeyConditionExpressions cannot have conditions on nested attributes`, which a nested path of 32 elements or fewer still gets. In a TransactWriteItems `Put`, ExtendDB now checks the `Item` nesting before the `Item` size and before most checks of the `Put`'s expressions. A `Put` of an `Item` 33 lists deep gets `Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit`. It gets that error also when it has one of these faults, as on DynamoDB (measured in us-east-1 on 2026-11-12, 2026-12-19 and 2026-12-20):

- an `Item` over the size limit
- a `ConditionExpression` that is empty or over the size limit
- a syntax error, a reserved word, or an operand of the wrong type, such as `begins_with` on a number
- an undefined name or value, or an unused name or value
- `BETWEEN` bounds out of order

1.2.0 answered each of these with its own fault. The size check of the attribute names, the check for an empty `ExpressionAttributeNames` map and the checks of the `ExpressionAttributeValues` still answer before the nesting check. DynamoDB answers the nesting error there (#2593).

**Who is affected.** A client or a test that sends an expression with a path of more than 32 elements. Also a client or a test that sends a TransactWriteItems `Put` with an `Item` nested past the depth limit and one of those other faults. No catalog migration or configuration change is required.

### v1.2.0: the key store refuses a slot count that does not fit

**What changed.** Issue #1004. `serve` sizes its key store from `[auth.cache] max_entries`. On earlier releases a value too large for the store stopped `serve` at startup with a panic (`capacity overflow` or a layout error, exit status 101) or an allocator abort, in release and debug builds. Which of these happened depended on the value. `serve` now refuses to start, with a message that names `[auth.cache] max_entries`: from about 2^57, because the store does not fit in the address space, and below that when the machine cannot allocate the store in locked or in ordinary memory. `require_locked_memory` does not change these two refusals. `extenddb encryption-key reset` that stops after deleting access keys or sessions now lists, in its refusal, the IDs it deleted and the IDs whose delete it sent in the table where it stopped, which may still exist.

**Who is affected.** Only a configuration whose `max_entries` is about 2^57 or more, or large enough that the machine cannot hold the store. No catalog migration and no other configuration change is required.

### v1.2.0: Query, Scan and SearchVectors refuse an IndexName of a bad length

**What changed** (fixes #1014). A Query, Scan or SearchVectors whose `IndexName` is shorter than 3 or longer than 255 characters gets `ValidationException` with `1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length greater than or equal to 3` or `... less than or equal to 255`, as DynamoDB answers it (measured 2026-12-10). The length is counted in characters. On Query and Scan this answer comes ahead of the `TableName` pattern and ARN checks and ahead of the IAM decision. 1.1.0 answered a Query or Scan with `The table does not have the specified index: <name>`, or with the pattern text for a name outside `[a-zA-Z0-9_.-]+`, and did not check the upper bound for SearchVectors. 1.1.0 counted the SearchVectors lower bound in bytes, so two `U+00E9` characters passed it; they are now refused.

**Who is affected.** A client that matches the old texts. No catalog migration or configuration change is required.

### v1.2.0: an `Expected` entry with the wrong number of values, or with both `Value` and `AttributeValueList`, gets DynamoDB's refusal

**What changed** (#1078, fixes #1042). PutItem, UpdateItem and DeleteItem refuse a legacy `Expected` entry with a `ComparisonOperator` in these cases, with `ValidationException`, and the write does not run. Each text starts with `1 validation error detected: One or more parameter values were invalid: `, as on DynamoDB (measured 2026-11-13, 2026-11-14, 2026-11-17 and 2026-12-13):

- The wrong number of values for the operator gets `Invalid number of argument(s) for the <operator> ComparisonOperator`. `NULL` and `NOT_NULL` take no value, and an empty `AttributeValueList` counts as no value.
- An entry with both `Value` and `AttributeValueList`, also with an empty list, gets `Value and AttributeValueList cannot be used together for Attribute: <name>`.
- An entry with neither field gets `Value or AttributeValueList must be used with ComparisonOperator: <operator> for Attribute: <name>`, except with `NULL` and `NOT_NULL`, which run their conditions.

An unknown operator with both fields or with neither field gets the text of that shape. With one field, it keeps the 1.1.0 text `One or more parameter values were invalid: unknown ComparisonOperator: <operator>`.

1.1.0 evaluated the condition of two kinds of these entries, and ran the write when the condition held. It ignored a `Value` or a list of one or more values beside `NULL` or `NOT_NULL`. For an entry with both fields, it used the list when the list had values, and `Value` when the list was empty. It refused a wrong number of values in that field with its own text. 1.1.0 refused the other entries with `ValidationException` and its own text, with no `1 validation error detected: ` prefix, for example `One or more parameter values were invalid: EQ requires exactly one AttributeValueList member`.

**Who is affected.** Clients that send `NULL` or `NOT_NULL` with a value, or an entry with both fields: 1.1.0 evaluated these conditions, and ExtendDB now refuses the request. Clients that read the text of the other refusals: the text changes, and the error type and the HTTP status stay the same. No catalog migration or configuration change is required.

### v1.2.0: a list index above 2147483647 or with a leading zero is refused

**What changed** (#1095, fixes #1047). ExtendDB refuses a list index above 2147483647, and an index of two or more digits that starts with `0`, as Amazon DynamoDB refuses them. This covers the document paths of projection, update, condition, filter and key condition expressions. The answer is `ValidationException`. An index above 2147483647 gets `List index is not within the allowable range; index: [<n>]`, which names the first such index as the request wrote it. An index with a leading zero gets a syntax error, for example `Syntax error; token: "1", near: "01]"` for `l[01]`. UpdateItem, PutItem and DeleteItem put `1 validation error detected: ` ahead of the text. ExtendDB writes nothing for a refused request. A PartiQL statement refuses an index above 2147483647 with the same sentence and the line, column and length of the index, for example `at 1:10:10`. PartiQL still reads `l[01]` as `l[1]`.

1.1.0 read an index up to 18446744073709551615 as a number, and it read a leading zero as part of the number. On an item whose `l` holds two elements, `SET l[2147483648] = :v` added `:v` at the end of `l`, and so did the PartiQL statement `UPDATE ... SET l[2147483648] = 'c'`. `SET l[01] = :v` replaced `l[1]`, and `REMOVE l[01]` removed it. A projection, condition or filter path with an index above 2147483647 found no value, and `REMOVE l[2147483648]` changed nothing. A key condition with either index got `KeyConditionExpressions cannot have conditions on nested attributes`. An index above 18446744073709551615 got `expected numeric index in brackets` in an expression and `Unexpected path component` in PartiQL.

**Who is affected.** A client that writes such an index in an expression or a PartiQL statement. After the upgrade, ExtendDB refuses a request that 1.1.0 applied, and it writes nothing. No catalog migration or configuration change is required.

### v1.2.0: a Scan of a GSI with two or more HASH attributes returns every item on SQLite and PostgreSQL

**What changed** (fixes #1083). On SQLite and PostgreSQL, a Scan of a global secondary index whose key schema has two or more HASH attributes returns every item over its pages, as DynamoDB does (measured 2026-12-10). 1.1.0 built the start key of the next page from the first HASH attribute only. When the text of the first HASH value sorted above the stored key, which starts with a digit (an S value starting with a letter), the Scan ended early with no error: after the first page with a `Limit`, and after 128 items without one. When it sorted below (an N value, a B value, an S value starting with a digit or punctuation), the Scan returned its first page again without end. A parallel Scan of such an index on PostgreSQL also refused the start key of its second page as a key from another segment; it now accepts it.

**Who is affected.** A client that Scans such an index with a `Limit`, or whose index holds more than 128 items. A Scan that pages across the upgrade can go on from its last start key, which holds attribute values only. MongoDB and Cassandra are not affected. No catalog migration or configuration change is required.

### v1.2.0: SQLite parallel Scan segments follow the partition key

**What changed** (#1087). On SQLite, a parallel Scan puts an item in segment `crc32(partition key text) % TotalSegments`, the rule that the MongoDB backend uses. On a GSI, the rule uses the partition key of the index. 1.1.0 put a row in segment `rowid % TotalSegments`, so the items of one partition key could come back from two or more segments. ExtendDB now refuses a start key from another segment also when the item of the key no longer exists. 1.1.0 accepted such a key.

**Who is affected.** A client that pages a parallel Scan of a SQLite deployment across the upgrade. The start keys that 1.1.0 returned follow the old rule. ExtendDB can refuse such a key as a key from another segment. When ExtendDB accepts it, the later pages follow the new rule, so the client can miss items or get items twice. Start such a Scan again after the upgrade. A Scan that pages across a rollback to 1.1.0 can get the same answers. PostgreSQL, MongoDB and Cassandra are not affected. No catalog migration or configuration change is required.

### v1.2.0: UpdateTable and DescribeTable answer `UPDATING` while a change applies, and UpdateTable refuses a second capacity change in that time

**What changed** (#1093, closes #1043). Two answers change, as DynamoDB gives them (measured 2026-11-13, 2026-11-14 and 2026-11-17):

- An UpdateTable that changes `ProvisionedThroughput`, `BillingMode`, `TableClass` or `StreamSpecification` answers `TableStatus` `UPDATING`. DescribeTable then reports `UPDATING` for `control_plane_delay_seconds` (the default is 0.25), and `ACTIVE` after it. v1.1.0 answered `ACTIVE` at once. A member equal to the table's stored value changes nothing, and the request answers `ACTIVE` as in v1.1.0. A `DeletionProtectionEnabled`, `OnDemandThroughput` or `WarmThroughput` change alone answers `ACTIVE`.
- In that time, an UpdateTable that changes `ProvisionedThroughput` or `BillingMode` answers 400 `ResourceInUseException`, `Attempt to change a resource which is still in use: Table IOPS are currently being updated. Table: <name>`. v1.1.0 applied it. Of several such changes sent at one moment, one applies and the others get this 400.

In that time the table serves item operations, Query, Scan, TTL, tags and backups as an `ACTIVE` table does. With a `control_plane_delay_seconds` of 0, the table stays `ACTIVE` and UpdateTable refuses no change.

**Who is affected.** A client or script that sends a second capacity change right after the first one must wait until DescribeTable reports `ACTIVE`, as on DynamoDB. A deployment that sets `control_plane_delay_seconds` to 0 keeps the v1.1.0 answers. A tool that expects `ACTIVE` in the UpdateTable answer finds `UPDATING`. No catalog migration is required. Storage keeps the table `ACTIVE` and writes the end of the time to `status_transition_at`, so a rollback to v1.1.0 reads the same rows as `ACTIVE`.

### v1.2.0: a `ProjectionType` or `StreamViewType` outside its set gets `ValidationException`, and UpdateTable reads `ReplicaUpdates`

**What changed** (#1110). Two answers change, as DynamoDB gives them (measured 2026-11-13 to 2026-12-02):

- On CreateTable and UpdateTable, a `ProjectionType` or a `StreamViewType` outside its set gets HTTP 400 `ValidationException` with DynamoDB's text. 1.1.0 answered `SerializationException`. The message names each refused member at its path, for example `1 validation error detected: Value 'EVERY_ATTRIBUTE' at 'globalSecondaryIndexes.1.member.projection.projectionType' failed to satisfy constraint: Member must satisfy enum value set: [ALL, INCLUDE, KEYS_ONLY]`. It lists at most ten faults. UpdateTable gives this refusal before it checks that the table exists, so an existing table does not change. With a member of the wrong JSON type in the body, such as a structure that is not a JSON object, the request still gets `SerializationException`.
- UpdateTable reads `ReplicaUpdates`. A value that is neither null nor a list of JSON objects, such as `"x"` or `["x"]`, gets `SerializationException`. 1.1.0 did not read the member and accepted any value. ExtendDB does not act on a list of objects, as in 1.1.0.

**Who is affected.** A client, a test or an alarm that expects `SerializationException` for such an enum value, or that sends `ReplicaUpdates` in another form. No catalog migration or configuration change is required. After a rollback to 1.1.0, these requests get the 1.1.0 answers again.

### v1.2.0: item and batch requests refuse a table name of a bad length before the lookup

**What changed** (#1127, refs #1056). GetItem, BatchGetItem, BatchWriteItem and TransactWriteItems refuse a table name of a bad length with `ValidationException` and DynamoDB's texts (measured 2026-11-13 to 2026-12-03). 1.1.0 answered `ResourceNotFoundException`, `Requested resource not found`, after the table lookup. On every backend:

- A name outside the deployment's `[limits]` bounds, 3 and 255 characters by default, gets the length clause at `tableName` in GetItem. BatchGetItem and BatchWriteItem give the map-key sentence at `requestItems`. TransactWriteItems lists the length clause of each such action at `transactItems.<n>.member.<op>.tableName`.
- A name over 1024 characters gets `Value at '<member>' failed to satisfy constraint: Member must have length less than or equal to 1024`, with no value quoted, at `TableName`, `RequestItems.<key>` or `TransactItems.<n>.member.<Op>.TableName`. BatchWriteItem gives the map-key sentence with the list `[Member must have length less than or equal to 1024, Member must have length greater than or equal to 1]`. PutItem gives this answer too, where 1.1.0 gave the 255 clause. A deployment whose `max_table_name_length` is above 1024 takes that maximum as the bound.
- An empty name in GetItem and PutItem gets `1 validation error detected: Value at 'TableName' failed to satisfy constraint: Member must have length greater than or equal to 1`. An empty DescribeTable name gets the length clause and the pattern clause in one message, before authorization.
- TransactWriteItems checks the `ClientRequestToken`, the names over 1024 characters, an action with no operation, the other names, and then an action with two operations, ahead of the attribute name sizes. An action with no operation gets `1 validation error detected: Value '' at 'transactItems' failed to satisfy constraint: TransactWriteRequest should contain Delete or Put or Update or ConditionCheck` (measured 2026-12-07), where 1.1.0 answered `TransactItems[<n>] must contain exactly one of ConditionCheck, Put, Delete, or Update`. BatchWriteItem checks the keys ahead of a WriteRequest that holds no request, the attribute name sizes and the numbers. 1.1.0 answered those other faults.

**Who is affected.** Clients that match `ResourceNotFoundException` for such a name, or the texts that 1.1.0 gave to the requests above. No catalog migration or configuration change is required. After a rollback to 1.1.0 the earlier answers return.

### v1.2.0: an expression name that starts with `_` is refused

**What changed** (#1131, fixes #1018). An attribute name that starts with `_`, written in an expression without an `ExpressionAttributeNames` placeholder, now gets `ValidationException` with the service's syntax error. For example, `attribute_exists(_x)` in a Scan filter gets "Invalid FilterExpression: Syntax error; token: \"_\", near: \"(_x\"". This holds in condition, filter, key condition, projection and update expressions. 1.1.0 served such a name. A `_` after the first character of a name stays part of the name, and a `#name` placeholder can still stand for a name that starts with `_`. On Query, a key condition, a filter or a projection that the tokenizer refuses now gets that answer when the table does not exist. A key condition, a filter or a projection over the expression size limit gets the size error there. 1.1.0 answered `ResourceNotFoundException` to each.

**Who is affected.** A client that writes such a name in an expression gets the error after the upgrade. Write the name through `ExpressionAttributeNames`. No catalog migration or configuration change is required.

### v1.2.0: on Cassandra, the server reconnects after a node restart, and a start fails at once when nothing listens at the node

**What changed** (#1151). The Cassandra backend moves from cdrs-tokio 9.0.2 to 9.1.0. After the node it uses restarts, a server now reconnects and serves on. On a single node, while a client sent requests, a server with cdrs-tokio 9.0.2 (the driver of 1.1.0) did not reconnect after a `docker restart` in five runs: in three it stopped 57 to 84 s after the restart, and in two it still ran and failed requests 180 s after the restart. In three runs, a server with 9.1.0 served again 2.0 to 7.9 s after the node accepted CQL. `serve`, `init` and `migrate` stop at once, in under 1 s, when every contact point refuses the connection or the password is wrong. 1.1.0 stopped after 10 s. A contact point that does not answer, such as a host that drops the connection attempt or a listener that accepts the connection and never answers, still stops them after 10 s. The error still asks you to check that Cassandra is running and to verify the username and password. A connection whose node does not answer a heartbeat for 120 s is now closed, and the requests on it fail. 1.1.0 waited until the operating system dropped the connection.

**Who is affected.** Cassandra deployments. A server started while nothing listens at its node's port exits at once, where 1.1.0 waited up to 10 s for the node. Run it under a supervisor that starts it again, such as systemd or a container restart policy, as the Cassandra setup guide says. No catalog migration or configuration change is required.

### v1.2.0: CreateTable and UpdateTable read a capacity figure with a fraction or past the 64-bit range, and refuse a table figure above 1000000000000

**What changed** (#1167, fixes #1029). CreateTable and UpdateTable read a `ReadCapacityUnits` or `WriteCapacityUnits` figure with a fraction or past the 64-bit range. The same reader applies to a GSI figure, to the `TableCreationParameters` of ImportTable and to the `ProvisionedThroughputOverride` of RestoreTableFromBackup. The reader truncates a fraction toward zero, and it saturates a figure outside the 64-bit range, up to the largest 64-bit float. So `5.5` reads as 5, and `9223372036854775808` reads as `9223372036854775807`. 1.1.0 answered such a figure with `SerializationException`. DynamoDB saturates an integer outside the 64-bit range and a figure whose integer part has 20 or more digits. It wraps a figure with a fraction or an exponent modulo 2^64 when its integer part has 19 digits and lies outside that range. So `9.3e18` reads as `-9146744073709551616` on DynamoDB and as `9223372036854775807` on ExtendDB. No wrapped figure lands in 1 to 1000000000000, so both refuse each such figure, with different texts (#1203). A GSI figure of `0.5` reads as 0. CreateTable answers it with the member constraint, and the `Create` of UpdateTable with `ReadCapacityUnits and WriteCapacityUnits must both be greater than or equal to 1 for index: <name>`. A figure of 16 or more digits with a fraction can read as the next integer up, where DynamoDB truncates the written decimal (#1203). A table figure above 1000000000000 now gets `ValidationException` `Given value <n> for <unit> is out of bounds` on CreateTable, UpdateTable, ImportTable and the `ProvisionedThroughputOverride` of RestoreTableFromBackup. DynamoDB answers a `WriteCapacityUnits` above 1000000000000 in that override with `LimitExceededException` (#2175).

**Who is affected.**

- A table that an earlier release created with a figure above 1000000000000. RestoreTableFromBackup refuses a backup of such a table without an override. UpdateTable with a `ProvisionedThroughput` has to bring that figure to 1000000000000 or less in the same request.
- A client that expects `SerializationException` for a fraction or for a figure outside the 64-bit range.

No catalog migration or configuration change is required.

### v1.2.0: a table Scan answers a start key that does not fit the key schema with the short text

**What changed** (#1218, fixes #1174). A Scan of a table with an `ExclusiveStartKey` that does not fit the key schema gets `ValidationException` with `The provided starting key is invalid`, as DynamoDB answers it (measured 2026-11-19 and 2026-11-20). 1.1.0 answered `The provided starting key is invalid: The provided key element does not match the schema`. A start key that fits, a Query and a Scan of an index get the same answers as before.

**Who is affected.** A client that matches the longer text. No catalog migration or configuration change is required.

### v1.2.0: a `SerializationException` carries its message under `Message`

**What changed** (#1220, fixes #1143). A `SerializationException` carries its text under `Message`, the key DynamoDB sends for it (measured 2026-11-18 and 2026-11-20). 1.1.0 sent `message`. The change applies to every operation, and in the WebAssembly build to a body that fails the JSON read before an operation runs. The answers of the WebAssembly build change the same way. A `SerializationException` with no text carries neither key, as before. `TransactionCanceledException` and `IdempotentParameterMismatchException` keep `Message` ([the v1.1.0 entry](#v110-an-unknown-expression-character-scan-values-without-a-filter-and-two-error-bodies-answer-as-on-dynamodb)), and every other error keeps `message`. botocore reads either key.

**Who is affected.** A client that reads `message` from the raw body of a `SerializationException` finds the text under `Message` instead. No catalog migration or configuration change is required.

### v1.2.0: a table ARN whose table name is shorter than 3 or longer than 255 answers the length text

**What changed** (#1282, fixes #1221). A table ARN whose table name is shorter than 3 or longer than 255 gets `ValidationException` at the member's path. The member is a `TableName`, a transaction member's `TableName` or a `RequestItems` key. A short name gets `Table name of ARN must have length greater than or equal to 3`. A long name gets `Table name of ARN must have length less than or equal to 255`. DynamoDB gives the same answers (measured 20 and 21 November 2026). A `RequestItems` key of BatchGetItem, and one of BatchWriteItem in the caller's account, gets the map-key constraint list at `requestItems`. The control-plane operations that take a table ARN count the table name in UTF-16 code units. The item operations and the transaction members count it in UTF-8 bytes. ExtendDB answers the following faults before the length, as DynamoDB does (measured 20 November and 13 December 2026). A bad vendor or region gets the vendor or region text. An empty account gets `Invalid subscriber ID` on the item operations and the transaction members. A BatchWriteItem key of another, an empty or a malformed account with a table name of 1, 2 or more than 255 characters gets `AccessDeniedException`. Three faults now come before the length of a table ARN in BatchGetItem, BatchWriteItem and TransactWriteItems. They are too many keys or write requests, a `ClientRequestToken` of more than 36 characters, and tables of two accounts in one request. In Query and Scan, a `Limit` below 1 now comes before the length. DynamoDB answered these first when measured on 14 December 2026. This applies to an ARN of the caller's account whose table name is inside the pattern. Two cases keep the answers of earlier versions. The first is an empty table name (`table/`) with an empty partition or an empty region. The second is a `TableName` of CreateBackup or ListBackups that is a table ARN of another region. Its table name has 1, 2 or more than 255 characters inside the pattern. These two operations answer it with `Invalid AWS region in '<arn>'`, as DynamoDB does. They now give that answer to an empty table name in such an ARN too. Earlier versions answered an empty table name with the `Valid ARN format is ...` text. A table name of 1, 2 or more than 255 characters got a bare-name text, the pattern text, `ResourceNotFoundException` or `TableNotFoundException`. The answer depended on the operation.

**Who is affected.** A client or a test that matches the earlier error type or text for such an ARN. No catalog migration or configuration change is required.

### v1.2.0: a batch table outside its count gets DynamoDB's clauses

**What changed** (#1234, fixes #1205). A `BatchWriteItem` table with no request or more than 25 requests gets one clause that quotes the whole request map, `Value '{<map>}' at 'requestItems' failed to satisfy constraint: Map value must satisfy constraint: [Member must have length less than or equal to 25, Member must have length greater than or equal to 1]`, as DynamoDB answers it (measured 2026-12-02). 1.1.0 quoted one such table alone. A `BatchGetItem` table with no keys or more than 100 keys gets one clause for each such table at `RequestItems.<table>.member.Keys`, up to 10 clauses (measured 2026-11-20). 1.1.0 named one such table alone. A table with no request or no keys is now checked before the total count. So a request over the total with such a table gets the clauses above, where 1.1.0 answered `Too many items requested for the <operation> call`. The quoted map, also in the refusal of more than 25 tables, lists the tables in name order and prints each request as `WriteRequest`. DynamoDB lists them in an order of its own and prints each request with its fields or as an object hash.

**Who is affected.** A client that matches the text of these refusals. Requests within the counts get the same answers as before. No catalog migration or configuration change is required.

### v1.2.0: RestoreTableFromBackup checks `TargetTableName` with the rules of the restore

**What changed** (#1247, fixes #1224). RestoreTableFromBackup checks its `TargetTableName` with the check of the restore, as DynamoDB does. A name whose length in UTF-16 code units is outside 3 to 255 gets `TableName must be at least 3 characters long and at most 255 characters long`. Examples are `ab`, an empty name, `a*` and a name of 256 characters. A name within those bounds that fails the model's constraints gets the constraint clauses at `targetTableName`, which count characters. An absent or null `TargetTableName` gets `The parameter 'TableName' is required but was not present in the request`. With other table name bounds under `[limits]`, the length text names those bounds. The server still checks a name outside the pattern with the bounds 3 and 255 (#992). An empty name and a name that starts with `arn:` and has no U+0000 go to the check of the restore. The set of target names that ExtendDB refuses does not change.

1.1.0 checked the name with the check of CreateTable, which answers at `tableName`, such as `1 validation error detected: Value 'ab' at 'tableName' failed to satisfy constraint: Member must have length greater than or equal to 3`. Before that check, its server answered a name outside the pattern with the constraint clauses at `targetTableName`. An empty name and a name that starts with `arn:` and has no U+0000 went to the check of CreateTable. It answered an absent name, or one that is not a string, with `1 validation error detected: Value null at 'targetTableName' failed to satisfy constraint: Member must not be null`.

**Who is affected.** A client, a test or an alarm that matches the 1.1.0 text of a refused `TargetTableName`. The error type and the HTTP status do not change. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server sends the 1.1.0 texts again.

### v1.2.0: an error body writes `__type` first

**What changed** (#1249, fixes #1222). An error body writes `__type` first, then `CancellationReasons` or `Item`, then the message, as DynamoDB writes them (measured 2026-11-20). A cancellation reason writes `Code`, `Item`, `Message`. In 1.1.0, a build without the MongoDB backend, such as the WebAssembly build, wrote the members in name order, so `CancellationReasons`, `Item` and `Message` came before `__type`. A build with the MongoDB backend wrote `__type`, then the message, then `CancellationReasons` or `Item`, and wrote a reason as `Code`, `Message`, `Item`. The new order applies in every build.

**Who is affected.** A client that compares the raw bytes of an error body, or reads its members in order. A client that looks up the members by name sees no change. No catalog migration or configuration change is required.

### v1.2.0: a `B` value that does not decode gets the `SerializationException` text of DynamoDB

**What changed** (#1260). A request with a `B` value or a `BS` member that does not decode as base64 still gets a `SerializationException` with HTTP status 400. Its message is now the text that DynamoDB sends for the value, or no message. 1.1.0 sent `Start of structure or map found where not expected: invalid base64: ` and the error of the decoder. The new message depends on the length of the value in UTF-8 bytes:

- A value of 1 byte, such as `a`, gets `Buffer is too short for base64 encoding`.
- The value `==` gets no message.
- Any other value whose length is not a multiple of 4, such as `abcde`, gets `Base64 encoded length is expected a multiple of 4 bytes but found: <length>`.
- A value whose length is a multiple of 4, with each byte before the closing `=` characters in `[A-Za-z0-9+/]`, gets `Invalid last non-pad Base64 character dectected`, with the spelling of DynamoDB. `YR==` and `Y===` are examples.
- Every other value that does not decode, such as `!!!!`, gets no message.

This applies to a value in an item, a key, an expression attribute value and a PartiQL parameter, also inside an `M` or an `L`. The values that decode do not change, and neither does the stored data. Other `SerializationException` texts keep the prefix. An ImportTable line with such a value got `Invalid DynamoDB item at line N` in 1.1.0. Now it ends the reading of its file, as the entry for #1370 gives. The request answers HTTP 200, and the import ends `FAILED`.

**Who is affected.** A client, a test or an alarm that matches the 1.1.0 text. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server sends the 1.1.0 text again.

### v1.2.0: a request body with a JSON syntax fault gets a `SerializationException` with no message

**What changed** (#1261, fixes #1195). On a server, a request body that is not valid JSON gets HTTP 400 and `{"__type":"com.amazon.coral.service#SerializationException"}` with no message member. DynamoDB answers the bodies of #1195 in this way (measured 2026-11-19 and 2026-11-20). 1.1.0 also sent the message `Start of structure or map found where not expected: ` with the JSON parser's error text. The WebAssembly build still sends the message (#1471).

These bodies get the same answer from ExtendDB, where DynamoDB answers them in another way:

- bytes other than white space after a complete JSON value, which DynamoDB reads (#1008)
- a string with a byte that is not UTF-8, which DynamoDB answers with the message `malformed input around byte` and the byte offset when the request is signed (#1196)

**Who is affected.** A client that reads the message of this `SerializationException` finds none. No catalog migration or configuration change is required.

### v1.2.0: a request with an empty body goes to authentication first

**What changed** (#1265, fixes #1259). On a server, a request with an empty body gets the authentication error when its signature is missing or not valid, as DynamoDB answers. With no signature, the answer is `MissingAuthenticationTokenException`. Signed for an access key that does not exist, it is `UnrecognizedClientException`, and with a wrong secret it is `InvalidSignatureException`. A signed empty body still gets a `SerializationException` with no message.

1.1.0 checked the body before authentication. It answered an empty body with a `SerializationException` for every signature, with the message `Start of structure or map found where not expected: ` and the JSON parser's error text.

**Who is affected.** A client or a test that sends an empty body without a valid signature and matches the 1.1.0 error type. The HTTP status 400 does not change. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server answers such a request as 1.1.0 did.

### v1.2.0: RestoreTableFromBackup refuses a `TargetTableName` of another JSON type first

**What changed** (#1267, fixes #1246). A RestoreTableFromBackup `TargetTableName` that is neither a JSON string nor null gets `SerializationException` with the text `Start of structure or map found where not expected: TargetTableName`. DynamoDB answers such a value with SerializationException too. This answer comes before the checks of the value of `BackupArn` and of the overrides. A null `TargetTableName` is still an absent member.

1.1.0 read such a value as an absent member. It answered `1 validation error detected: Value null at 'targetTableName' failed to satisfy constraint: Member must not be null`, unless an earlier check of the request answered first.

**Who is affected.** A client or a test that sends a `TargetTableName` of another JSON type and matches the 1.1.0 error type or text. The HTTP status does not change. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server answers such a request as 1.1.0 did.

### v1.2.0: a batch over its table count also names the tables outside their counts

**What changed** (#1268, fixes #1233). A `BatchWriteItem` of more than 25 tables, or a `BatchGetItem` of more than 100 tables, got the table count clause alone. Such a request can also have a table with no request or key, or with more than 25 requests or 100 keys. The refusal now lists the table count clause first, then the faults of those tables, as DynamoDB answers it. A `BatchWriteItem` refusal adds one Map value clause for all such tables, and both of its clauses quote the whole request map (measured 2026-12-02). A `BatchGetItem` refusal adds a clause for each such table, at most 10 clauses with the table count clause among them (measured 2026-11-20). The header counts the clauses that the refusal lists.

**Who is affected.** A client that matches the text of these refusals. The change does not affect a request within the table count. No catalog migration or configuration change is required.

### v1.2.0: RestoreTableFromBackup checks the `IndexName` of each override entry before it reads the backup

**What changed** (#1225, fixes #1136, and #1273, fixes #1227). RestoreTableFromBackup checks the `IndexName` of each entry of `LocalSecondaryIndexOverride` and `GlobalSecondaryIndexOverride` before it reads the backup, as DynamoDB does. A bad name gets its constraint clauses at `localSecondaryIndexOverride.N.member.indexName` or `globalSecondaryIndexOverride.N.member.indexName`. A name shorter than 3 or longer than 255 characters gets the length clause, and a name outside the pattern gets the pattern clause. One ValidationException lists the bad names. The entries of `LocalSecondaryIndexOverride` come first, then those of `GlobalSecondaryIndexOverride`, each list in entry order. Once 10 constraints fail, the check takes no more names. It lists every clause of the name that brings the count to 10, so an answer that reaches the stop lists 10 or 11 clauses.

1.1.0 did not check these names. It read the backup first, so a restore of a backup that does not exist got `BackupNotFoundException` whatever the names were. With a backup that exists, a request that passed the earlier checks got `One or more parameter values were invalid: global secondary index <name> is not in the backup`, or the same text for a local secondary index.

**Who is affected.** A client or a test that sends a restore with a bad override `IndexName` and matches the 1.1.0 answer. For a backup that does not exist, the error type changes from BackupNotFoundException to ValidationException. For a backup that exists, the ValidationException keeps its type and gets the constraint clauses as its text. The HTTP status stays 400. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server sends the 1.1.0 answers again.

### v1.2.0: RestoreTableFromBackup answers an override of another JSON kind and the `BackupArn` of another account before a refused `TargetTableName`

**What changed** (#1284, fixes #1245). When the server refuses the `TargetTableName` of a RestoreTableFromBackup, it now answers two other faults first, as DynamoDB does. A top-level override member of another JSON kind gets `SerializationException`. The server reads two values of another kind with no error, so these are not answered first (#1106). These are a `ProvisionedThroughputOverride` list of two integers and a `BillingModeOverride` object whose one key is `PROVISIONED` or `PAY_PER_REQUEST` with a null value. A `BackupArn` of another account gets the answer of the cross-account check. That answer is `AccessDeniedException` for an account that the deployment does not hold, and the owner-only `ValidationException` for one that it holds. A name that the server accepts gets the same answer as before.

1.1.0 refused a `TargetTableName` outside the pattern before these two checks, with the constraint clauses at `targetTableName`. It checked a name of another length after them, at `tableName`.

**Who is affected.** A client or a test that matches the 1.1.0 error type or text. It sends a `TargetTableName` outside the pattern together with an override of another JSON kind or a `BackupArn` of another account. The HTTP status does not change. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server answers such a request as 1.1.0 did.

### v1.2.0: the console's styles come from a stylesheet, and its policy refuses inline styles

**What changed** (#1311). The console pages no longer carry `style` attributes or a `<style>` element. The styles are classes in a new file, `/console/assets/console.css`, which the server sends without a login, like the two script files. The Content-Security-Policy of the console pages now has `style-src 'self'`. The other directives are unchanged. Version 1.1.0 sends no Content-Security-Policy on the console. The pages look the same. In a dev-mode build, the page that refuses an unlisted host keeps its styles over plain HTTP, because the stylesheet request carries neither `Origin` nor `Sec-Fetch-Site`, and the guard serves such a request. The page loses its styles only when the stylesheet request carries `Sec-Fetch-Site`, as it does behind an HTTPS front end, because the guard then refuses the stylesheet too.

**Who is affected.** An operator whose reverse proxy or firewall lets only the two script files through under `/console/assets/` must also let `console.css` through, or the pages show without styles. A browser tab that was open before the upgrade keeps the old page until it reloads. No catalog migration or configuration change is required.

### v1.2.0: a `B` value without its full `=` padding decodes in an item, a key and an expression attribute value

**What changed** (#1313). ExtendDB now reads a `B` value or a `BS` member with its `=` padding left out or cut short, as DynamoDB does (measured 2026-11-21). It reads such a value in an item, a key and an expression attribute value. 1.1.0 refused it with `SerializationException`. The stored bytes are those of the padded value: `{"B": "YQ"}` and `{"B": "YQ="}` store `YQ==`, and `{"B": "YWI"}` stores `YWI=`. A value with bits past the last byte in its last character still gets `SerializationException`, such as `YR` with `Base64 encoded length is expected a multiple of 4 bytes but found: 2`.

A PartiQL parameter, BatchWriteItem and ImportTable still read a `B` value only with its padding, as DynamoDB does (measured 2026-11-21 and 2026-11-22). BatchWriteItem checks the padding only in the attribute values of each `PutRequest` `Item` and each `DeleteRequest` `Key` (measured 2026-12-02). There, a `B` without its padding now gets the length text beside a second type descriptor, and after an unknown type descriptor or a null. DynamoDB gives the same answers (measured 2026-12-03). 1.1.0 refused such a request with the text of the other fault. A fault of the wrong JSON type ahead of the `B`, also inside its value, keeps the answer of 1.1.0.

**Who is affected.** A client or a test that expects the refusal of such a value. The request now succeeds and stores the bytes of the padded value. No catalog migration or configuration change is required, and the stored data does not change. After a rollback to 1.1.0, the server refuses such a value again. Items that 1.2.0 wrote hold the same bytes as items written with the padded value.

### v1.2.0: the server reads a number with leading zeros in a request body as the plain number

**What changed** (#1344, fixes #1257). On a server, a request body can write a number with leading zeros, such as `01`, `-010` or `00.5`. The server reads it as the plain number, as DynamoDB does. The request gets the answer that the same body gets with the plain number. For example, on a table with two items, a Scan with `Limit` `01` returns 1 item.

1.1.0 answered such a body with a `SerializationException`, with the message `Start of structure or map found where not expected: ` and the JSON parser's error text.

**Who is affected.** A client or a test that sends a number with leading zeros and matches the 1.1.0 error. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server answers such a request as 1.1.0 did.

### v1.2.0: `init` and the SQLite development server check `EXTENDDB_ADMIN_USER` and `EXTENDDB_ADMIN_PASSWORD` as the management API does

**What changed** (#1347). `extenddb init` refuses an `EXTENDDB_ADMIN_USER`
that is not 1 to 64 letters, digits, `-` or `_`, and an
`EXTENDDB_ADMIN_PASSWORD` longer than 72 bytes, the bcrypt limit. These are
the checks the management API applies when it creates an admin. It also
refuses a value of either variable that is not valid UTF-8, where it was read
as unset before. The refusal names the variable and the rule, not the value.
`init` makes it after its check for an existing config file and before it
writes anything. An unset or empty variable is still no value, so the admin is
generated.

The SQLite server applies the same checks where it writes its admin row at
start, for an in-memory database and in a development build, and refuses to
start on a bad value. A start that finds its admin already in the database
writes no admin and checks neither variable, so it starts
as before whatever they hold.

Before this change both took any name, and for a password longer than 72
bytes stored a hash of the first 72 bytes only.

**Who is affected.** Scripts that run `init`, or start an in-memory SQLite
server or a development build on a database that has no admin yet, with a name
outside that set or a password over 72 bytes: shorten the password or change
the name. An admin that was created earlier with such a name or password still
exists and still signs in, and a development build that finds it still starts.
No catalog migration or configuration change is required.

### v1.2.0: an ImportTable line that cannot be read ends its file, and each line needs an `Item` member

**What changed** (#1370). Two changes apply to an ImportTable of `DYNAMODB_JSON`, and of `ION`, which uses the same reader. That reader takes only JSON lines of the form `{"Item": {...}}`, which ExtendDB writes for an export in either format. A file in Amazon Ion text starts each line with an Ion version marker such as `$ion_1_0`. Such a file therefore ends the import `FAILED` at line 1, with nothing imported.

- A line without an `Item` member, such as `{"pk": {"S": "J1"}}`, is no longer read as a bare item. 1.1.0 and earlier releases imported a file of such lines. Now the first such line ends the import of its file, so a file of bare lines imports nothing.
- A line that the import cannot read no longer fails the request. 1.1.0 and earlier releases answered HTTP 400 `ValidationException` with `Invalid JSON at line N` or `Invalid DynamoDB item at line N`, imported nothing and left the new table empty. Now the request answers HTTP 200. The items before the line stay imported, the line counts as one error, and the lines after it are not read. The `ImportTableDescription` reports `ImportStatus` `FAILED` with `FailureCode` `ItemValidationError`, and the server log gives the line number and the fault. Such a line is not a JSON object, has no `Item` member or holds a `B` value that is not padded base64. A line whose `Item` the reader cannot read, such as one with an unknown type descriptor, ends the file too.

Amazon DynamoDB reads a `DYNAMODB_JSON` file in the same way (measured 2026-11-22). The measured lines were not JSON, had no `Item` member, or held a `B` value that is not padded base64. The service kept the items before each such line and imported nothing from it or the lines after it. A line whose `Item` the reader cannot read was not measured. A line that is not UTF-8 still fails the request, as in earlier releases. The reader does not take a UTF-8 byte order mark at the start of a file as JSON. So the reading of such a file ends at line 1, and the import ends `FAILED`. No measured file started with a byte order mark.

**Who is affected.** A client that imports files of bare item lines, the form that earlier releases of the troubleshooting guide allowed: write each line as `{"Item": {...}}`. A client that finds a bad file from the HTTP 400 of ImportTable: read `ImportStatus`, `FailureCode` and the counts in the ImportTable response. No catalog migration is required. After a rollback to 1.1.0, a line that the import cannot read fails the request again with HTTP 400. The server also imports bare item lines again.

### v1.2.0: the server reads a number that ends in a point, or a minus sign alone, in a request body

**What changed** (#1372, refs #1343). On a server, a request body can write a number whose digits end in a point, such as `1.` or `-1.`, or a minus sign alone, `-`. The server reads the first as its digits and the second as 0, as DynamoDB does. The request gets the answer that the same body gets with the plain number. For example, on a table with two items, a Scan with `Limit` `1.` returns 1 item, and a Scan with `Limit` `-` gets the `ValidationException` of `Limit` `0`. Other number forms, such as `1e`, `-.` or `1.e`, still get a `SerializationException` (#1343). The WebAssembly build still refuses both forms (#1471).

1.1.0 answered such a body with a `SerializationException`, with the message `Start of structure or map found where not expected: ` and the JSON parser's error text.

**Who is affected.** A client or a test that sends such a number and matches the 1.1.0 error. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server answers such a request as 1.1.0 did.

### v1.2.0: `serve` reads foreground mode from `[server] foreground` and `EXTENDDB__SERVER__FOREGROUND`

**What changed** (#138). `extenddb serve` runs in the foreground when `[server] foreground = true` is in the configuration file or `EXTENDDB__SERVER__FOREGROUND` is `true`, `1`, `yes` or `on` (any letter case), as it does with `--foreground`: it does not daemonize, it logs to stderr, and it writes no PID file unless `--write-pid-file` is passed. The variable wins over the file. The flag turns foreground mode on whatever the file and the variable say; without the flag, they decide. The flag has no negative form, so `EXTENDDB__SERVER__FOREGROUND=0` is the only way to turn off a `true` from the file. An empty or other value of the variable stops `serve` at startup. The key defaults to `false`, so a deployment that sets neither runs as before.

**Who is affected.** A deployment that wants foreground mode without changing the command line, such as a container whose command the orchestrator fixes. An earlier release refuses to start with a configuration file that sets `server.foreground`, or with `EXTENDDB__SERVER__FOREGROUND` in its environment, and names the field in an `unknown field` error. Remove both before rolling back to one. A systemd unit with `Type=forking` needs the key unset or `false`, or `Environment=EXTENDDB__SERVER__FOREGROUND=0`; with foreground mode on, systemd times the start out and stops the server. No catalog migration is required.

### v1.2.0: on PostgreSQL, a TTL disable bounds its index drop's lock wait

**What changed** (#606). `UpdateTimeToLive` with `Enabled: false` drops the table's TTL index. The drop needs `ACCESS EXCLUSIVE`, and in 1.1.0 it waited with no timeout: behind a long reader, such as a table snapshot or an in-catalog backup, every later request on the table queued behind it until the reader finished. The drop now waits at most 1 s per attempt and retries for up to 5 s, so a reader stalls the table's other requests for at most 1 s at a time. The disable's answer changes in two ways:

- The call can take up to about 5 s longer while a reader holds the table. An `UpdateTimeToLive` that enables TTL on the same table during that wait waits for it.
- When the 5 s run out, the disable still answers 200 and logs `TTL index drop failed`. The index stays until the TTL worker's next pass (every 60 s) drops it, or an enable on another attribute replaces it. Until then, writes still evaluate the index's cast of the old attribute.

**Who is affected.** PostgreSQL deployments that disable TTL on tables with long readers. No catalog migration or configuration change is required. The other backends are not affected.

### v1.2.0: a LIMIT after a PartiQL write or EXISTS statement gets the syntax error

**What changed** (#1406, for #1400). A LIMIT after an UPDATE, a DELETE with a WHERE, an INSERT or an `EXISTS(SELECT ...)` statement gets `Statement wasn't well formed, can't be processed: Unexpected token after expression`, as DynamoDB answers. Earlier releases answered `Unsupported clause: LIMIT`, and `EXISTS can only be used in ExecuteTransaction write requests.` for an EXISTS statement in ExecuteStatement and BatchExecuteStatement. A SELECT that ends at its LIMIT gets `Statement wasn't well formed, can't be processed: Unexpected term`.

**Who is affected.** A client that matches the text of these refusals. No catalog migration or configuration change is required.

### v1.2.0: `DeleteTable` refuses a table that is already DELETING, and a DELETING table is described without seven members

**What changed** (#1411, fixes #602). Two answers change, as DynamoDB gives them (measured 2026-11-23 and 2026-11-30):

- On PostgreSQL and SQLite, a `DeleteTable` on a table that is already `DELETING` answers 400 `ResourceInUseException`, `Attempt to change a resource which is still in use: Table is being deleted: <name>`. v1.1.0 answered 200 with the table's description. When several `DeleteTable` calls on one table run at once, one answers 200. With a `control_plane_delay_seconds` below 1 (the default is 0.25), SQLite, and PostgreSQL with one shared database when no reader holds the table, remove the table in that first call, and the others answer `ResourceNotFoundException`. Otherwise (a delay of 1 or more, a separate PostgreSQL data database, or a PostgreSQL drop deferred by a reader) the table is `DELETING`, and the others answer this 400. MongoDB and Cassandra refuse it the same way: see the entry on requests during the `DELETING` window below.
- `DeleteTable`'s answer on every backend, and `DescribeTable` while a table is `DELETING`, no longer carry `KeySchema`, `AttributeDefinitions`, `CreationDateTime`, `WarmThroughput`, `GlobalSecondaryIndexes`, `LocalSecondaryIndexes` and `VectorIndexes`. v1.1.0 sent them. The other members stay, and `TableStatus` is `DELETING` in `DeleteTable`'s answer on every backend (Cassandra answered `ACTIVE` in v1.1.0). A table that is not `DELETING` is described as before.

**Who is affected.** A client or tool that reads `KeySchema`, `AttributeDefinitions` or `CreationDateTime` from the answer to `DeleteTable` or from a `DescribeTable` while the table is `DELETING` finds the member absent. A retry loop that treats a second 200 from `DeleteTable` as the sign that the delete is under way gets `ResourceInUseException`, and must treat it as the same sign or poll `DescribeTable` or `ListTables` until the table is gone. No catalog migration or configuration change is required.

### v1.2.0: a request refused in the authorization step counts in `UserErrors` and `RequestCount`

**What changed** (#1427). A request the server refuses in its authorization step now records `UserErrors` and `RequestCount` under the account and the operation, as a request the engine refuses does. The step refuses these requests before the IAM decision:

- a `TableName`, index name or ARN that breaks the naming rules
- a batch or transaction outside its count limits
- a malformed stream, backup, export or tag ARN
- a shard iterator the server cannot read
- a resource in another account

The IAM decision itself refuses with `AccessDeniedException`. 1.1.0 and earlier answered each of them with the same HTTP 400 and recorded no metric for it. A storage fault during the key lookup of that step records `SystemErrors` and `RequestCount`.

**Who is affected.** An operator who reads `UserErrors` or `RequestCount` from `/metrics` or the console sees the refused requests counted from this release. A client that sends a refused request shape in a loop raises `UserErrors` where 1.1.0 showed nothing. A request refused before the account is known still records no metric. Such a request has a missing or failed signature, an unknown operation or a body that does not parse. A throttled request still records the throttle metrics only. No catalog migration is required, and a rollback to 1.1.0 brings back the old counts.

### v1.2.0: a capacity figure below 1 is refused with the member and the value

**What changed.** On a `PROVISIONED` table, a `ReadCapacityUnits` or
`WriteCapacityUnits` below 1 is refused with Amazon DynamoDB's text, which
names each member below 1 and its value, as in `1 validation error detected:
Value '0' at 'provisionedThroughput.readCapacityUnits' failed to satisfy
constraint: Member must have value greater than or equal to 1`. This covers
`CreateTable` with a table `ProvisionedThroughput`, the table throughput of
`UpdateTable`, and the `ProvisionedThroughputOverride` of
`RestoreTableFromBackup`, which names
`provisionedThroughputOverride.<member>`. `CreateTable` names the members of
the table and of its global secondary indexes in one message, the indexes in
position order first, as
`globalSecondaryIndexes.<n>.member.provisionedThroughput.<member>`, and names
at most 10. 1.1.0 answered `One or more parameter values were invalid:
ReadCapacityUnits and WriteCapacityUnits must both be greater than or equal to
1 for table` (`for index: <name>` for an index), and `UpdateTable` answered
`...must each be at least 1` (#1147). A `GlobalSecondaryIndexOverride` below 1
on a restore whose table is `PROVISIONED` now gets the `CreateTable` text for
the restored definition, where 1.1.0 answered `for index: <name>`.
`UpdateTable`'s index `Create` keeps the 1.1.0 text.

**Who is affected.** Clients that read the text of this `ValidationException`.
The error type and the HTTP status do not change. No catalog migration is
required.

### v1.2.0: on MongoDB, a DELETING table keeps its tags for `aws:ResourceTag` until its catalog document goes

**What changed** (#604). On MongoDB, DeleteTable removes a table's tags and its catalog document in one transaction, as its last step. 1.1.0 removed the tags before the stream cleanup and the catalog delete, so for that part of the `DELETING` window, and after a DeleteTable that stopped there, a request whose policy reads `aws:ResourceTag` (DescribeTable, a second DeleteTable) found none of the table's tags when the server read them from storage. 1.2.0 finds them until the document goes. ListTagsOfResource is not affected: it answers `ResourceNotFoundException` for a table that is not `ACTIVE`, as in 1.1.0.

**Who is affected.** MongoDB deployments whose policies allow or deny on `aws:ResourceTag` for tables being deleted. No catalog migration or configuration change is required. PostgreSQL and SQLite already removed the tags and the catalog row together.

### v1.2.0: `SearchVectors` names a missing required member before a table name, an index name or a `ReturnConsumedCapacity` fault

**What changed** (refs #1461 and #1568). A `SearchVectors` body that lacks `TableName`, `IndexName`, `SearchVector` or `TopK` now answers 400 `ValidationException` with the message ``missing field `<member>` `` even when the table name or index name is malformed, or when `ReturnConsumedCapacity` is a string outside `NONE`, `TOTAL` and `INDEXES`. Before, the table name's pattern error or the `ReturnConsumedCapacity` enum error answered. A `ReturnConsumedCapacity` outside its set is now checked after the type errors, the `IndexName` length, a `SearchVector` of `[]` or over 4096 elements and a `TopK` below 1, and still before a `TopK` above 100, the `SearchVector` element types and the expression checks. So a wrong-typed member answers `SerializationException` and a `TopK` of 0 answers the `TopK` error ahead of it, as the service does (measured by a reviewer, us-east-1). A `ReturnConsumedCapacity` of `null` is read as left out, as the service does; it answered `SerializationException` before. On a build without vector search (for example MongoDB), a body that passes the read and carries a bad `ReturnConsumedCapacity` now answers "SearchVectors is not supported by this storage backend", where the enum error answered before.

**Who is affected.** A client that sends such a body and matches the old pattern or enum error text. No catalog migration or configuration change is required.

### v1.2.0: a key schema that names one attribute twice is refused

**What changed.** `CreateTable`, `ImportTable` and the global secondary index `Create` of `UpdateTable` refuse a key schema that names one attribute in two elements, with Amazon DynamoDB's text `The KeySchema contains multiple key attributes with the same name` (#1509). This covers a table key schema, a global secondary index key schema in `CreateTable`, an `ImportTable` `TableCreationParameters` key schema, and an `UpdateTable` index `Create`. A schema of exactly two elements with different key types on one name, in either order, is not refused by this rule and gets the answer it got in 1.1.0. 1.1.0 answered `Second KeySchemaElement is not a RANGE type` or the `Keys:` sentence for a table key schema that names one attribute twice. With each key attribute defined, 1.1.0 created a table whose global secondary index key schema names one attribute twice (`CreateTable`), and created such an index with an `UpdateTable` index `Create`, for example `[a HASH, b HASH, a RANGE]`. A local secondary index key schema that names one attribute twice, such as `[pk HASH, pk HASH]`, now gets the same text where 1.1.0 answered `Index KeySchema: The second KeySchemaElement is not a RANGE type`. Two other answers apply when the request has fewer `AttributeDefinitions` than the key schema has elements. A table key schema `[pk HASH, pk HASH]` with `pk` or with no definitions, a global secondary index `[g HASH, g HASH]` with only `pk` defined, and an `UpdateTable` index `Create` of `[g HASH, g HASH]` with `g` or with `[]` get `Invalid KeySchema: Some index key attribute have no definition`. An `UpdateTable` index `Create` of such a schema with no `AttributeDefinitions` member gets `One or more parameter values were invalid: AttributeDefinitions is not specified for index: <name>`. A table key with no definition is answered with the `Keys:` sentence before the repeated-name rule of a global or a local secondary index. `CreateTable` now answers a billing fault (a table or index `ProvisionedThroughput` that does not fit the billing mode) before a key with no definition and before an unused definition, where 1.1.0 answered the definition sentence first.

**Who is affected.** Clients that send such a key schema, and clients that read the text of this `ValidationException`. The error type and the HTTP status do not change. A table whose index already names an attribute twice keeps restoring from a backup, and no catalog migration is required.

### v1.2.0: `Query` reads a null `ExpressionAttributeNames` value as an empty name

**What changed** (#1520, part of it; Scan is not changed). `Query` reads a JSON null as an `ExpressionAttributeNames` value as an empty name, as DynamoDB does. A body with a null name takes the order of checks that a `Query` with a value it cannot read as one type already takes. These answers change on every backend:

- A null name alone answers `ValidationException` `ExpressionAttributeNames contains invalid value: Empty attribute name for key #a`, where 1.1.0 answered `SerializationException`.
- The empty name is reported last. Before it, in this order: an invalid `Select`, an invalid `ReturnConsumedCapacity` and a `Limit` below 1, reported together (a `Limit` of 0 answers `Value '0' at 'limit' ...`); the expression and non-expression parameter mix; the `ExpressionAttributeNames` key checks (an empty map, an invalid key, a key over 255 bytes), including a key written after the null; then the values. A fault in a value is worded `ExpressionAttributeValues contains invalid value: <reason> for key <placeholder>`: a number that is not a number, a duplicate or empty set, and the faults of an unreadable value. Each of these answered `SerializationException` in 1.1.0, or the bare numeric text for a number.
- A null name beside an unreadable value such as `{":z": {"S": "a", "X": "1"}}` answers the empty name text, where 1.1.0 answered `SerializationException`.
- With several empty or null names, the name reported is the first one in the order DynamoDB walks the map, which ExtendDB follows from the Java `HashMap` order of the names (a table sized from the map; the names of one bucket in the order written). It fits every body measured on DynamoDB: `{"#a": null, "#b": null}`, `{"#z": null, "#a": null}` and `{"#b": "", "#a": null}` name `#a`, `{"#c": null, "#b": ""}` names `#c`, `{"#a": null, "#e": null}` names `#a`, a map of 7 names with `#a` and `#z` null names `#z`, and `{"#b": null, "#d": null}` names `#d`. The answer depends on the member order for `#a` and `#e`, which share a bucket; a build without the MongoDB crate keeps the names sorted, so `#e` written ahead of `#a` answers `#a` there. It is a fit to those bodies, and another body can name another placeholder than DynamoDB does.
- With several bad numbers, the value named is the first by placeholder, which DynamoDB does not always name (`:z` with `bob` beside `:y` with `alice` names `:z` there and `:y` here). Beside a null name, the values that are not unreadable are visited in the order of the Java `HashMap` of the values, so the set fault in `:a` (a duplicate or empty set) beside bob in `:b` names `:b`, and bob in `:a` beside a duplicate `NS` in `:b` names `:b` too, as measured on DynamoDB (`Input collection contains duplicates for key :b`, 4 of 4 in both value orders).

Bodies that the issue did not name also change. A null name beside a body member of the wrong JSON type answers that member's `SerializationException`, for example `Limit` `"x"` and `ScanIndexForward` `"x"`. DynamoDB answers `SerializationException` for both, with its own text (`STRING_VALUE cannot be converted to Integer` and `Unexpected token received from parser`); the text difference is #1012. A null name beside `ConsistentRead` `"true"` answers the empty name text. All of them answered `SerializationException` with the null text in 1.1.0. Scan, GetItem, UpdateItem and BatchGetItem still answer `SerializationException` for a null name (#1662). A null name with no `KeyConditionExpression` (or `KeyConditions` only), with `ExpressionAttributeValues: {}` or with a `TableName` of 1 character answers the empty name, where DynamoDB answers another refusal for each; an empty string as a name already answered the empty name for those bodies before this change. A null name beside an `ExclusiveStartKey` that holds an empty value, such as `{"pk": {}}`, or a type descriptor the service does not know, such as `{"pk": {"X": "1"}}`, answers the starting key text (`The provided starting key is invalid: Supplied AttributeValue is empty, must contain exactly one of the supported datatypes`), as DynamoDB does. Before this change a build with the MongoDB crate (`serde_json/preserve_order`) could answer the null text first when the names were written before the start key. The same name written twice, once as null, is #1663.

**Who is affected.** A client that sends a null as an `ExpressionAttributeNames` value in a Query and matches the earlier text. No catalog migration is required.

### v1.2.0: on Cassandra, a contended write retries over a window that grows to 256 ms: UpdateItem up to 40 times, PutItem and DeleteItem up to 20 times

**What changed** (#878, #1541). On Cassandra, an UpdateItem that loses its version check to another writer on the same item, or finds the item held by another owner, sleeps a random time and tries again, up to 40 times. In 1.1.0 it tried again up to 20 times, and the sleeps were below a window that grew from 2 ms to 16 ms, 286 ms in all if every window were used. They are now below the window that PutItem and DeleteItem use, 4 ms doubling to 256 ms, 8,956 ms in all. PartiQL `UPDATE` and a TTL table take the same retries. PutItem and DeleteItem now try again up to 20 times, 21 attempts in all, where 1.1.0 made 9. Their 20 sleeps add up to 3,836 ms, where the 8 sleeps of 1.1.0 added up to 764 ms.

The higher counts come from #1541. A put or update on a TTL table now releases the item's claim with one more Paxos round after its batch, before it answers. It no longer clears the claim in the item's own batch. The claim is held through that round, so other writers on the item find it held more often. In a test, 50 writers sent 20 calls each to one item of a TTL table on one Cassandra node, with one SDK retry allowed. Per 1,000 calls, in three runs before #1541, three with #1541 and 9 attempts for PutItem and DeleteItem, and three with this release:

- PutItem answered `TransactionConflictException` to 13 to 38 calls before, 172 to 260 with 9 attempts, and 7 to 10 with this release.
- BatchWriteItem of that item and one other item returned UnprocessedItems for 11 to 39 calls before, 137 to 232 with 9 attempts, and 0 to 4 with this release.
- PutItem `attribute_not_exists` alternating with DeleteItem `attribute_exists` answered `TransactionConflictException` to 2 to 20 calls before, 23 to 36 with 9 attempts, and 0 with this release.
- UpdateItem `ADD` answered `TransactionConflictException` to no call in these nine runs. Its 99th percentile latency was 0.85 to 1.36 s before and 1.65 to 2.04 s with this release, which includes the Paxos round. With one writer, the median PutItem and `ADD` latency was 4 to 5 ms before and with this release.

Two things change:

- On a contended item one UpdateItem can now spend up to about 9 s asleep in the retries, plus the time of its 41 reads and writes, and one PutItem or DeleteItem up to about 3.8 s, plus the time of its 21. Under 1.1.0 the sleeps stopped at 286 ms and 764 ms. A BatchWriteItem spends one such budget per contended request, one request after another, so 25 contended requests can sleep up to about 96 s (25 x 3,836 ms), where 1.1.0 stopped at about 19 s (25 x 764 ms). These BatchWriteItem figures are arithmetic from the retry constants, not a measurement. Fewer calls run out of attempts, and the calls that succeed late raise the tail latency. Three runs before #1541 and three with this release ran in turn on one Cassandra node, with one SDK retry allowed. In each run, each of 50 writers sent 20 unconditional PutItem calls to one item of a TTL table. The 99th percentile latency of the calls answered 200 was 0.56 to 0.59 s before #1541 and 1.60 to 1.75 s with this release.
- A call that still runs out of attempts answers 400 `TransactionConflictException`, after up to about 9 s for UpdateItem or 3.8 s for PutItem and DeleteItem, plus the reads and writes. botocore does not retry that answer.

**Who is affected.** Clients that send many writes to one item on Cassandra, most of all on a table with TTL enabled. A client with a request timeout below about 9 s for UpdateItem, or about 4 s for PutItem and DeleteItem, can time out on a contended call that 1.1.0 answered sooner. No catalog migration or configuration change is required.

### v1.2.0: TransactGetItems and TransactWriteItems ignore unknown top-level members

**What changed** (#1579, closes #1535). TransactGetItems and TransactWriteItems now ignore every top-level member that is not part of the operation, as DynamoDB does (measured 2026-12-05 in us-east-1, each request twice). This includes a `TableName` of any type and a `TableName` sent twice. v1.1.0 refused such a request with 400 `SerializationException`; it now gets the answer of the same request without the member.

**Who is affected.** A client that sends an extra top-level member, such as a stray `TableName`, to these two operations. A request that v1.1.0 refused now succeeds. A request without such a member behaves as before. With throttling on, a stray string `TableName` that names a throttled table still draws that table's capacity and can be throttled against it (#1536). Measured on SQLite with a drained 1 RCU and 1 WCU table `hot` and an on-demand table `cold`: of 30 `TransactWriteItems` Puts on `cold`, each with `"TableName":"hot"`, 1 got 200 and 29 got `ProvisionedThroughputExceededException`, where v1.1.0 answered all 30 with `SerializationException`, and the same Puts without the member all got 200. No catalog migration or configuration change is required.

### v1.2.0: a PartiQL statement that repeats its first operand is refused

**What changed** (#1544). A PartiQL statement whose `WHERE` repeats the first operand of a comparison, `IN` or `BETWEEN` among the other operands is refused with `ValidationException` `The first operand must be distinct from the remaining operands for this operator or function; operator: <op>, first operand: [<path>]`, before the table is read. It covers `=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, `BETWEEN` and `NOT BETWEEN`, as in `a = a`, `a = @a`, `a IN <<a>>` or `a BETWEEN @a AND 2`, and a nested path such as `a.b = a.b` (printed `[a, b]`) or `a[0] = a[0]` (printed `[a, [0]]`). It applies to `SELECT` (on a table or an index), `UPDATE` and `DELETE`, in `ExecuteStatement`, `BatchExecuteStatement` (the refusal is the statement's own `ValidationError`) and `ExecuteTransaction` (the text follows `Validation failed in TransactStatements[<n>]: `). It also covers `contains`, `begins_with` and `attribute_type` called with the same path twice (`contains(a, a)`), with the function named in place of the operator. Where a statement has more than one fault, the first one written is reported: an operand an ordering operator refuses (`x > true AND a = a`, `size(x) > true AND a = a`, `x BETWEEN true AND 2 AND a = a`, `a BETWEEN a AND true`) keeps its own refusal, and a repeat written before it (`a = a AND x > true`) is reported instead. 1.1.0 ran such a `SELECT` (it returned the item) and applied an `UPDATE ... WHERE pk = 'a' AND a = a`; it refused a `DELETE` keyed `pk = pk`, a missing index and a `SELECT` in a batch, each with another text. A statement that another parse check already refuses (a number overflow, a missing `?` parameter, a `COUNT(*)` or `null` projection) keeps that refusal; an overflow in the `SET` of an `UPDATE` does not.

**Who is affected.** Clients that send a statement whose `WHERE` compares an attribute with itself. No catalog migration or configuration change is required.

### v1.2.0: `SearchVectors` answers `ValidationException` for a body without a required member

**What changed** (#1568, refs #1461). A `SearchVectors` body that lacks `TableName`, `IndexName`, `SearchVector` or `TopK` now answers 400 `ValidationException` with the message ``missing field `<member>` ``, as DynamoDB does (measured 2026-11-24 and 2026-12-05). With several members missing, the answer names the first in the order `IndexName`, `SearchVector`, `TableName`, `TopK`, as DynamoDB does for every combination (measured 2026-12-07). v1.1.0 answered 400 `SerializationException` "Start of structure or map found where not expected: missing field `<member>`". DynamoDB ends the message with ` at line L column N`, the position of the body's closing brace. ExtendDB does not add that suffix.

**Who is affected.** A client that catches `SerializationException` for a `SearchVectors` body with a missing member gets `ValidationException` after this change. A client that matches the full message text sees no position suffix. No catalog migration or configuration change is required.

### v1.2.0: the console's create forms move, and a user, group, role or inline policy cannot be named `.` or `..`

**What changed** (fixes #845). Two changes:

- The console serves the forms that create a user, a group and a role at `/console/accounts/{id}/new-user`, `/new-group` and `/new-role`. In 1.1.0 they were at `/console/accounts/{id}/users/new`, `/groups/new` and `/roles/new`, which hid the page of a user, group or role named `new`. Those paths now open that principal's page, or answer as for any missing name. A POST to an old path answers 405 and creates nothing.
- The management API and the console refuse `.` and `..` as the name of a user, group, role or inline policy, with 400 (the console shows the error on the form) and the message `<kind>_name must be 1-128 characters: alphanumeric, hyphens, underscores, dots, plus, equals, at, and not . or ..`. A browser resolves such a segment out of a URL, so the console could not open these principals' pages, and the delete button of an inline policy named `..` posted to the delete of the user, group or role that held it. Other names with dots, such as `...` or `a.b`, are accepted as before.

**Who is affected.** Bookmarks or scripts that open or post to the old create-form paths. A deployment that already holds a user, group, role or inline policy named `.` or `..` keeps it, and `extenddb manage`, which sends the raw path, still reads and deletes it. Do not delete an inline policy named `..` from the console in 1.1.0; use `extenddb manage delete-user-policy` (or `delete-group-policy`, `delete-role-policy`). To rename a principal, create it again under another name with its policies, group memberships and access keys, then delete the old one with `extenddb manage delete-user` (or `delete-group`, `delete-role`). No catalog migration or configuration change is required.

### v1.2.0: TransactWriteItems and ExecuteTransaction count the writes to an index in ConsumedCapacity

**What changed** (fixes #866). With `ReturnConsumedCapacity` set, a write transaction adds the units it writes to each global and local secondary index to `CapacityUnits` and `WriteCapacityUnits`, and under `INDEXES` lists them in `GlobalSecondaryIndexes` and `LocalSecondaryIndexes`. ExtendDB used to leave them out. Each member's index writes are rated as UpdateItem, PutItem and DeleteItem rate the same single-item write, from the member's old and new item.

Measured against Amazon DynamoDB (us-east-1, 2026-11-05) for two cases only, on small items (under 1 KB) and an index that projects all attributes: an Update that changes the key of the index, and an Update that changes only a projected attribute without changing the key. For one Update that changes the key of the index `gsi` on a table with one such index, ExtendDB used to answer `CapacityUnits` 2 with `Table` 2 and no index entry; it now answers `CapacityUnits` 4, `Table` 2 and `GlobalSecondaryIndexes.gsi` 2. Two Updates that change only a projected attribute, on such a table under `TOTAL`, used to answer 4 and now answer 6. A table with no index is unaffected. PostgreSQL, SQLite, MongoDB and Cassandra behave alike.

Not measured against the service: Put and Delete members, an item entering or leaving a sparse index, a `KEYS_ONLY` or `INCLUDE` projection, a local secondary index, and any item over 1 KB. On an item over 1 KB the table's units of an `Update` or `Delete` member still follow the size of its key, while the index units follow the size of the item, so the total differs from both the old answer and the single-item operation (a 3 KB item with a `gsi` key change gives `Table` 2 and `gsi` 6 as a transaction member, `Table` 3 and `gsi` 6 as an UpdateItem). Writes to a vector index are not added to a transaction's units.

**Who is affected.** Clients and billing tools that read `ConsumedCapacity` from a write transaction on a table with a secondary index see higher totals. No catalog migration or configuration change is required.

### v1.2.0: config file errors no longer quote the offending line, and `destroy` hides the MongoDB password

**What changed** (#1441). A TOML syntax error in the config file now reads `TOML syntax error at line N, column M: <kind> (the line is not shown)`, where 1.1.0 printed the line, which can hold a password or a connection string. A syntax error in a JSON, YAML or RON config file keeps the position 1.1.0 printed, and the kind for most errors (a YAML error that would repeat file text, and a RON error of a kind outside a short list, give only the position) and leaves out any text of the file; one in a file of any other format (JSON5, INI) reads `the file does not parse (the line is not shown)`. A password or connection string of the wrong type is refused without its value. `--extenddb-pass` that differs from the config file's password on Cassandra says `values redacted` and names neither. `extenddb destroy` prints the MongoDB connection string without its password.

**Who is affected.** Scripts that match the old text of these messages. No configuration or catalog change is required.

### v1.2.0: `init`, `verify` and `destroy` read the PostgreSQL connection string as `serve` does

**What changed** (#1620, #1786). The parser behind `init`, `verify` and `destroy` now reads the connection string as sqlx does on the `serve` path. The user information ends at the last `@`, so a password with an `@` that is not percent-encoded is read whole. A `password`, `host`, `port`, `dbname` or `user` query parameter replaces the part of the same name, and the query is no longer part of the database name. 1.1.0 read a query password into the database name that `init` creates and `verify` prints, and its errors quoted part of a password. An error about the connection string now names the fault and quotes no part of the string.

Other behaviour changes:

- A connection string with no user (`postgresql://host:5432/db`) is refused with `Connection string missing user`, unless a `user` query parameter supplies one. 1.1.0 refused it with `missing '@' separator`.
- The scheme is read as sqlx reads it: `POSTGRESQL://` and a string with leading spaces are accepted.
- A string with no host, no port or no database is still refused, although sqlx would use defaults. An empty `host`, `dbname` or `user` query value counts as missing.
- A raw `#`, `/` or `?` in the password is refused by `init` and `destroy`, as sqlx and `serve` refuse it: the URL ends the authority there, so the message names the part that is then wrong, such as `invalid port number`. 1.1.0 accepted only a raw `#` in `init` and wrote it back as `%23`. It refused a raw `/` and `?` in `init` with `Application password contains disallowed characters`, and its `destroy` read a string with a raw `#` or `/` without a refusal. Write a `#` as `%23`. `%2F` and `%3F` are still refused by `init` with the `disallowed characters` message, because the application password must hold only the characters that message lists. A raw `:` and `%3A` are refused by the same check.
- A raw `@` in the password works in `init`: the user information ends at the last `@`. 1.1.0 read everything after the first `@` as the host, so `init` failed with `Cannot connect to PostgreSQL at <text after the @>:<port>` (or with a `--pg-host` conflict).
- A password with an `@` before a `/` is not refused. The text after that `@` is read as the host, and the rest as the port and database, as sqlx reads it, and 1.1.0 did the same. `u:Zq7a@Qx8b:5432/Wy9c@127.0.0.1:1/d` is read as host `Qx8b`, and `verify` prints `Catalog database: Wy9c@127.0.0.1:1/d`.
- `init` writes an IPv6 host such as `[::1]` into the configuration in brackets, as sqlx reads it. 1.1.0 refused such a host. An address given without brackets (`--pg-host ::1`, or `host=::1` in the query) is put in brackets too.
- `init` and `destroy` refuse a string whose query holds an option they cannot carry into the connections they open or the configuration `init` writes: `sslmode`, `sslrootcert`, `sslcert`, `sslkey`, `application_name`, `options`, `hostaddr`, `statement-cache-capacity` and their aliases, or any key other than `host`, `port`, `dbname`, `user` and `password`. The message names the options and never a value. `verify`, `serve` and `encryption-key set-data-connection` use the string as written and accept it.

**Who is affected.** Deployments whose connection string holds a query parameter, an unencoded `#`, `/`, `?` or `@` in the password, or no user. With a string that holds a query option from the list above, remove the option, run `init` or `destroy`, and add it back. With a `password` query parameter, `init` now creates the catalog database named in the path, not one named after the query. With a `dbname` query parameter, it creates the database that `dbname` names, as sqlx reads it. No catalog migration is required.

### v1.2.0: on Cassandra, a request whose read times out answers 503

**What changed** (#1624). On Cassandra, a request whose read times out answers 503 `ServiceUnavailable` with `Service is temporarily unavailable`. 1.1.0 answered 500 `InternalServerError`. A Scan, and a Query that reads on past rows without an item, first read again with half the rows, down to one row (#1607). The change covers the requests that answer 503 for a read that no replica can run (#593). These are GetItem, BatchGetItem, Query, Scan, TransactGetItems, the PartiQL statements, ExportTableToPointInTime and the credential lookup of a signed request. PutItem, UpdateItem and DeleteItem change when the read before their write times out. TransactWriteItems changes when its read of the ClientRequestToken times out. A TransactWriteItems whose PREPARE read times out keeps its `ValidationError` cancellation reason, and the message of that reason loses its `Internal error: ` prefix. BatchWriteItem returns such a request in `UnprocessedItems`, and a batch that applied none of its requests answers 503. In BatchExecuteStatement, a statement whose read times out gets the `TransactionConflict` entry of a statement that answers 503, where 1.1.0 gave it a `ValidationError` entry. A read that a replica fails, such as a read past too many deleted rows, still answers 500. A request that fails on a write, or on a read after it changed state, still answers 500, because its write can have applied. ExportTableToPointInTime can answer 503 after it wrote part of its file. Before it answers, it tries to delete the file, and an error in that deletion does not change the answer. A TransactWriteItems answers 500 once its ledger row is COMMITTING. UpdateTable, UpdateTimeToLive, DescribeTimeToLive, the stream requests, and the backup and restore requests still answer 500 when one of their reads times out. The IAM reads of the authorization, the management requests and ListTables also still answer 500.

**Who is affected.** Clients, alarms and dashboards that read the status of answers from a Cassandra deployment whose reads time out. The AWS SDKs retry both 500 and 503, so a client sees the new code only once its retries end. The background jobs handle the error as they handle a 500. The TTL audit logs a warning for the table and tries again at its next pass, 6 hours later. The TTL backfill tries again from its saved position every 60 seconds. No Cassandra job calls the table size refresh. No catalog migration or configuration change is required. The other backends are not affected.

### v1.2.0: ImportTable answers 500 for a transient storage error after it created its table

**What changed** (#1624). On every backend, ImportTable answers 500 `InternalServerError` instead of 503 `ServiceUnavailable` for a transient storage error after it created its table. By then the table exists, so a retry of the same ImportTable would not find the same state. Other errors after the CreateTable keep their answers. A table that another client deleted still answers 400 `ResourceNotFoundException`, and an item the backend refuses still answers 400 `ValidationException`.

**Who is affected.** Clients, alarms and dashboards that read the status of ImportTable answers on SQLite, MongoDB or Cassandra. The PostgreSQL import path raises no transient storage error after the CreateTable. No catalog migration or configuration change is required.

### v1.2.0: `catalog-check` opens no PostgreSQL connection on the other backends

**What changed** (#1637). On a backend other than PostgreSQL, `extenddb catalog-check` opened a PostgreSQL connection with the backend's connection string before it ran its checks. On Cassandra that string is `user:password@hosts/prefix` since v0.1.15, with the role name and the password percent-encoded. When the role name starts with a letter and has only letters, digits, `-` and `.`, the PostgreSQL client read the role name as a URL scheme. The default role name `extenddb` is such a name. The client then sent the password, the contact points and the keyspace prefix as the database name. It sent them to the endpoint that `PGHOST` and `PGPORT` name, else to a `.s.PGSQL.5432` socket in `/var/run/postgresql`, `/private/tmp` or `/tmp`, else to `localhost:5432`. With `PGPORT` set, the socket name has the port of `PGPORT`. When that endpoint declined SSL, the password went in clear text. When a PostgreSQL server admitted the client, the command printed the password in a `database "..." does not exist` error, and the server wrote that line to its log. A server whose `log_line_prefix` has `%d` also wrote the password to its log when it refused the client. With no endpoint, the command exited 1 after 30 s with `pool timed out while waiting for an open connection`. A `+` in the role name became `%2B`, so the client stopped with `relative URL without a base` and opened no connection. On MongoDB the client sent the user and the password of the connection string to the host and port of the string. For a string without a port, such as a `mongodb+srv://` string, it used the port of `PGPORT`, else 5432. The client also printed each option of the string that it did not use, with its value, in a `WARN` line. Now the command opens a PostgreSQL connection on PostgreSQL only. On another backend it first reads the catalog status as `verify` does. It refuses a catalog that no `init` created with the message that `verify` prints, and exits 1. Then it prints `NOT RUN` and the reason under each check that does not run. The two data table checks do not run when the backend does not compare its data relations with the catalog. No backend other than PostgreSQL does that yet. The two catalog entry checks do not run on another backend. With no issue found, the last line is `=== 0 issue(s) found; 4 check(s) did not run ===` and the exit code is 0. On PostgreSQL the output and the exit codes do not change.

**Who is affected.** Cassandra, MongoDB and SQLite operators who run `catalog-check`, and scripts that read its exit code. Check the role name of each Cassandra deployment that ran `catalog-check`. If the name starts with a letter and has only letters, digits, `-` and `.`, the command sent the role's password to a PostgreSQL endpoint. Change the role's password. For a role name with another character, `+` included, the command stopped with `relative URL without a base` and sent nothing. If a PostgreSQL server answered, its log can hold the password. A server that admitted the client wrote it in a `database "..." does not exist` line. A server whose `log_line_prefix` has `%d`, as the Debian and Ubuntu packages set it, wrote it in each line that it logged for the connection. When the server admitted the client, the saved output of `catalog-check` also holds the password, in a `database "..." does not exist` line. Delete those lines. On MongoDB, the command sent the password only to a PostgreSQL server, or a program that acts as one. It sent it to the host and port of the connection string. For a string without a port, that was the port of `PGPORT`, else 5432. If such a server can listen there, change the password. If the connection string has a secret in an option, for example `tlsCertificateKeyFilePassword`, the command printed that value in a `WARN` line. Delete that output and change the secret. No catalog migration or configuration change is required.

### v1.2.0: a GSI built over existing items leaves out an item whose key for it is empty or of another type

**What changed** (#1679). An item written before a GSI exists can hold an index key attribute as an empty string or binary, or as a value of another type than the index declares. DynamoDB leaves such an item out of the index when UpdateTable adds the GSI, and when RestoreTableFromBackup builds the index of a restored table, which still holds every item (measured 2026-12-10). The SQLite backfill and restore, and the PostgreSQL restore, now leave it out as well. In 1.1.0, the SQLite backfill and restore and the PostgreSQL restore indexed an item whose key was empty or a scalar of another type, so an index Query for the string `"5"` could return an item whose key is the number 5. On SQLite, UpdateTable answered `InternalServerError` when a key was not a string, number or binary value (a boolean, a list or a set) or when a sort key had another type than declared. On PostgreSQL, the restore of such a table failed and removed its target. MongoDB already left such items out. Cassandra is not covered: its backfill of such an item fails and the index stays `CREATING` (measured 2026-12-10), which stays open under #1679.

**Who is affected.** A client that reads a GSI that was added to a table with such items, or that was restored from a backup of one. An index built before the upgrade keeps the rows it holds. A paginated Scan or Query of such an index can be refused on a later page with `ValidationException` "One or more parameter values were invalid: Type mismatch for Index Key g Expected: S Actual: N IndexName: gsi1" (with the index's own names and types), because the `LastEvaluatedKey` of the page before ends on such a row. Deleting the GSI and adding it again, or restoring the table again, rebuilds the index without these rows. No catalog migration or configuration change is required. After a rollback to 1.1.0, a new backfill or restore indexes such items again.

### v1.2.0: a request runs to its end when its client closes the connection

**What changed** (#1685, #1632). The server runs each request on a task of its own, so a client that closes the connection, or whose read times out, before the answer no longer stops the request part way through. A BatchWriteItem whose client left stored only the items written before that point (measured on SQLite: 1 to 6 of 25; every backend writes a batch's items one at a time), and of 1000 PutItem calls whose clients left at once 474 were written on SQLite and 995 on PostgreSQL. On Cassandra a PutItem or UpdateItem stored its base row and, if the client had gone, never wrote the item's GSI rows and stream record, a DeleteItem could be lost whole, and a request holding a TTL claim left the key unwritable for up to 120 s. These requests now finish, as DynamoDB finishes a request it has received, and the answer is discarded when nobody reads it.

At most 4096 requests run at once; a request beyond that waits for a slot, for up to the request timeout (`server.request_timeout_secs`), and is then answered `ServiceUnavailable` "The server is busy. Retry the request."; `/health` answers without a slot. On shutdown the server waits up to 30 s for the requests still running after its 5 s connection drain, and keeps its serving registration, to expire by itself, while one may still run; `extenddb stop` now waits up to 106 s.

**Who is affected.** Clients with short read timeouts or that cancel requests, and container deployments: a container runtime's stop grace period needs to be at least 106 s, or the runtime kills the server while it waits for its requests or stops its workers. The repository's compose files set `stop_grace_period: 110s`. No catalog migration is required.

### v1.2.0: the PostgreSQL connection string is shown with its password hidden in every form

**What changed** (#1691). `extenddb serve` prints the PostgreSQL connection string in its `storage:` line, its startup log line and its refusals, and `migrate` prints it in its `Catalog:` line and its errors, with the password hidden. Before, only a user information password was hidden, from the last `:` before the first `@`: a password holding `@` or `:` was printed in part (`postgresql://u:pa:***@h/d` for the password `pa:SECRET`), the value of a `password` query parameter was printed (`postgres:///d?host=/tmp&password=X` as written), and a string that is not a URL was printed as written.

The string is now shown as the PostgreSQL driver reads it: without its tabs, line feeds and carriage returns, and without the C0 controls and spaces at either end. A string of the form `scheme://...`, of any scheme, is read as a URL:

- The user information ends at the last `@` before the first `/`, `?` or `#` after `//` (or `\` for a special scheme such as `http`), and the password, from the first `:` of the user information to that `@`, is shown as `***`, whatever characters it holds. When no `@` stands before the first `/`, `?` or `#`, a `:` there outside an IPv6 literal, or the last `:` before the first `@`, may start a password that holds a raw `/`, `?` or `#`, so everything from the earlier of the two to the last `@` is shown as `***`; the host can be hidden with it.
- A `password` or `sslpassword` query parameter (any case, percent-encoded or not) is shown as `***` together with the rest of the string, since an unencoded value may hold `&`.

Any other string, the libpq `key=value` form (`host=... password=...`) included, is shown as `***`. The driver refuses most such strings.

This note covers the lines ExtendDB prints itself. The driver's warning about query parameters it does not read is covered by #1784.

**Who is affected.** Operators who read the startup line or the log. No catalog migration or configuration change is required.

### v1.2.0: `CreateTable` refuses a provisioned table's global secondary index without throughput

**What changed** (#1692). A `CreateTable` of a `PROVISIONED` table, or of a table with no `BillingMode`, whose global secondary index carries no `ProvisionedThroughput` now gets `ValidationException` with DynamoDB's text `One or more parameter values were invalid: ProvisionedThroughput is not specified for index: <name>`, naming the first such index in the request. 1.1.0 created the table. A `WarmThroughput` or `OnDemandThroughput` on the index does not stand in for the throughput. Among the checks ExtendDB makes, the refusal comes where DynamoDB puts it. It comes after the table's key schema, its local secondary indexes, the member constraints of a vector index, an undefined table key and the faults of an index listed earlier. It comes before the faults of the index it names, an unused attribute definition, a repeated index name, the index count and the stream specification. DynamoDB also reports six faults first that ExtendDB does not check: a table `OnDemandThroughput` on a `PROVISIONED` table, an attribute defined twice, a `ResourcePolicy` that is not JSON, an unknown `TableClass`, an `SSESpecification` disabled with a `KMSMasterKeyId`, and more than 20 `NonKeyAttributes` on one index. ExtendDB answers the throughput sentence for those. A request with one of the later faults beside the missing throughput gets the throughput sentence where 1.1.0 answered the other fault.

**Who is affected.** Clients that create a provisioned table with a global secondary index and leave out the index's throughput. Such a table created by 1.1.0 keeps working, and its backup restores with the index taking the table's throughput. No catalog migration or configuration change is required.

### v1.2.0: UpdateTable refuses an index Create with more than 8 key schema elements, and answers its index rules in DynamoDB's order

**What changed** (#1693).

- An `UpdateTable` that carries `AttributeDefinitions` and a `GlobalSecondaryIndexUpdates` `Create` whose `KeySchema` has more than 8 elements answers 400 `ValidationException` `1 validation error detected: Value '[...]' at 'keySchema' failed to satisfy constraint: Member must have length less than or equal to 8`, before the table is read, as DynamoDB does. Earlier releases created such an index on an existing table.
- The index name, Create throughput and empty Create key schema rules of every element answer before any other index rule, so an element with two actions and a bad index name answers the name rule. The stream rules (`StreamEnabled` without a view type, a disable with a view type) and the table `WarmThroughput` rule answer after the index rules and after the billing mode and table throughput rules, as DynamoDB does.
- The index checks of an `UpdateTable`, and the merge of its `AttributeDefinitions` into an existing table's, no longer grow with the square of the request. A request of 50,000 keys and 50,000 definitions answers in about 0.1 s where it took about 7 s; requests up to the 16 MiB body limit of many index actions or many definitions answer in about a second or less.

**Who is affected.** A client that creates an index of more than 8 key schema elements through `UpdateTable` now gets `ValidationException`. An index that an earlier release created that way stays on its table after the upgrade. A client that sent one of the requests above with two faults gets the other fault's sentence. No catalog migration or configuration change is required.

### v1.2.0: on Cassandra, reads of a key a TransactWriteItems holds answer as the service does

**What changed** (fixes #1703 and #1495). While a TransactWriteItems is between its PREPARE and its commit point, GetItem, BatchGetItem, Query, Scan and PartiQL `SELECT` of a key it writes answer the committed image: no item for a key the transaction creates, and the stored item for a key it changes. ExtendDB used to return the transaction's new item for a Put of a new key, and an item holding only the key for an Update, a Delete or a ConditionCheck of a new key, before the transaction committed, and after a cancelled transaction whose rollback stopped, until the recovery worker removed it. Once the transaction's commit point has passed, every member reads as the transaction writes it, also while its members are still being written, and also when the commit stopped after some members and recovery has not yet finished it. ExtendDB used to answer the earlier image for the members not yet written, so a read could show one member of a transaction and miss another.

A Query or Scan returns a key a transaction holds as the item it reads as, and counts it as any other item. Before the commit point, that is the stored item; after it, the transaction's item for a Put or an Update. A key with no item to return is passed over and takes no unit of `Count`, `ScannedCount` or the `Limit`: before the commit point, and after a cancelled transaction whose rollback stopped, a key the transaction creates; after the commit point, a key the transaction deletes. A PutItem with `attribute_not_exists` on the key answers `TransactionConflictException` "Transaction is ongoing for the item" at once, as Amazon DynamoDB does, where it used to answer `ConditionalCheckFailedException`: with the transaction's item as the old image for a key the transaction creates, and with the stored item for a key that holds one. A GSI added with UpdateTable leaves out a row a transaction's PREPARE planted.

**Who is affected.** Clients on the Cassandra backend that read keys while transactions write them, or send a conditional PutItem to such a key. A read of a key under a transaction's marker reads the transaction's ledger entry as well. No catalog migration or configuration change is required.

### v1.2.0: ListBackups lists the `BackupType` values in DynamoDB's order when it refuses a value

**What changed** (#1727). A `ListBackups` request with a `BackupType` outside its set still gets a `ValidationException` with HTTP status 400. The message now ends `Member must satisfy enum value set: [ALL, AWS_BACKUP, USER, SYSTEM]`, the order DynamoDB lists (measured on 2026-12-08). 1.1.0 listed the values as `[USER, SYSTEM, AWS_BACKUP, ALL]`. The values that are accepted do not change.

**Who is affected.** A client or a test that matches the full text of this message. No catalog migration or configuration change is required.

### v1.2.0: a FAILED or DELETED backup row goes only after its prefix's deletion

**What changed** (#1728). A server stopped mid-write (killed, or exiting without waiting for its writes) leaves an entry that store listings do not show under the backup's prefix: a `.put-<uuid>.tmp` file and its directories on a filesystem store, an in-progress multipart upload on S3. The reconciler used to remove a FAILED or DELETED row once its prefix listed nothing and its retention had passed, and left such an entry with no row naming it. It now deletes the prefix, those entries included, before it removes the row. A deletion that fails or does not finish keeps the row for the next cycle. A kept FAILED row stays in `extenddb backup list --failed` (a kept DELETED row is not listed there). A deletion that fails logs one error line each cycle, and `extenddb backup purge --confirm` exits 1 while the prefix cannot be deleted; a deletion that does not finish logs a warning and ends the duty for that cycle. Client answers do not change: a FAILED backup is `BackupNotFoundException` before and after.

**Who is affected.** Deployments with a configured backup store. The change stops new leftovers only: entries an earlier release left under prefixes whose rows it already removed stay, and neither `backup sync` nor `backup purge` reaches them. To find them on a filesystem store, list the `.put-*.tmp` files under the store root (`find <root> -name '.put-*.tmp'`) and remove those under a backup prefix that `extenddb backup list` and `extenddb backup list --failed` do not name, with the servers stopped; on S3 the bucket's `AbortIncompleteMultipartUpload` lifecycle rule removes the uploads. During a rolling upgrade, a server of an earlier release that shares the catalog still removes rows without the deletion. No catalog migration or configuration change is required.

### v1.2.0: a restore from an in-catalog backup reports `ItemCount` 0 and `TableSizeBytes` 0 at `ACTIVE`

**What changed** (#1731). A table restored from an in-catalog backup goes `ACTIVE` with `ItemCount` 0 and `TableSizeBytes` 0 in `DescribeTable`, as a store-backed restore already did and as DynamoDB reports a restored table. 1.1.0 reported the number of items copied, and on PostgreSQL, SQLite and Cassandra a non-zero size. The in-catalog copy restores Cassandra's own backups, every backup written with `kind = "disabled"` on any backend, every backup written without a `[backup.store]` section on PostgreSQL, MongoDB, Cassandra or in-memory SQLite (on file-backed SQLite a missing section is a filesystem store at `backups/` beside the database file, so those backups are store-backed unless that default root fails its check at startup), and an in-catalog backup that an earlier release wrote before a store was configured, restored after the upgrade. Only the table-level counts change: index `ItemCount` and `IndexSizeBytes` were 0 before and are 0 now. On PostgreSQL and SQLite the table size refresh, which runs every 300 s, rewrites both figures from the restored rows. MongoDB and Cassandra have no such refresh, so on those backends the restored table keeps reporting 0 and 0, as every other table there does. On Cassandra a backup of a restored table now reports the size of the items it holds: a 200-item restore with 150 items deleted afterwards was backed up with `BackupSizeBytes` 6,600, where 1.1.0 reported the restore's stale 26,290. A table that 1.1.0 restored on MongoDB or Cassandra keeps the `ItemCount` 1.1.0 wrote, and on Cassandra its `TableSizeBytes` too: neither backend refreshes the counts, and no migration resets them. A Cassandra backup of such a table keeps reporting that size while it is larger than the size of the items, because a Cassandra backup takes the larger of the two.

**Who is affected.** A client or script that reads `ItemCount` right after a restore to check that every item arrived must count with a `Scan` (`Select` `COUNT`) instead, as it must on DynamoDB. No catalog migration or configuration change is required.

### v1.2.0: UpdateContinuousBackups looks up the table before it refuses an enable

**What changed** (fixes #1734). An UpdateContinuousBackups that enables point-in-time recovery is authorized as a disable is, and is refused only once its table is found. A table that does not exist gets `TableNotFoundException` `Table not found: <name>`, as DynamoDB answers and as DescribeContinuousBackups and a disable already did. A caller whose policies do not allow `dynamodb:UpdateContinuousBackups` on the table gets `AccessDeniedException`, and a table ARN in another account gets the answers a disable gets. A `TableName` outside the model's constraints gets the constraint text at `tableName`. An enable on a table that exists still gets `ContinuousBackupsUnavailableException` `Point-in-time recovery is not supported by this storage backend`.

`RecoveryPeriodInDays` is now checked, before the table lookup, with DynamoDB's texts. A string, boolean, list or map gets `SerializationException` (for example `STRING_VALUE cannot be converted to Integer`) once the request is authorized and its `TableName` passes the name and ARN checks. A number is read as DynamoDB reads it: a fraction is truncated toward zero and a value outside the 32-bit signed range takes the nearest end of that range. A value then below 1 or above 35 gets `1 validation error detected: Value '<n>' at 'pointInTimeRecoverySpecification.recoveryPeriodInDays' failed to satisfy constraint: Member must have value greater than or equal to 1` (or `less than or equal to 35`), where `<n>` is the value as read, in one message with a missing `PointInTimeRecoveryEnabled` when both apply. A disable that gives a number within the range gets `Invalid Request: Cannot specify RecoveryPeriodInDays when disabling point-in-time recovery.` A null `RecoveryPeriodInDays` is taken as absent.

A refused enable is no longer logged at WARN as "Point-in-time recovery refused"; that line is now written for a restore only. A refused enable is recorded in the request metrics as an engine error, with the request's table as the table dimension, where it was recorded without a table.

Before this change the server refused every enable after authentication and before authorization, with `ContinuousBackupsUnavailableException`, whatever the caller's policies, the table name, the table's existence or `RecoveryPeriodInDays`. It ignored `RecoveryPeriodInDays` on every request.

**Who is affected.** A client, a test or an alarm that expects `ContinuousBackupsUnavailableException` for an enable on a missing table, from a caller without permission, or with a malformed `TableName` or `RecoveryPeriodInDays`; a client that disables recovery with a `RecoveryPeriodInDays`; and an alert on the "Point-in-time recovery refused" log line for enables. No catalog migration or configuration change is required. After a rollback, the server answers every enable with the refusal again.

### v1.2.0: an empty `FilterExpression` or `ConditionExpression` is refused

**What changed** (#1747). An empty `FilterExpression` on `Query` and `Scan`, and an empty `ConditionExpression` on `PutItem`, `UpdateItem`, `DeleteItem` and the `Put`, `Update` and `Delete` actions of `TransactWriteItems`, answer 400 `ValidationException` `Invalid FilterExpression: The expression can not be empty;` (or `ConditionExpression`), as DynamoDB does. `PutItem`, `UpdateItem` and `DeleteItem` add the prefix `1 validation error detected: `. Earlier releases read the empty member as absent. On a table that exists they served the request, and the writes changed the item. On a table that does not exist `Scan` and the writes answered `ResourceNotFoundException`; they now answer the `ValidationException`. The empty member also counts as an expression parameter beside `Expected`, `AttributesToGet`, `AttributeUpdates`, `ConditionalOperator`, `QueryFilter` and `ScanFilter`. An empty filter is reported ahead of an invalid `Select`, except when a value in `ExpressionAttributeValues` has no type DynamoDB reads, where the `Select` comes first. For a caller the policy denies, an empty filter beside an invalid `Select` still answers a `ValidationException` ahead of the IAM decision, now with the empty filter's text; that order was not measured on DynamoDB, because a principal with a restricted policy was not available.

**Who is affected.** A client that sends the member as an empty string to mean no filter or no condition gets the refusal and must leave the member out. A `TransactWriteItems` that ran with an empty condition before the upgrade and is retried with the same `ClientRequestToken` after it gets the `ValidationException`, not the earlier result. No catalog migration or configuration change is required.

### v1.2.0: an index read with key info older than the table answers for the table the catalog has

**What changed** (#1770, refs #655). A `Query` or `Scan` with `IndexName`, an `ExecuteStatement` that reads an index, and a `BatchExecuteStatement` statement that reads an index can hold key info that is older than the table. The key info was read just before a `DeleteTable`, or before a `DeleteTable` and a `CreateTable` of the same name. The key-info cache of one server can also keep it while another server deletes the table or creates it again. 1.1.0 answered such a read with 400 `ValidationException` `The table does not have the specified index: <name>` (`The table does not have the specified index` for PartiQL), also for an index that the table has. Now:

- When the catalog has no table of that name, or has a new table that is `CREATING`, the read answers 400 `ResourceNotFoundException` `Requested resource not found`. In `BatchExecuteStatement` the statement answers the error `ResourceNotFound`. A projected call (`COUNT(*)`) keeps its own refusal.
- When the catalog has a new `ACTIVE` table under the name, a `Query`, a `Scan` and an `ExecuteStatement` run once more with the key info of the new table, and are authorized with it. They read the index of the new table, or answer the index refusal when the new table has no index of that name.
- When the catalog read that decides the answer fails, the read answers 500 `InternalServerError` or 503 `ServiceUnavailable`, not the index refusal.

DynamoDB answered 500 `InternalServerError` for an index of a deleted table, and for the table, from 3 s before to about 21 s after `DescribeTable` stopped finding it, and `ResourceNotFoundException` after that (us-east-1, 2026-12-09, two tables). ExtendDB answers `ResourceNotFoundException` at once.

On Cassandra, a read during a `DeleteTable` can still answer the index refusal. `DeleteTable` there removes the index rows before the table row. This stops when `DeleteTable` marks the table before it removes the rows (#598).

**Who is affected.** A client that reads `The table does not have the specified index` as the sign that a table was deleted or created again gets `ResourceNotFoundException` or the answer of the new table. No catalog migration or configuration change is required.

### v1.2.0: the warning about PostgreSQL connection string parameters the driver does not read no longer shows their values

**What changed** (#1784). The PostgreSQL driver logs each query parameter of the connection string that it does not read, with its value, at WARN: `ignoring unrecognized connect parameter key=... value=...`. The driver reads `password` and no other secret key, and it matches keys case-sensitively, so the line showed the value of an `sslpassword` or a `Password` parameter, and the part of a query password after a raw `&`, which it reads as the next key. Before this change the line came from `serve` (on standard error, or in syslog for a daemon), `migrate`, `verify`, `catalog-check`, `backup`, `settings` and `encryption-key`, at the default log level, next to a `storage:` or `Catalog:` line that shows the same value as `***`. Every log output of the binary now drops that line, whatever `log_level` and `sqlx_log_level` say. ExtendDB logs its own warning instead, with no value: `The PostgreSQL connection string has query parameters the driver does not read, so they have no effect: ssl_mode and 1 other parameter(s). Check their spelling, for example sslmode.` A key is named only when it is a libpq or driver parameter name, in any case and with or without `-` and `_` (such as `ssl_mode`, `SSLMode`, `sslpassword` or `connect_timeout`), and has a non-empty value. Any other key is only counted, because it can be part of a password. Each command logs the warning once. Every command other than `serve` writes it to standard error, so the standard output of `manage`, which loads the configuration but connects to no database, holds only its JSON answer. The data database connection string the catalog holds gets the same warning, under its own name (`The data database connection string the catalog holds has ...`), from `encryption-key set-data-connection` and from each command that reads it back: `serve`, `verify`, `migrate` and `catalog-check`. `serve` also prints it in its startup banner and logs it again once its own log is set up.

**Who is affected.** A log monitor that matched `ignoring unrecognized connect parameter` must match the new text. The driver still ignores such a parameter. No catalog migration or configuration change is required.

### v1.2.0: two export warnings write the path escaped

**What changed** (#1793). `ExportTableToPointInTime` logs a warning when the server cannot sync the directory of an export file, and another when it cannot remove the file of a failed export. Both warnings held the path as it was. They now hold it in its Debug form, so the text log format writes the path in quotes, with control characters such as line feed and escape escaped. In the JSON log format, `path` now holds that Debug form, so the string carries quotes and backslash escapes inside it.

**Who is affected.** Operators who read these two warnings with a script see `path` quoted. No catalog migration or configuration change is required.

### v1.2.0: on MongoDB, a restore's index backfill writes no row once the index is ACTIVE

**What changed** (#1815). On MongoDB, two servers on one catalog can both run the index backfill of a restore. A server whose batch was delayed past the moment the other server turned the restored table `ACTIVE` used to insert the index rows it had computed, so an item whose index key a client had changed in between kept a row under its old key, and a Query on the index returned it there. A restore batch now writes its rows in one transaction that writes nothing once the index is `ACTIVE`, and the catalog document of each restored index gains a `restore_batches` counter.

**Who is affected.** Deployments that run more than one server on one MongoDB catalog. A server of an earlier release on that catalog still writes its batches without this check, so the old hazard remains until every server on the catalog runs this release. No catalog migration or configuration change is required.

### v1.2.0: on Cassandra, creation times are read to the millisecond, so a user or role recreated in the same second gets a new `aws:userid` (catalog migration 14)

**What changed** (fixes #1831). The Cassandra store read the creation times of users, roles, groups, policies, access keys and accounts in whole seconds. It read the issue time of a role session in whole seconds too. It now reads these times to the millisecond, as Cassandra stores them. The SQLite and MongoDB stores read them to the millisecond, and the PostgreSQL store reads them to the microsecond. ExtendDB derives the `aws:userid` of a user or role from its creation time. So a user or role deleted and created again in the same second now gets a new `aws:userid`. IAM also gives a new unique id to a principal created with the name of a deleted one. The `created_at` fields of the management API lists carry the milliseconds, except for the users and roles that migration 14 sets to whole seconds. So do the creation times that `extenddb encryption-key status` prints and the `aws:TokenIssueTime` of a role session.

**Migration 14, `principal_creation_seconds`, Cassandra.** An earlier release stored the creation time of a user or role to the millisecond and derived its `aws:userid` from the whole second. Migration 14 sets the stored creation time of each user and role, in every account, to that whole second. Each user and role then keeps its `aws:userid`, and the management API lists its creation time as the earlier release listed it. The migration writes only the users and roles whose creation time has a nonzero millisecond. Its ledger notes, which `migrate` and `verify` print, give the number of users and the number of roles that the last run changed. A table in which that run changed nothing gets no note. A user or role created after the migration keeps its milliseconds. A run that stops part way leaves each user and role either as it was or at its whole second. The next `extenddb migrate --yes` runs the migration again and writes only the rest.

The migration is breaking and not convergent: a server of 0.1.15, 1.0.0 or 1.1.0 refuses the migrated catalog, and `migrate --yes --reconverge` skips migration 14. Upgrade a Cassandra deployment in this order:

1. Stop every ExtendDB server that uses the deployment, including the servers of earlier releases.
2. Take a snapshot of the catalog keyspace and of every account keyspace on every node.
3. Run `extenddb migrate --yes` with the new binary.
4. Start the new servers.

If a server of an earlier release creates a user or role after migration 14, that server stores the creation time to the millisecond. This release then gives the principal another `aws:userid` than that server gave it. Going back to an earlier release means restoring the snapshots taken before the upgrade (see [Rollback Procedure](#rollback-procedure)).

On SQLite, PostgreSQL and MongoDB, `extenddb migrate --yes` records migration 14 as not applicable and changes no data.

**Who is affected.** On Cassandra, a client that reads `created_at` from the management API and expects whole seconds. Also on Cassandra, a policy that names the `aws:userid` of a user or role that a server of an earlier release created after migration 14 ran. Derive that id again from the `created_at` that a server of this release lists. A catalog migration is required on every backend: run `extenddb migrate --yes` once for migration 14. No configuration change is required.

### v1.2.0: ListBackups lists the `Limit` and `BackupType` faults together

**What changed** (#1843). A `ListBackups` request whose `Limit` is outside 1 to 100 and whose `BackupType` is outside its set still gets a `ValidationException` with HTTP status 400. The message now has both clauses, the `limit` one first, as in `2 validation errors detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1; Value 'BAD' at 'backupType' failed to satisfy constraint: Member must satisfy enum value set: [ALL, AWS_BACKUP, USER, SYSTEM]`. Before, the message held only the `limit` clause.

**Who is affected.** A client or a test that matches the full text of this message. No catalog migration or configuration change is required.

### v1.2.0: the PostgreSQL unreadable vector warning writes the attribute name escaped

**What changed** (#1854). On PostgreSQL, a write logs a warning when the value stored under a vector index's attribute cannot be read as a vector, and the item is left unindexed. The warning held the attribute name as it was. It now holds it in its Debug form, so the text log format writes the name in quotes, with control characters such as line feed and escape escaped. In the JSON log format, `attribute` now holds that Debug form, so the string carries quotes and backslash escapes inside it.

**Who is affected.** Operators who read this warning with a script see `attribute` quoted. No catalog migration or configuration change is required.

### v1.2.0: a vector index created with its table is CREATING until the table is ACTIVE

**What changed** (fixes #1857). On PostgreSQL and SQLite, a vector index that CreateTable creates with its table now has the status of the table. DynamoDB reports it so (measured 2026-12-12). The CreateTable answer reports each vector index `CREATING` while the table is `CREATING`. On PostgreSQL, DescribeTable does too, until the table and the index turn `ACTIVE` together. Earlier versions reported the index `ACTIVE` in the CreateTable answer, and on PostgreSQL in DescribeTable. With a `control_plane_delay_seconds` of 0 the table is `ACTIVE` at once, and the answers report `ACTIVE` as before.

RestoreTableFromBackup of a table with vector indexes now answers each vector index with no `IndexStatus`. DescribeTable of the target omits it until the restore ends, as DynamoDB does. Earlier versions reported the index `ACTIVE` in the RestoreTableFromBackup answer, and in DescribeTable on PostgreSQL. SQLite's DescribeTable reported it `CREATING`.

**Who is affected.** A client or tool that reads `IndexStatus` from these answers and expects `ACTIVE`. A client that waits for the index to report `ACTIVE` now waits until the table is `ACTIVE`, and its first SearchVectors or PutItem is then served.

A multi-server PostgreSQL deployment during a rolling upgrade. A server of an earlier version activates a table without its vector index. The index then stays `CREATING` until the stuck-build sweep of a server rebuilds it, within about 60 seconds. Until then SearchVectors on it answers `ValidationException` "The table does not have the specified index: <name>", and during the rebuild DescribeTable reports `Backfilling` true. Until every server runs this version, an older server reports the vector index of each table it creates `ACTIVE` while the table is `CREATING`. Its sweep can also rebuild the vector index of a `CREATING` table to `ACTIVE` before the table. Its startup rebuild and its sweep also take the vector index of a restore target that a server of this version created. The index is `CREATING` and has no build heartbeat. The rebuild recreates the vector data table of the index while the restore writes into it. Finish the rolling upgrade before you restore a table that has a vector index.

No catalog migration or configuration change is required.

### v1.2.0: UpdateItem is sized by its finished item and by the names and values it writes

**What changed** (#1859). On SQLite and PostgreSQL, a standalone UpdateItem is
held to two limits of 409,600 bytes. Amazon DynamoDB holds it to the same two
limits (measured in us-east-1 on 2026-12-09, 2026-12-10 and 2026-12-12). The
first is the finished item, with the key. The second is the statement. For
each `SET` or `ADD` clause, it counts each distinct attribute name in the target
path and each value placeholder of the clause, at its item size. 1.1.0 charged
a fixed amount for each clause, function, operator and path operand, and left
out the key. So it refused updates that DynamoDB stores. At the key
`{"pk": {"S": "K"}}`, `SET b = :pad` now stores a `:pad` of 409,596 bytes, and
1.1.0 refused a `:pad` over 409,577 bytes.

Two kinds of update that 1.1.0 applied can now be refused:

- A legacy `AttributeUpdates` request is sized by the values it gives, where
  1.1.0 sized the finished values. An `ADD` that brings a large number to 0
  counts the number given.
- An attribute name in the target paths of several clauses counts once for each
  clause, where 1.1.0 counted it once. This makes the statement figure larger
  when the name is long, for example more than 45 bytes in
  `SET n.a = :v, n.b = :w`.

**Who is affected.** Clients that write items near 409,600 bytes with UpdateItem
on SQLite or PostgreSQL. No catalog migration or configuration change is
required.

### v1.2.0: a begins_with or attribute_type operand of the wrong type is refused

**What changed** (#1861). A ConditionExpression or FilterExpression with one of these operands now gets `ValidationException` before ExtendDB reads the item, as DynamoDB answers. The change covers a first operand of `begins_with` that is a `:value` of a type other than S or B. It covers a `begins_with` operand that is a `size()` call, and a second operand of `attribute_type` that is a document path or a `size()` call. The text is `Incorrect operand type for operator or function; operator or function: <function>, operand type: <type>`. The type is `N` for a `size()` call and `{S,SS,N,NS,B,BS,BOOL,NULL,L,M,HD,DOUBLE,FLOAT,HDS,FS,DOUBLESET,DICT,DECIMAL,INT,DECIMALSET,INTSET}` for a document path. The refusal applies to PutItem, UpdateItem, DeleteItem, TransactWriteItems, Query, Scan and the `WHERE` clause of a PartiQL statement on a table that exists. 1.1.0 evaluated such a condition against the item. A write answered `ConditionalCheckFailedException`, and TransactWriteItems answered `TransactionCanceledException` with the reason `ConditionalCheckFailed`. A read returned no item. 1.1.0 refused a `size()` call as the second operand only when the item held the attribute. A Query or Scan then got the `Invalid ConditionExpression: ` label, and TransactWriteItems got the reason `ValidationError`. When both operands of `begins_with` are `:value`s of a wrong type, the text now names the type of the first operand. On MongoDB, a DeleteItem with `begins_with(size(x), :v)` answered `Expected a path expression`.

**Who is affected.** Clients that send such a condition or filter. No catalog migration or configuration change is required.

### v1.2.0: a condition or filter that repeats its first operand is refused

**What changed** (#1871, #1909). ExtendDB now refuses a
`ConditionExpression` or `FilterExpression` whose comparison, `BETWEEN`,
`IN`, `begins_with`, `contains` or `attribute_type` gets one document path
as its first operand and as another operand. It refuses the request before
it reads or writes an item. The refusal is `ValidationException` with the
text `The first operand must be distinct from the remaining operands for
this operator or function; operator: <operator>, first operand: <path>`.
ExtendDB resolves each `#name` before it compares the paths, so it refuses
`#one = #two` and `contains(a, #b)` when the names stand for `a`. It prints
the path as its steps: `[a]`, `[m, leaf]`, `[m, child, [1]]`. The text
starts with `Invalid FilterExpression:` on Scan and Query,
`1 validation error detected: Invalid ConditionExpression:` on PutItem,
UpdateItem and DeleteItem, and `Invalid ConditionExpression:` on
TransactWriteItems. 1.1.0 evaluated these conditions and filters. A Scan or
Query returned the items they matched, and a write or a transaction went
ahead or failed its condition. 1.1.0 refused `contains` with one operand
written twice only when it evaluated the condition on an item. A Scan or
Query that read no item got no refusal and returned no item. It gave that
refusal the `Invalid ConditionExpression:` label on a Scan as well, and
printed a nested path as `[m.leaf]`. It also refused `contains(:v, :v)`,
which ExtendDB now evaluates, as Amazon DynamoDB does. On MongoDB, an
UpdateItem or a DeleteItem still answers `Expected a path expression` for
some calls of `contains` (#2161) and `begins_with` (#2124). In those calls
the first operand is a value and the second is a value of type S.

ExtendDB now also checks a `BETWEEN` in a condition or filter whose two
bounds are values, before it looks up the table. It refuses bounds of two
types, and a lower bound above the upper bound. It makes this check in
the written order of the expression, as Amazon DynamoDB does. The text is
`The BETWEEN operator requires same data type for lower and upper bounds`
or `The BETWEEN operator requires upper bound to be greater than or equal
to lower bound`, then the two bounds. Before this change, ExtendDB checked
the bounds only when it evaluated the condition on an item. A Scan or Query
that evaluated no item returned no item and no refusal, and a request for a
table that does not exist got `ResourceNotFoundException`.

A PartiQL statement whose `WHERE` holds such a `BETWEEN` now gets the
refusal on a table that exists, also when it reads no item. ExecuteStatement
answers `ValidationException`, and BatchExecuteStatement answers the item
error `ValidationError`. ExecuteTransaction answers `ValidationException`
with the label `Invalid ConditionExpression:` before the bounds text, where
Amazon DynamoDB uses the prefix
`Validation failed in TransactStatements[<i>]:` (#2122). Before this change,
ExtendDB served a SELECT or a DELETE whose key matched no item. It answered
such an UPDATE with `ConditionalCheckFailedException`, or with the item
error `ConditionalCheckFailed` in BatchExecuteStatement. ExecuteTransaction
served a DELETE whose key matched no item, with HTTP 200 and
`Responses: []`. It answered an UPDATE, and a DELETE whose key matched an
item, with `TransactionCanceledException`. For a table name that no table
carries, Amazon DynamoDB refuses each of these statements with the bounds
text. The measurement of 14 Dec 2026 used a lower bound above the upper
bound. ExtendDB answers there that the table does not exist. A `BETWEEN`
on the sort key next to an equality on the partition key is a key
condition, and ExtendDB still serves it.

**Who is affected.** Clients that send a condition or filter that compares
an attribute with itself, or a `BETWEEN` with value bounds of two types or
out of order. No catalog migration or configuration change is required.

### v1.2.0: a TableName ARN whose resource type is not table answers Invalid resource type

**What changed** (#1876). A `TableName` that is a `dynamodb` ARN with a region and a resource such as `backup/<name>`, `import/<id>`, `Table/<name>` or `stream/<name>` gets `ValidationException` with `Invalid resource type`, as DynamoDB answers it (measured 13, 14, 20 and 21 November 2026 and 10 December 2026). CreateBackup, DescribeTable, DescribeTimeToLive and DescribeContinuousBackups write `1 validation error detected: Invalid resource type in '<arn>'`. The other control-plane operations that take a table ARN use the same check. GetItem and a TransactGetItems member write `Invalid resource type` in the `at 'tableName'` frame, and the other item operations use the same check. A `global-table/` ARN, which has no region, gets `Invalid AWS region in '<arn>'` on the control-plane operations. Earlier versions answered the `Valid ARN format is ...` text for all of these. The type is read only when the resource has exactly one `/` and the partition is not empty. Before it, the region characters are checked, then an empty region, then, on the item operations, an empty account. An ARN that fails one of these gets the answer a `table/` ARN gets for that fault: `Invalid AWS region` for a region with a character outside `a-z`, `0-9` and `-`, the `Valid ARN format is ...` text for an empty region (so `arn:aws:dynamodb:::backup/<name>` keeps that text) and `Invalid subscriber ID` for an empty account with a region. An ARN with two or more `/` or an empty partition keeps the `Valid ARN format is ...` text. On the control plane an ARN of another account is refused as before. On GetItem, an ARN of another account with `backup/<name>` now gets `Invalid resource type` (1.1.0 answered the `Valid ARN format is ...` text), which DynamoDB answers too. A `RequestItems` key of BatchGetItem or BatchWriteItem that is an ARN of another resource type, such as `arn:aws:dynamodb:us-east-1::backup/<name>`, `arn:aws:dynamodb:us-east-1:<account>:Table/<name>` or `arn:aws:dynamodb:::global-table/<name>`, keeps the map-key `ValidationException` that 1.1.0 gave.

**Who is affected.** A client that matches the old text. No catalog migration or configuration change is required.

### v1.2.0: PutItem, UpdateItem and DeleteItem refuse an `Expected` value nested past 32 levels

**What changed** (fixes #1890, measured 2026-12-12 and 2026-12-14). A `Value` or `AttributeValueList` member of a legacy `Expected` entry may hold 32 maps or lists around its leaf. ExtendDB refuses a value of 33 or more levels with `ValidationException` `1 validation error detected: Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit`, and the write does not run. DynamoDB sends the text without `1 validation error detected: ` when the members that the operation reads make the body 128 JSON levels deep or more. ExtendDB does the same. Those members are `Item` (PutItem), `Key` (UpdateItem and DeleteItem), `AttributeUpdates` (UpdateItem) and `Expected`. A member that the operation does not read, such as a `Key` on a PutItem, does not count. A `Value` of 62 nested maps makes 128 levels. An empty map or list at the bottom counts as a level. The check runs before ExtendDB looks up the table, so a table that does not exist gets the same answer. It comes after the checks of the fields of every entry, and ahead of the operator and value count checks of its own entry. 1.1.0 answered `SerializationException` for any request body of 128 JSON levels or more, whichever member made it that deep. For a shallower body it evaluated the condition, and answered `ResourceNotFoundException` for a table that does not exist.

**Who is affected.** Clients that send an `Expected` value nested 33 levels or more in a request body of fewer than 128 JSON levels: the request is now refused. In a body of 128 levels or more, such a value now gets the `ValidationException` in place of the `SerializationException`. No catalog migration or configuration change is required.

### v1.2.0: a document path into a key attribute is refused

**What changed** (#1896). A map member or a list element of a key attribute, such as `pk.leaf` or `pk[0]`, now gets `ValidationException` `Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: <name>`, as DynamoDB answers. In a ProjectionExpression or a FilterExpression, ExtendDB refuses a path into a key of the table or of the index that the request reads. A Query keeps its answer to a filter path into a key of the table or index that it reads. DynamoDB refuses that filter with another text (#489). In a ConditionExpression or an UpdateExpression, it refuses a path into a key of the table or of any of its secondary indexes. The key of a vector index is the HASH attribute of its search schema. ExtendDB checks a path inside an `if_not_exists`, `list_append` or arithmetic operand of an update against the keys of the secondary indexes only, and the refusal ends in `IndexKey: <name>`. The table's partition key is an index key when an index uses it, as every local index does. The refusal applies to GetItem, BatchGetItem, Query, Scan, PutItem, UpdateItem and DeleteItem. TransactGetItems and TransactWriteItems answer `TransactionCanceledException` with the reason `ValidationError` and this text on the item. PartiQL UPDATE and DELETE statements with a path into an index key now get this text. The WHERE clause of a PartiQL SELECT of an index gets it too. DynamoDB words some of these PartiQL refusals differently (#2138). Before this change, ExtendDB served such a projection or filter: the item came back without the attribute, and the filter matched no item. It evaluated a condition on such a path as if the path were absent. A condition such as `attribute_not_exists(pk.leaf)` let the write succeed, and other conditions answered `ConditionalCheckFailedException`. A `REMOVE` of a path into an index key succeeded, and a `SET` of one answered `The document path provided in the update expression is invalid for update`. An `if_not_exists` operand with a path into an index key gave its second operand, and the update stored that value. In PutItem, DeleteItem and UpdateItem, ExtendDB refuses a value of the ExpressionAttributeValues nested in 33 lists or maps or more. It refuses such a value before the expressions, the table lookup and the checks of the item or key against the table. DynamoDB has the same order (measured 14 Dec 2026). The refusal is `1 validation error detected: Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit`. UpdateItem gave this text without the `1 validation error detected: ` prefix before, and only after the table lookup. A value nested in 32 lists or maps is still refused, now after the other faults of the request. In PutItem, these are a missing table, an unused value, ExpressionAttributeValues with no expression and a condition syntax error. They are also an item without its sort key, an item over the size limit and a hash key over 2048 bytes. A condition path into a key attribute comes first too. In DeleteItem, they are a missing table, a key without its sort key, a condition syntax error and a condition path into a key attribute. In UpdateItem, they are `Cannot update attribute`, an index key literal of the wrong type and a path into a key attribute. DynamoDB does not refuse a condition value nested in 32 lists or maps (#1170).

**Who is affected.** Clients that send such a path. A client whose write with such a condition, with a `REMOVE` of such a path, or with such an `if_not_exists` operand, succeeded before now gets `ValidationException`. No catalog migration or configuration change is required.

### v1.2.0: PutItem, UpdateItem and DeleteItem refuse an `Expected` entry whose values its operator does not take

**What changed** (fixes #1897, measured 2026-12-12, 2026-12-13 and 2026-12-14). A legacy `Expected` entry with a `ComparisonOperator` now gets the value checks of a `ScanFilter` entry, after its value count. ExtendDB refuses the request with `ValidationException`, and the write does not run, when the entry holds:

- a value of a type its operator does not take, for example `GT` with a `BOOL`, `NULL`, `L`, `M`, `SS`, `NS` or `BS` value, or `CONTAINS` with an `NS` value
- values of two types
- a `BETWEEN` range whose lower bound is above its upper bound

The text starts with `1 validation error detected: One or more parameter values were invalid: `, as on DynamoDB. The check runs before ExtendDB looks up the table, so a table that does not exist gets the same answer. It comes after the checks of the fields of every entry, so a field fault in another entry, such as `Exists` beside a `ComparisonOperator`, is reported first. 1.1.0 evaluated these conditions. It answered `ConditionalCheckFailedException`, ran the write when the condition held, answered a `ConditionExpression` text for some `BETWEEN` and `BEGINS_WITH` entries, or answered `ResourceNotFoundException` for a table that does not exist.

**Who is affected.** Clients that send such an `Expected` entry: the request is now refused. No catalog migration or configuration change is required.

### v1.2.0: ExpressionAttributeValues over 2 MiB and a condition over 1 MiB are refused

**What changed** (fixes #1903). A PutItem, UpdateItem, DeleteItem, Query, Scan or TransactWriteItems request whose `ExpressionAttributeValues` hold more than 2,097,152 bytes now gets `ValidationException` "ExpressionAttributeValues exceeds max size". The three single-item writes add the `1 validation error detected: ` prefix. Each placeholder counts its own bytes and the size of its value by the item size rules. A transaction member with no expression is not checked. A `ConditionExpression` or `FilterExpression` over 1,048,576 bytes now gets "Invalid ConditionExpression: Expression size has exceeded the maximum allowed size;" (or `Invalid FilterExpression:`), with the prefix on the single-item writes. Its size is its text plus, for each use of a `#name` or a `:value`, the name's bytes or the value's size. 1.1.0 served most of these requests or evaluated their condition. It refused some with another text, such as "Item size to update has exceeded the maximum allowed size" on an UpdateItem that writes the value. The `[limits]` keys `max_expression_values_bytes` and `max_resolved_expression_bytes` set the two limits. PartiQL statements get neither limit.

**Who is affected.** A client that sends values or conditions of this size gets the error after the upgrade, as it does from DynamoDB. No catalog migration or configuration change is required.

### v1.2.0: an ordering comparison of two equal BOOL, NULL, list, map or set values does not match

**What changed** (#1917). A `FilterExpression`, `ConditionExpression` or
PartiQL `WHERE` that compares two attributes of type BOOL, NULL, L, M, SS, NS
or BS with `<=`, `>=` or `BETWEEN` matches no item, also when the two values
are equal, as Amazon DynamoDB does. `a = b` still matches two equal values.
1.1.0 matched `a <= b`, `a >= b` and `a BETWEEN b AND b` when `a` and `b` held
equal values of one of these types. A Scan or Query returned the item, and a
PutItem, UpdateItem, DeleteItem or PartiQL write applied where it now answers
`ConditionalCheckFailedException`. A legacy `Expected` condition with `LE`,
`GE` or `BETWEEN` and a value of one of these types now answers
`ConditionalCheckFailedException` where 1.1.0 applied the write when the stored
value was equal. Comparisons of S, N and B values are unchanged.

**Who is affected.** Clients that compare two BOOL, NULL, list, map or set
attributes with `<=`, `>=` or `BETWEEN`. No catalog migration or
configuration change is required.

### v1.2.0: a ProjectionExpression whose document paths conflict is refused

**What changed** (#1921). `GetItem`, `BatchGetItem`, `TransactGetItems`,
`Query`, `Scan` and `SearchVectors` refuse a `ProjectionExpression` whose
document paths conflict, as Amazon DynamoDB does. Two paths conflict when they
part at one element that one names as a map member and the other as a list
element, as in `a.b, a[1]`. The answer is `ValidationException` with `Invalid
ProjectionExpression: Two document paths conflict with each other; must remove
or rewrite one of these paths; path one: [a, b], path two: [a, [1]]`. 1.1.0
served such a request, or refused it for another fault that DynamoDB checks
after the conflict.

When three or more paths meet, the refusal now names the pair that the service
names, for an overlap and for a conflict. ExtendDB compares each path in
written order with the paths before it, the latest first. It names the first
pair that meets, with the earlier path as path one. `a.b, a.c, a` names
`[a, c]` and `[a]`, where 1.1.0 named `[a, b]` and `[a]`.

**Who is affected.** Clients that send a projection whose paths conflict, and
clients that read which paths an overlap refusal names. The error type and the
HTTP status of an overlap refusal do not change. No catalog migration or
configuration change is required.

### v1.2.0: CreateTable refuses a key attribute name that is empty or longer than 255 characters

**What changed** (#1922). `CreateTable` refuses a key attribute name that is empty or longer than 255 characters with `ValidationException` and Amazon DynamoDB's text (measured 2026-12-15). The message has one clause for each such name, for example `Value '<name>' at 'keySchema.1.member.attributeName' failed to satisfy constraint: Member must have length less than or equal to 255`. The check covers the table's key schema, the attribute definitions and the key schemas of the global and local secondary indexes. 1.1.0 created the table.

**Who is affected.** Clients that create a table with such a name now get `ValidationException`. A table that an earlier release created with such a name keeps working and restores from a backup. `ImportTable` and the global secondary index `Create` of `UpdateTable` still accept such a name. No catalog migration or configuration change is required.

### v1.2.0: a transaction read whose returned items count over 4 MiB is refused

**What changed** (#1929). A `TransactGetItems` or `ExecuteTransaction` read
whose returned items count more than 4 MiB answers `ValidationException`
`Payload in response is too large.`, as Amazon DynamoDB does. Each returned
item counts 8 bytes after the projection. Each of its attributes counts 1
byte, its name after the varint of the name's length, and its value. A
string, number or binary value counts its size after the varint of that
size. A `BOOL` counts 1 byte and a `NULL` none. A set counts the varint of
its element count and each element's size after the varint of that size. A
list or a map counts each element as 1 byte and its value. A map entry also
counts its name after the varint of its length. Three more varint lengths
count as well: of the list's or map's item size, of the element count and
of the whole. A key with no item, and an item with no attribute, count 4
bytes.
1.1.0 returned every item.

**Who is affected.** Clients that read about 4 MiB or more in one transaction.
No catalog migration or configuration change is required.

### v1.2.0: a request signed in the header and carrying X-Amz-Algorithm in the query string is refused

**What changed** (#1942). A request that carries an `Authorization` header and an `X-Amz-Algorithm` query parameter is refused with HTTP 400 `InvalidSignatureException`, as DynamoDB refuses it. ExtendDB used to verify the header and serve the request. The refusal comes after the operation name and the JSON syntax of the body are checked, and before the header is verified, the request date is checked or the access key is looked up. On `PutItem`, `GetItem`, `DeleteItem`, `UpdateItem`, `Query`, `Scan`, `BatchGetItem`, `TransactGetItems` and `TransactWriteItems`, when the header's `Credential` names an access key ID such as the ones ExtendDB issues, the body carries the message `Found both 'X-Amz-Algorithm' as a query-string param and 'Authorization' as HTTP header.`, and the parameter name is matched as sent. Otherwise the body has no `message`, and the name is matched after percent-decoding. In that case a query string with a `%` that is not followed by two hex digits, in any parameter name or value, is refused with HTTP 400 `InvalidQueryStringException` and no `message` instead. The name is matched in that letter case, with or without a value. A query string without it is handled as before.

**Who is affected.** Clients that sign a request in the `Authorization` header and also add `X-Amz-Algorithm` to its URL. Their requests now fail instead of being served. No catalog migration or configuration change is required.

### v1.2.0: an IN list of more than 100 operands is refused

**What changed** (fixes #1943). An expression with an `IN` list of more than 100 operands gets `ValidationException` `Invalid FilterExpression: The IN operator is provided with too many operands; number of operands: 101`, as DynamoDB answers (measured on 15 Dec 2026 in us-east-1). This covers a `FilterExpression` on Scan or Query, a `ConditionExpression` on PutItem, UpdateItem, DeleteItem or a TransactWriteItems member, and a `KeyConditionExpression` on Query. The parameter name and the count follow the request, and PutItem, UpdateItem and DeleteItem put `1 validation error detected: ` ahead of the text. An operand written twice counts twice. A syntax error comes first, and so does an undefined name or value written before the list or in it. The count comes before the operator count. The legacy `ScanFilter`, `QueryFilter` and `Expected` parameters are not counted. DynamoDB serves a `ScanFilter` `IN` of 101 and 300 values and a `QueryFilter` `IN` of 101 values, and it evaluates an `Expected` `IN` of 101 values. 1.1.0 evaluated such a list.

**Who is affected.** A client that sends an `IN` list of more than 100 operands in an expression. After the upgrade, ExtendDB refuses a request that 1.1.0 served, and it reads and writes nothing for it. No catalog migration or configuration change is required.

### v1.2.0: legacy NOT_CONTAINS fails on a missing attribute

**What changed** (fixes #1944). A legacy `NOT_CONTAINS` condition no longer holds of an item that lacks the attribute. A `ScanFilter` or `QueryFilter` with it now leaves such an item out, and an `Expected` with it now gets `ConditionalCheckFailedException` on PutItem, UpdateItem and DeleteItem, also when no item is stored on the key. 1.1.0 selected the item and applied the write. The expression `NOT contains(path, :v)` still holds of a missing attribute.

**Who is affected.** A client that relies on legacy `NOT_CONTAINS` to match items without the attribute. The expression form `NOT contains(path, :v)` keeps the 1.1.0 answer. No catalog migration or configuration change is required.

### v1.2.0: a PartiQL `SELECT` that compares a key attribute with another attribute runs as a scan

**What changed** (#2128, fixes #1973). A PartiQL `SELECT` can compare a key attribute with another attribute by an operator that makes no key condition, such as `pk = 'b' AND sk = 'x' AND sk <> a`. Such a statement now runs as a scan, as on DynamoDB. 1.1.0 refused it for the key attribute in the filter, or, past 50 disjuncts, for too many decomposed reads or as overlapping. ExtendDB authorizes such a statement with `dynamodb:FullTableScan` true. When each of its disjuncts gives the partition key a value by equality, `dynamodb:LeadingKeys` holds every such value that the WHERE names, past 1024 disjuncts too. In `ExecuteStatement`, ExtendDB authorizes each value by itself and refuses the statement when it refuses one of them. So a caller whose `dynamodb:LeadingKeys` condition allows the partition now gets the items, where 1.1.0 gave the refusal for the key attribute in the filter. A `Deny` on `dynamodb:FullTableScan` true now refuses the statement. A scan holds no disjunct back. So under `ForAllValues:StringEquals` `["a"]`, ExtendDB now refuses `(pk = 'a' AND sk = 'x') OR (pk = 'b' AND sk <> a)`, where 1.1.0 returned the item a/x. DynamoDB's answer for such a restricted caller is not measured. An `EXISTS` member of `ExecuteTransaction` now carries in `dynamodb:LeadingKeys` the partition key values that its WHERE gives by equality. 1.1.0 carried no value when the member's other conditions made its WHERE a scan, as `sk <> 'z'` does. It also carried none when the WHERE gave the partition key two values. Such a member is now refused for a caller whose `dynamodb:LeadingKeys` condition does not allow those values. DynamoDB's IAM answers for these statements are not measured.

**Who is affected.** Callers under a `dynamodb:LeadingKeys` or `dynamodb:FullTableScan` condition that send these statements. No catalog migration or configuration change is required.

### v1.2.0: DescribeStream reads `ShardFilter`

**What changed** (#1976, measured 2026-12-12). DescribeStream reads the
`ShardFilter` member. A `CHILD_SHARDS` filter lists only the shards whose
`ParentShardId` is the filter's `ShardId`, so it lists none for a shard
without children, and it names a shard the stream does not have with
`ResourceNotFoundException` `Requested resource not found: Shard does not
exist`. A filter beside `ExclusiveStartShardId` is refused with
`ValidationException` `ShardFilter and ExclusiveStartShardId both should not
be specified in the request.` A `ShardId` under 28 or over 65 characters,
and a `Type` other than `CHILD_SHARDS`, are refused with the other member
constraints in one `validation errors detected` message. A `Limit` above 100
is not refused when a filter is sent. A `ShardFilter` that is a JSON array is
refused with `SerializationException`. A filter without a `Type` is answered
with HTTP 500 `InternalFailure` and no message, and one without a `ShardId`
with HTTP 500 `InternalServerError`, as DynamoDB answers them. 1.1.0 ignored
the member and answered with the page it gives when no filter is sent. An
empty `StreamArn` is now refused with `Invalid StreamArn` before the member
constraints, with or without a filter, where 1.1.0 answered a short
`ExclusiveStartShardId` or a `Limit` below 1 first.

**Who is affected.** Clients that send `ShardFilter`: they now get the
children of the named shard, or a refusal, where 1.1.0 gave every shard.
Clients that read the refusal of an empty `StreamArn`. No
catalog migration or configuration change is required.

### v1.2.0: DeleteTable refuses a table whose vector index is still being built

**What changed** (#2033). On PostgreSQL, DeleteTable on a table with a vector index that UpdateTable is still building used to delete the table. It now answers `ResourceInUseException` with `Attempt to change a resource which is still in use: Cannot delete table while indexes are being created, updated, or deleted.`, as DynamoDB does, until the index is `ACTIVE`. On SQLite, the same refusal used to answer `Cannot delete table while indexes are being created, updated, or deleted.` without the `Attempt to change a resource which is still in use: ` prefix; it now carries the prefix. On both backends the refusal now comes before the deletion protection check, so a protected table in that state gets this text, not the protection `ValidationException`, as DynamoDB answers. A build whose server process stopped keeps the table refused until the build is recovered: at the next start, or, on PostgreSQL, by another server on the same catalog after about six minutes.

**Who is affected.** PostgreSQL users whose scripts delete a table right after adding a vector index with UpdateTable: they now wait for the index to become `ACTIVE`, or retry on `ResourceInUseException`. SQLite users who match the old message text, or who expect the protection error for a protected table during a build. No catalog migration or configuration change is required.

### v1.2.0: on MongoDB, the TTL worker reaches an expired item behind values that sort ahead of it

**What changed** (#2039). On MongoDB, the TTL worker's sweep for an attribute name without a dot sorted its candidates by the stored number text and read at most 200 documents. Texts that sort ahead of an expired epoch and are not expiry times, such as `1000000000.5`, an 11-digit future epoch such as `10000000000`, or a negative number, filled that read, and the expired item was never deleted. The sweep now keeps only integral values between 1 and now in its query, and reads two windows of the TTL index each sweep: 10,000 keys after a per-table resume key, and the keys ahead of the 1,000th. A cycle of the resume key ends when a window reaches the index's last text at the cycle's start, at the end of the index, or after `2 * ceil(keys / 10,000) + 1` sweeps, with the keys counted from the index when the cycle starts.

**Who is affected.** MongoDB deployments with TTL enabled on an attribute name without a dot, on a table where 200 or more items hold TTL texts that sort ahead of an expired item and are not expiry times. After the upgrade, the worker deletes those expired items, which the earlier worker never reached, and writes their `REMOVE` stream records. Items within the first 10,000 keys of the TTL index go at the first sweep after the restart. The others take about one more sweep per 10,000 keys ahead of them, up to two cycles of the resume key; the worker sweeps every 60 seconds, so with no writes between the resume key and an item that is about 200 minutes per million items. Each sweep of such a table reads up to 10,999 documents, where it read 200, plus every document that shares the resume window's last text: with 50,000 items holding one TTL text, each sweep read 50,000 documents, in about 104 ms. The start of each cycle also counts the TTL index's keys, which reads no documents and took 335 ms on 1,000,000 keys; on a table whose items all share one TTL text, each sweep starts a new cycle, so the count runs at every sweep. The resume key is kept in memory, so a restart starts a new cycle from the start of the index. No catalog migration or configuration change is required. The other backends, and attribute names with a dot, are not affected.

### v1.2.0: login attempt records hold a keyed hash of the name and are kept for the rate limiter's window only

**What changed** (#2063). The catalog's `login_attempts` table (`failed_logins` on MongoDB) records each failed login under the name the caller sent, and that name can be a password typed into the name field. A record now holds an HMAC-SHA-256 of the name instead, keyed from the key that encrypts the stored secrets (the catalog key, or the key ring's DEK). For an IAM user's sign-in name, the 12-digit account id and the `/` before the user name stay in clear; any typed name that starts with 12 digits and a `/` keeps those 13 characters in clear. Under the default catalog key, which the catalog holds, anyone with a full copy of the catalog can derive the HMAC key and test guesses against a weak password typed as a name (about 488,000 guesses a second in one Python thread); setting `key_file` closes this, as for the stored secrets. The server used to delete a record 24 hours after the attempt, sweeping once an hour. It now deletes it 16 to 17 minutes after the attempt while a server runs, sweeping when it starts and once a minute. The start sweep of the new release deletes the records an earlier release wrote with the name in clear that are older than 16 minutes, and the later sweeps delete the rest within 17 minutes of the first start; copies of them that the database still holds outside the table (free pages, the write-ahead log, tombstones, the oplog, backups taken before the upgrade) remain until the database reclaims them. The limits, the window and the answers to callers do not change, with two exceptions at the upgrade: the failures an earlier release recorded stop counting at the first start of the new one (up to one window of failures), and during a rolling upgrade, servers of the two releases that share a catalog count failures separately. A rotation of the encryption key, or a switch to a key file, changes the HMAC key: failures recorded before it stop counting.

**Who is affected.** Operators who read `login_attempts` for failed logins: the principal column no longer holds the name, and records older than 17 minutes are gone. To clear the failures of one address, delete its rows by `source_ip` as before. No catalog migration or configuration change is required.

### v1.2.0: a development build on a SQLite file writes its admin at the first start only

**What changed** (#2073). A development build serving a SQLite database file
wrote the admin that `EXTENDDB_ADMIN_USER` named, `admin` when it was unset or
empty, at every start that did not find an admin of that name. A start with
the variable changed or unset wrote a second admin beside the first, and the
first kept its password. The server now writes the admin only into a database
that holds no admin, as `extenddb init` does. A start that finds an admin
writes none and refuses neither variable. It logs a warning when
`EXTENDDB_ADMIN_USER` names an admin the database does not hold (the warning
names the admins it holds), when `EXTENDDB_ADMIN_PASSWORD` is set and not empty (no password
is changed), and when a value fails the management API's checks (the warning
gives the rule, not the value). Before this change, such a value, for example
the name `ops.admin` or a password over 72 bytes, stopped a start on a database
that held an admin of another name; that start now goes on.

**Who is affected.** Users of the `extenddb-dev` image or another development
build on a database file who change `EXTENDDB_ADMIN_USER` between starts and
expect a new admin: add it with `extenddb manage create-admin`. Admins that
earlier starts wrote stay in the database and still sign in; remove the ones
you do not use with `extenddb manage delete-admin`. In-memory databases are
not affected. No catalog migration or configuration change is required.

### v1.2.0: PutItem, UpdateItem and DeleteItem refuse an `Expected` entry with an `AttributeValueList` and no `ComparisonOperator`

**What changed** (fixes #2136, measured 2026-12-16). ExtendDB refuses a legacy `Expected` entry that has an `AttributeValueList` and no `ComparisonOperator` with `ValidationException`, and the write does not run. The text starts with `1 validation error detected: One or more parameter values were invalid: `, as on DynamoDB:

- An entry with a `Value` gets `Value and AttributeValueList cannot be used together for Attribute: <name>`, also beside `Exists` and with an empty list.
- Any other such entry gets `AttributeValueList can only be used with a ComparisonOperator for Attribute: <name>`, alone or beside `Exists`, whatever the types of its values.

A list that holds a value deep enough to make the request 128 JSON levels deep or more gets both texts without `1 validation error detected: `, as on DynamoDB.

For some values in the list, DynamoDB answers the text above and ExtendDB answers another refusal first:

- A number that does not parse gets the number text (#2177).
- `{}`, a value with two types and an empty set get the refusal of that value (#2339).

The check runs with the checks of the fields of every entry, before ExtendDB looks up the table. A table that does not exist gets the same answer. 1.1.0 ignored the list beside `Exists` or `Value`. It evaluated that condition, ran the write when the condition held, and answered `ResourceNotFoundException` for a table that does not exist. It refused `Exists` false beside a `Value` and a list with `One or more parameter values were invalid: Value cannot be used when Exists is set to false`, and an entry with only a list with `One or more parameter values were invalid: Value or ComparisonOperator must be specified`.

**Who is affected.** Clients that send such an entry beside `Exists` or `Value`, other than `Exists` false beside a `Value`: the request is now refused. Clients that read the refusal text: the text changes for a list alone and for `Exists` false beside a `Value` and a list. It also changes for a `Value` beside a list in a request 128 JSON levels deep or more. The error type and the HTTP status stay the same. No catalog migration or configuration change is required.

### v1.2.0: on MongoDB, items with attribute names such as `$oid` and `$date` can be read

**What changed** (#2190, measured 2026-12-15). On the MongoDB backend, PutItem stored an item that held an attribute name or a map key, at any depth, equal to one of the BSON extended JSON keys `$oid`, `$numberLong`, `$numberInt`, `$numberDouble`, `$numberDecimal`, `$numberDecimalBytes`, `$date`, `$binary`, `$uuid`, `$regularExpression`, `$minKey`, `$maxKey`, `$timestamp`, `$code`, `$scope`, `$symbol`, `$undefined` or `$dbPointer`, and then every later request that read or wrote the item failed with InternalServerError. The reads were GetItem, BatchGetItem, TransactGetItems, PartiQL SELECT, GetRecords on the stream records that carry it, GetShardIterator LATEST on their shard, and an UpdateTable that disabled the stream. The writes were PutItem, UpdateItem and DeleteItem, including those with no condition and ReturnValues NONE, PartiQL UPDATE and DELETE, each TransactWriteItems action, and BatchWriteItem puts and deletes. On a table with a global or local secondary index or a stream, these writes left the item unchanged. On a table with neither, some of them could take effect before the InternalServerError, depending on the table state the server had cached: a PutItem, UpdateItem, DeleteItem, PartiQL DELETE or BatchWriteItem request could replace, update or delete the item and still answer 500, so a client could not tell from the error whether its write had been applied, and a resend of such a delete with no condition could answer 200 without the item. A Query or Scan whose page reached the item failed too, so one such item made its table or index unscannable. Once such an item had expired, TTL expiry stopped for its whole table: no expired item of that table was deleted. With a backup store configured, CreateBackup of a table holding one ended FAILED and the backup was removed; an in-catalog backup restored it into a table with the same failures. The server logged errors such as `invalid type: map, expected hexstring or byte array`. These items are now read as DynamoDB returns them, expire, and back up.

**Who is affected.** MongoDB deployments that stored such names. The stored documents do not change: items, index entries, stream records and backups written before the upgrade are read correctly after it, with no action. Other backends are not affected. No catalog migration or configuration change is required.

### v1.2.0: U+0000 in strings on PostgreSQL and MongoDB (catalog migration 13)

DynamoDB accepts U+0000 anywhere a string appears. The PostgreSQL backend now stores the strings of an item document (attribute names, map keys and values, in `item_data`, the stream records, the queued index updates and `backup_items`) through an escape: U+0000 as U+0001 U+0001, U+0001 as U+0001 U+0002, and every other character as it is, so a string that holds neither character is stored as before. The PostgreSQL key columns hold the key text as before, and PostgreSQL `TEXT` cannot hold U+0000, so a request whose table key or index key value holds U+0000 gets a `ValidationException` where an earlier release answered 500 (see [Differences from DynamoDB](../differences-from-dynamodb.md)). The MongoDB backend escapes the field names (attribute names and map keys) of a document in which a name holds U+0000, and marks that document; BSON string values already held U+0000. SQLite and Cassandra store the character as written, and their stored data does not change.

**Migration 13, `escape_control_chars`, PostgreSQL.** Documents an earlier release wrote hold their strings raw, and a raw U+0001 immediately followed by U+0001 or U+0002 reads back differently under the new decoder; a lone U+0001 reads back unchanged. Migration 13 re-encodes those documents: in the data database, `item_data` of every data table, index table and vector index table, the item images of `gsi_pending` (`old_item` and `new_item`; migration 11 escapes `index_context`), `stream_records` and `stream_pending`; in the catalog database, `backup_items`. Only documents that contain U+0001 change, and no key column changes. The migration reads every row of every table once, so on a large deployment it takes time proportional to the size of the data. Each database's rewrite runs in one transaction with its ledger row: a run that stops leaves that database as it was, and the next `migrate --yes` runs it again. The ledger notes, which `migrate` and `verify` print, name each table the migration changed with its number of row updates, and each table it skipped because the table is being deleted or its physical table does not exist.

The catalog database's rewrite commits before the data database's rewrite starts. If the data database's rewrite then fails, for example on a lost connection or a full disk, `extenddb migrate` reports the data store at migration 12, behind the catalog store at migration 13. In that state a server of this release refuses to start because the data store is behind, and a server of an earlier release refuses the catalog because it holds migration 13. Fix the cause and run `extenddb migrate --yes` again: it runs the data database's rewrite alone.

Upgrade in this order:

1. Stop every ExtendDB server that uses the deployment, including the servers of earlier releases.
2. Run `extenddb migrate --yes` with the new binary.
3. Start the new servers.

The migration cannot tell a row a running server writes from a legacy row, so it runs only while no server writes. `migrate --yes` waits for the servers that hold the serving key, and a server of 0.1.14 or an earlier release does not hold it. While the catalog lists a table or `gsi_pending`, `stream_records` or `stream_pending` holds a row, migration 13 therefore stops the run before its first write when any other session is connected to the data database, and while `backup_items` holds a row it does the same for the catalog database: `migrate` names each such session by role, client address and application name, and exits 5. The migrator's own sessions and read-only status sessions are not counted. Stop those sessions and run again. If the only other sessions are idle connections that a connection pooler holds, set `EXTENDDB_MIGRATE_IGNORE_CONNECTIONS=1` to skip the check. The preview, `extenddb migrate` without `--yes`, does not look for sessions, so it runs beside a server and reports migration 13 as pending.

A server of this release refuses a deployment where migration 13 is pending, and `extenddb init` applies it to a new deployment, which has nothing to rewrite. The migration is breaking and not convergent: a server of an earlier release refuses the migrated catalog, `migrate --yes --reconverge` skips migration 13, and going back to an earlier release means restoring both databases from the backups taken before the upgrade. A binary of an earlier release given a restored catalog and a migrated data database would read escaped strings as data.

**MongoDB.** The MongoDB backend has no migration for this change; its ledger records migration 13 as not applicable. A document an earlier release wrote holds its field names as written and carries no mark, and it reads back unchanged, whatever U+0001 its names hold. A write of this release escapes the field names only of an item in which a name holds U+0000, which no earlier release could store, and marks that document; it reads back with the names decoded.

### v1.2.0: ExtendDB checks expressions and transactions in DynamoDB's order, with its messages

**What changed** (#507, #399). On every backend, ExtendDB checks the requests below in the order that DynamoDB checks them. For these requests it answers with DynamoDB's messages (measured in us-east-1 from 2026-10-14 to 2026-11-24), except where an item states a difference. #507 made these changes. With #399, the refusal of an `UpdateExpression` `DELETE` of a value that is not a set names `typeSet: ALLOWED_FOR_DELETE_OPERAND`. The #811 entry covers the refusal of overlapping update paths.

- These requests get `ValidationException`, where 1.1.0 served them:
  - a function name in the wrong case in an `UpdateExpression` or a condition, such as `IF_NOT_EXISTS(x, :v)` or `ATTRIBUTE_EXISTS(pk)`
  - a `DELETE` of a value that is not a set on an absent attribute
  - a repeated update section
  - a nested `list_append`, or an `if_not_exists` whose first operand is not a path
  - an undefined `#name` or `:value` in a Scan filter, or an undefined `:value` in a Query filter, which 1.1.0 answered with 200 when it evaluated no row
- ExtendDB refuses these requests with DynamoDB's text before it reads the table. 1.1.0 refused them only when it evaluated the update:
  - `+` or `-` on a placeholder that is not a number
  - an `UpdateExpression` `ADD` of the wrong type
  - `list_append` of a value that is not a list
  - a `DELETE` of a value that is not a set on a stored attribute
- PutItem, UpdateItem and DeleteItem put `1 validation error detected: ` in front of each expression-stage message, and leave out the `: ConditionExpression is null` suffix. The read, batch and transaction APIs return these messages without the prefix.
- GetItem, DeleteItem, UpdateItem, BatchGetItem and BatchWriteItem answer a key with a missing, mistyped or extra attribute with `The provided key element does not match the schema`. PutItem keeps its `Missing the key` and `Type mismatch for key` texts.
- ExtendDB checks each `ScanFilter`, `QueryFilter` and `KeyConditions` condition before the table lookup. It refuses these faults with `ValidationException` and DynamoDB's message:
  - the wrong number of values
  - a first value of a type that the operator does not take, or a value of another type than the first
  - a BETWEEN lower bound above its upper bound
  - in `KeyConditions`, a range key operator that DynamoDB does not index, such as `NE` or `CONTAINS`
- An unknown operator in these conditions gets `ValidationException` with `One or more parameter values were invalid: Invalid comparison operator`, also before the table lookup. DynamoDB answers `Value '<operator>' at 'scanFilter.<name>.member.comparisonOperator' failed to satisfy constraint: Member must satisfy enum value set: [...]` instead (measured in us-east-1 on 2026-12-10 and 2026-12-14, #1881). The path starts with `queryFilter` in a `QueryFilter` and with `keyConditions` in `KeyConditions`.
- A ScanFilter `BEGINS_WITH` with an `N` value got `Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: N` in 1.1.0. It now gets `One or more parameter values were invalid: ComparisonOperator BEGINS_WITH is not valid for N AttributeValue type`.
- A legacy `AttributeUpdates` `ADD` of a value that is not a number or a set gets `1 validation error detected: One or more parameter values were invalid: ADD action is not supported for the type <type>` before the table lookup. ExtendDB refuses an `ADD` of a list the same way. DynamoDB answers 200 to that `ADD` on a table that exists (measured in us-east-1 on 2026-12-14, #2192). It creates the list on an absent attribute and appends to a stored list. A `DELETE` with a value that is not a set gets the same prefix with `DELETE action with value is not supported for the type <type>`.
- TransactWriteItems and TransactGetItems check in phases, and each phase covers every item before the next phase starts. TransactWriteItems and BatchWriteItem return `"ItemCollectionMetrics": {}` under `SIZE` when no table has a local secondary index.
- ExtendDB lists the `ConsumedCapacity` entries of TransactGetItems and TransactWriteItems in table creation order, oldest first. Two tables with the same stored creation time come in name order. This order is ExtendDB's own, and DynamoDB's order is not creation order (measured in us-east-1 on 2026-12-14, #2193).
- A Scan with `Segment` and no `TotalSegments` reports an expression error ahead of the missing parameter.
- PartiQL statements get the same refusals, without the expression prefix.

**Who is affected.** A client, a test or an alarm that matches the 1.1.0 texts or status codes of these requests. A client that relied on 1.1.0 to serve a request that DynamoDB refuses. On MongoDB, a table that an earlier release created keeps a creation time in whole seconds. ExtendDB lists two such tables created in the same second in name order in `ConsumedCapacity`. No catalog migration or configuration change is required. After a rollback to 1.1.0, these requests get the 1.1.0 answers again.

### v1.2.0: Cassandra connections use TLS when `[storage.cassandra.tls]` is set

**What changed** (#1613, fixes #472). The `[storage.cassandra.tls]` section connects the server and the other commands to the Cassandra nodes over TLS, unless it sets `enabled = false`. `init` and `destroy` read the section from the configuration file only, and refuse to start while `EXTENDDB__STORAGE__CASSANDRA__TLS` or a variable that starts with `EXTENDDB__STORAGE__CASSANDRA__TLS__` is set. [Connection encryption](../cassandra-setup.md#connection-encryption) in the Cassandra setup guide gives the section's keys and the node configuration. Without the section, the server connects without TLS, as before.

**Who is affected.** A Cassandra deployment that adds the section. 1.1.0, 1.0.0 and 0.1.15 ignore it. After a rollback to one of them, the server connects without TLS. It sends the password of `[storage.cassandra]` and the item data in clear text. When the nodes accept only TLS connections, it fails to connect. No catalog migration is required.

### v1.2.0: `Query` refuses a second condition on one key attribute

**What changed** (#484, fixes #430). A `Query` whose `KeyConditionExpression` has two conditions on one key attribute, such as `pk = :a AND pk = :b`, now gets `ValidationException` with DynamoDB's text: `Invalid KeyConditionExpression: KeyConditionExpressions must only contain one condition per key`. 1.1.0 ran such a request and read the second condition as the sort key condition. ExtendDB refuses such a key condition before the IAM decision. A principal whose policy does not allow the request got `AccessDeniedException` from 1.1.0 and now gets the `ValidationException`. The 0.1.15 LeadingKeys entry of the upgrade manual says that an equality on the partition key decides `dynamodb:LeadingKeys`. That no longer holds for a key condition with two conditions on one key attribute.

**Who is affected.** A client that sends such a key condition gets the error where 1.1.0 returned items. A `Query` with more than one fault can get another error than from 1.1.0, in the order DynamoDB reports the faults. No catalog migration or configuration change is required.

### v1.2.0: TagResource, UntagResource and CreateTable check tag keys and values against DynamoDB's rules

**What changed.** TagResource, UntagResource and CreateTable answer `ValidationException` for a tag key or value outside the rules below (#485). 1.1.0 and earlier releases stored any key and value, except a key or value with U+0000, which PostgreSQL answered with `InternalServerError` and did not store (#903). The tags are checked ahead of the table's existence and, for a table ARN, ahead of its partition, service and region, so a bad tag aimed at a missing table or at a table ARN in another region gets `ValidationException`, where 1.1.0 answered `ResourceNotFoundException` or `Invalid TableArn`. The rules:

- A key holds 1 to 128 UTF-16 code units, and a value holds 0 to 256.
- A key or a value holds only the letters, numbers and separators of Unicode 13.0, and the characters `_ . : / = + - @`.
- The three operations refuse a key that starts with `aws:`, in any letter case.
- TagResource and CreateTable also refuse a key with `ſ` (U+017F) in place of the `s` of `aws:`, such as `awſ:foo`. UntagResource accepts it, as DynamoDB does.

**Who is affected.** A client that sends a tag outside these rules now gets `ValidationException`, where 1.1.0 stored the tag, or removed it on UntagResource. A tag that an earlier release stored outside these rules stays on its table after the upgrade. ListTagsOfResource lists it, and `aws:ResourceTag` conditions in IAM policies match it as before. If only its value is outside the rules, UntagResource with its key removes the tag. If UntagResource refuses its key, only DeleteTable removes the tag.

**Before upgrading**, list the tags of each table with ListTagsOfResource. With UntagResource, remove each tag whose key is outside these rules: 1.1.0 accepts any key in UntagResource. No catalog migration is required.

### v1.2.0: on MongoDB, a contended write retries for up to 10 seconds, and a `BatchExecuteStatement` statement that loses answers `TransactionConflict`

**What changed** (#487). On MongoDB, a `PutItem`, `DeleteItem`, `UpdateItem` or `TransactWriteItems` that loses to other writes on one item tries again. It stops when it commits, after 1,000 attempts, or 10 seconds after the start of the request. 1.1.0 stopped after 50 attempts. The requests of a `BatchWriteItem` and the statements of a `BatchExecuteStatement` share one 10 second deadline. Three answers change:

- More contended writes commit, and a write that does not commit answers later. `PutItem`, `DeleteItem` and `UpdateItem` answer 503 `ServiceUnavailable`, and `TransactWriteItems` answers `TransactionCanceledException` with a `TransactionConflict` reason for each item, as in 1.1.0. The answer comes after the attempt that runs when the 10 seconds end. With 256 writers on one key, the longest call took 11.7 seconds, so a client read timeout near that can expire first. The writes that lose keep trying for that time, which uses more CPU on the MongoDB server.
- On MongoDB, a `BatchExecuteStatement` statement that reaches either bound answers the per-statement error `TransactionConflict` with the message `Transaction is ongoing for the item`, and the entry names the table. 1.1.0 answered `ValidationError` with the message `Service is temporarily unavailable`.
- On every backend, a `BatchExecuteStatement` statement that meets a fault that the server answers with 503, such as a lost storage connection, answers the same `TransactionConflict` entry. On Cassandra, so does a statement whose item a transaction holds. 1.1.0 answered these statements with `ValidationError` and the message of the error.

**Who is affected.** MongoDB deployments with concurrent writers on one item, the read timeouts of their clients, and clients on any backend that read the `Code` of a `BatchExecuteStatement` entry. No catalog migration or configuration change is required.

### v1.2.0: GetShardIterator AT_SEQUENCE_NUMBER past a closed shard's end positions at its last record

**What changed** (#1582, fixes #521). On a closed shard, a `GetShardIterator`
of type `AT_SEQUENCE_NUMBER` with a number above the shard's
`EndingSequenceNumber` positions at the shard's last record, and `GetRecords`
returns that record, as Amazon DynamoDB Streams does for the ending number
plus 1 up to plus 10^18. 1.1.0 positioned such a number after the last record,
so `GetRecords` returned no records. An empty closed shard still returns no
records, and open shards keep the 1.1.0 positioning.

`StreamEngine::validate_shard` now returns
`Result<Option<String>, StorageError>`: the shard's `EndingSequenceNumber`, or
`None` while the shard is open. In 1.1.0 it returned
`Result<(), StorageError>`. Every backend in this repository is updated.

**Who is affected.** Clients that send `AT_SEQUENCE_NUMBER` with a number
above a closed shard's `EndingSequenceNumber` and expect no records. They now
get the last record. Maintainers of a storage backend outside this repository
update their `validate_shard` to return the shard's ending number. No catalog
migration or configuration change is required.

### v1.2.0: a throttle error names the throttled resource and limit, and an on-demand table's throttle is a `ThrottlingException`

**What changed** (#532). The body of a request that the throttle refuses
carries a reasons list, as the throttle errors of Amazon DynamoDB do. Its one
`{reason, resource}` entry names the limit and the table ARN. The list is
`ThrottlingReasons` on `ProvisionedThroughputExceededException` and
`RequestLimitExceeded`, and `throttlingReasons` on `ThrottlingException`.
`ThrottlingReasons` comes after `__type` and before the message, and
`throttlingReasons` comes after the message, as the service wrote them on
2026-12-05. The member order of a `RequestLimitExceeded` body is not measured
and follows `ProvisionedThroughputExceededException`. The class follows the
bucket that refused the request:

- The capacity or a hot key of a provisioned table:
  `ProvisionedThroughputExceededException` with the 1.1.0 message, and the
  reason `Table{Read|Write}ProvisionedThroughputExceeded` or
  `Table{Read|Write}KeyRangeThroughputExceeded`.
- A hot key of an on-demand table: `ThrottlingException` with the message
  `Throughput exceeds the current capacity of your table or index. ...`, and
  the reason `Table{Read|Write}KeyRangeThroughputExceeded`.
- An on-demand table at its default ceiling: `ThrottlingException` with the
  same message, and the reason `Table{Read|Write}AccountLimitExceeded`.
- The account aggregate: `RequestLimitExceeded` with the message `Throughput
  exceeds the current throughput quota for your account. ...`, and the reason
  `Table{Read|Write}AccountLimitExceeded`.

The `__type` of `ThrottlingException` starts with
`com.amazon.coral.availability#`, as the service sends it. 1.1.0 answered
every refusal with `ProvisionedThroughputExceededException`, the provisioned
message and no reasons list.

**Who is affected.** Deployments that turn on the throttle, and the clients
there that read the class, the `__type` or the message of a throttle error.
The `server.throttling_enabled` key and the `throttling_enabled` runtime
setting turn the throttle on, and both are off by default. The SDKs read the
class name after the `#` and retry all three classes as throttles. No catalog
migration or configuration change is required.

### v1.2.0: `[storage.cassandra]` refuses unknown keys, and every key has an environment form

**What changed** (#546). `[storage.cassandra]` refuses a key the struct does not have, as every other section already did. A hand-edited key such as `replication_factr` or `pasword`, or a variable such as `EXTENDDB__STORAGE__CASSANDRA__KEYSPACE`, started 1.1.0 and earlier releases with the default in force. `serve`, `verify`, `migrate` and `init` now stop with `unknown field` and the key named. Files `init` wrote carry only known keys and are unaffected. `import.paths`, `export.paths` and `storage.cassandra.contact_points` accept one comma-delimited string as well as an array, and `storage.sqlite.pool_size`, `storage.cassandra.replication_factor` and `storage.cassandra.max_connections` accept their string form, so each has an environment override. A value of the wrong type in a `[storage.<backend>]` table is reported with its key in front, on one line: `Failed to parse sqlite config: pool_size: invalid u32 value "-1": invalid digit found in string`.

**Who is affected.** A Cassandra deployment whose configuration file or `EXTENDDB__STORAGE__CASSANDRA__` variables hold a key that `[storage.cassandra]` does not have. No catalog migration is required.

**Rollback.** The previous binary refuses a file that writes a list key as one string (`expected a sequence`) or one of the three numeric keys as a quoted number (`invalid type: string "4", expected u32`). Before a rollback, write those keys as an array or a bare integer again, and unset the matching `EXTENDDB__` variables.

### v1.2.0: requests during a table's `DELETING` window get DynamoDB's answers

**What changed** (#505). While a table is `DELETING`:

- On PostgreSQL and SQLite, the data-plane requests are served: `PutItem`, `GetItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan`, and the batch and transaction calls. v1.1.0 answered them `ResourceNotFoundException`. A request that reaches a data table after the control plane dropped it still answers `ResourceNotFoundException`. DynamoDB serves the data plane for the first seconds of the window only (measured 2026-11-27). ExtendDB serves it for the whole window.
- `UpdateTable`, `TagResource` and `UntagResource` answer 400 `ResourceInUseException`, `Attempt to change a resource which is still in use: Table is being deleted: <name>`, on every backend. A `TagResource` with a key that has `ſ` (U+017F) in place of the `s` of `aws:`, such as `awſ:foo`, answers 400 `ValidationException` `One or more parameter values were invalid` instead, as DynamoDB does.
- On MongoDB and Cassandra a second `DeleteTable` is refused with that sentence too, where v1.1.0 answered 200. On MongoDB the control plane finishes a `DeleteTable` whose document is still `DELETING` 60 s after its mark (a step that failed, or a process that stopped).

**Who is affected.** Some clients read `ResourceNotFoundException` from the data plane as the sign that a `DeleteTable` began. On PostgreSQL and SQLite they get answers for the rest of the window, and must poll `DescribeTable` or `ListTables` instead. A retry loop of `UpdateTable` or the tag calls on a table being deleted gets `ResourceInUseException`. No catalog migration or configuration change is required.

### v1.2.0: UpdateTable on PostgreSQL reads the table's status before it takes the row lock

**What changed** (#569, closes #556). On PostgreSQL, `UpdateTable` reads the table's status before it locks the table's catalog row, and refuses a table that is not `ACTIVE` without waiting for the lock. Its transaction runs at `READ COMMITTED`, whatever the server's default isolation is. Two answers change:

- On a server whose `default_transaction_isolation` is `repeatable read` or `serializable`, an `UpdateTable` that waits for the row lock while another transaction updates the row applies once that transaction commits. v1.1.0 answered 500 `Internal server error`.
- An `UpdateTable` that arrives while an uncommitted `CREATING` to `ACTIVE` activation holds the row lock answers 400 `ResourceInUseException` `Table <name> is not in ACTIVE state`. v1.1.0 waited for the activation and applied the request. The window lasts as long as the activating transaction, and it opens only with a nonzero `control_plane_delay_seconds` or for a restore target.

**Who is affected.** Deployments on PostgreSQL. A client that gets the second answer retries once `DescribeTable` reports `ACTIVE`, as for any table that is not `ACTIVE`. No catalog migration or configuration change is required.

### v1.2.0: expressions over 300 operators are refused, and the syntax error, PutItem map key and Scan range answers change

**What changed** (#558, closes #501). Four answers on the item operations follow DynamoDB (measured on 2026-10-25, 2026-11-19, 2026-11-20 and 2026-11-23 in us-east-1):

- A `ConditionExpression` on PutItem, UpdateItem or DeleteItem, a `FilterExpression` on Scan or Query, or a `KeyConditionExpression` on Query with more than 300 operators gets `ValidationException` "Invalid ConditionExpression: The expression contains too many operators; operator count: 599" (the parameter name and the count follow the request). Every comparison operator, `AND`, `OR`, `NOT`, `BETWEEN`, `IN` and function call counts one; parentheses, paths, placeholders and the elements of an `IN` list count zero. 1.1.0 evaluated such an expression. The legacy `ScanFilter`, `QueryFilter` and `Expected` parameters, `UpdateExpression` and TransactWriteItems are not counted, and a PartiQL statement is counted as 1.1.0 counted it. `max_expression_operators` under `[limits]` (default 300) raises the cap.
- A repeated or misplaced operator or keyword in a condition, filter, key condition, update or projection expression gets the service's text, "Invalid ConditionExpression: Syntax error; token: \"=\", near: \"= = :v\"" for `#v = = :v`. 1.1.0 answered its own texts, such as "Invalid ConditionExpression: expected attribute path or value placeholder", and on an `UpdateExpression` it quoted a window found by searching the text for the token, which was wrong when the same text appeared earlier in the expression.
- PutItem with an `ExpressionAttributeNames` or `ExpressionAttributeValues` key over 255 bytes gets `ValidationException` "ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256". 1.1.0 answered `SerializationException` with the same text after "Start of structure or map found where not expected: ". PutItem with an empty attribute name in `ExpressionAttributeNames` changes the same way: `ValidationException` "ExpressionAttributeNames contains invalid value: Empty attribute name for key #v", where 1.1.0 answered `SerializationException`. The `ExpressionAttributeValues` text now carries the same "; size of key: <n>" suffix as the names text; 1.1.0 left it off.
- On Scan, a `Limit` below 1, a `Segment` outside 0 to 999999 or a `TotalSegments` outside 1 to 1000000 is refused before the filter and projection expressions are read and before the table lookup, each field on its own: `TotalSegments: 0` without `Segment` gets "The parameter TotalSegments should be greater than or equal to 1", where 1.1.0 answered the missing `Segment`, and `Limit: 0` beside a filter syntax error or a missing table gets the `Limit` text, where 1.1.0 answered the syntax error or `ResourceNotFoundException`. The `Segment` and `TotalSegments` texts are 1.1.0's.

**Who is affected.** A client that sends an expression of more than 300 operators, which DynamoDB refuses: with 1.1.0 the request ran, with this release it gets `ValidationException` and nothing is read or written. A deployment that needs the old behaviour sets `max_expression_operators` under `[limits]` above its largest expression; DynamoDB has no such setting. A client that matches error texts: the syntax error texts and the PutItem key length error type change as listed above. No catalog migration is required, and a rollback to 1.1.0 brings back the old answers. Remove `max_expression_operators` from `[limits]` before such a rollback: 1.1.0 refuses to start with a configuration that holds the key.

### v1.2.0: PostgreSQL sets `READ COMMITTED` on the server's and the stores' sessions

**What changed** (#570). The PostgreSQL backend sets `default_transaction_isolation` to `read committed` before the first statement of each connection of the pools that serve requests and run background work, and of the session that holds a backup or restore job's claim. The serving registration, the catalog session that keeps one transaction open while a server or a command runs, opens that transaction at `READ COMMITTED`. [Transaction isolation](11-deployment-guide.md#transaction-isolation) in the deployment guide lists the commands that set it too. A default from `postgresql.conf`, `ALTER DATABASE`, `ALTER ROLE` or the connection string's `options` no longer applies to them. 1.1.0 and the earlier releases ran them at that default. Under `repeatable read` or `serializable`, a write that waited for another write to the same item failed. A PutItem, an UpdateItem or a DeleteItem answered HTTP 500 (`InternalServerError`), with a condition or without. A conditional write answered it also where a `ConditionalCheckFailedException` was due. A TransactWriteItems was canceled with a `TransactionConflict` reason. Transactions that need one snapshot (TransactGetItems, the reads of a backup and of a table snapshot) name their own level, as before.

**Who is affected.** A PostgreSQL deployment whose `default_transaction_isolation` is not `read committed`. Behind a connection pooler in transaction mode, keep the role's and the database's default at `read committed`, as [Transaction isolation](11-deployment-guide.md#transaction-isolation) in the deployment guide describes. SQLite, Cassandra and MongoDB are not affected. No catalog migration is required, and no configuration change outside a transaction-mode pooler.

### v1.2.0: on Cassandra, a request whose read no replica can run answers 503

**What changed** (#593). On Cassandra, a request whose read fails because too few replicas are up, or because no node takes it, answers 503 `ServiceUnavailable` with `Service is temporarily unavailable`. 1.1.0 answered 500 `InternalServerError`. This covers GetItem, Query, Scan, BatchGetItem, TransactGetItems and the credential lookup, and PutItem, UpdateItem and DeleteItem when the read before their write fails. BatchWriteItem returns such a request in `UnprocessedItems`, and a batch that applied none of its requests answers 503. A request that fails on a write, or on a read after it wrote, still answers 500, because its write can have applied. A TransactWriteItems answers 500 once its ledger row is COMMITTING. The authorization reads still answer 500, and ListTables does too (#1717).

**Who is affected.** Clients, alarms and dashboards that read the status of answers from a Cassandra deployment while replicas are down. No catalog migration or configuration change is required. The other backends are not affected.

### v1.2.0: UpdateTimeToLive refuses a request that names an attribute other than the enabled one

**What changed.** With TTL enabled on a table, an UpdateTimeToLive that names an attribute other than the enabled one gets `ValidationException` `TimeToLive is active on a different AttributeName: current AttributeName is <name>` (#609). DynamoDB gives that answer in the enable and in the disable form. The comparison is byte-exact: `TTL` is an attribute other than `ttl`. 1.1.0 answered the enable form with `TimeToLive is already enabled`. It served the disable form with 200 on SQLite, PostgreSQL and MongoDB and disabled TTL. On Cassandra the disable is conditional on the enabled attribute, so it got `ResourceInUseException` `Table <name> is not in ACTIVE state` and TTL stayed enabled (read from the code, not measured). A disable that names the enabled attribute is served as in 1.1.0.

**Who is affected.** A client that disables TTL with a name other than the enabled one. It now gets `ValidationException`, TTL stays enabled, and the TTL worker keeps deleting expired items. The client has to send the enabled attribute's name, which DescribeTimeToLive reports. A client that enables TTL with another name gets the different-attribute message in place of `TimeToLive is already enabled`. No catalog migration or configuration change is required.

### v1.2.0: a backup ARN with whitespace around it is refused, except one trailing line terminator

**What changed.** `DescribeBackup`, `DeleteBackup`, `RestoreTableFromBackup` and the `ExclusiveStartBackupArn` of `ListBackups` strip one trailing line terminator (`\n`, `\r\n`, `\r`, U+0085, U+2028 or U+2029) from the backup ARN. They refuse any other whitespace around it, as DynamoDB does (measured on 2026-11-21 and 2026-12-08). An ARN that starts with whitespace is `ValidationException` "Invalid Backup ARN", and `RestoreTableFromBackup` gives this answer before it checks `TargetTableName`. An ARN whose backup id, counted with its line terminator, is one or two characters that end in whitespace is "Invalid Backup ARN" too. Other whitespace after the ARN, two line terminators included, is `ValidationException` "Invalid Request: BackupArn is not valid". 1.1.0 trimmed all ASCII whitespace from both ends and resolved such an ARN (#617). An ARN followed by one U+0085, U+2028 or U+2029 now resolves, and 1.1.0 refused it. For a backup that does not exist, the `BackupNotFoundException` text now names the ARN as the request wrote it, its line terminator included, as on DynamoDB. `extenddb backup sync --forget-backup` trims the whitespace around each ARN it is given, so padding there is still accepted. It now also trims U+000B (vertical tab) and non-ASCII whitespace, which 1.1.0 refused.

**Who is affected.** A client that sends a backup ARN with whitespace before it, or with any whitespace after it other than one line terminator. An ARN sent as `CreateBackup` or `ListBackups` returned it is not affected. No catalog migration or configuration change is required, and a rollback to 1.1.0 brings back the trim.

### v1.2.0: a developer-mode server refuses browser and admin requests for a host it does not know

**What changed** (#635). In developer mode, a browser request gets 403 when its host is not an IP address, `localhost` or a `.localhost` name, and `server.dev_allowed_hosts` does not list it. A browser request is one with an `Origin` or `Sec-Fetch-Site` header. A request to `/management` or `/metrics` gets 403 under the same condition, with or without those headers. 1.1.0 served these requests on any host. SDK and CLI clients send neither header, so the DynamoDB API serves them on any host as before.

**Who is affected.** A browser, a management client or a metrics poller that reaches a developer-mode server by another name. The name can come from a development proxy that forwards the browser's `Host`, a hosts-file alias or a Compose service name. One example is `extenddb manage --endpoint http://extenddb-dev:18080` in another container. List each such name in `server.dev_allowed_hosts`, or use the container's IP address. `docs/dev-image.md` covers each case. Production builds are not affected. No catalog migration is required.

### v1.2.0: SQLite database files are created 0600, and the commands that open them set them to 0600

**What changed** (#691, fixes #657). On Unix, the commands that open a SQLite database set the
database file and its `-wal`, `-shm` and `-journal` files to mode 0600 when
they are wider. They do so before SQLite opens the database. They are `init`,
`migrate --yes`, `serve`, `settings`, `verify`, `destroy`, the `encryption-key`
commands (`status`, `switch`, `rewrap`, `rotate`, `reset` and
`set-data-connection`) and the `backup` commands (`list`, `purge`, `sync` and
`remove-target`). A
command that creates a missing database file creates it with mode 0600, also
under a umask that removes the owner's bits. Only regular files change, and a
file at 0600 or narrower keeps its mode. In 1.1.0, `init` and the migration
runner created a missing database file with mode 0600 less the umask. After
the engine's pool connected, `serve` and the `backup` commands set the
database file and its `-wal` and `-shm` files to 0600. They did this only for
a database configured as a plain path, and ignored a mode they could not set.
`migrate --yes`, `settings`, `verify`, `destroy` and the `encryption-key`
commands set no mode on an existing file. Now a command that cannot set a mode
fails, with `cannot set the mode of SQLite file <path>: <error>` or
`cannot set the mode of SQLite database <path>: <error>`. `destroy` continues
when it cannot set a mode, as it does in 1.1.0 when it cannot read the
catalog, and then removes the files.

**Who is affected.** A deployment whose database files are wider than 0600,
for example files that an earlier release left at 0644:

- The first of these commands that the files' owner runs sets the files to
  0600.
- On a read-only mount, these commands fail with
  `Read-only file system (os error 30)`. In 1.1.0, `settings` and `verify`
  opened such a database. They still open a read-only mount whose files are
  0600.
- For files that belong to another user, these commands fail with
  `Operation not permitted (os error 1)`. Examples are a database shared
  through group permissions, and a host directory mounted into a container
  that runs as a different user. `serve` and `migrate --yes` fail this way
  when no lock file is present. In 1.1.0 the lock file already refused that
  user for `serve`, `migrate --yes` and `destroy` whenever it existed.

When the user cannot search the directory that holds the database, `settings`
and `verify` now fail with
`cannot set the mode of SQLite file <path>: Permission denied (os error 13)`,
where 1.1.0 printed SQLite's `unable to open database file`.

For a `file:` URI with `%HH` in its path, `serve` now takes its lock next to
the file SQLite opens, at the decoded name. 1.1.0 took it at the undecoded
name. 1.1.0 served such a location only when a file also existed at that
name. A 1.1.0 server and a server of this release could then run on the same
database at once. Stop the 1.1.0 server before you start this release.

**Before upgrading** a database on a read-only mount, run one of these
commands against the same files on a writable mount, as the files' owner. For
example, run `extenddb verify --config <config>`. Or set the modes yourself as
the owner:

```bash
chmod 600 extenddb.sqlite extenddb.sqlite-wal extenddb.sqlite-shm
```

For files that belong to another user, run extenddb as that user. No catalog
migration is required.

### v1.2.0: the import and export access record quotes its table name and path

**What changed** (#772, closes #705). ImportTable and ExportTableToPointInTime log the file they read or write in one record, `import/export file access`. Its `table_name` and `resolved_path` fields are now written in their Debug form, which escapes control characters. A path that holds a line break stays on its one log line. In the text format each value is quoted (`table_name="orders"`). In the JSON format each value is that quoted, escaped text inside the JSON string (`"table_name":"\"orders\""`). 1.1.0 wrote both values as given (`table_name=orders`, `"table_name":"orders"`).

**Who is affected.** A log pipeline that parses the `table_name` or `resolved_path` field of that record. Nothing in ExtendDB reads these fields. No catalog migration or configuration change is required.

### v1.2.0: `stop` and `status` trust a PID file only while a server holds its lock

**What changed** (#710). A running server holds a lock on its PID file. A daemon held it in earlier releases too, and `serve --foreground --write-pid-file` now takes it as well. `extenddb stop` signals the process that a PID file names only while a process holds the lock of the file. When nothing holds the file and the process is alive, `stop` signals nothing. It exits 1 with a `kill <pid>` hint when something accepts connections on the port of the server at an address that `stop` probes. Otherwise it removes the file and exits 0. `extenddb status` prints `pid unknown` for a file that nothing holds. 1.1.0 signalled the process that the file named, also when the system had given that PID to another process after the server exited.

**Who is affected.** A server that 1.1.0 or an earlier release started with `serve --foreground --write-pid-file`. Such a server holds no lock on its PID file. After the upgrade, `extenddb stop` does not stop it, and `extenddb status` prints `pid unknown` for it. `stop` probes 127.0.0.1 and the bind address that its configuration file and `EXTENDDB__` variables give. When the server listens only on another address, `stop` also removes its PID file and exits 0, and the server goes on running. Stop such a server before the upgrade with the `extenddb stop` of the earlier release, or with `kill <pid>`. A daemon that an earlier release started holds the lock, and `stop` stops it. No catalog migration or configuration change is required.

### v1.2.0: `ExportTableToPointInTime` syncs its file before it answers, and a failed export removes its file

**What changed** (#735, fixes #713). Two changes to `ExportTableToPointInTime`:

- An export flushes and syncs its file, and syncs the directory that holds it, before it answers `COMPLETED`. An error from the last write, the flush or the file's sync now answers 400 `ValidationException`, `Cannot write export file`. In 1.1.0 such an export answered `COMPLETED` with an `ItemCount` that the file did not hold. A server that runs out of file descriptors during an export gives the same error. Reading the file's identity and opening its directory for the sync each take one descriptor. On macOS the file's sync is `F_FULLFSYNC`, which some network volumes, such as SMB mounts, refuse with `ENOTSUP`. An export to such a volume fails where 1.1.0 answered `COMPLETED`. The directory sync is skipped when the directory cannot be opened for it (`EACCES` or `EPERM`). It is also skipped when the directory's fsync is not supported (`EINVAL`, `ENOTSUP`, `EOPNOTSUPP` or `EBADF`). In both cases the server logs a warning, and the export answers `COMPLETED` without the directory sync, as 1.1.0 did for every export.
- An export that fails after it created its file removes it, also when the client disconnects. In 1.1.0 the file stayed at `FilePath`, and a retry with the same `FilePath` answered `Export file already exists; choose a different FilePath`. A file still stays when the server is killed or crashes during the export. It also stays when the request is cancelled while the file is being opened, or when the server cannot remove it. In the last case the server logs a warning with the path and the error.

**Who is affected.** Clients that export to a volume that refuses the file's sync, such as an SMB mount on macOS, get `Cannot write export file` where 1.1.0 answered `COMPLETED`. So do clients of a server that runs near its limit on open files. Scripts that remove a failed export's file before a retry find nothing there. Each export also waits for a flush and up to two fsyncs before it answers. No catalog migration or configuration change is required.

### v1.2.0: a daemon keeps the directory `serve` was started in

**What changed.** `extenddb serve` without `--foreground` keeps the directory it was started in as the working directory of the daemon. 1.1.0 moved the daemon to `/`. Relative paths in the configuration file, such as `[import] paths`, `[export] paths`, `server.tls.cert_path` and `server.run_dir`, now resolve against that directory, as they do with `--foreground`. Relative `FilePath` and `FileSource.Path` values in requests resolve there too (#714).

**Who is affected.** A deployment whose configuration has a relative path, and a client that sends a relative `FilePath` or `FileSource.Path`. 1.1.0 failed to start the daemon with a relative `run_dir` or relative TLS files. It also failed with relative import and export roots that its user could not create under `/`. A relative `run_dir` gave `Failed to daemonize (child): unable to open pid file`. Relative TLS files and relative import and export roots gave `Server failed to start:` with `daemon process <pid> exited during startup.` or `PID file not created within 5 seconds.`, from whichever check saw the failure first. A relative path that did exist under `/` named that directory: with `[import] paths = ["tmp"]`, 1.1.0 imported from `/tmp`, and this release imports from `tmp` under the start directory. With `run_dir = "tmp"`, 1.1.0 reported a failed start but left the daemon serving, with its PID file in `/tmp`. `stop`, `status` and `catalog-check` resolve a relative `run_dir` against the directory they run in, so run them in the directory `serve` was started in. For example: `cd <that directory> && extenddb stop --config extenddb.toml`. From another directory, `stop` exits 1 because it finds no PID file, `status` gives the pid as unknown, and `catalog-check` runs beside the daemon. Sometimes `serve` cannot enter the directory it was started in, for example after `sudo -u` from a home directory that the user of the server cannot enter. Then the daemon runs in `/` as before, and `serve` prints a warning. The daemon keeps its start directory in use, so the file system that holds it cannot be unmounted while the server runs. No catalog migration is required.

### v1.2.0: Scan and Query refuse a `ScanFilter` or `QueryFilter` value nested past 32 levels

**What changed** (#721, measured 2026-12-10). A value in the
`AttributeValueList` of a `ScanFilter` or `QueryFilter` condition may hold 32
maps or lists around its leaf. A value of 33 or more levels is refused with
`ValidationException` `Nesting Levels have exceeded supported limits:
Attributes in the item have nested levels beyond supported limit`, as
DynamoDB refuses it. An empty map or list at the bottom counts as a level. The
check runs before the table is looked up, so a table that does not exist gets
the same answer. Within a condition each value, in list order, gets the number
check and then the depth check, ahead of the operator, value count and value
type checks. A Query from a caller whose policy denies it gets the same answer
for a `QueryFilter` value. 1.1.0 served such a Scan or Query, and answered
`ResourceNotFoundException` for a table that does not exist.

**Who is affected.** Clients that send a legacy filter value nested 33 levels
or more: the request is now refused. No catalog migration or configuration
change is required.

### v1.2.0: `serve` waits for the daemon to answer `/health`

**What changed.** `extenddb serve` without `--foreground` reports `extenddb server started` once the daemon answers `GET /health`, which the server serves after its storage backend has connected. It exits 1 when the daemon exits first. 1.1.0 watched the daemon for 3 seconds and reported it started if it was still running then. A daemon that failed later was reported started (#736). A daemon that has not answered within 60 seconds is reported started, as before, with a warning on stderr, and it goes on starting. With `--port 0` the system picks the port. `serve` names that port in its banner and in the `extenddb server started` line, and the PID file is named for it, so `extenddb stop --port <port>` and `extenddb status --port <port>` find the daemon. 1.1.0 named port 0 in both lines and wrote the PID file of port 0.

**Who is affected.** A script or service manager that runs `serve` and reads its exit status. `serve` now returns when the daemon answers or exits, or 60 seconds after the PID file of the daemon appears. A last probe can add up to 3 seconds. That is less than the 90 seconds that systemd gives a `Type=forking` unit to start by default. A daemon that cannot reach its backend makes `serve` exit 1 once the startup of the backend gives up. In one run on PostgreSQL, the catalog database admitted one session, so the daemon could not open its second one. The check of 1.1.0 reported the daemon started after 3.1 seconds. This release exited 1 after 11.6 seconds. A script that stops a daemon started with `--port 0` passes the port of the `extenddb server started` line, because `stop --port 0` finds no PID file. With `port = 0` in the configuration, `stop` also needs that `--port`. With `port = 0`, `catalog-check` refuses to run while any PID file in `run_dir` names a running process. No catalog migration is required.

### v1.2.0: `dynamodb:Select`, `dynamodb:ReturnValues` and `dynamodb:ReturnConsumedCapacity` hold a value when the request omits the parameter

**What changed.** Before this release the three keys held the request's `Select`, `ReturnValues` and `ReturnConsumedCapacity` parameters only, on requests with a single authorization target. A request that left the parameter out left the key absent, and the tables of a batch and the items of a transaction never carried the keys. Each key now holds the value the operation uses when the request omits the parameter, on single-table requests, on each table of a batch and on each transaction item, as the security model manual lists: `dynamodb:Select` is `SPECIFIC_ATTRIBUTES` on a read with a projection, `ALL_ATTRIBUTES` on a read of a table without one, and `ALL_PROJECTED_ATTRIBUTES` on a `Query` or `Scan` of an index without one; `dynamodb:ReturnValues` is `NONE` on `PutItem`, `UpdateItem`, `DeleteItem` and the `Put`, `Update` and `Delete` items of a `TransactWriteItems`; and `dynamodb:ReturnConsumedCapacity` is `NONE` on `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan`, `SearchVectors` and the batch and transaction requests. DynamoDB does the same on the rows the security model manual marks measured on 2026-11-01; the others listed there (the index default, a projected `Scan`, a projected `TransactGetItems` `Get`, a `ConditionCheck`, `AttributesToGet` as a projection, and `dynamodb:ReturnConsumedCapacity` on the operations beyond those measured) follow the measured rows and the API reference and were not measured. `dynamodb:ReturnConsumedCapacity` on a `SearchVectors` was measured on 2026-12-04, 2026-12-08 and 2026-12-09. A `Select` member in a `GetItem`, which takes no `Select` parameter, no longer sets `dynamodb:Select`: the key comes from the projection, as it does on a `BatchGetItem` table and a `TransactGetItems` `Get`. A member that any other operation does not take sets no key either. A write that sets `ReturnValuesOnConditionCheckFailure` `ALL_OLD` also holds `ALL_OLD` in `dynamodb:ReturnValues`.

**Who is affected.** Any deployment with a policy statement that names one of these keys in a condition. Statements of these shapes now decide differently:

- A `Deny` gated on `StringEquals` with `dynamodb:Select` `ALL_ATTRIBUTES` now refuses a `GetItem`, `Query` or `Scan` with no projection and no `Select`, a `BatchGetItem` table with no projection and a `TransactGetItems` `Get` with no projection. Before, it refused none of them, and each returned the whole item. It does not refuse a `Query` or `Scan` of an index with no projection, which holds `ALL_PROJECTED_ATTRIBUTES`; list that value as well to refuse those reads.
- A `Deny` gated on `StringNotEquals` or `StringNotEqualsIfExists` with `dynamodb:Select` `SPECIFIC_ATTRIBUTES` refused every `GetItem`, `BatchGetItem` and `TransactGetItems` its `Action` covers, and every `Query` or `Scan` without `Select`, because the absent key satisfied it. It now stops refusing reads that project, and still refuses reads without a projection.
- An `Allow` gated on `StringEquals` with `dynamodb:Select` `SPECIFIC_ATTRIBUTES` now grants a `GetItem`, `Query`, `Scan`, `BatchGetItem` or `TransactGetItems` that projects without `Select`. Before, it granted only a `Query` or `Scan` that set `Select` to `SPECIFIC_ATTRIBUTES`, and a `GetItem` that carried a `Select` member of that value, whatever it projected.
- An `Allow` gated on `StringEquals` with `dynamodb:ReturnValues` `NONE` now grants a `PutItem`, `UpdateItem` or `DeleteItem` without `ReturnValues`, and the `Put`, `Update` and `Delete` items of a `TransactWriteItems`. Before, it refused them. It still refuses a `BatchWriteItem`, which leaves the key absent, as on DynamoDB (measured 2026-11-01). It also refuses a write that sets `ReturnValuesOnConditionCheckFailure` `ALL_OLD`, which holds `ALL_OLD`, as on DynamoDB (measured 2026-12-08). Such a write returns the stored item when its condition fails.
- A write that sets `ReturnValuesOnConditionCheckFailure` `ALL_OLD` holds `ALL_OLD` in `dynamodb:ReturnValues`. An `Allow` gated on `StringEquals` with `ALL_OLD` now grants such a `PutItem`, `UpdateItem` or `DeleteItem` with no `ReturnValues` or with `ReturnValues` `NONE`. Before, it refused them. The server authorizes two kinds of such writes once with each value. They are an `UpdateItem` with another `ReturnValues`, such as `ALL_NEW`, and the `Put`, `Update` and `Delete` items of a `TransactWriteItems`. An `Allow` gated on `ALL_NEW` alone stops granting such an `UpdateItem`, and an `Allow` must list both values. A `Deny` gated on `StringEquals` with `ALL_OLD` now refuses each of these writes. A `Deny` gated on `NONE` no longer refuses such a `PutItem`, `UpdateItem` or `DeleteItem` with `ReturnValues` `NONE`. DynamoDB did not refuse such a `PutItem` either (measured 2026-12-08).
- A `Select` or `ReturnValues` member on an operation that does not take the parameter no longer sets the key. Before, a `GetItem` that carried `"Select": "SPECIFIC_ATTRIBUTES"` and no projection passed a `Deny` on `ALL_ATTRIBUTES` and returned the whole item. An `Allow` gated on `dynamodb:Select` `COUNT` granted a `PutItem` or a `DescribeTable` that carried that member. One gated on `dynamodb:ReturnValues` `ALL_OLD` granted a `GetItem` that carried it. Now such a member is not read, as on DynamoDB (measured 2026-12-08).
- An `Allow` gated on `StringEquals` with `dynamodb:ReturnConsumedCapacity` `NONE` now grants the `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan`, `SearchVectors`, batch and transaction requests its `Action` covers that carry no `ReturnConsumedCapacity`. Before, it refused them.
- A `Deny` gated on `StringNotEquals` or `StringNotEqualsIfExists` with `dynamodb:ReturnValues` `NONE` refused every request its `Action` covered, because the absent key satisfied it. It now refuses only the requests that leave the key absent: it stops refusing a `PutItem`, `UpdateItem` or `DeleteItem` that omits `ReturnValues` and the `Put`, `Update` and `Delete` items of a `TransactWriteItems`, and still refuses a `BatchWriteItem` and a `ConditionCheck`. The same shape over `dynamodb:ReturnConsumedCapacity` `NONE` stops refusing a `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan` or `SearchVectors` and each table or item of a batch or transaction that omits the parameter.
- `Null` with value `true` on one of these keys matched every request without the parameter. It now matches only the requests that still leave the key absent: for `dynamodb:Select` it no longer matches a `GetItem`, `Query`, `Scan`, `BatchGetItem` or `TransactGetItems`; for `dynamodb:ReturnValues` it no longer matches a `PutItem`, `UpdateItem`, `DeleteItem` or transaction write item, and still matches a `BatchWriteItem` and a `ConditionCheck`; for `dynamodb:ReturnConsumedCapacity` it no longer matches a `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan` or `SearchVectors` or a table or item of a batch or transaction. A `Deny` gated on it stops refusing the requests that now hold the key, an `Allow` gated on it stops granting them, and `Null` with value `false` now matches them.
- An `Allow` gated on `StringEqualsIfExists` with `dynamodb:Select` `SPECIFIC_ATTRIBUTES` granted every `GetItem`, `BatchGetItem` and `TransactGetItems` its `Action` covered, and every `Query` or `Scan` without `Select`, because the absent key satisfied the `IfExists`. This is the Developer Guide's Example 3, which grants `UpdateItem`, `GetItem`, `Query`, `BatchGetItem` and `Scan` with a `ForAllValues:StringEquals` attribute list and a `StringEqualsIfExists` on `Select`. It now grants only reads that project, and refuses a read with no projection, which returns the whole item and so would return attributes outside the list. Check any policy copied from Example 3.
- An `Allow` gated on `StringEquals` with `dynamodb:Select` `ALL_PROJECTED_ATTRIBUTES`, the Developer Guide's Example 5 second policy, now grants a `Query` or `Scan` of an index with no projection and no `Select`, which before it refused. This depends on the index default, which follows the API reference and was not measured.

An `IfExists` or negated condition that the absent key satisfied is now evaluated against the default value, and a positive condition on a default value (`ALL_ATTRIBUTES`, `ALL_PROJECTED_ATTRIBUTES` or `NONE`) now matches the requests that hold it.

No catalog migration is required. Before upgrading, check the policies of each account for the statements above.

### v1.2.0: `serve` returns the catalog status codes in daemon mode, and `serve --migrate` applies pending migrations at startup

**What changed** (#741). `extenddb serve --migrate` applies the pending catalog migrations before the server starts, through the same run as `extenddb migrate --yes`. The `[server]` key `catalog_upgrade` sets this for every start. Its defaults keep the behavior of 1.1.0: a production build refuses a catalog with pending migrations, and a dev build applies them. Under `apply`, `[server] catalog_upgrade_lock_timeout` bounds the wait for the migration lock. [Applying Migrations at Startup](#applying-migrations-at-startup) describes both keys. In daemon mode, the default, `serve` now reads the catalog status before it forks. A refusal reaches the invoking shell on standard error and in the exit status ([Exit Codes of serve](#exit-codes-of-serve)). 1.1.0 read the status in the daemon after the fork. It wrote the refusal to syslog, and `serve` exited 1 when the daemon stopped within 3 seconds of writing its PID file.

**Who is affected.** A script or service manager that starts `serve` in daemon mode and reads its exit status, or reads syslog for a refused catalog. An earlier release refuses to start with `catalog_upgrade` or `catalog_upgrade_lock_timeout` in its configuration file, or with `EXTENDDB__SERVER__CATALOG_UPGRADE` or `EXTENDDB__SERVER__CATALOG_UPGRADE_LOCK_TIMEOUT` in its environment. Remove them before rolling back to one. No catalog migration or configuration change is required.

### v1.2.0: SearchVectors sets `dynamodb:ReturnConsumedCapacity` to `NONE` when the request omits it

**What changed** (#743). A `SearchVectors` request that omits `ReturnConsumedCapacity` carries `dynamodb:ReturnConsumedCapacity` with the value `NONE`. One that sends it carries the value sent, as before. In v1.1.0 the key was absent when the request omitted `ReturnConsumedCapacity`. DynamoDB answers as ExtendDB now does (measured 2026-12-04, 2026-12-08 and 2026-12-09 in us-east-1, each request at least twice).

**Who is affected.** A SQLite deployment, or a PostgreSQL deployment with pgvector, with a policy that gates `dynamodb:SearchVectors` on `dynamodb:ReturnConsumedCapacity`. A backend that does not serve `SearchVectors` (MongoDB, Cassandra, PostgreSQL without pgvector) refuses the request before the policy decision, as before. Every condition over `dynamodb:ReturnConsumedCapacity` on a `SearchVectors` that omits the member now evaluates as though the request sent `NONE`. Before, it evaluated with the key absent. So a condition whose result differs between those two cases now decides such a search the other way. For example, `StringEquals` `NONE`, `ForAnyValue:StringEquals` `NONE` and `Null` `false` now match the search, and `Null` `true`, `StringNotEqualsIfExists` `NONE` and `ForAllValues:StringEquals` `TOTAL` no longer match it. An `Allow` gated on a condition that now matches grants the search, and a `Deny` gated on it refuses the search. No catalog migration or configuration change is required.

### v1.2.0: ImportTable checks its `TableCreationParameters` as CreateTable does

**What changed** (#1581, fixes #771). ImportTable runs CreateTable's checks on
`TableCreationParameters` before it reads the source, and refuses with
`ValidationException` and creates no table and no import, as Amazon DynamoDB
does. 1.1.0 created a table from parameters that CreateTable refuses. Among
them are a table name of 0, 2 or 256 characters, an import that leaves out
both `BillingMode` and `ProvisionedThroughput`, throughput on a
`PAY_PER_REQUEST` table, a capacity below 1, a key that no attribute
definition names, and an unused attribute definition. Two indexes of one name
now get HTTP 400 `One or more parameter values were invalid: Duplicate index
name: <name>`, where 1.1.0 answered HTTP 500 on SQLite and PostgreSQL. A model
clause names its member under `tableCreationParameters.`, as in `Value '0' at
'tableCreationParameters.provisionedThroughput.readCapacityUnits'`, except the
key schema length clause, which stays at `keySchema`. A table name whose
length in UTF-16 code units is outside the bounds gets `TableName must be at
least 3 characters long and at most 255 characters long`, and the server
checks that length before it authorizes the request. With other table name
bounds under `[limits]`, the length text names those bounds. A name that 1.1.0
refused with the model clauses at `tableCreationParameters.tableName` before
authorization, and whose length is outside the bounds, now gets the length
sentence instead. Examples are a name of one U+0000 and a name of 128 U+1F600,
which is 256 code units.

**Who is affected.** Clients and scripts that import into a table whose
`TableCreationParameters` CreateTable refuses, such as an import with no
`BillingMode` and no `ProvisionedThroughput`. They now get
`ValidationException`, and must send parameters that CreateTable accepts, for
example `BillingMode` `PAY_PER_REQUEST`. Clients and tests that match the
1.1.0 text of a refused table name. No catalog migration or configuration
change is required.

### v1.2.0: per partition throttling is keyed by the partition key

**What changed** (#1583, fixes #779). With `throttling_enabled = true`, the
read and write buckets of one partition are keyed by the value of the table's
partition key in the `Key` or `Item` of a GetItem, PutItem, UpdateItem or
DeleteItem, with an `N` value normalized. So a hot partition key is throttled
whatever its other attributes are, as on Amazon DynamoDB. 1.1.0 keyed the
buckets by the text of the first attribute of the `Key` or `Item`, the first
by name, or the first on the wire on a build with the MongoDB backend. That
attribute could be the sort key or any attribute of an `Item`. Items that
shared that first value shared a bucket, `{"N": "5"}` and `{"S": "5"}` shared
one, and a first value that was a map, a list, a set, a BOOL or a NULL keyed
the empty string. A request whose `Key` or `Item` does not match the key
schema, a request for a table that does not exist, and a request that names
its table by ARN now take no partition bucket.

**Who is affected.** Deployments with `throttling_enabled = true`. Clients
that write or read one partition key at a high rate can now get a throttle
error (`ProvisionedThroughputExceededException` on a provisioned table,
`ThrottlingException` on an on-demand table) where 1.1.0 keyed the bucket on
the sort key or another attribute, and clients that spread their requests over
many partition keys no longer share a bucket because their first attribute
holds one value. The buckets are never dropped, so the throttle manager now
holds one bucket pair for each partition key value that a request named, about
230 bytes each at 100,000 values and 350 at a million with a 10-character
value (see Process Memory in the [deployment
guide](11-deployment-guide.md#process-memory)). No catalog migration or
configuration change is required.

### v1.2.0: every build reads a request's members in the order the client wrote them

**What changed** (#781). Every build of the `extenddb` binary keeps the order in which the client wrote the members of each JSON object in a request. 1.1.0 kept that order only in the MongoDB build and in a build of the whole workspace, such as `cargo build --release` at the root of the repository. The other builds read each object in name order. Three maps also change on every build: `ExpressionAttributeValues`, `ExpressionAttributeNames` and a PartiQL parameter map. Their checks now visit the members in the order that a Java `HashMap` of the map yields them. DynamoDB checks the values of `ExpressionAttributeValues` and the members of a parameter map in that order. A deployment sees these effects:

- On the PostgreSQL, SQLite and Cassandra builds, a request with type faults in two members gets the fault of the member written first. DynamoDB gives the same answer. 1.1.0 answered the fault of the member first by name.
- On every build, a request with two faults in one of the three maps can get another refusal than 1.1.0 gave.
- On the PostgreSQL, SQLite and Cassandra builds, ExtendDB checks the members of an item and a key in the order written. It does the same for an `M` value outside a PartiQL parameter. 1.1.0 checked them in name order. So two faults in one of them, such as an empty value and a `NULL` of false, can get another refusal than 1.1.0 gave. For a PutItem `Item`, a GetItem `Key` and an `M` value in `ExpressionAttributeValues`, DynamoDB uses the order that a Java `HashMap` of the map yields. Neither release checks these members in that order (#1013).
- On the PostgreSQL, SQLite and Cassandra builds, the `/health` answer and other JSON that the code builds list their keys in code order. 1.1.0 listed them in name order. A client that reads the JSON by key sees no difference.
- A stored `ClientRequestToken` can stop matching after the upgrade. This happens when the 1.1.0 server kept the client's order. The server compares a hash of the request's `TransactItems` with the hash it stored for the token. This release hashes a copy with the members of every object sorted by name. The other 1.1.0 builds hashed the same bytes, so their stored tokens still match. After the upgrade, a retry with the same token gets `IdempotentParameterMismatchException` for every write ExecuteTransaction. ExtendDB builds the transaction of an ExecuteTransaction with its members out of name order. A TransactWriteItems gets the exception when its members were not in name order. The mismatch lasts while the store keeps the token, at most 10 minutes on MongoDB.

**Who is affected.** A client that sends a request with two faults, on any backend. A client that retries a TransactWriteItems or a write ExecuteTransaction with the same `ClientRequestToken` across the upgrade. That applies to the MongoDB build and to a build of the whole workspace. No catalog migration or configuration change is required.

### v1.2.0: on MongoDB, concurrent conditional UpdateItem calls that create one item answer as the service does

**What changed** (#790). On the MongoDB backend, a conditional `UpdateItem`
that creates an item no longer replaces an item that another writer created
after it read the key. When the condition is `attribute_not_exists(pk)`, one
of the concurrent writers answers 200 and the others answer
`ConditionalCheckFailedException`, as Amazon DynamoDB does. 1.1.0 could answer
200 to more than one of them and keep only one writer's values, or answer
`InternalServerError` on a duplicate key error. When the condition also holds
on the created item, each writer answers 200 and its update applies to that
item. 1.1.0 could answer `ConditionalCheckFailedException` or
`InternalServerError` to such a writer, and lose its update.

A writer whose condition holds on the created item now takes the path that a
conditional update of an existing item takes. With many such writers on one
item, that path can leave most of them without an answer for over a minute,
as it does in 1.1.0 for concurrent conditional updates of an item that exists
(#1864).

**Who is affected.** Clients on the MongoDB backend that create items with a
conditional `UpdateItem` from more than one writer at a time, for example to
claim a unique key. A writer that 1.1.0 answered 200 or `InternalServerError`
after another writer created the item now answers as its condition decides on
the created item: `ConditionalCheckFailedException` when the condition fails
on it, and 200 when it holds, where 1.1.0 could answer
`ConditionalCheckFailedException` or `InternalServerError`. The change is on
tables without a global secondary index or a stream. No catalog migration or
configuration change is required.

### v1.2.0: on MongoDB, a TTL number written by ADD with fractions expires

**What changed** (#810). On MongoDB, an unconditional `UpdateItem` `ADD` on a table with no stream and no GSI, to an attribute name without a dot, with `ReturnValues` other than `ALL_OLD` and `UPDATED_OLD`, stores the `Decimal128` text of its sum. With a fractional operand that text can end in `.0`: `1699999999.5 + 0.5` is stored as `1700000000.0`. Reads return `1700000000`, as DynamoDB does, but the TTL worker read the stored text as an integer, refused it and never deleted the item. The worker now reads the integer the text holds. A TTL value with a nonzero fraction, such as `1700000000.5`, is skipped as before.

**Who is affected.** MongoDB deployments with TTL enabled on an attribute that such an `ADD` with a fractional operand has written. After the upgrade, the worker deletes those items whose expiry time has passed, in its first passes, and writes their stream records. This includes an expiry time more than five years in the past, for example `0.5 + 0.5`, stored as `1.0`: DynamoDB keeps such an item, and before the upgrade the MongoDB backend kept it only because of this defect. SQLite, PostgreSQL and Cassandra already delete such items, as the "TTL timestamps far in the past" row of the differences from DynamoDB describes. No catalog migration or configuration change is required. The other backends are not affected.

### v1.2.0: an UpdateExpression whose document paths overlap or conflict is refused

**What changed** (#811). `UpdateItem` and a `TransactWriteItems` `Update`
refuse an `UpdateExpression` whose document paths conflict, as Amazon DynamoDB
does. Two paths conflict when they part at one element that one names as a map
member and the other as a list element, as in `SET a.b = :b, a[0] = :z`. The
answer is `ValidationException` with `Invalid UpdateExpression: Two document
paths conflict with each other; ...`, naming the two paths, and nothing is
written. `UpdateItem` puts `1 validation error detected: ` ahead of the text.
The conflict is refused ahead of the table lookup, the key checks and a key
attribute update. 1.1.0 applied a conflict whose actions all fit the stored
value, such as `REMOVE a.b, a[0]` on an item whose `a` is a map. It answered
any other with `The document path provided in the update expression is invalid
for update` from the action that did not fit.

An overlap, where one path is the other or leads into it, as in `SET a = :b,
a.b = :z`, `REMOVE a.b, a.b` or `ADD s :ss DELETE s :ss`, is refused the same
way with `... overlap with each other; ...` (#507). 1.1.0 applied an overlap
whose actions all fit the stored value. When three or more paths meet, the
refusal now names the pair that the service names (#811): path one is the last
path that meets a later path, and path two is the earliest later path that it
meets. `SET a.b = :b, a.c = :z, a = :b` names `[a, c]` and `[a]`.

A `TransactWriteItems` `Update` answers a fault of its `ConditionExpression`
(a syntax error, a reserved word, an undefined `#name` or `:value`, an operand
type) ahead of a fault of its `UpdateExpression`, as `UpdateItem` does (#811).
1.1.0 answered the `UpdateExpression` fault first.

An undefined `#name` or `:value` of the `ConditionExpression` or of an update
action is refused ahead of the path check, and nothing is written (#507). The
first undefined reference is named, reading the `ConditionExpression` first and
then each action, its path and then its value. The text starts with `Invalid
ConditionExpression: ` or `Invalid UpdateExpression: `, and on `UpdateItem`
with `1 validation error detected: `. On both operations the reference is
refused ahead of an unused name or value, and on `UpdateItem` ahead of a key
attribute update, where 1.1.0 answered those first. 1.1.0 read these references
only when it evaluated them. When evaluation did not reach the reference, 1.1.0
applied the request or answered `ConditionalCheckFailedException`. It applied
`SET x = if_not_exists(y, :q)` on an item that has `y`, and `SET x = :b` with
the condition `attribute_exists(pk) OR #q = :b` on an item that exists. It
answered `ConditionalCheckFailedException` to the condition
`attribute_not_exists(pk) AND #q = :b` on an item that exists. When evaluation
reached the reference, 1.1.0 refused the request, on `UpdateItem` without `1
validation error detected: `, and for the `ConditionExpression` and a right
side `#name` also without the prefix. 1.1.0 refused an undefined `#name` in the
path of an update action ahead of the `ConditionExpression` and without
`Invalid UpdateExpression: `, except a name after the first step of a path in a
`TransactWriteItems` `Update`.

**Who is affected.** Clients that send an expression whose paths meet, or an
expression that has an undefined `#name` or `:value`. A request that 1.1.0
applied, or answered with `ConditionalCheckFailedException`, because
evaluation did not reach an undefined reference is now refused, and nothing is
written. On `TransactWriteItems` the error code changes. 1.1.0 answered
`TransactionCanceledException` with a `ValidationError` reason for an overlap
or a conflict that it did not apply, and for an undefined `:value`, a
condition or right side `#name`, or a `#name` after the first step of a path,
in an `Update` that evaluation reached. It answered with a
`ConditionalCheckFailed` reason for a condition that failed before evaluation
reached the reference. This release answers `ValidationException` and runs no
item of the transaction. No catalog migration is required.

### v1.2.0: CreateTable, ImportTable and UpdateTable enforce the table quota and the provisioned-capacity maxima

**What changed** (#831, fixes #538). Earlier releases accepted `max_tables_per_account`, `per_table_max_rcu`, `per_table_max_wcu`, `per_account_max_rcu` and `per_account_max_wcu` under `[limits]` and did not enforce them. Each refusal below is `LimitExceededException`.

- `CreateTable` and `ImportTable` refuse a new table when the account already holds `max_tables_per_account` tables (default 2,500).
- `CreateTable` and `ImportTable` refuse a provisioned throughput that takes the account over its maximum (default 80,000 read and 80,000 write units). The account holds the sum of the provisioned units of its tables and their indexes. An on-demand table holds none. They also refuse a table throughput over the per-table maximum (default 40,000 of each), and a global secondary index throughput over the same maximum. The maximum applies to the table and to each index on its own, not to their sum.
- `UpdateTable` refuses a table throughput over the per-table maximum, and a change that takes the account over its maximum. A unit that the request does not raise is not refused, so a table above a maximum can still be lowered. A table that returns from on-demand to `PROVISIONED` raises every unit it sets. Two refusals of earlier releases come before the maxima: a `CREATING` or `DELETING` table, and an index `Create` that names an index the table holds. While DescribeTable reports `UPDATING` after another change, an `UpdateTable` that sets a provisioned throughput answers `ResourceInUseException`, `Attempt to change a resource which is still in use: Table IOPS are currently being updated. Table: <name>`, before the maxima. An index `Create` with a provisioned throughput and no table `ProvisionedThroughput` or `BillingMode` beside it answers `ResourceInUseException`, `Attempt to change a resource which is still in use: Can't create or delete indexes while table IOPS are being updated. Table: <name>`, where v1.1.0 applied it. An index `Create` beside a table `ProvisionedThroughput` or `BillingMode` gets the IOPS sentence, which v1.1.0 also gives when that member changes the units or the billing mode. DynamoDB's answer to that request is not measured.

`max_policy_document_bytes` now sets the size limit of a policy document. The management API, the console and `AssumeRole` check a new policy against it, and the server loads a stored policy with it. Earlier releases used 6,144 bytes on each of these paths, whatever the key held.

`RestoreTableFromBackup` checks none of these limits (#1481).

**Who is affected.**

- An account whose tables from earlier releases already hold more than an account maximum. It can create or import no provisioned table, and it can raise no table's units, until its tables hold less than that maximum. The server still accepts an on-demand `CreateTable` under the quota.
- An account that holds `max_tables_per_account` tables or more. The server refuses its next `CreateTable` or `ImportTable`: at the default, the 2,501st table.
- A table above the per-table maximum. The server refuses an `UpdateTable` that raises it and accepts one that lowers it.
- A deployment that set `max_policy_document_bytes` below 6,144. A stored policy above the key no longer loads, and requests of its principal get `AccessDeniedException`. The management API, the console and `AssumeRole` refuse a new policy above the key. A deployment that set the key above 6,144 now accepts policies up to the key.

**Before upgrading**, set these keys under `[limits]` for each account:

- `max_tables_per_account` above its table count.
- `per_account_max_rcu` and `per_account_max_wcu` above the sum of its provisioned units.
- `per_table_max_rcu` and `per_table_max_wcu` at or above the units that any table or index must still reach.

Keep `max_policy_document_bytes` at or above the size of the largest stored policy. No catalog migration is required.

### v1.2.0: Query and Scan read an `ExclusiveStartKey` value's type descriptors as DynamoDB does

**What changed** (#848, measured 2026-12-01). Query and Scan count the type
descriptors of each `ExclusiveStartKey` value, and of each value nested in its
`L` or `M`. A member that is not a descriptor, and a descriptor whose payload
is null, are not counted. A value with no counted descriptor, such as `{}`,
`{"X": "1"}` or `{"S": null}`, is refused with `The provided starting key is
invalid: Supplied AttributeValue is empty, must contain exactly one of the
supported datatypes`. A value with two or more is refused with `The provided
starting key is invalid: Supplied AttributeValue has more than one datatypes
set, must contain exactly one of the supported datatypes`. A value with one
reads as that descriptor, so `{"S": "a", "X": "1"}` and `{"NS": null, "S":
"a"}` read as the S value `a`. 1.1.0 counted every member, so it refused a
value with two members with the more than one text even when only one was a
descriptor. It gave the empty and more than one texts without the starting
key sentence, and it answered `SerializationException` for a descriptor that
it did not know or a payload of null, at the top level or nested.

**Who is affected.** Clients that read the text of these refusals. Clients
that handle `SerializationException` for a start key value with a descriptor
that is not known or a payload of null: such a value now gets a
`ValidationException`. Clients that send a start key value with a member
beside its descriptor: this release reads the value where 1.1.0 refused it. No
catalog migration or configuration change is required.

### v1.2.0: a PartiQL `UPDATE` with more than 300 operators in its `SET` values is refused

**What changed** (#1428). A PartiQL `UPDATE` whose `SET` values hold more than 300 calls and `+` and `-` operators in total is refused with `ValidationException` `The expression contains too many operators; operator count: 301`. ExtendDB refuses it before it reads the table, as DynamoDB does. The `SET` values are counted apart from the `WHERE` condition, which keeps its own limit of 300 operators. In `BatchExecuteStatement` the refusal is the statement's own `ValidationError`, and in `ExecuteTransaction` the text follows `Validation failed in TransactStatements[<n>]: `. The other refusals that the statement gets before the table is read come first. They are a refused written value (a number out of range, a call an update cannot make, an empty bag) and a repeated first operand. They are also an operand type that an ordering comparison refuses, two `SET` paths that overlap and a `?` with no parameter. Arithmetic on a literal, or on a `?` bound to a value, that is not a number keeps the answer it had. This applies under three conditions. The operator and its operands hold no more than the 301st operator, when the calls and the `+` and `-` round them are not counted. They hold no more than the 301st operator of their own `SET` value, when those are counted. No more than 300 groups and calls are open round them. In `ExecuteTransaction` the operand type text for a `?` no longer starts with `Invalid UpdateExpression: `, as for a literal. In `BatchExecuteStatement` that error for a `?` no longer carries `TableName`, as for a literal and as on DynamoDB. 1.1.0 ran such an `UPDATE`.

**Who is affected.** Clients that send a PartiQL `UPDATE` with more than 300 operators in its `SET` values. No catalog migration or configuration change is required.

### v1.2.0: `extenddb manage` takes an empty `EXTENDDB_PASSWORD` as unset

**What changed** (#917). `extenddb manage` takes an empty `EXTENDDB_PASSWORD` as unset. With no `--password`, it stops with `No password provided. Use --password VALUE or set EXTENDDB_PASSWORD.` and sends no request. Before this change it sent the empty password. When that is not the admin's password, the server counts a failed login, and after 5 failed logins for one principal from one address in 15 minutes it refuses that principal from that address until the oldest failure leaves the window. `--password ''` is still sent as given.

**Who is affected.** Scripts that run `extenddb manage` with `EXTENDDB_PASSWORD` set to an empty value.

- For an admin whose password is empty, pass `--password ''`, and give the admin a password.
- For an admin with a real password, a script whose variable is empty by mistake got HTTP 401 and a counted failed login. It now exits 1 with `No password provided`, sends no request and counts nothing.
- The server also refuses every principal from one address after 20 failed logins from that address (`MAX_FAILURES_PER_IP`). A script that ran for several principals with an empty variable could lock out the address. It no longer sends those requests.

No catalog migration or configuration change is required.

### v1.2.0: the login refusal warning no longer names the principal

**What changed** (#918). When the login rate limiter refuses a principal from one source, it logs a warning. The warning used to hold the name the caller sent. It now holds the source and the counts only. The source is the one the limiter counts under, as in 1.1.0: the IPv4 address for an IPv4 caller, also when it connects as an IPv4-mapped IPv6 peer such as `::ffff:127.0.0.1`, and the /64 prefix for other IPv6 callers, as in the security model's Login Rate Limiting section. A client that sends a password in the name field no longer puts it in the log. On Cassandra, the error logged when the cleanup of old login attempts fails to delete them no longer names the principal either: `cleanup_old_attempts delete for <name>: <error>` is now `cleanup_old_attempts delete: <error>`.

**Who is affected.** Operators who read these lines with a script and match on `principal "<name>"` or on `cleanup_old_attempts delete for`. The warning now reads `Login refused: a principal from <source> has <n> failed attempts and <m> in flight in window`. The limits and the answers to callers do not change. No catalog migration or configuration change is required.

### v1.2.0: ExtendDB checks a PartiQL number's magnitude before its digit count

**What changed** (#1376, fixes #958). ExtendDB checks a number in a PartiQL statement against the magnitude range before the limit of 38 significant digits. The answer changes for a number with more than 38 significant digits whose absolute value is 1E126 or more, or below 1E-130. 1.1.0, 1.0.0 and 0.1.15 gave such a number `Attempting to store more than 38 significant digits in a Number`. ExtendDB now gives it the overflow or the underflow text of the magnitude check. A number whose exponent or scale does not fit a 32-bit integer still cannot be converted, as in 1.1.0. Numbers of at most 38 significant digits whose precision minus scale is exactly 2147483647, such as `1e2147483646`, now report DynamoDB's underflow. Release 1.1.0 reported overflow for them. ExtendDB refuses the same numbers as before, and only the text changes.

For example, the parameter `{"N": "1234567890123456789012345678901234567890E200"}` in `UPDATE "t" SET n = ? WHERE pk = 'k'` now gets `Number overflow. Attempting to store a number with magnitude larger than supported range`. As a literal, in `UPDATE "t" SET n = 1234567890123456789012345678901234567890E200 WHERE pk = 'k'`, the number gets that text with ` under root` after it. DynamoDB gives both of these answers. 1.1.0 gave both statements the digit count text, with ` under root` after it for the literal.

The change applies to an `N` value in `Parameters` and to a number literal in the statement text, also inside a map, a list or a set. ExecuteStatement, BatchExecuteStatement and ExecuteTransaction use this check. A literal's text still ends with its position, such as ` under root.x`, and each operation reports the fault as 1.1.0 did. A number with more than 38 significant digits and a magnitude in range keeps the digit count text. The number check of the other operations, such as PutItem, does not change.

**Who is affected.** A client or a test that matches the digit count text of 1.1.0 for a PartiQL number out of the magnitude range. Clients expecting overflow for `1e2147483646` are affected too. No catalog migration or configuration change is required.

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

- An empty `EXTENDDB_ADMIN_PASSWORD` gave the admin an empty password. Log in with an empty `--password` and give the admin a password: `extenddb manage --user <name> --password '' change-admin-password --admin-name <name> --new-password <password>`. The command then prints its warning about `--password`; here that is expected. From 1.2.0, an empty `EXTENDDB_PASSWORD` counts as unset, so only `--password ''` sends an empty password.
- On MongoDB, an empty `EXTENDDB_ADMIN_USER` gave the admin an empty name, and `list-admins` shows it as `"admin_name": ""`. That admin logs in with `--user ''`, and `change-admin-password --admin-name ''` changes its password. `delete-admin --admin-name ''` fails with `HTTP 404`. To delete the admin, first create another one: `extenddb manage --user '' create-admin --admin-name <name> --admin-password <password>`. If the admin with the empty name also has an empty password, add `--password ''` to that command, because an empty `EXTENDDB_PASSWORD` is not used as a password from 1.2.0. Then delete the document of the admin with the empty name in `mongosh`: `db.getSiblingDB("extenddb_catalog").admin_users.deleteOne({_id: ""})`.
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
