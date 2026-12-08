### `StartBulkPutItems` and the bulk operation APIs (catalog migration 14)

**What changed** (#874). This release adds `StartBulkPutItems`, `DescribeBulkOperation`, `ListBulkOperations` and `CancelBulkOperation`. Migration 14, `bulk_operations`, adds the bulk put items tables on PostgreSQL and SQLite. Cassandra and MongoDB record it as not applicable.

**Migration 14, `bulk_operations`.** A catalog without migration 14 needs `extenddb migrate --yes` before a server of this release starts on it, because the server refuses a catalog with pending migrations. The migration is breaking on PostgreSQL and SQLite. A 1.1.0 server refuses the migrated catalog (`AheadIncompatible`), so a rollback to 1.1.0 restores the backup taken before the upgrade. MongoDB and Cassandra record the migration as not applicable, and 1.1.0 serves their migrated catalogs with a warning.

Upgrade in this order:

1. Stop every ExtendDB server that uses the deployment.
2. On PostgreSQL and SQLite, take the backup that a rollback to 1.1.0 restores.
3. Run `extenddb migrate --yes` with the new binary.
4. Start the servers of this release.

**Who is affected.** Every deployment, on every backend, runs `extenddb migrate --yes` once for migration 14 before a server of this release starts on it. A PostgreSQL or SQLite deployment that goes back to 1.1.0 after the migration restores the backup taken before the upgrade. A MongoDB or Cassandra deployment can go back to 1.1.0 on the migrated catalog, which 1.1.0 serves with a warning. No configuration change is required: without a `[bulk]` section the bulk operations are off, except in developer mode, which uses a filesystem store at `./.extenddb/buckets`.
