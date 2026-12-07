# Google Cloud Bigtable Setup

> See [NOTICE](NOTICE.md) for important disclaimers.

> **Experimental.** The Google Cloud Bigtable backend is experimental (`README.md`) and is not for production use. Its behavior or configuration may change across releases without a deprecation period.

## Prerequisites

- Rust 1.94.0 or later
- For local development: the Google Cloud SDK `cbtemulator` binary (`gcloud components install bigtable`) or Docker (`gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators`)
- For Google Cloud deployments:
  - A Cloud Bigtable instance (and optional second instance when separating catalog and data via `data_instance_id`)
  - An **application profile configured with single-cluster routing and single-row transactions enabled** (`allow_transactional_writes = true`)

## Building with Bigtable Support

Storage backends are mutually exclusive at compile time. Disable the default `postgres` feature and enable `bigtable`:

```bash
cargo build --release --no-default-features --features bigtable
```

Verify the compiled backend:

```bash
./target/release/extenddb version
# extenddb 1.1.0
# catalog migration 13 (bigtable)
```

## Local Setup (`cbtemulator`)

1. Start `cbtemulator` bound to loopback only:

   ```bash
   # Using an installed Google Cloud SDK cbtemulator binary:
   cbtemulator -host=127.0.0.1 -port=8086
   ```

   Or with Docker:

   ```bash
   docker run -d --name extenddb-cbtemulator \
       -p 127.0.0.1:8086:8086 \
       gcr.io/google.com/cloudsdktool/google-cloud-cli:emulators \
       gcloud beta emulators bigtable start --host-port=0.0.0.0:8086
   ```

   > **Authentication warning.** When `emulator_host` is configured in `extenddb.toml` or `BIGTABLE_EMULATOR_HOST` is set in the environment, `extenddb` connects over plaintext gRPC without Google Cloud authentication and emits a startup warning. Keep emulator endpoints restricted to loopback in local development and CI.

2. Write a minimal `extenddb.toml` (`chmod 600 extenddb.toml`):

   ```toml
   [storage]
   backend = "bigtable"

   [storage.bigtable]
   project_id = "local-dev"
   instance_id = "local-dev"
   emulator_host = "127.0.0.1:8086"
   ```

3. Initialize the catalog, data ledger, TLS certificates, default account, and admin user:

   ```bash
   ./target/release/extenddb init --backend bigtable --config extenddb.toml --overwrite
   ```

4. Start the server:

   ```bash
   ./target/release/extenddb serve --foreground --config extenddb.toml
   ```

To run the automated emulator test harness end to end:

```bash
devtools/run-bigtable-tests -- --pytest --comprehensive
```

## Google Cloud Deployment Requirements

### Application Profile (Single-Cluster Routing Required)

ExtendDB relies on Cloud Bigtable `CheckAndMutateRow` for optimistic concurrency control, 2PC intent locking, and catalog compare-and-swap mutations. Cloud Bigtable supports single-row transactions (`CheckAndMutateRow`) **only on application profiles that use single-cluster routing with single-row transactions enabled** (`SingleClusterRouting` with `allow_transactional_writes = true`). Multi-cluster routing profiles do not offer single-row transactions and reject `CheckAndMutateRow` with `FAILED_PRECONDITION`.

Create a dedicated single-cluster application profile:

```bash
gcloud bigtable app-profiles create extenddb-single-cluster \
    --project=my-gcp-project \
    --instance=my-bigtable-instance \
    --route-to=my-primary-cluster \
    --transactional-writes \
    --description="ExtendDB single-cluster transactional routing"
```

When connecting to Google Cloud Bigtable (no emulator active), `extenddb serve` calls `GetAppProfile` on the configured `app_profile_id` (or `"default"` when unset) at startup and refuses to start if the profile uses multi-cluster routing or disables single-row transactions.

### IAM Permissions

ExtendDB authenticates using `credentials_path` (a service-account JSON key file) when set, or Application Default Credentials (ADC) otherwise. Grant the service account permissions on the target instance(s) covering:

- **Data plane**: `bigtable.tables.readRows` and `bigtable.tables.mutateRows`. Conditional writes (`CheckAndMutateRow`) need these two permissions; Cloud Bigtable has no separate permission for them.
- **Table lifecycle (`init`, `migrate`, `CreateTable`, `UpdateTable`, `DeleteTable`, `destroy`)**: `bigtable.tables.create`, `bigtable.tables.update`, `bigtable.tables.delete`, `bigtable.tables.get`, `bigtable.tables.list`
- **Startup app-profile validation**: `bigtable.appProfiles.get`

Predefined role `roles/bigtable.admin` (scoped to the Bigtable instance) includes all of the above.

### Configuration Example

```toml
[server]
bind_addr = "127.0.0.1"
port = 18443
region = "us-east-1"

[server.tls]
cert_path = "/etc/extenddb/tls/cert.pem"
key_path = "/etc/extenddb/tls/key.pem"

[storage]
backend = "bigtable"

[storage.bigtable]
project_id = "my-gcp-project"
instance_id = "my-catalog-instance"
data_instance_id = "my-data-instance" # Optional: isolate data, index, txn-log, and TTL tables
app_profile_id = "extenddb-single-cluster"
credentials_path = "/etc/extenddb/service-account.json"
pool_size = 20
catalog_pool_size = 8 # Optional: defaults to the value of pool_size

[auth]
provider = "builtin"
```

### Migrations and Teardown

- **Schema & ledger initialization / upgrades**: `extenddb init` and `extenddb migrate --yes` acquire and renew the `lock:catalog_migrations` lease, verify no serving instances hold active `server_registration:*` leases, provision `__extenddb_catalog__` on `instance_id`, and provision `__extenddb_data_ledger__`, `__extenddb_txn_log__`, and `__extenddb_ttl_index__` on `data_instance_id` (or `instance_id` when shared).
- **Safe teardown (`destroy`)**: `extenddb destroy` deletes only ExtendDB's four system tables (`__extenddb_catalog__`, `__extenddb_data_ledger__`, `__extenddb_txn_log__`, `__extenddb_ttl_index__`), tables recorded in the catalog, and orphaned physical tables matching ExtendDB's exact hex naming pattern (`t<16hex>`, `t<16hex>_g<8hex>_<16hex>`, legacy `t<16hex>_g<8hex>`, `t<16hex>_l<8hex>`). Non-ExtendDB tables sharing the Bigtable instance are left untouched.

## Known Limitations

- **Experimental tier**: Not supported for production workloads (`README.md`).
- **One catalog per Bigtable instance**: ExtendDB's four system tables (`__extenddb_catalog__` on `instance_id`, and `__extenddb_data_ledger__`, `__extenddb_txn_log__`, and `__extenddb_ttl_index__` on `data_instance_id` or `instance_id`) use fixed names, so one Bigtable instance (or `instance_id` / `data_instance_id` pair) holds one ExtendDB catalog. Run one `extenddb serve` process per catalog.
- **On-demand backups (`CreateBackup`)**: Unsupported (`ValidationException: CreateBackup is not supported by this storage backend`). `ListBackups` returns an empty list, and `DescribeBackup`, `DeleteBackup`, and `RestoreTableFromBackup` return `BackupNotFoundException`. Use Cloud Bigtable's native cluster backups for disaster recovery.
- **Point-in-time export (`ExportTableToPointInTime`)**: As on the other non-MVCC backends, exports run as a synchronous paged `Scan` of the live table without a point-in-time snapshot.
- **Cross-row `Query`/`Scan` snapshot & post-commit index replay**: `Query` and `Scan` resolve `COMMITTED` 2PC intents per row (read-committed across rows rather than a single cross-row snapshot). A single-item write records its index and TTL changes in `__extenddb_txn_log__` before it commits the base row, applies them right after the commit, and then deletes the record. If the server stops, or a transient Bigtable error interrupts that step, the record stays: an LSI `Query`/`Scan` of that table rolls it forward before it reads (`ensure_lsi_read_after_write`), and `sweeper` applies it on its next pass. An LSI read reads `__extenddb_txn_log__` only for a table that has index changes this server left unapplied, and once for each table after a server start. Until the record is applied, a GSI can lack the change, and an LSI `ConsistentRead = true` read can observe pre-write state only if the record cannot be applied during the read, or if the write was acknowledged by another server process (one server per catalog is the supported topology).
- **Index row-key ceiling (`4,096` bytes)**: An item is refused with `ValidationException` before the base write commits when the row key of one of its index entries would exceed Cloud Bigtable's `4,096`-byte row-key limit. The limit applies to the whole index row key, not to the RANGE values alone. The index row key holds a 37-byte header; for each RANGE attribute of the index, the value plus 3 bytes (each `0x00` byte in the value takes 2 bytes); 35 bytes plus up to the first 64 bytes of the base partition key (each `0x00` byte in that prefix again takes 2 bytes, so up to 128 bytes); and, on a table with a sort key, the whole base sort key plus 1 byte (0 bytes on a table without a sort key). A number counts with its encoded key bytes, not its text. An index with one RANGE attribute always fits (at most `3,276` bytes). When neither the RANGE values nor the first 64 bytes of the base partition key contain a `0x00` byte, the RANGE values together can take `4,096 - 37 - 3 x (number of RANGE attributes) - 35 - min(64, base partition key bytes)` bytes on a hash-only table, or minus an additional `(1 + base sort key bytes)` on a table with a sort key: on a table with a `1,024`-byte sort key and a partition key of 64 bytes or more (with no `0x00` byte in its first 64 bytes), three RANGE values can total `2,926` bytes, so three `1,000`-byte values are refused.
- **Vector search**: `VectorIndexes` and `SearchVectors` are not supported.
- **Table and index size statistics**: `DescribeTable` always reports `ItemCount: 0` and `TableSizeBytes: 0` for the table, and `ItemCount: 0` and `IndexSizeBytes: 0` for every global and local secondary index, because Cloud Bigtable exposes no per-table row count or logical item-byte total without scanning every row.
- **Time to Live has no per-cycle limit**: one leased worker starts a pass every `ttl_scan_cadence_secs` (60 by default) after the previous pass ended. A pass reads the 16 shards of the TTL index one after the other, in pages of 100 due entries, and deletes every expired item one at a time until no due entry is left, so a pass over a large backlog runs longer than the cycle. While a table's TTL is `DISABLED`, a pass deletes the table's due index entries instead of its items; a later enable indexes every item with a TTL value again.
