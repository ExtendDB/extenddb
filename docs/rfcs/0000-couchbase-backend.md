# RFC-0000: Couchbase Storage Backend

- Status: Draft (revision 8, 2026-12-01: answers the round-6 review. It
  corrects statements of fact and describes the code of the branch
  `fix/round6` of the reference repository (`[ref-repo]`, tip `b66f6c7`, pushed
  to the private repository), which changes how
  leases end: a `committed` lease no longer lapses after 30 s, every writer
  that takes a lease over writes through a query transaction, a
  `ConditionCheck` item keeps a `committed` lease after a clean commit, and the
  lease records whether a client transaction holds it; see "Corrections in
  revision 8" under "Transactions". Revision 7, 2026-11-28, corrected two
  statements of revisions 5 and 6 (the rule for taking over a `committing`
  lease, and what `destroy` drops) and named three more defects of the code
  behind revision 6 that are now fixed; see "Corrections in revision 7" under
  "Transactions". Most engineering items of revision 3 are implemented in the
  reference repository `[ref-repo]`, which no reviewer can read yet, so rows
  2.4, 3.5, 4.1, 4.3, 5.2 and 6.2 of the acceptance table stay OPEN. Open
  parts remain in engineering items 1, 2, 5, 8 and 12 (the YCSB run with the
  lease on every table and its refusal counts has not been run), item 13 is
  blocked on the pin, and item 15 is two OPEN gaps, Gap A (visibility after a
  commit: the commit paths keep their lease until the commit is visible, but
  the failure paths, a post-commit failure or a timed-out visibility wait, are
  still open; the order of a takeover's transaction after a committed one is
  untested; and a marker can still be lost to a process death in a short
  window, to a restore that fails twice, to its 24 h expiry, or in a mixed fleet; these leave rows 4.4 and 4.5
  OPEN in part) and Gap B (the idempotency-token read after an unknown
  outcome, fixed in the unknown-outcome arm only). The commit-point hold has
  no item of its own: it is OPEN in row 5.2, in "DynamoDB Streams" and in
  item 1; its freeze runs failed the gate both times, and a later run that
  kills the coordinating query engine reached it (24 of 200 trials) and
  resolved the staged records through the reader's transactional read, on one
  three-node harness only; see "Engineering items of revision 3")
- Author: @suravarjjala
- Created: 2026-11-04
- FCP ends: —
- Tracking issue: ExtendDB/extenddb#1183
- Acceptance rubric: RFC-0003 "Backend Acceptance Criteria"; every criterion is mapped in "RFC-0003 acceptance criteria" below
- Reference implementation: https://github.com/couchbaselabs/extenddb-couchbase.
  Read access is granted to any reviewer who asks: the invitation of
  2026-11-24 was not accepted within the seven days GitHub allows, and a new
  read invitation was sent to the first reviewer on 2026-12-01; it is pending
  and expires after 7 days
  (it is listed at
  https://github.com/couchbaselabs/extenddb-couchbase/invitations; GitHub
  answers 404 until it is accepted). The repository goes public before the Final
  Comment Period, once Couchbase's open-source release approval completes. Until
  a reviewer has read it, every `docs/`, `scripts/`, `tests/` path, QE id,
  commit id, pull-request number, Jenkins build number, pass count and timing in
  this document that comes from that repository, its demo stack or its Jenkins
  jobs is a claim that only that repository can show. Each such item is followed
  by `[ref-repo]` wherever it appears in a table or a list of results; upstream
  test files (`upstream/tests/`, the `test_*.py` names) are not so marked. `[ref-repo]` code
  is named by branch and commit: the revision-7 code is `bf67ee2`, the
  revision-8 code is the branch `fix/round6` at `b66f6c7`, pushed to the
  private repository. Dates
  of commits are UTC: the three commits of 2026-11-25 carry the author time
  2026-11-24 17:25 to 17:31 in UTC-8. Figures from Couchbase's performance CI
  (multi-node YCSB runs, 2026-10-22 to 2026-11-01) come from that CI, not from
  this repository, and no reviewer can repeat them from here; each is followed
  by `[perf-ci]`, and until a reviewer is given access to those runs they are
  claims that only Couchbase can show.
- Tier at entry: Experimental, per `README.md` "Storage backends"

## Summary

This RFC proposes Couchbase Server as a storage backend for ExtendDB, shipped
as **Couchbase Converge for DynamoDB Workloads** (crate
`extenddb-storage-couchbase`, binary `extenddb-couchbase`). It lets DynamoDB
clients — the AWS CLI, every language SDK, PynamoDB, boto3, the Node.js and Go
SDKs — run unmodified against a Couchbase cluster. The backend implements the
mandatory traits of RFC-0002 and the optional traits except vector search,
installs itself through `extenddb_storage::Backend` from a thin `extenddb` bin
with no changes to the engine, server, or auth crates, and passes the upstream
conformance suite (the numbers and the suite revision that produced each are
in "Evidence" below). Items are stored as native Couchbase JSON with the
business attributes at the document top level and one reserved `_xdb` object
for the machinery, so the same documents are usable from SQL++, Search,
Analytics, Eventing, Mobile, and XDCR. Transactions run natively over the
Couchbase query service in Rust with no sidecar. Couchbase intends to own and
maintain the backend crate under RFC-0002's contribution process. The backend
was built against ExtendDB `v0.1.x`; this RFC scopes its adaptation to the
`Storage` contract on `main`, including the code-based catalog and data
migrations every in-tree backend carries, and enters at the Experimental tier
with one server per catalog, as every backend on `main`.

## Motivation

ExtendDB's premise is one DynamoDB-compatible API over several storage backends.
Couchbase is a natural additional target for three reasons.

**Data model.** Couchbase stores schema-less JSON documents addressed by key,
with a memory-first KV engine for point operations and SQL++ (N1QL) for
secondary access. A DynamoDB item maps to one document, a `GetItem` to one KV
get, a `Query` to one indexed SQL++ range. There is no relational mapping, and
unlike a DynamoDB-JSON envelope, the stored document is the item: `amount` is a
number, `active` is a boolean, `tags` is an array.

**Operational fit.** DynamoDB applications that must run outside an AWS
region, whether by customer preference, by design strategy, or by regulation,
benefit from a choice of ExtendDB storage backends. Couchbase adds a
memory-first, horizontally scalable backend with built-in replication to that
choice. The replication, rebalance, auto-failover, backup, and multi-dimensional
scaling (KV, index, query, and search on separate nodes) that such deployments
need come from Couchbase, not from the API tier. Couchbase cross-datacenter
replication (XDCR, Enterprise Edition only) can copy the native documents to
another cluster; `docs/couchbase-side-operations.md` `[ref-repo]` covers it, including its
limits with transactions: XDCR replicates documents, not transactions, so a
dropped connection can deliver part of a transaction's writes, and Couchbase
advises against active-active replication of transactional data. XDCR is an
operator tool on this data, not a feature this RFC proposes.

**Evidence.** The backend has been built and validated end to end before this
RFC. Every `docs/...`, `scripts/...`, `tests/...` and `CONFORMANCE.md` path in
this document is a file in the reference repository; the figures are repeated
here so the RFC can be read without it, each with the suite revision and the
backend build that produced it:

- Conformance, measured 2026-09-18 with the upstream suite at `e41f370`
  against the v3.2 backend: top-level `tests/test_*.py` **912 passed, 1 xfail**
  (upstream's own expected-fail marking; 913 collected after excluding the
  files that run ExtendDB-internal infrastructure: dev mode, host CLI, web
  console, SQLite, the self-spawning `gsi_async` queue) and `tests/python/`
  **331 / 331** (`CONFORMANCE.md` `[ref-repo]`). The pinned suite the backend builds against
  is `7b828b0` on the `couchbaselabs/extenddb` fork (the pin plus six fork-only
  commits; see "Alignment with upstream `main`"). Its full run on 2026-11-24
  against backend `201f03f` `[ref-repo]` (the demo stack, same file exclusions): top-level
  **1,211 passed, 6 failed, 16 skipped, 1 xfail** of 1,234 collected, and
  `tests/python/` **331 / 331** `[ref-repo]`; on the revision-7 fix branch,
  **1,214 passed, 6 failed (the same six), 16 skipped, 1 xfail** and
  **331 / 331** (see "Runs behind revision 7"). The six: four `aws:SourceIp`
  loopback cases
  (`test_abac.py` ×3, `test_auth_integration.py` ×1) that require the server to
  see the client on 127.0.0.1, which a server behind Docker Desktop's bridge
  on the machine that ran it does not (an environment limit of that run; the
  nightly's Linux agent runs the same stack, and its next build says whether
  the loopback source survives there), and the two `test_stream_table_reuse.py` cases that `UpdateTable` stream
  changes fail today and stream lineage closes (row 5.6). The nightly that
  runs this suite is `extenddb-couchbase-nightly`; the clone stage that kept
  it on the stale `e41f370` checkout was fixed in
  couchbaselabs/extenddb-couchbase#237 `[ref-repo]`, merged 2026-11-24.
- The engineering items of revision 3 (the lease, the stream reader's
  transactional read, the descending twins, the budgets, the backfill fence,
  the scoped `destroy`, and the smaller ones) are merged on the reference
  repository's `main` as commits `b0c272f`, `5e8462b` and `f4f293d`
  (2026-11-25 UTC) `[ref-repo]`, run against the demo stack where a test
  exists (each item's row says which). The three-node harness
  (`scripts/query-txn-multinode-test.sh` `[ref-repo]`, three Couchbase nodes each
  running data, index and query, durability `majority`) ran when those commits
  merged; its commit-point hold `[ref-repo]` (see "Transactions" and "DynamoDB
  Streams") was run twice on the round-4 branch and its gate failed both times
  (see "DynamoDB Streams"), and a later run that killed the coordinating query
  engine reached the gate; the figures once quoted for the hold are withdrawn
  as untraceable. Round 4 changed the lease and the fence
  afterwards; that work is on a branch of the reference repository that is
  pushed to the private repository and not merged `[ref-repo]`. The code
  behind revision 7 (the takeover rule, the scoped `destroy`, the visibility
  wait on the single-item commit paths and the other fixes named below) is
  the fix commit `bf67ee2` `[ref-repo]`, pushed to the private repository
  and not merged; what was run, and on which commit, is under "Testing"
  ("Runs behind revision 7"). The code behind revision 8 (the lease changes
  named in "Corrections in revision 8") is the branch `fix/round6` on top of
  it, tip `b66f6c7` `[ref-repo]`, pushed to the private repository (the
  lease changes are in `5a14ccf` to `823f7e8` and `8d941da` (a test change); `e2fa27f` adds the
  identical-image rule for single-item writes, `1c44cc6` the commit-point
  harness, `389b8bc` one test, and `b66f6c7` the rename of the harness
  directory and of the names in it, the only change since the runs below); what was run on it is under "Testing"
  ("Runs behind revision 8").
- QE `[ref-repo]`: a 343-case Couchbase-specific test plan (`docs/qe/testcases.md`) run
  against a real multi-node cluster; every failure traced to code and fixed or
  filed (`docs/qe/qe-report.md`). No acknowledged write was lost in any
  rebalance, failover, node kill, churn, or API-restart test.
- Performance: YCSB through the same binding measures workload A at 2,822 ops/s
  on the 5K-record baseline and 2,096 ops/s at 1M records, with bulk load at
  ~7,400 inserts/s on the 1M-record run (`docs/ycsb-benchmark.md` `[ref-repo]`).
  Couchbase's performance CI `[perf-ci]` (multi-node YCSB runs, 2026-10-22 to
  2026-11-01) shows the
  read-heavy workload B scaling near-linearly from 3 to 18 nodes (34K to 164K
  ops/s) with flat read latency, and workload A at 5.7 ms update p99 and 3.0 ms
  read p99 at 5,000 ops/s (see "Performance characteristics"). Those runs used
  several API instances; under the one-server-per-catalog model proposed here
  the per-instance figures are the ones that apply.
- Interop: five self-asserting client apps across four languages, plus a
  reverse-ETL path that moves native Couchbase data into DynamoDB tables through
  ExtendDB.

The required gate for acceptance is `devtools/run-tests --extenddb --all
--backend couchbase` in the `couchbase-integration` CI job (see "Required
suites"); the numbers above are the out-of-tree measurements that precede it.

## Detailed design

### Scope

This RFC proposes:

- A Couchbase storage backend crate, `extenddb-storage-couchbase`, implementing
  the mandatory storage traits and the optional ones except
  `VectorSearchEngine`, selected with a `couchbase` Cargo feature.
- Installation through `extenddb_storage::Backend` and `set_backend` from a
  thin `extenddb` bin behind a `couchbase` Cargo feature, with no changes to
  `crates/engine/`, `crates/server/`, `crates/auth/`, or `crates/core/`.
- Code-based catalog and data migrations through `extenddb_storage::migrations`:
  a `MigrationBackend` for the two Couchbase stores, a ledger in each, an entry
  for every id in the registry, a migration lock and serving registrations, in
  the shape `crates/storage-mongodb` uses (see "Catalog and data migrations").
- The adaptation of the existing backend from the ExtendDB rev it was built
  against to the `Storage` contract on `main` (see "Alignment with upstream
  `main`").
- A native-JSON on-disk format (v3.2) with read-side coexistence of the prior
  out-of-tree formats.
- Native in-process transactions over the Couchbase query service.
- One ExtendDB server per catalog, as `README.md` requires of every backend, with
  a Helm chart that deploys one replica against an external Couchbase cluster,
  TLS mandatory, least-privilege Couchbase user.

This RFC does not propose:

- Changes to the DynamoDB wire protocol or API response shapes.
- Changes to the `Storage` trait. The backend will track `main`; the fixes it
  carried on a fork at its current pin (#398's bounded metrics memory, the
  #418–#421 auth cluster) are merged or submitted upstream on their own, not
  through this RFC.
- Vector search. The out-of-tree backend has a `VectorSearchEngine` over a
  Couchbase composite vector index; under RFC-0002's all-or-nothing rule for an
  optional trait it is left out of the first in-tree release, as MongoDB and
  Cassandra do, and returns in a later phase once it passes every upstream
  vector test with its approximate results recorded in
  `docs/differences-from-dynamodb.md`.
- Several ExtendDB servers on one catalog. The out-of-tree backend runs a
  stateless API tier with a leader lease and a cross-instance catalog freshness
  check; that deployment model differs from every backend on `main` and is
  proposed separately, in a follow-up RFC, once this backend is in-tree.
- Couchbase Capella (the hosted service) as a distinct target. Nothing in the
  design is self-managed-only, but Capella has **not** been validated and no
  claim is made for it here.
- Replacing PostgreSQL as the default backend.
- Online migration between backends.
- Replication or change data capture between DynamoDB tables and Couchbase.
  What exists today is one-way tooling (`scripts/cb_to_ddb.py` moves native
  Couchbase data into DynamoDB tables through ExtendDB). Per
  `docs/rfcs/README.md`, replication needs its own RFC.

### Repository structure

Today the backend lives out of tree at `couchbaselabs/extenddb-couchbase` with
ExtendDB as a git dependency pinned to a single rev. The proposed end state
follows RFC-0002: the crate moves to `crates/storage-couchbase/` in the ExtendDB
mono-repo as `extenddb-storage-couchbase`, selected by a `couchbase` feature on
the `extenddb` binary crate in the same mutually-exclusive set as `postgres`,
`mongodb`, `cassandra` and `sqlite` (`crates/bin/Cargo.toml`), with a
`crates/storage-couchbase/` entry in `.github/CODEOWNERS` naming the Couchbase
maintainers. The `postgres` feature remains the default. Following the thin-bin
model, `extenddb_storage_couchbase::backend()` returns the
`extenddb_storage::Backend` the bin installs with `set_backend`, so an
`extenddb-couchbase` image can also be shipped from a copy of `crates/bin` with
one call swapped, as `main.rs` describes. The first release that ships the crate
takes ADR-0029's new-crate steps (`packaging/README.md`, "Releasing to
crates.io").

Module layout (`backend/src/` today, `crates/storage-couchbase/src/` upstream):

| Module | Responsibility |
|---|---|
| `item.rs`, `number.rs` | DynamoDB item ↔ Couchbase document mapping; key encoding; order-preserving number encoding |
| `engine.rs` | `TableEngine`, `DataEngine`, `MetadataEngine`, `StreamEngine`, `WorkerStore`, `SnapshotEngine` (returns `Unsupported`), `BackupCatalog`, `RestoreEngine` |
| `catalog.rs` | `ManagementStore`, `AdminStore`, `SettingsStore`, `MetricsStore`, `RateLimitStore`, `AuthorizationStore`, `CatalogStore` |
| `bootstrap.rs` | `Bootstrapper`, `OperationsEngine` (CLI), `DiagnosticsStore`; the bucket preflight |
| `conn.rs` | Couchbase connection, KV helpers, durability, query-service transactions |
| `ttl_worker.rs`, `reindex.rs` | The background workers (TTL sweeper, reindex reconciler, index reconciler) |
| `config.rs`, `backend.rs` | `StorageConfig` for `[storage.couchbase]`, `ServerRuntimeHooks`, the `backend()` that builds `extenddb_storage::Backend` |
| `migrations/` | `MigrationBackend`, `CatalogMigrations`, ledgers, lock, serving registrations, the bodies (see "Catalog and data migrations") |

Access-key secrets and passwords go through `extenddb_storage::secret_cipher`
and `extenddb_storage::password`; the crate has no cipher code of its own (see
"Control plane, authentication, authorization").

### Backend installation

The backend was written against the `inventory`-based registration of
`v0.1.x`. On `main` a backend is a value: `backend()` returns an
`extenddb_storage::Backend` whose fields carry the bootstrapper factory, the
`StorageConfig` deserializer for `[storage.couchbase]`, the operations engine
(`init`, `verify`, `migrate`, `destroy`), the settings, management and
diagnostics store factories, the server-components factory, and
`catalog_migrations`, the backend's `CatalogMigrations`. The thin bin installs it
once per process with `set_backend`. The port from `inventory::submit!` blocks
to that struct is mechanical and is part of the alignment work below. No change
to the server, engine, or auth layers is required.

### Bucket layout

One Couchbase bucket holds one ExtendDB deployment, split into two scopes.

**`catalog` scope** — control-plane state: `tables`, `accounts`, `users`,
`access_keys`, `policies`, `roles`, `groups`, `sessions`, `admins`,
`login_attempts`, `settings` (the catalog version row among them),
`account_metrics`, `backups`, `extenddb_servers`, `extenddb_migrations`. The
migration lock is not in this scope: it is the `extenddb_migration_lock`
document in `_default._default` (see "Catalog and data migrations").

**`data` scope** — user data and data-plane state:

| Collection | Holds |
|---|---|
| `items` | every table's items in the default (`shared`) isolation tier, told apart by `_xdb.tid` |
| `t_<tid>` (tier 2) / `acct_<id>.t_<tid>` (tier 3) | per-table or per-account placement on the isolation ladder (§ "Multi-tenancy") |
| `stream_records`, `stream_seq` | DynamoDB Streams records (and skip markers) and the per-shard sequence counters |
| `idempotency` | `TransactWriteItems` client request tokens (10-minute retention) |
| `reindex_queue` | keys of documents edited from the Couchbase side (written by an Eventing function), which the reindex reconciler rewrites. In the reference code `init` creates it (it is in the list of fixed `data` collections, `bootstrap.rs` at `bf67ee2`) and the reindex worker creates it again at start if it is missing (`reindex.rs`); in-tree, migration 1's data body creates it (below) |
| `txn_atr` | query-service transaction records (created by `init`) |
| `txn_leases` | the per-item leases that transactions and plain writes take before writing (see "Transactions"). In the reference code `init` does not create it: the engine creates it on the first lease taken in a process, when the collection is missing (`txn_leases_ready`, `engine.rs` at `bf67ee2`). In-tree, migration 1's data body creates it (below), and the engine's first-use check stays as a guard for a bucket that predates it |
| `extenddb_migrations` | the data store's migration ledger. The reference code has none (it records one `catalog_version` document and has no data-scope ledger); it exists only in the in-tree design, written by the shared runner |

`init` creates nothing by hand: the scopes, collections and indexes are created
by the migration bodies below. The status follows `main`'s runner. A bucket
whose `catalog` scope has neither a ledger row nor the out-of-tree
`catalog_version` document is `Uninitialized`; only then does `init` read the
contents, and a `catalog` or `data` scope that holds something else is someone
else's data, which `init` refuses by name. A `catalog` scope that holds
`catalog_version` but no `extenddb_migrations` ledger is an older deployment of
this backend, from before the ledger. It is not `Uninitialized` and not
`WrittenByOlderRelease`: it is `Behind` at migration 1 with no version (exit 3),
and `migrate --yes` adopts it (the baseline body reads that document).
`WrittenByOlderRelease` is the later state, a ledger row for migration 1
followed by a write of a release that predates the ledger, and needs `migrate
--yes --reconverge`. `verify` is the readiness probe.

`destroy` drops only what the backend itself owns, and has no `--force`. It
refuses, and drops nothing, unless the `catalog` scope exists and holds the
catalog version document; a bucket with no catalog is refused even when it has
a `data` scope, because nothing then records what the backend created. With a
catalog it drops, by name: the per-table collections the catalog records; a
per-account scope whole only when every collection in it is a recorded table
collection, and otherwise only the recorded collections in it; the backend's
own fixed `data` collections, from one list shared with `init` (`items`,
the stream, idempotency, reindex-queue and transaction-record collections,
and `txn_leases`, which the engine creates on first use; that is the list of
the reference code at `bf67ee2`, `bootstrap.rs`). The data store's ledger
`extenddb_migrations` is not in that list, because the reference code has no
data-scope ledger. In-tree the list also names the ledger, so that `destroy`
drops it with the other fixed collections and the `data` scope can be dropped
when nothing foreign is left; without that entry the ledger would count as a
foreign collection and `destroy` would never drop the `data` scope. That entry
is design with no code yet. After those it drops the `data` scope
itself, only when nothing else is left in it, and the `catalog` scope last,
since it is the record a retry needs. The `catalog` scope is dropped whole,
with no check of what else is in it: its version document is taken as proof
that the scope is the backend's, so a collection someone else adds to
`catalog` is dropped with it. Indexes go with their collections. The
per-account Couchbase users the backend created for tier 3 are dropped first
when the operator's RBAC credential is configured, and are listed in the log
for the operator otherwise. Other scopes, and collections in `data` or in a
per-account scope that the backend did not record, are left alone.
Revisions 5 and 6 said that `destroy` already worked this way; the code they
cited did not (see "Corrections in revision 7"). A matching test decides
which indexes are the backend's (the keyspace and a generated name must both
be its own) wherever the backend enumerates indexes by name: the descending
twins it adds at server start and the base-index migration only touch
indexes that pass it.

### Catalog and data migrations

Out of tree the backend records a single `catalog_version` document in
`catalog.settings` and runs an idempotent, catalog-only `migrate` list. `main`
replaced that model for every backend with `extenddb_storage::migrations`: one
numbered `MigrationId` list shared by all backends, a ledger in every store, a
runner, a migration lock, and serving registrations (ADR-0023). The Couchbase
backend adopts it as follows, mirroring `crates/storage-mongodb/src/migrations/`.

- **Stores.** `StoreKind::Catalog` is the `catalog` scope and `StoreKind::Data`
  the `data` scope of the one bucket. Each gets a ledger collection
  `extenddb_migrations` with the shared `LedgerColumns`. The catalog version row
  is written with every catalog ledger row through `LedgerWrites::write_version`
  and read by the shared status check, as ADR-0023 requires; it is the same
  `settings` document the out-of-tree backend wrote, so an out-of-tree
  deployment's version is readable by the in-tree binary. Nothing deletes it.
  The out-of-tree `resource_tag_migration` marker is deleted by migration 1's
  body, as ADR-0023 decision 4 does; migration 1 records nothing for migration 2.
- **Table.** `migration()` is the exhaustive `match` from every `MigrationId`
  to a `Migration` for each store, with no wildcard arm, so the crate fails to
  compile when the registry gains an id this backend has no entry for.
  `RELEASED` pins the checksums of released bodies and `NotApplicable` reasons,
  and the crate runs `check_released` as a test, exactly as the other backends
  do. The entries for the twelve ids on `main` today:

| Id | Name | Kind, convergent | Couchbase |
|---|---|---|---|
| 1 | `baseline` | Breaking, convergent | Applies, both stores. Catalog: the `catalog` scope, its collections, their primary indexes, `extenddb_servers`, `extenddb_migrations`, the version row. Data: the `data` scope, `items`, `stream_records`, `stream_seq`, `idempotency`, `reindex_queue`, `txn_atr`, `txn_leases`, `extenddb_migrations`, the base index `idx_items_tid_pk_sk` and its descending twin, the partial `idx_items_untid`, `idx_stream_shard_seq`, `idx_stream_ts`; no primary index on `items` or `txn_atr`. Adopts an out-of-tree deployment by reading its `catalog_version` document and deletes its `resource_tag_migration` marker. |
| 2 | `resource_tag_condition_keys` | Breaking, not convergent | Applies, catalog: the shared body from `extenddb_storage`, run against the `policies` collection through `HasManagementStore`. |
| 3 | `sort_key_definitions` | — | `NotApplicable`: no Couchbase catalog predates the #259 fix; every stored definition is complete. |
| 4 | `index_table_base_key` | — | `NotApplicable`: there are no index tables; index keys are derived columns in the item document. |
| 5 | `drop_continuous_backups` | Breaking, convergent | Applies, catalog, as a body that drops the collection if present and records the row: the out-of-tree baseline created no `continuous_backups` collection, and the body guards the later `--reconverge` rule that nothing creates one. |
| 6 | `backup_catalog_index` | Breaking, convergent | Applies, catalog: the index on `catalog.backups`, the restore job fields on the restore registrations, the maintenance claim record and the catalog id. |
| 7 | `stream_pending` | — | `NotApplicable`: the Couchbase reader stops at an unresolved sequence number and resolves it by a transactional read instead of holding records back (see "DynamoDB Streams"); no new collection. |
| 8 | `restore_progress` | — | `NotApplicable`: a store-backed restore keeps its progress on the job record, as MongoDB and Cassandra do. |
| 9 | `warm_throughput` | — | `NotApplicable`: a table document holds any field; nothing to add. |
| 10 | `account_metrics` | Breaking, convergent | Applies, catalog: replaces the out-of-tree `metrics` collection with `account_metrics` keyed by account, dropping the rows recorded without one (#728). |
| 11 | `attribute_name_escape` | — | `NotApplicable`: a Couchbase JSON document holds U+0000 in a field name as JSON does; the escape is PostgreSQL's. |
| 12 | `unique_access_key_ids` | Breaking, convergent | Applies, catalog: the body verifies that `access_keys` is keyed by the ID (the document key, unique by construction) and records the row. |

The kinds and convergent flags mirror the MongoDB backend's entries for the
same ids (ADR-0023 decision 1).

- **Bodies.** Every request in a body is idempotent: `CREATE ... IF NOT
  EXISTS`, "already exists" accepted by code and left to the post-check, any
  other error stops the body so nothing is recorded. A body's post-check
  compares `describe_store` (scopes, collections, index definitions) with
  `migrations/catalog/<n>.expected.json` and `migrations/data/<n>.expected.json`
  the first time it is applied to a store.
- **Recording.** A body and its ledger row are not one commit: the Couchbase
  Rust SDK has no multi-document KV transactions, and a SQL++ transaction takes
  no DDL. The backend therefore uses the Cassandra pattern: bodies are safe to
  run again, the ledger row (and in the catalog the version row) is written
  after the body with majority durability through `LedgerWrites` and
  `record_rows`, and a crash between the two re-runs the body on the next
  `migrate --yes`.
- **Lock and registrations.** The migration lock is the
  `extenddb_migration_lock` document in the bucket's `_default._default`
  collection, which exists in every bucket, so the lock is taken before the
  baseline creates the `catalog` scope (the Cassandra backend creates its lock
  table before taking the lock for the same reason). It is taken with a KV
  insert under a 60 s document expiry and renewed every 15 s by a CAS replace,
  so a migrator that dies releases it within 60 s. Each server holds a
  registration document in
  `catalog.extenddb_servers`, renewed every 5 s (every second after a failure),
  that expires 45 s after its last renewal and counts as lost after 30 s
  without one (`ServingRegistrar`), the values ADR-0023 gives MongoDB and
  Cassandra. `migrate --yes` waits for live registrations; a server whose
  registration lapses refuses requests, registers again, re-reads the catalog
  status, and serves only if the status it started with still holds. Every
  store request checks the lock's lease first and is bounded by a request
  timeout, as the MongoDB backend does.
- **Commands.** `CouchbaseCatalogMigrations` implements `CatalogMigrations` and
  is installed in `Backend.catalog_migrations`, so `init`, `migrate --yes`,
  `migrate --forget` and `verify` reach the Couchbase bodies through the shared
  commands, and `serve` registers and checks status before opening its engine.
- **Format history.** In-tree, the baseline *is* v3.2: there are no released
  in-tree versions to migrate from. The out-of-tree dual reader for v3.1
  array-form sidecars stays in the engine for existing deployments. The
  out-of-tree base-index rebuild moves into the baseline body (an index
  definition that differs from the expected one is dropped and re-created
  there), so no shape step runs outside the migration list. A later convergent
  data migration that rewrites any remaining v3.1 sidecars to map form would
  let the dual reader retire, and is proposed, not scheduled.
- **devtools.** `check-couchbase-catalog-lock` and
  `check-couchbase-older-binary` are added next to the MongoDB and Cassandra
  checks of the same names, `check-couchbase-schema` next to
  `check-mongodb-schema`, `run-couchbase-tests` stands up a Couchbase container
  for the crate's live tests, and `devtools/run-tests --backend` gains
  `couchbase`.

### Document structure for DynamoDB items

Each item is one JSON document. The business attributes sit at the top level as
native JSON; one reserved object, `_xdb`, carries the machinery. For a table
with partition key `pk` (S) and sort key `seq` (N), a GSI on `status` (S) and
`amount` (N), and a string-set attribute `tags`:

```json
{
  "pk": "a", "seq": 1, "status": "open", "amount": 250.50, "tags": ["x", "y"],
  "_xdb": {
    "tid": "863d1c610c4054b9",
    "pk": "S#a", "sk": "N#210011",
    "_g80d88d5epk": "S#open", "_g80d88d5esk": "N#210032505",
    "ddb": { "/tags": "ss" }
  }
}
```

- `_xdb.tid` is the table id, the partition every index and query is scoped by.
- `_xdb.pk` / `_xdb.sk` are the **encoded** key values the base index sorts on
  (see "Key encoding").
- `_xdb._g<slot>pk` / `_xdb._g<slot>sk` are the derived GSI and LSI keys, one slot
  per index (name-hashed), maintained on every write.
- `_xdb.ddb` is the **type sidecar**: a map from JSON-Pointer path to the DynamoDB
  type JSON cannot express on its own — string, number, and binary **sets** (stored
  as arrays), **binary** (base64 string), and numbers too wide for a double (kept
  as an exact string). A plain item has no sidecar and is 100% ordinary JSON.
- `_xdb.body` deep-wraps bodies nested beyond the depth Couchbase will index.
- `_xdb` is the **only** reserved top-level key. A business attribute itself named
  `_xdb` is shadowed under `_xdb.shadow`. The format signal is the presence of
  `_xdb`; there is no separate version field.

A number is stored as a native JSON number only when the text
`extenddb_core::validation::number::normalize_number` produces for it is
reproduced exactly by parsing the JSON number back and formatting it with the
backend's positional (never scientific) shortest-round-trip formatter; any
other number, including one that a double holds exactly but a shortest
formatter would print in exponent form, is stored as the exact string and
recorded in the sidecar.

The format is **v3.2**. The earlier out-of-tree formats (v1 DynamoDB-JSON
envelope, v2 `item`-wrapped, v3 / v3.1) remain readable by a dual reader, so
old and new documents coexist without a rewrite. `docs/runbooks/storage-format.md`
is the source of truth, including the two forward-only rollback edges.

### Key encoding

A key attribute value is encoded to a string whose byte order is DynamoDB's
order for that type, prefixed by a one-letter type tag and `#`:

| Type | Encoding of the value | Order |
|---|---|---|
| S | `S#` + the string's UTF-8 bytes | byte order, as DynamoDB |
| N | `N#` + the order-preserving numeric encoding below | numeric order, with no precision cap |
| B | `B#` + lowercase hexadecimal of the bytes | unsigned byte order, as DynamoDB (standard base64 does not preserve it) |

The tag is one of `S`, `N`, `B` and nothing else, which the hashed form below
relies on. `_xdb.pk` and `_xdb.sk` hold these strings, and so do the derived
index columns; the index sorts on them, so the document key's own order does
not matter.

**The N encoding** (`number.rs`). The value is normalised to a sign, a digit
string `d1d2...dn` with no leading or trailing zeros, and a decimal exponent
`e` such that the value is `0.d1d2...dn × 10^e`. It is then written as:

| Sign | Layout |
|---|---|
| positive | `2`, then `1000 + e` as four decimal digits, then the digits |
| zero | `1` |
| negative | `0`, then `1000 − e` as four decimal digits, then the nine's complement of each digit, then `~` |

The leading byte orders the sign classes. The four-digit biased exponent
(bias 1000, which covers DynamoDB's 10^-130 to 10^125 with room) precedes the
digits because magnitude dominates. For negatives the exponent and the digits
are complemented so the order inverts, and the `~` terminator, which is above
every digit, makes a prefix sort after its extensions (`-1.5 < -1`); positives
need no terminator because there a prefix sorts before its extensions
(`1 < 1.5`). Encoded values from the implementation:

| Value | Encoded |
|---|---|
| `-1.55` | `00999844~` |
| `-1.5` | `0099984~` |
| `-1` | `009998~` |
| `-0.5` | `010004~` |
| `0` | `1` |
| `0.001` | `209981` |
| `1` | `210011` |
| `1.5` | `2100115` |
| `10` | `210021` |
| `250.50` | `210032505` |
| `1e125` | `211261` |
| `-1e-130` | `011298~` |

**The document key.** Each encoded component is escaped before it is joined:
`\` becomes `\\` first and then `|` becomes `\|`, so the escape is reversible
and the separator cannot occur unescaped inside a component. The raw key is
then `<table_id>#<pk_esc>|<sk_esc>` (`<table_id>#<pk_enc>`, the partition key's type-tagged encoding unescaped, on a table without
a sort key, where nothing follows it to confuse). The reviewer's example, pk `x` with sk `y|S#z` and pk `x|S#y` with
sk `z`, gives `S#x|S#y\|S#z` and `S#x\|S#y|S#z`, which differ;
`tests/test_encoding_edges.py::test_separator_in_string_key_does_not_collide`
is that case, and a partition key containing `|S#` is added to it. Main's
`extenddb_storage::util::key::encode_netstring_composite` would do the same
job; the backend keeps the escape because every document key of every v3.x
deployment is already written with it, a document key cannot be rewritten in
place, and the escape is unambiguous (a `\` is always followed by `\` or `|`).

Couchbase allows a key of 246 bytes in a named collection, and every item
lives in a named collection, so a document key over **240 bytes**, table id included, is replaced by
`<table_id>#H#<hex SHA-256 of pk_esc|sk_esc>`, which is 3 + 64 bytes past the
table id; the escaped composite is hashed, so the pairs that differ raw differ
hashed. The two forms cannot collide: the segment after `<table_id>#` begins
with a type tag (`S#`, `N#`, `B#`) in the raw form and with `H#` in the hashed
form, and `H` is not a type tag. Both forms share the `<table_id>#` prefix,
which the point operations and the `META().id LIKE` predicate of Query and
Scan use as the table's keyspace. The key is built only by `full_doc_key`, and
`scripts/lint-storage-invariants.sh` blocks any hand-built key. A point read
of a hashed key returns the document and compares its `_xdb.pk` and `_xdb.sk`
with the requested key before answering; a mismatch, which SHA-256 makes
practically impossible, is treated as a miss. `LastEvaluatedKey` and
`ExclusiveStartKey` are the DynamoDB key attributes as attribute values (the
index keys and the base keys for an index query), which the engine builds from
the last item of the page; the backend re-encodes them into the resume
predicate.

### Reads: GetItem, Query, Scan

**GetItem** is a KV binary get (`Collection::get`): no query-service hop,
sub-millisecond, always strongly consistent. **BatchGetItem** fans out KV gets.

**Query** becomes a SQL++ range over the base index
`idx_items_tid_pk_sk (_xdb.tid, _xdb.pk, _xdb.sk)`; sort-key conditions
(`=`, `<`, `BETWEEN`, `begins_with`) translate to bounds on the encoded `_xdb.sk`.
Index queries use the per-index GSI on `_xdb._g<slot>pk/sk`. Pagination carries
the DynamoDB key attributes in `LastEvaluatedKey`, and a page resumes with a
tuple comparison on the encoded columns in the same direction as its `ORDER
BY`. `ScanIndexForward=false` runs the same statement with `ORDER BY ... DESC`
and the reversed comparison. Couchbase pushes an `ORDER BY` down to an index
only when the keys are aligned with the index order and does not scan an index
in reverse ("Index pushdowns"), so the base index and every GSI and LSI index
have a **descending twin** (`<name>_desc`, every range column `DESC`) that the
descending statement uses; the twins are created, built and dropped with
their siblings, `ensure_desc_twins` gives an existing deployment's own indexes
their twins at server start (only indexes that pass the ownership test under
"Bucket layout"; it no longer touches another application's `idx_*` index),
the twins count in the index budget (see
"Multi-tenancy"), and descending paging is in the tests
(`tests/test_desc_paging.py`: base table, GSI, LSI and range queries across
several pages). Measured: `EXPLAIN` of a descending Query plans on
`idx_items_tid_pk_sk_desc` with no `Order` operator, and the ascending one on
the base index, also without.

**Scan** is a SQL++ scan of the table's partition; a parallel-scan segment is
selected by hashing the encoded primary key (`SHA-256` of `_xdb.pk` and
`_xdb.sk`, modulo `TotalSegments`), shared between the scan and the
`ExclusiveStartKey` check. Filter expressions and projections are applied by
`extenddb-core` after the read; the backend deliberately does no filter
pushdown, so a correct-but-slower path is still correct.

**Consistency.** `Query` and `Scan` run at `request_plus` (read-your-writes),
always: the trait carries no `ConsistentRead` flag, and RFC-0002 allows an
eventual read served as strong and no mode that weakens one, so the out-of-tree
`eventual` setting is dropped from the in-tree backend. Point reads and all
metadata reads are strong. The engine rejects `ConsistentRead=true` on a GSI
with DynamoDB's `ValidationException`, so the backend neither advertises nor
exposes strong GSI reads; that index reads happen to see every committed write
at `request_plus` is an implementation property, not a promise. One
observation does not fit this and is not explained: under heavy load a scan
of a new GSI missed items whose documents already carried the index column,
and returned them minutes later (see "Global and Local Secondary Indexes",
engineering item 5, **OPEN**).

### Writes and conditional writes

Writes go through the KV layer, which carries the durability level
(`durability`, default `majority`; `none` only for single-node demos).
Conditional writes are CAS-guarded: the backend reads the current document with
its CAS, evaluates the DynamoDB condition in Rust (`extenddb_core::expression`),
and replaces with the CAS it read; a CAS mismatch re-reads and retries with
jittered backoff.

**Bounds and answers.** The CAS loop runs at most 64 attempts and 10 s. A
conditional write that loses every attempt to other plain writers answers
503 `ServiceUnavailable`, which the SDKs retry, as the MongoDB backend does
after its 50 attempts; `TransactionConflictException` is answered only when the
item is held by a `TransactWriteItems` lease, or by a `committing` lease that
cannot be taken over yet (see "Transactions"). An
unconditional `PutItem` with `ReturnValues=ALL_OLD` takes the same loop, since
the old image must be the one the write replaced; at exhaustion it has written
nothing and answers 503. A bare unconditional `PutItem` or `DeleteItem` with no
`ReturnValues` is one KV write with no CAS and no retry, so two racing calls
both succeed. Every plain write also takes the item's lease first and releases
it after, on every table (see "Transactions"); on a stream-enabled table every
write is a query-service transaction, and two single-item writes that meet on
one key both succeed, the later one retrying until the same 10 s deadline and
answering 503 at its end. The lease wait has no attempt count, only the
deadline. A third case is a write that meets the `committing` lease of a client
transaction's commit whose outcome is unknown: it answers
`TransactionConflictException` after 10 s,
for up to that lease's `commit_by` (50 s at the default `txtimeout`). A second
`PutItem` that waits out 10 s behind the `committing` lease of a stream-table
or escalated write answers 503, since no `TransactWriteItems` holds the item:
the lease records whether a client transaction holds it (acceptance rows 4.1
and 4.3; the code behind revision 7 answered `TransactionConflictException`
here). These rows go into `docs/differences-from-dynamodb.md` with the
implementation PR.

**UpdateItem** has a sub-document fast path, taken only for the narrow,
provably-correct case: `ReturnValues NONE`, no condition, no stream, every action
a `SET` of a bare placeholder holding a scalar (on a v3.2 table: number, string,
boolean, null, binary, or wide number; on a pre-v3.2 table only a native-range
number, boolean, or null) or a `REMOVE`, and every touched path a simply-named
top-level attribute that is not a key, index, or vector attribute. That update
becomes a single `MutateIn` (two round trips instead of three); on v3.2 the same
`MutateIn` writes the attribute's `_xdb.ddb` pointer, so the new value's type is
pinned regardless of what the attribute held before. One `MutateIn` takes at
most 16 operations; each v3.2 `SET` takes two, so an update with more than
eight `SET` actions, or whose `SET`s and `REMOVE`s exceed 16 operations, falls
back (the lease below is a separate document, so the `MutateIn` carries no
guard operations of its own). Anything else falls back to the CAS
read-modify-write loop, which
rebuilds the sidecar. Every update path re-checks the 400 KB item limit. Writes
to stream-enabled tables and all transactional writes take the query-service
transaction path below so the stream record and the data commit together.

### Global and Local Secondary Indexes

An index does not get its own collection. Its keys are derived into the item
document (`_xdb._g<slot>pk/sk`) on every write, and one Couchbase GSI per
DynamoDB index is created over those columns, scoped by `_xdb.tid` so that in
shared mode an index sees only its own table's items (the unscoped form was a
real defect, fixed; it is now the storage-invariant lint's job to keep it fixed).
There is no secondary write to keep in sync.

`CreateTable` with many indexes issues deferred `CREATE INDEX` statements and a
single `BUILD INDEX`, cutting a 20-GSI create from 97 s to 26 s `[ref-repo]`.
`UpdateTable` GSI creation runs in two parts. On the request path, under the
server's create lock, it creates the Couchbase index and its descending twin,
builds them, backfills `_xdb._g<slot>` for the existing items once, publishes
the catalog row with the index `CREATING`, and returns. A detached task on that
server then runs the fenced second pass: it sleeps the catalog freshness window
(`EXTENDDB_CATALOG_FRESHNESS_MS`, default 2 s, plus 0.5 s), waits up to 30 s for
every write on this server that was already in flight, backfills again, and
flips the index `ACTIVE`. The server's GSI worker repeats the backfill and the
flip 75 s after the publish, which covers a task lost to a restart and any pass
that left the index `CREATING`. Before its backfill the worker waits, with the
same drain helper and the same 30 s cap as the fenced pass, for the writes
counted before it to finish; on a timeout it warns, leaves the mark and the
index `CREATING`, backfills nothing, and retries at the next interval (`38eeab5`
`[ref-repo]`, round-5 branch). It clears the mark only when its drain, its
backfill and the flip to `ACTIVE` all succeeded; a failed flip leaves the mark
for the next interval (`bf67ee2` `[ref-repo]`, a unit test of that
decision only). The 75 s is not what makes this safe: no longest
in-flight time is claimed, and the wait is what a worker pass after a drain
timeout depends on. The wait is built, not unit-tested (the helper needs a
running engine).

The fence between the backfill and in-flight writes: `main`'s
`CachedTableKeyInfoStore` is stale-while-revalidate and `UpdateTable`
invalidates it only after the backend returns, which the backend cannot observe,
so the fence does not wait for that invalidation. Instead every single-item
write checks the key info it arrived with against the backend's own catalog
view, never older than the freshness window, and takes the index list from the
view, so a write that starts after the publish plus the window carries the
index. The in-flight counter covers the writes that started earlier. It is kept
per table and per generation: the fenced pass starts a new generation and waits
only for the writes counted before it, so a busy table does not hold it. A write
takes the counter before it reads its catalog view. `TransactWriteItems` (one
guard per table) and the reindex reconciler take it too; the reconciler reads
the catalog row for every document it rewrites, one KV get per document, rather
than reusing key info cached earlier in its drain. A drain that times out leaves
the index `CREATING` for the worker's pass instead of flipping it. Each
backfilled item, and each document the reindex reconciler rewrites, is rewritten
under the item's `plain` lease, like any plain write, and what the rewrite does
depends on the lease it finds, by the one takeover rule under "Transactions"
(`bf67ee2` `[ref-repo]`): on a `transact_write` lease it skips the item
at once (the reconciler leaves it queued and logs it; the backfill counts it
skipped); on a `transact_get` or `plain` lease it waits up to 10 s and then
skips; on a `committing` lease whose `commit_by` has not passed it waits up to
10 s and then skips, except the first backfill on the request path, which
skips such an item at once instead of holding `UpdateTable` for 10 s; on a
`committed` lease, or a `committing` lease at or after its `commit_by`, it
takes the lease over by CAS, waits up to 2 s for the item's KV image to equal
a transactional read of it, and rewrites in a query-service transaction with
one `replace-expect` carrying the CAS it read (`replace_at_cas`, the path of
an escalated plain write). If the item does not settle within the 2 s, it puts
the original lease back and skips the item. The rewrite marks its own lease
`committing` before `COMMIT WORK` and keeps or releases it by the outcome, as
every single-item commit does (see "Transactions"). A skipped item makes the
fenced pass leave the index `CREATING` (`reconcile_gsi` returns an error on any
skipped item, so the flip is not reached), and the worker retries every 30 s,
so an item skipped on a `transact_write` lease, on a `plain` or `transact_get`
lease still held after 10 s, or on a `committing` lease before its `commit_by`,
keeps the index `CREATING` until a pass finds it free or past `commit_by` (the
first backfill on the request path ignores that count and never flips, so
`UpdateTable` does not fail on it). Measured in a probe on the three-node
harness `[ref-repo]`, not a guarantee: with an item under a held `committing`
lease, at the default `txtimeout` the index went `ACTIVE` about 100 to 105 s
after `UpdateTable` returned (the worker's pass, 116 s and 118 s after the
mark in two runs), and at a 1 s `txtimeout` 21.1 to 21.3 s after the mark, the
`commit_by` at that timeout. Those 19 probe runs were made before the
request-path backfill skipped such an item at once. With the skip, the
rewritten test passed 3 of 3 at a 1 s `txtimeout` on a single node on the
final code (`3988255` on the local fix branch, which is not pushed; its
backend, tests, demo and scripts are the same as the pushed commit `bf67ee2`,
see "Runs behind revision 7") `[ref-repo]`: the skip was logged about 4 ms before `UpdateTable`
returned, with no lease wait; the call still took 10.5 to 11.6 s, all of it
building the index (13.5 to 18 s before the skip); and the index went
`ACTIVE` 21.1 to 21.2 s after the mark. In those 22 runs it never went
`ACTIVE` before `commit_by`. The bound holds only while the lease resolves.
If a `committing` lease (a commit whose outcome stayed unknown) is never
released and the item never settles, every pass puts the lease back and
skips, and the index stays `CREATING` until the lease's 24 h expiry. If the
commit point is known to have passed, the lease is `committed`, which in the
revision-8 code lasts 24 h like a `committing` one and is taken over like it: a
pass that finds the item still not settled puts the marker back and skips the
item, so the index stays `CREATING` until the marker's 24 h expiry. In the code
behind revision 7 a `committed` lease lapsed 30 s after it was written and a
pass after that cleared it with no settle and rewrote the item with a plain KV
write, which cleanup could later overwrite if the item's unstaging was still
pending; the revision-8 code does not do that (see "The takeover rule" and
engineering item 15, Gap A (d)). Both bounds are
failure-path cases, not closed (engineering items 5 and 15). The counter is
per server process; with one server per catalog it covers every writer. The
sub-document fast path reads the same key info and refuses any attribute an
index names, so it is covered by the same fence.

What tests the fence, honestly. `tests/test_gsi_fence.py` `[ref-repo]` races four
ordinary writers against the create and finds every item in the `ACTIVE` index,
but it holds nothing, so a fence that waited for nothing could pass it. The held
write test (`tests/test_fault_hooks.py` `[ref-repo]`) has one hold point, after
the catalog-view read. A `PutItem` whose key info was resolved before the
publish is parked there, and the test holds it for the catalog freshness window
(`EXTENDDB_CATALOG_FRESHNESS_MS`, default 2000 ms) plus 0.5 s plus 3 s, which is
past the point where a pass that waited for nothing would have run its second
backfill and flipped the index. While the write is held the test asserts that
the index is still `CREATING`; it then releases the write and requires that the
write lands with the index column, that the index goes `ACTIVE` and that a query
on it returns the held item (`7cc900a`, round-5 branch `[ref-repo]`). Five
runs of `tests/test_fault_hooks.py` on a `fault-hooks` build on the
single-node demo stack (`PutItem` only), one run each, passed the held-write
test, the first four on the earlier form of the test and the fifth on the
rewritten form `[ref-repo]`; on the revision-7 fix branch the whole file gave 10
passed and 3 skipped, twice (see "Runs behind revision 7"). Negative control
(same stack and build, `[ref-repo]`): with the early return added to the one
function both drain
waits share, so that neither the fenced pass nor the worker's pass waits, the
rewritten test failed at "index left CREATING while a write was held: ACTIVE" in
two of three runs, and failed once with a client read timeout that has no
explanation yet; no patched run passed. The unpatched build passed the same test
once, in 8.5 s. That shows a fence with no drain fails this test. It does not
show that a short or partial drain, or a fault in only one of the two passes, is
caught (both were removed together), nor the multi-server case. The
guard before the view read, the transaction guard, the reconciler change, the
worker's drain wait and the in-flight counter are built, not unit-tested (no
test touches them), with no dedicated test; the reconciler held-write test is
a skipped stub (**OPEN**). The background `committing` takeover has a
`fault-hooks` test that holds a lease `committing` and requires the index to
stay `CREATING` until `commit_by` (the probe figures above); its rewritten
form, which polls for `ACTIVE` instead of checking once after a fixed sleep,
passed 3 of 3 at a 1 s `txtimeout` on the final code (single node; the test is
skipped at other timeouts).

`tests/test_gsi_fence.py` is not a clean pass. It failed 3 times in about 83
runs at commits of the revision-7 fix branch, each time while another heavy
job loaded the same machine: once with 33,727 of 133,727 items missing from
the `ACTIVE` index, once with the failure text lost, and once in a diagnostic
under deliberate heavy load (two write loops, CPU and disk load), where it
failed 1 of 40 runs. 50 runs at four commits under lighter load, including
three parallel write loops, passed, and 20 runs at an older commit under the
diagnostic's heavy load passed; 1 failure in 40 against 0 in 20 is not a
different rate at these counts `[ref-repo]`.

No fence race was observed. In the diagnostic's failure, 243 of 100,243 items
(one contiguous run from one of the four writers) were absent from the index
scan that the test runs when the index goes `ACTIVE`. Every one of them
already carried the index column in KV, the catalog said `ACTIVE`, and a
`request_plus` SQL++ count through the index and a `Query` on the index a few
minutes later both returned all 100,243. A fence race would leave the column
absent, and on at most one in-flight item per writer, so the failure does not
fit one. What it shows is a scan, which the backend runs at `request_plus`
(see "Consistency" under "Reads: GetItem, Query, Scan"), that missed items whose documents
already carried the column. The cause is **OPEN**: either the indexer's
visibility lagged, or the consistency the backend asks for is not what the
query path applied. The failure coincided with heavy load on the machine;
that is not shown to be its cause. The first failure (33,727 missing, a
quarter of the items) is unexplained; nothing was kept from it to check
whether those items carried the column. Both questions are in engineering
item 5, and row 2.4 stays OPEN for them as well as for the reference
repository. I do not claim the fence is race-free.

One question about the fence is open and untested, from reading the code
only: the backfill finds items by a SQL++ scan, so an insert still staged
under a lease is not seen and is not counted as skipped. After a clean commit
this cannot hold the flip early, because the writer's in-flight guard is
held until its visibility wait ends, and a successful `COMMIT WORK` has
unstaged the insert by then. After a post-commit failure or a visibility wait
that timed out, the guard drops while the insert may still be staged, so the
fenced pass could flip the index `ACTIVE` without it; the item would then be
missing from scans of the new index until the worker's pass about 75 to 105 s
later re-scans and backfills it (engineering item 5).

`index_num_replicas` sets `num_replica` on every index the backend creates,
failing closed when the cluster has too few index nodes. Multi-part RANGE keys
are implemented on every part and not yet exercised (engineering item 13): the backend derives one column per part
(`_g<slot>sk`, `_g<slot>sk1`, ...) and builds per-part predicates with tuple
pagination. The engine classifies the conditions: `resolve_multipart_with`
(upstream commit `f49c5f82`, #429, 31 October) is what hands the backend a
per-attribute condition set. At the pinned engine revision `7b828b0` that
function does not exist and the engine refuses a multi-condition Query on such
an index before the backend sees it, so the per-part predicates are implemented
but not yet exercised by the upstream multi-part tests (engineering item 13).
The pin moves to a revision containing `f49c5f82` before that item can pass.

### Transactions

The Couchbase Rust SDK ships no distributed multi-document KV transactions, but
the **query service** exposes ACID transactions to every client
(`BEGIN WORK` / statements / `COMMIT WORK`). `TransactWriteItems`,
`TransactGetItems`, and every write to a stream-enabled table run as one such
transaction **in process, in Rust**; there is no sidecar and no dependency beyond
Couchbase. All statements of one transaction must execute on the node that ran
`BEGIN WORK`, so the engine pins each transaction to a query node (carried in the
opaque txid), round-robins across nodes, retries `BEGIN` on the next node, and
re-discovers the node list when all cached nodes fail. Durability is mapped from
`durability`; `txtimeout` is `txn_timeout` (default 30 s). Transaction records
live in `data.txn_atr`. A failed statement inside a SQL++ transaction rolls back
that statement only, so the backend issues `ROLLBACK WORK` itself whenever a
statement it needs fails, the idempotency-token insert included; a cancelled
transaction's token is released, so a retry with the same token runs again once
the condition holds, as `tests/test_conditional_atomicity.py` expects.

**Plain writes and transactions on one document.** Couchbase's transactions
documentation says a non-transactional write must not touch a document while a
transaction that involves it is in progress, because it can interfere with the
transaction's updates or be overwritten, and says a non-transactional actor cannot see a transaction's staged
insert of a key that does not exist yet. The backend therefore does not let its
own writers meet at the document: on every table, **ExtendDB's plain writes and
transactions exclude each other through one lease document per item**. The
exclusion itself rests on KV insert's fail-if-exists, which Couchbase
documents, but the design depends on two Couchbase behaviours that are not
taken from Couchbase's documentation: assumption A1 of "The takeover rule"
(the query service passes a transaction's commit point no later than
`txtimeout` after `BEGIN WORK` plus the 15 s slack), and `COMMIT WORK`
answering only after the unstaging of every document (stated where the commit
sequence is described, under "Transactions"). Neither is verified against
Couchbase's documentation, and the second was read from the source of the
transaction library the query service uses and not verified at the query
service. There is no per-table switch: the first
transaction on a table needs no state change, and no plain write can have read a
stale "no transactions here" view.

- The **lease** is a document in `data.txn_leases`. Its key is the lower-case
  hex SHA-256 of the item's scope, collection and document key, so it is always
  64 bytes, under Couchbase's 246-byte key limit whatever the item key. It is
  taken with a KV insert (fail-if-exists, which is the whole mechanism) and
  carries `id` (a per-request id), `op` (`transact_write`, `transact_get`,
  `plain`, `committing` or `committed`), `exp` (wall-clock milliseconds,
  compared on every server that reads it; the native expiry is the backstop),
  on a `committing` lease `commit_by` (below), `txn` (whether a client
  transaction holds the lease: true for `TransactWriteItems` and
  `TransactGetItems`, false for a plain write, a stream-table write and an
  escalated write; a lease without the field, written by an older binary, is
  read as held by a transaction), and, when the request has a
  `ClientRequestToken`, `tok`, the SHA-256 of the account and the token (the
  token itself is not stored). A lease is three KV operations around a write:
  the insert, a get that reads it back with its CAS, and a remove by that CAS,
  which checks the owner `id` first. Every lease insert, replace and remove
  carries the backend's `durability` (`majority` by default), so a lease is
  not lost in a failover unless the operator turned durability off. The native
  expiry is 10 s for a transaction's lease (renewed), 30 s for a plain KV
  write's, `txtimeout` plus 20 s when taken for a plain write that runs as a
  query-service transaction (an upper bound: while the transaction runs the
  lease is renewed every 3.3 s to 10 s past the renewal, so after the first
  renewal it lapses 10 s after the last one), and 24 h for `committing` and
  for `committed`. A `committed` lease therefore does not lapse on a short
  timer (the code behind revision 7 let it lapse 30 s after it was written);
  the 24 h is a backstop for a stranded document, and the marker normally ends
  when the next writer's own commit is visible (see "The takeover rule"). A
  taker that puts a marker back (after a failed settle, or because its own
  transaction committed nothing) restores it as it was, with its original
  `exp` and the native expiry it had left (at least 60 s, at most 24 h), so
  a restore does not move the marker's `exp`, though a lapsed marker is kept for at least 60 s after each touch, and a clean commit that proves nothing (a `ConditionCheck` or an identical image, also over a taken marker) writes the marker again with a fresh 24 h.
- **The takeover rule.** A `committing` lease is written just before `COMMIT
  WORK`, so it can mean "the commit may still be in flight" as well as
  "committed, not yet visible to KV reads". It carries `commit_by` = the
  instant it was marked + `txtimeout` + 15 s (the HTTP slack the backend
  allows a `COMMIT WORK` the query service is still finishing) + 5 s, which is
  50 s after the mark at the default `txtimeout`. A `committed` lease is
  written once the commit point is known to have passed (`COMMIT WORK`
  returned success, or the token proves it) and either the bodies are not yet
  visible to KV reads, or the commit did not change the item's image, so that no
  read can show it unstaged (a `ConditionCheck` item, an unchanged image; see
  "A `TransactWriteItems`" below). One rule, used by every taker (a
  `TransactWriteItems`, a plain write, a background rewrite): a `committed`
  lease may be taken over at once; a `committing` lease only at or after its
  `commit_by`; no other live lease ever. A `committed` or `committing` lease
  whose `exp` has passed but that is still in the bucket (the expiry pager
  lags) is taken over like a live one and never just deleted
  (`takeover_allowed`, `is_lapsed_marker`, revision-8 code `[ref-repo]`; the
  code behind revision 7 deleted such a lease). Before
  `commit_by` a `committing` lease is waited on like any live lease. A taker
  that takes a lease over by CAS then waits up to 2 s for the item's KV image
  to equal a transactional read of it (the commit unstaged), and decides only
  from that image; if it does not settle, the taker puts the original lease
  back and gives up (a `TransactWriteItems` cancels with `TransactionConflict`
  on that item, a plain write answers 503 with nothing written, a background
  rewrite skips the item). Every taker writes through a query-service
  transaction, which Couchbase orders after the committed one, and none clears
  a marker and then writes by KV: a plain write, a stream-table write, the GSI
  backfill and the reindex reconciler (through `replace_at_cas`) and a
  `TransactWriteItems`. What the taker does with the marker when it ends
  depends on what its own transaction did: a commit that a KV read shows with a
  changed body releases the lease; a commit that proves nothing about the item
  (a `ConditionCheck`, an unchanged image) rewrites it `committed`; a
  transaction that committed nothing (a failed condition, a rollback, a
  cancellation, a failed settle, an absence check, a request dropped by its
  client) puts the marker back; an unknown outcome keeps `committing`.
  `TransactGetItems` never takes a lease over. Two
  assumptions carry the rule, and neither is checked against Couchbase's
  documentation: (A1) the query service does not pass a transaction's commit
  point later than `txtimeout` after `BEGIN WORK` plus the 15 s slack; (A2)
  the clock of the ExtendDB server does not step forward by more than the 5 s
  margin between the mark and the check. The server that writes `commit_by`
  is also the one that compares it, so a difference between the clock of the
  ExtendDB server and that of the query node does not move the takeover
  earlier by itself: the query node times `txtimeout` on its own clock. The
  takeover comes early only if the wall clock of the server that wrote
  `commit_by` steps forward between the mark and the check; a restart of that
  server on a host whose clock is ahead has the same effect, because the
  check is then made by another process reading a later clock. The
  deployment is to run NTP, which Couchbase already requires for transactions
  (that requirement is not re-checked here, and neither is that the hosts of
  the reference deployment run it). No run has held a `COMMIT WORK` past `commit_by`, so
  what happens if A1 fails is not tested (engineering item 1). The rule
  trades availability for that safety: until `commit_by` (50 s at the default
  `txtimeout`) a `TransactWriteItems` on the item cancels after 2 s and a
  plain write answers `TransactionConflictException` after 10 s when a client
  transaction holds the lease and 503 when none does (below).
  If the commit point passed but the item does not settle (its unstaging
  stuck, for example after a node failure), every taker's settle fails (503
  for a plain write, `TransactionConflict` for a `TransactWriteItems`, a skip
  for a background rewrite) and the taker puts the marker back, for as long as
  the marker is there. Both markers now last until a writer ends them, with
  the same backstop: a `committed` marker (written after a post-commit
  failure, a visibility wait that reached 15 s, an unknown outcome that the
  token resolved as committed, or a clean commit with a `ConditionCheck` or an
  unchanged image) and a `committing` marker (an unknown outcome that no token
  resolves: no `ClientRequestToken`, or a token read that itself fails; its
  takeover is allowed from `commit_by`) both expire 24 h after they were
  written. So a stuck unstaging blocks every writer of the item, the plain
  writes, the transactions and the background rewrites, for up to 24 h, as
  "Global and Local Secondary Indexes" says of the backfill; the code behind
  revision 7 blocked them for 30 s after a `committed` marker and then let a
  plain write through by KV. That is the price of the change. No run has
  produced a stuck unstaging, so how long it would block is not measured.
  What can still reach a document by KV write after a marker has been cleared
  is **OPEN** (engineering item 15, Gap A (d)): a server process that dies, or
  a runtime that shuts down, between a taker's takeover and the taker's own
  `committing` mark (until that mark the taker's lease has only its short
  expiry, so the next writer finds an expired lease and writes by KV while the
  original document may still be staged); a restore that fails twice in a row;
  a marker that reaches its 24 h expiry; and a mixed fleet. In those cases the
  write lands on a document that may still carry the committed transaction's
  staged mutation (a non-transactional write during a transaction, which
  Couchbase's transactions documentation says can be overwritten by the
  transaction's updates), and the cleanup that later completes the unstaging
  can overwrite it: an acknowledged write could be lost. None of them has been
  produced by a run. A three-node probe on the code behind revision 7
  (fault-hooks image, `commit.postcommit` injection) showed the 30 s lapse:
  the `committed` markers, those on `ConditionCheck` items included, expired
  after 30 s; a `PutItem` 2 s later took the marker over and ran as a query
  transaction, and a `PutItem` 32 s later was a plain KV write with no wait for
  unstaging. On the revision-8 code a single-node run (`durability = none`)
  found the `committed` marker still present 35 s after it was written, the
  next `PutItem` taking it over and running as a query transaction, and the
  lease cleared afterwards `[ref-repo]`. The overwrite itself is not reachable
  with the existing fault hooks, because every one of them injects after a
  finished `COMMIT`, so no document was still staged; a hook that holds a
  document staged would be needed, and the change closes the window by design,
  not by a reproduction.
- A **`TransactWriteItems`** takes a lease on every target item, including
  `ConditionCheck` items and keys that do not exist yet, in sorted order, and
  stages its writes. A live foreign `transact_write` lease cancels it at once;
  a `plain` or `transact_get` lease, or a `committing` lease before its
  `commit_by`, is waited on for up to 2 s. A cancellation names only the
  contended item: `TransactionConflict` at that action and `None` at every
  other, in input order, as DynamoDB does. A request with a
  `ClientRequestToken` waits on a lease only when the lease's `tok` is its own
  (a concurrent retry of the same request); any other holder is a conflict. It
  renews every lease every 3.3 s by a CAS replace from its own task. Before
  `COMMIT WORK` it verifies by CAS that it still owns every lease; a lease it
  lost (a renewal failed, or expired) makes it `ROLLBACK WORK` and answer a
  cancellation, so nothing it staged reaches a document while any other
  ExtendDB writer holds the item's lease. Where no contended item is known (a
  lease lost at that check, a failed `COMMIT WORK`, or an exhausted attempt
  budget), that cancellation marks every action `TransactionConflict`. Then it
  rewrites its leases to `committing` with `commit_by` by CAS and sends
  `COMMIT WORK`. A successful `COMMIT WORK` answers only after every
  document's unstaging write has succeeded; an unstaging failure after the
  commit point is reported as a post-commit failure (Couchbase error 17018).
  This rests on reading the source of the transaction library the query
  service uses, and on the assumption that the query service's `COMMIT WORK`
  answers only after that library's commit callback; it was not verified at
  the query service itself and is not taken from Couchbase documentation. It
  is consistent with every probe below (among them 800 single-node rounds of
  a `ConditionCheck` followed at once by a `PutItem` on the same item, with
  no lost write, and 2,400 rounds of the same on the three-node harness at
  `durability = majority` on the code behind revision 7 (`3988255`), plain and
  stream-enabled tables, sequential, concurrent and hammer modes, with no lost
  acknowledged write and no commit visibility wait that read a document twice
  (a different set from the 4,000 rounds on `823f7e8` and the 2,000 on
  `389b8bc` under "Runs behind revision 8"); engineering item 15). After a successful
  `COMMIT WORK` the backend answers success only
  after a KV read of every staged document (a put, a create, a replace, a
  delete, and the idempotency token) shows the committed body, or its absence
  for a delete, within 15 s, and then deletes the leases of the items whose
  body changed; that read is therefore a check, not the guard.
  Past 15 s the success is still answered and the leases are rewritten
  `committed`. On a post-commit failure the leases are rewritten `committed`
  and success is answered at once, with no visibility wait (Gap A, engineering item 15). A
  `ConditionCheck` restages its identical image, so no body comparison can
  show it unstaged, and the same holds for a put of the image the item already
  has, an update to the value it has, and a delete of an absent item, in a
  `TransactWriteItems`; a single-item write whose staged image equals the
  pinned image keeps its lease `committed` under a narrower rule ("Corrections
  in revision 8", (B)). Before
  each attempt commits, the backend reads the current image of every mutation
  action by KV, in one parallel round (up to 100 reads for 100 actions), to
  find those; an image it cannot read counts as unchanged. After a clean commit the
  lease of such an item, and of a `ConditionCheck` item that has no mutation
  on the same key, is rewritten `committed` (24 h) and not deleted, so the next
  writer of the item takes the marker over and writes through a query-service
  transaction (the code behind revision 7 deleted a `ConditionCheck` item's
  lease with no check at all, resting on the premise that `COMMIT WORK`
  answers only after the unstaging, which is not from Couchbase's
  documentation; see Gap A (e)). An absence check stages nothing and its lease
  is deleted, or put back if this transaction had taken a marker over. A
  lease this transaction took over from a marker is released only where its own
  commit shows a changed body; a transaction that is cancelled, fails its
  condition, rolls back or commits nothing puts the marker back, so a
  `ConditionCheck` transaction that fails still leaves the earlier marker
  where the next writer finds it. This is **OPEN** in part (Gap A (b), engineering
  item 15, against row 4.4): the order of a takeover's transaction after a
  committed one is untested.
  The whole request, leases included, runs detached from the client
  connection, so a client that drops the request does not strand its leases.
  Every lease delete is a CAS remove that checks the owner id first.
- A **plain write** (`PutItem`, `UpdateItem`, `DeleteItem`, `BatchWriteItem`)
  takes the same lease with `op = "plain"` before it writes and deletes it
  after; a bare `PutItem` becomes lease insert, KV write, lease get, lease
  remove. When the insert fails: a `transact_write` lease answers
  `TransactionConflictException` at once, which is DynamoDB's answer while a
  transaction holds the item; a `transact_get` or `plain` lease is retried with
  jittered backoff until the 10 s deadline (there is no attempt count on the
  lease wait; the 64 attempts belong to the CAS loops), and the write answers 503
  at its end; a `committing` lease before its `commit_by` is waited on the
  same way, and at the 10 s deadline the write answers
  `TransactionConflictException` when the lease says a client transaction
  holds it (`txn`), since a transaction is ongoing for the item, and 503 when
  it does not (the `committing` lease of a stream-table write or of an
  escalated write, whose commit may still be in flight; a lease with no `txn`
  field counts as a transaction's);
  a `committed` lease, a `committing` lease at or after its `commit_by`, or one
  whose `exp` has passed but that is still in the bucket, is
  taken over by the rule above, and the write runs as a query-service
  transaction, which Couchbase orders after the committed one, holding the
  lease across it; it never writes that item by KV while it holds a marker it
  took over. That escalated write, and every single-item write on a
  stream-enabled table, marks its own lease `committing` with `commit_by`
  before `COMMIT WORK` and, when it returns, releases the lease only on a
  commit that a KV read shows within 15 s; it puts the marker it took over back
  on a definite "not committed",
  rewrites the lease `committed` on a commit that is not yet visible, and
  leaves it `committing` when the outcome is unknown. A request dropped by its
  client while it holds a marker it took over (a client timeout) puts the
  marker back through a guard that runs when the request is dropped, unless
  the runtime is shutting down. A background rewrite
  that took a lease over (`replace_at_cas`) follows the same table
  (revision-8 code `[ref-repo]`).
- A **`TransactGetItems`** that meets a `committing` or `committed` lease does
  not take it over. A `committed` lease is ended by no one but the next writer,
  so waiting on it would only cost the read its whole wait, and the read goes
  transactional at once; for a `committing` lease it waits 2 s of its 5 s (the
  committing cut). It then reads that key inside a throwaway query
  transaction, which sees the
  latest committed version (before a still-running commit reaches its commit
  point, that is the version before it), and repeats the whole read until two
  passes agree, all inside the same 5 s (see "TransactGetItems"). A key left
  under a `committed` marker by a `ConditionCheck` transaction therefore costs
  every `TransactGetItems` on it two transactional passes until a plain write
  ends the marker.
- **A lease is a bound, not a fence.** A plain write finishes well inside its
  lease in normal operation, and a transaction checks its own leases by CAS
  before it commits, but nothing re-checks a plain write's lease between taking
  it and its KV write, and a bare `PutItem` is one unfenced KV write. A process
  stalled for longer than the lease (30 s for a KV write) can still land a write
  after the lease lapsed, and nothing bounds how late that write lands: the
  lease length bounds how long contending writers wait and how long a crashed
  holder blocks its key, and the transaction's pre-commit CAS check covers the
  transaction's own leases, not a stale plain write that lands later. The
  durability level makes each write durable; it does not bound when a stalled
  write lands. The design accepts that, as any lease without a fencing token
  does.
- **Every ending path deletes the leases, except the ones that must keep them.**
  A `TransactWriteItems` that cannot take its leases, whose condition fails,
  that rolls back, whose lease is lost, or whose `txtimeout` expires before the
  commit point deletes the leases it holds before it answers (a lease it took
  over from a marker it puts the marker back instead), so a plain write
  after it is not refused until the 10 s expiry. A commit that is not yet
  visible to KV reads, or that proves nothing about the item, keeps its leases
  as `committed`, and a commit whose
  outcome is unknown keeps them `committing`, so the next writer orders itself
  after a transaction that may have applied, for as long as the lease is live
  (24 h for both; what follows the 24 h is under "The takeover rule").
  Single-item writes that run as a
  transaction (escalated writes, stream-enabled tables, background takeovers)
  follow the same rule. A request abandoned by its client mid-transaction
  still releases its leases, because the request runs detached; a panic
  inside the detached section skips the release, and the native expiry (10 s,
  or 24 h for a marker) is the backstop (a panic after a takeover and before
  the taker's own `committing` mark loses the marker, which is the window of
  Gap A (d)). The renewal of the leases
  (every third of the 10 s lease, `keep_txn_leases`) stops on every exit path
  of the section, a panic included: it runs as its own task that ends when
  its stop signal is sent or when the sender is dropped, and a panic drops
  the sender as it unwinds (`engine.rs` at `bf67ee2`, `keep_txn_leases`; no
  `panic = "abort"` setting was found in the reference manifests or in `main`'s
  workspace manifest). The renewal that is in flight at that moment can
  still complete once, so after a panic the lease lapses up to 10 s after
  that last renewal. This is read from the code and is not unit-tested; the
  panic of a detached section is tested only to the extent that it answers a
  neutral error (`a_panicking_detached_section_reports_a_neutral_error`).

The outcomes for one key, both orders:

| First | Second | Outcome |
|---|---|---|
| `TransactWriteItems` holds the lease | `PutItem`, `UpdateItem`, `DeleteItem`, `BatchWriteItem` on it | the plain write answers `TransactionConflictException`; the transaction commits |
| `TransactWriteItems` has marked its leases `committing` and sent `COMMIT WORK`, and `commit_by` has not passed (the commit may still be in flight, or its outcome is unknown) | a plain write on it | the plain write waits on the lease; if `commit_by` passes within its 10 s it takes the lease over as below, otherwise it answers `TransactionConflictException` |
| `TransactWriteItems` is committed but not yet visible to KV readers (lease `committed`), or its `committing` lease is past `commit_by` | a plain write on it | the plain write takes the lease over by CAS, waits up to 2 s for the item to settle, runs as a transaction ordered after the committed one, and succeeds; if the item does not settle it puts the lease back and answers 503 with nothing written |
| `TransactWriteItems` committed, its unstaging still pending (after a node failure), lease `committed` (24 h) | a plain write on it | the plain write takes the marker over, waits up to 2 s for the item to settle, and if it does not settle puts the marker back and answers 503 with nothing written; it never writes by KV while the marker is there, so while the unstaging is stuck every writer of the item is refused for as long as the marker lives, up to 24 h (the cost of the change); after the marker's 24 h expiry a plain write is a KV write that the cleanup can overwrite (**OPEN**, Gap A (d), engineering item 15) |
| `TransactWriteItems` committed cleanly with a `ConditionCheck` on the item, or an action that left its image unchanged (lease `committed`) | a plain write on it | the plain write takes the marker over (a CAS and a settle read), runs as a query-service transaction, and its own visible commit ends the marker; on three nodes at `durability = majority` the first such write took a median of 12.2 ms on the quiet three-node run (11.9 ms in an earlier run, 13.0 and 13.7 ms on a loaded host) on a table without a stream, against 5.0 to 5.1 ms with no marker |
| a stream-table write or an escalated write has marked its own lease `committing` (its commit may be in flight), `commit_by` not passed | a second plain write on the item | the second waits on the lease and, if it is still held after 10 s, answers 503, because no client transaction holds the item; at or after `commit_by` it takes the lease over as above |
| `TransactWriteItems` has marked its leases `committing`, before `commit_by` | a second `TransactWriteItems` on the item | the second waits up to 2 s and then answers `TransactionCanceledException` with `TransactionConflict` on that item only |
| `TransactWriteItems` is committed but not yet visible to KV readers (lease `committed`), or past `commit_by` | a second `TransactWriteItems` on the item | the second takes the lease over by CAS, waits up to 2 s for the item to settle, and stages against the committed image; if the item does not settle it puts the lease back as it was and cancels with `TransactionCanceledException` and `TransactionConflict` on that item (`engine.rs` at `bf67ee2`, `acquire_txn_leases`: `restore_taken_lease`, then `LeaseFail::Blocked`) |
| `PutItem` holds the lease | `TransactWriteItems` on the item | the transaction retries its lease for up to 2 s (the plain write holds it for milliseconds), then stages against the new image |
| `PutItem` commits | `TransactWriteItems` on the item | the transaction reads the new image, evaluates its conditions against it, commits |
| `TransactWriteItems` holds the lease | a second `TransactWriteItems` on it | the second does not wait: it releases the leases it holds and answers `TransactionCanceledException` with `TransactionConflict` on that item and `None` on the others (unless both carry the same `ClientRequestToken`, when the second waits for the first) |
| `TransactWriteItems` creates a key that does not exist | a `PutItem` of that key | the key's lease was taken before the insert was staged, so the `PutItem` answers `TransactionConflictException`; the staged insert's invisibility to plain actors never matters because no ExtendDB writer writes without the lease, the background writers included (the GSI backfill and the reindex reconciler rewrite under the item's lease, see "Global and Local Secondary Indexes"), with one exception: the copy of a restore (`copy_items`, a plain KV upsert by table id) takes no item lease, and neither does the copy of a backup into its snapshot. It needs none, because the target of a restore is created `CREATING` and is hidden from the data plane until the copy has finished (see "Backup and restore"), so no client write, transaction or background rewrite can reach it meanwhile (`engine.rs` at `bf67ee2`, `restore_table_from_backup`, `copy_items`, `data_plane_visible`); that the target's `CREATING` state is checked on every data-plane path was not tested beyond the unit test of `data_plane_visible`. The other exceptions are a write from the Couchbase side, through SQL++, Eventing, Mobile or XDCR, which takes no lease and, made while a transaction is in progress, can interfere with the transaction's updates or be overwritten by them (Couchbase's transactions documentation, above), a plain write stalled past its lease, which is the bound described above, and a plain write after a marker has been lost (a process death between a takeover and the taker's own `committing` mark, a restore that fails twice, the 24 h expiry, a mixed fleet; see "The takeover rule"; **OPEN**, Gap A (d)) |

**Corrections in revision 7.** Two statements of revisions 5 and 6 were
wrong, and the text above and "Bucket layout" replace them. Three more defects
were in the code behind revision 6 and are fixed in the revision-7 code. Revision 6 also named Couchbase 8.0.4 for the single-node probes; the stack that ran them is 8.0.0 (build 3777), and every version in this RFC is now 8.0.0.

1. *The takeover rule.* Revisions 5 and 6 said that any writer that meets a
   `committing` lease takes it over at once. In the reference code that rule
   let a second `TransactWriteItems` take over the leases of a first one whose
   `COMMIT WORK` had not yet reached its commit point. On a three-node cluster
   (data, index and query on each node, bucket with one replica, `durability
   = majority`, Couchbase Server 8.0.0) the upstream test
   `tests/test_transact_absent_item_isolation.py` failed 4 of its 5 tests on
   every one of 5 runs, and a two-transaction driver saw 34 to 40 of 40 rounds
   in which both transactions committed (write skew between a `ConditionCheck`
   of an absent item and a `Put`); on a single node it saw 0. The likely
   cause, which the change addresses, is that takeover rule: a read by the
   second transaction could still see the state before the first one's
   commit. We found no defect in Couchbase; the defect was the backend's
   lease rule. With the rule above (`bf67ee2` `[ref-repo]`) the same
   three-node configuration gave 0 rounds in which both committed (240 rounds
   of the plain-table driver and 240 of the stream-table one), and the
   upstream test passed 10 of 10 runs. The fix is time-based: it rests on the
   assumptions A1 and A2 above, and no run has held a `COMMIT WORK` past its
   `commit_by`, so that case is not tested. The revision-7 code also makes a
   lease conflict's cancellation reasons name only the contended item; in the
   code behind revision 6 a lease conflict marked every action, and one path
   could return a single reason whatever the number of actions.
2. *`destroy`.* Revisions 5 and 6 said that `destroy` drops only what the
   catalog records. That described the intended behaviour, not the reference
   code then (`f4f293d` `[ref-repo]`). That code refused only when a
   `catalog` scope was present with no version document and was not
   half-built (a `catalog` scope with an empty `settings` collection counted
   as half-built and was dropped). Otherwise it dropped every per-account
   scope the catalog recorded, whole, whatever it held, and then dropped the
   `data` scope whole, whatever it held, foreign collections included, on
   every `destroy`: with a correctly initialised catalog, with a half-built
   one, and with no `catalog` scope at all. "Bucket layout" now states what `destroy` does in the
   revision-7 code, including that it still drops the `catalog` scope whole;
   the code was run on throwaway buckets (see "Runs behind revision 7").
3. *Also defective in the code behind revision 6, fixed in `bf67ee2`
   `[ref-repo]`.* (a) A restore target was written `ACTIVE` before its copy
   started, and the restore's later patches and its cleanup found the table
   by name; the target is now born `CREATING` and acted on by table id (see
   "Backup and restore"). (b) The stream reader could stall forever: after
   more than 64 consecutive aged sequence numbers with no record and no skip
   marker, every poll re-probed the same numbers and returned nothing, so
   revision 6's "resolves them over several polls" was not true of that code
   (see "DynamoDB Streams"). (c) The descending twins were created for any
   `idx_*` index in the bucket, other applications' included, at every server
   start; they are now made only for the backend's own indexes.

The reference implementation is pre-release and private. Revision 5's PR
description put the commit-point hold under engineering item 13; revision 6
already corrected that, and the hold is reported under row 5.2, "DynamoDB
Streams" and item 1.

**Corrections in revision 8.** Revision 8 answers the round-6 review. It
corrects statements of fact, and it describes code: the branch `fix/round6` of
the reference repository, on top of `bf67ee2`, tip `b66f6c7` `[ref-repo]`,
pushed to the private repository. Below, "the revision-8
code" is that branch and "the code behind revision 7" is `bf67ee2`. The branch
answers the three round-6 comments on the lease rules:

- **(A) A `committed` lease no longer lapses after 30 s, and no writer clears
  a marker and then writes by KV.** The expiry of a `committed` lease is 24 h,
  the same as a `committing` lease's; the marker ends when the next writer's own
  commit is visible, and 24 h is only the backstop for a stranded document. A
  `committed` or `committing` lease whose `exp` has passed but that is still in
  the bucket is taken over like a live one, not deleted. Every writer that takes
  a marker over writes through a query-service transaction: a plain write, a
  stream-table write, the GSI backfill and the reindex reconciler (through
  `replace_at_cas`), and a `TransactWriteItems`. A taker whose own transaction
  committed nothing (a failed condition, a rollback, a cancellation, an absence
  check, a request dropped by its client) puts the marker back, with its
  original `exp` and the native expiry it had left; the code behind revision 7
  put a marker back only after a failed settle and deleted it in these cases. A `TransactGetItems` reads a key under a `committed`
  lease transactionally at once and no longer waits 2 s for it.
- **(B) A `ConditionCheck` item keeps a `committed` lease after a clean
  commit, and so does an item whose image a commit leaves unchanged.** In a
  `TransactWriteItems` the lease of a `ConditionCheck` item that has no mutation
  on the same key, and of an item whose put, update or delete leaves its image
  unchanged (a put of an identical image, an update to the value the item has,
  a delete of an absent item), is rewritten `committed` instead of deleted,
  because no body comparison can show such an item unstaged. A
  `TransactWriteItems` reads the current image of every mutation action by KV
  before each attempt to find them. An absence check stages nothing and its lease
  is deleted. A single-item write (an escalated plain write, or any single-item
  write on a stream-enabled table) follows a narrower rule, added by `e2fa27f`:
  if its staged image equals the image pinned before the write, its lease stays
  `committed` after a clean commit. For numbers the comparison (`images_match`)
  is by value: doubles within a relative 1e-12 are equal. This is a narrow
  safety rule that errs toward keeping the marker (the next writer escalates,
  about 7 ms once); it does not fix a common case. A put of N `"2.0"` over
  `"2"` is not such a case: the server normalises the number to `"2"`, the write
  is a no-op, commits nothing and leaves no lease. No pair of items reachable
  through the API was found that differs as an `Item` and yet stores a
  bit-identical document. A write with no stream transition, and a delete of an
  absent item, commit nothing and put a taken marker back. Gap A (e), a
  `ConditionCheck` item's lease deleted after a clean commit with no check, is
  closed by the `TransactWriteItems` rule.
- **(C) The lease records whether a client transaction holds it.** A
  `txn` field is true for `TransactWriteItems` and `TransactGetItems` and false
  for a plain write, a stream-table write and an escalated write, and survives
  the rewrite to `committing` and `committed`. A plain write whose 10 s wait
  ends behind a `committing` lease answers `TransactionConflictException` only
  if a client transaction holds it, and 503 otherwise. A lease without the field
  is read as a transaction's, which is the old behaviour. The divergence of the
  code behind revision 7 (a second `PutItem` behind a stream-table or escalated
  write's lease answering `TransactionConflictException`) is gone in the
  revision-8 code.

The text of revision 8 also changed in these ways: (1) the design is said to
depend on two Couchbase behaviours that are not from Couchbase's documentation,
A1 and `COMMIT WORK` answering only after the unstaging, in place of "nothing
depends on how Couchbase stages a mutation"; (2) A2 is stated as the clock of the
server that writes and compares `commit_by`, with NTP; (3) a stuck unstaging is
described for both markers, which now last 24 h, with its cost; (4) the renewal
of leases stops on a panic too, as read from the code; (5) a failed settle by a
second `TransactWriteItems` is in the outcomes table; (6) whether a restore's
copy takes the item lease is stated (it does not, the target being hidden while
`CREATING`); (7) the lease-cost counter ratios are withdrawn (their counters are
not recorded); (8) engineering item 12 is listed as OPEN in the status line, the
acceptance intro and row 6.3; (9) the data scope list names
`extenddb_migrations` and says what creates `reindex_queue` and `txn_leases` in
the reference code and in-tree; (10) an iterator below the trimmed horizon
passes a number still unresolved at 24 h; (11) `3988255` is not pushed and has
the same backend, tests, demo and scripts as `bf67ee2`; (12) rows 4.1, 4.3 and
4.4: the RFC-0003 4.1 sentence is quoted, a third case
(`TransactionConflictException` after an unknown commit) and the escalated
plain write's lease are stated, the stream-table and escalated `PutItem` answer
is now 503 (C), and row 4.4 is OPEN in part for Gap A (b) and (d); (13) the suite
revision is named in the transaction test rows, with the counts of `main` (6
tests in the absent-item file and 95 in `tests/test_transact*.py`, against 5 and
63 at the pin), which have not been run; (14) `session_data_conformance` and the
`AuthorizationStore` signature of #1523 are in the checks and port lists; (15)
the word "undefined" is dropped from the account of Couchbase's documentation;
(16) the commit-point gate is reached by a later run that kills the
coordinating query engine, and the reader's transactional read resolves the
staged records in it (see "DynamoDB Streams"); (17) a new read invitation to the
reference repository was sent on 2026-12-01 (see the front matter).

What is **not** closed. The order of a takeover's transaction after a committed
one rests on Couchbase's own conflict check and is untested (Gap A (b)); Gap B
(the retry path's three token reads) is unchanged; no run has held a
`COMMIT WORK` past its `commit_by` (A1); the freeze runs of the commit-point
hold still failed the gate, and the run that reached it is one harness on one
three-node cluster; and the limits below.

**Limits of the round-6 code changes.**

- **A process death in a short window.** A taker's protection of a marker starts when it marks its own lease `committing`. Between taking a `committed` marker over and that marking, the taker's lease has only its short expiry (the transaction lease expiry for a `TransactWriteItems`, the single-write expiry for a plain write), and a request dropped while the runtime is shutting down, or a panic of the detached section, is not restored either. If the server process dies in that window, the lease expires, the next writer clears it as an ordinary expired plain lease and writes by KV, and the original document may still be staged. The window is the duration of one write and needs a process death. It is **not fixed**; the way to close it is to write the takeover lease with the 24 h expiry and the original marker in it.
- **A restore retries once.** If the taker's own lease is still short-lived and two consecutive KV writes of the restore fail, the marker is lost when that lease expires; the failure is logged at warn.
- **A mixed fleet.** A binary without these changes that takes a new marker over deletes it afterwards, and it reads the new `txn` field as absent. During a rolling upgrade the new guarantee holds only once every server runs the new code. A lease document without the field is read as held by a client transaction, which is the old behaviour. An older binary still expires a `committed` marker at the document's `exp`, which is now 24 h.
- **A stuck unstaging blocks the item for up to 24 h.** Under a `committed` or `committing` marker whose unstaging never completes, every taker's settle fails and it puts the marker back: a plain write answers 503, a `TransactWriteItems` cancels with `TransactionConflict`, a background rewrite skips the item and an index backfill leaves the index `CREATING`. The code behind revision 7 refused them for 30 s after a `committed` marker. No run has produced a stuck unstaging, so the duration is a bound, not a measurement.
- **Costs that are not bounded.** Each `TransactWriteItems` attempt reads the current image of every mutation action by KV, in one parallel round (up to 100 reads for 100 actions), to find the actions whose image does not change. An item that many transactions check but few write pays a takeover and a settle (a KV read and a query-transaction read) in each of them until a plain write ends the marker, and each `TransactGetItems` on such a key pays two transactional passes. Leases stay `committed` for 24 h after the last commit that left them (a clean `ConditionCheck` or identical-image commit writes a fresh 24 h) and each is a small document (about 150 bytes) with a native expiry; no janitor removes them earlier. On the three-node harness (`durability = majority`) the first plain `PutItem` after a `ConditionCheck` transaction took a median of 12.2 ms on the quiet run (11.9 ms in an earlier run, 13.0 and 13.7 ms on a loaded host) on a table without a stream, against 5.0 to 5.1 ms before (14.9 to 15.2 ms against 14 on a table with one); transactions themselves were within 1 ms of the earlier medians. There is no metric for the takeovers yet.
- **The order of a takeover's transaction is untested.** Every taker now relies on Couchbase's write-write conflict check to order its query transaction after a committed one whose unstaging may be pending. No test holds a document staged, so no run exercises it.
- **What was not run end to end.** A transaction that takes a marker over and commits a changed body; the restore after an absence check; the restore after a failed settle; the drop guard's branch for a visible commit; and the reindex reconciler over a marker (it shares the lease-taking path and `replace_at_cas` with the backfill, which was run). The three-node fault-hook run covered the new cases but not the whole file.

**TransactGetItems.** SQL++ transactions run at read committed with a monotonic
atomic view, which does not by itself make a multi-item read serializable. The
backend does not read inside a query transaction, except for a key whose lease
is `committing` (see below). It takes a `transact_get`
lease on every key it reads, present or absent, in sorted order, then reads each
key by KV and releases the leases. An absent key is protected by its lease alone:
no plain write creates it while the lease is held, and a `TransactWriteItems`
that would create it must take the same lease first, so the read returns it
absent and every other value as of one instant, which is the snapshot RFC-0003
3.5 asks for. This closed the torn-read defect QE found (14 of 150 torn pairs
to 0) `[ref-repo]`. No document is rewritten, so the read changes no CAS and
writes no stream record. A plain writer that meets the read's lease retries
until its 10 s deadline and answers 503 at its end (DynamoDB fails the read
instead; the difference is that the plain write here waits milliseconds rather
than failing, and goes in the differences document). The read has one deadline
of 5 s, taken before its first lease, for acquiring the leases and for the
agreement passes together, plus an allowance of 3 s for one pass already running
(an estimate, not measured), so the read ends within 8 s of its first lease, 2 s
inside the 10 s lease. Since revision 7 the read also renews its leases while
its passes run, bounds each pass at the 3 s allowance (a pass that overruns
cancels the read with `TransactionConflict`, never a torn result), and after
its last pass checks that every lease is still its own and live, cancelling
the read if one is not (`bf67ee2` `[ref-repo]`; revision 6 said the
leases were not renewed). Within the deadline it waits
on a `transact_write` lease or on another `transact_get` lease, and then answers
`TransactionCanceledException` with `TransactionConflict` on the contended
item, as DynamoDB cancels a read that meets an ongoing transaction. A key
whose lease is `committing` is
waited on for the deadline minus the 3 s allowance, that is 2 s from the start
(the committing cut); a key under a `committed` lease is read transactionally at
once (revision-8 code; revision 7 waited 2 s for both). Either is then read inside a throwaway query transaction,
which sees the latest committed version (the version before a commit that has
not yet reached its commit point); the whole set is read again until two passes
agree, all inside the same 5 s deadline. The deadline is checked before each
pass, and once it has passed the read is cancelled the same way. Every return
path of the section that holds the leases deletes them, and the section runs
detached, so a client that drops the request still releases them; a panic inside
the detached section skips the release and the leases lapse at their 10 s expiry.
The read renews its leases while its passes run, and that renewal stops on every
exit path of the section, a panic included: the renewal task ends when its stop
signal is sent or its sender is dropped, and a panic drops the sender as it
unwinds, so the lease lapses at most 10 s after the last renewal, which can be
one that was in flight when the panic happened (`engine.rs` at `bf67ee2`,
`keep_txn_leases` and its use in the `TransactGetItems` section; read from the
code, not unit-tested)
(`3ffb3df` `[ref-repo]`, and the committing cut in the round-5 branch
`[ref-repo]`). A compile-time check and unit tests cover the arithmetic of the
deadline and of the cut. The release on cancel and the panic path are not
unit-tested, and the committing path has a fault-hooks test (an ambiguous `COMMIT
WORK` without a token, then a `TransactGetItems` that must return the committed
value): it passed on a `fault-hooks` build on the single-node demo stack in
2.03 s (the whole test, against a 4 s bound), and with the cut reverted to the
deadline it failed in both runs after about 5.3 s with `TransactionConflict`,
the old behaviour `[ref-repo]`. A `fault-hooks` test that holds the read
between two of its key reads while a writer commits (the torn-pair case)
passed on the revision-7 fix branch `[ref-repo]`. On a very slow cluster a pass over
100 keys can outlast the 3 s allowance; the read is then cancelled rather than
answered, and how often that happens is not measured. A `ConditionCheck`
item in `TransactWriteItems` is leased like every other target, so a plain write
to it between the check and the commit meets the lease and is refused.

**Limits.** A `TransactWriteItems` of 100 actions and 4 MB runs as one SQL++
transaction, and two query-service settings bound it: `txtimeout` (the
backend's `txn_timeout`) and the node's `memory-quota`, which bounds a
transaction's delta table and defaults to 0, no quota. A transaction that runs
past `txtimeout` before its commit point is rolled back by the query service
and answers 503 `ServiceUnavailable` with nothing written. One whose `COMMIT
WORK` was sent and whose outcome is unknown (no answer reached the backend, the
node went away, error 17004, or an error the backend does not recognise) is
never run again. The rule, from the code: an error 17010 at `COMMIT WORK` with
no `raise` is Expired, which is retryable, and the stream writes a skip marker
only when the answer says nothing committed; `raise` is checked before the code
(`classify_txn_errors` in conn.rs, and its unit tests); 17004 and unrecognised
`COMMIT WORK` errors are Ambiguous `[ref-repo]`. After an unknown outcome the
backend reads the request's idempotency token, which is written inside the same
transaction, with `txn_peek`, a read by key inside a throwaway query transaction
(`3231463` `[ref-repo]`): a token with the request's fingerprint means the
transaction committed; anything else (no token, another fingerprint, or a failed
read) answers 500 with the leases kept, because a token that is absent now may
belong to a commit still in progress. This replaces a KV read, which can miss
the token of a transaction that did commit when Couchbase has not unstaged it
yet (Gap B, engineering item 15). The decision is unit-tested; a committed token
that is still staged, and a failed `txn_peek`, are not tested end to end,
because the test hook cannot make a committed token invisible to a KV read.
Three token reads on the retry path are still outside a transaction (Gap B,
**OPEN**): the pre-check before the writes and the `Exists` arm read the token
with a SQL++ `USE KEYS` fetch, and the wait on a foreign lease under the same
token polls it with a KV get every 50 ms. A miss on any of them, for a token
that did commit and is not yet unstaged, sends the request on to stage again;
its in-transaction token create then meets `Exists`, which retries until its
1.5 s deadline and answers a retryable `TransactionCanceledException` with
`TransactionConflict` instead of a replay. That is from the code, not a run. The
writes are not applied twice, provided a query transaction's insert sees a
committed, not yet unstaged, token as existing, which is not tested. If the
token is there with the request's fingerprint, the backend waits for every
staged document to be visible to KV reads and then deletes the leases, or
rewrites them `committed` when that wait fails or the request has a
`ConditionCheck` (whose identical restaged image no comparison can show
unstaged; Gap A, see "Plain writes and transactions on one document"), and
answers success; otherwise it answers 500
`InternalServerError` ("commit outcome unknown, not retried") with the query
service's error in the server log and leaves the leases `committing`, so the
next writer orders itself after the transaction if it did commit. A client
retry with the same `ClientRequestToken` then replays the committed result or
runs the request if it did not commit, so the outcome is resolved by the retry.

A `TransactWriteItems` with no `ClientRequestToken` has no token document to
read. If its `COMMIT WORK` outcome is unknown, the backend does not guess: it
answers 500 `InternalServerError` ("commit outcome unknown, not retried") and
leaves the request's leases `committing`, so no plain write runs ahead of a
commit that may have happened, and it never runs the writes again itself. A
client that retries the same request without a token runs it a second time, and
applies it again if the first commit succeeded; boto3 fills a token in by
default (checked on botocore 1.43.86), so this path is for a caller that
bypasses it. This no-token behaviour is tested on a `fault-hooks` build of the reference
repository's backend on a single-node demo stack [ref-repo]: an injected ambiguous
`COMMIT WORK` with no token answered 500 and was not retried, and the same
fault with a token resolved to success with the counter at 1.

The operational requirement is `memory-quota` at 0 (the default, no quota). On
the one-node demo stack, at that default and at `EXTENDDB_DURABILITY=none`
(which a one-node bucket needs), a 100-action request of about 4 MB on a
stream-enabled table with `NEW_AND_OLD_IMAGES` committed in 0.67 s
`[ref-repo]`. A node configured below what a request needs makes the query
service raise "Transaction memory (N) exceeded quota (M)" (code 17016): at a
statement the backend answers 503 with that error logged and nothing written,
as observed with a 1 MB quota `[ref-repo]`; at `COMMIT WORK` it is an unknown
outcome, as above (unit-tested only). No partial commit was observed at a statement.

`ClientRequestToken` idempotency is a document in `data.idempotency` with a
600 s retention; a replay with a matching fingerprint returns the original
result, a mismatch is rejected (see RFC-0003 row 3.3 for the atomicity with the
writes).

Validated `[ref-repo]`: conformance 912 + the 31-test transaction suite + the 15-test
concurrency suite single-node; on a 3-query-node cluster, transactions survive a
query node being failed over mid-flight (`scripts/query-txn-multinode-test.sh` `[ref-repo]`);
`tests/test_transaction_rollback.py` `[ref-repo]` covers single-key contention, cross-table
all-or-nothing, canceled-stream no-orphan, and a backend crash mid-transaction.

### DynamoDB Streams

Streams are explicit records in `data.stream_records`, not Couchbase's DCP or
Eventing, so sequence numbers, shard assignment, and retention follow the
DynamoDB contract exactly. In-tree a table's streams are a lineage
(`extenddb_storage::stream_lineage`): disabling a stream closes it and gives
every shard an `EndingSequenceNumber`, enabling again creates a new stream with
a new label, and a shard id is
`shardId-{table_id}-{label_millis:013}{view_type:1}{index:02}`. Each stream has
`SHARDS_PER_STREAM` (four) shards, a record's shard is chosen by the hash of its
item's encoded partition key, and each shard has its own counter document in
`data.stream_seq`. The out-of-tree backend's one shard per table is replaced by
this scheme as part of the alignment work, which also closes the two
`test_stream_table_reuse` cases it fails today, and `UpdateTable` stream enable
and disable are supported. Records carry `INSERT` / `MODIFY` / `REMOVE` with
before and after images as the stream view type requires; a write that does not
change the item emits no record, which is what DynamoDB does (measured by the
reviewer on 2026-11-20; `main` differs, #1229).

**Ordering and visibility.** A record's sequence number is taken from its
shard's counter with an atomic KV increment *before* the write's transaction
commits, so under concurrent writers N+1 can commit before N, and a number
whose transaction did not commit never holds a record. The writer sends
`BEGIN WORK` first and takes the number after it returns, because the
transaction's `txtimeout` clock starts when `BEGIN WORK` succeeds (and `BEGIN`
may retry on another node); the number is also taken after the write's
pre-read, and the step from taking it to its commit or skip marker runs as
its own task, so a client that goes away mid-write cannot leave a number
unresolved. A **skip marker** (a `skip: true` document at the record's own
key, inserted fail-if-exists) is written for a number only when the answer says
nothing committed: the statements or the pre-commit check failed and the writer
rolled back (it does not look at the answer to `ROLLBACK WORK`), or `COMMIT
WORK` answered that the transaction lost a race, expired before its commit
point, or was rolled back. A commit with an unknown outcome writes no marker,
so a marker can never hide a committed record: a `commit_ambiguous` answer, a
transaction the query node no longer holds, a request sent without a readable
answer, a resource-limit error at `COMMIT WORK`, and any answer the backend
does not recognise. Such a number is resolved by the reader. `GetRecords` is a
`request_plus` SQL++ read of `idx_stream_shard_seq`; it walks the shard in
sequence order and **stops at the first missing number** unless that number is
resolved: by a skip marker, or, once the writer's timestamp on the row after it
is older than `txn_timeout` plus a 15 s margin (the HTTP slack of a `COMMIT`
still in flight; the writers' clocks must agree to within what is left of it),
by **reading the number's record by key inside a query-service transaction**
(`SELECT ... USE KEYS`, a read by key and not an index scan), which sees the
committed version as soon as the transaction record says committed, whatever
the state of unstaging or of a node that has not been failed over. If that
read finds the record, it is delivered; if it finds nothing, the number is
skipped; if the read fails, the stop stays. A call makes at most 64 such reads
and records how far the numbers it probed were empty, so the next call
continues after them; a shard with more open gaps resolves them over several
polls. The code behind revision 6 did not record that, so after more than 64
consecutive empty aged numbers every poll re-probed the same ones and the
reader stalled (see "Corrections in revision 7"); `tests/test_stream_trim.py`
`[ref-repo]` covers the fix. One consequence is a difference from DynamoDB:
an iterator below the trimmed horizon (records and skip markers older than
the 24-hour retention are deleted) moves forward silently over the trimmed
numbers, where DynamoDB answers `TrimmedDataAccessException`; it belongs in
the differences document. Couchbase gives
no bound on cleanup after a node failure, so no age below the 24-hour
retention resolves a number. At the horizon that changes: an iterator below
the trimmed horizon moves forward over the trimmed numbers, as above, so a
number that is still unresolved at 24 h is passed; what such an iterator does
with a record that commits after that is not tested.
Below the horizon the iterator only ever moves over the contiguous resolved prefix, so a record
that commits late is still delivered, exactly once, and `LATEST` and
`AT_TIMESTAMP` iterators start no later than the first unresolved number of
the shard (`AT_TIMESTAMP` is a DynamoDB Streams iterator type that `main`
supports from #468, `6aef346f`, and the pinned engine does not have; for it
this is the in-tree design, engineering item 2). Implemented in
`resolve_aged_gaps` and `txn_peek` (at most 64 probes per `GetRecords` call),
with `contiguous_prefix` as the fast path for a gapless prefix. The test is the
three-node harness's commit-point hold `[ref-repo]`: the harness watches the
backend log for the `COMMIT WORK` of a 20-document filler transaction, freezes
the query engine that received it (`SIGSTOP`) half a second later, meant to land
between the commit point and the end of the unstaging (not shown: on one node
the commit was visible 1 to 4 ms after `COMMIT WORK` returned), and holds it
60 s, longer than the gap grace, under three transaction writers, two plain writers
and a stream reader on one table. Its gate fails a run unless the backend logged
at least one stream record resolved by a transactional read after the freeze
began, which is a number that the walk's `request_plus` read did not return and
a transactional read by key did, and the reader, against the final shard
content, never passed a number whose record appeared later
(`scripts/query-txn-multinode-test.sh` step 7,
`scripts/txn-commitpoint-test.py`). The log line (the `stream gap ... resolved
by a transactional read` line in `resolve_aged_gaps` `[ref-repo]`) fires on any
transactional-read hit, carries no transaction id (a stream record has none) and
does not check that the KV read missed, so even a nonzero count would not show
that the record was still staged at the instant of the read.

Result. The hold was run twice on the round-4 branch (a worktree at `60192cd`,
three query nodes; that the image was built from that commit is inferred from
timestamps, not proven) `[ref-repo]`. The safety invariants passed both times:
the driver's 10 invariants held (no lost or overwritten plain write, every
acknowledged transaction applied, the live reader monotonic and never past a
later record), and the 31 transaction conformance tests, 10 concurrency rounds,
the cross-collection rollback and a failover (6 of 6 committed) passed. Run 1:
transactions ok 1421, cancelled 114, unknown 0, timeout 0; filler ok 6, unknown
1; plain writes ok 200, conflicts 2987, 503 0; stream records live 2965,
final 3164. Run 2: transactions ok 1271, cancelled 120, unknown 0; filler ok 8,
unknown 0; plain ok 315, conflicts 2542, 503 0; stream live 2877, final 3019.
**The gate failed both times**, in all six attempts: 0 stream records were
resolved by a transactional read after the freeze (the `txn_peek` count is 0,
and neither run's backend log holds that line at all), although each freeze
landed on the node named in the `ops=41` commit line about 0.5 s after the send.
The run therefore shows the safety invariants under a freeze; it does not show
that any record was committed and unstaged during the hold, or that the gap
reader's transactional path ran. As the reviewer pointed out, by the three-node
probe of item 15 unstaging takes 18 ms at the median and another node completes
an interrupted unstaging in about 1 s, while the reader's first transactional
read comes at `txtimeout` plus 15 s; so a freeze of one query engine at about
0.5 s lands after the unstaging and cannot keep a record staged until the reader
probes, which is the 0 resolutions of both runs. This is **OPEN** and is not a
pass.

The reviewer asked for a gate on a state seen after the freeze begins: a KV get
misses a filler record that a transactional read by key returns. The freeze
runs did not reach that state, and neither did the single-node probes: two of
them found no staged state observable from outside a
transaction `[ref-repo]` (see engineering item 15). A probe on the
three-node harness (Couchbase 8.0.0, `durability = majority`) saw a
partial state, but only during unstaging, before the writer's call returned
(see engineering item 15); it did not take a transactional read at that
instant, so it does not meet the gate either. The record counts
quoted in revision 4 could not be traced to a run and are withdrawn.

**The gate, reached by killing the coordinating query engine.** A later harness
followed the reviewer's recipe: query cleanup switched off, and the query engine
that coordinates a transaction killed with `SIGKILL` just after its unstaging
begins. Setup: three Couchbase Server 8.0.0 nodes (data, index and
query on each, bucket with one replica), `durability = majority`, `txtimeout`
1 s (so the gap grace is 1 s + 15 s = 16 s), the backend of `823f7e8` (revision-8 code before `e2fa27f`) without the
fault-hook feature, and a stream-enabled table (`NEW_AND_OLD_IMAGES`). Cleanup was
switched off with the cluster settings `queryCleanupLostAttempts` and
`queryCleanupClientAttempts` set to false, which were read back on all three
nodes, and set back to true afterwards (read back too). Each trial was one
`TransactWriteItems` of 10 puts (21 operations). A KV poller saw the first new
item document (unstaging has begun, so the commit point is past) and sent a
kill after a random delay of 0 to 10 ms (0 to 15 ms in the first 20 trials, 0
to 6 ms in the control). The killed engine was the coordinating one in 200 of
200 trials (predicted from the backend's `query-txn commit` log line, checked
afterwards). For the next 60 s the harness probed with a KV sweep, a
transactional read (`BEGIN WORK`, `SELECT ... USE KEYS`, `ROLLBACK`) on a live
node and a second KV sweep; the gate is a stream record that both KV sweeps miss
and the transactional read returns. A stream reader polled `GetRecords` from
`TRIM_HORIZON` every 0.5 s.

Results. With cleanup off, 200 trials: **the gate was reached in 24**. In 23 of
the 24 the record stayed staged for the whole 60 s hold; a census at the end of
the cleanup-off phase found those 23 still staged (a KV get missed them and a
transactional read returned them) up to 43 minutes after the kill, and they
began to unstage about 618 s after cleanup was switched on. One trial unstaged
itself 22.3 s after the kill; the cause was not found. In the other 176 trials
the kill landed after the unstaging. All 200 writers were answered with success.
The gate was reached only when the kill came within 10 ms of the first visible
document (a kill 2 to 4 ms after it: 10 of 29 trials; 4 to 6 ms: 8 of 45; 6 to 8
ms: 3 of 35; 8 to 10 ms: 3 of 33; 10 ms or later: 0 of 58). Control with cleanup
on: 20 of 120 trials reached the gate (a second driver, started by mistake,
briefly switched cleanup off during part of this phase; the run's own report
excluded three trials for that, giving 19 of 117, but the result files do not
mark which trials those were, so the figure stated is the one the files
support); with cleanup on the
record stayed staged for 126, 238, 241, 262, 365 and 495 s in the six trials
tracked per key, so cleanup does not close the window either.

The reader: the backend log of the whole run holds 102 `stream gap` lines, 101
of them `committed record resolved by a transactional read` and one
`transactional read failed` (Couchbase error 17017, `queue is closed`) that the
reader retried and that resolved 0.5 s later. In each of the 24 trials with
cleanup off the log shows resolved lines for the staged numbers; the first
resolution came 16.0 to 16.4 s after the kill, which is `txtimeout` plus 15 s,
and the reader then delivered all 10 records of the trial while a KV get still
missed the staged ones. The 1 s young-gap rule never fired wrongly: no number
was skipped without a transactional hit. In these runs the gate is reached and
the reader resolves the staged records by a transactional read.

Limits of that run, all of them in the harness: only the coordinating engine of
one three-node cluster was killed (not more than one node, and not a node other
than the coordinator); `txtimeout` was 1 s, and transactions of 100 or 20 items
do not complete on a stream table inside it (they answered 503 after 4 to 78
s), so every trial used 10 puts; a single `PutItem` on a stream table unstaged
its record about 0.5 ms after its item, faster than the trigger could kill (60
trials, no gate; two of them answered the client an error 500 although the write
had committed and both documents were visible, which was not investigated);
7 write errors were seen only in that `PutItem` variant (2) and in smoke runs
(5), none in the 200 trials of 10 puts; the trials of the second driver
started by mistake were discarded; and the numbers come from a run of the author's working copy of the harness, not from a rerun of the copy now committed as `scripts/commit-point-gate/` (added in `1c44cc6`, renamed in `b66f6c7` `[ref-repo]`), which was only syntax-checked after its paths were made configurable and whose README lists manual setup steps (the Python container, the killer containers and feeding the backend log to it); the per-trial result files are not in the repository. The run does not show how long
Couchbase's cleanup takes after a real node failure.

**Single-item writes on a stream-enabled table** take the item's lease like a
write on any table (see "Plain writes and transactions on one document") and
then run as a query-service transaction, so the lease's expiry is `txtimeout`
plus the HTTP slack plus 5 s rather than the 30 s of a single KV write (an
upper bound: it is renewed while the transaction runs, to 10 s past each
renewal). Two that
meet on one key do not meet at the document: the second waits on the first's
lease, retrying within the 10 s bound, and writes after the first has released
it, so both succeed, which is what
`test_racing_puts_on_a_stream_table_all_succeed` expects, and at the end of the
bound the write answers 503. The first write marks its lease `committing`
before its `COMMIT WORK` and releases it only once the commit is visible to a
KV read (or rewrites it `committed`, or keeps it `committing` on an unknown
outcome), so a second write no longer starts between the first's `COMMIT
WORK` and the visibility of its commit; revision 6 listed that path under
Gap A. The paths that can still conflict at the document are a writer that
takes no lease (a write from the Couchbase side) and a holder stalled past
its lease (the bound described above). Between ExtendDB's own lease-holding
writers no other is known after a successful commit; after a post-commit
failure or a visibility wait that timed out, the next writer takes the
`committed` lease over (it lasts 24 h in the revision-8 code, 30 s in the code
behind revision 7) and orders itself after the committed
transaction through Couchbase's own conflict check, which is not tested. In the
code behind revision 7 a writer after those 30 s no longer ordered itself after
the transaction, and on a table without a stream, if the unstaging was still
pending then, its KV write could be overwritten by cleanup; the revision-8 code
closes that route except in the cases listed under Gap A (d) (Gap A (b) and
(d), engineering item 15, both **OPEN**). `TransactionConflictException` is
answered when the lease says `transact_write`, which is how a write tells a
transaction from another single-item write, and when a `committing` lease that a
client transaction holds is still before its `commit_by` at the end of the 10 s
bound (a commit whose outcome is unknown); a `committing` lease of a
stream-table or escalated write, which no client transaction holds, answers 503
at that point. The shard counter is a plain atomic
increment, so writers of different keys do not contend on it.

`GetRecords` paginates on `idx_stream_shard_seq`; a 24-hour retention is
enforced by `idx_stream_ts` plus a delete on every TTL sweep cycle (every
30 s).

### Time to Live

Native Couchbase document expiry is deliberately **not** used: it would delete
items without a stream `REMOVE` record and without the `Service` identity
DynamoDB attributes to expirations. Instead the TTL sweeper deletes expired items
through the normal delete path, with the DynamoDB five-year floor on expiry
timestamps (an epoch more than five years in the past is not an expiry).
Enabling TTL creates a per-table index on the attribute; the sweeper finds
expired items with `attribute_exists(#ttl) AND #ttl <= :now AND #ttl >= :floor`
over the top-level native number and deletes them in batches under that same
condition, so a concurrent update that pushes the expiry out is never lost. A
TTL attribute whose value is kept as an exact string in the sidecar (a number
too wide for a double) never matches that predicate and is never an expiry;
DynamoDB likewise ignores a TTL value that is not a valid epoch in seconds.

### Control plane, authentication, authorization

Table definitions, IAM principals, policies, sessions, tags, settings, metrics,
rate-limit windows, and backup metadata are documents in the `catalog` scope.
SigV4 authentication is fully supported. Policy evaluation (IBAC, RBAC, ABAC
with principal and resource tags, `LeadingKeys` fine-grained access, permission
boundaries, AssumeRole sessions) is upstream's; the backend persists the
primitives.

**Secrets.** The in-tree backend uses `main`'s code and nothing of its own: access-key
secrets are encrypted through `extenddb_storage::secret_cipher` on aws-lc-rs
(ADR-0026), under the server's `SecretKeys` built at startup through
`server_components::load_secret_keys`, either the catalog key or the active DEK
of a key ring stored as the `encryption_key_ring` settings row and sealed under
a KEK file, with rotation and switch-over through the shared `extenddb key`
commands and per-row AAD; passwords go through `extenddb_storage::password`.
The backend ships with `main`'s default key placement (the key in the catalog)
and supports `[auth.encryption] key_file` for a KEK outside the bucket, which
is the recommended production setting since a bucket backup must not contain
the key that decrypts its access keys. The out-of-tree `aes-gcm` dependency and
the `EXTENDDB_ENCRYPTION_KEY[_FILE]` / `_PREVIOUS` settings are dropped, and
`key_conformance` runs in the crate's live tests. The rest of this paragraph
describes the out-of-tree reference code (revision 7, `bf67ee2`
`[ref-repo]`), not the in-tree crate, which uses `main`'s per-row AAD. In
the reference code an access key's secret is encrypted with the key id, the
account and the principal as its AAD, so a secret copied to another key,
account or principal does not decrypt; a secret in the older form (bound to
the key id only, or stored in plain text) is accepted only when the operator
sets `EXTENDDB_ALLOW_LEGACY_ACCESS_KEY_SECRETS=1`, and is rewritten in the
bound form on first use; without it the request fails with a 500, not a
403. When counting failed logins fails, login rate limiting fails closed
(the login is treated as over the limit), except in two cases where it
counts only the failures the server holds in memory (those it could not
store): the attempts collection does not exist yet, or the operator has
opted into fail-open with `EXTENDDB_RATE_LIMIT_FAIL_OPEN=1`.

### Backup and restore

`main` owns backup in the engine; a backend provides `SnapshotEngine`,
`BackupCatalog` and `RestoreEngine`. Couchbase has no read that fixes an instant
across a table: query-service transactions are read committed and KV has no
cross-document snapshot. The backend therefore follows Cassandra:
`open_table_snapshot` returns `StorageError::Unsupported`, `CreateBackup` takes
the in-catalog logical backup (ADR-0019), which is consistent per item and not
at an instant, `RestoreTableFromBackup` recreates the table through the normal
`CreateTable` path (GSIs and LSIs included) and restores byte-identically, and
`docs/differences-from-dynamodb.md` gets the Couchbase entry in its backup row.
A write fence for the duration of a snapshot read was considered and rejected:
DynamoDB backups do not affect writes. The point-in-time recovery operations
are answered by the engine without storage, for every backend. Export is the
engine's paged `Scan` with no point in time, and import goes through the normal
write path; neither needs anything from the backend beyond `Scan` and
`PutItem`. Backup's adopt pass picks up `_xdb`-less documents edited from the
Couchbase side through a partial index rather than a sequential scan.

In the revision-7 code a restore target is written `CREATING` when it is
created, and is hidden from the data plane until the copy has finished: a
data-plane request to it answers `ResourceNotFoundException`, and
`DeleteTable` on it answers `ResourceInUseException`. The restore stamps the
target with its owner and a heartbeat every 30 s, and acts on it, including
its cleanup after a failure, by table id, not by name; a target whose
heartbeat has been silent for 900 s (a restore killed mid-copy) is deleted by
the janitor by table id. A backup copy is stamped the same way, flips to
`AVAILABLE` by CAS only from `CREATING`, re-checks the source table's id
after the copy, and `DeleteBackup` refuses a backup that is still `CREATING`.
In the code behind revision 6 a restore target was `ACTIVE` before its copy
started, and its later patches and its cleanup found it by name (see
"Corrections in revision 7"). Restore, backup and delete ran live on a single
node (see "Runs behind revision 7"); the `CREATING` window was too short to
observe there, so the refusals while `CREATING` and the 900 s reaper are
unit-tested only.

### Server model and background workers

One ExtendDB server runs per catalog, as `README.md` states for every backend.
The server is stateless beyond the per-process caches the engine keeps (key
info, auth, console sessions), which the server that ran a DDL invalidates
itself, so no cross-instance freshness check is needed. The three background
workers (TTL sweeper, reindex reconciler for out-of-band edits, index
reconciler) run as tasks of that server, spawned by
`CouchbaseRuntimeHooks::spawn_workers`; the out-of-tree leader lease exists for
several servers and is not part of the in-tree backend. The Helm chart
(`deploy/helm/extenddb-couchbase/`) deploys one replica; running several
servers on one catalog is the subject of the follow-up RFC named under Scope.

Liveness is the static `/health`; readiness is `extenddb-couchbase verify`, a
deep probe that pings the data connection and enumerates tables and indexes,
bounded by a 30 s connect timeout so it fails loud instead of hanging.

Proven on a 3-node Couchbase cluster: an acknowledged `majority` write survives
a node crash and failover; the conformance sweep runs through a mid-run
failover with no data loss (nightly build #51 on 2026-11-02, commit `201f03f` `[ref-repo]`,
run against the older `e41f370` test suite as noted in row 6.3: 913 tests, 9
non-passes under failover of which 4 were new, re-run of those 4 passed 4 of 4 `[ref-repo]`);
and the 14-case QE cluster-ops suite (rebalance in and out under load, stopped
and swap rebalance, graceful and hard failover, delta and full recovery,
auto-failover, node SIGKILL, churn, index-node add and remove) passes on the
`extenddb-couchbase-qe-cluster-ops` Jenkins job `[ref-repo]`.

### Alignment with upstream `main`

The backend was built and validated against ExtendDB `v0.1.x` (pinned rev
`7b828b0` on the `couchbaselabs/extenddb` fork, which is 329 commits behind
`main` at the time of this revision and carries six commits `main` does not:
the fixes named under Scope); the `Storage` crate has grown from 13 traits to
22. The in-tree move is therefore a port, not a copy. In order:

1. **The first PR.** The mandatory traits of RFC-0002 complete with their
   tests, `backend()` returning `extenddb_storage::Backend`, the migrations
   module above with an entry for every id, `init`, `migrate`, `verify` and
   `serve` through the shared commands, the `[storage.couchbase]` settings,
   the `devtools` checks, the `couchbase-integration` job as a required check,
   and the README row at Experimental.
2. **Secret keys.** `secret_cipher`, `SecretKeys`, the key ring,
   `key_conformance`.
3. **Streams.** Stream lineage shard ids, four shards per stream, enable and
   disable.
4. **Backup.** `SnapshotEngine` returning `Unsupported`, `BackupCatalog`,
   `RestoreEngine`, `LegacyBackupReader` for backups the out-of-tree backend
   wrote; `snapshot_conformance`.
5. **Metrics.** The account dimension `MetricsStore` now carries
   (`metrics_conformance`).
6. **The rest of the surface.** `StorageEngine`, `TableKeyInfoLookup`,
   `JobClaim`, `MaintenanceClaim`, `ServingRegistrar`, and whatever the trait
   set holds when the implementation PR opens. This includes
   `AuthorizationStore` as #1523 (`5026c891`) changed it on `main`: a role
   session's data is read by its access key ID, with the signature
   `fn fetch_session_data(&self, access_key_id: &str) -> BoxFuture<'_, OpResult<Option<SessionData>>>`
   (`crates/storage/src/authorization_store.rs` at `d4dd0ba4`), and the store
   runs `session_data_conformance` (see "Required suites"). The reference code
   predates it: its `fetch_session_data` (`backend/src/catalog.rs` at
   `bf67ee2`) takes `account_id`, `role_name` and `session_name`, the
   signature before #1523, and has to be rewritten to read by access key ID.

Each step lands with the required suites green on the port so far; the numbers
in this RFC are the out-of-tree backend's and are re-measured in-tree before
FCP.

### Multi-tenancy and the isolation ladder

Tenancy is by AWS account: a distinct table id per (account, table), the catalog
keyed by `account#name`, and every read path scoped by `_xdb.tid`.
`table_isolation` adds physical isolation:

| Tier | Value | Layout | Gains |
|---|---|---|---|
| 1 | `shared` (default) | all items in `data.items` | tables without a secondary index or TTL add no index; the count of index-bearing tables is bounded by the cluster index limit below |
| 2 | `collection` | `data.t_<tid>` per table | per-table TTL, eviction, XDCR filters; `DeleteTable` drops the collection |
| 3 | `scope` | `acct_<id>.t_<tid>` | per-account Couchbase RBAC (`docs/runbooks/per-account-rbac.md`) |

Placement is recorded on the catalog document; pre-existing tables need no
migration. Two Couchbase limits are cluster-wide: 1,000 scopes and 1,000
collections per cluster ("Scopes and Collections"), and 10,000 indexes per
cluster (the Operator documentation). In the shared tier every GSI, LSI and
TTL index of every table is an index on `data.items`, so each index-bearing
table costs its index count against the 10,000 and the index maintenance of a
write grows with the tier's index count. The budget counts what Couchbase
counts: every index definition the create would add, its descending twin, and
`1 + index_num_replicas` copies of each, so a table with `g` secondary indexes
costs `2 × g × (1 + replicas)` index instances. A TTL index is one index
without a twin and costs `1 + replicas`; `UpdateTimeToLive` takes the same lock
and passes the same check (built and unit-tested on the reference repository's
round-4 branch `[ref-repo]`; the unit test covers the cost arithmetic only).
The check reads the cluster's scope, collection and index counts from the query
service's system keyspaces (`system:scopes`, `system:keyspaces`,
`system:indexes`) over every bucket the backend's user can see, under the
backend's own create lock: an in-process mutex of one server, taken by
`CreateTable`, `UpdateTable` and the TTL index creation before the check and
held until the request has created its indexes (the rebuild of an out-of-date TTL index also runs under the create lock: it drops the index, re-checks that it is gone, runs the `1 + replicas` budget check and then creates it, so the dropped index is not counted twice; commit `d75f669` on the round-4 branch `[ref-repo]`. Residual weakness: if the budget check or the create fails after the drop, the table has no TTL index until the next attempt, which was already so when the create failed. Coverage is a unit test of the cost arithmetic only; the rebuild path was not run live, because it needs an out-of-date index). It does not coordinate two
servers; the one-server-per-catalog rule does that. An index the catalog lists
as `CREATING` is already in `system:indexes`, because `UpdateTable` creates and
builds the index on the request path before it publishes the row, so it is
counted. The count is of the rows `system:indexes` lists; whether it lists a
replica as a row of its own has not been checked on a cluster with
`index_num_replicas` above 0, so there the used count may be of definitions
where the 10,000 limit is of instances (OPEN, engineering item 8). Two
concurrent creates count one after the other and cannot both pass with room for
only one. `CreateTable` and `UpdateTable` answer
`LimitExceededException` when the create would cross a limit (a tier-2 or
tier-3 create that would cross the keyspace limit answers it rather than
falling back to shared placement, which hid the limit out of tree). The
measured bound on index-bearing tables in the shared tier is published with
the implementation PR.

### Operational requirements

- **Couchbase Server**: 8.0, the version the CI job runs and the demo uses.
  Required services on the cluster: **KV, Index, Query**. Search, Analytics,
  Eventing, and Mobile are optional consumers of the native documents.
- **Edition**: CI, the demo and every QE run use Couchbase Server
  **Enterprise Edition** 8.0.0 (`couchbase:enterprise-8.0.0`; the image's
  licence is free for development and testing, and production needs a
  subscription). Nothing the backend uses is Enterprise-only except XDCR, which
  it does not use; Community Edition 8.0 (clusters of up to five nodes, no
  XDCR) is expected to work and is **not validated**. The README row states
  Enterprise as validated and Community as untested until a Community run is
  added to CI.
- **Bucket**: created once by an operator; one bucket holds one deployment.
  The backend runs as a least-privilege user with `data_reader`, `data_writer`,
  `query_select`, `query_insert`, `query_update`, `query_delete`,
  `query_manage_index`, and `scope_admin` on that bucket — not Administrator.
  Per-account RBAC provisioning (tier 3) is opt-in behind a separate operator
  credential.
- **TLS** to clients is mandatory (bring your own certificate). TLS to Couchbase
  (`couchbases://`) trusts the public roots or `ca_file`. There is no run-time
  switch that turns certificate checks off; `main`'s dev mode is a build
  feature, and the out-of-tree `EXTENDDB_QUERY_TLS_INSECURE` switch is deleted.
- **Durability**: `majority` by default, which needs enough data nodes to hold a
  majority of `replicas + 1` copies. The bucket preflight (`bucket_problems`)
  computes this from the bucket's `replicaNumber` and node count: `init`
  **refuses** such a bucket before creating anything, `verify` **fails the
  readiness probe**, and `serve` logs an error at startup and then every write
  fails with the KV durability-impossible error (surfaced as a retryable
  `InternalServerError`, never a silent acknowledgment). The same preflight
  refuses `durabilityImpossibleFallback` set to anything but `disabled`, a
  bucket with three replicas (Couchbase supports durable writes for up to two),
  bucket or collection `maxTTL`, and eviction on ephemeral buckets. Single-node
  demos set `durability = "none"` explicitly.
- **Query service**: `memory-quota` at 0 (the default, no quota) or at a
  value large enough for the request. The 100-action measurement ran at 0; at a 1 MB quota the query service raised 17016, the backend answered 503 and nothing was written (single-node demo stack `[ref-repo]`).
- **Strict startup**: unknown or misspelled `[storage.couchbase]` keys are
  refused by name.

Configuration follows `main`'s convention: `[storage.couchbase]` keys in
`extenddb.toml`, each overridable by `EXTENDDB__STORAGE__COUCHBASE__<KEY>`, and
the Couchbase password in `EXTENDDB_COUCHBASE_PASSWORD`, never in the file or
the connection string:

```toml
[server]
bind_addr = "0.0.0.0"

[storage]
backend = "couchbase"

[storage.couchbase]
connection_string = "couchbases://couchbase.example.svc/extenddb"   # bucket in the path
username = "extenddb_app"                                           # password: EXTENDDB_COUCHBASE_PASSWORD
```

| Key | Default | Purpose |
|---|---|---|
| `connection_string` | — | cluster address and bucket |
| `username` | — | the least-privilege Couchbase user; password from `EXTENDDB_COUCHBASE_PASSWORD` |
| `ca_file` | — | CA for `couchbases://` when not in the public roots |
| `durability` | `majority` | KV and transaction durability |
| `table_isolation` | `shared` | isolation ladder tier |
| `txn_timeout` | `30s` | query-service `txtimeout` |
| `index_num_replicas` | `0` | `num_replica` on every created index |
| `connect_timeout_secs` | `30` | bound on `Cluster::connect` |

The Helm chart exposes the same as values, one replica, `ClusterIP`, mandatory
TLS Secret, and warns when the Service is externally exposed. Runbooks cover
backup/restore, upgrades, the reindex reconciler, per-account RBAC, the
storage format and migration, and the dependency-bump gate.

### Implementation summary

| Component | Change |
|---|---|
| `crates/storage-couchbase/` (today `backend/`) | New crate — full backend: 26.4k lines in `backend/src`, of which ~2.4k are inline `#[cfg(test)]` modules (24k non-test) `[ref-repo]`, before the vector-search and multi-server code is removed |
| `crates/bin/Cargo.toml`, `main.rs` | `couchbase` feature flag and the `backend()` install (same shape as the MongoDB RFC) |
| workspace `Cargo.toml` | the `couchbase` dependency (Rust SDK 1.1.1 or later); `sha2` is already a workspace dependency; no cipher or password crate |
| `devtools/run-tests`, `devtools/check-couchbase-*`, `devtools/run-couchbase-tests` | `--backend couchbase`; the catalog-lock, older-binary and schema checks; the live-test driver |
| `.github/workflows/integration-couchbase.yml` | the `couchbase-integration` job on `couchbase:enterprise-8.0.0`, required |
| `README.md`, `docs/differences-from-dynamodb.md` | the Couchbase row at Experimental; the Couchbase entries |
| `deploy/helm/`, `demo/`, `docs/`, `qe/` | Deployment chart, Docker demo, runbooks, QE harness (may stay in the Couchbase repo) |

No changes to `crates/engine/`, `crates/server/`, `crates/storage/` (trait
definitions), `crates/auth/`, or `crates/core/`.

### Design decisions summary

| Decision | Choice | Rationale |
|---|---|---|
| Document shape | Native JSON at the top level + one reserved `_xdb` object | Data is directly usable by SQL++, Search, Analytics, Eventing, Mobile; one reserved key is the smallest footprint; `_xdb` presence is the format signal |
| Numbers | Native JSON number when `normalize_number`'s text survives the round trip; otherwise an exact string recorded in the sidecar; keys use an order-preserving string encoding | Full 38-digit fidelity and exact range order without a precision cap |
| Sets, binary | Arrays and base64 strings + the `_xdb.ddb` type sidecar (map form) | JSON cannot express them; the map form lets one sub-doc op clear one pointer (UpdateItem fast path) |
| Point reads | KV binary get | Sub-millisecond, strongly consistent, no query hop |
| Query/Scan | SQL++ over `_xdb` index columns, `request_plus` only | Read-your-writes always; RFC-0002 allows no weaker mode |
| Conditional writes | CAS read-evaluate-replace, 64 attempts / 10 s, then 503 | DynamoDB atomicity without a transaction; exhaustion is retried by the SDKs, as on MongoDB |
| GSIs/LSIs | Derived keys inside the item + one `_xdb.tid`-scoped Couchbase GSI per index | No secondary write to keep in sync; deferred build + single `BUILD INDEX` |
| Transactions | Query-service `BEGIN WORK`/`COMMIT` pinned to one node, in process | The Rust SDK has no KV transactions; no sidecar, no extra credentials, survives node failover |
| Plain write vs transaction | One lease document per item, taken by every plain write and every transaction on every table | Mutual exclusion through KV insert's fail-if-exists, a documented operation; no per-table switch. Two Couchbase behaviours that are not from Couchbase's documentation are also relied on: A1 (the commit point is passed no later than `txtimeout` plus 15 s after `BEGIN WORK`) and `COMMIT WORK` answering only after the unstaging (see "The takeover rule" and "Transactions") |
| TransactGetItems | Leases on every read key, present or absent, then plain KV reads | SQL++ transactions are read committed; the lease excludes plain creates of absent keys and writers of present ones, and no document is rewritten |
| Streams | Explicit records, four shards per stream, number taken before commit, reader stops at an unresolved number and resolves it by a transactional read | DynamoDB contract (monotonic sequence, images, 24 h retention); designed so that no reader passes a number that may still commit, with no reliance on a cleanup bound; the hold that tests it ran twice and its gate failed both times (0 records resolved by a transactional read); a later run that kills the coordinating query engine reached the gate (24 of 200 trials) and the reader resolved the records; one harness, OPEN (row 5.2) |
| Descending queries | A descending twin of the base index and of every secondary index | Couchbase does not scan an index in reverse; the twins are counted in the budget |
| TTL | Sweeper through the delete path, never native expiry | Native expiry would break the `REMOVE` stream record contract |
| Isolation | Shared collection by default, collection/scope tiers opt-in | Physical isolation and RBAC when a tenant needs it; limits counted cluster-wide |
| Secrets | `main`'s `secret_cipher` and key ring; `key_file` recommended | One cipher for every backend (ADR-0026); a bucket backup must not contain its own key |
| Couchbase user | Least-privilege scoped roles, never Administrator | Proven by the whole data plane running as `extenddb_app` in the demo |
| Servers | One per catalog | `main`'s model for every backend; multi-server is its own RFC |
| Migrations | `extenddb_storage::migrations` with the ledger row written after an idempotent body (the Cassandra pattern) | The Rust SDK has no KV transactions and a SQL++ transaction takes no DDL; a crash between body and row re-runs a body that is safe to run again |
| Backup | `SnapshotEngine` returns `Unsupported`; in-catalog backup | Couchbase fixes no instant across a table; Cassandra's precedent; a write fence would make backups affect writes |

### Performance characteristics

- **Point operations** are KV hash lookups: YCSB workload A (50/50 read/update)
  2,822 ops/s at 5K records and 2,096 ops/s at 1M records (~1 GB, past cache),
  a 26% drop at 20× the data. Bulk load ~7,400 inserts/s `[ref-repo]`.
- **Scans** are index-bound and run at `request_plus`; a scan issued while the
  indexer is catching up after a bulk load waits for it.
- **Transactions** add query-service round trips; the backend exports
  per-operation request latency and storage-query latency at `/metrics` (no
  CAS-retry counter is exported today). A 100-action `TransactWriteItems` can
  exceed the 30 s `txtimeout` at WAN latency
  (couchbaselabs/extenddb-couchbase#177 `[ref-repo]`).
- **Multi-node scaling** (Couchbase's performance CI `[perf-ci]`, cited under Motivation,
  measured with several API instances): workload B scales near-linearly (~80%
  efficiency at 18 nodes; read p50 ~4 ms, p99 9–15 ms, flat across scale).
  Workload A below saturation on 18 nodes: update p99 5.7 ms and read p99 3.0 ms
  at 5,000 ops/s, 8.6 ms and 4.0 ms at 10,000. A single API instance stalls
  near 10,000 ops/s, and with one server per catalog that is the deployment's
  bound; the README row states it as a known limit, and the sizing guidance in
  `docs/perf-pass-plan.md` is the per-instance one.
- **The lease cost.** Every plain write takes the item's lease: an insert, then
  a read and a remove, three KV operations added to its write; the insert and
  the remove carry the backend's durability level. The one-node demo-stack
  figures of revision 4 predate the lease on every table and are withdrawn.
  Measured for revision 7 `[ref-repo]` on the three-node harness (three
  Couchbase Server 8.0.0 nodes, each running data, index and query; bucket
  with one replica; `durability = majority`), a non-transactional table, 300
  put, update and delete cycles run one after another and then by 8 threads,
  3 runs each, the revision-7 fix branch against the commit just before the
  lease went onto every table: the per-write change of the Couchbase
  data-service operation counters (`cbstats` deltas, summed over the three
  nodes, active and replica copies together) was recorded, but the names of the
  counters were not kept in the notes of the run, so no per-write ratio of
  sets or deletes is given here; the figures of revision 7 (3.0 sets and 1.33
  deletes per write against 1.0 and 0.33) are withdrawn, because they
  cannot be tied to the insert and the remove of the lease; the median latency of a
  sequential write was 5.6 to 6.4 ms against 4.5 to 5.7 ms, about 1 ms more;
  with 8 threads the median run gave about 26% less throughput (594 against
  803 operations per second) and the mean of the three runs about 12% less
  (629 against 719), with ranges that overlap (583 to 711 against 538 to
  815). The difference between runs of the same build is as large as the
  difference between the builds, and another
  test stack ran on the same machine during these runs, so these are measured
  figures from one harness, not a benchmark. The performance cluster's YCSB
  workload A with the lease on every table has not been run.
- Connection-pool metrics are not emitted: the Couchbase SDK owns pooling and
  does not expose per-acquire latency (couchbaselabs/extenddb-couchbase#178 `[ref-repo]`).

### Testing

| Layer | What | Where |
|---|---|---|
| Unit | number encoding, item round-trip, sidecar, key forging, policy hardening, the takeover rule and `commit_by` arithmetic, the lease-outcome table, `destroy`'s decision and the index ownership test | `cargo test --lib`: 341 passed, 0 failed (345 with the `fault-hooks` feature) on the final code (`3988255`, the same code as `bf67ee2`); 274 and 278 on the round-5 branch `[ref-repo]` |
| Storage-invariant lint | stale top-level `_pk`/`_sk` reads, hand-built keys, unescaped `LIKE` | `scripts/lint-storage-invariants.sh` `[ref-repo]`, per PR |
| Conformance | upstream `tests/test_*.py` 912 + 1 xfail, `tests/python/` 331, web console 30 | `CONFORMANCE.md` `[ref-repo]`; the Jenkins nightly's sweep `[ref-repo]` |
| Backend tests | transaction rollback (7), DynamoDB head-to-head parity, encoding edges | `tests/` `[ref-repo]` |
| Concurrency | property harness (conservation, no-lost-update, one-winner, CAS counters), write-race, txn-concurrency | `scripts/` `[ref-repo]` |
| HA | failover race, sweep under failover, query-txn multinode | `scripts/ha-test.sh` and friends, nightly `[ref-repo]` |
| QE | 343-case plan, 23 areas, executable `qe/tests/`; cluster-ops on a real 3-node cluster | `docs/qe/`, Jenkins `extenddb-couchbase-qe-cluster-ops` `[ref-repo]` |
| Interop | five client apps in four languages, reverse ETL, Couchbase-side ops matrix | `examples/`, `scripts/cb_to_ddb.py`, `docs/couchbase-side-operations.md` `[ref-repo]` |

**Runs behind revision 7.** Every row is `[ref-repo]`. The code behind
revision 7 is pushed as the single commit `bf67ee2`. The fix-branch commit
`3988255`, called "the final code" below, is not pushed: it exists only on a
local branch (`fix/audit2`), is not an ancestor of `bf67ee2`, and the remote
has no branch that holds it. `git diff --stat 3988255 bf67ee2 -- backend tests
demo scripts` prints nothing (checked on 2026-12-01; the two commits differ
only in files outside `backend`, `tests`, `demo` and `scripts`), so the backend, the tests, the demo and the scripts of the two are
the same, and the unit tests and the rewritten backfill test that ran on
`3988255` ran on the same backend and tests as `bf67ee2`. A reviewer cannot
make that diff from the remote, because `3988255` is not there; the statement
rests on the diff made locally. Most rows ran on the fix branch one or more commits before the final
code (the fence runs span several commits, as their row says). The last two
commits before it change only the request-path backfill's handling of a
`committing` lease before its `commit_by` (it now skips the item at once
instead of waiting 10 s) and the backfill test itself. On the final code
the unit tests (341, and 345 with `fault-hooks`) and the rewritten backfill
test (3 of 3) ran, and nothing else. "Single node" is the demo stack (one Couchbase Server 8.0.0 node,
`durability = none`); "three nodes" is the harness (three Couchbase Server
8.0.0 nodes each running data, index and query, bucket with one replica,
`durability = majority`). The full upstream suite and the parity suite ran
on a single node at `durability = none`, where the write skew of
"Corrections in revision 7" did not show; on three nodes only the
transaction files, the write-skew test, the skew driver and the checks below
ran. The full suite on three nodes has not been run (**OPEN**). Several
single-node runs shared the machine with the three-node harness.

| Suite or check | Where | Result |
|---|---|---|
| Upstream `tests/test_*.py` at the pin `7b828b0`, same exclusions as under "Evidence" | single node | 1,214 passed, 6 failed, 16 skipped, 1 xfail, and 2 deselected (the two `test_gsi_async.py` tests that drive the host CLI, deselected by the runbook); 1,237 ran of 1,239 collected. The baseline's 1,234 used the file filter of CONFORMANCE.md, which drops `test_gsi_async.py` altogether; this run kept that file's 5 tests and deselected the 2 that drive the host CLI, so 3 more ran (`test_gsi_update_is_eventually_consistent`, `test_gsi_delete_is_eventually_consistent` and `test_base_table_read_is_immediately_consistent`), and all 3 passed (traced by collecting the suite at the pin `7b828b0` with each filter; the run itself was not repeated); the 6 are the four `aws:SourceIp` loopback cases and the two `test_stream_table_reuse.py` cases of the baseline, and nothing else failed |
| Upstream `tests/python/` (parity) | single node | 331 / 331 |
| Upstream `tests/test_transact_absent_item_isolation.py` (the write-skew test), suite at the pin `7b828b0`, where the file has 5 tests (on `main` it has 6: the sixth came with #513, `b186d1a0`, 2026-11-05; counted at `5489d29ac`, the revision of the review, and at `d4dd0ba4`, `main` on 2026-12-01) | three nodes | 10 runs, 5 of 5 tests passed in each, 5.5 to 12 s per run. The six tests of `main` have **not been run** (the target for the port is 6 of 6 on `main`) |
| Upstream `tests/test_transact*.py` (six files and 63 test functions at the pin `7b828b0`; eight files and 95 on `main`, counted at `5489d29ac` and at `d4dd0ba4`) and `tests/python/test_transactions.py` (16 test functions on `main`; its count at the pin was not counted) | three nodes | 63 / 63 at the pin and 16 / 16; the 95 of `main` have **not been run**. The revision of the files that ran is the pin, which the counts show (63 and 5 are the counts at the pin and not at `eeb92a4f`, the RFC's head at the time, where the files hold 84 and 6); that is an inference from the counts, since the run's notes name no revision |
| Two-transaction skew driver (`ConditionCheck` of an absent item plus a `Put`, two variants) | three nodes | rounds in which both transactions committed: 0 of 240 on a plain table and 0 of 240 on a stream-enabled table (34 to 40 of 40 per run before the change); cancellation reasons as long as the transaction, naming only the contended item |
| A `TransactWriteItems` abandoned by its client after 1 to 19 ms | three nodes | 0 of 30 keys blocked for more than 1 s afterwards (longest 0.062 s) |
| Commit visibility waits (debug log) | three nodes | 839 waits: median 0 ms, p99 2 ms, maximum 4 ms, none reached the 15 s bound |
| Lease cost | three nodes | see "Performance characteristics" |
| `tests/test_txn_lease.py`, `tests/test_stream_trim.py`, `tests/test_restore_lifecycle.py` | single node | 8 / 8, 1 / 1, 3 / 3 |
| `tests/test_destroy_lifecycle.py` (each test on its own throwaway bucket) | single node | 3 / 3 |
| `tests/test_fault_hooks.py` on a `fault-hooks` build, default `txtimeout` | single node | 10 passed, 3 skipped (twice); the skipped are the reconciler stub and two tests that need a 1 s `txtimeout` |
| The same file at a 1 s `txtimeout` | single node | the takeover test (refused before `commit_by`, taken over after) passed; two tests that hold a transaction longer than 1 s fail at that setting by design of the test; the backfill test failed 4 of 4 in its old form, which a probe showed to be a timing fault of the test, not of the fence (see "Global and Local Secondary Indexes"); its rewritten form passed 3 of 3 on the final code, the index going `ACTIVE` 21.1 to 21.2 s after the mark, never before `commit_by` |
| `tests/test_gsi_fence.py` | single node | 3 failures in about 83 runs on the fix branch, each under heavy load on the machine; no fence race observed, cause of the missed scan OPEN; see "Global and Local Secondary Indexes" |
| Live checks on throwaway buckets | single node | backup create, restore and delete; IAM user, group and role delete; a table refused (no shared fallback) when its collection-tier scope is missing; a plaintext legacy access-key secret refused unless explicitly allowed |

Not run live: the `CREATING` window of a backup (the conditional flip to
`AVAILABLE` and `DeleteBackup` refusing a `CREATING` backup are unit-tested
only); a filtered vector search over a pool larger than the exact-scan limit
(vector search is out of this RFC); a held or crashed unstaging window
(engineering item 15), including a plain write onto an item whose unstaging is
still pending (Gap A (d)) and the order of a takeover's transaction after a
committed one (Gap A (b)); a `COMMIT WORK` held past its
`commit_by` (assumption A1); the full upstream suite on three nodes (run later, at `389b8bc`; see "Runs at `389b8bc`" below); `tests/test_fault_hooks.py` in
full on the final code; whether the per-account Couchbase users that
`destroy` drops lose access after a new `init`.

**Runs behind revision 8.** Every row is `[ref-repo]`. The first table ran on the
branch `fix/round6` at `823f7e8`, the last commit that changed the lease code
before `e2fa27f`. Its successor `8d941da` changed only tests, and it matters
for one row: it made the multi-node lease view in the fault-hook tests fail on
a query response that carries errors (before it, such a response gave an empty
set, so a `key not in _leases()` assertion could pass vacuously). The second
table ran at `389b8bc` (the `e2fa27f` backend; `1c44cc6` and `389b8bc`
change no backend code). "Single node" and "three nodes" are as under "Runs
behind revision 7".

| Suite or check | Where | Result |
|---|---|---|
| Unit tests (`cargo test --lib`) | no cluster | 349 passed, 353 with `fault-hooks` (341 and 345 on the code behind revision 7); the library's clippy warnings are 29, as at `bf67ee2` |
| `tests/test_fault_hooks.py` on a `fault-hooks` build, default `txtimeout` | single node | 24 passed, 3 skipped (10 passed and 3 skipped on the code behind revision 7); the new tests cover a `committed` marker present after 35 s and taken over by a query-transaction write, a `ConditionCheck` marker staying `committed`, a held stream-table put and a held escalated put (a second `PutItem` answers 503 after about 10 s), a held client `TransactWriteItems` (`TransactionConflictException`), a lease with its `txn` field removed (`TransactionConflictException`), the restore after a failing condition, an identical put and update and a delete of an absent item, a dropped request, `GetItem` and `TransactGetItems` on a `committed` item answering in under 1 s, a GSI backfill over a marker, and a lapsed `committing` marker taken over without the 10 s wait |
| The same file at a 1 s `txtimeout` | single node | 25 passed, 1 failed, 1 skipped; the failure is `test_a_conflicting_transaction_in_the_commit_window`, which fails at that setting on `bf67ee2` with the same assertion |
| The new fault-hook cases of that file (9 tests: a `ConditionCheck` marker, the lapsed `committed` marker, the restores, identical images, reads, the dropped request, the GSI backfill, the lapsed `committing` marker) | three nodes, `durability = majority` | 9 passed, at `823f7e8`, before the lease-view fix `8d941da`; rerun at `389b8bc`: the whole file, not only the nine cases, 25 passed and 3 skipped at the default `txtimeout`, and 26 passed, 1 failed and 1 skipped at a 1 s `txtimeout` (the failure is the 1 s-only test that also fails on a single node), with the lease view returning documents, so no test passed on an empty view; the tests read the lease documents through a `request_plus` SQL++ query over a primary index created by hand on the throwaway cluster, because the admin REST listing returns only the contacted node's vBuckets |
| Lease driver, at `823f7e8`: two runs x plain and stream-enabled tables x 200 rounds x five modes (sequential, concurrent and hammer, a `TransactWriteItems`-only mode on a hot `ConditionCheck` item, and a `PutItem`-only mode) | three nodes, `durability = majority` | 0 lost writes in 4,000 rounds (2 x 2 x 200 x 5; the final value was the last acknowledged write in every hammer run); every refusal was `TransactionConflictException` while a transaction held the item; no 503. Medians of the quieter run, plain table: `TransactWriteItems` 17.1 ms, `PutItem` after a `ConditionCheck` transaction 12.2 ms, `PutItem` alone 5.0 ms; stream-enabled table: 20.1, 15.2 and 13.9 ms. On the code behind revision 7 on the same harness: `TransactWriteItems` 18 (plain) and 21 (stream), `PutItem` after a `ConditionCheck` transaction 6 and 14 ms (a plain write on that code). The other run, made on a busier host, was noisier (for example plain `TransactWriteItems` 19.0 ms) |
| Upstream `tests/test_transact_absent_item_isolation.py`, a six-test copy from a local clone of upstream (its revision was not recorded) | three nodes | 6 of 6 in each of 3 runs; the six tests of `main` itself have not been run |
| Upstream `tests/test_transact_absent_item_isolation.py`, `test_transact_expression_validation.py`, `test_transact_get_snapshot.py`, `test_transact_write_conflict.py`, `test_put_item_create_race.py`, `test_transaction_key_size_validation.py` and `test_transaction_operations.py`, from the same clone | single node | 73 passed |
| `tests/test_gsi_fence.py`, `tests/test_txn_lease.py`, `tests/test_transaction_rollback.py` | single node | 16 passed |
| Upstream `tests/test_transact_update_remove_only.py` (not at the pin: it came with upstream #513, 2026-11-05) | single node | 24 passed and 24 failed, the same as on `bf67ee2`: a test newer than the pin, not related to the lease changes |

**Runs at `389b8bc`** (the fault-hooks image was built from `1c44cc6`, whose backend is that of `389b8bc`; a second image was built from `8d941da` for the comparison, whose backend is that of `823f7e8`):

| Suite or check | Where | Result |
|---|---|---|
| Unit tests (`cargo test --lib`) at `e2fa27f` | no cluster | 350 passed (349 at `823f7e8`); the new case, `an_identical_image_single_write_keeps_its_lease_committed`, is a decision table over the lease action, whether a marker was taken over, and `images_match` of two documents that differ only as 1 against 1.0 (and of one with a changed value) |
| New `tests/test_fault_hooks.py::test_a_stream_table_put_of_an_identical_image_keeps_a_committed_lease` (N `"1.5"` put, then N `"1.5000000000001"`: a real stream transition whose staged image `images_match` the pinned one inside the 1e-12 tolerance; a changed put leaves no lease, the identical-image put leaves one `committed`, the next changed put clears it) | single node | passes at `389b8bc`, fails at `8d941da` and `823f7e8` (`assert [] == ['committed']`: the lease was released). It failed at `1c44cc6` as first written, with N `"2.0"` over `"2"`, because the server normalises that to `"2"` and the put commits nothing; the test was changed in `389b8bc` |
| `tests/test_fault_hooks.py`, default `txtimeout` | single node | 25 passed, 3 skipped (24 and 3 at `823f7e8`, plus the new test) |
| The same file at a 1 s `txtimeout` | single node | 26 passed, 1 failed, 1 skipped; the failure is the known `test_a_conflicting_transaction_in_the_commit_window_cancels_it_does_not_also_commit` |
| `tests/test_gsi_fence.py`, `tests/test_txn_lease.py`, `tests/test_transaction_rollback.py`; the seven upstream `test_transact*.py` and `test_put_item_create_race.py` files of the 73-test row above | single node | 16 passed; 73 passed |
| Upstream `tests/test_transact_update_remove_only.py` (not at the pin: it came with upstream #513, 2026-11-05) | single node | 24 passed and 24 failed, the same as at `823f7e8` and `bf67ee2` (a file newer than the pin, not in the pinned revision) |
| Lease driver, at `389b8bc` (a set distinct from the 4,000 rounds above): plain and stream-enabled tables x 200 rounds x five modes, one run | three nodes, `durability = majority` | 0 lost writes in 2,000 rounds (the final value was the last acknowledged write in both hammer runs); the only refusals were `TransactionConflictException` while a `TransactWriteItems` held the item; no 503; no backend warning or error line. The host load average was about 9 and the medians were 7 to 17% above an earlier run on the same harness (plain `TransactWriteItems` 19.9 ms against 18.0, `PutItem` after a `ConditionCheck` transaction 13.7 against 11.9, `PutItem` alone 5.9 against 5.1; that earlier run is not in the table above). The change touches only the branch of an equal image, so this is attributed to host noise; a quiet-host run to prove it was not made |
| Full upstream suite, 59 files after the `CONFORMANCE.md` filter (`ls tests/test_*.py \| grep -vE 'dev_mode\|cli_\|console\|sqlite\|gsi_async'`; `pytest -q --timeout=90 -p no:cacheprovider`, five chunks of ten files), tests of `7b828b0` as the base, with `test_transact_absent_item_isolation.py`, `test_transact_write_conflict.py` and the two files that exist only there (`test_transact_token_return_fields.py`, `test_transact_update_remove_only.py`) taken from upstream `d4dd0ba4` | three nodes, `durability = majority`, default 30 s `txtimeout`, release image of `389b8bc` without fault hooks | Every test passed except these. **4** `aws:SourceIp` loopback tests (`test_abac.py`: `test_sourceip_loopback_grants`, `test_sourceip_notipaddress_loopback_does_not_grant`, `test_leading_zero_octet_accepted_and_matches_decimal`; `test_auth_integration.py`: `test_sourceip_loopback_grants`): they assume the server sees the client as 127.0.0.1; through Docker Desktop port forwarding it sees the Docker gateway address. An artifact of running the server in a container on macOS; not rerun on the baseline. **2** in `test_stream_table_reuse.py` (`test_recreate_stream_table_under_same_name`, `test_stream_disable_and_reenable`: `UpdateTable` changing `StreamSpecification` is not implemented): the same two fail on `bf67ee2`, so the feature is not implemented. **35** in two files that exist only at `d4dd0ba4` (`test_transact_token_return_fields.py` 11, `test_transact_update_remove_only.py` 24): the list of failed tests on `bf67ee2` is identical (empty diff), so this is test-version skew, the pin predating the fixes those files test. `test_transact_write_conflict.py` of `d4dd0ba4` cannot be collected with the conftest of `7b828b0` (`ImportError: call_with_handshake_retry`); it passed (2 tests) from the full `d4dd0ba4` tree with its own conftest, and the `7b828b0` copies of the absent-item and write-conflict files passed (7 tests). Harness errors of the first pass (no `[import]`/`[export]` paths in the config: 9 `test_import_export.py` failures; the auth cache disabled: 1 `test_cache_coherence.py` failure) were mine, were fixed, and the files passed on rerun; they are not product results. Not run: the `gsi_async*`, CLI, console, SQLite and dev-mode files the filter excludes |
| Build of the images of that run | | Built without github.com: the pinned dependency `couchbaselabs/extenddb` at `7b828b0b22af3d17c55e5e6f39ea23a78c0ea2d6` (the sha in `Cargo.lock`) was served from a local clone of the same sha through a git `insteadOf` URL rewrite in the build image; `Cargo.toml`, `Cargo.lock` and the sources were not changed, so it is the same revision, not another one. The `bf67ee2` baseline image was built the same way |
| `tests/test_txn_lease.py`, `tests/test_gsi_fence.py`, `tests/test_transaction_rollback.py`, `tests/test_stream_trim.py` | three nodes, `durability = majority`, default `txtimeout` | 8 of 8, 1 of 1, 7 of 7, 1 of 1 passed |
| Upgrade, `bf67ee2` to `389b8bc` on one cluster and the same data: 24 items written on the old backend, then the old backend stopped and the new one started | three nodes, `durability = majority` | **Tested on hand-made markers only**: `bf67ee2` left no `committed` marker after a `TransactWriteItems` (the bodies were visible within the deadline and the markers released), so the old-format markers were written by hand (N1QL `UPSERT` with a native expiry, the old shape `{id, op, exp}`, no `txn`, no `commit_by`). 24 of 24 acknowledged items intact after the swap, 0 errors, no 503. A `committed` marker whose 30 s native expiry had passed (document gone) behaved as no marker. A present `committed` marker, and one whose `exp` had passed but whose document was still present, was taken over by the first writer at once (10 to 30 ms) and deleted; markers rewritten by the new code carry `txn: true`. A legacy `committing` marker without `txn`: a `PutItem` waited 10 s and then answered `TransactionConflictException`, until the `commit_by` the code derives from the expiry (about 10 minutes after the marker was written), after which the same write took the marker over in 0.03 s. Markers written by a real `bf67ee2` transaction that died mid-commit were not tested |
| Lease build-up, table of 500 keys | three nodes, `durability = majority` | 2,000 `PutItem`s (8 threads): 2.2 s, 0 errors, lease documents 6 to 6 (plain writes leave none). 2,000 `ConditionCheck`s as 80 `TransactWriteItems` of 25 keys (500 distinct keys, 4 passes): 4.2 s, 0 errors, lease documents 6 to 506: one `committed` marker per distinct key, not per check, about 147 B each (73.8 KB in all), native expiry 24 h. A `PutItem` after it (50 keys, sequential): no marker p50 4.0 ms (p90 5.0, max 6.0); first write on a key with a `committed` marker (takes it over, escalates) p50 11.0 ms (p90 17.9, max 52.9); the same keys again 4.4 ms. Cost: one marker per distinct key touched by a `ConditionCheck` or identical-image commit, for up to 24 h, and the first later write there costs about 7 ms more at p50. On the loaded host of the other runs; the latencies are from one run |

Not run on the revision-8 code (the whole fault-hook file on three nodes at `389b8bc` was run, see the fault-hook row of the table above): a test that holds a document staged, a test of the reindex reconciler over a marker, clippy with `-D warnings` (the library has 29 warnings at `bf67ee2` and at `e2fa27f`, no new one), a quiet-host rerun of the three-node probe, and a run of the committed copy of the commit-point harness (see "DynamoDB Streams").

## RFC-0003 acceptance criteria

Upstream RFC-0003 is the rubric every backend is judged against: ten sections
and about forty criteria. The table below maps each criterion to the mechanism
in this backend and to the test that proves it. "Upstream" tests are files in
the ExtendDB conformance suite (`upstream/tests/`); QE ids are cases in
`docs/qe/testcases.md` `[ref-repo]`; `tests/` and `scripts/` are the reference
repository's own `[ref-repo]`. Six criteria (2.4, 3.5, 4.1, 4.3, 5.2 and 6.2)
are marked OPEN: their evidence is in the reference repository, which no
reviewer can read yet, and they close when a reviewer has read it. Open
engineering parts: items 1, 2, 5 and 8 (their OPEN parts), item 12 (the YCSB
run with the lease on every table and its refusal counts, not run), item 13
(blocked on the pin), item 15 (Gap A, visibility after a commit: the commit paths now
keep their lease until the commit is visible, and readers after a timed-out
wait or after a post-commit failure remain open, as do the order of a
takeover's transaction after a committed one and a few windows in which a
marker can still be lost (a process death, a restore that fails twice, the 24 h expiry, a mixed fleet);
Gap B, the token read after an
unknown outcome, fixed in the unknown-outcome arm only). The
commit-point hold has no engineering item of its own: it is OPEN in row 5.2 and
in item 1 (the freeze runs failed its gate both times; a run that kills the
coordinating query engine reached it). Gap A
leaves an OPEN part in rows 4.4 and 4.5 and Gap B in row 3.3; the items and
their state are under "Engineering items of
revision 3" below.

### 1. Item identity

| # | Criterion | How the backend meets it | Evidence |
|---|---|---|---|
| 1.1 | Unique addressability | Document key `<table_id>#<pk_esc>\|<sk_esc>`, each component escaped (backslash doubled, then the separator preceded by a backslash) after its type tag; on a table without a sort key the key is `<table_id>#<pk_enc>`, the encoded partition key unescaped, since there is no separator to forge; a raw key over 240 bytes is `<table_id>#H#<hex SHA-256 of the composite as stored>`, and a hashed read compares the stored `_xdb.pk` and `_xdb.sk` with the request's (Couchbase's limit in a named collection is 246); built only by `full_doc_key` | DT-15, LM-02/03/04, `tests/test_encoding_edges.py` `[ref-repo]` |
| 1.2 | No delimiter ambiguity | Each key component is escaped (backslash doubled, then the separator preceded by a backslash) after its type tag is applied and before the separator joins them, so a separator inside a value cannot forge the boundary: the review's pair, pk `x` with sk `y\|S#z` against pk `x\|S#y` with sk `z`, gives two different keys (see "Key encoding"). The hashed form's `H#` segment cannot be a type tag, and `scripts/lint-storage-invariants.sh` blocks any hand-built key | `tests/test_encoding_edges.py` `[ref-repo]` (separator-collision class, including a partition key that contains the separator and a type tag), DT-14, DT-15 |
| 1.3 | Numeric precision | Key and index columns always use the order-preserving string encoding at full 38 digits; they are never stored as a native number, so one logical field has one storage type. The top-level attribute copy is a JSON number only when `normalize_number`'s text survives the round trip, otherwise an exact string recorded in the type sidecar | DT-04 to DT-08, DT-17, parity suite number-fidelity battery incl. the ULP case |
| 1.4 | Binary key ordering | Encoded as lowercase hex, so unsigned-byte lexicographic order | DT-18, QS-04, IX-05, `tests/test_dynamodb_parity.py` |

### 2. Secondary indexes

| # | Criterion | How the backend meets it | Evidence |
|---|---|---|---|
| 2.1 | Duplicate index keys | There is no separate index entry: the derived keys live in the item document and the Couchbase GSI indexes the document itself, so identity is the base document key | IX-04, upstream `test_put_item_create_race.py` (GSI and LSI tables) |
| 2.2 | Stale entry prevention | Every write path rebuilds `_xdb` through `item_to_document`; the sub-document fast path is refused for any key or index attribute | IX-09, upstream `test_query_scan.py` GSI cases, stress "GSI query after updating a key attribute" |
| 2.3 | Sparse semantics and type validation | The shared validators in `crates/core/src/validation` reject a wrong-type or empty index key with `ValidationException`; a missing attribute yields no derived key and the GSI `WHERE` excludes it | IX-03, DT-20, upstream `test_gsi_attribute_definitions.py` |
| 2.4 | Backfill on UpdateTable | `UpdateTable` creates and builds the index and backfills once, then writes the catalog row `CREATING`; a fenced second pass on the same server waits for the catalog freshness window and for the writes then in flight on that server, backfills again and flips `ACTIVE`; the server's GSI worker repeats it 75 s after the publish, after waiting for the writes counted before it to drain (30 s cap), and flips a still-`CREATING` index; an item under a `committing` lease keeps the index `CREATING` until a pass at or after its `commit_by`, and an item under a `committing` or `committed` marker that never settles keeps it until the marker's 24 h expiry (a pass takes the marker over, rewrites in a query transaction, and puts the marker back if the item does not settle; Gap A (d), engineering item 15) (implemented in `f4f293d` `[ref-repo]`, fence hardened on the round-4 branch, in `bf67ee2` and in the revision-8 code; see "Global and Local Secondary Indexes") | **OPEN** until a reviewer reads the reference repository, and for the unexplained missed scan in `tests/test_gsi_fence.py` (engineering item 5). IX-07 `[ref-repo]`, `tests/test_gsi_fence.py` `[ref-repo]` (racing writers; failed 3 times in about 83 runs on the fix branch, each under heavy load on the machine, with no fence race observed, see "Global and Local Secondary Indexes"; the upstream `gsi_async*` files spawn their own server and are outside the endpoint sweep, so IX-07 is the gate), and the held-write test in `tests/test_fault_hooks.py` `[ref-repo]` (`PutItem` only, on a `fault-hooks` build; engineering item 5 says what has no test) |
| 2.5 | Transactional index maintenance | Transactional writes rewrite the whole document, derived keys included, inside the query-service transaction | TX-01, TX-13, upstream `test_transaction_operations.py` |
| 2.6 | Index query pagination | `LastEvaluatedKey` carries index and base keys; the resume bound is merged with, not substituted for, the key condition | IX-06, QS-07, upstream `test_read_paging.py` |
| 2.7 | ConsistentRead on GSI | Rejected by the engine with `ValidationException`; the backend exposes no strong-read option for index reads (see "Reads") | IX-10, QS-20 |
| 2.8 | Multi-part RANGE key queries | Per-part columns and predicates are implemented; the engine at the pin `7b828b0` refuses a multi-condition Query before the backend sees it. Shipping behaviour in both states: until the engine pin moves to or past `f49c5f82`, `couchbase` is listed in `FIRST_RANGE_ONLY_BACKENDS`, which two files on `main` define (`tests/test_gsi_multi_range_query.py` and `tests/test_fgac_leading_keys.py`), in `docs/differences-from-dynamodb.md` and in the README row; after, per-part predicates ship with `tests/test_gsi_multi_range_query.py` at '63 passed, 1 skipped, 0 failed', out of the 64 tests it collects at `f49c5f82` and on `main` (its `TestFirstRangeOnlyBackends` case skips itself on a backend that serves every RANGE attribute) | **OPEN**, blocked on the pin (engineering item 13); `tests/test_gsi_multi_range_query.py` NOT RUN |

### 3. Transactions

| # | Criterion | How the backend meets it | Evidence |
|---|---|---|---|
| 3.1 | All-or-nothing | One query-service transaction carries the data writes (with their derived index columns), the stream records, and the idempotency create; `COMMIT` or nothing, and the backend issues `ROLLBACK WORK` on any failed statement | TX-01 to TX-03, `tests/test_transaction_rollback.py` (cross-table, rollback completeness, crash mid-transaction) |
| 3.2 | Stream records in transaction | `stream_txn_write` appends the records to the same transaction as the writes | ST-04, TX-13, upstream `test_streams.py` |
| 3.3 | Idempotency token atomicity | The token document `<account>#<token>` is read first (replay or mismatch by fingerprint, 600 s retention), then **recorded as a fail-if-exists create inside the same transaction as the writes**. Two concurrent requests with the same fresh token race on that create; exactly one commits, the loser's "exists" is mapped to replay or mismatch. Token and data commit or roll back together, and a cancelled transaction releases its token; **OPEN** in part (Gap B, engineering item 15): the pre-check, the `Exists` arm and the lease-wait poll read the token outside a transaction | TX-05, TX-06, upstream `test_idempotency_account_scope.py`, `test_conditional_atomicity.py`, `tests/test_transaction_rollback.py` |
| 3.4 | CancellationReasons fidelity | Per-operation reasons in input order, as many as the transaction has actions; a lease conflict names only the contended item (`TransactionConflict` there, `None` elsewhere; revision 6's code marked every action); where no contended item is known (a lease lost at the pre-commit check, a failed `COMMIT WORK`, an exhausted attempt budget) every action is marked `TransactionConflict`; `ALL_OLD` item attached on condition failure | TX-02, CR-12, upstream `test_transaction_operations.py`, `test_transact_expression_validation.py`, `test_transact_write_conflict.py::test_conflict_reason_names_only_the_contended_item` (passed on the three-node harness on the revision-7 fix branch `[ref-repo]`) |
| 3.5 | TransactGetItems isolation | Every read key is leased, present or absent, in sorted order, then read by KV with the leases held, renewed while the passes run and checked after the last pass, and released afterwards (see "Transactions"); no document is rewritten, so a plain create of an absent key meets the lease. A read that cannot take its leases within its 5 s deadline, whose pass overruns 3 s, or whose lease is no longer its own after the last pass is cancelled with `TransactionConflict` | **OPEN** until a reviewer reads the reference repository. TX-07 `[ref-repo]`, upstream `test_transact_get_snapshot.py`, `tests/test_txn_lease.py` `[ref-repo]` (a `TransactWriteItems` creates and updates a pair under three `TransactGetItems` readers: never torn across an absent key; and a `PutItem` creates the absent key during a `TransactGetItems`, on a plain and a stream-enabled table; 8 of 8 passed on the demo stack, 2026-11-25) |

### 4. Concurrency and isolation

| # | Criterion | How the backend meets it | Evidence |
|---|---|---|---|
| 4.1 | Unconditional writes never fail under contention | A bare unconditional `PutItem` with no `ReturnValues` takes the item's lease (a KV insert), makes one KV write and removes the lease (a read and a CAS remove): there is no CAS on the item and no retry of the write itself, and the last writer wins. **This differs from RFC-0003 4.1**, which says: "Two concurrent unconditional `PutItem` calls on the same key must both succeed (last-writer-wins semantics). The backend must not surface internal concurrency-control mechanisms (e.g., WriteConflict, version mismatches) as client-visible errors for unconditional single-item writes." (`docs/rfcs/0003-backend-acceptance-criteria.md` on `main`.) The 503 and the `TransactionConflictException` below are the lease, which is a concurrency-control mechanism of this backend surfaced to the client on an unconditional write, so they differ from that sentence, in three cases. (1) Between plain writes on a table without a stream: the second waits on the first's lease with jittered backoff and answers 503 at the end of a 10 s bound; the lease is held for one KV write, so in practice two racing calls both succeed, and one fails only if the other holds the item for more than 10 s; a plain write that crashed leaves its lease until it expires (30 s), and writes to that key can answer 503 until then. An escalated plain write, which takes over a `committed` lease or a `committing` lease past its `commit_by` and runs as a query-service transaction on any table, holds the lease across that transaction, not for one KV write, and a plain write that waits on it meets the same 10 s bound. (2) On a stream-enabled table the lease spans a query-service transaction (up to `txtimeout` plus 20 s): the same 10 s bound and 503 apply to a writer that waits on it, and a crashed holder blocks its key for that long. (3) After a `COMMIT WORK` of a client `TransactWriteItems` whose outcome is unknown, writes to the item's keys answer `TransactionConflictException` (a plain write, after 10 s) or cancel with `TransactionConflict` (a `TransactWriteItems`, after 2 s) for up to `commit_by`, 50 s at the default `txtimeout`; after the unknown outcome of a single-item write on a stream-enabled table or of an escalated write, a plain write answers 503 after 10 s and a `TransactWriteItems` cancels after 2 s, for the same time. All three are recorded in the `docs/differences-from-dynamodb.md` rows that the implementation PR adds (`main` has no Couchbase entry yet). A fourth point belongs to row 4.3 as well: a stream-table write and an escalated write mark their own lease `committing` before `COMMIT WORK`. In the code behind revision 7 the lease did not record whether a client `TransactWriteItems` or such a write holds it, so a second `PutItem` that met it and was still waiting at 10 s answered `TransactionConflictException` although no transaction held the item, a divergence from 4.1 and from the sentence of row 4.3 that plain-writer contention never surfaces as a transaction conflict. In the revision-8 code the lease records it (`txn`), and that second `PutItem` answers 503 at 10 s; a client transaction's own `committing` lease still gives `TransactionConflictException` (case 3), and a lease with no `txn` field, written by an older binary, is read as a transaction's. Sharing the lease between plain writers, so that only a transaction excludes them, is the alternative; it is a follow-up if the reviewers prefer it. What a plain write answers when it meets a transaction's lease is under "Transactions". With `ALL_OLD` it is a CAS loop of 64 attempts / 10 s that answers 503 at exhaustion, as MongoDB does; no CAS detail is client-visible (`cas_contended`) | **OPEN** until a reviewer reads the reference repository. The tests that race bare puts on one key are in upstream `test_put_item_create_race.py` (8 writers, 15 rounds, every put must succeed): `::test_racing_puts_on_a_gsi_table_leave_only_the_final_entry`, `::test_racing_puts_on_an_lsi_table_leave_only_the_final_entry` and `::test_racing_puts_on_a_stream_table_all_succeed`, with `::test_racing_puts_with_all_old_all_succeed` for the `ALL_OLD` loop. Recorded run: the file 9 passed at the pin `7b828b0`, single-node demo stack, durability none `[ref-repo]` (a second run, 9 passed). `test_concurrency.py::test_parallel_inserts` is not evidence here (its threads write distinct keys), and `TestAtomicCounter::test_atomic_counter`, which passed 1 of 1 on the same run, belongs to row 4.4. No test drives two plain writers into the 10 s bound or a crashed lease. After a `COMMIT WORK` whose outcome is unknown, writes to its keys are unavailable until `commit_by` (50 s at the default `txtimeout`): a plain write answers `TransactionConflictException` after 10 s when a client transaction holds the lease and 503 when it does not, a `TransactWriteItems` cancels after 2 s (see "The takeover rule"). On the revision-8 code, `tests/test_fault_hooks.py` `[ref-repo]` (single node) holds a stream-table put at its commit and shows the second `PutItem` answering 503 after about 10 s, a held escalated put giving 503, a held client `TransactWriteItems` giving `TransactionConflictException`, and a lease with its `txn` field removed giving `TransactionConflictException`. CR-03 `[ref-repo]` |
| 4.2 | Conditional writes: correct error on race | The CAS loop re-evaluates the condition against the winner's image and returns `ConditionalCheckFailedException` | CC-01, upstream `test_put_item_create_race.py::test_racing_puts_check_their_condition_against_the_winner`, `::test_racing_conditional_creates_have_one_winner` |
| 4.3 | Transaction conflict mapping | A plain write meeting a `transact_write` lease returns `TransactionConflictException`, and so does one that waits out its 10 s bound behind a `committing` lease that a client transaction holds, before its `commit_by`; a transaction that meets a foreign `transact_write` lease, or cannot take its other leases in 2 s, returns `TransactionCanceledException` with `TransactionConflict` on the contended item only; a plain write meeting a `transact_get` or `plain` lease retries and answers 503 at its 10 s bound; plain-writer contention does not surface as a transaction conflict: a stream-table or escalated write marks its own lease `committing` before `COMMIT WORK` with `txn` false, so a second `PutItem` that waits out 10 s behind it answers 503, and a lease with no `txn` field (written by an older binary) is read as a transaction's (the revision-8 code; the code behind revision 7 answered `TransactionConflictException` there, see row 4.1) (implemented `[ref-repo]`; see "Transactions") | **OPEN** until a reviewer reads the reference repository. TX-08 `[ref-repo]`, CC-09 `[ref-repo]`, upstream `test_transact_write_conflict.py`, upstream `test_transact_absent_item_isolation.py` (the test that caught the write skew; suite at the pin `7b828b0`, 5 of 5 tests in 10 runs on three nodes; its target for the port is 6 of 6 on `main`, not run),  `scripts/write-race-test.py` `[ref-repo]`, `tests/test_txn_lease.py` `[ref-repo]`, `tests/test_fault_hooks.py` `[ref-repo]` (the `txn` cases, single node), the three-node harness's commit-point hold `[ref-repo]` |
| 4.4 | UpdateItem serializes | CAS read-modify-write with jittered backoff; arithmetic and `ADD` never take the sub-document path; on a stream-enabled table each write is a transaction that holds the item's lease, so two on one key do not meet at the document: the second waits on the lease and writes after the first releases it, and both succeed; the first keeps its lease until its commit is visible to a KV read (`bf67ee2` `[ref-repo]`; revision 6 left this row OPEN in part because three commit paths released without that wait), and the paths that can still conflict at the document are listed under "DynamoDB Streams". **OPEN** in part (Gap A, engineering item 15): (b) the ordering of a takeover's query-service transaction after a committed one is untested, and every taker now relies on it; (d) a plain write can still be overwritten by Couchbase's cleanup, so an acknowledged `UpdateItem` could be lost, which RFC-0003 4.4 rules out (a backend "must not return errors to the client for contention that DynamoDB handles transparently, nor silently discard a committed write"), but only in four cases: a process death between a takeover and the taker's own `committing` mark, a restore that fails twice, a marker that has reached its 24 h expiry with unstaging still pending, and a mixed fleet (the revision-7 route, a `committed` lease lapsing after 30 s, is closed in the revision-8 code, at the cost of refusing writers for up to 24 h while an unstaging is stuck); (e), a `ConditionCheck` item's lease deleted after a clean commit with no check, is closed in the revision-8 code. No run has produced a lost write | CC-02, CC-03, `scripts/concurrency-property-test.py` (`prop_add_counter`, `prop_optlock_counter`), upstream `test_concurrency.py::TestAtomicCounter::test_atomic_counter` |
| 4.5 | Read-your-writes | `GetItem` is a KV get served by the active vbucket; no replica reads. Every commit path now keeps its lease until a KV read shows the commit, for up to 15 s (`bf67ee2` `[ref-repo]`). **OPEN** in part (Gap A, engineering item 15): a `GetItem` or `Query` does not look at the lease, so after a commit reported as a post-commit failure (success is answered at once, with no visibility wait) or a visibility wait that reached its 15 s bound (success answered, lease `committed`), a read may still see the earlier image. In a three-node probe that froze a query node mid-unstaging, the items were partly unstaged for about 1 s, and the call answered success on a post-commit failure after the node resumed, by which time every item was visible; no stale read after an answer was observed. In 839 waits on the three-node harness none reached the bound (median 0 ms, maximum 4 ms) `[ref-repo]`. Gap A (d) is narrowed in the revision-8 code: a `committed` lease no longer lapses after 30 s and every taker writes through a query transaction, so a read after a later plain write's success can see the transaction's image only in the cases listed under Gap A (d) (a process death in a short window, a restore that fails twice, the 24 h expiry, a mixed fleet); none has been observed | CC-04, CR-06 |

### 5. DynamoDB Streams

| # | Criterion | How the backend meets it | Evidence |
|---|---|---|---|
| 5.1 | Atomicity with data writes | Records are written in the data transaction | ST-04, upstream `test_streams.py` |
| 5.2 | Per-shard ordering | Numbers are taken before commit; `GetRecords` walks the shard in sequence order and stops at an unresolved number, which only a skip marker written after a definite failure, or a transactional read of the record after the age, resolves (see "DynamoDB Streams"), designed so that no reader passes a number whose record may still appear (implemented; the freeze hold that tests it ran twice and its gate failed both times, with 0 records resolved by a transactional read; a later run that killed the coordinating query engine with query cleanup off reached the gate in 24 of 200 trials, and 101 of the 102 `stream gap` lines in its backend log are records resolved by a transactional read; one three-node cluster, 1 s `txtimeout`, 10-put transactions; see "DynamoDB Streams") | **OPEN** until a reviewer reads the reference repository, and for the commit-point hold: its freeze runs failed the gate both times, and the run that reached it is one harness on one cluster whose harness is in the repository (`scripts/commit-point-gate/`, added in `1c44cc6` and renamed in `b66f6c7` `[ref-repo]`) only as a copy that was not rerun (see "DynamoDB Streams"). ST-03, DC-07 `[ref-repo]`, upstream `test_streams.py`; RFC-0003's stress scenario "consumer reading during concurrent writes" (RFC-0003:160, not a test in `upstream/tests/`) is covered only for gaps, by the stream reader of `scripts/txn-commitpoint-test.py` `[ref-repo]` (the three-node harness's commit-point hold: a query engine frozen 60 s, longer than the age); event types and cross-table leakage under concurrent writes are not yet tested |
| 5.3 | Account and table isolation | Shard id embeds the table id; records carry the table id and every read is scoped by it | upstream `test_cross_account_isolation.py` (one case in this file failed in the nightly baseline for a test-suite-skew reason, see 6.3; it passes against the pinned suite), `test_stream_table_reuse.py` |
| 5.4 | Correct event types | `INSERT` / `MODIFY` / `REMOVE` with images per view type; an unchanged item emits no record | ST-01, ST-05, upstream `test_streams.py` |
| 5.5 | Retention and cleanup | `idx_stream_ts` plus a delete at 24 h on every TTL sweep cycle | ST-06, ST-07 |
| 5.6 | Shard stability | In-tree: stream lineage, four shards per stream with the lineage shard id, enable and disable through `UpdateTable`, idempotent by construction since a repeat targets the same newest stream. Today: one deterministic shard per table and `UpdateTable` stream changes refused | ST-02, upstream `test_stream_table_reuse.py` (the two cases that fail today pass with lineage) |

### 6. Condition expressions, code hygiene, documentation

| # | Criterion | How the backend meets it | Evidence |
|---|---|---|---|
| 6.1 | Evaluation semantics | Delegates to `extenddb_core::expression::evaluate_condition` on the read image; no native pushdown | CR-10 to CR-13, upstream `test_conditional_writes.py`, `test_conditional_operator.py` |
| 6.2 | No hidden unused code | The crate-level `#![allow(unused_variables, unused_imports, clippy::too_many_arguments)]` of `engine.rs` and `catalog.rs` is gone, with the 3 unused imports and the 5 dead items it hid (measured 2026-11-05, removed 2026-11-24, commit `b0c272f`; `[ref-repo]`). One targeted, commented `#[allow(dead_code)]` remains, on the sidecar-format detector the proposed v3.1 → map-form data migration will call | **OPEN** until a reviewer reads the reference repository. `cargo rustc --lib -- --force-warn unused_imports --force-warn unused_variables --force-warn dead_code`: that one item |
| 6.3 | Documentation describes the system as built | Every mechanism described in this RFC is implemented and on the live code path, or is marked OPEN: rows 2.4, 3.5, 4.1, 4.3, 5.2 and 6.2 are OPEN until a reviewer reads the reference repository, and, in "Engineering items of revision 3", items 1, 2, 5, 8 and 12 have OPEN parts, item 13 is blocked on the pin and item 15 is two OPEN gaps (Gap A and Gap B, see its row, which leaves rows 4.4 and 4.5 OPEN in part); Capella is stated as unvalidated, the failover-sweep claim cites a specific nightly run, every conformance figure names its suite revision, and the scaling figures cite measured runs. Also recorded here for honesty: nightlies #46 through #58 `[ref-repo]` reported a **baseline** sweep of 908 of 913 with the same 5 non-passes every run (`test_abac.py` ×3, `test_auth_permissions.py::test_explicit_deny_all_service_operations`, `test_cross_account_isolation.py::TestStreamAccountScoping::test_shard_iterator_only_returns_owning_account_records`). Triaged 2026-11-09 as test-suite skew: the nightly's heavy lane skipped the "clone upstream at the pinned rev" stage, so the sweep ran the stale `e41f370` test checkout (913 collected) against the auth-cluster build. What the pinned `7b828b0` run of 2026-11-24 (under "Evidence") shows: the `test_auth_permissions.py` and `test_cross_account_isolation.py` cases pass, and three `test_abac.py` cases fail, all three `aws:SourceIp` loopback cases, behind Docker Desktop's bridge on the machine that ran it. Whether the nightly's three `test_abac.py` non-passes were those cases, and whether they pass on the Linux agent, is settled by the first nightly after couchbaselabs/extenddb-couchbase#237 `[ref-repo]` (merged 2026-11-24: the clone stage runs in both lanes and `scripts/sweep-under-failover.sh` refuses a checkout that does not match the Cargo pin); until then the skew triage covers two of the five, not all five | Jenkins `extenddb-couchbase-nightly` #51 console `[ref-repo]`; #237 `[ref-repo]`; the pinned run under "Evidence" |

### 7. Query and Scan

| # | Criterion | How the backend meets it | Evidence |
|---|---|---|---|
| 7.1 | Limit semantics | `Limit` becomes the storage fetch bound; the engine filters afterwards | QS-07, QS-09, QS-17, upstream `test_query_scan.py` |
| 7.2 | LastEvaluatedKey correctness | Reflects the last item read, in the base or combined schema; present iff more items exist | QS-07, QS-18, upstream `test_read_paging.py` |
| 7.3 | Parallel scan completeness | Segment membership is `SHA-256(pk_enc, sk_enc) mod TotalSegments`, shared by the scan and the `ExclusiveStartKey` check; a segment pages until exhausted | QS-16, upstream `test_query_scan.py` parallel-scan cases |
| 7.4 | Sort order | Ordering on the encoded `_xdb.sk` string equals DynamoDB order for strings (bytes), numbers (by value via the encoding), and binary (unsigned bytes); descending order is served by `ORDER BY ... DESC` on the descending twin index, and descending paging is in the tests | DT-16 to DT-18, QS-02 to QS-06 |

### 8. Multi-tenancy

| # | Criterion | How the backend meets it | Evidence |
|---|---|---|---|
| 8.1 | Account isolation | Table id per (account, table); every index and query scoped by `_xdb.tid`; stream records and sequence counters carry the table id; idempotency keys are `<account>#<token>`; catalog keyed by `account#name` | AU-19, QS-21, upstream `test_cross_account_isolation.py`, `test_idempotency_account_scope.py` |
| 8.2 | Table-name reuse | Table id is random per incarnation; shard ids, documents, and counters derive from it, and `DeleteTable` cleans up | upstream `test_stream_table_reuse.py`, TX-15, QS-19 |

### 9. Error fidelity

| # | Criterion | How the backend meets it | Evidence |
|---|---|---|---|
| 9.1 | No silent degradation | Unsupported shapes are refused explicitly; an unsatisfiable durability fails the write; failed index DDL surfaces; a partially created table is rolled back (`CreateRollback`); a cluster limit answers `LimitExceededException` | NE-04, NE-06, SM-04, SM-12 |
| 9.2 | DynamoDB error codes | Couchbase and SDK errors map to `StorageError` variants that the engine renders as DynamoDB codes; no backend-specific code reaches a client; a query-service resource limit (the memory quota, code 17016) answers 503 at a statement with the cause logged, and is an unknown outcome at `COMMIT WORK` | NE-01 to NE-03, upstream `test_auth_error_fidelity.py`, `test_expression_error_prefix.py` |

### 10. Operational correctness

| # | Criterion | How the backend meets it | Evidence |
|---|---|---|---|
| 10.1 | Background workers | TTL sweeper, reindex reconciler, and index reconciler are spawned by `CouchbaseRuntimeHooks::spawn_workers` in the one server | ST-08, ST-13, `docs/architecture.md` §6 |
| 10.2 | Cache coherence | One server per catalog: the engine's per-process key-info cache is invalidated by the server that ran the DDL, which is the only server; the placement cache is rebuilt on miss | upstream `test_cache_coherence.py`, `test_console_cache_coherence.py` |
| 10.3 | UpdateTable idempotency | GSI add is driven by catalog status so a repeat is a no-op; stream enable and disable (via stream lineage) are idempotent by construction since a repeat targets the same newest stream | upstream `test_table_operations.py`, `test_stream_table_reuse.py`, IX-07 |

### Required suites

RFC-0003 requires `devtools/run-tests --extenddb --all` to pass in CI before
acceptance: the Rust tests (`--rust`, `--rust-integration`), the Python
conformance suite (`--pytest`, `--comprehensive`) and the external suite
(`--external`). The required gate for this backend is that command with
`--backend couchbase` in the `couchbase-integration` GitHub Actions job on
`couchbase:enterprise-8.0.0`, a required check as `mongodb-integration` and
`cassandra-integration` are. The crate's own `*_live_tests.rs` run there
through `run-couchbase-tests`, together with the in-crate checks every backend
runs with its own store: `metrics_conformance`, `key_conformance`,
`snapshot_conformance` and `session_data_conformance` (added by #1523 on
`main`, 2026-11-27, `5026c891`: it stores four sessions of one role, two under
one session name and two under another, and checks that
`AuthorizationStore::fetch_session_data` returns each session's own policy,
tags and issue time by its access key; the MongoDB, PostgreSQL, Cassandra and
SQLite crates run it against their own stores, in `tests/session_data.rs` or
their own test modules, at `d4dd0ba4`; the Couchbase store's run is a step of
the port and has not been written). Until the crate is in-tree, the equivalent is the
runbook in `CONFORMANCE.md` plus `cargo test --lib`, which runs on every PR of
the reference repository as a required check, and the pytest sweeps in its
Jenkins nightly.

### Engineering items of revision 3

The items revision 3 listed as open, with their state in the reference
repository (commits on its `main`, dated 2026-11-25 UTC, are marked
`[ref-repo]`; work on the round-4 branch, which is pushed to the private
repository and not merged, keeps its commit ids and the same `[ref-repo]` mark,
round-5 work is on the branch `fix/round5` `[ref-repo]`, the revision-7 work
is the fix commit `bf67ee2` `[ref-repo]`, and each row says what ran and
what did not):

| # | Item | State |
|---|---|---|
| 1 | The lease on every plain write path, the `committing` state, the transactional escalation, the pre-commit lease check with rollback | Implemented: the first form, with a per-table `transactional` flag, in `5e8462b` `[ref-repo]`; the lease on every table, without the flag and held until the commit is visible, in `bb94b2c` `[ref-repo]`; the takeover rule (`committed` at once, `committing` only at or after `commit_by`), the token hash in the lease and the visibility wait on every staged document and every single-item commit path in `bf67ee2` `[ref-repo]` (see "Plain writes and transactions on one document"; the takeover test, refused before `commit_by` and taken over after, passed at a 1 s `txtimeout` on a `fault-hooks` build, and the three-node runs are under "Runs behind revision 7"; no run has held a `COMMIT WORK` past its `commit_by`, so the rule's assumption A1 is not tested, **OPEN**). The 24 h `committed` lease, the takeover of a marker whose `exp` has passed, the restore of a marker by a taker that commits nothing, the `committed` lease of a `ConditionCheck` or unchanged item and the `txn` flag are in the revision-8 code `[ref-repo]` (see "Corrections in revision 8" and "Runs behind revision 8"). `tests/test_txn_lease.py` `[ref-repo]` (8 tests; passed 8 of 8 on the demo stack on 2026-11-25, round-4 branch): plain updates racing transfers (balance conserved, no acknowledged update lost, transactions keep committing), the create race on a key a transaction creates, `TransactGetItems` never torn across an absent key, `PutItem`s against a read lease all acknowledged. These check answers and invariants; they do not show that a plain write inserts its lease, because a write that only read the lease would pass whenever the race is not hit. The test that would, holding a `PutItem` after its lease insert while a transaction commits on the key, is not written: the `fault-hooks` build (`tests/test_fault_hooks.py` `[ref-repo]`, hooks compiled out of release builds) holds a write after its catalog-view read, not after its lease insert. **OPEN** for that test. Three-node harness commit-point hold `[ref-repo]`: a query engine frozen 60 s under the load; run twice on the round-4 branch, the invariants passed and the gate failed both times (0 records resolved by a transactional read; counts under "DynamoDB Streams"); revision 4's counts could not be traced to a run and stay withdrawn. A later run that killed the coordinating query engine with query cleanup off reached the gate in 24 of 200 trials (see "DynamoDB Streams"). Plain-lease loop deadline: fixed in code (`a44e465` on the round-4 branch `[ref-repo]`). `take_plain_lease_opts` checks the 10 s deadline at the top of every loop iteration through a pure `deadline_passed`, so every retry branch reaches it; a KV operation already started may finish after the deadline, so the bound is about 10 s. The test covers only the pure function (the loop has no clock injection); the retry branches themselves are not run. `tests/test_txn_lease.py` passed 8 of 8 again on the final round-4 code (`7f5ae94`) and on the revision-7 fix branch, single-node demo stack `[ref-repo]` |
| 2 | The transactional read that resolves an aged stream number; `LATEST` and `AT_TIMESTAMP` no later than the first unresolved number | The read is implemented (`5e8462b` `[ref-repo]`) and was not exercised by the freeze hold, which ran twice and resolved 0 records by a transactional read; a later run that killed the coordinating query engine with cleanup off did exercise it: 101 of the 102 `stream gap` lines in its backend log are records resolved by a transactional read (see "DynamoDB Streams"). The narrower skip-marker rule (an answer to `COMMIT WORK` that is not recognised is an unknown outcome and writes no marker) is built and unit-tested only, with no dedicated test. **OPEN** for `AT_TIMESTAMP`: it is a DynamoDB Streams iterator type that `main` supports from #468 (`6aef346f`) and the pinned engine (`7b828b0`) does not have. In-tree, `first_sequence_number_at_or_after` returns the first unresolved number when one precedes the first record at or after the timestamp, because a record that commits late may carry a timestamp at or after it; that is in-tree design with no code at the pin, and its acceptance is `tests/test_streams_at_timestamp.py` on `main` once the pin moves |
| 3 | The `UpdateItem` fast path falls back above 16 sub-document operations | Implemented (`b0c272f` `[ref-repo]`), unit-tested at 8, 9 and 8 + `REMOVE` |
| 4 | `TransactGetItems` leases on every read key, absent or present, read by KV, with one 5 s deadline for acquisition and passes together plus a 3 s pass allowance (`3ffb3df` `[ref-repo]`); a `committing` lease is detected after 2 s and read transactionally inside the same deadline | Implemented (`5e8462b`, reworked in `bb94b2c`) `[ref-repo]`, `tests/test_txn_lease.py` `[ref-repo]` (passed, see item 1), including a `PutItem` that creates an absent key during `TransactGetItems` on a plain and on a stream-enabled table. Since revision 7 the leases are renewed while the passes run, each pass is bounded at 3 s, every lease is checked after the last pass, and a `committed` lease is treated like a `committing` one (`bf67ee2` `[ref-repo]`); a `fault-hooks` test that holds the read between two key reads while a writer commits passed `[ref-repo]` |
| 5 | The GSI backfill fence | Implemented (`f4f293d` `[ref-repo]`, then hardened on the round-4 branch and in `bf67ee2` `[ref-repo]`): the first backfill on the request path, `CREATING`, the fenced second pass (the freshness window, then this server's in-flight writes, counted per generation: single-item writes before their catalog-view read, `TransactWriteItems`, and the reindex reconciler's rewrites; a drain timeout leaves the index `CREATING`), the worker's pass at 75 s, which waits for the writes counted before it to drain (`38eeab5` `[ref-repo]`) and clears its mark only when the drain, the backfill and the flip all succeeded, `ACTIVE`. A backfill takes a `committed` lease, a `committing` lease at or after its `commit_by`, or a marker whose `exp` has passed, over by CAS and rewrites in a transaction; an item under a `transact_write` lease, a `plain` or `transact_get` lease held past 10 s, or a `committing` lease before its `commit_by` is skipped and the index stays `CREATING` until a later pass finds it free (the request-path backfill skips a pre-`commit_by` `committing` item at once). Measured in probes, not a guarantee: with a held `committing` lease the index went `ACTIVE` about 100 to 105 s after `UpdateTable` returned at the default `txtimeout`, and never before `commit_by` in 22 runs (19 before the request-path skip, 3 after it). If an item under a `committing` or `committed` marker never settles, the index stays `CREATING` until the marker's 24 h expiry (a failure-path bound, **OPEN**); in the code behind revision 7 a `committed` lease lapsed after 30 s and a pass then cleared it with no settle and rewrote the item by KV, which cleanup could overwrite if the unstaging was still pending, and the revision-8 code does not do that (item 15, Gap A (d), **OPEN**). Tests: `tests/test_gsi_fence.py` `[ref-repo]` (racing writers; failed 3 times in about 83 runs on the fix branch, each under heavy load on the machine; in the one failure examined, a `request_plus` scan missed 243 items that already carried the index column and returned them minutes later; no fence race was observed, and the cause, indexer visibility lag or the consistency applied on the query path, is **OPEN**, as is the earlier failure with 33,727 missing; see "Global and Local Secondary Indexes"); the held-write test, which holds a `PutItem` after its catalog-view read for the freshness window plus 3.5 s past the publish, asserts the index is still `CREATING`, and then requires the item to carry the index column (`tests/test_fault_hooks.py` `[ref-repo]`, on a `fault-hooks` build, `PutItem` only), passed on five earlier `fault-hooks` runs and in the two full runs of that file on the revision-7 fix branch; the backfill-takeover test (it needs a 1 s `txtimeout`) failed 4 of 4 in its old form from a timing fault of the test, and its rewritten form passed 3 of 3 on the final code; the reconciler held-write test is a skipped stub. The worker's drain wait, the in-flight counter, the `TransactWriteItems` guard (C2) and the reconciler's per-document key-info read (C3) are built, not unit-tested (no test touches them), with no dedicated test. Untested question, from reading the code: after a post-commit failure or a timed-out visibility wait, an insert may still be staged when its writer's in-flight guard drops; the backfill's SQL++ scan does not see it, so the fenced pass could flip `ACTIVE` without it, and the item would be missing from scans of the index until the worker's pass about 75 to 105 s later (after a clean commit this cannot happen, because the insert is unstaged before the guard drops). **OPEN** for those four, for that question, for the missed scan and for the 24 h bound |
| 6 | The 100-action, 4 MB `TransactWriteItems` on `NEW_AND_OLD_IMAGES`; the answer below the query service's `memory-quota`; the unknown-outcome answers | Implemented. On the one-node demo stack at the default `memory-quota` (0) and `EXTENDDB_DURABILITY=none` (a one-node bucket cannot run a higher level), a 100-action request of about 4 MB (100 `Put`s of about 40 KB) on a stream-enabled table with `NEW_AND_OLD_IMAGES` committed in 0.67 s; at a `memory-quota` of 1 MB the query service raised "Transaction memory (N) exceeded quota (M)" (code 17016), the backend answered 503 `ServiceUnavailable` and nothing was written (observed on the round-4 branch, 2026-11-25) `[ref-repo]`. The same error at `COMMIT WORK` is classed an unknown outcome: unit-tested only. An ambiguous `COMMIT WORK` with a token resolved to success and applied the writes once, and a same-token retry did not apply them again: passed on a `fault-hooks` build (`tests/test_fault_hooks.py` `[ref-repo]`). The `txtimeout` answer (503, nothing written) has unit tests of its mapping and a script that does not assert the 503 or that nothing was written; no live test asserts both |
| 7 | The descending twin indexes, counted in the budget, descending paging in the tests | Implemented (`f4f293d` `[ref-repo]`); `tests/test_desc_paging.py` `[ref-repo]`; `EXPLAIN` confirms the twin serves a descending Query without a sort |
| 8 | Cluster-wide scope, collection and index counting under the create lock, twins and replicas included, and the TTL index; `LimitExceededException` | Implemented (`f4f293d` `[ref-repo]`). The TTL index takes the same lock and budget at a cost of `1 + index_num_replicas`, including the rebuild of an out-of-date TTL index, which drops, re-checks existence, runs the budget check and then creates, all under the create lock (`d75f669` `[ref-repo]`, round-4 branch; coverage is a unit test of the cost arithmetic only, and the rebuild path was NOT run live, because it needs an out-of-date index; if the budget check or the create fails after the drop, the table has no TTL index until the next attempt). A TTL live check on the final round-4 code (HEAD `7f5ae94`, single-node demo stack `[ref-repo]`) enabled TTL on a fresh table and the sweeper deleted the 5 expired items and left the 4 others; the `idx_ttl` index itself was not inspected. Whether `system:indexes` lists a replica as a row of its own is not checked on a cluster with replicas, so the used count may be of definitions where the limit is of instances (**OPEN**). The measured shared-tier bound is still to be published (unresolved question 1) |
| 9 | `destroy` from the catalog; the foreign-store check; adoption by `migrate --yes`; the lock in `_default._default` | `destroy` as described under "Bucket layout": it refuses without a catalog and its version document, has no `--force`, and drops only the recorded table collections, the backend's own fixed `data` collections from one list shared with `init` (`txn_leases` included), an account scope whole only when all of it is recorded, `data` only when nothing foreign is left in it, and `catalog` last and whole, whatever else is in it (its version document is the proof of ownership) (`bf67ee2` `[ref-repo]`; revision 6 cited `f4f293d`, whose `destroy` dropped the `data` scope whole, whatever it held, with or without a catalog, and every recorded per-account scope whole; see "Corrections in revision 7"). Unit tests of the decision; `tests/test_destroy_lifecycle.py` passed 3 of 3 on throwaway buckets, and, on an earlier commit of the fix branch, a bucket with a foreign `data` collection and no catalog was refused with the collection left in place `[ref-repo]`. The index ownership test (keyspace and generated name) gates the descending twins made at server start and the base-index migration. Adoption and the lock location are the in-tree migrations module |
| 10 | CAS exhaustion answers 503; the `docs/differences-from-dynamodb.md` rows | The out-of-tree loops already answered 503 (`cas_contended`); revision 3's text was wrong. The rows come with the implementation PR, with the hot-key observation under Drawbacks |
| 11 | The hashed-key read compares the stored encoded keys; a partition key containing `\|S#` in the separator-collision test | Implemented (`b0c272f` `[ref-repo]`) |
| 12 | The lease cost and the hot-key refusal counts | **OPEN** in part: the YCSB run and the refusal counts have not been run. The per-write cost was measured on the three-node harness at `durability = majority` (see "Performance characteristics": about 1 ms on the sequential median; with 8 threads about 26% less throughput in the median run and about 12% less on the mean of three, with run-to-run spread as large as the difference). The performance cluster's YCSB workload A with the lease on every table, and the refusal counts (plain writes acknowledged, `TransactionConflictException` and 503, with the transaction side split the same way), have not been run. `scripts/txn-commitpoint-test.py` `[ref-repo]` prints the plain writers' answers, but its transaction side merges 503 into cancellations and a run that includes the freeze is not a steady state, so a run without a freeze and with the split counters is needed. RFC-0003 4.1, 4.3 and 4.4 are reported against those counts when they exist |
| 13 | `tests/test_gsi_multi_range_query.py` on `main` (64 tests collected at `f49c5f82` and on `main`) against the per-part columns, with `couchbase` not in `FIRST_RANGE_ONLY_BACKENDS` (defined in both `tests/test_gsi_multi_range_query.py` and `tests/test_fgac_leading_keys.py`) | **OPEN**, blocked on the pin: the engine at `7b828b0` predates `f49c5f82` (which adds `resolve_multipart_with`) and refuses a multi-condition Query on a one-HASH, several-RANGE GSI before the backend sees it. Done when the pin is at or after `f49c5f82`, the suite gives 63 passed, 1 skipped and 0 failed out of 64 on the three-node harness `[ref-repo]` (its `TestFirstRangeOnlyBackends` case skips itself on a backend that serves every RANGE attribute), and the engine revision and the count are recorded here |
| 14 | The lint item 6.2 | Done (`b0c272f` `[ref-repo]`) |
| 15 | Gap A: the visibility wait covers every commit path. Gap B: the token read after an unknown outcome sees a committed token | **OPEN**. **Gap A (visibility).** In the revision-8 code (`fix/round6`, see "Corrections in revision 8" `[ref-repo]`) a `TransactWriteItems` deletes the lease of an item whose body changed only once a KV read shows every staged document (a put, a create, a replace, a delete, and the idempotency token) as committed, within 15 s; it keeps a `committed` lease on a `ConditionCheck` item and on an item whose image the commit did not change (see (e)). A successful `COMMIT WORK` answers only after every unstaging write succeeded (an unstaging failure is a post-commit failure, 17018), so on a clean commit that read is a check, not the guard; this rests on reading the source of the transaction library the query service uses and on the assumption that the query service answers only after that library's commit callback, which was not verified at the query service itself and is not taken from Couchbase documentation; every probe here is consistent with it. Past 15 s, or on a post-commit failure, it answers success and rewrites the leases `committed`; on a post-commit failure it answers at once, with no visibility wait. The next taker takes a `committed` lease over at once after waiting up to 2 s for the item to settle. The three single-item commit paths that revision 6 named (the escalated plain write, every single-item write on a stream-enabled table, and a background rewrite that took a lease over through `replace_at_cas`) now mark their lease `committing` before `COMMIT WORK` and release it only on a definite "not committed" or a commit a KV read shows; an unknown outcome keeps it `committing`. That closes the parts of Gap A that revision 6 listed for rows 4.4 and 4.5 except the failure paths, which stay **OPEN**: (a) a `GetItem` or `Query` does not look at the lease, so after a commit reported as a post-commit failure (no wait at all) or a wait that reached its 15 s bound, a read can still see the earlier image; what the client sees is a stale `GetItem` or `Query` after a success (row 4.5). (b) After either of those, the next writer of an item takes the `committed` lease over without being able to tell whether the item is unstaged (for a `ConditionCheck` item, which restages its identical image, no comparison can tell), and writes through a query-service transaction, which Couchbase's write-write conflict check orders after the committed one; that ordering is not tested. While the item's lease is live, a plain KV write from ExtendDB does not land on a staged item: before the commit point the lease refuses it, after a successful commit nothing is staged (on the assumption above), and while a `committed` lease is live the write is escalated as in (b) (a single-node probe on the fix branch at `durability = none`, 800 rounds of a `ConditionCheck` followed at once by a `PutItem` on the same item and a run with a concurrent writer, lost no acknowledged write `[ref-repo]`; that probe cannot reach the failure paths). (c) After either failure, an insert still staged can be missed by a GSI backfill's scan until the worker's next pass (engineering item 5). (d) In the code behind revision 7 the `committed` lease lapsed 30 s after it was written (45 s after `COMMIT WORK` returned on the timed-out-wait arm), and the next plain write on a table without a stream, or a background rewrite, cleared it with no settle and made a plain KV write onto a document that might still carry the staged mutation, which the cleanup that completes the unstaging can overwrite. The revision-8 code removes that route: a `committed` lease expires after 24 h like a `committing` one, a marker whose `exp` has passed but that is still in the bucket is taken over like a live one, and every taker writes through a query-service transaction, which Couchbase orders after the committed one ((b), untested); none clears a marker and then writes by KV. A single-node run on the revision-8 code found the `committed` marker still present 35 s after it was written, the next `PutItem` taking it over and running as a query transaction, and the lease cleared afterwards `[ref-repo]`. What stays **OPEN**: (i) a server process that dies, or a runtime that shuts down, between a taker's takeover and its marking its own lease `committing`: until that mark the taker's lease has only its short expiry (the transaction-lease expiry for a `TransactWriteItems`, the single-write expiry for a plain write), so the next writer finds an expired lease, clears it and writes by KV while the original document may still be staged (the window is the duration of one write; a panic of the detached section has the same effect, because the restore does not run); (ii) a restore that fails twice in a row (it retries once and logs at warn); (iii) the 24 h expiry: once a marker has expired and been removed, a writer finds no lease and writes by KV, and Couchbase gives no bound for cleanup after a node failure (no unstaging of that length is known to us); (iv) a mixed fleet: a binary without these changes that takes a new marker over deletes it afterwards. No run has produced unstaging that stays pending, and the overwrite itself is not reachable with the existing fault hooks, so (d) is closed by design, not by a reproduction. The cost: while an unstaging is stuck, every writer of the item is refused for as long as the marker lives, up to 24 h (a plain write answers 503, a `TransactWriteItems` cancels with `TransactionConflict`, a background rewrite skips the item, an index backfill leaves the index `CREATING`); the code behind revision 7 refused them for 30 s. A way to close (i) and (ii): write the takeover lease with the 24 h expiry and the original marker in it. (e) Closed in the revision-8 code. In the code behind revision 7 a successful `COMMIT WORK` deleted a `ConditionCheck` item's lease with no check, because no body comparison can show that item unstaged (`expected_bodies` leaves out a `check` operation; the arm that resolves an unknown outcome by the token kept the leases `committed` when the transaction had a `ConditionCheck`, the successful arm did not). Now the lease of a `ConditionCheck` item that has no mutation on the same key stays `committed` after a clean commit, as it did on the token arm, and so does the lease of an item whose put, update or delete in a `TransactWriteItems` leaves its image unchanged (a put of an identical image, an update to the same value, a delete of an absent item); a single-item write (an escalated plain write, or one on a stream-enabled table) whose staged image equals the pinned image keeps its lease `committed` too (`e2fa27f`, by the narrower rule in "Corrections in revision 8" (B): numbers compare by value within a relative 1e-12; N `"2.0"` over `"2"` is a no-op that commits nothing, so it is not such a case, and it is a safety rule that errs toward keeping the marker, not a fix of a common case); the next writer takes the marker over and writes through a query-service transaction. An absence check stages nothing and its lease is deleted. An image that cannot be read before the commit counts as unchanged, the safe side. The premise that `COMMIT WORK` answers only after the unstaging is not from Couchbase's documentation: the [transactions page](https://docs.couchbase.com/server/current/learn/data/transactions.html) calls the commit eventually consistent for KV reads, and, as the reviewer reads the SDK documentation, the SDK can report a success with `unstaging_complete` false (the transactions-page statement was checked on 2026-12-01; the SDK statement is the reviewer's reading and was not found on the error-handling page that was cited for it, so it is not cited here). That premise no longer decides the lease of such an item. The cost is the first plain write after such a commit (a median of 12.2 ms on the quiet run, 11.9 ms in an earlier one, against 5.0 to 5.1 ms on a table without a stream, three nodes) and one extra parallel KV read per mutation action and attempt. Measured on the three-node harness `[ref-repo]`: 839 visibility waits, median 0 ms, p99 2 ms, maximum 4 ms, none reached the bound. The wait compares bodies by value; an earlier form compared them exactly and, on about 5 to 15% of commits, waited the full 15 s for the token document, likely because the stored token's computed timestamp did not compare equal, before the fix that compares the token by its string fields (not directly observed: no timeout has recurred to show the differing field). Gap A closes when a read checks the lease (or the success, a post-commit failure included, waits until the commit is visible), the ordering in (b) is tested, the windows of (d) are closed, with a harness that keeps a document staged past the commit point (the kill harness of "DynamoDB Streams" is one). (e) is closed in the revision-8 code. **Gap B (token read).** The unknown-outcome arm of `TransactWriteItems` is fixed: it reads the token with `txn_peek` (`3231463` `[ref-repo]`), present with the request's fingerprint means committed, and anything else (absent, another fingerprint, a read failure) answers 500 with the leases kept; the decision is unit-tested, the staged-token case is not tested end to end. **OPEN** for the retry path: three token reads are still outside a transaction, the pre-check and the `Exists` arm (SQL++ `USE KEYS` fetches) and the poll while a foreign lease is held under the same token (a KV get, every 50 ms), and each can miss a committed token that is not yet unstaged. From the code, not a run: a miss sends the request on to stage again, its in-transaction token create meets `Exists`, which retries until its 1.5 s deadline and answers a retryable `TransactionConflict` instead of a replay; the writes are not applied twice provided a query transaction's insert sees a committed, not yet unstaged, token as existing, which is not tested. Gap B leaves row 3.3 **OPEN** in part (the mapping to row 3.3 is this revision's reading) and closes when all three of the retry path's token reads use a transactional read. **What was probed.** On the single-node demo stack (Couchbase Server 8.0.0, build 3777, read from the running stack on 2026-11-30; revision 6 said 8.0.4, which was wrong), two probes `[ref-repo]` found that a document mutated in an open query transaction shows no transaction xattr (`$XTOC` empty, `txn` and `_txn` absent); a KV read and an out-of-transaction `SELECT` see the old body; and the commit was visible at the first sample, 1 to 4 ms after `COMMIT WORK` returned. On the three-node harness (Couchbase 8.0.0, `durability = majority`) a probe polling every 5 ms during 40 transactions of 50 items `[ref-repo]` saw, before the writer's call returned, a partial state by `SELECT` in 40 of 40 and by KV in 33 of 40 (unstaging took a median of 18 ms, at most 36 ms, by `SELECT`); after the call returned, KV, `SELECT` and the call's answer never disagreed (0 of 40). A query engine frozen 40 ms after the commit was sent left a partial state for about 1 s, after which another node completed the unstaging while the engine stayed frozen, and the call answered success after the engine resumed. So the window the transactions documentation describes exists during unstaging; it was not seen after a successful answer, and a node failure after the commit point that lasts longer than about 1 s was not tested; this does not show that the window cannot outlast an answer |

Two `init` fixes came out of the three-node harness and are in `f4f293d` `[ref-repo]`:
the base index's twin was created before the collection existed on a fresh
cluster (a regression of item 7), and the idempotent DDL of `init` now
retries while a scope or collection created through one query node
propagates to another's manifest, a pre-existing multi-node race.

## Drawbacks

- **A query-service dependency for transactions and scans.** Every cluster needs
  Index and Query nodes, and transactional latency is bounded by query-service
  round trips rather than KV. If the Rust SDK gains native KV transactions, the
  transaction path should move (see Alternatives); the query path for Scan is
  inherent.
- **Shared-collection default.** Many tables in one collection make `_xdb.tid`
  scoping a correctness invariant every index and query must honor; a missed
  filter is a cross-table leak. The storage-invariant lint and the isolation
  ladder mitigate; the risk is structural. The tier's index-bearing tables are
  bounded by the cluster index limit.
- **Reserved key and sidecar.** `_xdb` is visible to Couchbase-side consumers,
  and sets, binary, and wide numbers are only faithful through the sidecar.
  External writes that drop `_xdb` leave indexes stale until the reconciler
  adopts them; native expiry bypasses streams. Both footguns are documented.
- **A Couchbase-side write during a transaction.** ExtendDB's own writers
  exclude each other through the lease, but a write from the Couchbase side
  (SQL++, Eventing, Mobile, XDCR) takes no lease. Couchbase's transactions
  documentation says a non-transactional write to a document while a transaction
  that involves it is in progress can interfere with the transaction's updates,
  or be overwritten: the write can be overwritten by the
  transaction's commit, or the transaction's update can be disturbed. An
  operator who writes from both sides to the same items should know that such a
  write can be lost.
- **A real port, not a copy.** The backend is validated against `v0.1.x`;
  adopting the migrations framework, the key ring, stream lineage and the
  engine-owned backup path is new code whose correctness is re-proven in-tree.
- **No table snapshot.** `CreateBackup` is consistent per item, not at an
  instant, as on Cassandra.
- **One server per catalog.** The out-of-tree multi-instance API tier is not
  part of this RFC; throughput is bounded by one instance until the follow-up
  RFC.
- **The lease on every table.** A plain write takes the item's lease: an insert
  before the write, then a read and a remove after it, three KV operations
  around the write instead of one; the insert and the remove carry the
  backend's durability level. There is no per-table flag and no way to turn
  the lease off. Measured on a three-node harness at `durability = majority`,
  it added about 1 ms to the sequential median; with 8 threads the median run
  gave about 26% less throughput and the mean of three runs about 12% less,
  with run-to-run spread as large as the difference (see "Performance
  characteristics"). Under a
  sustained transaction firehose on one item, plain writes to that item are
  refused with `TransactionConflictException` while a transaction holds the
  item's lease, which on a hot key can be most of the time. No count is quoted:
  the figures of revision 4 (acknowledged writes against refusals in one harness
  run) could not be traced to a run and are withdrawn. A harness run does not
  separate a refusal by a transaction that goes on to commit from one by a
  transaction that was cancelled and has not yet released its lease, and
  DynamoDB has not been measured under the same load, so this describes this
  backend's behaviour and claims no parity with DynamoDB's priority for the
  transaction. A client that mixes the two on a hot key will see it.
- **Maintenance burden.** ~24k non-test lines of backend plus QE harness, Helm,
  and runbooks owned by the Couchbase team; trait changes upstream require a
  coordinated update, as RFC-0002 anticipates.
- **Known constraint: query prepared statements are off by default
  (couchbaselabs/extenddb-couchbase#194 `[ref-repo]`).** The Couchbase Rust SDK's query core
  (1.0.2, still present in 1.1.x) retries a stale prepared-statement name
  forever after the query service restarts (rebalance, failover, node restart,
  online upgrade), so every Query and Scan hangs until the process restarts
  while KV stays healthy. The backend therefore runs its parameterized
  data-plane statements ad-hoc unless `prepared_queries` is set, trading plan
  caching for topology-change safety. This is an SDK fix Couchbase can drive;
  until it lands, prepared statements stay opt-in for controlled runs only.
- **Known constraint: no in-place rollback past two format edges.** Once a v3.2
  build has served a bucket holding any set, binary, or wide-number item, a
  pre-v3.2 build misreads the map-form sidecar (a set comes back as a list,
  binary as a base64 string) with a green KV health check; and the auth-cluster
  build refuses to serve without the resource-tag migration row that only
  `migrate` or `init` writes. Both are restore-from-backup rollbacks, documented
  in `docs/runbooks/storage-format.md`. Pre-1.0 there are no released versions,
  so these are forward-only steps in practice, but they are real.

## Alternatives

- **DynamoDB-JSON envelope (v1) or `item`-wrapped (v2) storage.** Simpler
  encoders, exact by construction, but the data is opaque to every Couchbase
  service and tool; rejected in favor of native JSON after both were built and
  measured. Both remain readable.
- **A Java transaction sidecar** using the Couchbase Java SDK's KV transactions.
  Built, hardened, then removed: a per-op plaintext HTTP hop with its own
  credentials and a livelock mode. The query-service path is pure Rust and
  survives node failover.
- **Native Couchbase expiry for TTL** and **Eventing or DCP for Streams.**
  Rejected because neither honors the DynamoDB stream contract (a `REMOVE`
  record with the `Service` identity, monotonic sequence within a shard).
- **Holding stream records back until commit (`stream_pending`, migration 7).**
  `main`'s PostgreSQL answer. On Couchbase the record and its number would still
  be staged until unstaging, so the reader-side stop at an unresolved number is
  needed anyway and makes the pending collection redundant.
- **A write fence for table snapshots.** Rejected: DynamoDB backups do not
  affect writes.
- **One collection per table by default.** Cleaner isolation and `DeleteTable`
  as a drop, but a hard ~1000-collection budget caps table count; kept as an
  opt-in tier instead.
- **Do it upstream, in `crates/storage-couchbase/`, from day one.** That is the
  proposed end state; the out-of-tree start let the backend reach conformance
  while the `Storage` trait was still moving at v0.1.x.
- **Do nothing.** Teams that run DynamoDB in AWS regions and Couchbase
  elsewhere keep maintaining two application stacks and two data access
  layers.

## Unresolved questions

The eight questions of revision 1 were answered in the review on #1184 and the
answers are adopted above: phased landing with complete traits per PR (1);
vector search out until it passes every vector test (2); no trait change and
no eventual mode (3); four shards (4); Couchbase 8.0 with the edition named
(5); one server per catalog (6); replication as its own RFC (7); `Unsupported`
snapshots (8). What remains:

1. **Shared-tier bound.** The measured number of index-bearing tables the
   shared tier supports under the 10,000-index cluster limit now that every
   index has a descending twin, and whether the README row should recommend
   tier 2 above some table count.
2. **Community Edition.** Whether a Community Edition run belongs in CI before
   the README row can say more than "untested".
3. **The lease on every table.** The `transactional` flag of revision 4 is gone:
   a plain write that read the flag as unset could land while the first
   transaction committed the same key, and that race cannot be fenced from the
   backend alone, so every plain write takes the item's lease. The cost is a
   lease insert, read and remove (three KV operations, two of them durable)
   around each write. Whether the maintainers accept that on every table, or
   want an opt-out for tables that never see a transaction (which would need
   the fence the flag lacked), is the question. Measured on a three-node
   harness at `durability = majority` on a bucket with one replica: about 1 ms
   on the sequential median; with 8 threads about 26% less throughput in the
   median run and about 12% less on the mean of three, with run-to-run spread
   as large as the difference (see "Performance characteristics"). The
   one-node figure of revision 4 predates the lease on every table and is
   withdrawn, and the performance cluster's YCSB workload A with the lease on
   every table has not been run.

## Prior art

- ExtendDB's reference PostgreSQL backend and the
  [MongoDB backend RFC](https://github.com/ExtendDB/extenddb/blob/main/docs/rfcs/0000-mongodb-backend.md):
  this design keeps the same explicit-stream-record and inline-GSI philosophy but
  derives index keys into the item instead of per-index collections, and uses
  server-side transactions over a query service rather than driver sessions.
- The upstream [Cassandra backend draft](https://github.com/ExtendDB/extenddb/blob/main/docs/rfcs/draft-cassandra-backend.md).
  The `Unsupported` table snapshot this backend adopts is
  `crates/storage-cassandra/src/snapshot_engine.rs`, and the ledger-after-body
  migration pattern is ADR-0023 decision 2.
- Couchbase's own order-preserving key encodings in its DynamoDB-compatible
  predecessor prototypes, and **Couchbase Converge for MongoDB Workloads** (the
  MongoDB-wire proxy), which stores a per-field type envelope in every document;
  the sidecar approach here was chosen precisely to avoid an envelope so the
  stored document stays plain JSON.
- DynamoDB's documented contracts for Streams sequence numbers, the 400 KB item
  limit, the TTL five-year floor, and the 38-digit number range, each of which
  surfaced as a QE finding and is now enforced.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](../../LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
