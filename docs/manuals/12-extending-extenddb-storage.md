---
description: "The storage trait and what a new backend implements."
---

# Extending ExtendDB Storage

> See [NOTICE](https://github.com/ExtendDB/extenddb/blob/main/docs/NOTICE.md) for important disclaimers.

## Introduction

ExtendDB uses a fully trait-based storage abstraction. The default backend is PostgreSQL, implemented in the `storage-postgres` crate. This document explains the storage architecture, lists every trait a new backend must implement, and provides guidance for adding a new storage backend.

As of v0.0.81, the server crate has **no direct PostgreSQL dependencies**. All database access goes through traits defined in the `storage` and `auth` crates. PostgreSQL-specific code lives exclusively in `storage-postgres` and the `bin` crate's wiring layer.

## Architecture Overview

ExtendDB is organized as a Cargo workspace with seven crates:

```
bin              → CLI entry point (init, serve, stop, migrate, manage, etc.)
server           → HTTP layer (axum), console, management API (no database dependency)
engine           → DynamoDB operation logic (pure business rules, no DB access)
core             → Types, expressions, validation (sync, no async runtime)
auth             → SigV4 verification, policy evaluation (trait-based credential store)
storage          → Trait definitions and backend-agnostic utilities (ARN construction, key parsing)
storage-postgres → PostgreSQL implementation of all storage traits
```

The key architectural principle: neither the `engine` nor the `server` crate touches any database directly. They receive trait objects and call their methods. The `storage` crate defines these traits with no database dependencies, and provides backend-agnostic utilities in `storage::util` (ARN construction, partition/sort key parsing, netstring encoding) that any backend can reuse. The `storage-postgres` crate implements the traits. The `bin` crate is the wiring layer that creates concrete PostgreSQL stores and passes them to the server.

## Trait Overview

A new backend must implement **13 storage traits** plus the `CredentialStore` trait from the `auth` crate:

**DynamoDB data path** (defined in `crates/storage/src/lib.rs`):
1. `TableEngine`: table lifecycle
2. `DataEngine`: item CRUD, query, scan, transactions
3. `MetadataEngine`: TTL, tags, table statistics
4. `StreamEngine`: DynamoDB Streams
5. `WorkerStore`: background worker operations (GSI propagation, TTL cleanup)

**Management and operational** (defined in `crates/storage/src/`):
6. `ManagementStore`: IAM CRUD (users, groups, roles, policies, access keys, accounts)
7. `AdminStore`: admin user management
8. `SettingsStore`: runtime settings
9. `MetricsStore`: historical metrics persistence and query
10. `RateLimitStore`: login rate limiting per user and source address
11. `AuthorizationStore`: policy lookups for authorization decisions
12. `BackupEngine`: backup and restore operations
13. `Bootstrapper`: database initialization, destruction, migration, verification

**Additionally**, the `auth` crate defines:
14. `CredentialStore`: access key and session credential lookup for SigV4 verification

A binary is built for one backend, which its `main` installs with `extenddb_storage::set_backend` (see Step 6). The `RuntimeHooks` trait allows backends to spawn backend-specific workers (PostgreSQL spawns 7).

## DynamoDB Data Path Traits

These are defined in `crates/storage/src/lib.rs`.

### TableEngine

Table lifecycle operations:

| Method | Purpose |
|--------|---------|
| `create_table` | Create a table with key schema, attribute definitions, optional GSIs/LSIs |
| `delete_table` | Delete a table and all its data |
| `describe_table` | Return full table metadata (status, key schema, indexes, size, item count) |
| `list_tables` | Paginated list of table names for an account |
| `update_table` | Modify billing mode, throughput, deletion protection |
| `table_key_info` | Lightweight metadata fetch (key schema, attribute definitions) for data ops |
| `index_info` | Fetch metadata for a specific secondary index |

Key design decisions:
- Tables have a lifecycle: CREATING → ACTIVE → DELETING → (gone). The `control_plane_delay_seconds` setting controls how long tables stay in CREATING before becoming ACTIVE. It also controls how long an ACTIVE table reports UPDATING after an `update_table` for which `enters_updating` is true against the stored values. For that, `update_table` keeps the stored status ACTIVE and writes the end of that time to `status_transition_at`. In the same transaction, row lock or conditional write, it refuses a request for which `changes_capacity` is true while the stored end is ahead, with `capacity_change_in_window`, and its answer goes through `answer_status`. The description gets its status from `reported_status`. These functions are in `extenddb_storage::util`.
- Tables are scoped by `account_id`. Multi-tenancy is a first-class concern.
- GSI creation can be asynchronous (CREATING → ACTIVE) with a configurable propagation delay.

### DataEngine

Item CRUD, query, scan, and transaction operations:

| Method | Purpose |
|--------|---------|
| `put_item` | Write/replace an item, with optional condition expression and stream capture |
| `get_item` | Read a single item by primary key |
| `delete_item` | Delete an item by primary key, with optional condition and stream capture |
| `update_item` | Upsert with update expressions (SET, REMOVE, ADD, DELETE) |
| `query` | Query by partition key with optional sort key condition, pagination, index routing |
| `scan` | Full table/index scan with pagination and parallel scan segments |
| `transact_get_items` | Multi-item consistent read (serializable isolation) |
| `transact_write_items` | Multi-item atomic write with conditions and idempotency tokens |
| `cleanup_expired_idempotency_tokens` | Garbage-collect old idempotency tokens |

Key design decisions:
- **Condition expressions** are evaluated inside the storage transaction. The engine parses and compiles expressions; the storage layer receives an AST (`Expr`) and evaluates it against the existing item within the same transaction that performs the write. Condition checks and writes must be atomic, so the evaluation cannot move outside the transaction.
- **Stream capture** is passed as `Option<&StreamCapture>`. When present, the stream record must be written in the same transaction as the data write.
- **Idempotency tokens** for `TransactWriteItems` must be checked and stored atomically with the writes, and must be scoped per account: a `ClientRequestToken` is unique per account in DynamoDB, not globally, so the store must key on `(account_id, token)`. Keying on the token alone lets the same token value from two accounts collide (one account's transaction wrongly replayed or rejected against another's). The `token` of `IdempotencyKey` is the stored form the engine builds: each `\` doubled and each U+0000 written `\0`, so it holds no U+0000. Store and compare it as given.
- **Lock order in `transact_write_items`**: a backend that takes blocking row locks must lock a transaction's items in one global order, so two write transactions cannot deadlock on each other. The PostgreSQL backend runs the ops sorted by table ID and key and keeps the results in request order. When the database still aborts a transaction to break a conflict (a deadlock or a serialization failure), return `StorageError::TransactionCanceled`, never an internal error. Put the `TransactionConflict` reason on the item whose statement hit the abort and `None` on the others. When the abort cannot be tied to one item (for example, it comes at commit), mark every item `TransactionConflict`.
- **Missing items in `transact_write_items`**: a ConditionCheck or Delete that finds no item still depends on that item staying absent until commit. A lock on rows alone does not cover this, and two transactions that each check an item the other creates can then both commit (write skew). The PostgreSQL backend inserts the missing key and deletes it again in the same transaction, so any concurrent insert of the key waits for the transaction to end.
- **Items** are `BTreeMap<String, AttributeValue>`. A new backend must handle the full `AttributeValue` type (S, N, B, SS, NS, BS, L, M, BOOL, NULL).
- **Query** must support forward/reverse sort order, exclusive start key pagination, and routing to secondary index storage.
- **Parallel scan** uses `segment` and `total_segments` to partition the keyspace.
- **Errors**: return the named `StorageError` variant for every condition the engine maps (`TableNotFound`, `ConditionFailed`, `TransactionCanceled`, `Validation`, `Unsupported`, `Transient` and the rest). The engine chooses the error class the client gets, passes on the message of `Validation`, `NoOpUpdate`, `Unsupported`, `IndexesInUse`, `LimitExceeded`, `BackupInUse` and `TransactionConflict`, the message of `TableNotFound` in the backup and streams mappings and of `TableAlreadyExists` and `TableNotActive` in the backup mapping, and the cancellation reasons of `TransactionCanceled` as the backend wrote them, and redacts anything it does not recognise behind a fixed `InternalServerError`. When the backend can classify its own failure into a service error class with a message of its own (a hosted database reporting a documented unavailability or capacity condition), return `StorageError::Service(DynamoDbError)`: the engine passes it to the client with its variant and message unchanged and does not log it as a storage fault (a conditional check error carries its item only when the request asked for `ALL_OLD`, as with the engine's own). On `BatchGetItem` and `BatchWriteItem` the engine holds back a throttle error for one entry and returns the entry as unprocessed for the client to send again; the [storage design](../design/04-component-storage.md#error-types) states the rule this puts on a backend's writes. Every message the backend writes in these variants crosses the wire verbatim, so it must be service-shaped text with no driver output, host names, connection strings or credentials. A failure the backend cannot classify stays `Internal`.
- **Read options**: `get_item`, `query` and `scan` take a `ReadOptions` value as their last parameter, and so do `query_rows` and `scan_rows`, whose default bodies pass it to `query` and `scan`. Its `consistent_read` field is always `false` for a read through a global secondary index (the engine refuses `ConsistentRead: true` on a GSI before storage is called). The `ReadOptions` documentation in `crates/storage/src/lib.rs` lists the value the engine passes on each read. The contract is what the read returns: with `true` the read reflects every write acknowledged before it started; with `false` it may miss recently acknowledged writes. A backend that serves every read from the copy that took the write meets both by ignoring the value, which is what the SQLite and PostgreSQL backends do today, and the MongoDB backend on a replica-set connection (a direct connection keeps reading a member that stepped down); the Cassandra backend reads and writes at `LOCAL_QUORUM`, levels that intersect, so it meets both the same way (ADR-0024, Consequences). A backend with followers can serve `false` from a follower (a `secondaryPreferred` read on MongoDB, a streaming replica on PostgreSQL); a quorum backend needs read and write levels that intersect for `true`. The struct is `#[non_exhaustive]`; build one with `ReadOptions::new(consistent_read)` or `ReadOptions::default()`, which a field added later will not break.

### MetadataEngine

TTL, tags, and table statistics:

| Method | Purpose |
|--------|---------|
| `describe_ttl` | Get TTL configuration for a table |
| `update_ttl` | Enable/disable TTL on a table attribute. A disable applies only while TTL is on for `attribute_name`; when the table is `ACTIVE` or `DELETING` and the state differs, return `StorageError::ConditionFailed`, and the engine reads the state again and answers the request as if it had arrived second. An enable has no condition. Two enables that both pass the first read both succeed, and the last write is in force. DynamoDB let both succeed in 7 of 13 measured rounds |
| `find_expired_items` | Find items with expired TTL attribute (for background deletion) |
| `tag_resource` | Add/overwrite tags on a resource ARN |
| `untag_resource` | Remove tags by key |
| `list_tags` | List all tags for a resource ARN |
| `tables_with_ttl` | List tables with TTL enabled (single account) |
| `all_tables_with_ttl` | List tables with TTL enabled (all accounts) |
| `refresh_table_size` | Recompute and store table size and item count |
| `list_active_table_names` | List active table names (single account) |
| `all_active_tables` | List active tables (all accounts) |

Key design decisions:
- TTL deletion is a background process. The engine calls `find_expired_items` periodically, then deletes each item via `DataEngine::delete_item` (which handles index sync and stream capture).
- Tags are stored by ARN string.
- Table size refresh is a background operation that counts rows and sums sizes.

### StreamEngine

DynamoDB Streams support:

| Method | Purpose |
|--------|---------|
| `write_stream_record` | Write a stream record (called within data write transaction) |
| `get_stream_records` | Read records from a shard after a sequence number |
| `describe_stream` | Describe a stream (shards, status, view type) |
| `list_streams` | List streams, optionally filtered by table |
| `cleanup_expired_stream_records` | Delete records older than retention period |
| `assign_shard` | Hash-assign a partition key to a shard |
| `next_sequence_number` | Generate the next sequence number for a shard |
| `validate_shard` | Verify a shard exists for a given stream ARN; return its `EndingSequenceNumber` (`None` while open) |
| `latest_sequence_number` | Get the latest sequence number in a shard |

Key design decisions:
- Stream records are written atomically with data writes (same transaction).
- Shards are hash-assigned based on partition key.
- Sequence numbers must be monotonically increasing within a shard.
- The retention period is configurable (default 24 hours).

### WorkerStore

Background worker operations:

| Method | Purpose |
|--------|---------|
| `activate_pending_tables` | Transition tables from CREATING to ACTIVE after delay |
| `activate_pending_gsis` | Transition GSIs from CREATING to ACTIVE after delay |
| `process_gsi_queue` | Process queued GSI index writes |

## Management and Operational Traits

### ManagementStore

Defined in `crates/storage/src/management_store/mod.rs`. Covers all IAM CRUD operations:

| Method | Purpose |
|--------|---------|
| `create_account` / `delete_account` / `list_accounts` | Account lifecycle |
| `create_user` / `delete_user` / `list_users` / `get_user` | IAM user CRUD |
| `create_group` / `delete_group` / `list_groups` / `get_group` | IAM group CRUD |
| `create_role` / `delete_role` / `list_roles` / `get_role` | IAM role CRUD |
| `create_policy` / `delete_policy` / `list_policies` / `get_policy` | IAM policy CRUD |
| `create_access_key` / `delete_access_key` / `list_access_keys` | Access key management |
| `add_user_to_group` / `remove_user_from_group` / `list_group_members` | Group membership |
| `attach_user_policy` / `detach_user_policy` / `list_user_attached_policies` | User policy attachment |
| `attach_group_policy` / `detach_group_policy` / `list_group_attached_policies` | Group policy attachment |
| `attach_role_policy` / `detach_role_policy` / `list_role_attached_policies` | Role policy attachment |
| `set_permissions_boundary` / `delete_permissions_boundary` | Permissions boundaries |
| `create_session` / `get_session` | STS AssumeRole session management |
| `get_account_summary` | Account summary (user/group/role/policy counts) |

Key design decisions:
- Deleting an account, user, group or role must remove everything it owns, and creating one must remove what an older delete left under its name or id (see [CASCADE Semantics](#cascade-semantics)).
- Access key secrets are encrypted (AES-256-GCM) before storage.
- Sessions have expiration enforcement.

### AdminStore

Defined in `crates/storage/src/management_store/mod.rs`. Admin user management (separate from IAM users):

| Method | Purpose |
|--------|---------|
| `create_admin` | Create an admin user with password hash |
| `delete_admin` | Delete an admin user |
| `list_admins` | List all admin users |
| `verify_admin` | Verify admin credentials |
| `change_admin_password` | Update admin password hash |

### SettingsStore

Defined in `crates/storage/src/management_store/mod.rs`. Runtime settings that can change without restart:

| Method | Purpose |
|--------|---------|
| `get_setting` | Read a single setting value |
| `set_setting` | Write a setting value |
| `list_settings` | List all settings |

### MetricsStore

Defined in `crates/storage/src/management_store/mod.rs`. Historical metrics persistence:

| Method | Purpose |
|--------|---------|
| `insert_metrics` | Insert a batch of one-minute rows, each with the account it was recorded for (none for a metric of the whole deployment) |
| `query_metrics` | Query rows by time range, filtered by `MetricsFilter`: account, table name and metric |
| `prune_metrics` | Delete rows older than the retention period |

Two accounts' rows for a table of the same name must never be read back as one: a store that adds rows of one key together keeps the account in the key. `extenddb_storage::metrics_conformance::run` (feature `test-util`) checks a store against a migrated catalog.

### RateLimitStore

Defined in `crates/storage/src/management_store/mod.rs`. Login rate limiting:

| Method | Purpose |
|--------|---------|
| `count_principal_failures` | Count recent failed attempts for one principal from one source address |
| `count_ip_failures` | Count recent failed attempts from one source address, over all principals |
| `record_failed_login` | Record a failed login attempt with its source address, under `login_principal::stored_principal` of the principal, never its text (as `count_principal_failures` and the user and account deletes) |
| `cleanup_old_attempts` | Delete the login attempt records older than the age it is given (the server passes the limiter's window plus a minute) |

Password verification in a backend's `AdminStore` and `ManagementStore` must go through `extenddb_storage::password`, which bounds concurrent bcrypt work per process. `verify_admin_password` checks an existing admin's hash with `verify_password` and returns `None` without a bcrypt check when no admin has the name. `verify_iam_user_password` passes the user's hash to `verify_stored_password`, or `None` when the account or the user does not exist or the user has no console password; with `None`, the helper checks the password against a fixed hash and refuses it. A login checks the admin first and the IAM user only when no admin has the name, so every login runs one bcrypt check whether or not the name exists. The management API checks through these two methods and runs the fixed-hash check itself for a name without `/`. The console reads the stored hashes through `PasswordHashStore` and passes them to `verify_stored_password` itself, with `None` for a name without `/` and when `get_user_password_hash` returns `None`.

### AuthorizationStore

Defined in `crates/storage/src/authorization_store.rs`. Policy lookups for authorization:

| Method | Purpose |
|--------|---------|
| `get_user_policies` | Get all policies for a user (direct + group-inherited + role) |
| `get_permissions_boundary` | Get the permissions boundary for a user or role |

`fetch_session_data` reads a role session's policy, tags and issue time by the session's access key ID. `AssumeRole` stores a new session, with a new access key, for every call, so a role can hold several sessions with one session name; the access key is what tells them apart. The read does not leave out an expired session: authentication refuses an expired session's key before authorization reads the session's data. `extenddb_storage::session_data_conformance::run` (feature `test-util`) checks a store against a real database; each backend's test suite runs it.

### BackupEngine

Defined in `crates/storage/src/lib.rs`. Backup and restore operations:

| Method | Purpose |
|--------|---------|
| `export_table` | Export table data to external storage |
| `import_table` | Import table data from external storage |

### Bootstrapper

Defined in `crates/storage/src/bootstrapper.rs`. Database lifecycle:

| Method | Purpose |
|--------|---------|
| `init` | Create databases, run migrations, create initial admin user |
| `destroy` | Drop databases |
| `migrate` | Apply pending migrations |
| `verify` | Check catalog version and migration status |
| `catalog_version` | Return the current catalog version |

### CredentialStore

Defined in `crates/auth/src/lib.rs`. Used by SigV4 verification:

```rust
#[async_trait]
pub trait CredentialStore: Send + Sync {
    async fn lookup_credential(
        &self,
        access_key_id: &str,
    ) -> Result<Option<StoredCredential>, DynamoDbError>;
}
```

The PostgreSQL implementation (`DbCredentialStore` in `storage-postgres/credential_store.rs`) handles:
- Access key lookup with secret key decryption (AES-256-GCM)
- Session credential lookup with expiration enforcement
- Inactive key detection

## PostgreSQL Implementation

The `storage-postgres` crate provides the default implementation:

| Struct | Traits Implemented |
|--------|-------------------|
| `PostgresEngine` | `TableEngine`, `DataEngine`, `MetadataEngine`, `StreamEngine`, `WorkerStore` |
| `PostgresCatalogStore` | `ManagementStore`, `AdminStore`, `SettingsStore`, `MetricsStore`, `RateLimitStore`, `AuthorizationStore` |
| `PostgresBootstrapper` | `Bootstrapper` |
| `DbCredentialStore` | `CredentialStore` |

### Database Architecture

ExtendDB uses a dual-database architecture:
- **Catalog database** (`extenddb_catalog` by default): table metadata, IAM data, settings, metrics, stream records, tags, idempotency tokens, login attempts
- **Data database** (`extenddb` by default, the catalog's name without `_catalog`): DynamoDB items and index rows

### Migrations

Schema is managed via SQL migration files in `crates/storage-postgres/migrations/`:

| Migration | Content |
|-----------|---------|
| `001_initial_schema.sql` | Tables, items, indexes core schema |
| `002_streams.sql` | stream_shards, stream_records |
| `003_auth.sql` | Full IAM schema (accounts, users, groups, roles, policies, access keys, sessions) |
| `004_account_cascade.sql` | CASCADE constraints for account deletion |
| `005_idempotency_tokens.sql` | idempotency_tokens table |
| `006_gsi_propagation_delay.sql` | GSI async propagation support |
| `007_stream_sequence.sql` | Stream sequence number generation |
| `008_metrics.sql` | metrics_history table |
| `009_login_attempts.sql` | login_attempts table for rate limiting |

## Adding a New Backend

NOTE: ExtendDB ships with a built-in functional reference backend implementation for PostgreSQL. Future backend
implementations should be developed and released separately from the ExtendDB project itself, to simplify dependencies
and maintenance.

### Step 1: Create a New Crate

Create a new crate (e.g., `storage-mydbengine`) in your workspace. It should depend on `extenddb-storage`, `extenddb-auth`, and `extenddb-core`.

### Step 2: Implement the DynamoDB Data Traits

Implement `TableEngine`, `DataEngine`, `MetadataEngine`, `StreamEngine`, and `WorkerStore`. Use the PostgreSQL implementation as a reference for expected behavior and edge cases.

### Step 3: Implement the Management Traits

Implement `ManagementStore`, `AdminStore`, `SettingsStore`, `MetricsStore`, `RateLimitStore`, and `AuthorizationStore`. These cover IAM, settings, metrics, and rate limiting.

### Step 4: Implement Bootstrapper

Implement `Bootstrapper` for database initialization, destruction, migration, and verification.

### Step 5: Implement CredentialStore

Implement the `CredentialStore` trait from the `auth` crate for SigV4 credential lookup.

### Step 6: Install Your Backend in a Thin Binary

A binary is built for exactly one backend. Your crate exposes one function, by convention `backend()`, that returns an `extenddb_storage::Backend`: the backend's name, its factories (bootstrapper, configuration, settings, management, diagnostics and server components) and its catalog migrations. `backend()` in `crates/storage-sqlite/src/server_backend.rs` is an example. The thin binary's `main` installs the backend with `extenddb_storage::set_backend` and hands off to the shared command line with `extenddb_app::run`, as `crates/bin/src/main.rs` does:

```rust
fn main() -> anyhow::Result<()> {
    extenddb_storage::set_backend(my_backend::backend())?;
    extenddb_app::run(extenddb_app::BuildInfo {
        version: env!("CARGO_PKG_VERSION"),
        git_hash: env!("MY_GIT_HASH"),
        build_time: env!("MY_BUILD_TIME"),
        test_hooks_enabled: false,
    })
}
```

`env!` reads `MY_GIT_HASH` and `MY_BUILD_TIME` at compile time, so the binary's `build.rs` sets them with `cargo:rustc-env`, as `crates/bin/build.rs` sets `EXTENDDB_GIT_HASH` and `EXTENDDB_BUILD_TIME`.

The backend reads its settings from the `[storage.<name>]` section of the configuration. The `backend` key of `[storage]` is optional, and when it is present it must name the installed backend.

A thin binary that needs HTTP routes of its own (a status page, a control endpoint) or a hook on every request calls `extenddb_app::run_with` with an `extenddb_app::Extensions` value in place of `run`. `run` is the same call with `Extensions::default()`. Build the routers against the `axum` that `extenddb_app` re-exports, so a thin `main` needs no other dependency for them:

```rust
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use extenddb_app::axum::{Router, routing::get};
use extenddb_app::{BuildInfo, Extensions, RequestObserver, RequestRecord};

/// Counts the requests that got a 5xx answer.
#[derive(Default)]
struct ServerErrors(AtomicU64);

impl RequestObserver for ServerErrors {
    fn on_response(&self, record: RequestRecord) {
        if record.status >= 500 {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn main() -> anyhow::Result<()> {
    extenddb_storage::set_backend(my_backend::backend())?;
    let status = Router::new().route("/", get(|| async { "ok" }));
    extenddb_app::run_with(
        BuildInfo {
            version: env!("CARGO_PKG_VERSION"),
            git_hash: env!("MY_GIT_HASH"),
            build_time: env!("MY_BUILD_TIME"),
            test_hooks_enabled: false,
        },
        Extensions::default()
            .with_router("/_mybackend/status", status)
            .with_request_observer(Arc::new(ServerErrors::default())),
    )
}
```

Routers mount under absolute prefixes outside `/health`, `/metrics`, `/management` and `/console`, and not at, under or above another extension's prefix. Each segment of a prefix is a literal segment that clients send as written: it is not empty, `.` or `..`, it does not start with `:`, and it holds only letters, digits and `-._~!$&'()+,;=:@`. A refused prefix stops the server before it connects to the backend, with a message on stderr that names the segment. Extension responses carry the server's security headers, and the layers in front of every route apply to them: the run of each request to its end on a task of its own, with a `ServiceUnavailable` answer for a request that finds no request slot free within the request timeout, a `ServiceUnavailable` answer while the serving registration is lost, the developer-mode refusal of a browser request for a host the server does not allow, the refusal of a repeated `host` or `authorization` header, and the request body timeout. A body that stops arriving on an extension route ends at that timeout with axum's 400 `Failed to buffer the request body`, where the DynamoDB route at `/` answers 408. Nothing else of the server's applies to them: no authentication, no request rate limit, and axum's default 2 MB body limit for the limited extractors (none for a raw `Body`). A route that changes state or reads data authenticates in its own handler or layer.

A `RequestObserver` receives one `RequestRecord` per request that reached authentication, except a request whose handler panics, which gets no record. The server calls `on_response` after it builds the response and before it writes it, on the request's task, with no lock held and no ordering across requests. `on_response` must not block: it runs on a worker thread of the server's tokio runtime, and a blocking call holds that worker from every route. An observer that does more than record hands the record to a task of its own, and starts that task on its first call, with `tokio::spawn` or with the `tokio::runtime::Handle::current()` it reads then. `main` runs before the server forks in daemon mode, and the daemon keeps only the thread that called `fork`, so a thread or runtime that `main` started does not exist there.

The server catches a panic in `on_response`, logs it at error level with the request id, and sends the response as usual, so a client does not send a write again that the request applied. A request whose client goes away runs to its end on a task of its own, and its record has the status of the response the client did not read. For a request that a server stop drops while it still runs, the server calls `on_response` with status 0 from a destructor, and catches a panic there the same way. That call comes while the runtime shuts down, when a task that `tokio::spawn` starts does not run, so an observer that hands records to a task of its own loses a status 0 record. Under `panic = "abort"`, a panic in `on_response` ends the process.

Three fields of the record hold text the client sent, which the server checks for shape only. `table_name` is the table the request acts on, from its top-level `TableName` (a table ARN gives the table name it carries). The server keeps it only when it passes the table name rules, and it is `None` for the `TableName` filter of `ListBackups` and `ListStreams` and for the batch, transaction, PartiQL and stream operations. The server parses the body only after authentication, so `table_name` is also `None` on an authentication refusal, on a body that does not parse, and on a record with status 0. The server keeps `sdk_invocation_id` and `sdk_request` only when each is at most 256 characters of printable ASCII or tab.

`with_console_tab(label, slug, router)` adds a page to the console at `/console/<slug>`, reachable only with a console session; the router's handlers take an `axum::Extension<ConsoleIdentity>` and render the console's layout with `extenddb_app::console_html::nav_bar(&console_html::NavIdentity { label: identity.label.clone(), is_admin: identity.is_admin }, &identity.tabs)` and `console_html::layout_with_version_csrf(title, &nav, content, Some(&identity.version_info), &identity.csrf_token)`, the calls the built-in pages make, so the page looks like them. A tab page gets the console's Content-Security-Policy, as every HTML page under `/console` does (see the security model manual). An inline script, an event handler attribute or a `javascript:` URL does not run there, and a `style` attribute or a `<style>` element has no effect, so a tab loads its scripts and styles from the server's own origin. Every console user reaches the tab, an admin or an IAM user with a console password, and `identity.is_admin` tells them apart. A page meant for admins refuses an IAM-user session as the built-in admin pages do: `/console/settings`, `/console/cache` and `/console/metrics` redirect it to `/console`, and `/console/metrics-data` answers 403. A request to the tab that may change state (any method but GET, HEAD, OPTIONS and TRACE) reaches the router only when its body is an `application/x-www-form-urlencoded` form of at most 2 MB whose `_csrf` field is the session's CSRF token; the session check answers a longer body with 413 and any other with 403, as the built-in pages answer a mutation without the token. GET, HEAD, OPTIONS and TRACE reach the router without the token, so a tab changes state only on another method, as the built-in pages change state only on POST. A script in the layout adds the `_csrf` field to each POST form on the page when the page loads, and the page's `csrf-token` meta tag carries the token for a form that a script adds later. Every path under the slug meets the session check: a fallback the tab's router sets is replaced by a plain 404 inside it. The slug is one segment of `[a-z0-9-]`, not `login`, `logout`, `docs`, `metrics`, `metrics-data`, `settings`, `cache`, `accounts` or `assets` (the first segments of the console's own routes), and not another tab's. The label is not empty.

### Step 7: Test

Use the test suite as your specification:
- **Python integration tests** (`tests/`) exercise the DynamoDB wire protocol end-to-end. They are backend-agnostic.
- **External Java SDK test suite** (`run-external-tests`) runs AWS SDK integration tests against a running server.
- If your backend passes the same tests, it is correct.

## Design Constraints for New Backends

### Transaction Isolation

DynamoDB's transactional guarantees are strict:
- `TransactWriteItems` requires ACID across multiple items and tables.
- `TransactGetItems` requires serializable isolation.
- Condition expressions must be evaluated atomically with writes.

If your backend cannot provide serializable isolation, document the limitations clearly.

### Atomic Stream Capture

Stream records must be written in the same transaction as data writes. A backend that cannot provide this atomicity will produce incorrect stream behavior.

### No Caching

ExtendDB prohibits in-process caching of database state, so that more than one instance can share a backend in a later release (not supported today, see the [deployment guide](11-deployment-guide.md#multi-instance-considerations)). Any caching requires a cross-instance invalidation design and explicit human approval.

### Sequence Monotonicity

Stream sequence numbers must be monotonically increasing within a shard. Your backend must provide a coordination mechanism for this.

### CASCADE Semantics

IAM records name their principal and account by value, and a record left
behind belongs to the next principal or account created with that name or id:
an inline policy or boundary grants it permissions, an access key or role
session signs in as it, and a membership puts it in a group. So:

- Deleting a user, group or role must also delete everything it owns: a
  user's access keys, group memberships, tags, inline policies, boundary and
  failed logins; a group's inline policies and memberships; a role's inline
  policies, boundary, tags and sessions. On PostgreSQL and SQLite the foreign
  keys cover all of it except inline policies and boundaries, which name their
  principal by `(principal_type, principal_name)`, and failed logins, which the
  `RateLimitStore` records under the sign-in name `account_id/user_name`. Those
  are deleted in the same transaction as the principal. A user left with the
  failures of a deleted one is refused with 429 on its first correct password.
- Account deletion must cascade to all child resources (users, groups, roles,
  policies, boundaries, access keys, memberships, tags, sessions), and delete
  the failed logins recorded under any sign-in name `account_id/...`.
- Creating a user, group or role must delete what is stored under its name
  before it exists (rows an older release's delete left behind), and only
  after its own insert succeeded, so that a create refused as a duplicate
  touches nothing. Creating an account does the same for its id.
- A backend without foreign keys deletes what a principal or account owns
  before the principal or account itself, so that a failure leaves less, never
  a credential without its owner. The MongoDB and Cassandra backends also treat
  a user, access key, session or role of an account that no longer exists as
  unknown when signing in or assuming a role.

`extenddb_storage::iam_leftovers_conformance::run` (feature `test-util`)
checks these properties against a real database; each backend's test suite
runs it.

### Request Correlation

The server sets `extenddb_storage::request_scope::RequestScope` around each client request, from authentication through dispatch. It holds the request id the client receives in `x-amzn-RequestId`, the operation name from `X-Amz-Target`, and the `amz-sdk-invocation-id` and `amz-sdk-request` headers when the client sent them. A backend method running inline on the request task reads it with `request_scope::current()` (a clone) or `request_scope::with_current(|s| ...)` (a borrow). Put `s.request_id` on a log line the backend writes for a failure it is about to return as `StorageError::Internal`, `Connection` or `Transient`, so an operator can match the line to the client's request id.

The scope is a Tokio task-local. Both accessors return `None` in a task started with `tokio::spawn` or `spawn_blocking`, in background workers and in tests. A backend does not keep the scope beyond the call that read it. A backend that spawns a task on behalf of a request and wants that task's lines correlated reads `current()` before the spawn and runs the task's future through `request_scope::with_scope_opt`. The two SDK fields are header values the client chose, each at most 256 bytes of printable ASCII (space through tilde) or tab, which cannot hold a line break; treat them as untrusted text and do not use them in a query, a key or a file name.

Construct a scope only through `RequestScope::new` and `with_sdk_headers`; the struct is `#[non_exhaustive]` and may gain fields in a minor release. The engine's own fault lines carry `request_id` and `operation`: `storage internal error` and `backup storage error`, the `storage connection error` and `transient storage error` lines of the shared error mapper, the line for a backup store read that fails during a restore, DeleteBackup's line for a catalog id that cannot be read, and the BatchWriteItem line for the requests a batch did not apply. A backend that returns `Internal`, `Connection` or `Transient` without logging gets one correlated line, except where the engine answers from a task without the scope: a store-backed CreateBackup, and the registration of RestoreTableFromBackup.

## PostgreSQL-isms in the Default Backend

The PostgreSQL implementation makes backend-specific choices. These are implementation details inside `storage-postgres`, not leaks in the trait abstraction:

1. **JSONB item storage**: items are stored as JSONB, enabling PostgreSQL-specific query optimizations. The traits pass `Item` = `BTreeMap<String, AttributeValue>`, so your backend can use any serialization format.

2. **Transaction isolation**: the PostgreSQL backend runs `transact_write_items` at `READ COMMITTED` and makes it serializable with locks held until commit: `SELECT ... FOR UPDATE` on every item that exists, and a reserved unique key on every item that a ConditionCheck or Delete finds missing. Your backend needs equivalent isolation guarantees.

3. **Sequence generation**: stream sequence numbers come from a PostgreSQL sequence (`nextval`), drawn after the write commits. A write stores its record in `stream_pending`, and a numbering step moves a shard's committed records to `stream_records` in the order they were stored, one numbering of a shard at a time; GetRecords and a `LATEST` iterator run one batch of it on their shard before they read. A number drawn inside the write's transaction could commit after a higher number that a consumer had already read past. Your backend needs numbers that become visible on each shard in increasing order: once a consumer has read a number, no record with a lower number may appear on that shard later ([RFC-0003](../rfcs/0003-backend-acceptance-criteria.md), criterion 5.2).

4. **CASCADE deletes**: account deletion cascades through foreign keys. Your backend needs equivalent cascade logic (can be application-level).

5. **Dual-database architecture**: catalog and data are separate PostgreSQL databases. Your backend might use a single database with keyspace separation, or a different topology entirely.

6. **SQL migrations**: migration files are raw SQL. Your backend applies the numbered catalog migrations through the shared runner: it implements `CatalogMigrations` (`crates/storage/src/migrations/catalog.rs`), installs it in its `Backend`, and declares a body or a reason for every id. Its `Bootstrapper` keeps database creation and the rows `init` writes after the migrations. [ADR-0023](../adr/0023-catalog-migrations.md) records the design and the [catalog migration section](https://github.com/ExtendDB/extenddb/blob/main/CONTRIBUTING.md#adding-a-catalog-migration) of `CONTRIBUTING.md` the procedure.

## Summary of Traits and Implementations

| Trait | Defined In                            | PostgreSQL Implementation | Purpose |
|-------|---------------------------------------|--------------------------|---------|
| `TableEngine` | `storage/src/lib.rs`                  | `PostgresEngine` | Table lifecycle |
| `DataEngine` | `storage/src/lib.rs`                  | `PostgresEngine` | Item CRUD, query, scan, transactions |
| `MetadataEngine` | `storage/src/lib.rs`                  | `PostgresEngine` | TTL, tags, table statistics |
| `StreamEngine` | `storage/src/lib.rs`                  | `PostgresEngine` | DynamoDB Streams |
| `WorkerStore` | `storage/src/lib.rs`                  | `PostgresEngine` | Background workers |
| `BackupEngine` | `storage/src/lib.rs`                  | `PostgresEngine` | Backup and restore |
| `ManagementStore` | `storage/src/management_store/mod.rs` | `PostgresCatalogStore` | IAM CRUD |
| `AdminStore` | `storage/src/management_store/mod.rs` | `PostgresCatalogStore` | Admin users |
| `SettingsStore` | `storage/src/management_store/mod.rs` | `PostgresCatalogStore` | Runtime settings |
| `MetricsStore` | `storage/src/management_store/mod.rs` | `PostgresCatalogStore` | Historical metrics |
| `RateLimitStore` | `storage/src/management_store/mod.rs` | `PostgresCatalogStore` | Login rate limiting |
| `AuthorizationStore` | `storage/src/authorization_store.rs`  | `PostgresCatalogStore` | Policy lookups |
| `Bootstrapper` | `storage/src/bootstrapper.rs`         | `PostgresBootstrapper` | Init, destroy, migrate |
| `CredentialStore` | `auth/src/lib.rs`                     | `DbCredentialStore` | SigV4 credential lookup |

All PostgreSQL-specific code lives in `crates/storage-postgres/`. The `server` crate has no direct database dependencies. A thin binary installs the backend with `extenddb_storage::set_backend` before it starts the shared command line.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](../../LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
