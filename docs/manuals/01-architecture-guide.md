---
description: "The parts of an ExtendDB server, how a request flows through them, and how the storage backends fit."
---

# Architecture Guide

> See [NOTICE](https://github.com/ExtendDB/extenddb/blob/main/docs/NOTICE.md) for important disclaimers.

## Overview

ExtendDB is a standalone DynamoDB-compatible API server written in Rust. It receives DynamoDB wire protocol
requests over HTTP/HTTPS, authenticates and authorizes them via SigV4 and a local IAM policy engine, executes operation
logic in a backend-agnostic engine, and delegates persistence to a pluggable storage backend (PostgreSQL, SQLite,
MongoDB, or Apache Cassandra).

ExtendDB runs as a daemon process, logging to syslog. It is designed for any environment where DynamoDB semantics are
needed: local development, CI pipelines, self-hosted production, multi-cloud, or air-gapped deployments. Developers and
applications point their AWS SDKs at ExtendDB and get identical DynamoDB behavior.

## Cargo Workspace

The project is structured as a Cargo workspace with 15 crates. Crate boundaries enforce dependency rules at compile time.

```
extenddb/
├── crates/
│   ├── app/                Application/CLI library the bin crate dispatches to
│   ├── auth/               AuthProvider trait, SigV4 verification, IAM policy engine
│   ├── backup-store/       Backup object store (filesystem and S3)
│   ├── bin/                CLI entry point, config loading, daemon lifecycle
│   ├── cache/              Stale-while-revalidate cache used by the auth and server layers
│   ├── config/             Configuration types and loading
│   ├── core/               Sync Rust: types, expressions, validation, errors, crypto
│   ├── engine/             Async operation handlers (PutItem, Query, etc.)
│   ├── server/             HTTP server (axum), management API, web console
│   ├── storage/            Storage trait definitions and backend-agnostic utilities
│   ├── storage-cassandra/  Cassandra backend implementation (experimental)
│   ├── storage-mongodb/    MongoDB backend implementation
│   ├── storage-postgres/   PostgreSQL backend implementation (default)
│   ├── storage-sqlite/     SQLite backend implementation (embedded)
│   └── wasm-adapter/       Experimental WebAssembly build of the engine (publish = false)
```

## Crate Dependency Graph

```
bin ──→ server ──→ engine ──→ core
 │        │          │
 │        │          └──→ storage ──→ core
 │        │
 │        ├──→ auth ──→ core
 │        └──→ storage
 │
 ├──→ storage-{postgres,sqlite,mongodb,cassandra} ──→ storage ──→ core
 └──→ core

wasm-adapter ──→ engine, storage-sqlite, storage, auth, core
```

Exactly one `storage-*` backend is linked per binary, selected by mutually exclusive Cargo features at build time.

Key principle: `core` depends on nothing in the workspace and has no async runtime. It contains sync Rust: types,
expression parsing and evaluation, input validation, capacity calculation, error types, and the crypto module, which
links AWS-LC through `aws-lc-rs` natively. Every crate but `cache` and `backup-store` depends on `core`, directly or
through another crate.

## Crate Roles

### core

Sync Rust library. No async runtime, no database drivers, no HTTP framework.

- **types**: `AttributeValue`, `KeySchema`, `TableMetadata`, `StreamRecord`, and all DynamoDB data types
- **expression**: Parser and evaluator for `ConditionExpression`, `FilterExpression`, `UpdateExpression`, `ProjectionExpression`, and `KeyConditionExpression`
- **validation**: Input validation (table names, item sizes, attribute types, key schema rules)
- **error**: `DynamoDbError` enum mapping every DynamoDB error code to its HTTP status and message
- **limits**: Configurable limits matching the DynamoDB service defaults (item size, batch sizes, expression depth/tokens)
- **capacity**: RCU/WCU calculation logic
- **crypto**: SHA-256, HMAC-SHA256, constant-time comparison, AES-256-GCM `seal`/`open` and a random fill; AWS-LC
  through `aws-lc-rs` natively; on `wasm32`, the RustCrypto `sha2`, `hmac` and `aes-gcm` crates, `subtle` for the
  comparison and `getrandom` over the browser's Web Crypto for randomness

### engine

Async operation handlers. Each DynamoDB operation (PutItem, GetItem, Query, Scan, etc.) has a dedicated handler module. The engine:

- Validates input using `core`
- Parses expressions using `core` (with configurable depth and token limits)
- Calls storage traits to read/write data
- Applies filter and projection expressions after reads
- Calculates consumed capacity
- Formats wire-protocol JSON responses

The `dispatch` function routes `X-Amz-Target` operation names to handlers.

### storage

Trait definitions for the storage layer. The required storage traits partition backend responsibilities:

- **TableEngine**: Table lifecycle (create, delete, describe, list, update)
- **DataEngine**: Item CRUD (put, get, update, delete, query, scan, batch, transact)
- **MetadataEngine**: Settings, TTL configuration, tagging
- **StreamEngine**: Stream record persistence and retrieval
- **WorkerStore**: Background worker coordination
- **BackupEngine**: Backup and restore operations
- **ManagementStore**: IAM and account management
- **AdminStore**: Admin user and credential management
- **SettingsStore**: Runtime settings persistence
- **MetricsStore**: Metrics collection and retrieval
- **RateLimitStore**: Rate limiting state
- **AuthorizationStore**: Policy evaluation cache

Two further traits are optional and belong to vector search: **VectorSearchEngine**, which a backend hands over through `as_vector_search` or declines by returning `None`, and **VectorIndexBuild**, the storage primitives the shared build lifecycle drives. A backend that implements neither refuses every vector operation and is otherwise unaffected.
- **Bootstrapper**: Initial database setup

Traits use `BoxFuture` for object safety. A binary serves exactly one backend, installed from its thin `main` via `set_backend`. The `ServerRuntimeHooks` trait allows backends to spawn backend-specific workers.

### Storage backends

Each backend implements the storage traits for one database. A built ExtendDB binary links exactly one. PostgreSQL
is the default and reference backend; Apache Cassandra is experimental; MongoDB and SQLite are also available.

#### storage-postgres

PostgreSQL implementation of all storage traits using `sqlx`. Features:

- Dual-database architecture: catalog DB (metadata) + data DB (user items)
- Schema migrations managed by version-stamped SQL files
- Items stored as JSONB with indexed key columns
- GSI/LSI implemented as separate PostgreSQL tables
- Transactions use `SELECT FOR UPDATE` on existing items, a reserved unique key on missing items, and single-transaction commits
- Stream records stored in a dedicated table with background cleanup
- All queries parameterized (no dynamic SQL construction)

#### storage-cassandra

Cassandra implementation of the storage traits using `cdrs-tokio`. Experimental.
Features:

- A catalog keyspace for metadata and a keyspace per account for items, under a configurable `keyspace_prefix`
- Items stored as JSON, keyed by Cassandra partition and clustering columns
- GSI/LSI implemented as separate index tables (see ADR-0016)
- Transactions use a lightweight-transaction (LWT) two-phase commit, with a background worker to recover abandoned transactions (see ADR-0017)
- Streams and TTL run from background workers, with a durable TTL expiration queue (see ADR-0010, ADR-0018)

> **Note:** Cassandra has no multi-row ACID primitive. Some multi-entity operations trade all-or-nothing atomicity for
> the integrity that LWT provides (see ADR-0012, ADR-0021).

### auth

Authentication and authorization:

- **BuiltinAuthProvider**: Full SigV4 signature verification with local IAM (`auth.provider = "builtin"`, the only supported mode)

The IAM policy engine evaluates identity-based policies, group policies, role policies, session policies, and permissions boundaries. Policy evaluation follows the same logic as AWS IAM. Unparseable stored policies fail closed (access denied).

### server

HTTP/HTTPS server built on axum + tower. Responsibilities:

- DynamoDB wire protocol endpoint (`POST /`)
- Management REST API (`/management/*`)
- Web console (`/console/*`) with CSRF protection and security headers
- Health check (`/health`) and JSON metrics (`/metrics`)
- TLS via rustls (self-signed or CA-signed certificates)
- Request ID generation, CRC32 checksums, content-type headers
- Graceful shutdown on SIGTERM/SIGINT

### bin

Thin binary that wires everything together:

- CLI parsing (clap): `serve`, `init`, `destroy`, `verify`, `migrate`, `status`, `settings`, `manage`, `version`
- Configuration loading (TOML + env vars)
- Daemon lifecycle (bind socket → fork → syslog → serve)
- Background tasks (log level polling, throttling polling, GSI delay polling, stream record cleanup, TTL expiry, metrics persistence)

### wasm-adapter

Experimental WebAssembly build of the engine (`publish = false`). It compiles the engine, `storage-sqlite` over an
in-memory database, and the crates they depend on to `wasm32-unknown-unknown`, and exposes a `wasm-bindgen` surface
that answers a DynamoDB request by calling `engine`'s `dispatch` in process, with no server. The page
[Experimental: WebAssembly build](../webassembly.md) lists what it does not do and what it refuses.

## Request Lifecycle

1. AWS SDK sends `POST /` with `X-Amz-Target` header and JSON body
2. axum extracts headers and body
3. `X-Amz-Target` is parsed to determine the operation (e.g., `DynamoDB_20120810.PutItem`)
4. Authentication: SigV4 signature verified against the local credential store
5. Authorization: IAM policies evaluated against the operation and resource ARN
6. Operation handler in `engine` validates input, parses expressions
7. Storage trait methods called to read/write data
8. Response formatted with correct DynamoDB JSON structure
9. HTTP response includes `x-amzn-RequestId`, `x-amz-crc32`, and `Content-Type` headers

## Process Lifecycle

ExtendDB daemonizes by default. Pass `serve --foreground` (alias `--no-daemon`)
to stay attached, which is what container runtimes and process supervisors
expect.

1. Parse CLI arguments and load configuration. On a platform without daemon
   mode, `serve` without `--foreground` stops here
2. Read the catalog's status, and under `[server] catalog_upgrade = "apply"`
   or `serve --migrate` apply its pending migrations. A catalog the server
   cannot serve stops it here, before the fork, with the status's exit code
3. Bind TCP socket. This comes after the catalog check, so the port accepts
   no connection while the catalog migrates, and before the fork, so port
   conflicts are reported to the invoking shell
4. Fork to background via `daemonize`, writing a PID file to `run_dir`
   (skipped entirely in `--foreground` mode, so no run directory is needed and
   the root filesystem can be read-only)
5. Initialize logging: syslog when daemonized, stderr in `--foreground`
6. Connect to the storage backend
7. Verify catalog version matches binary expectation
8. Start axum server on the pre-bound socket

Because `--foreground` writes no PID file, `extenddb stop` cannot signal a
foreground server; stop it through whatever supervises it. `extenddb status`
still reports it as running, with the PID shown as unknown. Pass
`serve --foreground --write-pid-file` to write one anyway, which restores both
commands at the cost of needing a writable `run_dir`.
9. Spawn background tasks (log level polling, throttling polling, GSI delay polling, stream cleanup, TTL expiry, metrics persistence)
10. On SIGTERM/SIGINT: drain connections (5s timeout), end the running backup jobs through their failure path (30s), stop the background tasks (5s, then abort) and give up the serving registration, exit

## Catalog Model

ExtendDB uses a dual-database architecture:

- **Catalog database** (e.g., `extenddb_catalog`): Stores table metadata, account/user/group/role/policy definitions, access keys, settings, stream metadata, and metrics. Shared across all accounts.
- **Data database** (`extenddb` for the default catalog `extenddb_catalog`: the catalog's name without its `_catalog` suffix): Stores user items, GSI/LSI data, and stream records. Each table gets its own PostgreSQL table.

On PostgreSQL, SQLite, Cassandra and MongoDB the catalog is versioned by its migration ledger, the `extenddb_migrations` table (on MongoDB a collection, in the catalog database and in the data database): the catalog version is the highest migration recorded in every store, and `serve` reads the catalog's status at startup and refuses a catalog that carries a breaking migration it does not know, and one that is behind it unless it runs under `[server] catalog_upgrade = "apply"` or `--migrate`. On Cassandra every account keyspace has a ledger beside the catalog keyspace's.
A server that refuses its catalog prints the status and the command that resolves it. A catalog behind the binary stops a server under `refuse`, the default in a production build; run `extenddb migrate --yes` to upgrade it, or start the server with `--migrate`.

## Pluggable Architecture

### Storage

Storage backends implement the storage traits (see **storage** section above). The traits use `BoxFuture` for object safety.
A built ExtendDB binary serves exactly one backend. The thin `bin` crate installs the selected backend via `set_backend`
before any subcommand runs, and the config file's `backend` key is validated against the installed name rather than
selecting it. The PostgreSQL, SQLite, MongoDB, and Cassandra backends are selected as mutually exclusive Cargo features
at build time.

### Authentication

Auth providers implement the `AuthProvider` trait using `#[async_trait]` for object safety. The provider is selected at startup and stored as `Arc<dyn AuthProvider>`. The `BuiltinAuthProvider` uses a `CredentialStore` trait (also `#[async_trait]`) for credential lookup, with a database-backed implementation.

### Request scope

The server sets `extenddb_storage::request_scope::RequestScope` around each request from authentication through dispatch. It holds the request id the client receives in the `x-amzn-RequestId` response header, the operation name from `X-Amz-Target`, and the `amz-sdk-invocation-id` and `amz-sdk-request` headers when the client sent them. A storage backend or an engine error mapper running inline on the request task reads it with `request_scope::current()` or `request_scope::with_current()`. The scope is a Tokio task-local, absent in background workers and in tasks started with `tokio::spawn`. The detached restore of `RestoreTableFromBackup` carries it across by hand. The job tasks of a store-backed `CreateBackup` and of `RestoreTableFromBackup`'s registration answer the request from a task without it, and the TTL index backfill that `UpdateTimeToLive` spawns runs without it.

The engine's fault log lines carry `request_id` and `operation` from the scope next to the redacted error text, so an operator can match the line to the request id the client received: `storage internal error` and `backup storage error`, the shared error mapper's lines for an unexpected already-exists error, an idempotency fault, a transient error, an expired snapshot and a connection error, the restore's line for a backup store read that fails, DeleteBackup's line for a catalog id that cannot be read and the BatchWriteItem line for the requests a batch did not apply. Outside a request the line carries neither field. At trace level the engine writes one `dispatch` event under the target `extenddb_engine::dispatch` for each request that reaches dispatch, inside the scope, with the operation, and a second one for a Query or Scan of an index that the server dispatches again because its key info was older than the table. A request refused before dispatch writes none.

### Thin binary extensions

A backend's `main` passes an `extenddb_app::Extensions` value to `extenddb_app::run_with`; `run` is the same call with the empty default. `Extensions::http` is a list of axum routers with absolute prefixes of literal segments; `start_server` nests each after the built-in routes and before the response security layer, so an extension response carries the same security headers. The layers in front of every route apply to it too: the run of each request to its end on a task of its own, with a `ServiceUnavailable` answer for a request that finds no request slot free within the request timeout, a `ServiceUnavailable` answer while the serving registration is lost, the developer-mode refusal of a browser request for a host the server does not allow, the refusal of a repeated `host` or `authorization` header, and the request body timeout. Nothing else of the server's applies (no authentication, no rate limit, axum's default body limit). A prefix that breaks the rules of [Step 6 of the storage extension manual](12-extending-extenddb-storage.md#step-6-install-your-backend-in-a-thin-binary) is a startup error, reported before the backend connects. `Extensions::request_observer` is an optional `RequestObserver`; the handler calls it once per request that reached authentication, after the response is built and outside the request scope, with a `RequestRecord` (request id, operation, table, account, status, error type, latency, a hash of the raw body, and the two SDK correlation headers). A request whose client goes away runs to its end and is reported with the status of the response the server built. A request that a server stop drops while it still runs is reported with status 0. Step 6 of the storage extension manual gives the observer's contract, panics included. Without an observer the handler builds no record and hashes no body. `Extensions::console_tabs` are pages added to the console: each is a router nested at `/console/<slug>` behind the console's session check, which inserts a `ConsoleIdentity` request extension (the user's label, the CSRF token, whether the session is an admin rather than an IAM user's, the tab links and the version line) for the page to render the console's layout through `extenddb_app::console_html`, and a link in the navigation bar after the built-in ones. The check admits every console user, and a tab checks `is_admin` for an admin-only page, as the built-in pages do. The check also answers with 403 a request that may change state unless its form carries the session's CSRF token in `_csrf`. A slug is one segment of `[a-z0-9-]` that is not the first segment of a built-in console route and not another tab's, and a label is not empty; a violation is a startup error whether or not the console is mounted.

## Security Architecture

### SigV4 Authentication

SigV4 signature verification follows the AWS specification. Credentials are stored encrypted (AES-256-GCM) in the storage backend. Access key prefixes distinguish long-term (`AKIA`) from temporary (`ASIA`) credentials.

### Authorization

The IAM policy engine evaluates:
- Identity-based policies (user, group)
- Role policies and session policies
- Permissions boundaries
- Explicit Deny takes precedence over Allow

Unparseable policies fail closed: a corrupted Deny policy results in access denied, not silent skip.

### Transport

TLS is supported via rustls. `extenddb init` generates a self-signed certificate; production deployments should use CA-signed certificates. When TLS is enabled, HSTS headers are sent automatically.

### Web Console Security

- CSRF tokens on all state-changing POST handlers
- HttpOnly session cookies
- Security headers: X-Content-Type-Options, X-Frame-Options, Referrer-Policy
- A Content-Security-Policy on every HTML response under `/console`: no inline script runs
- Sessions end 8 hours after login, however active they are, when the session cookie also expires

### Input Validation

All user-supplied strings are validated at the engine layer before reaching storage. Expression parsing enforces configurable depth and token limits. Policy documents are size-capped before JSON parsing. The storage layer uses parameterized queries exclusively.

## Web Console

The management web console is a server-rendered HTML interface mounted at `/console/*`. It runs inside the `server` crate: no separate process, no external dependencies. All HTML is generated with Rust string formatting.

### Features

- **Login**: Admin users and IAM users (`account_id/user_name`)
- **Dashboard**: Account and admin user counts (admin sessions only; an IAM-user session gets a link to its own user page), version info, quick links
- **Account management**: Create, view, delete accounts
- **User management**: Create, delete users; view access keys, policies, tags, group memberships
- **Access key management**: Create and delete access keys (secret shown once at creation)
- **Group management**: Create, delete groups; add/remove members
- **Role management**: Create, delete roles; view trust policies
- **Policy management**: Add, delete inline policies for users, groups, and roles (JSON editor with template)
- **Metrics dashboard**: Real-time and historical operation metrics for every account, with interactive charts (admin only)
- **Settings viewer**: Read-only display of runtime settings and static configuration (admin only)
- **Documentation browser**: All project manuals rendered as HTML, with PDF download (`/console/docs`)

### Architecture

The console reads all data through four of the traits that `CatalogStore` combines (`ManagementStore`, `PasswordHashStore`, `SettingsStore` and `RateLimitStore`) and never queries the database directly. Write operations route through shared functions in `management::ops`, ensuring validation and business logic are defined once. This means every action available in the console is also available through the management REST API.

### Authentication Model

- Session-based authentication; sessions end 8 hours after login, however active they are, when the session cookie also expires
- Sessions stored in-memory with random tokens in HttpOnly cookies (`SameSite=Strict`, `Path=/console`)
- Each request reads the principal's password hash from the catalog and ends the session if the principal was deleted or its password changed
- CSRF tokens on all state-changing POST handlers
- Security headers: X-Content-Type-Options (nosniff), X-Frame-Options (DENY), Referrer-Policy (strict-origin-when-cross-origin)
- Content-Security-Policy on every HTML response under `/console` (see the security model manual)
- Login rate limiting per user and source address, shared with the management API (see the security model manual)

### Unauthenticated Routes

The login page, the documentation browser at `/console/docs` and the console's two script files and its stylesheet under `/console/assets/` are accessible without login. All other console routes require authentication.

## Configuration

Two configuration surfaces:

- **`extenddb.toml`**: Static configuration requiring a restart (bind address, port, database connection, auth provider, TLS, log format)
- **Settings table**: Runtime configuration via `extenddb settings set` (log level, control plane delay, credential import toggle). A background poller picks up changes every 30 seconds.

Configuration precedence: CLI flags > environment variables > config file > defaults.

## DynamoDB Streams

ExtendDB implements DynamoDB Streams for change data capture. On the PostgreSQL, SQLite and MongoDB backends, stream records
are captured atomically with the data writes that produce them, inside the same transaction. On the Cassandra backend, an
item mutation and the related stream record creation are generally non-atomic (TTL-enabled tables are the exception). A
failure between the two can leave the item written with no stream record. Unlike Amazon DynamoDB, with ExtendDB both the
DynamoDB API and Streams API are served on the same port.

Supported operations: `ListStreams`, `DescribeStream`, `GetShardIterator`, `GetRecords`.

Stream records are retained for 24 hours. A background worker cleans up expired records hourly.

## Deployment Models

ExtendDB is a single-binary server that connects to a storage backend. Deployment options include:

- **Single-node**: ExtendDB + PostgreSQL on the same host (development, small workloads)
- **Separated**: ExtendDB on an application server, PostgreSQL on a dedicated database server or managed service (RDS, Aurora, Cloud SQL)
- **Containerized**: Docker/Kubernetes with PostgreSQL as a sidecar or external service
- **Air-gapped**: No internet connectivity required; all functionality is self-contained

The storage backend provides durability, replication, and backup. Use that backend's standard HA tooling for production availability.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
