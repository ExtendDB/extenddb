---
description: "The storage traits every backend implements and the PostgreSQL implementation of them."
version: "3.0"
date: "2026-05-19"
status: "Active"
crates: "storage (traits), storage-postgres (PostgreSQL backend)"
---

# Component design: Storage

## 1. Purpose

The storage layer provides a trait-based abstraction for all persistent data operations. Traits are defined in the
`storage` crate with no database-specific dependencies. Backend implementations live in separate crates (e.g.,
`storage-postgres`) and are installed once from a thin `main` via `set_backend`, one backend per binary.

A new storage backend implements the storage traits in its own crate and needs no change to the `engine` crate. A
backend that cannot pin a table snapshot also needs an entry in `in_catalog_create_only` in
`crates/server/src/backup_store.rs`, so that its CreateBackup writes the in-catalog format.

**Current status**: four backends implement the storage traits, in `storage-postgres`, `storage-sqlite`, `storage-mongodb`
and `storage-cassandra`. Each binary is built with one of them.

Backends accepted into the ExtendDB repository must satisfy the [Backend Acceptance Criteria](../rfcs/0003-backend-acceptance-criteria.md)
(the DynamoDB-behavioral invariants for the storage layer) and the process defined in
[RFC-0002](../rfcs/0002-backend-plugin-policy.md).

## 2. Storage Trait Hierarchy

The storage abstraction is split into focused traits following the Interface Segregation Principle. This allows
backends to implement traits incrementally, and allows consumers to depend only on the traits they need.

### 2.1 Trait Categories

ExtendDB defines **13 traits** across three categories:

**DynamoDB Data Path** (defined in `storage/src/lib.rs`):
- `TableEngine`: table lifecycle operations
- `DataEngine`: item CRUD, query, scan, batch, transactions
- `MetadataEngine`: TTL, tags, table statistics
- `StreamEngine`: DynamoDB Streams record storage and retrieval
- `WorkerStore`: background worker operations (control plane transitions)
- `BackupEngine`: backup and restore operations

**Management and Operational** (defined in `storage/src/management_store.rs` and related modules):
- `ManagementStore`: auth-related CRUD (users, groups, roles, policies, access keys, accounts)
- `AdminStore`: admin user management
- `SettingsStore`: runtime settings (key-value store)
- `MetricsStore`: historical metrics persistence and query
- `RateLimitStore`: login rate limiting per user and source address
- `AuthorizationStore`: policy lookups for authorization decisions

**Initialization and Lifecycle** (defined in `storage/src/bootstrapper.rs`):
- `Bootstrapper`: database initialization, migration, verification, destruction

**Authentication** (defined in `auth/src/lib.rs`):
- `CredentialStore`: access key and session credential lookup for SigV4 verification

### 2.2 Composite Traits

Two composite traits aggregate related functionality:

```rust
/// All DynamoDB data path operations
pub trait StorageEngine:
    TableEngine + DataEngine + MetadataEngine + StreamEngine + WorkerStore + BackupEngine
{
}

/// All catalog and management operations
pub trait CatalogStore:
    ManagementStore
    + AdminStore
    + SettingsStore
    + MetricsStore
    + RateLimitStore
    + AuthorizationStore
{
}
```

Backends implement the individual traits, then implement the composite traits with empty bodies:

```rust
impl StorageEngine for PostgresEngine {}
impl CatalogStore for PostgresEngine {}
```

The `engine` crate receives `Arc<dyn StorageEngine>` for data operations. The `server` crate receives
`Arc<dyn CatalogStore>` for management API operations. This separation ensures components depend only
on the traits they need.

### 2.3 BoxFuture Pattern

All storage traits use `BoxFuture<'_, Result<T, StorageError>>` return types:

```rust
use futures::future::BoxFuture;

pub trait TableEngine: Send + Sync {
    fn create_table(&self, account_id: &str, input: CreateTableInput)
        -> BoxFuture<'_, Result<TableDescription, StorageError>>;
}
```

This pattern provides:
- **Object safety**: Traits can be used as `Arc<dyn Trait>`
- **Explicit lifetimes**: `BoxFuture<'_>` borrows from `&self`
- **No macro overhead**: No `#[async_trait]` macro expansion

The `CredentialStore` trait in the `auth` crate uses `#[async_trait]` instead
(older pattern). The `bin` crate bridges the two patterns with a thin adapter.

### 2.4 Key Trait Methods

**TableEngine** (table lifecycle):
- `create_table`, `delete_table`, `describe_table`, `list_tables`, `update_table`
- `table_key_info`: returns lightweight metadata (key schema, attribute definitions)
  for data operations, avoiding the overhead of a full `describe_table` call
- `index_info`: returns GSI/LSI metadata for query operations

All table operations are scoped by `account_id` for multi-account isolation.

**DataEngine** (item CRUD, query, scan, transactions):
- `put_item`, `get_item`, `delete_item`, `update_item`
- `query`, `scan`
- `transact_get_items`, `transact_write_items`
- `cleanup_expired_idempotency_tokens`

Data operations receive `TableKeyInfo` from the engine layer, which has already
validated the table exists and is ACTIVE. Condition expressions are evaluated
inside the storage transaction to prevent TOCTOU races. Stream records are
written atomically with data writes when `stream` is `Some`.

**MetadataEngine** (TTL, tags, table statistics):
- `describe_ttl`, `update_ttl`
- `tag_resource`, `untag_resource`, `list_tags`
- `refresh_table_size`: updates cached table size and item count
- `create_ttl_index`, `find_expired_items_indexed`: TTL cleanup support

**StreamEngine** (DynamoDB Streams):
- `write_stream_record`: writes stream record atomically with data write
- `get_stream_records`: retrieves stream records for a shard
- `describe_stream`, `list_streams`
- `cleanup_expired_stream_records`: removes records older than 24 hours

**WorkerStore** (background worker operations):
- `process_control_plane_transitions`: handles table state transitions
  (CREATING → ACTIVE, DELETING → deleted)

**BackupEngine** (backup and restore):
- `create_backup`, `describe_backup`, `list_backups`, `delete_backup`
- `restore_table_from_backup`

```rust
pub trait WorkerStore: Send + Sync {
    fn process_control_plane_transitions(
        &self,
    ) -> BoxFuture<'_, Result<Vec<(String, &'static str)>, StorageError>>;
}
```

The `WorkerStore` trait provides operations needed by background workers. The `process_control_plane_transitions`
method handles table state transitions (CREATING → ACTIVE, DELETING → deleted) and is called by the control plane
poller worker.

## 3. Management and Operational Traits

The management traits handle authentication, authorization, settings, metrics, and rate limiting. These traits are
defined in `storage/src/management_store/mod.rs` and related modules.

### ManagementStore

Auth entity CRUD operations for accounts, users, groups, roles, policies, and access keys. Key methods:

- **Accounts**: `create_account`, `delete_account`, `list_all_accounts`, `get_account_detail`
- **Users**: `create_user`, `delete_user`, `list_users`, `get_user_detail`, `verify_iam_user_password`
- **Groups**: `create_group`, `delete_group`, `list_groups`, `add_group_member`, `remove_group_member`
- **Roles**: `create_role`, `delete_role`, `list_roles`, `get_role_detail`
- **Policies**: `attach_user_policy`, `detach_user_policy`, `attach_group_policy`, `attach_role_policy`
- **Access Keys**: `create_access_key`, `delete_access_key`, `list_access_keys`, `deactivate_access_key`
- **Tags**: `tag_user`, `untag_user`, `tag_role`, `untag_role`

All Auth operations are scoped by `account_id` for multi-account isolation.

### AdminStore

Admin user management (separate from IAM-type users):
- `create_admin`, `list_admins`, `delete_admin`, `change_admin_password`,
  `verify_admin_password`

Admin users have access to the management console and can create accounts and
IAM-type entities.

### SettingsStore

Runtime settings storage (key-value store):
- `get_setting`, `set_setting`, `list_settings`, `cached_encryption_key`

Settings include `control_plane_delay_seconds`, `log_level`, and the key
material for stored secrets: the catalog key (`encryption_key`) or, with
`[auth.encryption] key_file` set, the key ring (`encryption_key_ring`) that
holds the data encryption key wrapped under the key-encryption key in that
file. One function in `crates/storage` loads the key from the two rows and the
configured key source at startup and returns the one key the server uses, or a
refusal that names the command that fixes the state (the admin guide's
Encryption Key section). Each backend holds that key once, in the locked key
store, and a store built without the key refuses to create, import or store a
credential. The re-encryption pass of `extenddb encryption-key` is one driver in
this crate; each backend adds a paged read of the credential rows, a batch write
of ciphertexts by primary key, and the delete of one settings row.

### MetricsStore

Historical metrics persistence and query:
- `insert_metrics`, `query_metrics`, `prune_metrics`

Metrics are flushed periodically from the in-memory collector to persistent
storage.

### RateLimitStore

Login rate limiting per user and source address:
- `count_principal_failures`, `count_ip_failures`, `record_failed_login`,
  `cleanup_old_attempts`

Records failed login attempts with the principal and the source address, and
counts them per (principal, source address) pair and per source address, so
the server can refuse an address that has failed too often for one principal
or overall without locking the principal out of other addresses.

### AuthorizationStore

Policy lookups for authorization decisions:
- `get_user_policies`, `get_group_policies`, `get_role_policies`,
  `get_permissions_boundary`

Used by the authorization policy engine to retrieve policies for authorization
evaluation.

### Bootstrapper

Database initialization, migration, verification, and destruction:
- `initialize`, `migrate`, `verify`, `destroy`

Used by CLI commands (`extenddb init`, `extenddb migrate`, `extenddb verify`,
`extenddb destroy`).

## 4. Core Types Used by Storage Traits

Storage trait methods use types defined in `extenddb_core::types`. These types represent data concepts in a
backend-agnostic way. Storage implementers must understand these types to implement the traits correctly.

### Item and AttributeValue

```rust
/// An item — a map of attribute names to values.
pub type Item = BTreeMap<String, AttributeValue>;
```

`AttributeValue` is an enum representing all supported data types:
- `S(String)`: string
- `N(String)`: number (stored as string to preserve precision)
- `B(Vec<u8>)`: binary
- `SS(Vec<String>)`: string set
- `NS(Vec<String>)`: number set
- `BS(Vec<Vec<u8>>)`: binary set
- `L(Vec<AttributeValue>)`: list
- `M(BTreeMap<String, AttributeValue>)`: map
- `BOOL(bool)`: boolean
- `NULL(bool)`: null (always true)

Storage backends must preserve the exact type and value of each attribute.

### Table Metadata Types

**CreateTableInput**: Specifies table schema for `TableEngine::create_table`:
- `table_name: String`
- `key_schema: Vec<KeySchemaElement>`: partition key and optional sort key
- `attribute_definitions: Vec<AttributeDefinition>`: types for key attributes
- `billing_mode: BillingMode`: PAY_PER_REQUEST or PROVISIONED
- `global_secondary_indexes: Option<Vec<GlobalSecondaryIndex>>`
- `local_secondary_indexes: Option<Vec<LocalSecondaryIndex>>`
- `stream_specification: Option<StreamSpecification>`

**TableDescription**: Returned by table operations, includes:
- `table_name: String`
- `table_status: TableStatus`: CREATING, ACTIVE, DELETING, UPDATING
- `table_arn: String`
- `table_id: String`: backend-specific unique identifier
- `key_schema: Vec<KeySchemaElement>`
- `attribute_definitions: Vec<AttributeDefinition>`
- `table_size_bytes: i64`
- `item_count: i64`
- `creation_date_time: f64`: Unix timestamp

**TableKeyInfo**: Lightweight metadata for data operations:
- `account_id: String`
- `table_name: String`
- `table_id: String`
- `key_schema: Vec<KeySchemaElement>`
- `attribute_definitions: Vec<AttributeDefinition>`

### Expression Types

**Expr**: Parsed condition expression AST (from `extenddb_core::expression`):
- Evaluated by storage backends inside transactions
- Supports comparisons, logical operators, functions (`attribute_exists`, `begins_with`, etc.)
- Storage backends call `extenddb_core::expression::evaluate()` to evaluate conditions

**ExpressionMaps**: Name and value substitutions for expressions:
- `names: HashMap<String, String>`: maps `#name` placeholders to attribute names
- `values: HashMap<String, AttributeValue>`: maps `:value` placeholders to values

**KeyCondition**: Parsed key condition for Query operations:
- `partition_key: (String, AttributeValue)`: partition key name and value
- `sort_key_condition: Option<SortKeyCondition>`: optional sort key condition

**UpdateAction**: Parsed update expression action:
- `SET`, `REMOVE`, `ADD`, `DELETE` operations
- Applied by storage backends inside transactions using `extenddb_core::expression::apply_update()`

### Stream Types

**StreamRecord**: Complete stream record for persistence:
- `event_id: String`
- `event_name: StreamEventName`: INSERT, MODIFY, REMOVE
- `event_version: String`
- `event_source: String`
- `aws_region: String`
- `dynamodb: StreamRecordData`: keys, old_image, new_image, size_bytes

**StreamCapture**: Metadata for constructing stream records inside transactions:
- `view_type: StreamViewType`: KEYS_ONLY, NEW_IMAGE, OLD_IMAGE, NEW_AND_OLD_IMAGES
- `user_identity: Option<UserIdentity>`: set for TTL-originated deletions
- `region: Arc<str>`

Storage backends write stream records atomically with data writes when `stream` is `Some`.

### Error Types

**StorageError**: Errors returned by storage trait methods:
- `TableNotFound(String)`: table does not exist
- `TableAlreadyExists(String)`: table already exists
- `TableNotActive(String)`: table is CREATING, DELETING, or UPDATING
- `ConditionFailed { old_item: Option<Item> }`: condition expression evaluated to false
- `TransactionCanceled(Vec<CancellationReason>)`: transaction failed with per-item reasons
- `IdempotentReplay`: idempotency token matched previous request
- `IdempotentMismatch`: idempotency token exists with a different fingerprint (the items or a Return field)
- `IndexNotFound`: secondary index does not exist
- `Internal(String)`: backend-specific error

The `engine` crate maps `StorageError` to wire protocol error responses.

## 5. PostgreSQL Backend Implementation

### 5.1 Schema Design

The PostgreSQL backend uses two categories of tables:

**Catalog tables** (metadata, created by migrations):
- `tables`: DynamoDB table metadata (key schema, status, ARN, table_id)
- `indexes`: GSI/LSI metadata (key schema, projection, status, index_id)
- `tags`: resource tags
- `_dynamodb_credentials`: access keys and session tokens
- `_dynamodb_users`, `_dynamodb_roles`, `_dynamodb_groups`: IAM-type entities
- `_dynamodb_group_members`: group membership
- `_dynamodb_principal_tags`: user/role tags
- `_dynamodb_policies`: IAM-type policy documents
- `_dynamodb_sessions`: temporary role session credentials
- `_dynamodb_stream_records`: DynamoDB Streams records
- `_dynamodb_import_jobs`, `_dynamodb_export_jobs`: import/export tracking
- `_dynamodb_idempotency_tokens`: TransactWriteItems idempotency

**Data tables** (created dynamically per DynamoDB table):
- `_ddb_<table_id>`: base table (table_id is a UUID)
- `_ddb_<index_id>`: GSI/LSI projection tables (index_id is a UUID)

**Schema files:**
- Catalog schema: `crates/storage-postgres/migrations/001_schema.sql`
- Data table DDL generation: `crates/storage-postgres/src/data/ddl.rs`
- Table name helpers: `crates/storage-postgres/src/data/mod.rs`

**Design notes:**

- **Table naming**: Physical PostgreSQL tables use UUIDs instead of
  user-provided names. `table_id` and `index_id` are generated with
  `uuid::Uuid::new_v4()` and stored in the catalog. This avoids SQL injection
  risks and allows DynamoDB table names to use any characters (including
  Unicode, spaces, SQL keywords). The `_ddb_` prefix prevents collisions with
  catalog tables.

- **Partition key storage**: Partition key values are always stored as
  `TEXT COLLATE "C"`. String keys store directly, number keys store their
  string representation, binary keys store base64. Partition keys only need
  equality comparison, so text storage is correct; the collation matters for
  the Scan cursor, which compares `(pk, sk_s)` as a row against the index. **Important:** Binary partition keys must use
  canonical base64 encoding (standard alphabet with padding, via
  `base64::engine::general_purpose::STANDARD`) to ensure equality comparison
  is reliable. A validation step on ingest must normalize the encoding.

- **Sort key storage**: Sort key values use typed columns (`sk_s TEXT COLLATE
  "C"`, `sk_n NUMERIC`, `sk_b BYTEA`) to ensure correct ordering. Only one
  `sk_*` column is populated per table, determined by the sort key's
  `AttributeDefinition` type. The `CREATE TABLE` DDL and `PRIMARY KEY`
  constraint are generated dynamically based on the key schema.
  - `NUMERIC` ensures `2 < 10 < 100` (not lexicographic `"10" < "2"`)
  - `BYTEA` ensures correct binary comparison order
  - `TEXT COLLATE "C"` orders strings by UTF-8 byte value, which is the
    service's order for string keys (measured 2026-09-16: `A < B < Z < _ < a <
    a_z < ab < b < z < é < 中`, with `BETWEEN` and `begins_with` comparing the
    same way). The query builders also qualify every string key predicate and
    `ORDER BY` with `COLLATE "C"`, so results are byte-ordered on tables
    created before the columns carried the collation; on those tables the
    indexes cannot serve the predicates (see technical debt C-11). On index
    tables created with the collated key columns, the text key columns (`pk`,
    `sk_s`, `base_pk`, `base_sk_s` and their numbered variants) carry the
    collation. A GSI or LSI Query cursor there is served in one seek, by the
    ordering index, or by the primary key on a hash-only GSI (section 7 has the
    Scan cases).

- **Item storage**: `item_data` JSONB contains the complete item including key
  attributes, matching the DynamoDB model where key attributes are part of the
  item.

- **U+0000 in strings**: DynamoDB accepts the character U+0000 anywhere a
  string appears (measured 2026-09-18: partition and sort keys, index keys,
  values, strings in lists, map keys, attribute names; it sorts as the byte
  0x00 and is a different key from the six-character text `\u0000`).
  PostgreSQL `jsonb` rejects the `\u0000` escape, so every string of an
  `item_data`, `gsi_pending`, `stream_pending`, `stream_records`, or
  `backup_items` document goes through the escape in
  `extenddb_storage::util::escape_control`: U+0000 is stored as U+0001 U+0001
  and U+0001 as U+0001 U+0002; every other character is unchanged, so ordinary
  data is stored exactly as before. SQL that addresses an attribute by name
  inside `item_data` (vector search filters) uses the escaped name.
  PostgreSQL `TEXT` rejects the byte too. The key columns are not escaped:
  they hold the key text as an earlier release stored it, and
  `data::key_text` refuses a table or index key value that holds U+0000 with
  a `ValidationException` (see
  [Differences from DynamoDB](../differences-from-dynamodb.md)). The MongoDB
  backend escapes the BSON field names of a document in which a name holds
  U+0000 and marks the document with `names_escaped`; it decodes only marked
  documents, so a document an earlier release wrote reads back as written.
  BSON string values are length-prefixed and hold the byte as is. Documents
  written before the escape existed are re-encoded once on PostgreSQL by
  catalog migration 13, `escape_control_chars` (see the upgrade manual).

- **GSI tables**: GSI tables include base table primary key columns (`base_pk`,
  `base_sk_*`) as actual SQL columns (not just inside `item_data` JSONB). This
  is required because: (1) GSI keys are not unique (two base table items can
  project to the same GSI key), so the base table PK is needed for uniqueness;
  (2) pagination requires a tiebreaker when GSI keys collide; (3) the base
  table PK is needed to look up the full item for projections.

- **GSI consistency**: GSI updates are asynchronous by default (10ms delay) to
  match DynamoDB behavior. LSI updates are always synchronous. See §6 for
  details on the propagation delay model.

### 5.2 Connection Pooling

The sketch below and the read replica mode of section 5.3 are a proposal, not code in this repository. Today the
backend serves every item read and write from `data_pool`. The sketch predates the split into a catalog pool and a
data pool: its `pool` stands for today's `data_pool`. `PostgresStorageConfig` refuses unknown fields, so a
configuration carrying `read_replica_url` or `read_replica_pool_size` stops the server at startup.

```rust
use sqlx::postgres::PgPoolOptions;

pub struct PostgresEngine {
    /// Primary connection pool — used for all writes and consistent reads.
    pool: PgPool,
    /// Optional read replica pool — used for eventually consistent reads
    /// (ConsistentRead=false). When None, all reads use the primary pool.
    read_pool: Option<PgPool>,
}

impl PostgresEngine {
    pub async fn new(config: &PostgresConfig) -> Result<Self, StorageError> {
        let pool = PgPoolOptions::new()
            .max_connections(config.pool_size)
            .connect(&config.connection_string)
            .await
            .map_err(|e| StorageError::Connection(e.to_string()))?;

        let read_pool = match &config.read_replica_url {
            Some(url) => {
                let rp = PgPoolOptions::new()
                    .max_connections(config.read_replica_pool_size.unwrap_or(config.pool_size))
                    .connect(url)
                    .await
                    .map_err(|e| StorageError::Connection(format!("read replica: {e}")))?;
                Some(rp)
            }
            None => None,
        };

        Ok(Self { pool, read_pool })
    }

    /// Returns the appropriate connection pool for a read operation.
    /// Uses the read replica for eventually consistent reads (when available),
    /// falls back to the primary pool otherwise.
    fn read_pool(&self, consistent_read: bool) -> &PgPool {
        if consistent_read {
            &self.pool
        } else {
            self.read_pool.as_ref().unwrap_or(&self.pool)
        }
    }
}
```

### 5.3 Read Consistency Model

DynamoDB supports two read consistency modes: strongly consistent and eventually consistent (the default). The
PostgreSQL backend in this repository serves every item read and write from `data_pool`; the `read_pool` and
`read_replica_url` in the sketch above are a proposal for a read replica mode, not code that exists.

**Single-node mode (what the backend does today):** Base table and local secondary index reads are strongly consistent
regardless of the `consistent_read` flag. This is strictly stronger than the DynamoDB spec and compatible with all
applications. Global secondary index rows go through the propagation queue (section 6), so a read on a GSI can lag the
base table, as on the service. The `consistent_read` parameter is accepted and correctly reflected in capacity
calculations (eventually consistent reads consume 0.5 RCU vs 1.0 RCU for strongly consistent).

**Read replica mode (proposed, `read_replica_url` configured):** Eventually consistent reads (`consistent_read=false`)
would be routed to a PostgreSQL streaming replica that is a few milliseconds behind the primary. Strongly consistent
reads (`consistent_read=true`) would always read from the primary. This mirrors how DynamoDB achieves eventual
consistency through storage node replicas and surfaces the class of bugs that applications meet in production
DynamoDB (a read after a write without `ConsistentRead=true` returning the earlier value).

**Which operations are affected:**
- `GetItem`: uses `consistent_read` field (default `false` in DynamoDB)
- `Query`: uses `consistent_read` field (default `false` in DynamoDB)
- `Scan`: uses `consistent_read` field (default `false` in DynamoDB)
- `BatchGetItem`: uses per-table `consistent_read` field
- `TransactGetItems`: always strongly consistent (DynamoDB spec: serializable isolation)
- All write operations: always use the primary pool

In the proposal, a `read_pool()` helper on `PostgresEngine` encapsulates this routing and every read implementation
calls it instead of `&self.data_pool` directly.

### 5.4 Query Translation

The storage backend translates `KeyCondition` to SQL:

```rust
// KeyCondition { pk_name: "user_id", pk_value: "alice", sort: Some(BeginsWith("2024")) }
// →
// SELECT item_data FROM _ddb_Users WHERE pk = $1 AND sk_s >= $2 AND sk_s < $3
// params: ["alice", "2024", "2025"]  -- $3 is prefix with last char incremented
```

For sort key conditions:
| SortKeyCondition | SQL |
|-----------------|-----|
| `Eq(v)` | `sk_x = $n` |
| `Lt(v)` | `sk_x < $n` |
| `Le(v)` | `sk_x <= $n` |
| `Gt(v)` | `sk_x > $n` |
| `Ge(v)` | `sk_x >= $n` |
| `Between(a, b)` | `sk_x BETWEEN $n AND $m` |
| `BeginsWith(s)` | `sk_x >= $n AND sk_x < $m` (where `$m` = prefix upper bound, see algorithm below) |

> **Note on `sk_x`:** The actual column name (`sk_s`, `sk_n`, `sk_b`) is determined by the sort key's 
> `AttributeDefinition` type, looked up from table metadata at query time. `BeginsWith` only applies to `S` and `B`
> type sort keys.

> **Note on `BeginsWith`:** Using a range scan (`>= prefix AND < prefix_next`) instead of SQL `LIKE` avoids two
> problems: (1) `%` and `_` characters in the prefix would be interpreted as LIKE wildcards, causing incorrect matches;
> (2) range scans are more B-tree index friendly than LIKE patterns.

> **`BeginsWith` upper bound algorithm:** The upper bound is computed by stripping trailing `0xFF` bytes, then
> incrementing the last non-`0xFF` byte. If the prefix is entirely `0xFF` bytes, there is no upper bound (scan to end
> of partition). For string sort keys, operate on raw UTF-8 bytes, not characters.

```rust
fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut upper = prefix.to_vec();
    while upper.last() == Some(&0xFF) {
        upper.pop();
    }
    if upper.is_empty() {
        return None; // all 0xFF — no upper bound, scan to end
    }
    *upper.last_mut().unwrap() += 1;
    Some(upper)
}
// When None is returned, the SQL omits the upper bound:
//   sk_x >= $n  (no AND sk_x < $m)
```

### 5.5 Transaction Support

TransactWriteItems maps to a PostgreSQL transaction:

```rust
async fn transact_write_items(&self, input: TransactWriteInput) -> Result<...> {
    let mut tx = self.pool.begin().await?;
    for item in &input.items {
        match item {
            TransactWriteItem::Put { .. } => { /* INSERT/UPSERT within tx */ }
            TransactWriteItem::Delete { .. } => { /* SELECT FOR UPDATE + DELETE within tx */ }
            TransactWriteItem::Update { .. } => { /* UPDATE within tx */ }
            TransactWriteItem::ConditionCheck { .. } => { /* SELECT FOR UPDATE + evaluate */ }
        }
    }
    tx.commit().await?;
    Ok(...)
}
```

The ops run in table and key order. A ConditionCheck or Delete that finds no row inserts the key and deletes it again, so the key's unique index entry stays with the transaction and any concurrent create of the item waits until the transaction commits or rolls back.

### 5.6 Migrations

The catalog migrations are the numbered list every backend shares
([ADR-0023](../adr/0023-catalog-migrations.md)). PostgreSQL's bodies are SQL files embedded in the
binary at compile time via `include_str!`. The shared runner applies them in id order and records
each body in the `extenddb_migrations` ledger of the database it changed, and every id in the
catalog's ledger. The
`schema_history` table of a catalog that 0.1.14 or an earlier release
created stays in place and is not read.

Migration files are named by id:
```
migrations/
└── 0001_baseline.sql
```

## 6. GSI Consistency Model

**Decision:** GSI updates are **asynchronous by default** with a configurable
propagation delay. LSI updates are always synchronous.

**Implementation:**
- Each GSI has an optional `propagation_delay_ms` column in the `indexes` table
- If `propagation_delay_ms` is `NULL` or negative, the system default is used
  (default: 10ms, configurable via `index_propagation_delay_ms` setting)
- If `propagation_delay_ms` is `0`, the GSI is updated synchronously in the
  same transaction as the base table write
- If `propagation_delay_ms` is positive, the GSI update is enqueued and applied
  after a random delay within `[0, propagation_delay_ms]`
- LSIs are always synchronous (delay is ignored) to match DynamoDB behavior

**Rationale:**
- **Matches DynamoDB semantics**: Real DynamoDB GSIs are eventually consistent
  with propagation delays typically in the range of milliseconds to seconds
- **Surfaces real bugs**: Applications that incorrectly assume immediate GSI
  consistency will fail in ExtendDB just as they would in production DynamoDB
- **Configurable**: Can be set to 0ms for synchronous behavior when needed for
  testing or specific use cases

**Trade-off:** Asynchronous GSI updates add complexity (queue, workers, delay
tracking) but provide higher fidelity to DynamoDB behavior. The synchronous
mode (delay=0) is available for applications that need it.

### 6.1 Table Status Enforcement

All data plane operations (PutItem, GetItem, Query, etc.) must check `table_status` before proceeding. If the table is
not `ACTIVE`, return `StorageError::TableNotActive` (mapped to `ResourceInUseException`). `DeleteTable` must:

1. Atomically set `table_status` to `DELETING` (using `UPDATE ... WHERE table_status = 'ACTIVE'`. If zero rows are
 affected, another operation is already changing the table: return `ResourceInUseException`)
2. Perform the operation
3. Remove the row (see 6.1.1)

This prevents concurrent DDL operations on the same table.

`UpdateTable` keeps `table_status` `ACTIVE`. A `ProvisionedThroughput`, `BillingMode`, `TableClass` or
`StreamSpecification` change writes now plus `control_plane_delay_seconds` to `status_transition_at`, and
`reported_status` (`crates/storage/src/util/mod.rs`) reports `UPDATING` until that instant. A member equal to the
stored value is no change and writes nothing there (`enters_updating`). In that time the backend refuses another
change of the units or the billing mode (`changes_capacity`) with `capacity_change_in_window`, which the engine answers
as `ResourceInUseException`. The backend decides this in the write that would open the window: under the row lock on
PostgreSQL, in the write transaction on SQLite, and on Cassandra and MongoDB with a condition on the
`status_transition_at` value that the request read. So of such changes sent at the same moment, one applies. The table
serves every other request as an `ACTIVE` table does.

### 6.1.1 Async Control Plane Transitions (Phase 1c)

Real DynamoDB control plane operations are not instantaneous: `CreateTable` returns `CREATING` status and the table
transitions to `ACTIVE` asynchronously. ExtendDB emulates this behavior.

**Implementation:**

- A `status_transition_at TIMESTAMPTZ` column on the `tables` table records when a pending transition should fire.
When `NULL`, no transition is pending. On an `ACTIVE` row it holds the end of the `UPDATING` time of an `UpdateTable`
change (6.1), and the value stays in the row after that instant.
- `CreateTable` inserts with `table_status = 'CREATING'` and sets `status_transition_at` to
`NOW() + control_plane_delay_seconds`. The delay is read from the settings table via a subquery in the same INSERT
(no extra round-trip).
- `DeleteTable` sets `table_status = 'DELETING'` with a scheduled transition time. The row, its indexes, and tags are
removed when the transition fires.
- A background poller processes pending transitions. `CREATING → ACTIVE` is a single UPDATE; `DELETING → removed`
uses `DELETE ... FOR UPDATE SKIP LOCKED ... RETURNING` for concurrent safety.
- On startup, `process_control_plane_transitions()` recovers any in-flight
  operations from a previous server instance.
- A partial index (`idx_tables_pending_transition ON tables
  (status_transition_at) WHERE status_transition_at IS NOT NULL`) keeps the
  poller query efficient regardless of table count.

**Design decisions and future direction (from Phase 1c human review):**

- The single-column approach works because each table has exactly one pending status transition at a time. Index-level
transitions (e.g., GSI backfill) will need a separate `status_transition_at`
on the `indexes` table when GSI operations are implemented.
- The poller interval will be increased to 10 seconds at idle, with control
  plane operations poking the poller to wake up immediately and backoff
  appropriately (Phase 2).
- The default delay will be randomized to `[5, 20]` seconds for more realistic
  DynamoDB emulation (Phase 2).
- Startup recovery will reset stuck `CREATING` tables to
  `NOW() + random[5, 20]` instead of instant activation (Phase 2).
- `control_plane_delay_seconds` is a runtime setting (0-300 range), managed
  via `extenddb settings set`. It is not a `.toml` config key.

**Crash recovery and in-flight operation tracking:**

The `status_transition_at` column on the `tables` table serves as the
in-flight operation tracker. When the ExtendDB server shuts down (cleanly or
via crash) while tables have pending transitions, the state is durable in
PostgreSQL. On the next startup, `process_control_plane_transitions()` scans
for rows where `status_transition_at IS NOT NULL AND
status_transition_at <= NOW()` and completes them immediately. Rows where
`status_transition_at` is in the future are left for the background poller.

This column-on-tables approach is sufficient while control plane operations map 1:1 to table status changes
(`CREATING → ACTIVE`, `DELETING → removed`). A separate `control_plane_operations` table becomes necessary when:
- Operations span multiple catalog entities (e.g., GSI backfill touches both `indexes` and data tables)
- Operations have intermediate states beyond a single status flip (e.g., multi-step UpdateTable)
- Audit or observability requires a history of completed operations, not just pending ones

Until those requirements arise, the single-column approach avoids the complexity of a separate job queue while providing
full crash recovery.

### 6.2 GSI backfill when UpdateTable adds an index

When `UpdateTable` adds a new GSI to a table with existing data, the PostgreSQL backend
(`crates/storage-postgres/src/data/gsi_build.rs`, which has the full ordering argument):

1. Creates the GSI's data table, then commits its `indexes` row as `CREATING`. Every write reads the catalog,
   so from that commit on writes maintain the index the same way as an `ACTIVE` one, inline or through the
   propagation queue.
2. Waits one second, then takes `LOCK TABLE ... IN SHARE MODE` on the base table and releases it at once. The
   lock waits for writes already in flight; writes arriving meanwhile queue behind it, each holding a data pool
   connection, so the request carries a lock timeout (one second over `deadlock_timeout`) and is retried a few
   times with growing pauses. The wait and a time check on the write side (a write that took more than 500 ms
   from its catalog read re-reads it and queues a repair for any GSI it missed; a write with no transaction
   queues that repair after its own statement, and loses it if the process dies in between) together cover
   writes that read the catalog just before the index row committed: the catalog and the data tables are
   separate databases, so no transaction can tell those writes the index exists. A bulk put batch reads the
   catalog once for all its rows and makes the same check once, before it commits: when more than 500 ms have
   passed since that read, it re-reads the catalog and, for each GSI the re-read finds that the first read did
   not, queues a repair for every row it wrote. A batch retried after a deadlock keeps the index set and the
   timestamp of its first read. With PostgreSQL's default `deadlock_timeout` of one second, a retry comes more
   than 500 ms after that read and re-reads the catalog before it commits; a retry that comes sooner, under a
   shorter `deadlock_timeout`, does not re-read and, like a batch that commits within 500 ms, is covered by the
   `LOCK TABLE` in this step, which waits for the table lock the batch holds until it commits.
3. Scans the base table in keyset pages (256 rows, `FOR SHARE SKIP LOCKED`, skipped rows taken one at a time
   afterwards), writing each item's current state into the index, then deletes index rows whose item is gone.
4. Sets the status to `ACTIVE`. A build that fails for a transient reason (a conflict, a timeout, a lost
   connection, an exhausted connection pool) leaves the index `CREATING`, and a background worker finishes it.
   One that would fail every time is logged at error level and its index removed, so `DescribeTable` no longer
   lists the index and the `Create` can be sent again. `UpdateTable` has answered before either happens.

Queued GSI updates apply the item's state at apply time rather than the image the row carried, so a queue row
applied late, twice, or after the backfill wrote a newer state cannot leave the index behind the table. The
worker reads the base row under `FOR SHARE` for that, so a queued update and a concurrent write to the same item
now wait for each other where before they did not meet.

`UpdateTable` returns once step 1 has committed, with the index `CREATING`; steps 2 to 4 run in a task of their
own. The task first takes one of the server process's GSI build slots (`GSI_BUILD_SLOTS`, four, shared with the
background worker), waiting for one with no database connection open when all are taken, so a client that adds
indexes to many tables in a row does not start every build at once. While a GSI is `CREATING`, a Query or Scan
naming it is refused with ValidationException "Cannot read from backfilling global secondary index: <name>", the
service's answer in its backfilling phase; DeleteTable is refused with ResourceInUseException; and a GSI Create,
or a Delete of another GSI, on the table is refused with LimitExceededException. A Delete of the building GSI is not
refused. A PartiQL statement that reads the building GSI gets the answers for an index the table does not have. A
reviewer measured other answers on the service on 2026-11-27. The project has not reproduced them (see
`docs/differences-from-dynamodb.md`). A DeleteTable that goes ahead stops the propagation queue for the table (a
`vector_index_holds` row, which the claim query honours) and deletes its pending rows before it drops any data table,
so a worker holding a claimed row and waiting on the base table cannot deadlock with the drop.

A GSI Delete commits the catalog change and then drops the index's data table. A write whose catalog read came
before the Delete writes each GSI under a savepoint, so a GSI whose table is gone is rolled back to the savepoint
and skipped. A Delete that comes after the write's first statement on the index table waits for the write to commit,
because the drop needs the lock the write holds.

A bulk put Start and an `UpdateTable` that creates a GSI on the same table are checked against each other inside the
transaction that acts. On PostgreSQL the Start reads the `tables` row `FOR SHARE` and counts the table's indexes that
are not `ACTIVE`, and `UpdateTable` reads it `FOR UPDATE` and counts the table's non-terminal bulk operations; both
rows live in the catalog database. On SQLite both checks run inside `BEGIN IMMEDIATE` under the engine's write lock.
A GSI build in the same process is also counted in memory, so a Start called during a build, or waiting behind one,
is refused. On PostgreSQL the build is counted from immediately before its catalog commit, while `UpdateTable` still
holds the `tables` row, to the return of `UpdateTable`. So a creation that is refused or fails before its commit
refuses no Start. The backfill runs after the return in a task of its own, and a Start reads the index `CREATING`
until the backfill sets it `ACTIVE`. A Start called during the backfill is accepted only when its transaction reads
the index after that. A Start whose `tables`
row is gone, because `DeleteTable` removed it after the handler's lookup, is refused as for a `DELETING` table.

On PostgreSQL an `UpdateTable` that creates a GSI takes a second connection for the index's data table while it
holds the `tables` row, and each Start holds a connection while it waits for its locks. The Start therefore waits
for its account's advisory lock under a `lock_timeout` of 200 ms, and then takes the row `FOR SHARE NOWAIT`. A wait
past the timeout, or a row another transaction holds, rolls the attempt back, which returns its connection to the
pool, and the Start tries again after a pause of 10 ms, doubling to at most 200 ms. The row's other holders are
`UpdateTable`, `DeleteTable`, `UpdateTimeToLive`, the TTL index build and the size refresh, each for a few statements;
a `NOWAIT` lock does not queue, so a statement that updated a `tables` row back to back would keep a Start on that
table retrying until its deadline. After 30 seconds the Start
answers `ServiceUnavailable`, which SDKs retry. The advisory lock is never held while a Start waits for a row, so
Starts waiting on one table's row do not delay the account's Starts on other tables; and only the Start holding the
advisory lock holds a table's row, so a stream of Starts on a table does not keep `UpdateTable` or `DeleteTable` on
it waiting. The statements after the two locks, the read of the table's index states among them, run with no
`lock_timeout`.

## 7. Pagination Token Encoding

`ExclusiveStartKey` and `LastEvaluatedKey` use the same format: a map of key attribute names to `AttributeValue`s,
serialized as standard DynamoDB JSON.

```rust
/// LastEvaluatedKey is the primary key of the last item evaluated.
/// For a base table: { "pk_name": {"S": "val"}, "sk_name": {"N": "42"} }
/// For a GSI: { "gsi_pk": {"S": "val"}, "gsi_sk": {"S": "val"}, "table_pk": {"S": "val"}, "table_sk": {"N": "42"} }
pub type PaginationKey = BTreeMap<String, AttributeValue>;
```

The PostgreSQL and SQLite backends translate this to a SQL `WHERE` clause. The
cursor compares the same columns the statement's `ORDER BY` sorts on, in the
same order and in the same direction. So the predicate is one row comparison,
`>` for a forward page and `<` for a reverse one. It is a plain comparison when
the cursor has one column. In every shape below, a key index whose columns
follow the cursor's serves the page. The page comes out in order with no sort
step, except the Scan on an index with more than one RANGE attribute (see
Index Scan). For the base table Scan and Query that index is the primary key.
For a GSI or LSI it is the
ordering index `(pk, sk_*, base_pk, base_sk_*)`. A hash-only index has no
ordering index, because `create_index_data_table` creates one only when the
index declares a sort key. Its page comes from the primary key
`(pk, base_pk, base_sk_*)` or from the base-key index `(base_pk, base_sk_*)`
with a filter on `pk`. All of this holds on tables created with the collated
key columns. On older PostgreSQL tables the key columns keep the database
collation, so the indexes do not serve a `COLLATE "C"` predicate or
`ORDER BY`. The statements put `COLLATE "C"` on `base_pk` and on every string
sort key column. Where the first cursor column other than `pk` is one of
these, PostgreSQL reads the rows through the `pk` prefix of the key index. It
then filters the cursor and sorts the rest, on every page (technical debt
C-11). Where a later cursor column is one of these, PostgreSQL seeks on the
leading columns and sorts the rest (Incremental Sort). The statements below
show PostgreSQL. SQLite emits the same shape with `?` placeholders and without
`COLLATE`, because its text columns already compare by byte value.

The plans here are for the statements shown, which carry no sort key
condition. With an equality on the index sort key, PostgreSQL planned a Sort
over a Bitmap Index Scan on every GSI page. A `BETWEEN` kept the Index Scan.
On an LSI with 50 items per sort key value, both plans of each page with an
equality were an Index Scan at Query Limit 10. At Query Limit 100, the custom plan of the
first page was a Sort over a Bitmap Heap Scan. SQLite seeks on the condition's
terms and applies the cursor as a filter.

**Base table Scan:**
```sql
WHERE (pk, sk_n) > ($last_pk, $last_sk)
ORDER BY pk, sk_n
```

**Base table Query:** the key condition fixes `pk`, so the sort key alone is
the cursor. `ScanIndexForward = false` flips the comparison and the sort:
```sql
WHERE pk = $pk AND sk_n > $last_sk
ORDER BY sk_n ASC
```
```sql
WHERE pk = $pk AND sk_n < $last_sk
ORDER BY sk_n DESC
```

**GSI Query (forward):**
GSI keys are not unique, so the base table primary key follows the index sort
key as a tiebreaker, in the cursor and in the `ORDER BY`:
```sql
WHERE pk = $gsi_pk
  AND (sk_s COLLATE "C", base_pk COLLATE "C", base_sk_n) > ($gsi_sk, $base_pk, $base_sk)
ORDER BY sk_s COLLATE "C" ASC, base_pk COLLATE "C" ASC, base_sk_n ASC
```

**GSI Query (reverse, `ScanIndexForward = false`):** every column runs
backwards, the base-key tiebreaker included, so the cursor stays a row
comparison and the page sequence is the exact mirror of the forward one. The
service has the same mirror property: a reverse Query returns the forward
order reversed, among items that share an index sort key and among the items
of a hash-only index partition (measured 2026-09-17). An ascending tiebreaker
under a descending sort key is not a mirror, so the reverse cursor compares
every column, the tiebreaker included, with `<`.
```sql
WHERE pk = $gsi_pk
  AND (sk_s COLLATE "C", base_pk COLLATE "C", base_sk_n) < ($gsi_sk, $base_pk, $base_sk)
ORDER BY sk_s COLLATE "C" DESC, base_pk COLLATE "C" DESC, base_sk_n DESC
```

**GSI with more than one RANGE attribute:** every RANGE attribute of the index
key schema has its own column (`sk_s`, `sk2_n`, ...), in key-schema order. All
of them precede the base key in the cursor and in the `ORDER BY`. A GSI with
RANGE attributes `r1` (S) and `r2` (N) over a base table with a numeric sort
key compares four columns. The ordering index
`(pk, sk_s, sk2_n, base_pk, base_sk_n)` serves the page in one seek in both
directions:
```sql
WHERE pk = $gsi_pk
  AND (sk_s COLLATE "C", sk2_n, base_pk COLLATE "C", base_sk_n) > ($r1, $r2, $base_pk, $base_sk)
ORDER BY sk_s COLLATE "C" ASC, sk2_n ASC, base_pk COLLATE "C" ASC, base_sk_n ASC
```

**LSI Query:** an LSI cursor compares the index sort key, then `base_pk`, then
the base sort key. These are the three columns of the GSI cursor above, and the
`ORDER BY` lists them in the same order. The cursor is one row comparison. On
every column, the cursor and the `ORDER BY` run in the direction of
`ScanIndexForward`: `>` and `ASC` forward, `<` and `DESC` in reverse. Every row of an LSI partition
stores the queried partition key as `base_pk`. The cursor binds the start key's
partition key for it, and request validation refuses a start key from another
partition. So `base_pk` compares equal on every row, and the order
and page boundaries are those of the index sort key and the base sort key.
Including `base_pk` makes the `ORDER BY` match the ordering index
`(pk, sk_s, base_pk, base_sk_n)` after the fixed `pk`. The index can then return
the page in order without a sort step. With `(sk_s, base_sk_n)` alone, the index
orders `sk_s` only, and the database sorts the rows that share an index sort
key value. PostgreSQL adds an Incremental Sort when the key condition leaves
several index sort key values. It adds a Sort when an equality on the index sort
key leaves one. SQLite adds a temporary B-tree.
```sql
WHERE pk = $lsi_pk
  AND (sk_s COLLATE "C", base_pk COLLATE "C", base_sk_n) > ($lsi_sk, $base_pk, $base_sk)
ORDER BY sk_s COLLATE "C" ASC, base_pk COLLATE "C" ASC, base_sk_n ASC
```

**Hash-only index:** there is no index sort key, so the cursor is the base
primary key alone, `(base_pk COLLATE "C", base_sk_n) > ($base_pk, $base_sk)`
forward and `<` in reverse.

**Index Scan:** a Scan on an index has no fixed partition, so the cursor
compares the whole index row key, `pk` first. On a GSI or LSI with one sort
key the cursor is
`(pk, sk_s COLLATE "C", base_pk COLLATE "C", base_sk_n) > ($last_pk, $last_sk, $base_pk, $base_sk)`,
with `ORDER BY pk, sk_s COLLATE "C", base_pk COLLATE "C", base_sk_n`. On a
hash-only index it is `(pk, base_pk COLLATE "C", base_sk_n) > ($last_pk, $base_pk, $base_sk)`,
with `ORDER BY pk, base_pk COLLATE "C", base_sk_n`. The ordering index serves
the LSI Scan with no sort step. The primary key serves the hash-only index
Scan. A Scan on an index
with more than one RANGE attribute compares and orders by the first RANGE
column only (`sk_s`, `sk_n` or `sk_b`), ahead of `base_pk`. That is still a
total order, because the cursor holds the full base key. The ordering index
does not serve it without a sort step: PostgreSQL adds an Incremental Sort,
SQLite a temporary B-tree.

On a base table without a sort key, the Scan cursor is `pk > $last_pk` with
`ORDER BY pk`. A Query with an `ExclusiveStartKey` on such a table is refused
with `ValidationException` (`The provided exclusive start key is invalid`)
before it reaches storage (`crates/engine/src/start_key.rs`), because the key
condition fixes the only key column. The `base_sk_*` column drops out of every
index cursor, Query and Scan alike. A GSI Query cursor is then
`(sk_s COLLATE "C", base_pk COLLATE "C")`, a
hash-only index Query cursor is `base_pk COLLATE "C"` alone, and an LSI cannot
exist.

For GSI queries, the pagination key includes both the GSI key attributes and the base table primary key (needed to
uniquely identify the position, since GSI keys are not unique). This is why the GSI PostgreSQL table includes `base_pk`
and `base_sk_*` as actual columns.

## 8. Parallel Scan Segment Assignment

`Segment` and `TotalSegments` map to PostgreSQL via hash-based partitioning of the primary key:

```sql
-- Scan segment 2 of 4 total segments:
SELECT item_data FROM _ddb_Users
WHERE (hashtext(pk)::bigint & x'7FFFFFFF'::bigint) % 4 = 2
ORDER BY pk, sk_s
LIMIT $limit;
```

`hashtext()` is a built-in PostgreSQL function that produces a deterministic
int32 hash. We cast to `bigint` and mask with `0x7FFFFFFF` to ensure a
non-negative result (avoiding the `abs(INT_MIN)` overflow edge case where
`abs(-2147483648)` returns a negative value in PostgreSQL). Using modulo
arithmetic assigns each partition key to exactly one segment, ensuring:
- Every item appears in exactly one segment (no duplicates, no gaps)
- Segments can be scanned in parallel by independent workers
- The assignment is deterministic (same item always in same segment)

> **Portability note:** `hashtext()` is PostgreSQL-specific. Segment
> assignment is not guaranteed to be consistent across different storage
> backends. If cross-backend consistency is needed in the future, define a
> hash function in the `core` crate (e.g., CRC32 of the partition key bytes)
> that all backends use, and pass the pre-computed segment filter to the
> storage backend.
> crate (e.g., CRC32 of the partition key bytes) that all backends use, and pass the pre-computed segment filter to the
> storage backend.

## 9. Idempotency Token Storage

`TransactWriteItems` supports `ClientRequestToken` for idempotency. Tokens are stored in a dedicated table, scoped per account:

```sql
CREATE TABLE idempotency_tokens (
    account_id  TEXT NOT NULL,
    token       TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (account_id, token)
);
CREATE INDEX ON idempotency_tokens(created_at);
```

**Flow:**
1. Before executing a transaction, look up `(account_id, token)`
2. If found with a matching fingerprint: treat as an idempotent replay and
   return success without re-applying the writes
3. If not found: execute the transaction and store `(account_id, token,
   fingerprint)` atomically in the same PostgreSQL transaction
4. Background cleanup: delete tokens older than 10 minutes (matching
   DynamoDB's idempotency window)

The token is scoped to `account_id`: a `ClientRequestToken` is unique per
account in DynamoDB, so the same token value from two accounts never collides.
If a request arrives with the same `(account_id, token)` but a different
fingerprint, return `IdempotentParameterMismatchException`.

The `token` the engine gives a backend (`IdempotencyKey::token`) is the
stored form of the `ClientRequestToken`: each `\` doubled and each U+0000
written `\0`, because a PostgreSQL `text` column holds no U+0000. Two tokens
never share a stored form, and a token of `[a-zA-Z0-9-]` is stored as sent.
The fingerprint uses the token as sent.

The fingerprint (`compute_fingerprint` in
`crates/engine/src/transact_write_helpers.rs`) is an HMAC-SHA256 keyed by the
token. It hashes the request's `TransactItems` JSON, then its
`ReturnConsumedCapacity` and `ReturnItemCollectionMetrics`. Each of the two
fields adds to the hashed input only when it is not `NONE`. The service treats
an absent field as `NONE` and refuses a replay that changes either field. The
stored value is the first 64 bits of the HMAC, as 16 hex characters. For a
`TransactWriteItems` request, the fingerprint hashes the items as the request
writes them. Some retries that the service replays therefore answer the
mismatch in ExtendDB (see "Transactions" in
`docs/differences-from-dynamodb.md`). ExtendDB translates an
`ExecuteTransaction` write into a `TransactWriteItems` request before it
computes the fingerprint. It builds the `TransactItems` from the parsed
statements and copies the request's token and `ReturnConsumedCapacity`. The
same fingerprint then decides the replays of the write.

## 10. Backend Plugin Architecture

ExtendDB uses a factory pattern with compile-time registration to enable
pluggable storage backends. The `bin` crate selects a backend by name, invokes
its factory function, and receives trait objects that are passed to the server
and engine layers.

### 10.1 ServerComponents

Backends return a `ServerComponents` struct containing all trait objects needed by the server:

```rust
pub struct ServerComponents {
    /// Storage engine for all data/metadata operations
    pub engine: Arc<dyn StorageEngine>,
    
    /// Catalog store for management API operations
    pub catalog_store: Arc<dyn CatalogStore>,
    
    /// Auth provider (wraps credential store internally)
    pub auth_provider: Arc<dyn AuthProvider>,
    
    /// Optional backend-specific runtime hooks for worker spawning
    pub runtime_hooks: Option<Box<dyn ServerRuntimeHooks>>,
}
```

### 10.2 Factory Function Type

```rust
pub type ServerComponentsFactory =
    fn(
        &dyn StorageConfig,
        &str,
    ) -> Pin<Box<dyn Future<Output = Result<ServerComponents, BackendError>> + Send>>;
```

The factory receives:
- `&dyn StorageConfig`: Connection string, pool size, and other backend-agnostic config
- `&str`: AWS region for ARN construction

It returns a `Future` that resolves to `ServerComponents` or `BackendError`.

### 10.3 Backend Installation from a Thin `main`

There is no registry and no auto-registration. **A binary serves exactly one
backend**, and its `main` installs that backend once before dispatching any
subcommand:

```rust
// crates/bin/src/main.rs, the reference thin bin
fn main() -> anyhow::Result<()> {
    extenddb_storage::set_backend(extenddb_storage_postgres::backend())?;
    extenddb_app::run(extenddb_app::BuildInfo { /* ... */ })
}
```

`backend()` returns a `Backend` value carrying the backend's name and its
factories (`bootstrapper`, `storage_config`, `operations`, `settings_store`,
`diagnostics_store`, and the server components factory). `set_backend` stores it in
a `OnceLock`, so a second call returns `BackendAlreadySet` and the first one wins.
The config file's `backend` key is validated against the installed backend's name
rather than driving dispatch, so a mistyped name is a startup error rather than an
unknown-backend failure later.

This replaced two earlier mechanisms, and the reasons are worth knowing before
reintroducing either. `inventory`-based auto-registration relied on the linker
preserving `submit!` statics, which only happened if the binary referenced the
backend crate: an invisible, compiles-fine failure mode. A name-keyed registry
fixed that but kept string dispatch, which allows a class of runtime error that
cannot exist now, because there is nothing to look up.

A backend supplies one `backend()` function returning that value. Its fields are
factories, and the server-components one carries the body that used to live in the
registration:

```rust
// In crates/storage-postgres/src/lib.rs
pub fn backend() -> extenddb_storage::Backend {
    extenddb_storage::Backend {
        name: "postgres",
        bootstrapper: |config_path, cli_args| { /* ... */ },
        storage_config: |table| { /* ... */ },
        operations: &operations::PostgresOperationsEngine,
        settings_store: |config| { /* ... */ },
        diagnostics_store: |config| { /* ... */ },
        server_components: server_components_factory,
    }
}

// and the factory itself, a free function with the body the registry used to hold
fn server_components_factory(config: &StorageConfig, region: &str) -> /* ... */ {
    {
        backend: "postgres",
        factory: |config, region| {
            Box::pin(async move {
                // Extract config
                let connection_string = config.connection_config().to_string();
                let max_connections = config.max_connections();
                
                // Create PostgreSQL engine
                let pg_config = PostgresConfig {
                    connection_string: connection_string.clone(),
                    pool_size: max_connections,
                    max_item_size_bytes: 400_000,
                };
                
                let engine = PostgresEngine::new(&pg_config, region)
                    .await
                    .map_err(|e| BackendError::ConnectionFailed {
                        backend: "postgres".to_string(),
                        details: e.to_string(),
                    })?;
                
                // Verify catalog version
                engine.check_catalog_version().await?;
                
                // Verify every embedded data migration is recorded in the
                // data database (the catalog version does not cover it)
                engine.check_data_migrations().await?;
                
                // Recover control plane state
                engine.process_control_plane_transitions().await?;
                
                let engine = Arc::new(engine);
                
                // Create catalog store (same engine, different Arc)
                let catalog_store = engine.clone() as Arc<dyn CatalogStore>;
                
                // Create auth provider
                let credential_adapter = Arc::new(StorageCredentialAdapter::new(
                    engine.clone()
                ));
                let auth_provider = Arc::new(BuiltinAuthProvider::new(
                    credential_adapter,
                    catalog_store.clone(),
                ));
                
                // Create runtime hooks
                let runtime_hooks = Some(Box::new(PostgresRuntimeHooks::new(
                    engine.clone(),
                    /* ... backend-specific state ... */
                )) as Box<dyn ServerRuntimeHooks>);
                
                Ok(ServerComponents {
                    engine,
                    catalog_store,
                    auth_provider,
                    runtime_hooks,
                })
            })
        },
    }
}
```

The installed `Backend` carries this factory, and the `storage` crate invokes it
through the installed value. There is no lookup by name: the only backend a
process can reach is the one its `main` installed.

### 10.4 Backend Selection in cmd_serve

```rust
// In bin/src/cmd_serve.rs
let components = create_server_components(
    &config.storage.backend,  // "postgres"
    &config.storage,
    &config.server.region,
)
.await?;

// Pass trait objects to server
let app_state = AppState {
    engine: components.engine,
    catalog_store: components.catalog_store,
    auth_provider: components.auth_provider,
    metrics: Arc::new(MetricsCollector::new()),
    // ...
};

// Spawn backend-agnostic workers (6 workers)
spawn_backend_agnostic_workers(&app_state);

// Spawn backend-specific workers (if any)
if let Some(hooks) = components.runtime_hooks {
    let ctx = WorkerContext {
        metrics: app_state.metrics.clone(),
        catalog_store: components.catalog_store.clone(),
        reload_handle: app_state.reload_handle.clone(),
        config_log_level: config.logging.level.clone(),
    };
    hooks.spawn_workers(&ctx).await;
}

// Start HTTP server
server.run().await?;
```

The `cmd_serve` module has no PostgreSQL imports or dependencies. It receives trait objects and calls their methods.

### 10.5 RuntimeHooks: Backend-Specific Workers

Backends implement `ServerRuntimeHooks` to spawn workers that need access to backend-specific state:

```rust
#[async_trait]
pub trait ServerRuntimeHooks: Send + Sync {
    /// Spawn backend-specific workers.
    ///
    /// Called after server components are created but before the HTTP server
    /// starts. Backends spawn workers that need access to backend-specific
    /// state (connection pools, notify handles, etc.).
    async fn spawn_workers(&self, ctx: &WorkerContext);
    
    /// Get backend-specific info for logging (optional).
    fn backend_info(&self) -> Option<String> {
        None
    }
}

pub struct WorkerContext {
    pub metrics: Arc<MetricsCollector>,
    pub catalog_store: Arc<dyn CatalogStore>,
    pub reload_handle: reload::Handle<EnvFilter, Registry>,
    pub config_log_level: String,
}
```

**Worker classification:**

**Backend-agnostic workers** (spawned in `cmd_serve`, use trait methods only):
1. `poll_log_level`: uses `SettingsStore::get_setting`
2. `poll_throttling_enabled`: uses `SettingsStore::get_setting`
3. `metrics_prune_worker`: uses in-memory `MetricsCollector`
4. `metrics_flush_worker`: uses `MetricsStore::insert_metrics`
5. `capacity_warning_worker`: uses in-memory metrics
6. `login_attempt_cleanup_worker`: uses `RateLimitStore::cleanup_old_attempts`

**Backend-specific workers** (spawned via `RuntimeHooks`, access backend
internals):
- PostgreSQL spawns 7 workers (control plane poller, pool metrics, GSI delay
  poller, TTL cleanup, stream cleanup, idempotency token cleanup, table size
  refresh)
- Other backends may spawn different workers or none at all

Example PostgreSQL implementation:

```rust
impl ServerRuntimeHooks for PostgresRuntimeHooks {
    async fn spawn_workers(&self, ctx: &WorkerContext) {
        // Control plane poller (uses PostgreSQL LISTEN/NOTIFY)
        let engine = self.engine.clone();
        let notify = self.control_plane_notify.clone();
        tokio::spawn(async move {
            workers::poll_control_plane(engine, notify).await
        });
        
        // Pool metrics (accesses PostgreSQL connection pool internals)
        let engine = self.engine.clone();
        let metrics = ctx.metrics.clone();
        tokio::spawn(async move {
            workers::report_pool_metrics(engine, metrics).await
        });
        
        // ... 5 more workers ...
    }
    
    fn backend_info(&self) -> Option<String> {
        Some(format!("data_db={}", self.data_db_name))
    }
}
```

### 10.6 BoxFuture Pattern for Object Safety

All storage traits use `BoxFuture<'_, Result<T, StorageError>>` return types instead of RPITIT (`impl Future`):

```rust
use futures::future::BoxFuture;

pub trait TableEngine: Send + Sync {
    fn create_table(
        &self,
        account_id: &str,
        input: CreateTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>>;
}
```

**Why BoxFuture:**
- **Object safety**: Enables `Arc<dyn StorageEngine>` usage
- **Explicit lifetimes**: `BoxFuture<'_>` borrows from `&self`
- **No macro overhead**: No `#[async_trait]` macro expansion

**Implementation pattern:**

```rust
impl TableEngine for PostgresEngine {
    fn create_table(
        &self,
        account_id: &str,
        input: CreateTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>> {
        // Clone borrowed params before async move
        let account_id = account_id.to_string();
        let input = input.clone();
        
        Box::pin(async move {
            self.create_table_impl(&account_id, &input).await
        })
    }
}
```

The `CredentialStore` trait in the `auth` crate uses `#[async_trait]` instead
(older pattern). The `bin` crate bridges the two patterns with a thin adapter.

## 11. Adding a New Backend

To add a new storage backend (e.g., SQLite):

### 11.1 Create Backend Crate

```
crates/storage-sqlite/
├── Cargo.toml
└── src/
    ├── lib.rs              # SqliteEngine struct, trait impls, factory registration
    ├── table_engine.rs     # TableEngine implementation
    ├── data_engine.rs      # DataEngine implementation
    ├── metadata_engine.rs  # MetadataEngine implementation
    ├── stream_engine.rs    # StreamEngine implementation
    ├── worker_store.rs     # WorkerStore implementation
    ├── backup_engine.rs    # BackupEngine implementation
    ├── management_store.rs # ManagementStore implementation
    ├── admin_store.rs      # AdminStore implementation
    ├── settings_store.rs   # SettingsStore implementation
    ├── metrics_store.rs    # MetricsStore implementation
    ├── rate_limit_store.rs # RateLimitStore implementation
    ├── authorization_store.rs # AuthorizationStore implementation
    ├── bootstrapper.rs     # Bootstrapper implementation
    ├── hooks.rs            # ServerRuntimeHooks implementation (optional)
    └── workers.rs          # Background worker functions (if needed)
```

### 11.2 Implement All Traits

Implement all 13 storage traits listed in Section 2. Use the PostgreSQL
implementation (`crates/storage-postgres/`) as a reference.

**Required traits:**
- `TableEngine`, `DataEngine`, `MetadataEngine`, `StreamEngine`, `WorkerStore`, `BackupEngine`
- `ManagementStore`, `AdminStore`, `SettingsStore`, `MetricsStore`, `RateLimitStore`, `AuthorizationStore`
- `Bootstrapper`

**Composite traits** (implement with empty bodies):
```rust
impl StorageEngine for SqliteEngine {}
impl CatalogStore for SqliteEngine {}
```

### 11.3 Register Factory

In `lib.rs`:

```rust
use extenddb_storage::{
    Backend, ServerComponents, BackendError,
    StorageConfig, StorageEngine, CatalogStore,
};
use extenddb_auth::{BuiltinAuthProvider, CredentialStore};

// The same shape as the PostgreSQL backend above: a `backend()` returning
// `Backend { name, .., server_components }`, and the factory as a free function.
fn server_components_factory(config: &StorageConfig, region: &str) -> /* ... */ {
    {
        backend: "sqlite",
        factory: |config, region| {
            Box::pin(async move {
                // Extract config
                let connection_string = config.connection_config().to_string();
                
                // Initialize SQLite engine
                let engine = SqliteEngine::new(&connection_string, region)
                    .await
                    .map_err(|e| BackendError::ConnectionFailed {
                        backend: "sqlite".to_string(),
                        details: e.to_string(),
                    })?;
                
                // Verify catalog version
                engine.check_catalog_version().await?;
                
                let engine = Arc::new(engine);
                
                // Create catalog store
                let catalog_store = engine.clone() as Arc<dyn CatalogStore>;
                
                // Create auth provider
                let credential_adapter = Arc::new(StorageCredentialAdapter::new(
                    engine.clone()
                ));
                let auth_provider = Arc::new(BuiltinAuthProvider::new(
                    credential_adapter,
                    catalog_store.clone(),
                ));
                
                // Create runtime hooks (optional)
                let runtime_hooks = if needs_backend_workers() {
                    Some(Box::new(SqliteRuntimeHooks::new(engine.clone()))
                        as Box<dyn ServerRuntimeHooks>)
                } else {
                    None
                };
                
                Ok(ServerComponents {
                    engine,
                    catalog_store,
                    auth_provider,
                    runtime_hooks,
                })
            })
        },
    }
}
```

### 11.4 Update bin Crate Cargo.toml

Add the new backend as a dependency:

```toml
[dependencies]
extenddb-storage-sqlite = { path = "../storage-sqlite" }
```

The dependency is what lets the thin `main` name the backend's `backend()` function; there is no linker-visibility requirement, because nothing is registered implicitly.

### 11.5 Test

Run the full test suite:

```bash
# Build with new backend
cargo build --release

# Initialize with SQLite backend
./target/release/extenddb init --config extenddb.toml
# (Edit extenddb.toml to set storage.backend = "sqlite")

# Start server
./target/release/extenddb serve --config extenddb.toml

# Run tests
cargo test --workspace
./devtools/run-tests --extenddb --all
```

### 11.6 Vector Search Capability (Optional)

Vector search is the one capability a backend may decline. Declining is a
supported end state, not a stub: the engine refuses every vector operation with a
message naming the missing capability rather than its cause, and no other operation is
affected. The refusal deliberately does not name the environmental reason: that is the
startup log's job and the troubleshooting entry's, which is why a backend needs no
hook to produce it.

**The opt-out is a single method.** `DataEngine::as_vector_search` returns
`Option<&dyn VectorSearchEngine>` and defaults to `None`, so a backend that
implements nothing declines by construction. A backend that participates returns
`Some(self)` and implements `VectorSearchEngine::search_vectors`.

**Fail closed, and decide it once.** Whether a backend can serve vector search may
depend on the server it is connected to rather than on the build: the PostgreSQL
backend probes for the pgvector extension at startup and caches the answer, then
declines for the process lifetime if it is absent.

Two refusals matter here and **neither is yours to write**. Refusing a vector index
on a backend that cannot serve one is the engine's capability gate, which needs no
code from a backend that simply returns `None`. Refusing to answer a search from an
index that is still building is also the engine's, on the search path, by filtering
to indexes that report `ACTIVE`; no backend has a status predicate in its search
query, and adding one would duplicate a decision that already exists.

**What is yours** is the case a cached answer cannot cover: re-check any
environmental capability at the moment you persist catalog state. The PostgreSQL
backend runs a live `SELECT NULL::vector` before recording an index, because the
extension can be dropped after the startup probe said yes, and a catalog row with
no storage behind it is an index that reports itself and answers nothing.

**The build lifecycle is shared; the SQL is not.** `extenddb_storage::vector_lifecycle`
owns the ordering rules for the whole build: the batched backfill, the
`CREATING` to `ACTIVE` state machine, the poison-row policy, and the rebuild that
crash recovery uses. A backend supplies storage primitives through
`VectorIndexBuild` (one transactional batch, the phase flip, the publish, the
data-table reset, the wake, and an optional heartbeat) and keeps three things of
its own: the backfill cursor type, the propagation queue's claim predicate, and
its stuck-build detection policy. ADR-0005 records why the split is where it is,
and the module docs carry the measured status sequence the primitives must
produce.

**One requirement that is easy to miss: an unscoped index needs a partition
column that can hold its sentinel.** An index with no declared search-schema HASH
attribute stores every row under one shared sentinel value, so the scan needs no
second code path.

What makes that safe is **not** that the sentinel is unguessable. A client can
supply the identical string as a partition key, because a string attribute is
stored verbatim. The guarantee is structural: the partition is chosen from the
*index's* schema rather than from the item, and each index has its own data table,
so within one table either every row is keyed by a real hash value or every row
uses the sentinel. The two never coexist, so there is nothing for a collision to
leak into. Read the constant's own documentation before relying on any other
reading of this; it is written to prevent exactly the wrong one.

The sentinel begins with a NUL byte as defence in depth for the day that
invariant changes, and that byte is what constrains the column type. It is not a
single rule across backends: PostgreSQL rejects a NUL byte in a `TEXT`
value outright, with an encoding error naming the untranslatable byte, so its
column is `BYTEA` and the value is bound as bytes on both the write path and
the search path; SQLite keeps the same value in `TEXT`, because its text bindings
are length-delimited and tolerate an embedded NUL. Both shipped backends are
correct and they differ, so copy the one whose engine you are targeting rather
than assuming byte columns everywhere.

The failure to know about is PostgreSQL-specific: a `TEXT` partition column there
rejects every row of every unscoped index with SQLSTATE `22021`, and nothing
reveals it until the first unscoped index exists.

**What to test first.** The engine-level refusals are cheap to verify and are the
contract a declining backend must satisfy; after that, the write path matters more
than the search path, because a row that never reaches the index cannot be found
by any query. The shared lifecycle's own tests cover the ordering rules, so a
backend's tests are about its primitives producing the states those rules assume.

### 11.7 RuntimeHooks Decision Tree

**Does your backend need `ServerRuntimeHooks`?**

**YES** if your backend needs workers that:
- Access backend-specific state (connection pools, notify handles, internal queues)
- Use backend-specific APIs (PostgreSQL LISTEN/NOTIFY, Cassandra token ranges)
- Perform backend-specific maintenance (connection pool metrics, backend-specific cleanup)

**NO** if your backend:
- Only needs operations available through storage traits (use backend-agnostic workers)
- Has no background maintenance requirements
- Delegates all background work to the database itself

**Example: PostgreSQL needs RuntimeHooks** because it spawns 7 workers that
access PostgreSQL-specific state (connection pools, LISTEN/NOTIFY, expression
indexes for TTL).

**Example: A hypothetical DynamoDB-backed backend would NOT need RuntimeHooks**
because DynamoDB handles all background work internally (TTL, streams,
backups).

### 11.8 Design Rationale

**Why factory pattern instead of direct construction?**
- `cmd_serve` remains backend-agnostic (no PostgreSQL imports)
- Adding a new backend requires zero changes to `cmd_serve`
- Backend-specific initialization logic stays in the backend crate

**Why trait objects instead of generics?**
- Single server implementation (no monomorphization bloat)
- Fast incremental builds (changing a backend doesn't recompile the server)
- Small binary size (multiple backends don't multiply binary size)
- Runtime backend selection (choose backend from config file)

**Why separate StorageEngine and CatalogStore?**
- Interface Segregation Principle: components depend only on traits they need
- Management API only needs catalog operations, not data operations
- Auth provider only needs credential lookup, not table operations
- Easier testing (can mock just the catalog store)

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
