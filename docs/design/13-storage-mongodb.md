---
description: "How the MongoDB backend implements the storage traits: collections, documents, indexes and transactions."
---

# Component design: MongoDB storage backend

## 1. Overview

The MongoDB backend (`extenddb-storage-mongodb`) implements the same trait surface as
`extenddb-storage-postgres`: the six engine traits (`TableEngine`, `DataEngine`,
`MetadataEngine`, `StreamEngine`, `BackupEngine`, `WorkerStore`) and the catalog
traits (`ManagementStore`, `AdminStore`, `SettingsStore`, `MetricsStore`,
`RateLimitStore`, `AuthorizationStore`).

**Driver:** `mongodb` (official Rust driver, async, multi-document ACID
transactions on replica sets).

**Minimum MongoDB version:** 7.0 (multi-document transactions, snapshot reads).

**Transaction read concern:** `storage.mongodb.transaction_read_concern`
(default `"snapshot"`) controls the read concern of the multi-document
transactions behind conditional writes, `TransactWriteItems`,
`TransactGetItems` and idempotency-token checks. A restore's registration
and the decision of `DeleteBackup` read the catalog at `"majority"`, which
in a transaction reads the newest committed data, as `DescribeBackup` and
`DescribeTable` do at `"local"`. The setting's only
accepted values are `"snapshot"`, `"majority"`, and `"local"`. Snapshot is
the default and fidelity-preserving mode. Some MongoDB-wire-compatible
servers (e.g. DocumentDB) reject `readConcern: snapshot` transactions with
`CommandNotSupported` (error code 115); `"majority"` or `"local"` can be used
for those targets, but neither provides snapshot's single point-in-time view.
Local may also observe data that is later rolled back after failover.

**Read preference:** `primary` only. `MongoEngine::new` rejects connection strings
that request `secondary`, `secondaryPreferred`, `primaryPreferred`, or `nearest`.
DynamoDB's `ConsistentRead=true` contract requires linearizable reads, which only
Primary provides. Silently routing reads to replicas would return stale data with
no signal to the caller.

## 2. Database Layout

Two databases, mirroring the PostgreSQL backend's catalog / data separation:

| Database             | Purpose                                              |
|----------------------|------------------------------------------------------|
| `extenddb_catalog`   | Table metadata, IAM, settings, metrics, backup metadata |
| `extenddb_data`      | Per-table item collections, per-index collections, streams, idempotency tokens, backup snapshots |

DynamoDB Streams are implemented via inline stream-record writes during data
operations. GSI updates are propagated synchronously inline for existing indexes
and asynchronously via a background worker during UpdateTable-driven GSI
creation.

## 3. Catalog Database Collections

Collections created by migration 1's catalog body,
`crates/storage-mongodb/src/migrations/m0001_baseline.rs`. Two
additional collections (`iam_group_members`, `backup_items`; the latter is
no longer used) are auto-created on first insert and not in the migration list.

### 3.1 `accounts`
```json
{ "_id": "<account_id>", "account_name": "...", "created_at": ISODate }
```
Unique index on `account_name`.

### 3.2 `tables`
```json
{
  "_id": { "account_id": "...", "table_name": "..." },
  "key_schema": [...],
  "attribute_definitions": [...],
  "billing_mode": "PAY_PER_REQUEST",
  "provisioned_throughput": { ... },
  "stream_specification": { ... },
  "table_status": "ACTIVE",
  "creation_date_time": ISODate,
  "table_size_bytes": NumberLong,
  "item_count": NumberLong,
  "table_arn": "...",
  "table_id": "<uuid>",
  "ttl_attribute": null,
  "ttl_index_ready": false,
  "deletion_protection_enabled": false,
  "status_transition_at": null,
  "stream_label": null,
  "table_class": null,
  "sse_specification": null,
  "on_demand_throughput": null
}
```
Unique index on `table_id`. Partial index on `status_transition_at` where not null.

### 3.3 `indexes`
```json
{
  "_id": { "table_id": "...", "index_name": "..." },
  "index_id": "<uuid>",
  "index_type": "GSI|LSI",
  "key_schema": [...],
  "projection": { ... },
  "index_status": "ACTIVE|CREATING",
  "provisioned_throughput": { ... },
  "backfill_cursor": <bson>,      // present while index_status = CREATING
  "restore_batches": <int64>,     // restore indexes: committed batch transactions
  "key_attribute_definitions": [...], // UpdateTable GSIs: types of the key attributes
  "reconcile_pending": true,      // UpdateTable GSIs: until the reconcile pass ran
  "reconcile_claim_owner": "<uuid>",  // while an instance runs the pass
  "reconcile_claimed_until": <date>   // end of that instance's claim
}
```
`backfill_cursor` is written by `gsi_backfill_worker` after every batch. The
field is unset when the index flips to `ACTIVE`. `key_attribute_definitions`
types the entries index maintenance writes, so an instance whose cached table
key info predates the index writes them as the creating instance would; a row
without it is typed from the table key info and, when that lacks a key
attribute, from the table row in the catalog. `reconcile_pending` asks for the
reconcile pass (section 5.4) and is unset when the pass has run, together
with `reconcile_claim_owner` and `reconcile_claimed_until`, the claim of the
instance running it. `restore_batches` is the
fence of a restore index's batches (section 5.4): each batch's transaction
increments it while the index is `CREATING`, also a rerun that inserts no
row.

### 3.4 `tags`
```json
{ "_id": { "resource_arn": "...", "tag_key": "..." }, "tag_value": "..." }
```

### 3.5 `settings`
```json
{ "_id": "<key>", "value": "..." }
```
Keys include `catalog_version` (the catalog's migration id, which the
migration runner writes with each catalog ledger row), `encryption_key`
(base64-encoded 256-bit AES-GCM key, the catalog key; absent after the switch
to a key-encryption key file), `encryption_key_ring` (with `[auth.encryption]
key_file` set: the data encryption key wrapped under the key-encryption key, the
KEK's id and the state of an unfinished switch or rotation, as one JSON
document), `data_database_name`, and
`data_connection_string`.

### 3.6 `admin_users`
```json
{ "_id": "<admin_name>", "password_hash": "<bcrypt>", "created_at": ISODate }
```

### 3.7 `iam_users`
```json
{
  "_id": { "account_id": "...", "user_name": "..." },
  "user_arn": "...",
  "password_hash": null,
  "tags": { "<key>": "<value>", ... },
  "created_at": ISODate
}
```
Unique index on `user_arn`. Every lookup, update and delete of one user filters on
`user_arn` (`arn:aws:iam::{account_id}:user/{user_name}`, the form every release has stored)
as well as `account_id` and `user_name`, so the index answers it. Changing that form needs a
migration of `iam_users`.

### 3.8 `access_keys`
```json
{
  "access_key_id": "<AKIA... | ASIA...>",
  "secret_key_encrypted": BinData,
  "account_id": "...",
  "user_name": "...",
  "is_active": true,
  "created_at": ISODate
}
```
Index on `(account_id, user_name)`. `secret_key_encrypted` is AES-256-GCM
ciphertext of the secret access key using the `settings.encryption_key`, with
`access_key_id` bound as additional authenticated data; under the data
encryption key of a key ring, the additional authenticated data binds the
catalog id, the collection, the access key ID, the account, the user name and
the expiry instead (the Security Model's Credential Storage section). The
`extenddb encryption-key` pass rewrites each document with one `update_one` on
its `_id` and no upsert, so a document that the TTL index deletes during the
pass stays deleted.

### 3.9 `iam_groups`
```json
{
  "_id": { "account_id": "...", "group_name": "..." },
  "group_arn": "...",
  "members": ["user1", "user2"],
  "created_at": ISODate
}
```
Unique index on `group_arn`.

### 3.10 `iam_roles`
```json
{
  "_id": { "account_id": "...", "role_name": "..." },
  "role_arn": "...",
  "trust_policy": { ... },
  "permissions_boundary_arn": null,
  "tags": { "<key>": "<value>", ... },
  "created_at": ISODate
}
```
Unique index on `role_arn`.

### 3.11 `iam_sessions`
```json
{
  "_id": "<session_token>",
  "access_key_id": "ASIA...",
  "secret_key_encrypted": BinData,
  "account_id": "...",
  "role_name": "...",
  "session_name": "...",
  "session_tags": { ... },
  "session_policy": { ... },
  "expires_at": ISODate,
  "created_at": ISODate
}
```
Unique index on `access_key_id`. TTL index on `expires_at` (`expireAfterSeconds: 0`).

### 3.12 `iam_policies`
```json
{
  "account_id": "...",
  "principal_type": "user|role|group",
  "principal_name": "...",
  "policy_name": "...",
  "policy_document": { ... },
  "created_at": ISODate
}
```

### 3.13 `iam_permissions_boundaries`
```json
{
  "account_id": "...",
  "principal_type": "user|role",
  "principal_name": "...",
  "policy_document": { ... }
}
```

### 3.14 `metrics`
```json
{
  "_id": { "bucket": ISODate, "metric": "...", "table_name": "...", "index_name": "...", "operation": "..." },
  "sum": 0.0,
  "count": NumberLong(0),
  "min": Infinity,
  "max": -Infinity
}
```
Index on `_id.bucket` for pruning.

### 3.15 `login_attempts`
```json
{ "principal": "...", "attempted_at": ISODate, "success": false, "source_ip": "..." }
```
Compound index on `(principal, attempted_at)`.

### 3.16 `backups`
```json
{
  "_id": "<backup_arn>",
  "backup_id": "<uuid>",
  "backup_name": "...",
  "backup_status": "AVAILABLE|DELETED",
  "backup_type": "USER",
  "table_id": "...",
  "table_name": "...",
  "table_arn": "...",
  "account_id": "...",
  "backup_size_bytes": NumberLong,
  "item_count": NumberLong,
  "key_schema": [...],
  "attribute_definitions": [...],
  "billing_mode": "PAY_PER_REQUEST",
  "table_class": null,
  "sse_specification": null,
  "on_demand_throughput": null,
  "created_at": ISODate,
  "table_creation_date_time": <epoch_secs>
}
```
Index on `(account_id, table_name)`. The physical backup collection lives in
`extenddb_data` as `_backup_{backup_id}`; see §4.5.

### 3.17 `continuous_backups` (removed)

Earlier builds stored each table's point-in-time recovery flag here. The engine answers the point-in-time recovery operations without storage, so a fresh catalog does not create this collection and `extenddb migrate --yes` drops it from a catalog an earlier build created; `extenddb migrate` without `--yes` reports the pending drop as `catalog: drop the continuous_backups collection`. The catalog version does not change for this.

### 3.18 `schema_history`
```json
{ "_id": "<filename>", "applied_at": ISODate }
```

## 4. Data Database Collections

### 4.1 Per-Table Item Collections: `_ddb_{table_id}`

Each DynamoDB virtual table maps to a MongoDB collection named
`_ddb_{table_id}` (table_id is a UUID assigned at CreateTable). The
collection-name derivation shields the physical layer from caller-visible
name changes and from characters that are unsafe as MongoDB collection
names.

**Document structure:**
```json
{
  "_id": "<netstring(pk, sk)>",
  "pk": "...",
  "sk_s": "...",
  "sk_n": Decimal128,
  "sk_b": "<lowercase hex>",
  "_v": NumberLong,
  "item_data": { ... }
}
```

Fields:

- `_id`: netstring-encoded composite key `<len>:<pk>,<len>:<sk>,`.
  Netstring framing gives an unambiguous boundary between `pk` and `sk`
  regardless of their contents. A naive `{pk}#{sk}` delimiter collides
  on `pk="a#b",sk="c"` vs `pk="a",sk="b#c"`. PK-only tables use raw `pk`
  text as `_id`.
- `pk`: partition key text (matches `composite_pk_to_text` from
  `extenddb_storage::util`).
- `sk_s` / `sk_n` / `sk_b`: typed sort key, absent when the schema has
  no sort key. See §5.2 for the type-specific encoding.
- `_v`: OCC version counter used by `UpdateItem`'s versioned filter
  guard. Absent on freshly-inserted rows (treated as 0); bumped by every
  update, including the native fast path.
- `item_data`: full DynamoDB item serialized as BSON via the
  `AttributeValue` JSON representation. Non-key attribute values retain
  their DynamoDB type tags (`{"S": "hello"}`, `{"N": "42"}`, ...).

**Indexes:**

- `{ pk: 1 }` (PK-only tables) or `{ pk: 1, sk_?: 1 }`, unique.
  String sort-key indexes use `{ locale: "simple" }` collation for
  byte-order comparisons.

### 4.2 Per-Index Collections: `_ddb_{index_id}`

Each GSI/LSI has its own collection. The document schema extends §4.1
with the base table's key attributes as first-class fields:

```json
{
  "_id": "<netstring(idx_pk, idx_sk, base_pk, base_sk)>",
  "pk": "...",              // index partition key
  "sk_s|sk_n|sk_b": ...,    // index sort key
  "base_pk": "...",         // base-table partition key text
  "base_sk_s|_n|_b": ...,   // base-table sort key, typed
  "item_data": { ... }      // projected item per the index's Projection
}
```

Two reasons for the extra base-key material:

1. **Unique identity per base item.** GSI keys are non-unique. Multiple
   base items can share `(index_pk, index_sk)`. If `_id` were only
   derived from index keys, two base items with the same GSI-key values
   would upsert to the same document; one would silently overwrite the
   other. Including the base keys in `_id` and the entry-delete filter
   (`index_entry_filter`) makes each entry addressable independently.
2. **Compound pagination cursor.** Index queries and scans sort and
   paginate on `(index_sk?, base_pk, base_sk?)`; see §5.3.
   Having the base-key components as fields (not buried under
   `item_data.<name>.S`) lets the sort and cursor filters use per-field
   indexes.

Every index collection carries a compound index on
`(pk, sk_?, base_pk, base_sk_?)` created by `create_index_data_collection`.
Simple collation is used whenever the tuple contains a string component.

### 4.3 `stream_records`
```json
{
  "sequence_number": "<21-digit zero-padded>",
  "shard_id": "shardId-{table_id}-{index:012}",
  "table_id": "...",
  "event_name": "INSERT|MODIFY|REMOVE",
  "record_data": { ... full StreamRecord as BSON ... },
  "created_at": ISODate
}
```

- TTL index on `created_at` with `expireAfterSeconds = 24 * 3600`:
  primary retention enforcement.
- Compound index on `(shard_id, sequence_number)`: powers `GetRecords`
  (`shard_id` equality + `sequence_number > cursor` range with ascending
  sort). Without it, every consumer poll runs a full-collection scan.

### 4.4 `stream_shards`
```json
{
  "shard_id": "shardId-{table_id}-{index:012}",
  "table_id": "...",
  "starting_sequence_number": "<21-digit>",
  "ending_sequence_number": null,
  "created_at": ISODate
}
```

Unique index on `shard_id`, and an index on `(table_id, shard_id)`, by which
every streamed write and every stream read finds a table's shards in shard id
order. Four shards per stream-enabled table.

`shard_id` embeds `table_id` (a UUID) rather than `table_name`. Table
names are only unique per-account; a name-derived scheme would let one
account's `GetRecords(shard_id)` observe another account's records on
same-named tables. `table_id` resets on `DeleteTable + CreateTable`, so
recreated tables get fresh shard_ids and leftover records from the
deleted table cannot resurface.

### 4.5 `counters`
```json
{ "_id": "stream_seq:<shard_id>", "value": NumberLong }
```

One document per shard. `$inc` on `value` inside a session yields the
next sequence number. Per-shard counters (not a single global counter)
preserve DynamoDB Streams' contract that sequence numbers are strictly
monotonic within a shard and independent across shards.

### 4.6 `idempotency_tokens`
```json
{
  "account_id": "...",
  "token": "...",
  "fingerprint": "...",
  "created_at": ISODate
}
```

- TTL index on `created_at` (descending, `created_at_-1`) with
  `expireAfterSeconds = 600`. Migration 1 created `created_at_1` with 540 s,
  and migration 16 replaces it.
- **Unique compound index on `(account_id, token)`.**

A token stays in use for 10 minutes, as on the service. The service replays
a retry at 570 s. It runs a request with the token at 610 s as a new one
(measured in us-east-1 on 2026-12-19). The TTL index keeps a document for at
least 600 s. MongoDB's TTL monitor runs about once a minute, so a document
older than 600 s can still be there. The data-plane read path
(`transact_write_items_impl`) reads a document older than 600 000 ms as
absent. It stores the request's token with a `replace_one` upsert whose
filter matches only such a document. The request then runs as a new one and
starts a new window.

The unique index closes a race window: two concurrent `TransactWriteItems`
calls with the same token can both miss the other's uncommitted insert;
without the constraint, both would commit and the operation would execute
twice. With it, the second inserter fails `E11000` and the write path resolves
the winner by re-reading (still subject to the age filter; if the winner has
just expired, the retry does a fresh insert).

### 4.7 `_backup_{backup_id}`

One collection per user-created backup. Populated by a server-side
`[{ $out: "_backup_{backup_id}" }]` aggregation pipeline on the source
data collection, so items are copied server-side without transferring
through the driver. Restored the same way, in reverse. `DeleteBackup`
drops the collection.

## 5. Key Design Decisions

### 5.1 Session-scoped conditional writes

`PutItem`, `DeleteItem`, and `UpdateItem` (when they carry a
`ConditionExpression`, a `StreamCapture`, or write to a table with GSIs)
run inside a MongoDB client session bound to a multi-document transaction
with the configured `transaction_read_concern` (default `"snapshot"`) and
majority write concern. Within the session:

1. `find_one` the current document.
2. Evaluate the DynamoDB condition in Rust
   (`extenddb_core::expression::evaluate_condition`) against the loaded
   item.
3. Write (`find_one_and_replace` / `delete_one` / versioned `replace_one`).
4. Synchronize GSIs (`sync_indexes_in_session`).
5. Emit any stream record (`write_stream_inline_in_session`), including
   per-shard sequence-number `$inc`, also in the same session.
6. Commit.

In snapshot mode, all steps observe one point-in-time view, so a concurrent
conflicting writer manifests as a WriteConflict at commit, which the caller
retries, rather than as a stale-read anomaly. Majority and local retain the
transaction's atomic commit but weaken those snapshot semantics; reads within
the transaction are not guaranteed to share one point-in-time view. Local may
also read data that is later rolled back after failover. The pre-image loaded
in step 1 is reused for `ReturnValuesOnConditionCheckFailure = ALL_OLD` and
for `OldImage` on any attached stream capture; no follow-up read is needed.

Update-as-insert (the pre-image was `None`) emits an `INSERT` stream
event with no `OldImage`, not a `MODIFY` with a fabricated key-only stub.

`UpdateItem` also always fetches the pre-image regardless of the caller's
`ReturnValues` setting: the pre-image is required to compute correct
GSI deltas when the update changes or removes an indexed attribute, and
skipping it leaves stale entries in index collections forever.

**Native fast path.** For unconditional updates on tables with no streams
and no GSIs (fresh cache says `Some(false)`), the backend collapses the
transaction to a single `find_one_and_update` outside any session using
compiled MongoDB atomic operators (`$set` / `$unset` / plus
`$inc: {_v: 1}`). The `_v` bump is unconditional on this path: without
it, a concurrent session-scoped update running against a stale snapshot
could pass its versioned filter and lost-update over the fast-path
write.

Implementation: `data_engine.rs::put_item_impl`, `delete_item_impl`,
`update_item_impl`, and `execute_transact_write_op_in_session` for the
TWI arms.

### 5.2 Filter-pushdown fast path (analyzer-gated)

An optional pushdown fast path skips the session for conditional writes
that a static analyzer certifies as safe. The path is gated on:

- `condition` is present.
- `stream` is `None`.
- `gsi_cache_get_fresh(table_id) == Some(false)` (i.e. the cache is
  fresh AND says the table has no GSIs).
- `pushdown::is_pushable(cond, maps) == Pushable::Yes`.

Under those guards, single-document `find_one_and_replace` /
`find_one_and_delete` provides atomicity: no session, no GSI sync, no
stream write. The compiled filter is merged with the primary-key filter
under `$and`.

The **compiler** (`condition.rs`) is intentionally broader than
production usage: it translates
`attribute_exists`, `attribute_not_exists`, `attribute_type`,
`begins_with`, `contains`, `BETWEEN`, `IN`, `=`, `<>`, `<`, `<=`, `>`,
`>=`, `AND`, `OR`, `NOT`, and `size` into BSON filters. Some of those
translations are correct only for certain operand types.

The **analyzer** (`pushdown.rs::is_pushable`) is the load-bearing
correctness boundary. It certifies a whole-condition subset that is
provably in agreement with `evaluate_condition`:

- Existence functions (`attribute_exists`, `attribute_not_exists`): always
  pushable.
- `attribute_type(path, :t)`: pushable when `:t` resolves to a placeholder
  whose value is one of the 10 valid DDB type tags
  (`S`, `N`, `B`, `BOOL`, `NULL`, `L`, `M`, `SS`, `NS`, `BS`). Without
  the whitelist a malicious `:t` could produce a `$`-prefixed pseudo-field.
- `begins_with(path, :S)`: string-only.
- `contains(path, :S)`: string-only.
- `path <op> :S` for any comparator: string operands are stored
  verbatim, lex order matches wire order.
- `path = :B` / `path <> :B`: binary equality only. Ordering
  comparators on binary are refused because the compiler stores B as
  base64 strings inside `item_data`, and base64 lex order diverges from
  bytewise order across mismatched lengths.
- `path = / <> :BOOL` and `path = / <> :NULL`: value-only.
- `AND` / `OR`: pushable iff both children are pushable (all-or-nothing;
  cherry-picking would confuse composition semantics).
- `NOT attribute_exists(path)` / `NOT attribute_not_exists(path)`: the
  only pushable `NOT` forms. Anywhere else, MongoDB's `$nor` semantics
  on missing paths diverge from DDB's three-valued logic.

Not pushable: any operand of type `N` (numbers stored as strings; `"10"
> "9"` is false lex-wise), `size` (MongoDB has no UTF-16 code-unit
count), `BETWEEN` / `IN` (pending proptest coverage; the compiler emits
them, the analyzer refuses them), `NOT` around anything else, and a
condition whose `AND`, `OR` and `NOT` nest more than 64 levels deep. The
compiler emits one `$and`, `$or` or `$nor` level per operator, and MongoDB
refuses a filter nested past its BSON depth limit: measured on mongo:7, the
merged filter runs with 98 nested levels and fails with 99 (97 and 98 with
`contains` leaves).

Property tests (`tests/pushdown_parity.rs`) generate random items, whose
attributes can hold maps and lists nested two deep with members named
from `a`, `b`, `M`, `L`, `S` and `0`, and conditions on paths of up to
three elements; when the item has an attribute, about three in four of
the paths are replaced by paths the item has (about three in five of all
generated paths, since one item in five is empty). They
compile each condition and check that a pure-Rust BSON interpreter and
`evaluate_condition` agree on match or no match. This is the regression
harness that lets the analyzer's certification be extended safely.

### 5.3 Query and Scan

**Query key mapping.**
- Partition-key equality: `{ pk: <value> }`.
- Sort-key conditions map to typed filters on `sk_s` / `sk_n` / `sk_b`.
- `BETWEEN` with `low > high` is rejected at the storage boundary with a
  `ValidationException`.
- `begins_with(:S)` emits `{ sk_s: { $gte: prefix, $lt: next_string_prefix(prefix) } }`.
  `next_string_prefix` computes the exclusive upper bound by incrementing
  the rightmost non-`char::MAX` code point (skipping the surrogate gap
  via `char::from_u32` retry); if the entire prefix is `char::MAX` it
  returns `None` and the caller emits only the `$gte` bound. The
  earlier `prefix + char::MAX` scheme excluded stored strings equal to
  `s + char::MAX` (or extending past it) that DDB matches.
- `begins_with(:B)` emits the same range shape on the hex-encoded sort
  key: `{ sk_b: { $gte: hex(prefix), $lt: hex(increment_bytes(prefix)) } }`.

**Pagination.** `ExclusiveStartKey` **merges** into the existing sort-key
predicate rather than replacing it. Base-table Query paginates on a
single `$gt` / `$lt` sort-key comparison. Naively inserting
`filter.insert(sk, {$gt: cursor})` drops the caller's original
`BETWEEN` / `begins_with` bound and returns items outside it on page
2+. The merge covers three shapes:

- No existing sk predicate → insert cursor bound.
- Existing operator map (`{ $gte: X, $lt: Y }`) → merge the cursor bound
  into the map.
- Existing equality (`sk = X`) → wrap both under `$and`.

**Index Query and Scan cursors.** Index-key values are non-unique, so
pagination cannot rely on `(pk, sk)` alone; items with duplicate index
keys would form an unstable page boundary. Instead, index queries
paginate on the compound tuple `(index_sk?, base_pk, base_sk?)`
expressed as a lexicographic `$or`:

```
(a > A) OR (a == A AND b > B) OR (a == A AND b == B AND c > C)
```

reversed to `$lt` for descending scans. Index Scan paginates on
`(pk, sk?, base_pk, base_sk?)` (index Scan lacks the partition-key
equality that Query has). Sort direction is applied to the whole
tuple so pagination is deterministic across items sharing an index-key
value. `LastEvaluatedKey` carries both the index-key and base-key
components so the next page's `ExclusiveStartKey` can rehydrate the
cursor.

**Scan** uses lazy cursor iteration and stops when either `limit + 1`
in-segment items are accumulated or the cursor exhausts. It does not
impose a server-side hard limit. `Parallel Scan` filters items in the
application via `crc32(pk) % TotalSegments == Segment`. A hard
`(limit + 1) * TotalSegments` limit combined with post-fetch filtering
silently drops items under hot-key skew: an entire limit window can
land in one segment, terminating the scan with the others empty.
MongoDB batches under the hood (~101 docs), so lazy iteration is
efficient even without a hard limit: at most one extra network batch
beyond what is returned.

Implementation: `data_engine.rs::query_impl`, `scan_impl`,
`build_sk_filter`, `next_string_prefix`, `increment_bytes`.

### 5.4 GSI propagation (synchronous inline + async backfill)

**Live writes** synchronize GSIs in the same session as the base write.
`sync_indexes_in_session` walks the `indexes` catalog for the table_id,
and for each index:

1. If the old item had the index-key attributes, project it into the
   index shape (`project_item`, respecting the `Projection` setting) and
   run `delete_one` filtered on both index-key AND base-key components
   (`index_entry_filter`). Filtering on index keys alone would delete
   every base item's entry sharing those keys.
2. If the new item has the index-key attributes, project and upsert into
   the index collection (`index_document` + `replace_one` with
   `upsert: true`).

The `gsi_cache` on `MongoEngine` (`DashMap<table_id, (has_gsi, observed)>`)
short-circuits the catalog walk when we know the table has no indexes.
Cache entries expire `GSI_CACHE_TTL` (60s) after the catalog read that
produced them began. A GSI another instance adds is maintained within that
window too: a write that skips index maintenance on a cached "no indexes"
reads the table's index rows from the primary after it lands and, when it
finds one, repairs the item's entries in a transaction that also writes the
base document. Each GSI UpdateTable adds then gets one reconcile pass: once
it is `ACTIVE` and `GSI_CACHE_TTL` plus a 30 second margin have passed since
a backfill worker first saw its row, one instance claims the pass on the
row for `RECONCILE_LEASE` (5 minutes on the server's clock, `$$NOW`,
renewed after each batch) and runs it as a task beside its worker. The
renewal and the clear match only the claim's owner; a pass whose renewal
matches nothing has lost the claim and ends. The pass compares the index with the table,
repairs every entry whose key or projected attributes differ from the item's
in per-item transactions, and unsets `reconcile_pending` and the claim. It
skips a base document that does not decode, as the backfill does, and ends
once the index row is gone or the table is `DELETING`. A failed or
interrupted pass keeps its claim until the lease ends, and then any instance
runs it again. The pass repairs a write whose process stopped between the
write and its check.

**Async backfill.** `UpdateTable` GSI-create inserts the catalog
document with `index_status: "CREATING"` and pre-creates the mongo
index-collection + its compound query index (so live reads on the
CREATING index don't run collection scans). A background
`gsi_backfill_worker` (spawned in `MongoRuntimeHooks::spawn_workers`)
runs every 5 seconds:

1. `find { index_status: "CREATING", index_type: { $in: ["GSI", "LSI"] } }` on the
   `indexes` catalog collection.
2. For each job, read the base collection in batches of 500 items
   (`backfill_gsi_batch`) starting from the row's persistent
   `backfill_cursor` field.
3. Upsert projected items into the index collection.
4. After every batch, persist `backfill_cursor` back to the catalog
   document so a mid-backfill server restart resumes where it left off.
5. When a batch returns fewer docs than the batch size (base fully
   scanned), flip the catalog row to
   `index_status: "ACTIVE"` and unset `backfill_cursor`.

A restore target's indexes (`backfill_mode: "restore"`) take the same steps
with three differences, since the target answers no read or write until it
is `ACTIVE`. A batch also ends at 16 MiB of base documents. Its rows go to
the index collection in one transaction: it reads which rows are present,
inserts the others with one `insert_many`, and last, before the commit,
increments `restore_batches` on the index's catalog document, filtered on
the index being a `CREATING` restore index. A batch that finds the index
`ACTIVE` or gone aborts, so none of its rows lands. From the increment to
the commit the transaction holds the catalog document, so the update that
turns the index `ACTIVE` comes after the batch's rows, or commits first and
the batch conflicts, runs again and finds it `ACTIVE`. Two servers on one
catalog can run the same job; a batch that one of them delays past the
moment the other turns the table `ACTIVE` writes no row. And the worker runs
up to two restore jobs at once, over every restore in progress on the
server, not per table: one restore's GSI and LSI fill side by side, and two
restores running together share the two slots. A live job writes each row in
its own claim transaction, one job at a time, after the cycle's restore jobs.

Live writes during the backfill window continue to hit `sync_indexes_in_session`,
which writes to CREATING indexes too: index-catalog membership, not
status, is what gates the write path. All writes are upserts on the
same `_id` shape, so a base item touched by both paths converges
regardless of interleaving.

**Index-key input validation.** `validate_index_keys_for_item` rejects
wrong-type or empty index-key attributes on the item **before** any
write work (post-apply for `UpdateItem`). Without this,
`index_document` would silently skip the typed `sk_?` field when it
sees a type mismatch, leaving the resulting index row un-locatable for
subsequent deletes. Inside `TransactWriteItems`, the failure surfaces
as a per-item `CancellationReason::ValidationError` rather than a
top-level `ValidationException`.

### 5.5 DynamoDB Streams

Stream records are written inline during data operations, using the same
storage model as the PostgreSQL backend. This design gives ExtendDB full
control over sequence numbers, shard assignment, and retention, all of
which the DynamoDB Streams API contract tightly specifies. Native
MongoDB Change Streams are not used.

**Shard model.** Four shards per stream-enabled table, created at
`CreateTable` (or on the first `UpdateTable` stream-enable). Shard IDs
embed the table's UUID: `shardId-{table_id}-{index:012}`. Table names
are only unique per account, so a name-derived scheme would allow
cross-tenant shard-id collisions on same-named tables. `table_id` is
per-instance; a `DeleteTable + CreateTable` sequence produces fresh
shard_ids, and `cleanup_stream_state_for_table` in `delete_table_impl`
removes the deleted table's shards, records, and counters so nothing
resurfaces on recreation.

**Write path** (`write_stream_inline_in_session`): resolve the event
type from `(old_item, new_item)` presence, build key + old-image +
new-image per `StreamViewType`, hash the pk with CRC32 to select a
shard, draw the next sequence number, insert the record. Both shard
resolution and sequence-number assignment run inside the same session
as the data write.

**Session-scoped sequence numbers.** `next_sequence_number_in_session`
does `find_one_and_update` with `$inc` on the per-shard counter
document, inside the write session. Without this, a fast writer B
could draw seq=6 and commit before a slow writer A (which drew seq=5)
commits; a consumer polling between B's commit and A's commit sees
seq=6 and advances past it, so when A finally commits, seq=5 lands
behind the cursor and is never returned. Session-scoped assignment
also serializes concurrent writers on the same shard: two `$inc`s
racing under snapshot isolation conflict at commit, and the loser
retries.

**Per-shard counters.** Counter documents are keyed by
`_id: "stream_seq:<shard_id>"`. A single global counter would couple
the sequence spaces of unrelated shards, so a writer pushing records
into shard B would advance the counter shard A reads back, producing
non-contiguous sequence numbers on shard A's `GetRecords` pages.

**Event names.** `event_name_ddb_str` emits DynamoDB wire casing
(`INSERT`, `MODIFY`, `REMOVE`). When `UpdateItem` creates an item
(upsert with no pre-image), the stream layer emits an `INSERT`, not a
`MODIFY` with a fabricated key-only `OldImage`.

**Retention.** 24 hours, enforced by a TTL index on
`stream_records.created_at`. A `stream_record_cleanup_worker` (hourly)
provides defense in depth.

**`GetRecords` path.** `{ shard_id: <s>, sequence_number: { $gt: after } }`
with ascending sort, backed by the compound index
`(shard_id, sequence_number)`.

**Non-session `write_stream_record`.** The `StreamEngine::write_stream_record`
trait method is a stub that returns an explicit error: the mongo backend
has no callers for it, and enrolling in the wrong or no session would let
a stream record commit while its base-table write rolls back.

**`UpdateTable` stream-enable is idempotent.** If shards already exist
for the table, it reuses them and preserves the existing `stream_label`;
only a first-time enable rotates it. A repeat `UpdateTable`
`{ StreamEnabled: true }` would otherwise duplicate the shard set and
invalidate stream ARNs previously handed out to consumers.

**`stream_label` format.** `YYYY-MM-DDThh:mm:ss.sss` (millisecond
precision, UTC, no timezone suffix), the shape the service uses. All three
backends call one function, `extenddb_storage::util::format_stream_label`,
and bind the result, rather than formatting a timestamp in SQL, so an ARN
issued by one backend is byte-for-byte parseable by tooling that only ever
saw another. Second precision gave a table deleted and recreated within one
second the same stream ARN. Labels written before the change keep their
second-precision form.

### 5.6 Write conflict handling

**Transient-conflict detection.** `is_transient_write_conflict` returns
true for the `TransientTransactionError` label or a raw `WriteConflict`
(code 112). Under snapshot isolation both mean nothing was applied and the
transaction may be re-run; a conflict with a concurrent writer is the
usual cause. It does not match the `UnknownTransactionCommitResult` label:
under that label the commit may already have applied, so the body is never
re-run, and `classify_commit_error` retries `commitTransaction` in place,
which is idempotent.

**Retry loop.** Session-scoped writes (Put / Delete / Update / TWI) wrap
the transaction body in a `for attempt in 0..CONTENTION_RETRY_ATTEMPTS`
loop (1,000 attempts). Before each attempt after the first, the loop stops
once `CONTENTION_DEADLINE` (10 s) has passed since the request started.
Each attempt starts a fresh transaction, runs the body, and either
commits, aborts and retries (transient), or aborts and returns (fatal).
Retries sleep with jittered exponential backoff:
`backoff_sleep` waits a uniform 0 to 50 µs × 2^min(attempt, 8), which is at
most 12.8 ms from the ninth attempt on and sums to at most about 12.7 s
over the 1,000 attempts (6.4 s expected). Tokio's timer ticks every
millisecond and rounds a sleep up to the next tick, so for the first five
attempts (longest jitter under 1 ms) the wait is set by the tick, not by
the jitter. The helpers that run inside the transaction (index entry
writes, the stream shard lookup, the stream sequence counter draw and the
stream record insert) map a transient conflict to `StorageError::Transient`
through `write_conflict::transaction_error`, and the transaction body
turns that into a re-run like a conflict on the data collection.

**UpdateItem's OCC guard on top.** `UpdateItem` uses a `_v` version filter.
In snapshot mode, the transaction supplies the point-in-time view used to
compute the update. Under every accepted read concern, the versioned
`replace_one` ensures the write commits only if the row's `_v` still matches
what was read. If `matched_count == 0` the attempt returns `Stale` (a distinct
signal from `Transient`) and the loop restarts. The native fast path always
emits `$inc: {_v: 1}` so a concurrent slow-path update racing against a stale
read fails its filter and retries.

**Exhaustion behavior.** Single-item retry exhaustion (PutItem,
DeleteItem, UpdateItem) returns `StorageError::Transient`, built by
`write_conflict::retry_budget_exhausted`. Its message reads
`<operation>: could not commit in <N> attempts: <last error>` and carries
the last error that ended an attempt: the driver's text, or a fixed
sentence after an UpdateItem version miss. The engine logs it and answers
HTTP 503 `ServiceUnavailable`, which the SDKs retry. The server counts
that 503 as a system error, not under
`TransactionConflict`. `TransactWriteItems` exhaustion surfaces as
`StorageError::TransactionCanceled` with a synthetic per-op
`TransactionConflict` reason so wire consumers see the DDB-canonical
error string instead of a bare HTTP 500.

**Conditional insert races.** A conditional PutItem on a nonexistent key
that raced against a concurrent inserter can manifest as either an
E11000 duplicate-key (unique-index race) or a WriteConflict (snapshot
race). The write path maps E11000 to `ConditionFailed` after
re-reading the winner outside the session; WriteConflict falls through
the normal retry loop, and the retry re-reads and sees the winner via
the existing-doc branch.

### 5.7 TTL

Two TTL surfaces:

**Storage-native TTL indexes**, configured at bootstrap:
- `idempotency_tokens.created_at`: 600s (§4.6 for the rationale).
- `stream_records.created_at`: 24 h.
- `iam_sessions.expires_at`: `expireAfterSeconds: 0`.

**Application-level DynamoDB TTL**: user-configured `TimeToLive`
attribute per table. MongoDB's native TTL runs at the storage engine
and cannot emit ExtendDB stream records with the required `Service`
user identity, so the backend maintains its own worker.

`update_ttl` sets `ttl_attribute` on the table doc. `create_ttl_index`
creates a sparse index on `item_data.{ttl_attribute}.N` for ordinary
attribute names and marks `ttl_index_ready: true`. The flag means that
the table's TTL cleanup path is ready; dotted attribute names use the
literal-field expression path instead of a physical index, but are also
marked ready. The `ttl_cleanup_worker` (60s cadence) walks tables with
`ttl_index_ready`, finds expired items in batches of 100
per table, and issues `DataEngine::delete_item` with a re-check
condition (`attribute_exists(ttl) AND ttl <= now`) to prevent races
with concurrent writes. The delete carries a `StreamCapture` with
`UserIdentity { identity_type: "Service", principal_id: "dynamodb.amazonaws.com" }`
so the stream record matches DynamoDB's format.

### 5.8 Backups

`CreateBackup` copies the source table by running a server-side
aggregation pipeline `[{ $out: "_backup_<backup_id>" }]` on the data
collection. `$out` writes the target collection server-side without
per-item traffic between the driver and the server. It reads the live
collection, so the copy is not a point-in-time snapshot: writes made while
it runs can be in the backup without writes that preceded them (see
`docs/differences-from-dynamodb.md`, Backup and Restore). The destination
name is derived from a UUID because the caller-visible `backup_arn`
contains characters (`:`, `/`) that MongoDB does not allow in
collection names.

`RestoreTableFromBackup` creates the target table `CREATING` from the
table definition the engine resolves from the backup, returns, and then, in
a background task, clones the backup collection into the new data
collection with the same `$out` pipeline in reverse and hands the target to
the index backfill worker, which makes it `ACTIVE`. A restore whose owner
stops before the hand-over is removed by the heartbeat sweep (startup and
every 15 s, once the heartbeat is 60 s old).

`DeleteBackup` drops the physical collection using `backup_id` from
the metadata document and marks the metadata row `DELETED`.

Implementation: `backup_engine.rs`.

### 5.9 Account ID validation

Injection defense on all account-scoped operations (`validate_account_id`
in `lib.rs`). Reject `$` (operator injection), `.` (field-path
traversal), null bytes, and non-ASCII. Runs before any query
construction.

### 5.10 Catalog status check

The catalog and the data database each hold a migration ledger, the
`extenddb_migrations` collection. `extenddb serve` reads the catalog's
status from both ledgers through the shared migration runner before it
opens the engine, and refuses a catalog with pending migrations or with a
breaking migration this binary does not know, as on every backend.
[ADR-0023](../adr/0023-catalog-migrations.md) records the design.

The factory registers and reads the status before it builds the engine
or starts the startup key repair, so a server that refuses has written
nothing but its registration, which it deletes. A command that opens
the catalog beside a server (`ServerComponentsOptions::beside_server`:
`extenddb backup list`, the purge's dry run) starts no repair; the
server does.

## 6. Crate Structure

```
crates/storage-mongodb/
├── Cargo.toml
└── src/
    ├── lib.rs                  # MongoEngine, GSI cache, inventory registrations
    ├── config.rs               # MongoStorageConfig
    ├── operations.rs           # OperationsEngine (CLI): connection parsing, redaction
    ├── bootstrapper.rs         # init / destroy / migrations
    ├── table_engine.rs         # CreateTable, UpdateTable, DeleteTable, DescribeTable
    ├── data_engine.rs          # PutItem, GetItem, DeleteItem, UpdateItem, Query, Scan, Transactions, pushdown fast path
    ├── data/mod.rs             # composite_id, item_to_document, index_document, binary_sk_to_hex
    ├── condition.rs            # DDB condition Expr → MongoDB filter compiler
    ├── pushdown.rs             # is_pushable analyzer — pushdown correctness boundary
    ├── stream_engine.rs        # Shard management, sequence numbers, GetRecords
    ├── metadata_engine.rs      # TTL configuration, tags, table size bookkeeping
    ├── ttl_worker.rs           # TTL sweep, stream record cleanup, GSI backfill workers
    ├── backup_engine.rs        # $out-based backup and restore
    ├── management_store.rs     # IAM CRUD, settings, metrics, rate limiting
    ├── authorization_store.rs  # Policy fetching for auth decisions
    ├── credential_store.rs     # Access-key lookup + AES-GCM decryption
    ├── catalog_store.rs        # SettingsStore / DiagnosticsStore glue
    ├── admin_store.rs          # Admin operations (currently thin)
    └── worker_store.rs         # WorkerStore: CREATING -> ACTIVE table transitions
```

## 7. `MongoEngine` Struct

```rust
pub struct MongoEngine {
    client: mongodb::Client,
    catalog_db: mongodb::Database,
    data_db: mongodb::Database,
    region: String,
    gsi_cache: dashmap::DashMap<String, (bool, std::time::Instant)>,
}

const GSI_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(60);
```

`MongoEngine::new` parses the connection string, rejects non-primary
read preferences, then constructs the shared data client. An explicitly
configured `max_connections` value overrides the URI's `maxPoolSize`; when it
is omitted, the URI remains authoritative. `catalog_db` and `data_db` are
lightweight handles against that shared client.

`gsi_cache` entries carry the observation time so a stale entry
(`elapsed() > GSI_CACHE_TTL`) is treated as a miss and re-read from the
catalog. This keeps writes correct when a GSI is added or dropped on
another ExtendDB instance sharing the catalog.

## 8. Configuration

```toml
[storage.mongodb]
connection_string = "mongodb://localhost:27017/?replicaSet=rs0"
# max_connections = 50           # Optional data-client pool override
# max_catalog_connections = 20   # Optional management/authentication override
```

Both pool settings are optional and must be at least `1` when supplied. If a
setting is omitted, the MongoDB connection string's `maxPoolSize` remains in
force.

The shared data client, configured by `max_connections`, carries table and item
operations as well as metadata, backup, and background-worker traffic. The
MongoEngine's catalog handles also use this client, so catalog reads performed
by table, metadata, backup, time-to-live, stream-cleanup, and index-backfill
code consume this pool.

The separate shared management client, configured by
`max_catalog_connections`, carries management-store, credential, and
authorization traffic. Catalog and authentication stores clone this client,
so this is one combined limit rather than one independent pool per store; it
must cover the expected management and authentication concurrency together.

```rust
#[derive(Debug, Clone, Deserialize)]
pub struct MongoStorageConfig {
    pub connection_string: String,
    #[serde(default, deserialize_with = "positive_opt_u32")]
    pub max_connections: Option<u32>,
    #[serde(default, deserialize_with = "positive_opt_u32")]
    pub max_catalog_connections: Option<u32>,
}
```

The connection string must use `readPreference=primary` (the driver
default). The engine opens the catalog database with read preference
primary and read concern `local` whatever the connection string says, so
the backup claim protocol sees every write the primary acknowledged. It
also sets write concern `majority` on the catalog database and on the `$out`
copies of CreateBackup and restore, so an acknowledged claim is not rolled
back by a failover; a connection string that sets a weaker write concern
(`w=0`, a numeric or tagged `w`, `journal=false`) is refused at startup. Persisting the connection string in
`settings.data_connection_string` uses the raw string as-is; the bin
layer shows it through the `OperationsEngine::redact_connection_string`
hook, which hides the password and every option value that may hold a
secret, and the driver's error for a string it cannot read has the same
values hidden (`crates/storage-mongodb/src/uri_redact.rs` says which). A
string whose shown option value holds a `;`, `&` or `=` (raw or still
percent-encoded after one decoding), or whose only `@` follows the first
`?`, is refused before the driver reads it.

## 9. Bootstrapper Flow

**`extenddb init`:** takes the migration lock, whose claim creates the
catalog database, and checks under it that the catalog is not
initialized. It applies every migration through the shared runner:
migration 1 creates the catalog and data collections and their indexes,
and the runner records each body in its database's ledger once the body
completes. Still under the lock, it writes
the encryption key, the default account, the admin user and the data
connection rows, checking the lock's lease before each request as the
runner does, and then releases the lock.
[ADR-0023](../adr/0023-catalog-migrations.md) records the design.

**`extenddb destroy`:** drop both databases.

## 10. Inventory Registrations

Six `inventory::submit!` blocks in `lib.rs`:

- `BackendRegistration`: factory for `MongoBootstrapper`, called by
  `extenddb init`.
- `OperationsEngineRegistration`: CLI operations (connection parsing,
  redaction, identifier validation, sensitive-key detection).
- `StorageConfigRegistration`: TOML deserializer for
  `[storage.mongodb]`.
- `SettingsStoreRegistration`: factory for `MongoCatalogStore` acting
  as `SettingsStore`.
- `DiagnosticsStoreRegistration`: factory for `MongoCatalogStore`
  acting as `DiagnosticsStore`.
- `ServerComponentsRegistration`: factory called by `extenddb serve`
  that constructs `MongoEngine`, `MongoCatalogStore`,
  `MongoCredentialStore`, and `MongoRuntimeHooks` (which spawns the
  TTL, stream-cleanup, and GSI-backfill workers).

No changes to `crates/server/`, `crates/engine/`, or `crates/auth/`
are required; everything flows through the plugin registration
system.

## 11. Dependencies

```toml
[dependencies]
mongodb.workspace = true       # 3.x, async, tokio-runtime
bson.workspace = true
dashmap.workspace = true       # GSI existence cache
tokio.workspace = true
async-trait.workspace = true
futures.workspace = true
serde.workspace = true
serde_json.workspace = true
toml.workspace = true
tracing.workspace = true
time.workspace = true
uuid.workspace = true
base64.workspace = true
rand.workspace = true
bcrypt.workspace = true
zeroize.workspace = true
thiserror.workspace = true
anyhow.workspace = true
inventory.workspace = true
extenddb-core.workspace = true
extenddb-storage.workspace = true
extenddb-auth.workspace = true
crc32fast.workspace = true

[dev-dependencies]
proptest = "1"   # pushdown parity harness
```

## 12. Feature coverage

The backend implements every trait in `extenddb-storage`:

**Data plane**
- `TableEngine`: Create/Delete/Describe/List/UpdateTable, including
  GSI create with async backfill, LSI create, and idempotent
  stream-enable on UpdateTable.
- `DataEngine`: PutItem, GetItem, DeleteItem, UpdateItem, Query,
  Scan (including parallel scan), TransactGetItems, TransactWriteItems,
  BatchGetItem, BatchWriteItem. Condition expressions run session-
  scoped with an analyzer-gated pushdown fast path for a certified
  subset.
- `StreamEngine`: session-scoped per-shard sequence numbers, four
  shards per stream, CRC32 pk routing, TRIM_HORIZON / LATEST /
  AT_SEQUENCE_NUMBER / AFTER_SEQUENCE_NUMBER / AT_TIMESTAMP iterators,
  24h retention.
- `MetadataEngine`: TTL lifecycle, tags, table-size tracking.
- `BackupEngine`: CreateBackup, RestoreTableFromBackup, DeleteBackup
  via server-side `$out` aggregation.

**Control plane and catalog**
- `Bootstrapper`: init, destroy, migrate, verify. Creates the
  catalog and data databases, seeds encryption key and admin user,
  applies index schema.
- `WorkerStore`: `process_control_plane_transitions` flips tables
  from `CREATING` to `ACTIVE` once their `status_transition_at`
  passes. The table's `CREATING` GSIs flip with it, in one
  transaction. `create_table_impl` (and restore) write `CREATING` with a
  scheduled transition when `control_plane_delay_seconds` > 0, or
  `ACTIVE` directly when it is 0. `delete_table_impl` marks the
  document `DELETING` and finishes the delete in the request, in a task
  of its own that a client's timeout does not cancel; the same pass
  finishes a delete whose document is still `DELETING` 60 s after the
  mark (a step that failed, a process that died).
- `ManagementStore`, `AdminStore`, `SettingsStore`, `MetricsStore`,
  `RateLimitStore`: the catalog trait surface.
- `AuthorizationStore`: user/group/role/permissions-boundary/session
  policy lookup for IAM evaluation.
- `MongoCredentialStore`: SigV4 credential resolution with
  AES-GCM-decrypted secret keys on a cache miss; the credential cache keeps the
  derived signing key and wipes the secret.

**Background workers**, spawned from `MongoRuntimeHooks::spawn_workers`:
- `ttl_cleanup_worker`: sweep expired items every 60 s, emit
  service-attributed stream records for the deletes.
- `stream_record_cleanup_worker`: hourly defense-in-depth for the
  24 h retention TTL index.
- `gsi_backfill_worker`: drain `indexes` rows in `CREATING` state,
  scan the base collection with a persistent cursor, flip to ACTIVE.
  It skips a GSI that CreateTable wrote with its table while the
  table is `CREATING`. The control-plane pass activates that GSI
  with the table.
- `control_plane_worker`: flip `tables` rows, with the GSIs created
  with them, from `CREATING` to `ACTIVE` once their scheduled
  `status_transition_at` passes. Finish the deletes left `DELETING`
  once theirs passes.

## 13. Testing Strategy

- **Unit tests:** netstring `_id` encoding, hex sort-key ordering,
  condition compiler, shard-id derivation, next_string_prefix,
  Decimal128 rejection, index-doc key disambiguation.
- **Property tests:** `tests/pushdown_parity.rs` checks random items and
  expressions for agreement between the compiled BSON filter
  and `evaluate_condition`.
- **Integration tests:** The dual-target `tests/rust/` SDK suite (the
  same AWS-SDK wire tests the PostgreSQL backend runs) executed against a
  MongoDB-backed server on a single-node replica set in Docker
  (`mongod --replSet rs0`), via `devtools/run-mongodb-tests -- --rust
  --rust-integration`.
- **Existing pytest suite:** Passes unchanged (backend-agnostic wire
  protocol tests), via `devtools/run-mongodb-tests -- --pytest
  --comprehensive --parallel`.
- **CI:** `.github/workflows/integration-mongodb.yml` runs the pytest and
  rust-integration suites as two parallel jobs, each building with
  `--no-default-features --features mongodb` and delegating to
  `devtools/run-mongodb-tests`,
  which bootstraps a single-node MongoDB 7.0 replica set.

## 14. Deployment Requirements

- MongoDB **7.0+** in **replica set** mode. Standalone nodes reject
  multi-document transactions.
- **`readPreference=primary`** on the connection string. Non-primary
  is rejected at engine startup.
- Single-node replica set is fine for development / CI. Production:
  3-node replica set.
- Target scale: < 500 DynamoDB tables. At 500 tables with 2 GSIs each
  (~1,500 collections), WiredTiger handles the count comfortably with
  default settings. Ensure `ulimit -n ≥ 65536`.

## 15. Design Decisions Summary

| Decision | Choice | Rationale |
|----------|--------|-----------|
| Conditional writes | Read + evaluate + write inside a MongoDB transaction session | Snapshot mode delivers DDB's isolation contract; pre-image reused for `ReturnValuesOnConditionCheckFailure = ALL_OLD` and `OldImage`. |
| Filter pushdown | Analyzer-gated fast path; `is_pushable` certifies a subset | Compiler in `condition.rs` handles broader syntax than production uses; the analyzer is the correctness boundary. |
| GSI live sync | Synchronous inline within the base write's session, gated by a 60s-TTL cache | Strongly-consistent GSI reads; no Change Stream recovery. |
| GSI async backfill | `CREATING` → `ACTIVE` via `gsi_backfill_worker` with persistent `backfill_cursor` | Matches DDB's async UpdateTable contract; restart-safe. |
| Index-doc identity | Composite `_id = netstring(idx_pk, idx_sk, base_pk, base_sk)` + `base_pk` / `base_sk_?` as first-class fields | Base-key disambiguation for non-unique index keys; compound cursor pagination without touching `item_data`. |
| Composite `_id` | Netstring `<len>:<part>,...` | Delimiter-free framing between pk and sk. |
| Binary sort keys | Stored as lowercase hex strings | BSON Binary comparison is length-first-then-content, diverging from DDB unsigned-lex byte order across mismatched lengths. |
| Sort key numbers | Native BSON `Decimal128`; values exceeding 34 sig-digits rejected | Correct numeric ordering; no silent precision loss. |
| DynamoDB Streams | Inline record writes to `stream_records` in the base write's session; per-shard sequence counters | Behavioral parity with PostgreSQL backend; per-shard monotonicity is a contract. |
| Sequence assignment | Inside the write session | Prevents ordering holes where a fast writer commits a higher seq before a slower earlier one does. |
| Stream shard ID | `shardId-{table_id}-{i:012}` | Cross-tenant isolation on same-named tables. |
| Stream retention | 24h TTL index on `stream_records.created_at` + hourly cleanup worker | Primary enforcement at storage; worker is defense in depth. |
| WriteConflict handling | Retry with jittered exponential backoff (up to 1,000 attempts or 10 s, whichever comes first); TWI exhaustion → `TransactionCanceled` with synthetic `TransactionConflict` reasons | Bounded tail latency; DDB-canonical error surface. |
| UpdateItem concurrency | Configured transaction read concern + `_v` version filter + retry; native fast-path always `$inc: {_v: 1}` | Prevents lost updates; snapshot mode additionally supplies a point-in-time read view. |
| Idempotency retention | Unique `(account_id, token)` index + 600s TTL + 600 000 ms data-plane age filter that replaces an older document | Unique-index race safety under every accepted read concern; a token is in use for 10 minutes whatever the TTL monitor's cadence. |
| Backups | Per-backup collection via server-side `$out` aggregation | No per-item driver traffic; metadata schema decoupled from collection name. |
| Parallel scan | Application-side `crc32(pk) % segments` + lazy cursor | Rare feature; server-side bucketing would tax every write. Lazy iteration prevents item-drops under hot-key skew. |
| Read preference | `primary` enforced at engine startup | `ConsistentRead=true` requires linearizable reads. |

## 16. Performance Characteristics

**Hot path: single-item conditional write.** One MongoDB transaction
session covers pre-image read, condition eval, base write, GSI sync,
stream insert (per-shard counter `$inc` + document insert). On a local
replica set, session overhead is ~sub-ms over a raw driver call. The
session is what buys the DDB atomicity contract; it is the
compatibility, not overhead. The pushdown fast path collapses this to
a single `find_one_and_*` for the certified subset on tables with no
GSIs / streams.

**Unconditional single-item update, no GSIs, no streams.** Native
fast path: one `find_one_and_update` with compiled `$set` / `$unset` /
`$inc` outside any session. The `$inc: {_v: 1}` keeps the fast path
safe against a concurrent slow-path update.

**GSI write overhead.** No GSIs: zero (cached). Has GSIs: one catalog
`find` (cached for subsequent writes on the same table until
`GSI_CACHE_TTL` elapses) + one upsert or delete per index per write,
all inside the base write's session.

**Stream write overhead.** One counter `$inc` + one `stream_records`
insert per write, inside the base write's session.

**Query / Scan.** Index lookups on `(pk, sk_?)` for base tables and
`(pk, sk_?, base_pk, base_sk_?)` for index queries. `GetRecords`
uses the compound `(shard_id, sequence_number)` index.

**TransactWriteItems.** Multi-collection ACID transaction with the
configured `transaction_read_concern` (default `"snapshot"`) and
majority write concern; up to 100 operations
per the DDB spec. Retried on transient conflicts with jittered backoff.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](../../LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
