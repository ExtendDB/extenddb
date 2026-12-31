---
description: "Change data capture for tables: stream records, shards, iterators and retention."
version: "1.0"
date: "2026-04-03"
status: "Draft: high-level design choices only (detailed design deferred)"
---

# Component design: DynamoDB Streams

## 1. Purpose

DynamoDB Streams provides change data capture (CDC) for DynamoDB tables. When enabled on a table, every write (PutItem, UpdateItem, DeleteItem, BatchWriteItem, TransactWriteItems) generates a stream record containing the item's key and optionally the old/new images.

This document outlines the design space and recommended direction. Detailed design decisions (shard management, retention, iterator semantics) are deferred until the core data plane is stable.

## 2. API Surface

Four operations, served on the same HTTP endpoint as DynamoDB operations:

| Operation | Description |
|-----------|-------------|
| `DescribeStream` | Return stream ARN, status, shard list with parent/child relationships |
| `ListStreams` | List streams, optionally filtered by table name |
| `GetShardIterator` | Get an iterator for a shard (TRIM_HORIZON, LATEST, AT_SEQUENCE_NUMBER, AFTER_SEQUENCE_NUMBER, AT_TIMESTAMP) |
| `GetRecords` | Read up to 1000 records, or until the records reach about 512 KiB, from a shard using an iterator |

**Note:** In real DynamoDB, Streams is a separate service with its own endpoint (`streams.dynamodb.<region>.amazonaws.com`) and its own SDK client (`boto3.client('dynamodbstreams')` in Python, `DynamoDbStreamsClient` in Java). ExtendDB serves both services on a single port. This works because SDK clients accept `endpoint_url` overrides: the user sets both `AWS_ENDPOINT_URL_DYNAMODB` and `AWS_ENDPOINT_URL_DYNAMODB_STREAMS` to the same ExtendDB address. The `X-Amz-Target` prefix distinguishes the two services: DynamoDB operations use `DynamoDB_20120810.<Op>`, Streams operations use `DynamoDBStreams_20120810.<Op>`. Both use `dynamodb` as the SigV4 signing name, so authentication is identical. See `01-requirements.md` §11 and `08-component-config.md` §10 for SDK configuration details.

## 3. Stream Record Format

```rust
pub struct StreamRecord {
    pub event_id: String,
    pub event_name: StreamEventName,  // INSERT, MODIFY, REMOVE
    pub event_version: String,        // "1.1"
    pub event_source: String,         // "aws:dynamodb"
    pub aws_region: String,
    pub dynamodb: StreamRecordData,
}

pub struct StreamRecordData {
    pub approximate_creation_date_time: i64,  // epoch seconds
    pub keys: BTreeMap<String, AttributeValue>,
    pub new_image: Option<BTreeMap<String, AttributeValue>>,
    pub old_image: Option<BTreeMap<String, AttributeValue>>,
    pub sequence_number: String,
    pub size_bytes: i64,
    pub stream_view_type: StreamViewType,
}

pub enum StreamEventName { Insert, Modify, Remove }
pub enum StreamViewType { KeysOnly, NewImage, OldImage, NewAndOldImages }
```

## 4. Design Space

### 4.1 Capture Mechanism

| Option | Description | Pros | Cons |
|--------|-------------|------|------|
| **A: Application-layer** | Core operation handlers call `storage.write_stream_record()` after successful writes | Portable across all backends; consistent behavior | Slight overhead per write; must handle failure (stream write fails after data write) |
| **B: Storage-layer triggers** | PostgreSQL triggers / CDC (e.g., logical replication) | Zero application overhead; native to backend | Backend-specific; different behavior per backend; harder to control stream view type |
| **C: Hybrid** | Application layer captures the record, storage layer persists it in the same transaction | Atomic with the data write; portable capture logic | Requires the storage trait to support "write data + stream record in one transaction" |

**Recommended: Option C (Hybrid)**
The core handler constructs the stream record (it has access to old/new images). The storage engine persists the stream record in the same transaction as the data write. This ensures atomicity (no stream record without a data write, no data write without a stream record) while keeping the capture logic portable.

### 4.2 Shard Management

| Option | Description | Pros | Cons |
|--------|-------------|------|------|
| **A: Fixed shards** | One shard per table, never splits | Simple; predictable | Doesn't scale; single reader bottleneck |
| **B: Hash-based shards** | Fixed number of shards per table (e.g., 4), records assigned by partition key hash | Parallel reads; simple assignment | Fixed parallelism; no dynamic scaling |
| **C: Dynamic splitting** | Shards split when throughput exceeds threshold, creating parent/child relationships | Matches DynamoDB behavior; scales | Complex; requires shard lineage tracking |

**Recommended: Option B initially, migrate to C later**
Start with a configurable fixed number of shards per table (default: 4). Records are assigned to shards by hashing the partition key. This supports parallel consumers without the complexity of dynamic splitting. The shard iterator API is designed to support parent/child relationships from day one, so migrating to dynamic splitting later is backward-compatible.

### 4.3 Record Storage

| Option | Description |
|--------|-------------|
| **A: Same database** | Stream records stored in the storage backend (e.g., `_dynamodb_stream_records` table in PostgreSQL) |
| **B: Separate store** | Stream records in a dedicated system (e.g., Kafka, Redis Streams) |

**Recommended: Option A**
Store stream records in the same database as the data. This allows atomic writes (data + stream record in one transaction) and avoids introducing additional infrastructure dependencies. The `StorageEngine` trait already includes stream record methods.

### 4.4 Retention & Cleanup

DynamoDB retains stream records for 24 hours. Options:
- **Background worker**: Periodically delete records older than the retention period
- **TTL on the storage side**: PostgreSQL `pg_cron` or application-level scheduled task

**Recommended:** Application-level background task (same pattern as TTL cleanup), configurable retention period (default: 24 hours).

### 4.5 Enable and Disable

A table has a sequence of streams. `UpdateTable StreamEnabled=false` closes the current one: the stored specification becomes `{StreamEnabled: false}` with the stream's view type (DescribeTable omits a disabled `StreamSpecification`), `LatestStreamArn` and `LatestStreamLabel` keep naming the closed stream, DescribeStream reports it `DISABLED` with its original view type, and every open shard gets an `EndingSequenceNumber` (its last record's sequence number, or its starting number when it holds none). `StreamEnabled=true` afterwards creates a new stream: a new label later than the previous one, four new shard ids, the requested view type. The closed stream stays describable and listed; ListStreams lists every stream of a table, newest first. Enabling a table whose stream is enabled, and disabling a table with no enabled stream, are refused with `ValidationException`.

Each stream's identity is carried in its shard ids, `shardId-{table_id}-{label_millis:013}{view_type:1}{index:02}`, so no backend stores a stream table. Shard ids from before this scheme (`shardId-{table_id}-{index}`, and the `shardId-{table_name}-{index}` form SQLite and PostgreSQL wrote before v0.1.14) belong to the table's current stream. Writes record only to open shards. The rules shared by the four backends live in `extenddb_storage::stream_lineage`; each backend reads its table row and shard rows and calls them.

On Cassandra the write paths compute a record's partition from the table id and partition key alone, inside the data write's LOGGED BATCH, so records stay in one partition per shard index and a stream's shard is a range of that partition: after its `StartingSequenceNumber`, up to its `EndingSequenceNumber` once closed. A new stream's shards start one above the larger of the enabling server's next clock value and the last `EndingSequenceNumber` among the table's shards.

A stream change travels alone: an `UpdateTable` that carries `StreamSpecification` beside `BillingMode` or `ProvisionedThroughput` is refused with `You cannot modify stream status while updating table IOPS`, beside an index `Create` or `Delete` with `You cannot create or delete index while changing stream status`, beside an index `Update` that carries `WarmThroughput` with `WarmThroughput must be the only operation in the request`, and beside `TableClass` with `TableClass modification must be the only operation in the request`; nothing is applied. For a table that does not exist these sentences come ahead of `ResourceNotFoundException`, except beside a `BillingMode` without `ProvisionedThroughput`. There `DeletionProtectionEnabled` comes ahead of an index `WarmThroughput`, and beside a `BillingMode` an index `Update` or `Create` can get its own index sentence first (`missing_table_index_sentence` in `crates/engine/src/update_table.rs`). The service accepts an index `Update` of `ProvisionedThroughput` beside a stream change; ExtendDB answers that request as it answers the Update alone (#716). A table created with `StreamSpecification {StreamEnabled: false}` stores nothing of it.

Writes racing a disable. The service's rule (measured 2026-10-24, 569 writes against one disable): every write accepted before the stream reports `DISABLED` lands in the closed stream before its shard's `EndingSequenceNumber`, and a write after that records nothing. ExtendDB closes the shards in the `UpdateTable` call. On SQLite the engine write lock serialises the close against every write. On PostgreSQL the write path reads the open shards without a lock. It locks the one shard its record goes to `FOR KEY SHARE`, re-checks that the shard is still open, and stores the record in `stream_pending`. The record gets its sequence number after the write commits. The close runs in one READ COMMITTED data transaction. It locks the open rows `FOR UPDATE`, numbers the pending records of each shard it locked, and then takes the ending numbers. The record of a write that locked its row before the close therefore gets a number at or below the ending number. A later write finds the row closed and records nothing. Before that transaction, the close numbers each shard's backlog in the numbering worker's batches. Writers do not wait for the row lock of those batches, so a write waits only while the close numbers the records committed in between. The close locks the rows in shard id order, and `TransactWriteItems` stores its records in the same order, so the two cannot deadlock. On Cassandra a new stream's shards start one above the larger of the enabling server's next clock value and the last `EndingSequenceNumber` among the table's shards, so on one server a write of the closed stream that commits after the close falls between the old shard's ending number and the new shard's starting number and is read by neither stream (the sequence is drawn in the write's LOGGED BATCH, which the close cannot wait for). A record of the old stream committed before the close by a server whose clock is ahead of the enabling server's is in the closed shard's ending number, so it is below the start and in one stream only; with several servers, a raced record from a server whose clock is ahead can land above the start, in the new stream. A server whose clock is behind the start can write a new-stream record below it, which no stream reads. Both cases are part of the deferred cross-instance consistency item below. On MongoDB the window is one write transaction wide: a write whose transaction read the shard as open and commits after the close lands past the ending number; closing the gap needs the write transaction to touch the shard document and the stream path to classify the resulting write conflict as retryable, which it does not today. On every backend a write that found no open shard because its key info pre-dated the disable is acknowledged and recorded in no stream; the service records every write it acknowledges while the disable is in progress. A table toggled many times accumulates four closed shard rows per cycle; nothing sweeps a live table's closed shards. On PostgreSQL, MongoDB and Cassandra an enable commits its catalog row before inserting its shards, so a disable that reads the row in between closes whatever shards exist at that instant; the enable re-reads the row after its inserts and closes its own shards when the row no longer says enabled with its label, so a stream never reports `DISABLED` with open shards.

## 5. Integration Points

### 5.1 Write Path Integration

```
PutItem/DeleteItem handler:
  1. Construct full StreamRecord (engine knows old/new images for Put and Delete)
  2. Call storage.put_item(..., stream_record) or storage.delete_item(..., stream_record)
     - Storage executes both in a single transaction
  3. Return response

UpdateItem handler:
  1. Construct StreamCapture metadata (stream ARN, view type, shard, sequence, keys)
     — engine does NOT know the new_image yet (it depends on apply_update inside the tx)
  2. Call storage.update_item(..., stream_capture)
     - Storage: SELECT FOR UPDATE, apply_update, then construct full StreamRecord
       with old_image/new_image based on stream_view_type, all in one transaction
  3. Return response
```

The `StorageEngine` trait supports two patterns for atomic stream writes:

- **PutItem/DeleteItem:** The engine pre-constructs the full `StreamRecord` and passes it via the `stream_record` field. The storage backend simply INSERTs it in the same transaction.
- **UpdateItem:** The engine passes a `StreamCapture` struct with metadata. The storage backend constructs the full `StreamRecord` after `apply_update` produces the `new_image`, then INSERTs it in the same transaction.

```rust
// PutItem/DeleteItem: engine pre-constructs the full record
pub struct PutItemInput {
    // ...
    pub stream_record: Option<StreamRecord>,  // None if streams not enabled
}

// UpdateItem: engine passes metadata, storage constructs the record
pub struct UpdateItemInput {
    // ...
    pub stream_capture: Option<StreamCapture>,  // None if streams not enabled
}

/// Metadata for stream record construction inside the storage transaction.
pub struct StreamCapture {
    pub stream_arn: String,
    pub stream_view_type: StreamViewType,
    pub shard_id: String,
    pub sequence_number: String,
    pub event_name: StreamEventName,
    pub keys: BTreeMap<String, AttributeValue>,
}
```

### 5.2 Read Path (GetRecords)

```
GetRecords handler:
  1. Validate shard iterator
  2. Call storage.get_stream_records(shard_id, after_sequence, n) in batches
     of 16, 32, 64 and more records, until limit records, about 512 KiB, or
     a batch shorter than asked (the shard has no more records to return now)
  3. End the page at the record that brings it to about 512 KiB
     (records_in_page: 524,288 bytes and 436 bytes a record, fitted to measured pages)
  4. Format response with records + next shard iterator
```

## 6. Deferred Decisions

| Decision | Status | Notes |
|----------|--------|-------|
| Dynamic shard splitting algorithm | Deferred | Start with fixed shards |
| Shard iterator expiration (DynamoDB: 15 min) | Deferred | Implement after basic flow works |
| Cross-instance stream consistency | Deferred | Relevant for multi-instance deployments |
| Stream record deduplication | Deferred | Relevant for at-least-once delivery guarantees |
| Kinesis adapter compatibility | Deferred | DynamoDB Streams has a Kinesis-compatible adapter |
| Stream enable/disable lifecycle | Decided | See 4.5: disable closes the shards, enable creates a new stream |

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
