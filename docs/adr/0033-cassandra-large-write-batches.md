# ADR-0033: Cassandra Splits a Large Item's Write Into Batches It Accepts

- Status: Accepted
- Date: 2026-12-09
- Deciders: ExtendDB Cassandra plugin contributors
- Amends: ADR-0010, ADR-0018, ADR-0027

## Context

An item write on the Cassandra backend sends its rows in a logged batch: the
secondary-index rows, a queue row per asynchronous GSI and the stream record
after the base row's lightweight transaction (ADR-0020), and on a TTL-enabled
table the base row itself with its TTL queue and outbox rows (ADR-0010). A
store-backed or in-catalog restore sends an item's base row and index rows in
one batch.

Cassandra refuses a batch whose mutations span more than one partition key once
their data passes `batch_size_fail_threshold`, 50 KiB unless the operator
changed it, with "Batch too large". Measured on Cassandra 4.1, each shape twice:

| Batch | Result |
|---|---|
| Logged, one partition key in two tables of one keyspace, 2 x 60,000 bytes | applied |
| Logged, two partitions, 2 x 60,000 bytes | refused |
| Logged, one statement of 400,000 bytes | applied |
| Logged, two partitions, 60,000 bytes and 1 byte | refused |
| Unlogged, two partitions, 2 x 60,000 bytes | refused |

The threshold is node-wide. `system_views.settings` refuses an update
("Modification is not supported"), and neither the CQL `BATCH` statement nor
the native protocol's batch frame carries a size option.

The base row, an index row that projects the item, a GSI queue row and a stream
record each carry the item, so a write that needs two of them is refused from an
item of about 25 KB. The service accepts items up to 409,600 bytes on any mix of
indexes, stream and TTL (an LSI entry counts toward that limit, so an item on a
table whose LSI projects every attribute is at most 204,800 bytes).

## Options Considered

1. **Raise the threshold.** Possible only in `cassandra.yaml` or per node over
   JMX, for every client of the cluster. ExtendDB must work on the default,
   which the CI service containers and the Docker Compose file keep.
2. **Group by partition key.** Statements on one partition key form one
   mutation, which is never checked. The base row and its LSI rows share the
   partition key, but GSI rows, queue rows, TTL rows and stream records do not.
3. **Split into ordered batches.** Keep the one batch while it is small, and
   past a byte budget run the statements as several batches in a fixed order.

## Decision

A write lists its statements as units, each one or more statements on a single
partition key, in the order they run (`data::write_batches`). While they total
at most 24,000 bytes (statement text plus bound values, under half of 51,200,
the budget a transaction already used for its index rows and record) they run as
the one batch the write sent before. Past it, consecutive units share a batch
while their total stays within the budget, and a unit over the budget runs as a
batch of its own. The delete of an index's old row and the insert of its new row
are one unit when both rows have one partition key, which an LSI's rows always
do.

The paths that go through the units, and their order past the budget:

- **PutItem and UpdateItem, unclaimed** (TTL off). The base row's lightweight
  transaction, the index rows, the GSI queue rows, then the stream record, so a
  reader that acts on the record finds the index rows written.
- **PutItem and UpdateItem, claimed** (TTL on). When the new image has an
  expiry, a TTL repair marker (a `ttl_repair_inflight` row, ADR-0010, written
  with a one-hour TTL) at `LOCAL_QUORUM`; the base row with the claim kept; the
  index rows, queue rows, TTL outbox and queue rows and the stream record; the
  claim release. The write then hands the marker to the ordinary outbox, whether
  its batches landed or one failed. Every batch carries the mutation timestamp
  pinned after the claim.
- **DeleteItem, unclaimed.** The index tombstones and GSI queue rows, stamped
  with the version read; the base row's lightweight transaction; the stream
  record. A row whose version is null or a counter from before ADR-0027 runs
  its tombstones and queue rows after the lightweight transaction, before the
  record, stamped with the clock as before.
- **DeleteItem, claimed.** The index tombstones, queue rows and TTL queue
  deletes; the item's image and version deleted with the claim kept; the stream
  record; the row's delete, which deletes the claim.
- **The TTL sweep's effects** (index tombstones, queue rows, the REMOVE record,
  replayed at the recorded delete timestamp), and its restore of a surviving
  item's index rows. The base row is deleted after them, as before.
- **The GSI queue worker's apply of one entry**: the old row's delete and the
  new row's insert at the entry's stamp.
- **Restore** (store-backed and in-catalog). The base row, then the index rows,
  at the restore's stamp.

BatchWriteItem, PartiQL statements and ImportTable reach these paths through
PutItem and DeleteItem. Left out: TransactWriteItems and PartiQL
ExecuteTransaction, which send each member's index rows and record in one batch
(issue #1764), and the GSI backfill of UpdateTable, which sends a page of index
rows in one batch (issue #1765).

## Rationale

- A write whose statements total under 24,000 bytes sends the same batch as
  before, with the same atomicity and cost. A write whose statements total
  between 24,000 bytes and the 51,200 that Cassandra accepts, which it sent as
  one batch before, now runs as several; every copy of the item counts, so on a
  table with an index, a stream and TTL that starts at an item of a few KB.
- Holding the claim until the last batch keeps the serialization ADR-0010
  relies on: a second writer and the TTL sweeper do not land on the key while
  it is held, so no later write's stream record or index row lands before this
  write's, and no expiry acts on a half-written item. A second writer waits on
  its retry backoff and answers TransactionConflictException if every attempt
  meets the claim.
- A write runs its base row before its effects, so a failure never leaves an
  index row, stream record or queue row for an image that was not stored. A
  delete runs its tombstones before the base row's delete, so a failure never
  leaves index rows of a deleted item, which a retry would not remove because
  it finds no item.
- A write that wins the fence against a delete paused before it stores
  `max(previous + 1, now)` and stamps its index rows with it. When the version
  it read is ahead of its clock that is the version plus one, which ties with
  tombstones stamped one above the version read, and a tombstone wins a tie:
  the item stays stored without the index rows it shares with the deleted
  image, where the one batch after the fence wrote nothing for a losing
  delete. Stamped with the version read, the tombstones still remove every
  index row of that image, whose stamps are at most that version, and sit
  below every stamp a winner can choose. A row with a null or counter version
  has index rows at coordinator time and a winner takes its own clock reading,
  so no stamp is below every winner and above those rows; its effects stay
  after the fence. Measured with a test hook that pauses the delete before its
  fence while an update whose clock is behind the item's version wins: at one
  above the version the updated item had no GSI or LSI row, synchronous or
  queued, twice; at the version read it keeps both.
- The TTL queue row is the effect nothing else rebuilds. The repair marker makes
  the TTL worker reconcile the key from the item at quorum on every pass while
  it stands, which is the mechanism ADR-0010 already uses for an ambiguous
  queue-row destroy; the outbox row the write leaves reconciles it once more.

## Consequences

- A failure between two batches of a write leaves the item stored with its
  later effects unwritten, and the request answers with an error. An unclaimed
  write on a table without TTL already leaves that state on a failure after its
  lightweight transaction. On a TTL-enabled table it is new for items past the
  budget: before, such a write was refused whole. The TTL queue row is repaired;
  a missing index row or stream record is not.
- A failure between two batches of a delete leaves the item stored with some
  index rows gone, and the client's retry deletes it, or, on a claimed delete
  past the image's delete, the item deleted with no REMOVE record.
- An unclaimed delete past the budget that loses its fence leaves its
  tombstones and queue rows applied. They remove the rows of the image it
  read that the winning write did not rewrite, which that write also removes,
  and lose to every row the winner wrote. This is the one case where a
  tombstone and an index row tie outside one batch (ADR-0027): a tombstone at
  the version read ties only with the deleted image's own rows.
- On a row whose version is null or a counter, a delete past the budget runs
  every batch after the base row's delete. A failure between two of them
  leaves the item deleted with its remaining index rows in place and no
  REMOVE record, as a failure of the one batch did before. Such a row takes a
  version on its next write.
- A marker is handed over once the write's batches have run. A process that
  stops in the middle leaves it for an hour, during which the worker reconciles
  the key on every pass. A batch that timed out and lands after the hand-over's
  reconcile can leave the TTL queue row of the image it wrote missing.
- A claimed write past the budget costs one more round trip per batch, three
  more for the repair marker, and holds its claim for the duration; under many
  writers of one key, more of them answer TransactionConflictException.
- Below a `batch_size_fail_threshold` of 24,000 bytes Cassandra can refuse a
  batch within the budget. Raising the threshold does not change the paths
  above; it lets the paths left out commit larger items.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.
