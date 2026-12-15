# ADR-0033: Cassandra Splits a Large Item's Write Into Batches It Accepts

- Status: Accepted
- Date: 2026-12-09
- Deciders: ExtendDB Cassandra plugin contributors
- Amends: ADR-0010, ADR-0018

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
record each carry the item, so a write that needs two of them on different
partition keys is refused from an item of about 25 KB. The service accepts
items up to 409,600 bytes on any mix of indexes, stream and TTL (an LSI entry
counts toward that limit, so an item on a table whose LSI projects every
attribute is at most 204,800 bytes).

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
  index rows, queue rows, TTL outbox and queue rows and the stream record. The
  write then hands the marker to the ordinary outbox, whether its batches
  landed or one failed. Every batch carries the mutation timestamp pinned
  after the claim, and none of them writes the claim columns: the request
  releases the claim through Paxos once its last batch answered, on success
  and on failure. A request dropped between that answer and the release
  releases it through a detached release; one dropped with a batch in flight
  keeps the claim until it expires (120 seconds), because a release that
  reached Cassandra before that batch would let the next writer start from
  the image the batch replaces. Within the budget the one batch takes the
  same release.
- **DeleteItem, unclaimed** (TTL off). A lightweight transaction that holds
  the row: it sets `prepared_txn_id` to the delete's own owner (a version 8
  UUID, which no transaction and no TTL claim uses), with the TTL of a request
  claim, if the row is still at the version read and has no owner. Then one
  logged batch with the index tombstones, stamped with the version read, the
  GSI queue rows applied at that stamp, and the delete of the item's image and
  version; the stream record; the row's delete, which ends the hold. A row
  whose version is null or a counter takes the same order, with the clock as
  its tombstones' stamp (`version::delete_stamp`). Within the budget the one
  batch after the fence carries the same stamps.
- **DeleteItem, claimed** (TTL on). The TTL claim is the hold. One logged batch
  with the index tombstones, the GSI queue rows, the TTL queue delete and the
  delete of the item's image and version; the stream record; the row's delete,
  which deletes the claim.
- In both delete orders the first batch also deletes the row one microsecond
  below the hold's write time. That removes every cell and the row marker
  written before the hold, a transaction's commit marks among them, and
  keeps the owner.
- In both delete orders the delete reads, at `SERIAL` right after taking its
  hold, the hold's write time (the timestamp of the lightweight transaction
  that set `prepared_txn_id`) and the write times of the item's image and
  version. The first batch and the record carry the latest of the three; the
  row's delete carries the hold's write time. The index tombstones of a
  delete without TTL and the first batch's row delete below the hold keep
  their own stamps.
- In both delete orders the first batch is built from the item's keys alone
  (the table's key, each index's key and the TTL attribute): a tombstone and a
  TTL queue delete need nothing else, and a GSI queue row of a delete carries
  no new image, so the worker reads only those keys of the old one. That batch
  is sent as one batch whatever its size.
- On every path that writes a stream record, the record's sequence number
  stays held (ADR-0018, #660) until the batch that stores the record returns,
  whether that batch stored it or failed.
- When a write or delete runs more than one batch, or holds a stream record's
  number, its batches run in a task of their own, which the request awaits.
  A request dropped part way, as when its client disconnects, leaves its
  remaining batches running and the number held until the record's batch
  returns. The steps a put or update takes after its batches (its claim's
  release, a repair marker's hand over) do not run once it is dropped; a
  claimed delete runs its batches and the end of its claim in one such task. The TTL sweep keeps its REMOVE
  record's number as ADR-0018 describes.
- **The TTL sweep's effects** (index tombstones, queue rows, the REMOVE record,
  replayed at the recorded delete timestamp), and its restore of a surviving
  item's index rows. The base row is deleted after them, as before.
- **The GSI queue worker's apply of one entry**: the old row's delete and the
  new row's insert at the entry's stamp.
- **Restore** (store-backed and in-catalog). The base row, then the index rows,
  at the restore's stamp.

BatchWriteItem, PartiQL statements and ImportTable reach these paths through
PutItem, UpdateItem and DeleteItem (PartiQL `UPDATE` through UpdateItem).
Left out: TransactWriteItems and PartiQL ExecuteTransaction, which send each
member's index rows in one batch and its record in the same batch, or in a
second batch when the two together pass the budget (issue #1764), and the GSI
backfill of UpdateTable, which sends a page of index rows in one batch (issue
#1765).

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
  meets the claim. The release is a Paxos write after the last batch, not a
  null in a batch: Cassandra stamps a Paxos write at millisecond precision, so
  a null a batch wrote at the microsecond application clock could sit above
  the next writer's claim and hide it, and two writers would then hold the row.
- A write runs its base row before its effects, so a failure never leaves an
  index row, stream record or queue row for an image that was not stored.
- A delete writes nothing until it holds the row, and then removes the item's
  image with its index rows, queue rows and TTL queue row in one logged batch.
  A failure leaves the item stored with every index row and its TTL queue row,
  or deleted with all of them gone. A delete that ran its tombstones before
  deleting the base row, with the base row's lightweight transaction after
  them, wrote them before it knew it would win: a write or a transaction's
  PREPARE that took the row in between left the item stored without the index
  rows those tombstones removed, which nothing rewrote. Measured with a test
  hook that pauses the delete between its read and its next step: a PREPARE
  that the transaction then rolls back, and an update whose index rows are
  stamped below the tombstones (its clock behind the item's version, or TTL
  enabled in the window so the update stamps its clock), each left a
  100,000-byte item with no GSI and no LSI row. With the hold, the delete
  that loses the row has written nothing and the item keeps both rows. The
  delete's tombstones carry the version read: every index row of that image
  carries at most that version and a tombstone wins a tie, so they remove
  the image's rows; a writer that takes the row in the meantime stores a
  later version, so its rows do not tie with them. One above the version read
  tied with such a writer when the hold expired during a stall before the
  first batch: with the stored version an hour ahead of the clock, an
  UpdateItem in the stall stores the version read plus one, and the delete
  then left the updated item without its LSI row. For a create that follows
  the delete the version read is as good as one above (ADR-0027): a create
  stamped above the version read keeps its rows either way.
- The held delete stamps its steps from the write time of its hold. On a table
  without TTL every earlier write of the row went through Paxos, so that
  timestamp is above the item's cells, and every later write takes a ballot
  above it, so on such a table the delete's steps never shadow a later
  write's item. The index tombstones carry the version read, so a later
  write from a host whose clock trails the nodes' and stamps at or below it
  can lose its index rows to them. Each clock tried before failed one way or
  the other:
  - A timestamp read from the ExtendDB host's clock after the hold can sit
    below the item's cells. Measured with a test hook that reads the host
    clock 50 ms behind, for a delete sent right after the item's write:
    GetItem returned the 100,000-byte item after a delete that answered 200,
    on a table without TTL and on one with TTL.
  - The coordinator's clock for the first batch, with the row's delete
    conditioned on the hold, can sit above a later write's ballot. With the
    first batch stamped 50 ms ahead, a PutItem sent right after the delete
    answered 200 and GetItem then found no item. A hold that expires during a
    stall of more than its 120 seconds before the first batch had the same
    effect: an UpdateItem that answered 200 in the stall left no item once
    the delete resumed. And the conditioned row's delete does not apply after
    such a stall, so a row that a transaction's insert created kept its row
    marker, and a later TransactWriteItems Put of the key was canceled with a
    `ValidationError`.
  With the hold's write time, the three cases keep the later write's item, and
  the row's delete at that time removes the row marker whether or not the hold
  still stands, without shadowing a later write.
- On a table with TTL the hold's write time alone was not enough. A claimed
  write stores the item's cells at the mutation timestamp it pins from its
  host clock, and that can be later than the claim's ballot. With the put's
  host 50 ms or 5 s ahead of the nodes', a DeleteItem of the 100,000-byte item
  sent right after answered 200 and returned the item, and GetItem then
  returned it with both index rows, whether the delete ran on that host or on
  one that agrees with the nodes. The first batch and the record therefore
  carry the latest of the hold's write time and the write times of the
  item's image and version, which deletes the image and the index rows that
  claimed write stored. The row's delete keeps the hold's write time: a
  tombstone above it could hide the next writer's claim, whose ballot comes
  from the nodes' clock, and the first batch has already deleted the image.
- On a table without TTL, when the hold expires during a stall of more than
  120 seconds before a step, a later writer takes the row through Paxos with
  a ballot later than the hold's write time. Before the first batch it finds
  the item and writes over it, and the delete's batches, stamped at the
  hold's time, leave that write's cells; the stream then has the delete's
  REMOVE record as well as the writer's record. Before the record or the
  row's delete it finds no item and writes a new one, which the remaining
  steps leave. The first batch has already removed a transaction's row
  marker and commit marks, and without a later writer the row's delete
  removes the owner. If another owner
  took the row before the delete read its hold's write time, the read finds
  that owner and the delete writes nothing.
- On a table with TTL a claimed write stores the item and its index rows at
  the mutation timestamp it pins from its host clock, not through Paxos, so
  the delete's stamps order it against other writes only as far as the
  hosts' clocks agree. A claimed write that follows a large delete is
  shadowed when its pinned clock is at or below the later of the claim's
  write time and the write time of the deleted item's cells, the time the
  first batch carries. When the cells are older than the claim that is the
  claim's write time, a ballot from the nodes' clock, so a PutItem from a
  host 50 ms behind the nodes answered 200 and left no item, past the budget
  and within it. With the item put from a host 5 s ahead and the delete
  and the next PutItem from hosts that agree with the nodes, the PutItem
  answered 200 and left no item, with its index rows written. The same
  PutItem with no delete in between also left the first item with the
  PutItem's index rows, so the delete adds no loss there. Within the budget
  the one batch carries the deleting host's pinned clock, and a following
  claimed write from a host 50 ms behind that clock is shadowed in the same
  way. A claimed write that came before the delete, from a host whose clock
  ran ahead, is removed by a large delete and left by a delete within the
  budget from a host whose clock agrees with the nodes'.
- A delete's hold is a request claim in all but its owner's UUID version. A
  writer or another delete that meets it retries as it does on a TTL table and
  answers TransactionConflictException if every attempt meets it; a
  transaction's PREPARE (`IF prepared_txn_id = null`) does not apply to a held
  row and cancels with a `TransactionConflict` reason; a TransactGetItems that
  includes a held row is canceled with a `TransactionConflict` reason; GetItem,
  Query and Scan read a held row as the item until the first batch, then as
  absent. Transaction recovery acts only on rows whose owner is a transaction
  in its ledger, so it leaves a hold alone.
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
- A delete past the budget that fails before its first batch leaves the item
  stored with its index rows, and the client's retry deletes it. One that
  fails after it and before its REMOVE record leaves the item deleted with no
  REMOVE record; nothing writes that record later. One that fails at the
  row's delete, or whose process stops before it, leaves the item deleted
  with its record, and the hold until it is released or expires. The first
  batch removed the rest of the row, so after the hold the key takes a write,
  or a TransactWriteItems Put, as an absent item's. A failure of the read of
  the hold's write time leaves the item stored. On a failure after the hold the delete releases it. A hold
  whose answer was lost, a release that fails twice, or a process that stops
  while holding the row leaves the hold until its TTL (120 seconds), and until
  then a write to the key answers TransactionConflictException after its
  retries; the delete runs no further step in those cases.
- A first batch that timed out can land after the delete released its hold.
  It then deletes the image and index rows of the item it read. A write that
  landed on the key in between keeps its cells and index rows when they carry
  later timestamps than the batch: on a table without TTL its ballot is later
  than the hold's write time and its version later than the version read,
  and on a table with TTL its pinned clock must be later than the later of
  the claim's write time and the write time of the deleted item's cells.
- Cassandra refuses the first batch, which leaves the item as it was and
  answers 500, only when the keys of the item's indexes and the GSI queue
  rows' index definitions pass `batch_size_fail_threshold` (many indexes with
  large keys).
- A delete on a table without TTL past the budget takes the hold where the one
  batch took the fence, reads the hold's write time at `SERIAL`, then runs
  three batches (two without a stream) where the one batch ran one
  (on one Cassandra 4.1 node, 50 deletes of a 100,000-byte item with a GSI, an
  LSI and a stream took a median of 9.68 ms and 9.49 ms in two runs, against
  9.87 ms and 9.52 ms with the batches at the coordinator's clock and the
  row's delete conditioned on the hold, and 8.84 ms and 8.28 ms with the
  tombstones run before the fence). On a table with TTL it reads the claim's
  write time at `SERIAL` and runs three batches (two without a stream) where
  the one batch ran one (13.17 ms and 12.72 ms, against 12.88 ms and 12.35 ms
  with the batches at the pinned host clock and the row's delete conditioned
  on the claim, and 11.91 ms and 11.75 ms with the claimed delete's earlier
  order: tombstones, image delete, record, row delete, at the pinned clock).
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
