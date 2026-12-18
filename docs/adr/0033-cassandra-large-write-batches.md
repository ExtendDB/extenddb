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
  deletes of the base row's cells; the stream record; then, once the
  coordinator's clock has passed the cells' deletes, the claim's release
  through Paxos. The cell deletes are those of a claimed delete within the
  budget (#1701): the delete reads, at `LOCAL_QUORUM` while it holds the
  claim, the write times of the item's image and version, of
  `created_to_prepare` and, without a sort key, of
  `partition_max_delete_timestamp`, and deletes the image and version no
  lower than the time it pinned from its host clock after the claim, the
  other two at their own write times (the row at the time of
  `created_to_prepare`, which removes a transaction's row marker). The two
  batches carry the time the image is deleted at. Within the budget the one
  batch carries the pinned time, with the same cell deletes and the same
  release.
- On a table without TTL the first batch also deletes the row one
  microsecond below the hold's write time. That removes every cell and the
  row marker written before the hold, a transaction's commit marks among
  them, and keeps the owner.
- On a table without TTL the delete reads, at `LOCAL_SERIAL` right after
  taking its hold, the hold's write time (the timestamp of the lightweight
  transaction that set `prepared_txn_id`) and the write times of the item's
  image and version. The first batch and the record carry the latest of the
  three; the row's delete carries the hold's write time. The index
  tombstones and the first batch's row delete below the hold keep their own
  stamps.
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
  claimed delete runs its batches and the end of its claim in one such task,
  and a delete without TTL runs its batches and the end of its hold in one.
  A delete without TTL dropped after its hold answered and before that task
  starts releases the hold in a task of its own. The TTL sweep keeps its
  REMOVE record's number as ADR-0018 describes.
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
- On a table with TTL a claimed write stores the item's cells at the
  mutation timestamp it pins from its host clock, not through Paxos, so a
  claimed delete takes the rule a claimed delete within the budget takes,
  and one DeleteItem leaves the same row at every item size. Stamping the
  delete's steps from the claim's write time, a ballot from the nodes' clock,
  with the row deleted at that time and one microsecond below it, lost the
  next write from a host whose clock trails or leads the nodes'. Measured
  with the test hook that leads a claimed write's pinned time, one host for
  the PutItem, the DeleteItem and the next request, 20 rounds each on a TTL
  table with a stream: at 20 ms and 50 ms behind, the next PutItem answered
  200 and GetItem found no item in 20 of 20 rounds for a 100,000-byte item,
  with and without a sort key, and in 0 of 20 for a 1,000-byte item; at
  50 ms ahead, a TransactWriteItems Put answered 200 and GetItem found no item
  in 20 of 20 for the large item and 0 of 20 for the small one. With the
  delete alone 50 ms ahead, a TransactWriteItems Put sent right after from a
  host that agrees with the nodes was canceled with `ValidationError` in 20
  of 20 for the large item. The release that waits for the coordinator's
  clock to pass the cells' deletes, at most 1 s, orders the next Paxos write
  above them. With the delete's cells no lower than its pinned time, the
  same host's next write pins a later time and lands above them, at every
  size.
- A claimed delete past the budget stamps its index tombstones, queue rows
  and record at the time the image is deleted at, which is above the pinned
  time when the item's cells were written later than it, by a claimed write
  from a host ahead. That removes the index rows that write stored. Within
  the budget the one batch carries the pinned time, and such a write's index
  rows stay (issue #1964).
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
  the mutation timestamp it pins from its host clock, not through Paxos, so a
  claimed delete's stamps order it against other writes only as far as the
  hosts' clocks agree. A claimed write that follows a claimed delete is
  shadowed when its pinned time is at or below the time the delete deleted
  the item's cells at: the later of the delete's pinned time and the cells'
  write times. A delete from a host 5 s ahead of the nodes hides a PutItem
  sent within the next 5 s from a host that agrees with the nodes, which
  answers 200 and leaves no item, at 1,000 bytes as at 100,000 (10 of 10
  rounds at 1,000 bytes). The wait before the release is capped at 1 s, so
  it does not cover that lead.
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
  REMOVE record; nothing writes that record later. One without TTL that fails
  at the row's delete, or whose process stops before it, leaves the item
  deleted with its record, and the hold until it is released or expires; a
  claimed delete releases its claim after a failure as after success. The
  first batch removed the rest of the row, so after the hold the key takes a
  write, or a TransactWriteItems Put, as an absent item's. A failure of the
  read of the hold's write time leaves the item stored. On a failure after the
  hold the delete releases it, and a request dropped after the hold releases
  it too. A hold whose answer was lost, a release that fails twice, or a
  process that stops while holding the row leaves the hold until its TTL (120
  seconds), and until then a write to the key answers
  TransactionConflictException after its retries; the delete runs no further
  step in those cases.
- A first batch that timed out can land after the delete released its hold.
  It then deletes the image and index rows of the item it read. A write that
  landed on the key in between keeps its cells and index rows when they carry
  later timestamps than the batch: on a table without TTL its ballot is later
  than the hold's write time and its version later than the version read,
  and on a table with TTL its pinned clock must be later than the time the
  delete deleted the item's cells at.
- Cassandra refuses the first batch, which leaves the item as it was and
  answers 500, only when the keys of the item's indexes and the GSI queue
  rows' index definitions pass `batch_size_fail_threshold` (many indexes with
  large keys).
- A delete on a table without TTL past the budget takes the hold where the one
  batch took the fence, reads the hold's write time at `LOCAL_SERIAL`, then runs
  three batches (two without a stream) where the one batch ran one
  (on one Cassandra 4.1 node, 50 deletes of a 100,000-byte item with a GSI, an
  LSI and a stream took a median of 9.68 ms and 9.49 ms in two runs, against
  9.87 ms and 9.52 ms with the batches at the coordinator's clock and the
  row's delete conditioned on the hold, and 8.84 ms and 8.28 ms with the
  tombstones run before the fence). On a table with TTL it reads the write
  times of the row's cells at `LOCAL_QUORUM`, runs two batches (one without a
  stream) where the one batch ran one, and waits for the coordinator's clock
  before it releases the claim, as within the budget (a median of 12.32 ms
  and 12.49 ms in two runs of the same 50 deletes on a TTL table, against
  12.08 ms and 12.12 ms with its steps stamped from the claim's write time
  and the row deleted at that time).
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
