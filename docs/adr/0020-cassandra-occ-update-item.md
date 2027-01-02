# ADR-0020: Optimistic Concurrency Control for UpdateItem and PutItem

- Status: Accepted, amended by ADR-0027 (the version value and the transaction COMMIT statement)
- Date: 2026-08-31
- Deciders: ExtendDB Cassandra plugin contributors

## Context

`update_item_impl` and the conditional path of `put_item_impl` use a read-check-write pattern: read `item_data`, mutate in Rust, write back. This is not atomic. Under concurrent writes to the same item, the last writer wins and intermediate updates are silently lost. This affects all `UpdateItem` calls, not just conditional ones. The root cause is the non-atomic read-modify-write cycle itself.

## Options Considered

1. **Version-based OCC via LWT**: Add a `version bigint` column to each data table. Every successful write increments it. The read-modify-write cycle is made atomic by conditioning the write on `version = <read_version> AND prepared_txn_id = NULL`. A `[applied] = false` response means another writer won the race; retry from the read.

2. **Serialized writes via a per-item lock service**: Acquire an external distributed lock per item key before each write. Rejected: adds infrastructure dependency and defeats Cassandra's distributed architecture.

3. **Accept last-writer-wins**: Document the behavior and leave it to callers to use conditional expressions. Rejected: DynamoDB's `UpdateItem` is defined to be atomic; silent data loss is not acceptable.

## Decision

Version-based OCC via LWT (option 1).

## Rationale

- Closes the race atomically at the storage layer with no external dependency.
- The LWT condition must include both `version = ?` and `prepared_txn_id = NULL`. Checking `version` alone is insufficient: a transaction could PREPARE the row (setting `prepared_txn_id`) without changing `version`, and a concurrent non-transactional writer's `IF version = ?` would then succeed and overwrite a prepared item, corrupting the in-flight transaction.
- Existing rows with `version = NULL` fence on `IF version = NULL AND prepared_txn_id = NULL`.
- Transaction COMMIT must change `version` so that a non-transactional writer that read a pre-transaction version cannot overwrite committed transaction data. The `IF prepared_txn_id = ?` guard on COMMIT makes the write safe. ADR-0027 replaced the original `version = version + 1` with a value the commit binds: on a row PREPARE created, the arithmetic on a null `version` left it null, and the ordinary write paths, which read a null as `0`, could not fence the row.
- Transaction PREPARE and ROLLBACK do not touch `version`; PREPARE sets `prepared_txn_id` (which blocks non-transactional writers via their LWT condition), and ROLLBACK leaves `version` at the pre-PREPARE value since the item was not modified.

## Retry policy

`update_item_impl` has its own loop:

- **Max retries:** 40, so 41 attempts (20 until #1541, which holds a TTL table's claim through its Paxos release and needed the larger budget to keep the conflict rate of a hot item where it was)
- **Base delay:** 4 ms
- **Backoff:** full jitter, `sleep = random(0, window)` with the window of `ttl_claim_window_ms` (`delete_item.rs`): 4 ms doubling to 256 ms. The 40 sleeps add up to at most 8,956 ms. UpdateItem sleeps through `ttl_claim_backoff`, the function PutItem and DeleteItem use, at all three retry sites of the loop (`occ_backoff`), so the windows cannot drift apart.
- **Retry on:** `[applied] = false` (clean lost race) only
- **Lost answer:** when the answer of the version check is lost (an I/O error, a connection the driver closes after a missed heartbeat, a driver timeout, or a write timeout or write failure), an update of a row with a stored version sends the same statement again, up to 5 times, with at most 1.55 s of sleep in all. A resend that applies is the write's commit. A refused resend is the write's commit when a serial read finds the version and image the write stored, and the write's clock reading, unique within the process unless the clock stepped back by more than a second, alone decided that version. A refused resend that finds the fenced version still stored met a transaction or a TTL claim that holds the row, and is sent again. A create, or a row with no version, is not sent again, because a delete makes its fence match again; the serial read alone decides it. Any other outcome answers an internal error, and the loop does not run the update again. Such a write can still be stored, so a client that sends the call again can apply it twice. The sleeps do not count the time each send and read waits for the node.
- **Do not retry on:** other Cassandra errors of the first send (unavailable, invalid), which propagate immediately. A resend that meets any error stays on the budget. A failed serial read after a lost answer is retried on the same budget and then answers an internal error, since the write may have committed.

`put_item` and `delete_item` share the loop in `delete_item.rs` (`TTL_CLAIM_MAX_RETRIES`, `ttl_claim_backoff`), which also covers a lost TTL claim:

- **Max retries:** 20, so 21 attempts (8 until #1541, for the reason UpdateItem's ceiling rose: a put on a TTL table holds its claim through its Paxos release. The upgrade note of #878 and #1541 in the [upgrade manual](../manuals/07-upgrade-manual.md) gives the conflict rates measured with 9 and 21 attempts and describes those runs)
- **Base delay:** 4 ms
- **Backoff:** full jitter, `sleep = random(0, base * 2^min(attempt, 6))`, so the window grows to 256 ms. The 20 sleeps add up to at most 3,836 ms.
- **Retry on:** a lost OCC race or claim, reported as `TransactionConflict`; after the last attempt the conflict is returned as `TransactionConflictException`

## Consequences

- A `version bigint` column is added to all data tables via migration.
- `update_item_impl` and the conditional `put_item_impl` path use an OCC retry loop.
- `commit_put_or_update` in the transaction system sets `version` in the COMMIT UPDATE (to the value ADR-0027 defines).
- Under high contention (many concurrent writers to the same item), tail latency increases due to retries. The retry ceilings (40 for `UpdateItem`, 20 for `PutItem` and `DeleteItem`) and the bounded backoff window (256 ms for both loops) prevent unbounded latency growth.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
