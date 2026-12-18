# ADR-0010: Durable sharded expiration queue for Cassandra TTL

**Status:** Accepted
**Date:** 2026-09-01

## Context

DynamoDB TTL is more than storage expiry. Removing an expired item must also remove its secondary-index rows and emit a Streams `REMOVE` record whose identity is the DynamoDB service. Cassandra native TTL deletes a base row internally, bypassing both effects, and an item stored as JSON cannot be efficiently searched by an arbitrary configured TTL attribute.

Cassandra also cannot atomically combine a Paxos condition on the base item with queue, index, and stream mutations in other partitions: a batch may carry conditions for at most one partition. The PostgreSQL backend is therefore a semantic reference, not an implementation whose ACID internals can be reproduced exactly.

## How it works

A customer calls `UpdateTimeToLive` naming an attribute. We record the attribute on the table along with a fresh generation UUID, mark the table not-ready, and then scan it. Every item carrying a valid timestamp in that attribute gets a row in an expiration queue, and only once the scan finishes do we mark the generation ready. Until then no sweep will touch the table, so a half-built queue never deletes anything. The generation is what makes disable and re-enable safe: turning TTL off retires the old generation, turning it back on allocates a new one, and work from the old generation can never be mistaken for work in the new one.

The queue lives in the customer's own keyspace and is two tables. `ttl_expirations` holds one row per item that has a timestamp, partitioned by table, generation, the day the item expires, and one of 64 shards derived from the item's key, then ordered by expiration time. `ttl_expiration_buckets` records which of those partitions exist, so a sweep can find the ones that are due without hunting for them. Partitioning this way is what lets a sweep read the queue with complete partition keys and an ordered range, rather than filtering.

While TTL is on, writes keep the queue in step with the items. A Put or Update that changes an item's timestamp deletes the queue row for the old timestamp and inserts one for the new, and it does that in the same logged batch as the item write itself, so the two land together. A Delete removes the queue row the same way. Because a batch is not a transaction, and because the sweeper's own conditional writes to the queue can supersede or erase the batch's queue mutation, a write whose item carries a timestamp also puts a small key-only row into a durable outbox in that same batch. A background pass reads the outbox, quorum-reads the item and table metadata, restores the bucket registration, and makes sure the queue row matches before removing the outbox record. Before the sweeper conditionally destroys any active-generation queue row, it writes a separate non-dischargeable inflight repair marker at quorum. After a definitive true or false LWT response it writes a normal outbox record at quorum and only then removes the marker. An ambiguous error or crash therefore leaves the marker behind; a dedicated repair worker reconciles every marker while its recorded table generation remains active, so even a destroy that lands arbitrarily late is repaired by a later pass. Quorum metadata proving the table or generation retired makes the marker terminal and safe to remove. Transactional writes reconcile after commit rather than inside the batch, using the image captured before the transaction ran.

Writes on a TTL-enabled table also take a short-lived claim on the item's own row, by setting a `prepared_txn_id` with a conditional update. That claim is what stops a write and an expiration from stepping on each other. If a writer finds the claim already held it waits briefly and re-reads rather than failing, so two writers to the same key still behave as last-writer-wins. A put or update releases the claim with a conditional update after its batch, one more Paxos round on the request. Its batch must not touch the claim columns: Cassandra stamps a Paxos write at millisecond precision, so a null the batch wrote at the microsecond application clock can sit above the next writer's claim and hide it, and two writers then hold the row and one increment is lost (#1541). The batch of a put or update carries the Paxos ballot of the request's own claim, read back as the claim cell's write time right after the claim applies, and not a reading of the application clock. The ballots of one partition increase in the order its lightweight transactions ran, so the batch lands above every Paxos write the row held before the claim, and above the claimed batches and deletes before it, which carry earlier ballots, and below every claim, release and TransactWriteItems PREPARE or COMMIT after it, whatever either clock reads. A cell that an earlier version of ExtendDB wrote at the application clock can still sit above it. A batch stamped with the application clock landed below a transaction sent right after it when that clock led the coordinator's, and above a transaction committed before it when the clock trailed: the later write answered 200 and a read returned the earlier one (#1832, #1633). The item's `version`, and the index rows the batch writes, keep the application clock reading (ADR-0027). A delete releases its claim in the same way, and its batch does not touch the claim columns: when the application clock leads the coordinator's, a tombstone at the pinned timestamp would cover a claim placed after it (#1585). The batch deletes `item_data` and `version` at the latest of their two write times and the delete's own claim's ballot, and not at a reading of the application clock: with that reading, a lead of more than one second put the tombstones above the ballot of the next put's or update's claim, and the write after the delete answered 200 and was lost. The delete reads the write times and the claim's write time while it holds its claim. A put or update that stalled past its claim writes at its claim's ballot, which is below the delete's own claim, so its write stays below the tombstones. The rest of the batch, the queue entries and the stream record, carries the same time, so the queue tombstone lands above the entry a claimed put wrote at its claim's ballot. The index tombstones carry the application clock reading the delete pins after its claim, as before this change (ADR-0027). A row that a transaction created has a row marker, so the batch also deletes the row at the write time of `created_to_prepare`. Only transactions write that column, so that time is older than the delete's claim. Only a cell that an earlier version wrote at the application clock can have a write time above the claim's ballot. For such a cell the delete holds its claim for the difference plus one millisecond, counted from the moment it pinned its timestamp and capped at one second, so that a transaction committed after the release lands above the tombstones. Every other delete releases its claim without a wait. The batch, the wait and the release run in a task that the request awaits. A request that is dropped after its claim answered and before that task starts releases the claim in a task of its own. So a client that gives up does not leave the claim in place, unless it gives up while the claim's own Paxos round is in flight (#1632). A put or update that is dropped during its release also releases its claim in a task of its own. Each such task holds one of the engine's 1,024 release permits and waits at most 10 s for the release. With no permit free, the request starts no task, and the claim stays until its 120 s TTL lapses. A release that gets no answer in the 10 s can leave the claim in place the same way.

A worker on every host wakes once a minute and, per table, tries to take a lease. One host wins, and it asks the bucket table which partitions are due, then reads up to a hundred rows whose expiration time has passed. For each one it re-reads the item. If the item is gone, or its timestamp has moved into the future, or the attribute has been removed, there is nothing to expire: the queue row is retired and, where relevant, replaced with one matching the current item. That is the check that stops a renewed item from being deleted by work queued before it was renewed.

If the item really is expired, the worker moves the queue row through the remaining states, and the states exist so that a crash at any point can be resumed rather than guessed at. It first claims the row, writing into it the exact image of the item it intends to delete, a fixed delete timestamp, and, if the table has a stream, the event ID and sequence number it will use, decided now rather than at write time. It then takes the claim on the item's row. Immediately before effects, it renews the exact generation-bound sweep lease, seals the exact base owner without TTL, and durably moves the queue row to `EFFECTS_APPLYING`. From that point recovery must go forward: it deletes secondary-index rows and writes the deterministic `REMOVE`, advances to `EFFECTS_APPLIED`, then deletes the item conditional on both the owner and recorded image. Finally it deletes the queue row.

The ordering matters in one direction in particular. Once `EFFECTS_APPLYING` is durable, effects may already be partially visible, so the exact base owner is non-expiring and work has to be replayed through completion; otherwise a live item can be left with a missing index or published `REMOVE`. Everything before that boundary can be safely walked away from, because nothing outside the queue has changed yet. Retiring a generation follows the same rule: it drops queue rows that were only pending, releases and abandons rows that were merely claimed, and pushes applying or applied rows through to completion.

## Options considered

### Cassandra native TTL

Operationally simple, but Cassandra would remove the base row without cleaning ExtendDB's secondary-index tables or writing the DynamoDB-compatible service `REMOVE` stream record. It does not meet the external contract.

### A backend-wide durable mutation protocol

Every Put, Update, Delete, transaction, index mutation, and stream mutation could be represented as one durable operation with a commit token and replay state. That is the most complete answer to Cassandra's cross-partition atomicity limits, and it would also improve non-TTL failure handling.

It is also a much larger storage-engine redesign. It changes every write path, adds permanent journal traffic and recovery machinery to tables that do not use TTL, and needs its own migration, capacity, compaction, and operational model. Shipping that redesign as part of TTL would make the first Cassandra TTL release harder to review and risk unrelated behavior that already works.

### A TTL-specific durable state machine

This keeps the durable protocol at the boundary that needs it: TTL queue reconciliation and expiration deletion. Once TTL is enabled, ordinary writes take the same exact row claim used by deletion and commit the base row, TTL queue/outbox, synchronous index changes, and stream record in one logged batch. The deletion worker persists its own retry phases and deterministic stream identity.

This does not solve every Cassandra write-path limitation. In particular, a write that started before TTL was enabled cannot be retroactively joined to the new TTL generation. Enabling TTL on a table that is already serving writes therefore requires those writes to be briefly quiesced until enable/backfill completes. New tables can enable TTL before accepting traffic and do not have this transition window.

We chose this option because it gives the supported TTL lifecycle a bounded, testable recovery protocol without pretending to solve the whole backend. It leaves the broader mutation journal as a separate design that can be evaluated on its own merits.

## Decision

Use a generation-fenced, durable TTL-specific state machine.

* Maintain `ttl_expiration_buckets` and `ttl_expirations` in every account keyspace. Queue partitions use table ID, TTL-enable generation, day bucket, and one of 64 deterministic key shards. Entries are ordered by expiration time and key.
* Accept only positive integral DynamoDB `N` values as epoch seconds. Missing, non-numeric, fractional, zero, and negative values are not queued.
* Allocate a fresh generation on every enable. Backfill the active generation synchronously and publish `ttl_index_ready` only after reconciliation. Disable, re-enable, cleanup, and sweeps are fenced by the exact attribute and generation.
* Before enabling TTL on a table that is already accepting writes, quiesce writes that began under the disabled generation until enable and synchronous backfill return, plus the write-path configuration cache lifetime (5 seconds); hosts other than the one issuing the change may serve the prior configuration for up to that long. Once enabled, all ordinary writes enter the exact-claim logged-batch path. Enabling TTL before opening a new table to traffic avoids this operational step.
* Record ordinary Put/Update reconciliation in a durable key-only `ttl_reconcile_pending` outbox in the same logged batch as the base mutation, whenever the written item carries a valid timestamp. The worker quorum-reads the committed item and authoritative table identity/configuration, restores the bucket registration at quorum before accepting an existing `PENDING` row, and prefers a plain quorum queue read over Paxos when the entry is already present. A conflict with claimed TTL work remains retryable; the outbox is removed at quorum only after reconciliation succeeds. Symmetrically, every conditional destroy of an active-generation queue row first writes a unique `ttl_repair_inflight` marker at `LOCAL_QUORUM`. After a definitive applied true/false response, the destroyer writes a successor normal outbox record at quorum and only then deletes the inflight marker at quorum. Ambiguous errors and crashes retain the non-dischargeable marker, which the dedicated repair worker repeatedly reconciles while its recorded table generation remains active; a late destroy is therefore repaired on a later pass without relying on wall-clock age or skew. Quorum proof that the table or generation retired makes the marker safe to remove.
* Reconcile transaction Put/Update/Delete results against the pre-commit image before deleting the recovery ledger, so a transactional write retires the entry the item had before it as well as registering the new one. COMMITTING recovery repeats reconciliation from the persisted ledger payload, which holds only the committed image (see *Known gaps*).
* Represent deletion work as `PENDING`, `CLAIMED`, `CLAIM_ABORTING`, `EFFECTS_APPLYING`, and `EFFECTS_APPLIED`. A claim persists the old item image, a stable delete timestamp, a work UUID, and an optional deterministic stream plan. A stale-item or lifecycle abort first wins `CLAIMED` → `CLAIM_ABORTING` on the queue row, then releases the base owner and retires work; a sweep must instead win `CLAIMED` → `EFFECTS_APPLYING` after sealing the exact owner. The mutually exclusive LWTs prevent either side from clearing the other's fence.
* Serialize TTL deletion with ordinary and transactional writes through the base row's `prepared_txn_id` LWT field at `LOCAL_QUORUM`/`LOCAL_SERIAL`. Ordinary request claims and worker claims before the must-complete boundary are time-bounded. Immediately before `EFFECTS_APPLYING`, the worker seals its exact owner without TTL so it cannot lose the fence while effects are suspended; durable queue recovery owns completing and releasing that owner. A request's logged batch is stamped with a timestamp pinned immediately after its claim, so a request that resumes after its claim expired loses to any owner that committed in the meantime rather than overwriting it.
* Treat contention for that claim as contention, not as a client error. A blocked writer retries against a freshly read image on a jittered backoff, and only reports `TransactionConflictException` once those retries are exhausted, per RFC-0003 §4.3. Ordinary concurrent writes to one key therefore remain last-writer-wins.
* Seal the exact base owner without TTL, transition the queue row to `EFFECTS_APPLYING`, then apply synchronous index deletion and the deterministic stream write. Recovery and retired-generation cleanup treat this as must-complete and reapply effects idempotently. Transition to `EFFECTS_APPLIED`, delete the base row with an LWT requiring the exact work UUID and item image, and finally conditionally complete the queue work.
* Read at `LOCAL_QUORUM` wherever an empty or absent result is treated as authoritative and acted on destructively: retiring queue work, dropping an outbox row, or retiring a bucket registration. The default read consistency is `ONE`, at which a lagging replica reads as absent; acting on that would leave an item with no expiration entry and therefore never expiring. Claim and delete LWTs re-verify the exact image and so tolerate a stale read, but decisions about *absence* have nothing to condition on.
* Persist stream event ID, sequence number, timestamp, region, and view type. Retrying side effects overwrites the same stream row rather than creating a second externally visible `REMOVE` event.
* If a stale queue snapshot differs from the current item, conditionally retire that exact work before reconciling the current image. If an old-timestamp delete leaves no item but the permanent work owner survives, recovery conditionally releases that exact UUID before retiring or completing the queue row.
* Use a generation-bound table sweep lease and renew it while processing. TTL lifecycle changes and index creation that could invalidate a live sweep take the same lease, retry briefly when a sweep holds it, and report `ResourceInUseException` only after that.
* Retire a generation by *draining* it, never by deleting its rows outright. Cleanup removes only `PENDING` rows; a `CLAIMED` row must win `CLAIM_ABORTING` before releasing its owner and retiring, while `EFFECTS_APPLYING` work replays effects and advances to `EFFECTS_APPLIED`, whose base delete is then completed. The `ttl_cleanup_generation` marker is cleared only when nothing is left, so a partial pass is retried.
* Retire a `(day bucket, shard)` registration once its partition is observed empty and its day is fully past, using a delete stamped with a timestamp taken before that observation so that any concurrent queue insert wins. Bound the number of registry partitions one sweep cycle visits.
* Reject TTL enable when a table has a GSI whose effective propagation delay is nonzero. The current asynchronous GSI queue has no version-conditional replay fence, so admitting that combination could let an old TTL delete overtake a recreated item's insert. Base tables, LSIs, and synchronous GSIs are supported.

## Recovery model

Each phase is idempotent and is entered only from durable state. `work_id` is the exact owner UUID; every transition is conditional on it.

| Crash point | Durable state | Recovery action |
| --- | --- | --- |
| Before the queue row is claimed | `PENDING` | Re-read the item. Expired and unchanged: claim it. Renewed, changed, or gone: retire this exact entry and re-register the current image. |
| After `CLAIMED`, before must-complete intent | `CLAIMED` + old image + stream plan | Re-read. Image matches: re-take the bounded claim. Image differs or item gone: release the exact claim and abandon the work; nothing externally visible happened. |
| After sealing the owner, before/during effects | `EFFECTS_APPLYING` + non-expiring exact base owner | Re-apply effects. Index deletes are idempotent and the stream write reuses the persisted event identity, then advance to `EFFECTS_APPLIED`. Lifecycle cleanup follows the same must-complete rule. |
| After `EFFECTS_APPLIED`, before the base delete | `EFFECTS_APPLIED` | Complete the base delete under the exact owner and image. This is the one phase that must go forward: index rows are already removed, so abandoning it would leave a live item with a missing index. Generation cleanup honours the same rule. |
| After the base delete, before completion | Base row gone, `EFFECTS_APPLIED` | Complete the queue row conditionally on the exact owner. |
| Ordinary request suspended past its claim | Claim expired; the resumed batch may still land | The batch is stamped before the suspension, so its cells lose to any newer owner's Paxos cells, except the item cells, which can beat the older image under a sealed owner. `EFFECTS_APPLYING` recovery is therefore fenced on the owner alone, and a changed image is handled by the post-effects path: index rows the replay tombstoned are rebuilt from the live image before the sealed owner is released. |
| TTL disabled mid-flight | `ttl_cleanup_generation` set | Drain the generation per the rule above, then remove its `PENDING` rows; retry until empty. |

## Consequences

### Positive

* Expiration lookup uses complete Cassandra partition keys and an ordered clustering range; it does not require `ALLOW FILTERING`.
* Renewed or recreated items cannot be deleted by stale TTL work.
* Worker crashes recover from durable queue state, including crashes after side effects but before the exact base delete.
* Stream retries retain one externally visible service-identified `REMOVE` record.
* Synchronous index rows are removed before final queue completion.
* Queue rebuilds, lifecycle changes, and cleanup are isolated by TTL-enable generation, and no lifecycle change can strand claimed work.
* No pre-effects claim is unbounded. After the must-complete boundary, a non-expiring exact owner is paired with durable queue state whose recovery and lifecycle paths complete the delete and release it.

### Negative

* This is practical DynamoDB TTL behavior, not strict PostgreSQL-style ACID equivalence. Index and stream effects become durable immediately before the final exact base delete, so a brief internal visibility gap is possible while writers remain claim-blocked.
* TTL-enabled writes cost more than non-TTL writes: one extra catalog read, one request-path claim LWT, a logged batch instead of a single statement, and a release LWT on the request path. A put or update also reads its claim's write time, one `LOCAL_QUORUM` read. A delete also reads the row's write times and holds its claim until the coordinator's clock passes its tombstones. On one node with the clocks in step, the wait raised the median delete latency by about 2 ms in an engine-level test. With the application clock ahead, the delete waits about the lead, at most one second. Non-TTL tables keep the existing fast paths.
* TTL cannot currently be enabled on a table with asynchronously propagated GSIs. Supporting that combination requires versioned, conditionally applied GSI mutations or an equivalent causal replay protocol.
* Enable performs a synchronous table scan under the table's control lease, and the `UpdateTimeToLive` call awaits it. Very large tables will require a durable, checkpointed background backfill before this path is suitable at scale.
* Expiration throughput is bounded by design: one exclusive sweep lease per table, one bounded batch per scan interval. The resulting rate matches the other backends; the lease removes the duplicated work they do rather than reducing throughput.
* LWT claims and lifecycle leases add Cassandra coordination cost to TTL-enabled tables.
* A destroy whose result remains ambiguous leaves a `ttl_repair_inflight` marker intentionally. A dedicated worker rechecks active-generation markers and safely removes markers only after quorum metadata proves their table or generation retired; operators must monitor persistent marker count/age and investigate active-generation entries.
* Cassandra coordinators and ExtendDB hosts must have synchronized clocks, and data-plane requests must have deadlines well below the request claim lifetime.
* Claims fence on the row's `version` column, which every image write bumps (ordinary writes explicitly, transactional commits via server-side increment); rows whose version is null (they predate explicit versioning and have not been rewritten, including rows only ever written transactionally) fall back to `item_data` string equality. The exact base delete keeps owner AND version AND the full image as its condition: version alone is not a unique image identity (two writers can stamp different images with the same successor version under extreme clock divergence, and it restarts across delete/recreate incarnations), and the one statement that destroys data does not rest on a clock assumption. The canonical-encoding unit test therefore remains load-bearing.

### Operating envelope

This version is suitable for production when the deployment stays inside the supported envelope:

* enable TTL before opening a new table to writes, or briefly quiesce an existing table while enable/backfill completes;
* use no GSI with a nonzero propagation delay on a TTL-enabled table;
* serve writes for a given table from one Cassandra datacenter, because all claims and lifecycle LWTs use `LOCAL_QUORUM`/`LOCAL_SERIAL` and are therefore linearizable only within a datacenter;
* stay under roughly 1,000 expirations per table per minute. The sweep processes its batch concurrently across the queue's independent shard partitions (safe because every row transition is conditional on its exact work id), so Cassandra's batch is sized by throughput need (1,000 per 60-second cycle) rather than by the serial round-trip time that bounds the other backends at 100. The per-table lease means the work still happens exactly once; a table expiring faster than the batch rate accumulates backlog;
* size and monitor the expiration backlog, Cassandra LWT latency, and worker health;
* keep Cassandra coordinators and ExtendDB hosts time-synchronized, because request batches use explicit timestamps, with request deadlines well below the request claim lifetime; and
* accept DynamoDB-style eventual expiration plus the documented brief internal effects-before-delete window.

Within that envelope, item renewal, crash recovery, generation changes, synchronous index cleanup, transaction reconciliation, ordinary write contention, and deterministic stream removal are covered by durable state and real-Cassandra tests. This is not a claim of unrestricted DynamoDB parity for every Cassandra table configuration.

### Parity with the PostgreSQL backend

The bar for this feature is the production readiness of the PostgreSQL TTL implementation. Most of what looks like a Cassandra limitation is in fact the shared TTL design, and it is worth separating the two so that reviewers and operators know which items are Cassandra's to answer.

**Shared with PostgreSQL (same behaviour, same code path or same shared handler):**

| Behaviour | Evidence |
| --- | --- |
| ~100 expirations per table per minute, and no increase with fleet size | Both backends use `SCAN_INTERVAL = 60s` and `BATCH_SIZE = 100`. PostgreSQL runs without a lease but every host issues the same `ORDER BY ttl LIMIT 100` query, so hosts contend for the same rows and the loser's delete fails its TTL condition. |
| `UpdateTimeToLive` blocks instead of returning immediately | The shared handler awaits `create_ttl_index` on every backend. |
| `ENABLING`/`DISABLING` are reported while a change settles | The catalog already encoded the lifecycle (`ttl_index_ready`, `ttl_cleanup_generation`); `describe_ttl` surfaces it, the API call no longer waits out the backfill or the drain, and updates are rejected mid-transition. |
| No five-year cutoff on old timestamps | PostgreSQL matches on `BETWEEN 1 AND now`; Cassandra accepts any positive `i64`. |
| TTL deletion bypasses write-capacity accounting and throttling | Both workers call the storage layer directly, below the request capacity path. |
| No caching of TTL configuration | Neither backend caches it. Cassandra pays a per-write catalog read because it needs the configuration on the write path at all; PostgreSQL does not need it, because expiry is derived from the item by a database index. |

**Where Cassandra is stricter than PostgreSQL:**

| Behaviour | Detail |
| --- | --- |
| Fractional TTL values | Cassandra ignores `N: "1.5"`. PostgreSQL casts the stored text to `BIGINT` in both the expression index and the sweep query, so a fractional value can raise a runtime error rather than being ignored. |
| Backfill restart safety | A failed Cassandra backfill loses only its scan position; entries already registered survive because inserts are conditional. A failed PostgreSQL `CREATE INDEX CONCURRENTLY` can leave an invalid index of the same name, after which `IF NOT EXISTS` no-ops and `ttl_index_ready` is set anyway. |
| Duplicate sweep work | Cassandra's per-table lease means the work is done once. PostgreSQL hosts each read the same candidate rows every cycle. |

**Genuinely Cassandra-specific, and why:**

| Gap | Cause | Fixable here? |
| --- | --- | --- |
| Deletion is a crash-recoverable saga, not one atomic transaction, so a brief internal effects-before-delete window exists | Cassandra cannot combine a Paxos condition on the base row with mutations in other partitions. PostgreSQL does base delete, index cleanup, stream record, and async-index enqueue in one `BEGIN`/`COMMIT`. | No: this is the fundamental blocker. It is what the queue, the claims, and the state machine exist to compensate for. |
| TTL cannot be enabled alongside an asynchronously propagated GSI | The async GSI queue has no version-conditional replay fence, so an old TTL delete could overtake a recreated item's insert. PostgreSQL enqueues async GSI cleanup inside the delete transaction, so it has no such race. | No: needs versioned, conditionally applied GSI mutations. This is the one *functional* restriction relative to PostgreSQL. |
| Enabling TTL on a live table needs writes quiesced | Expiry is derived from a durable queue that must be backfilled, and a write that began before enable cannot join the new generation. PostgreSQL's `CREATE INDEX CONCURRENTLY` covers live writes with no transition window. | No: needs a durable background backfill that admits pre-enable writes. |
| Writes on a TTL-enabled table cost an extra catalog read, one request-path LWT, a logged batch, and a release LWT on the request path. A delete also reads the row's write times and can wait for the coordinator's clock | The claim protocol is on the write path. PostgreSQL writes touch nothing TTL-related. | Partly: the claim's marginal value is now small enough that removing it from the ordinary write path is a live proposal. |
| Writes for a table must be served from one datacenter | All claims and lifecycle LWTs use `LOCAL_QUORUM`/`LOCAL_SERIAL`. | No: global serial consistency would cost cross-region Paxos on every write. |
| Claims fence on the OCC `version` column (with `item_data` fallback for unversioned legacy rows) | Every write now bumps `version`, unifying the two concurrency mechanisms Joel flagged as parallel systems. | Done in this tranche. |
| Transaction recovery reconciles against the ledger-persisted pre-commit image | PREPARE captures each row's prior image; recovery retires the old queue entry as the live path does. | Done in this tranche. |

The summary: with this change, Cassandra TTL matches PostgreSQL on every shared behaviour, is stricter on two, and differs on a set of items that all trace back to the absence of cross-partition atomic conditional writes. The only *functional* capability PostgreSQL has and Cassandra does not is TTL alongside asynchronously propagated GSIs.

### Known gaps

Deliberately out of scope for this change, in rough priority order:

* **Expiration throughput does not scale horizontally.** The sweep lease is per table even though the queue is already sharded 64 ways by key and those shards are disjoint partitions. Leasing per `(table, shard)` would allow up to 64 concurrent workers per table with no change to the claim protocol, because every queue transition is already conditional on the exact work UUID. This is the highest-value follow-up, and it would take Cassandra past the PostgreSQL rate rather than merely matching it.
* **TTL alongside asynchronously propagated GSIs**, per the table above.
* **Version fence hardening.** The fence now uses the `version` column; remaining follow-up is retiring the `item_data` fallback once no unversioned rows can exist (requires a fleet-wide rewrite pass or an explicit migration), after which the canonical-JSON coupling disappears entirely.
* **Recovery-path test coverage.** The transitions this change introduced (draining a retired generation, retiring a drained bucket registration, an expired worker claim) are reasoned about but not yet covered by tests.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](../../LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
