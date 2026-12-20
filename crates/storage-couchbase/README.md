# extenddb-storage-couchbase

A Couchbase storage backend for [ExtendDB](https://github.com/ExtendDB/extenddb),
AWS's open-source DynamoDB-compatible adapter. With this backend installed, any
DynamoDB client — the AWS CLI, the language SDKs, `dynamodb-admin`, boto3 — talks
to Couchbase as if it were DynamoDB, unmodified.

**Status: complete and conformance-passing.** The backend implements ExtendDB's
entire storage surface and passes the upstream conformance suite in full:

- **912 / 912** top-level conformance tests (100%)
- **331 / 331** applicable parity tests (`tests/python/`)
- **1243 / 1328** combined pytest, plus the **30-test web-console suite** and the
  backend's own unit + transaction-rollback tests — all green. The pytest
  remainder is host-CLI / self-spawning-process tests, not capability gaps.

It is proven end-to-end against four independent clients with no code changes —
just an endpoint URL and credentials: the **AWS CLI** and **boto3** (the
`demo/`), and **PynamoDB** (a Python ORM) and the **Node.js SDK v3** (see
[`../examples`](../examples)).

High availability is now **demonstrated end-to-end** by
[`../scripts/ha-test.sh`](../scripts/ha-test.sh): against a 3-node Couchbase
cluster, an acknowledged `durability=majority` write survives a node crash and
failover (every ACKed write still readable; writes that can't be made durable in
the under-replicated window fail loud), and two stateless instances behind a load
balancer keep every acknowledged write when one is killed (the test kills a
process; it does not cover a table re-created, or an access key deleted, through
the other instance: those are bounded by the catalog-freshness window and the
`[auth.cache]` TTLs, see the Helm chart README, "Several API pods"). What still stands between
here and GA is the rest of the *operational* tail — a CI gate to lock the green
in, packaging (compose → Helm), and pinning the still-moving ExtendDB dependency
— not functionality. (The multi-node correctness items are handled: the
auth-cache staleness window is measured and bounded by the `[auth.cache]` TTL
knob, and the background sweeper is **leader-elected** across instances via a
Couchbase-document lease so N replicas don't each run it — `src/leader.rs`.
Readiness/liveness are wired — see "Health & readiness" below — and TLS is
bring-your-own-cert.) See [`../ROADMAP.md`](../ROADMAP.md) for the
prototype→GA plan and [`../CONFORMANCE.md`](../CONFORMANCE.md) for the running
scorecard and runbook.

## What's implemented

Everything on the DynamoDB data and control plane the suite exercises:

- **Tables & items** — full table lifecycle, `put`/`get`/`delete`/`query`/`scan`,
  conditional writes, atomic counters, GSIs and LSIs.
- **Transactions** — `TransactWriteItems` and serializable `TransactGetItems`
  with `ClientRequestToken` idempotency, **including on stream-enabled tables**
  (each op's before/after images are captured in the same transaction as the
  writes). (See the architecture note below — these run natively over the
  Couchbase query service, no sidecar.)
- **Streams** — change records committed *in the same transaction* as the data
  mutation, served through the real `dynamodbstreams` API; each record is
  timestamped and pruned past a 24-hour retention window.
- **TTL** — a background sweeper that routes each expiry through the normal
  delete path (so it surfaces as a `REMOVE` stream record from the `Service`
  identity) — deliberately *not* native document expiry, which would break the
  streams contract.
- **IAM / control plane** — accounts, users, access keys, named policies, groups,
  roles, permission boundaries, AssumeRole sessions, **ABAC** (principal and
  resource tags, including inline `CreateTable` tags), and **admin-user CRUD**.
- **Management & operations** — a real `DiagnosticsStore` (live table/index
  counts and a genuine cluster ping), console detail views (a user's
  groups/roles/tags), and readiness via `extenddb-couchbase verify` (liveness is
  the server's static `/health`; graceful drain is built in).
- **Observability** — the standard DynamoDB metrics (request counts, latency,
  capacity, transaction-conflict and conditional-check-failure counts), plus
  Couchbase-internal ones the backend adds — query-transaction round-trip
  latency and CAS-retry counts — at `/metrics`.
  The connection-pool metrics `PoolAcquireLatency`, `PoolActiveConnections` and
  `PoolIdleConnections` are **not applicable** to this backend and are not emitted:
  the couchbase-rs SDK owns connection pooling internally and does not expose
  per-acquire latency or live active/idle connection counts to the backend (unlike
  the Postgres backend, which reads them from the sqlx pool). (#178)
- **Backup / restore** — on-demand snapshots as documents (a backup survives its
  table's deletion; restore is byte-identical). PITR is snapshot-now only.
- **Security hardening** — access-key secrets AES-256-GCM-encrypted with the
  **encryption key supplied from outside Couchbase** (`EXTENDDB_ENCRYPTION_KEY`
  or `..._KEY_FILE` — a KMS / Vault / k8s Secret; never stored beside the secrets
  it protects), the admin password bcrypt-hashed, real windowed rate-limit
  counters, and configurable **write durability** (`EXTENDDB_DURABILITY`,
  default `majority`). Key rotation: `EXTENDDB_ENCRYPTION_KEY_PREVIOUS[_FILE]`
  plus `migrate` ([runbook](../docs/runbooks/encryption-key-rotation.md)).
  **This describes the default build, which is pinned to ExtendDB `7b828b0`.**
  The build for ExtendDB main (cargo feature `upstream-main`, off by default)
  follows main's model instead: `init` generates the credential-encryption key and
  stores it in the catalog (`settings.encryption_key`, in the same bucket as the
  secrets it protects), `EXTENDDB_ENCRYPTION_KEY` is no longer read, and
  `extenddb encryption-key switch --key-file <file>` moves the key out into a
  key ring protected by a key-encryption key you hold. `init` logs a warning
  when it generates the key, and `serve` starts on such a catalog with ExtendDB's
  warning that the catalog key decrypts every stored secret: it does **not**
  refuse it (a round 2 review measured a 90 s run with no refusal). The
  only refusal is `migrate`'s, when the stored secrets are under a key from the
  environment. A catalog that the `upstream-main` build has migrated (catalog
  version 13 and a migration ledger) is **refused** by the default build: `serve`
  and `migrate` stop with a message that names the `upstream-main` build and exit
  non-zero, and neither changes the catalog (CB-61). The default build does not
  downgrade a catalog, so take a bucket backup before the first `upstream-main`
  `migrate`; going back means restoring it.
  On a catalog with no stored secrets yet, `migrate` adopts a configured
  `EXTENDDB_ENCRYPTION_KEY` as the catalog key row (`settings.encryption_key`),
  so the key you chose protects later secrets; without one it keeps an earlier
  in-cluster key or generates a new key. It reads the row over KV (an outage is
  an error, never "no row") and writes it insert-if-absent, so it never
  overwrites an existing key: a concurrent winner's row is kept when it is the
  same key, and refused (naming fingerprints) when it differs. It logs the
  key's fingerprint, never the key.
  The feature is compiled and linted in CI by the `upstream-main` job
  (`scripts/check-upstream-main.sh`): a copy of the repository is built against
  ExtendDB `main` at the revision in `backend/upstream-main.rev`, with path
  dependencies and ExtendDB's own `Cargo.lock`. Run the script for the same check
  locally, and bump the revision file to follow main. The committed manifest cannot
  build the feature, because it pins the ExtendDB crates at the default build's
  revision.
- **Round 1 items and TTL (CB-14).** Once TTL is enabled on a table and its index is
  ready, the sweeper rewrites items the round 1 build stored with every attribute inside
  `_xdb.body` (items with an attribute nested 23 or more levels deep) so they expire.
  A rewritten item reads wrongly on the round 1 build, so after the conversion a
  rollback to round 1 needs a restore from backup. To hold the conversion (and keep
  those items from expiring) set `EXTENDDB_LIFT_LEGACY_ITEMS=off` (default on). Details
  and limits: `docs/runbooks/upgrades.md`.
- **Storage format and upgrade order (CB-52, CB-61).** The catalog records a
  storage format (`catalog.settings`, document `storage_format`) next to
  `catalog_version`. `migrate` and `init` write it as their last step; this build
  writes format 1 (an attribute nested 23 or more levels deep is stored beside the
  shallow ones, and sets, binaries and wide numbers use the v3.2 map form).
  `serve` and `migrate` refuse a catalog whose format, `catalog_version` or
  migration ledger is newer than the build knows; a catalog with no `storage_format`
  document (written before it existed, or not migrated yet) counts as format 0 and
  is served. Upgrade: stop every node, `migrate --yes`, start the new build (the
  chart's `Recreate` does the stop). Rollback: the check protects only builds that
  contain it; the round 1 build predates it and starts on any catalog. After a
  build with format 1 has served the catalog, roll back to the round 1 build only
  by restoring a backup taken before the upgrade (see
  `docs/runbooks/upgrades.md`, "Rollback"); an upgrade to a future build with a
  higher format makes this build refuse the catalog, so it cannot be rolled back
  either without a restore. During a rolling upgrade (not supported: the chart is
  `Recreate`) a node that has not written the document leaves it absent, and the
  new nodes keep starting.
- **Strict startup** — `serve`, `verify` and `init` refuse an unknown or
  misspelled value of any `EXTENDDB_*` knob (durability, scan consistency, table
  isolation, the boolean flags, `EXTENDDB_CONNECT_TIMEOUT_SECS`,
  `EXTENDDB_INDEX_NUM_REPLICAS`, the DescribeTable count knobs
  `EXTENDDB_DESCRIBE_COUNT_BUDGET_MS` / `_TTL_SECS` / `_QUERY_TIMEOUT_SECS`),
  naming it, and
  `[storage.couchbase]` refuses unknown keys and `bucket`/`username`/`password`
  values that contradict the connection string.
- **Authentication replica read (opt-in)** — `EXTENDDB_AUTH_REPLICA_READ=1`
  (default off). With one data node unresponsive and no auto-failover, KV reads
  of authentication documents (access keys, sessions, the account/role owner
  and policy documents, a user's group list, each group document and a
  principal's tags, and the in-cluster encryption key) whose active vBucket is on that node fail after the 12 s
  KV deadline, so those credentials get a 500 although replicas exist. With the
  variable on, such a read that ends in a deadline miss or a temporary-failure
  / server-timeout error is retried once from the first replica. Trade-off: a
  replica copy can be stale, so a key, session or policy that was just
  disabled, deleted or changed may still be honoured for a short time (until the
  active node answers again), and a group Deny added a moment ago may not yet
  apply, because the user's group list is also read this way. A replica read has no usable CAS, so the
  first-use secret re-encryption is skipped for that read. Writes and every
  non-authentication read are unaffected. The first credential served this way
  logs one WARN per process (8-character key prefix only).
- **TLS to Couchbase** — `couchbases://` trusts the built-in public roots, or the
  PEM CA bundle in `EXTENDDB_COUCHBASE_CA_FILE` (falling back to `SSL_CERT_FILE`)
  for a private or self-signed cluster CA; the SDK and the REST clients
  (transactions, the index-node count behind `EXTENDDB_INDEX_NUM_REPLICAS`) use
  the same trust. `EXTENDDB_QUERY_TLS_INSECURE=1` turns verification
  off for all of them (dev only). Connection-string options (`?network=external`, …)
  reach the SDK whether they follow the hosts or the bucket.
- **Scan consistency** — every data-plane `Scan`/`Query` runs at `request_plus`
  (strong, read-your-writes), as DynamoDB serves a ConsistentRead Query/Scan.
  The former `EXTENDDB_SCAN_CONSISTENCY=eventual` setting was removed because it
  let a ConsistentRead Query miss the client's own write; a server that still has
  it set logs one warning at start and ignores it. Point reads (`GetItem`) and
  all metadata reads are strong too.
- **Query transactions (tuning)** — `TransactWriteItems`, `TransactGetItems` and
  writes to stream-enabled tables run as query-service transactions with
  `txtimeout` = `EXTENDDB_TXN_TIMEOUT` (default `30s`; also `45`, `2m`,
  `1500ms`; a cluster-level `queryTxTimeout` above 0 caps it). Their
  transaction records live in `<bucket>.data.txn_atr`, created on first use
  if the deployment predates it.
  **Known limits after a crash (measured windows):**
  - A process that dies while its transaction is `committing`, **before its
    COMMIT applied**, is fenced in about 7.7 s (measured on one node, also with
    waiters in two other processes): a waiter rolls the transaction back once the
    owner's heartbeat is stale, and the waiters on the transaction's other keys
    find its tombstone.
  - A process that dies **after its COMMIT applied**, with its leases still
    `committing`, cannot be fenced: the ROLLBACK answers 17004 ("not present"), so
    its keys stay blocked until the lease's `commit_by`, about 50 s (measured
    49.5 to 50.1 s). Other writers get `TransactionConflictException` about every
    10 s meanwhile; a client that does not retry sees the error.
  - A process that dies while it holds a **plain item lease** (a single write on a
    stream-enabled table, or a write that took over a `committed` lease) is not
    fenced: other writers of that key wait 10 s and then get a 503 until the
    lease expires, `txtimeout` + 20 s (about 50 s at the default; measured 49.9
    and 50.1 s in round 2, 42 to 44 s earlier). The table's whole **stream** also
    stops for about 45 s (`txtimeout` + 15 s).
- **Several API instances (tuning)** — ExtendDB caches a table's key info per
  process for up to 60 s and invalidates it only on the instance that ran the
  DDL. Every write is therefore checked against a catalog read at most
  `EXTENDDB_CATALOG_FRESHNESS_MS` old (default `2000`; one KV get per table per
  window; `0` reads on every write): a write to a table deleted through another
  instance is ResourceNotFoundException, a write after a re-create goes to the
  new table, and a GSI added through another instance is maintained (see the
  Helm chart README).

- **Stream generations and the catalog window.** Turning a table's stream off
  and on again through `UpdateTable` creates a new stream (new label, ARN and
  shard `shardId-<generation>-<table id>`, as DynamoDB does); the old one is
  DISABLED, its shard closed, and it stays described, listed and readable for
  24 h after it ended. A write picks its stream's generation from the same
  catalog view as the check above, so a write on a server that still holds the
  old description lands in the new stream. The bound that remains is that
  window: a write that starts within `EXTENDDB_CATALOG_FRESHNESS_MS` (default
  2 s) of another server's disable-and-re-enable with the same view type can
  still take its sequence number from the retired shard (a disabled or
  re-typed stream is refused, but a same-type re-enable looks the same to the
  cached description). Such a record is not lost: the closed shard's ending
  sequence number is read from its counter, so a reader that has not finished
  that shard still sees it; a consumer that already finished it, and the new
  stream, do not. Closing the window would need the write's transaction to
  read the catalog row (or the generation) and compare it, one more round trip
  on every stream write; the sequence number comes from a bare KV increment
  that cannot check it. `EXTENDDB_CATALOG_FRESHNESS_MS=0` shrinks it to the gap between that read and the commit, at that cost.

- **Rolling upgrades and stream generations.** A new stream per enable is
  **opt-in** (`EXTENDDB_STREAM_GENERATIONS=on`); the default is off. With it on,
  turning a stream off and on again creates a new stream (new label, ARN and
  shard), so a consumer that checkpointed the old shard as closed (KCL, Lambda)
  reads the new one and misses nothing. A server built before stream generations
  writes every record to generation 1, so a new server must not create
  generation 2 while one runs. A new server therefore creates a new stream only
  when it has opted in and every live server's heartbeat (`catalog.leases`, key
  `node#<id>`, refreshed every 10 s) reports that it knows generations and has
  opted in; otherwise the re-enable resumes the old stream (same label, ARN and
  shard) and logs a warning. A table that never had a stream is unaffected.
  - **Upgrading from a build that predates generations.** Such a build writes
    no heartbeat, so the gate cannot see it. That is why the default is off:
    leave the variable unset during the roll (a node that has not opted in
    closes the gate on all nodes). Turn it on only after every node runs a
    build that writes the heartbeat: then set `EXTENDDB_STREAM_GENERATIONS=on`
    on every node and restart. Setting it to `on` on a new server while an old
    one still runs can create generation 2, and the old server then writes into
    the retired shard. Rolling back to a build that predates generations brings
    that replay bug back.
  - **Default: off** (also `off`, `0`, `false`, `no`, or empty; an unrecognised
    value keeps the default and logs a warning) keeps the behaviour from before
    generations: a disable then re-enable resumes the same stream, ARN and
    shard, the stream keeps its sequence numbers at any delay. It is **unsafe
    for KCL and Lambda consumers**: DescribeStream reported the shard closed
    (EndingSequenceNumber) while the stream was disabled, the consumer
    checkpoints SHARD_END, and the shard then reopens, so everything written
    after the re-enable is never read (a stream disabled before its first write
    is reported closed the same way). Set `on` once the whole fleet is on a
    build that writes the heartbeat.
  The sequence keys of a retired
  stream expire 24 h after it retires (a stream that was only disabled keeps
  them), set after the catalog write and repeated by the next UpdateTable of
  the table if a crash lost it; a stream disabled before the end time was
  recorded is stamped when it retires. Known and not closed: a deleted table's
  stream can stay readable up to 48 h (its tombstone has no end time), and the
  catalog-freshness window above. Heartbeat times are on
  the cluster's clock, written and judged alike, so skewed host clocks do not
  move the gate. Ended streams are pruned from the catalog row on UpdateTable
  only; reads hide an expired stream but never write.

- **Clocks and streams.** A stream record's write time, and the age a reader
  gives a missing sequence number before it is sure the number was never used,
  are both taken on the Couchbase cluster's clock (`clock.rs`): this host's time
  plus an offset measured with `SELECT RAW NOW_MILLIS()`. API hosts whose own
  clocks differ therefore still agree on a record's age, to within a round trip.
  How the offset is kept:
  - **Measured before serving.** `connect` takes up to 5 samples back to back
    (at most 5 s in all). If none succeeds the process proceeds with offset 0
    and logs `cluster clock: not measured at startup`; until a sample succeeds
    the hosts' own clocks must agree within the gap margin (15 s).
  - **Its own loop**, one sample every 15 s, not the watchdog's: it runs with
    `EXTENDDB_WATCHDOG_DISABLED` set too.
  - **Median of the last 7 accepted samples**, so one query node with a skewed
    clock (successive queries can be answered by different nodes) moves one
    sample, not the offset. A sample whose round trip exceeded 2 s is discarded.
  - **No valid sample** (query service down, every round trip too long): the last
    value stays; the offset never returns to 0 once measured. A failed sample is
    logged once, and again every 20 failures once the value is older than 5
    minutes. `conn::clock_status()` reports `measured`, the offset, the sample
    count, the age of the last accepted sample and the failures since it.
  Host time is read only through `clock::unix_ms()`, so the fault-hooks
  `clock.offset_ms` skew applies to it and the measured offset compensates
  (unit test `a_skewed_host_clock_is_compensated_by_the_measured_offset`). The
  tracker lives in `cluster_clock.rs`. Other time uses (lease expiry, the TTL
  sweeper's own per-cycle `NOW_MILLIS()` guard) are separate and unchanged.

### Deliberate refusals (not bugs)

A few operations return explicit unsupported errors rather than silent wrong
answers — real DynamoDB rejects some of these too:

- `begins_with` on a numeric sort key (the encoding is positional; a textual
  prefix match would return plausible nonsense).
- Stream / vector-index changes via `UpdateTable` (enable them at `CreateTable`).

Multi-part RANGE index keys (a secondary index whose sort key is several
attributes) are **supported** for bare-partition and single-sort-condition
queries; a query constraining two or more range parts is currently gated on a
one-line upstream fix in `extenddb-core` (see `docs/GA-CHECKLIST.md`).

### Index changes through UpdateTable (GSI lifecycle)

- **One at a time.** As DynamoDB, a table takes one GSI create or delete per call
  and no second change while one is in flight (`LimitExceeded`, "Only 1 online
  index can be created or deleted simultaneously per table"). The states this
  backend stores are CREATING and ACTIVE (a delete is immediate: there is no
  DELETING row). Any index that is not ACTIVE blocks every index change, with one
  exception: **the delete of an index that is CREATING** (still building, or whose
  build keeps failing and being retried) is accepted. It removes the index from the
  catalog and drops its Couchbase indexes, which stops the build (C7). A create
  while an index is CREATING, and the delete of any other index, still wait.
  Whether DynamoDB itself accepts the delete of a CREATING index has not been
  measured against the service; the rule here is the safe one, to be confirmed.
- **Generations.** Each UpdateTable that creates a GSI stamps it with a random
  token, kept in the catalog row's `XGsiGen` (`{index name: token}`), and the
  build it starts (index creation, backfill, `Backfilling`, the flip to ACTIVE,
  the worker's reconcile mark) carries it. The flip to ACTIVE is written in a CAS
  replace that checks the token, and the backfill re-reads the row (at most every
  250 ms) and stops when its index is gone or has another token. A build that
  outlives the delete and re-create of its index name therefore changes nothing.
  An index with no token (made before this change, at CreateTable, or by a node
  without it) is generation "none", which matches only a pass that also read
  "none": the old behaviour, unchanged. During a rolling upgrade an old node that
  deletes and re-creates a name leaves the old token in the row; a build of the
  earlier generation could then act on the new index, as it could before.
- **Left behind by a cancelled build.** The derived columns the backfill had
  already written stay on the items (as after the delete of an ACTIVE index); the
  next index created under the same name clears them in its own backfill. The
  Couchbase indexes are dropped, unless the name is already listed again, when the
  new index's build owns them.
- Not covered: a GSI change and a vector index change are not mutually exclusive
  (C8), and a build stopped on another server writes at most the one item per
  worker lane it was already rewriting.

## Architecture

- **`src/number.rs`, `src/item.rs` — the data model** (20 unit tests: 13 + 7).
  - *Order-preserving numeric encoding.* DynamoDB carries 38 significant digits.
    Rather than a native numeric type (which would cap precision — a JSON number
    near 15–17 digits, `Decimal128` at 34), numbers are stored as a string whose
    lexicographic order *is* numeric order, so range scans stay exact at full
    precision.
  - *Item mapping (v3.1 layout).* Items persist as **native Couchbase JSON** —
    numbers are numbers, booleans booleans, maps objects, lists arrays — with the
    business attributes at the **document top level**, so the data is directly
    usable by SQL++, FTS, Analytics, Eventing and Mobile with no envelope to
    unwrap. All engine machinery lives in a single reserved `_xdb` object: the
    table id (`_xdb.tid`), the encoded partition/sort and GSI/vector keys, and a
    compact `_xdb.ddb` type sidecar recording only what JSON can't express on its
    own (string/number/binary sets, binary, and numbers too wide for a double,
    kept as strings) as JSON-Pointer paths — so the DynamoDB item reconstructs
    exactly. `_xdb` is the one reserved top-level key; reads discriminate on its
    presence (no separate version marker).
- **`src/engine.rs` — the storage engine.** Item operations go to Couchbase **KV**
  (which carries durability); `query`/`scan` become range scans / N1QL over the
  encoded keys. Filter pushdown is intentionally omitted: ExtendDB's core applies
  filters and projections after the read, so a correct-but-slower backend is still
  correct.
- **`src/catalog.rs` — the control plane** (IAM, settings, metrics, rate limits,
  authorization).
- **`src/conn.rs` — Couchbase connection + KV helpers**, including the durability
  wiring. **`src/ttl_worker.rs`** — the TTL sweeper, gated by **`src/leader.rs`**,
  a Couchbase-document lease that elects one instance to run it. **`src/bootstrap.rs`** —
  bucket/scope/collection creation and diagnostics.

### How transactions run (natively, no sidecar)

The Couchbase **Rust** SDK 1.0 has no distributed, multi-document KV
transactions. The **query service**, however, exposes ACID transactions over
every SDK and over its REST API (`BEGIN WORK` / `COMMIT` / `ROLLBACK`). So the
transactional paths (`TransactWriteItems`, serializable `TransactGetItems`, and
the stream-record-with-data atomicity) run **inside the API tier**, driven over
the query service's REST endpoint (`POST /query/service`). All statements of one
transaction must execute on the node that ran `BEGIN WORK`, so the engine pins a
transaction to a single query node and carries that pin inside the opaque txid it
threads (`src/conn.rs`, `QueryTxn`); it round-robins across nodes, retries the
next node on a failed `BEGIN`, and re-discovers the node list if all cached nodes
fail. This is validated single-node and on a multi-node cluster including node
failover (`../scripts/query-txn-multinode-test.sh`, 6/6). There is **no sidecar
and no operational dependency beyond Couchbase itself.**

## Known limits that differ from DynamoDB

- **Index reads answer with the index's projection.** A Query or Scan on a GSI or an
  LSI returns the attributes the index projects. DynamoDB can also fetch the
  non-projected attributes of an LSI from the base table when the request asks for
  `Select=ALL_ATTRIBUTES` or a `ProjectionExpression` that names them, and a
  `FilterExpression` on such an attribute then matches. The storage trait carries no
  `Select`, so this backend cannot tell those requests from the default
  (`ALL_PROJECTED_ATTRIBUTES`) and answers with the projection, as the reference
  backends do. Closing this needs the trait to pass `Select` and the projection need
  (a change in ExtendDB).
- **`UpdateTable` that changes a stream waits one catalog window.** After a stream is
  enabled, disabled or resumed, the call waits the catalog freshness window plus
  500 ms before it answers, so that every server's write guard sees the change. A
  client with a short timeout will see a slower `UpdateTable`; when it also adds a
  GSI the two waits add up.
- **`DeleteAccount` needs the RBAC admin settings while the account has a
  provisioned Couchbase user.** If `EXTENDDB_PROVISION_ACCOUNT_RBAC` was turned off
  or `EXTENDDB_RBAC_ADMIN` / `EXTENDDB_RBAC_MGMT_URL` is no longer set, an account that
  still has its `account_rbac_password` document cannot be deleted until they are set
  again (nothing is deleted; a retry completes).
- **Key commands stop the process if the migration lock is lost.** `encryption-key
  switch`, `rotate` and `reset` exit with code 6 if another runner takes the lock or
  the lease lapses mid-command; what they did so far is not rolled back, and
  re-running them finishes the job. They also refuse while another node's heartbeat is
  live, but a server built before heartbeats existed writes none and cannot be seen.

## Couchbase Community Edition

The backend runs on Couchbase Server **Community Edition** as well as Enterprise. It reads the edition
once at connect (`GET /pools`, `isEnterprise`; the log says `Couchbase edition: Community`) and degrades
where Community lacks a feature. Measured on `couchbase:community-8.0.2`, 2 nodes
(`docs/agents/agents/ce-audit.md` section 8 holds the probes).

| | Community Edition |
|---|---|
| Tables, items, queries, scans, GSIs and LSIs, transactions, TTL, streams | work |
| Vector search | **not supported**: CreateTable and UpdateTable with a vector index, and SearchVectors, are refused with ExtendDB's standard "not supported by this storage backend" messages (CE has no vector index, error 3230) |
| Index replicas (`EXTENDDB_INDEX_NUM_REPLICAS`) | ignored with a warning, 0 is used (CE refuses replicas, error 3230); data replicas of the bucket are available |
| Magma buckets | not available: create the bucket with `couchbase-cli bucket-create --storage-backend couchstore` (the 8.0 CLI defaults to magma and fails on CE) |
| Roles | CE has only `admin`, `bucket_full_access` and `ro_admin`; `data_reader`, `query_select`, `scope_admin` and the like are rejected. Run `init` and `migrate` as a user with `admin`. Serving works as `admin` or as `bucket_full_access` with the default shared isolation (tested: smoke and the 331 parity tests). `EXTENDDB_TABLE_ISOLATION=collection` or `scope` needs `admin` for the serving user: as `bucket_full_access`, CreateTable fails with query error 13014 on `CREATE COLLECTION` |
| Eventing | not part of CE |

Notes from the Community gaps work:

- **Eventing is not part of CE.** The reindex reconciler is fed by an Eventing function, so on CE (and on any cluster with no `eventing` service) writes made outside ExtendDB, from Couchbase Lite, Sync Gateway or the native SDK, are never reconciled: those items get no derived fields and are invisible to Query, GSI indexes and TTL. The backend logs one warning at start-up. Items written through ExtendDB are unaffected.
- **Per-account RBAC is not available.** `EXTENDDB_PROVISION_ACCOUNT_RBAC` (the `xdb_acct_<id>` users with scope-level roles) is skipped with one warning at start-up. Tenant isolation on CE is **logical only**: scopes separate the data, but nothing in Couchbase stops one account's credentials from reading another's. The gateway must run as `admin`, which holds full-cluster credentials.

Results on Community (ExtendDB's tests at the pin, throttling on, `EXTENDDB_DURABILITY=none`), serving as `admin`:
parity 331 of 331; top-level sweep of 1,234 items with no failure caused by the edition (the failures seen came from
the test rig: import and export paths not configured, `aws:SourceIp` tests behind Docker port publishing, and CB-54);
Rust integration 509 of 512 at the default GSI wait, and 512 with `EXTENDDB_GSI_ADD_WAIT_SECONDS=12` (see
[`../CONFORMANCE.md`](../CONFORMANCE.md)). The sweep took 38 minutes, against 14 on Enterprise, on a 2-node cluster
with capped CPUs. Not covered: a stopped node with index replicas requested, a cluster of 3 or more nodes, Capella.

## Build

```bash
cargo build          # requires network: ExtendDB is a git dependency
./target/debug/extenddb-couchbase --help
```

ExtendDB is **not published to crates.io** as of v0.1.10, so the dependencies are
git references pinned to `rev = "7b828b0"` on `couchbaselabs/extenddb`. Pin the rev, not a branch — trait
signatures still move at v0.1.x. (The demo stack in [`../demo`](../demo) builds
and runs the backend and Couchbase together via Docker Compose; `make up` there
is the fastest way to a running system.)

## Testing & examples

- **Conformance** — [`../CONFORMANCE.md`](../CONFORMANCE.md) is the runbook for
  the 1,234-item top-level sweep (57 files) + 331 parity pytest suites, the web-console suite, and the two demos.
- **Rollback failure modes** — `../tests/test_transaction_rollback.py` covers
  what the conformance suite can't reach: single-key contention and stream-orphan
  checks (a canceled transaction leaves no orphan stream record). Transaction
  resilience to a node dying mid-flight is covered by
  `../scripts/query-txn-multinode-test.sh` (6/6).
- **Unit tests** — `cargo test --lib` (numeric encoding, item round-trip, and
  the document-key / encryption-key validation).
- **High availability** — [`../scripts/ha-test.sh`](../scripts/ha-test.sh) stands
  up a 3-node replica-1 cluster and asserts, through the DynamoDB API, that no
  ACKed durable write is lost across a node crash + failover, and that two
  stateless instances behind a load balancer lose nothing when one is killed.
- **Sweep under failover** — [`../scripts/sweep-under-failover.sh`](../scripts/sweep-under-failover.sh)
  runs the full conformance sweep on a 3-node replica-1 cluster (extenddb at
  durability=majority) while a node is killed, failed over and
  rebalanced mid-run, then diffs against a clean baseline. Result: the failover
  was transparent — **0 failover-only casualties, 0 hangs** (identical pass set
  with and without the failover), the last leg of the failure-mode campaign.
- **YCSB benchmark** — [`../scripts/ycsb.sh`](../scripts/ycsb.sh) runs standard
  YCSB workloads through the same `dynamodb` binding against extenddb and
  DynamoDB Local (only the endpoint differs). Results + method + caveats in
  [`../docs/ycsb-benchmark.md`](../docs/ycsb-benchmark.md): extenddb wins point
  ops, the scan path is the `request_plus` bottleneck at scale (the removed
  `EXTENDDB_SCAN_CONSISTENCY=eventual` setting used to avoid it, up to ~8.7×), and extenddb bulk-loads
  ~55× faster than DynamoDB Local's file-backed SQLite.
- **Multi-instance auth-cache lag** — [`../scripts/auth-cache-lag.sh`](../scripts/auth-cache-lag.sh)
  measures the off-instance staleness window. The auth/authz caches are per-process
  with local write-through invalidation (upstream `docs/design/12-auth-authz-cache.md`
  scopes cross-node fanout out), so an instance that did *not* make an IAM change
  serves the pre-change decision until its cache TTL expires. The window equals the
  configured TTL (measured ~8.0 s at `[auth.cache].ttl_seconds = 8`, ~3.1 s at 3).
  **Operator knob:** for multi-instance deployments set `[auth.cache].ttl_seconds`
  low (default 60 s → e.g. 5–10 s) to bound revocation lag, trading a bounded stale
  window for more catalog reads; the instance that makes the change is always
  instantly correct. The Helm chart sets 5 s TTL / 2 s soft TTL when
  `extenddb.replicaCount` > 1 (a deleted key was refused on the other server
  after 1.6 to 2.0 s in 4 runs, against 29.7 s with the defaults).
- **Other clients** — [`../examples`](../examples) runs a **PynamoDB** (Python
  ORM) app and a **Node.js SDK v3** app against the same endpoint, each asserting
  its own results — the point of a DynamoDB-compatible backend is that any
  client just works.

## Durability

Every KV mutation is sent with the Couchbase durability level in
`EXTENDDB_DURABILITY` (parsed by `durability_from` in `src/conn.rs`).

| value | meaning |
|---|---|
| `none` (also `off`, `0`, empty) | acknowledged once the write is in the active node's memory |
| `majority` (**default**, when unset) | acknowledged once a majority of copies have the write in memory |
| `majority_and_persist_active` (MAPA) | `majority`, plus the active node has persisted the write to disk |
| `persist_to_majority` | a majority of copies have persisted the write to disk |

Case and `_`/`-` are ignored. Any other value makes `serve`, `verify` and
`init` refuse to start.

**The default stays `majority`.** `majority_and_persist_active` is the documented
opt-in for single-node or no-replica deployments, at the cost below. Set it with
`EXTENDDB_DURABILITY=majority_and_persist_active` (Helm: `extenddb.durability`).

### Measured cost of MAPA versus `majority`

Source: [`docs/agents/agents/a1-durability.md`](../docs/agents/agents/a1-durability.md)
(medians of 3 rounds, Couchbase 8.0.0 enterprise, magma bucket, Python/boto3
load generator). The absolute numbers are from Docker Desktop on macOS, where
fsync is slow and variable. **Use the ratios, not the milliseconds.**

- Single PutItem, 1 client: p50 about 4x higher (3.0 to 12.1 ms on one node;
  4.4 to 10.9 ms on 3 nodes with 1 replica).
- PutItem, 16 clients: throughput 6-12x lower (1644 to 167 ops/s on one node;
  1460 to 287 ops/s on 3 nodes with 1 replica).
- TransactWriteItems with 3 puts, 16 clients: p50 about 6x higher (63 to 378 ms on
  one node; 62 to 407 ms on 3 nodes), with some `TransactionCanceledException`
  errors that `majority` did not show.
- `majority` over `none` costs about 0.6-1.5 ms at p50 and 10-15 % of throughput.

### Single node, no replica

With 0 replicas the "majority" is the active node's own memory, so `majority`
gives no crash durability there. In the test, `kill -9` of memcached on a one-node
cluster while 16 clients wrote, then reading back every acknowledged key:

| setting | acknowledged writes missing after restart (2 trials) |
|---|---|
| `none` | 50 and 124 |
| `majority` | 107 and 57 |
| `majority_and_persist_active` | 0 and 0 |

`majority` lost acknowledged writes in 2 of 2 trials, the same as `none`. MAPA
lost none in 2 trials. Two trials is evidence, not proof: the loss window is the
magma flush interval. With 3 nodes and 1 replica, `majority` survives the loss of
one node's memory; MAPA would add protection against losing all copies at once,
which was not measured.

`persist_to_majority` was never better than MAPA in this test (equal or worse
latency in every cell), so there is no measured reason to prefer it.

### Not measured

Replica count 2; more than 3 nodes; real disks (SSD, NVMe, EBS) and real network
latency; failover and rollback; acknowledged-write loss on a 3-node cluster (the
attempt did not complete); a couchstore bucket; durability effects on reads,
queries or batch operations; the cause of the `TransactionCanceledException`
errors at 16 clients under the persist levels (the cancellation reason was not
captured); and a stall of more than 80 s in the server after memcached was killed
on one node of a 3-node cluster. That stall was seen at `none`, `majority` and
MAPA alike, so it is not specific to the durability level, and it was not
investigated.

## Health & readiness

Two distinct signals, matching the Kubernetes liveness/readiness split:

- **Liveness** — the server exposes `GET /health`, which returns a static
  `{"status":"healthy"}`. It proves the process is up and serving HTTP; it does
  **not** check Couchbase, so it never fails while the process runs. Use it as a
  liveness probe. The image's Docker `HEALTHCHECK` is this check:
  `extenddb-couchbase healthcheck` makes the HTTPS request on loopback, so the
  image needs no curl.
- **Readiness** — `extenddb-couchbase verify --config <path>` is a **deep** check:
  it connects through the backend's `DiagnosticsStore`, pings the Couchbase data
  connection, enumerates tables/indexes, prints `HEALTHY`/`UNHEALTHY`, and
  **exits non-zero when the cluster is unreachable**. That exit code makes it a
  ready-to-use **exec readiness probe**. The demo wires exactly this as the
  `extenddb` service's Docker `healthcheck` (`demo/docker-compose.yml`); the
  Kubernetes equivalent is an `exec` probe running the same command.

A native HTTP `/readyz` that returned the deep check over the wire would be
tidier than an exec probe, but the HTTP router lives in upstream ExtendDB and the
backend cannot add a route (`ServerRuntimeHooks` exposes worker spawning, not
routing) — so that refinement waits on an upstream change. The exec probe needs
no such change and gates on the same real diagnostics today.

**TLS:** the server loads certs from `[server.tls] cert_path`/`key_path` via
rustls, and only generates a self-signed pair when those files are absent — so a
real deployment supplies a CA-issued certificate at those paths and gets real
TLS with no code change. What is not built in is *automated* provisioning (ACME);
terminate at an ingress or drop in a real cert.

### Storage deadlines and the connection watchdog (CB-02)

The Couchbase Rust SDK (checked in 1.1.0 and 1.1.2) has a defect that a restart
of the Couchbase node can trigger: when a peer closes a connection in the middle
of the SDK's bootstrap while the next write still succeeds (Docker Desktop's
published-port proxy does this in the first seconds after `docker start`), the
KV client builder waits with no deadline and never retries. From then on every
KV call in that process waits without end, although the node is healthy again,
and the SDK's own operation timeouts do not fire. A process started after the
restart is fine. The backend therefore protects itself:

- **Deadlines.** Every KV call runs under `EXTENDDB_KV_DEADLINE` (default `12s`:
  the SDK's 10 s durable-write timeout plus 2 s, so a working SDK always answers
  first). Every query-service call runs under its server-side timeout
  (`EXTENDDB_QUERY_TIMEOUT`, 75 s, or the per-call timeout of a heavy scan) plus
  `EXTENDDB_QUERY_DEADLINE_MARGIN` (default `15s`), so a long valid statement is
  never cut before the query service itself cancels it. Query-transaction REST
  calls were already bounded (`EXTENDDB_TXN_TIMEOUT` plus 15 s, with an
  ambiguous classification). A call that misses its deadline fails with a
  DynamoDB error instead of hanging: a KV get and a Query/Scan answer
  `ServiceUnavailable` (503); anything that may have written (KV mutations,
  statements run through `exec`/`rows`) answers `InternalServerError`, the
  class the SDK's own write timeouts have, and the outcome is **unknown**, as
  for any DynamoDB 500 on a write. The client message is generic; the detail
  is in the log. While the watchdog's probes are failing the KV deadline drops
  to the probe deadline (5 s), so a request that makes several KV calls in a
  row still ends with an error before a client's own read timeout; it returns
  to `EXTENDDB_KV_DEADLINE` as soon as a probe answers.
- **Unknown outcome of a plain write.** A KV write that misses the deadline, or
  that the SDK answers with `DurabilityAmbiguous`, a timeout, a lost connection or
  any error that does not prove the server refused it, may still be applied. The
  write holds its item's lease, and that lease is then **not released**: it is
  rewritten `committing` with a `commit_by` (the transaction timeout plus slack
  and margin, 50 s by default, as for a transaction), so no other writer takes
  the item before then. A plain writer that arrives sooner waits 10 s and answers
  a retryable error (503); a transaction meets the usual `committing` handling;
  after `commit_by` the next write runs as a transaction ordered after the first.
  Assumption (the plain-write counterpart of A1): a write the client sent before
  its deadline reaches the server and is applied or refused no later than
  `commit_by` after the mark; a connection that holds old bytes for longer than
  that and then delivers them is not covered.
  - *Lease length.* A plain write's lease is `19 s + 4 x EXTENDDB_KV_DEADLINE`
    (10 s of CAS loop, a read and a write, then the mark's own read and replace,
    plus margins): 67 s at the default 12 s, never under 30 s. A crashed or hung
    plain writer therefore holds its item that long. `EXTENDDB_KV_DEADLINE` is
    capped at 60 s for this reason (259 s lease; the old 10 min cap would be 40
    min). The body of the write is cut where the lease still has room for the
    mark, and a cut counts as unknown. The budget is counted from just before the
    lease insert, so a lease insert that itself takes a large part of a deadline
    leaves less for the body: on a degraded cluster a write can be cut (and answer
    500, key held until `commit_by`) that would have finished.
  - *If the mark cannot be written* (likely when KV is the thing that is wedged)
    it is logged and the lease lapses by its own expiry, which is at least
    `2 x deadline + 9 s` past the end of the body: a shorter protection than
    `commit_by`, but past the point where a sent write can still be pending
    under the SDK's 10 s durable timeout.
  - *Rolling upgrades.* Only upgraded nodes keep the lease on an unknown outcome
    and use the longer lease. An old node still releases on an unknown outcome and
    still takes a 30 s lease, so the hole closes per node, not per cluster, until
    every node runs this build. An old node reading a new `committing` lease
    waits for `commit_by` as it does for any such lease.

- **Watchdog.** A background task probes KV (a get of each of 16 missing keys, issued at once, so they
  hash to different vBuckets and different data nodes) and the
  query service (`SELECT RAW 1`) every `EXTENDDB_WATCHDOG_INTERVAL` (5 s) with
  `EXTENDDB_WATCHDOG_PROBE_DEADLINE` (5 s); a call (KV or query service) that misses its deadline asks for
  the next probe at once (at most one per 2 s after the last probe ended), which
  only moves a probe earlier: the overrun itself is not a failure, the probe's
  answer is. Because the rebuild counts consecutive failed probes, a cluster that
  is failing probes AND overrunning reaches its first rebuild in about 21 s
  (three probes of 5 s, 2 s apart) instead of about 30 s. After `EXTENDDB_WATCHDOG_FAILURES`
  (3) failures in a row it builds a new SDK connection, checks that it answers,
  and swaps it in; a new connection that does not answer is dropped and the next
  try waits `EXTENDDB_WATCHDOG_BACKOFF_BASE` (2 s), doubling up to
  `EXTENDDB_WATCHDOG_BACKOFF_MAX` (60 s). Calls in flight on the old connection
  end by their deadline. The log has a `warn` line for each failed probe and
  rebuild and an `info` line when storage answers again. `EXTENDDB_WATCHDOG_DISABLED=1`
  turns it off.
- **Liveness.** `GET /health` is served by ExtendDB and cannot be changed by the
  backend (`ServerRuntimeHooks` has no health hook), so it stays `healthy`
  while storage is down. It also means `extenddb-couchbase verify` and the
  image's `healthcheck` do **not** detect this condition: they connect with a
  fresh connection. For an orchestrator that must restart a process whose
  storage stays unreachable, set `EXTENDDB_STORAGE_EXIT_AFTER` (for example
  `5m`; unset = off; minimum `10s`): once the key-value service has been
  unreachable that long **and** at least one rebuild has failed, the process logs
  an error and exits with status 75. Only KV counts: a query service that is
  down while KV answers makes the watchdog rebuild the connection, but never
  exits the process, because a restart cannot repair it. **KV counts as down only
  when none of the 16 probe keys answers** (L1). If some answer and some do not
  the state is "degraded": typically one data node down and not failed over
  (auto-failover off, or its quota used), where a restart cannot bring the node
  back and every pod would otherwise exit together and again every ~5.5 min. The
  same picture is also a wedged connection to one node, which a rebuild repairs,
  so a degraded round counts as a failed round for the **rebuild** but never
  starts the **exit** clock: after `EXTENDDB_WATCHDOG_FAILURES` degraded rounds in
  a row the connection is rebuilt (with the usual backoff; an all-answering round
  in between resets the count), and the process does not exit for it. A rebuilt
  connection replaces the current one only if it is fully up or answers more
  probe keys, so a dead node (which every new connection sees too) causes no
  downgrade, and the backoff, up to 60 s, bounds the rebuild attempts. Visibility:
  one `warn` when the state starts, a `warn` every 10 min while it lasts (an
  `error` from 30 min on), an `info` when it ends, and the gauge
  `storage_kv_probe_failed_keys()` (failed, total) of the last round. Deliberate
  choices: `STORAGE_SUSPECT` stays false while degraded (shortening every KV
  deadline would cut durable writes on the healthy nodes), so a call whose key
  lives on the dead node waits the full `EXTENDDB_KV_DEADLINE`; and while degraded
  such overruns do not ask for an early probe (they would only make probes
  wait out their deadline more often). A degraded round also resets the exit
  clock, so a cluster that flaps between all-down and degraded does not exit; only
  a sustained all-down does. What still restarts the pod is the case the exit was
  made for: a wedged connection or a gone cluster, where every key fails and
  rebuilds do not help. The 16 keys are fixed and their vBuckets are spread
  (computed: they split about evenly across 2, 3 or 4 contiguous node ranges); if
  they all landed on one node the probe would read that node as the whole cluster,
  as before this change. They are never written. Choose a time well above the longest outage you want the
  watchdog to ride out.

Every knob above is validated at startup; a bad value stops `serve`, `verify` and
`init` with an error that names the knob.

## The trait surface (a note on the build)

A backend must satisfy roughly **157 methods across 20 traits** before *anything*
compiles — there is no bottom-up path, because the crate will not build until
`ManagementStore`'s 46 methods and `Bootstrapper`'s 21 also exist. So the original
first milestone was the whole surface stubbed out, compiling and booting
ExtendDB's CLI with every method returning a loud "not implemented", and then
filling it in behind a compiler that no longer blocks. That surface is now fully
implemented; the map still holds:

| File | Traits |
|---|---|
| `src/engine.rs` | TableEngine, DataEngine, MetadataEngine, StreamEngine, BackupEngine, VectorSearchEngine, WorkerStore |
| `src/catalog.rs` | ManagementStore, AdminStore, SettingsStore, MetricsStore, RateLimitStore, AuthorizationStore, CatalogStore |
| `src/bootstrap.rs` | Bootstrapper, OperationsEngine, DiagnosticsStore |
| `src/backend.rs` | ServerRuntimeHooks |
| `src/config.rs` | StorageConfig |
| `src/credentials.rs` | CredentialStore |

The stubs were originally generated from `rustc`'s own `E0046` suggestions rather
than transcribed by hand: write `impl Trait for Type {}`, compile, and the
compiler emits every missing signature exactly.

## Notes for other backend authors

- The published manual (`docs/manuals/12-extending-extenddb-storage.md`) is out of
  date on registration. It describes the `inventory` crate; that mechanism was
  removed in favour of an explicit `set_backend()` call from a thin bin. Copy
  `crates/bin/src/main.rs` (see `src/bin/extenddb-couchbase.rs` here) instead.
- Backends are meant to live **outside** the ExtendDB repository — the manual says
  so, and the bin crate is written for it.
- `StorageError` is not re-exported at the crate root; use
  `extenddb_storage::error::StorageError`.
- A few `ManagementStore` signatures name `sqlx::types::time::OffsetDateTime`. It
  is the ordinary `time::OffsetDateTime`, but you must resolve a compatible `time`
  version.
