---
description: "Run ExtendDB on Couchbase Server: a local single-node setup, initialization, the settings that matter, Community Edition, cluster notes and the backend's known limitations."
---

# Couchbase setup

> See [NOTICE](https://github.com/ExtendDB/extenddb/blob/main/docs/NOTICE.md) for important disclaimers.

> **Experimental.** The Couchbase backend is experimental. Validate it against
> your workload before you rely on it in production. It serves one ExtendDB
> server for each catalog.

ExtendDB stores each DynamoDB item as one Couchbase JSON document, with the
item's attributes at the top level of the document and the machinery in a single
`_xdb` object, so SQL++, Search and other Couchbase tools can read the data. A
catalog (accounts, users, access keys, policies, tables, backups) lives in
collections of the same bucket.

## Prerequisites

- Couchbase Server 8.0 with the **data**, **index** and **query** services.
  Enterprise Edition is the tested reference. Community Edition works with the
  differences in [Community Edition](#community-edition).
- A bucket for ExtendDB, and a user that can create collections and indexes in
  it (see [Connection details](#connection-details)).
- Docker, for the local single-node setup below.

## Local Single-Node Setup (Docker)

1. Start a Couchbase container and publish its ports on the loopback interface:

   ```bash
   docker run -d --name couchbase \
       -p 127.0.0.1:8091-8097:8091-8097 -p 127.0.0.1:11210:11210 \
       couchbase/server:enterprise-8.0.0
   ```

2. Initialize the cluster, create the bucket and wait for the query service:

   ```bash
   devtools/setup-couchbase couchbase extenddb
   ```

   The script sets the user `Administrator` with the password `password` and
   creates a `couchstore` bucket named `extenddb` with no replicas. Those values
   are for a throwaway container on loopback, never for a real deployment.

3. Find the address the container advertises. The Couchbase SDK connects to the
   node addresses in the cluster map, which are the container's own address, so
   use it as the host:

   ```bash
   docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' couchbase
   ```

   On a Linux host this address is reachable directly. Docker Desktop on macOS
   and Windows does not route to it: run the server in a container on the same
   Docker network, as the integration tests do.

## Connection details

The connection string is the only place the endpoint, the user, the password and
the bucket come from:

```
couchbase://USER:PASSWORD@HOST[,HOST...]/BUCKET
couchbases://USER:PASSWORD@HOST/BUCKET        # TLS
```

Keep the password out of `extenddb.toml`. Set the connection string in the
environment when you start the server:

```bash
export EXTENDDB__STORAGE__COUCHBASE__CONNECTION_STRING='couchbase://Administrator:password@172.17.0.2/extenddb'
```

With `couchbases://`, the server trusts the public CA roots, or the PEM bundle in
`EXTENDDB_COUCHBASE_CA_FILE` for a private CA.

The `[storage.couchbase]` section accepts `connection_string`, and optionally
`bucket`, `username` and `password` as cross-checks that must agree with the
connection string. The two pool keys `max_connections` and `max_catalog_connections`
are accepted and have no effect: the SDK manages its own connections. An unknown
key is refused at start-up.

Run `init` and `migrate` as a user that can create collections and indexes (the
`admin` role). The user that serves must read and write the bucket's documents and
run SQL++ against its collections, and with `EXTENDDB_TABLE_ISOLATION=collection`
or `scope` it also creates a collection or scope for each table. The setups behind
this page served as an administrator; narrower roles are not covered here.

## Building with Couchbase Support

```bash
cargo build --release --no-default-features --features couchbase
```

## Initializing ExtendDB with Couchbase

`init` creates the catalog collections and indexes in the bucket, writes the first
admin user from the environment, and writes `extenddb.toml`. The connection string
in the file has no password.

```bash
export EXTENDDB_ADMIN_USER=admin
export EXTENDDB_ADMIN_PASSWORD='<choose a password>'
export EXTENDDB__STORAGE__COUCHBASE__CONNECTION_STRING='couchbase://Administrator:password@172.17.0.2/extenddb'
./target/release/extenddb init --config extenddb.toml
```

`extenddb migrate --yes` applies later catalog migrations. `extenddb destroy`,
`verify` and `settings` work as on the other backends.

## Starting the Server

```bash
./target/release/extenddb serve --config extenddb.toml
```

With the connection string still in the environment. Check the health endpoint as
in [First requests](first-requests.md).

## Settings that matter

These are environment variables of the server. The defaults suit a Couchbase
Enterprise cluster with replicas.

| Variable | Default | Effect |
|---|---|---|
| `EXTENDDB_DURABILITY` | `majority` | The durability level of every key-value write: `none`, `majority`, `majority_and_persist_active` or `persist_to_majority`. `majority` works on a one-node bucket with no replicas (every operation, including a GSI and a transaction, answered 200 on Enterprise and Community in a single-node check); set `none` only to trade durability for write latency. |
| `EXTENDDB_TABLE_ISOLATION` | `shared` | Where a table's items live: all tables in one collection (`shared`), one collection for each table (`collection`) or one scope for each account (`scope`). |
| `EXTENDDB_INDEX_NUM_REPLICAS` | `0` | Index replicas for new indexes. Ignored, with a warning, on Community Edition. |
| `EXTENDDB_GSI_ADD_WAIT_SECONDS` | `0` | How long an `UpdateTable` that adds an index waits for it to become active before it answers. |
| `EXTENDDB_KV_DEADLINE` | `12s` | The longest a key-value call may take. |
| `EXTENDDB_AUTH_REPLICA_READ` | off | When on, an authentication or authorization read whose active node does not answer is retried from the first replica. A revoked key or a new Deny statement can stay in force for a short time. |
| `EXTENDDB_STREAM_GENERATIONS` | on | Turning a stream off and on creates a new stream, as DynamoDB does. `off` makes a re-enable resume the old stream; see [Upgrades](#upgrades). |
| `EXTENDDB_PROVISION_ACCOUNT_RBAC` | off | Creates a Couchbase user with scope-level roles for each account. Needs `EXTENDDB_RBAC_ADMIN` (`user:password`) and an https `EXTENDDB_RBAC_MGMT_URL`. Not available on Community Edition. |

The server also watches its connection to Couchbase: it probes every few seconds,
rebuilds the connection when the probes fail or when every real key-value call
has missed its deadline for a while, and can exit after a long outage
(`EXTENDDB_STORAGE_EXIT_AFTER`). `EXTENDDB_WATCHDOG_*` tune it.

## Community Edition

The backend reads the edition once at connect (`GET /pools`) and degrades where
Community Edition lacks a feature:

| | Community Edition |
|---|---|
| Tables, items, queries, scans, GSIs and LSIs, transactions, TTL, streams | work |
| Index replicas | ignored with a warning; 0 is used |
| Magma buckets | not available: create the bucket with `couchbase-cli bucket-create --storage-backend couchstore` |
| Roles | only `admin`, `bucket_full_access` and `ro_admin` exist. Run `init` and `migrate` as `admin`. `collection` and `scope` isolation need `admin` for the serving user. |
| Eventing | not part of Community Edition, and the Enterprise setup in this repository has no eventing node either. Writes made outside ExtendDB (Couchbase Lite, Sync Gateway, the SDK) are not reconciled: those items get no derived fields and are invisible to Query, GSIs and TTL. A warning at start-up says so. |
| Per-account RBAC | skipped with a warning. Tenant isolation is logical only: scopes separate the data, but nothing in Couchbase stops one account's credentials from reading another's. |

## Cluster Deployment

Run one ExtendDB server for each catalog. A Couchbase cluster of several nodes works:
give the bucket data replicas and keep `EXTENDDB_DURABILITY=majority`.
With one data node unresponsive and no auto-failover, requests whose keys live
on it fail after the key-value deadline, and the rest are served.

## Upgrades

`extenddb migrate --yes` migrates the catalog; stop the servers first. A server
refuses to start on a catalog that a newer build migrated. No rollback procedure
is tested.

### Rotating the encryption key

Stored credential secrets are encrypted under `EXTENDDB_ENCRYPTION_KEY` (or
`EXTENDDB_ENCRYPTION_KEY_FILE`): base64 of 32 bytes, or 64 hex characters. To rotate it:

1. Keep the old key in `EXTENDDB_ENCRYPTION_KEY_PREVIOUS` (or `..._PREVIOUS_FILE`) and
   set the new key as `EXTENDDB_ENCRYPTION_KEY`. Secrets that only the old key opens
   still decrypt, and the server logs a warning while any remain.
2. Stop the servers and run `extenddb migrate --yes`, which re-encrypts every secret
   under the current key.
3. Remove the previous key.

A server refuses to start when the configured key opens none of the stored secrets
and no previous key is set.

A stream that is turned off and on again gets a new stream (a new ARN and shards).
`EXTENDDB_STREAM_GENERATIONS=off` keeps the earlier behaviour, where the old stream
resumes, which is unsafe for consumers that checkpoint a closed shard (KCL, Lambda).
A server creates a new stream only while every live server of the catalog has
written a heartbeat that knows it; a server of the earlier out-of-tree build writes
none, so a deployment that moves from it sets `off` until that server is gone.

## Known Limitations

- **No vector search.** CreateTable and UpdateTable with a vector index, and
  SearchVectors, are refused with the standard "not supported by this storage
  backend" message.
- **Index reads answer with the index's projection.** A Query or Scan on a GSI or
  LSI returns the attributes the index projects. DynamoDB also fetches
  non-projected attributes of an LSI from the base table for
  `Select=ALL_ATTRIBUTES` or a `ProjectionExpression` that names them, and a
  `FilterExpression` on such an attribute is refused by the service ("Secondary
  index ... does not project one or more filter attributes"); this backend, like
  SQLite, answers it from the projected attributes. The storage trait does not carry
  `Select` yet.
- **Backups stay in the catalog.** CreateBackup keeps each backup in the catalog, with or
  without a backup store configured, and RestoreTableFromBackup restores the backups
  this backend made; restoring from a filesystem or S3 backup store is not supported.
- **`UpdateTable` that changes a stream waits one catalog window** before it answers.
- **A stream has one shard.** The other backends give each stream four, assigned by a
  hash of the partition key. Here the records of a table are in one shard, in the order
  they commit, so a consumer sees the same records and a table's write rate is not split
  across shards. The test that lists every shard of a stream expects four and is marked
  as an expected failure for this backend.
- **TransactWriteItems reports index write units** (`ReturnConsumedCapacity=INDEXES`) for
  the members that read their item anyway: an Update, and a Put or Delete that has a
  condition or a stream. A Put or Delete with no condition is written without a read, so
  its index units are not reported; the table's own units are.
- **A new table reads CREATING for `control_plane_delay_seconds`** (0.25 s unless the
  setting says otherwise), with its secondary indexes, as on the other backends and the
  service. The data plane answers "not found" and `UpdateTable`, `DeleteTable` and
  `CreateBackup` refuse until it is ACTIVE; a client that waits for ACTIVE is unaffected.
- **A restored table reports `ItemCount` 0 for a minute** after its copy finishes, as the
  service's approximate count does, then counts exactly. Other tables always count
  exactly (within a short budget for a large table).
- **`DeleteAccount` needs the RBAC settings** while the account has a provisioned
  Couchbase user (`EXTENDDB_PROVISION_ACCOUNT_RBAC`); nothing is deleted without
  them, and a retry completes.
- **Key commands** (`encryption-key switch`, `rotate`, `reset`) refuse while another
  server's heartbeat is live, and exit with code 6 if the migration lock is lost
  while they run.
- **Eventing and per-account RBAC** are not available on Community Edition.
- **One server for each catalog.** Nothing enforces it: the backend has leader
  and heartbeat code for several servers, which is not a supported topology.

## Running the tests

`devtools/setup-couchbase` and `devtools/run-couchbase-tests` build the test
environment and run the suites against it; see the header of each script and
`.github/workflows/integration-couchbase.yml`.

## License

Apache-2.0, as the rest of ExtendDB.
