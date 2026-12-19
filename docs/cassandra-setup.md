---
description: "Run ExtendDB on Apache Cassandra: a local single-node setup, initialization, the configuration keys, cluster deployment and the backend's known limitations."
---

# Cassandra setup

> See [NOTICE](https://github.com/ExtendDB/extenddb/blob/main/docs/NOTICE.md) for important disclaimers.

> **Experimental.** As of October 2026, the Cassandra backend is experimental.
> Validate it against your workload before you rely on it in production. This
> guide covers both local development and production deployment.

## Prerequisites

- Apache Cassandra 4.1 or later
- Docker (for the local single-node setup below), or an existing Cassandra
  cluster
- The `cqlsh` client, for the verification steps (bundled in the Cassandra
  Docker image)

## Local Single-Node Setup (Docker)

These steps start a single-node Cassandra 4.1 container for local development.

1. Start the container:

   ```bash
   docker run -d --name cassandra -p 127.0.0.1:9042:9042 \
       -e CASSANDRA_CLUSTER_NAME=extenddb-dev \
       cassandra:4.1
   ```

   The port is published on the loopback interface only. Until step 3 the
   node accepts any login, and after it the superuser is on Apache
   Cassandra's documented default password; neither should be reachable from
   other hosts.

2. Wait for the node to accept CQL. The port opens before the database is
   ready, so poll with `cqlsh` until it succeeds:

   ```bash
   until docker exec cassandra cqlsh -e "SELECT release_version FROM system.local" >/dev/null 2>&1; do
       sleep 2
   done
   ```

3. Enable password authentication. The `cassandra:4.1` image ignores the
   `CASSANDRA_AUTHENTICATOR` environment variable, so edit `cassandra.yaml`
   directly and restart:

   ```bash
   docker exec cassandra sed -i \
       's/^authenticator: .*/authenticator: PasswordAuthenticator/' \
       /etc/cassandra/cassandra.yaml
   docker restart cassandra
   ```

4. Wait for authentication to come up, then confirm the default superuser login
   works. Apache Cassandra's publicly documented default credentials are
   `cassandra` / `cassandra`:

   ```bash
   until docker exec cassandra cqlsh -u cassandra -p cassandra \
       -e "SELECT release_version FROM system.local" >/dev/null 2>&1; do
       sleep 2
   done
   ```

The node now listens on `127.0.0.1:9042` with password authentication enabled.

> **Password authentication is required.** `extenddb init` always creates its
> application role with `CREATE ROLE ... WITH PASSWORD`, which Cassandra accepts
> only when the node runs `PasswordAuthenticator`. Against a stock node using the
> default `AllowAllAuthenticator`, `init` fails at the role step with
> `CassandraRoleManager doesn't support PASSWORD`. Do not skip step 3.

## Connection Details

| Setting | Value |
|---------|-------|
| Contact point | `127.0.0.1:9042` |
| Superuser (default) | `cassandra` / `cassandra` |
| Keyspace prefix | `extenddb` (default) |
| Catalog keyspace | `<keyspace_prefix>_catalog` (e.g. `extenddb_catalog`) |
| Per-account keyspaces | `<keyspace_prefix>_account_<account_id>` |

ExtendDB creates its keyspaces under the configured `keyspace_prefix`, so one
cluster can host more than one deployment by giving each a different prefix.

`extenddb destroy` drops only the deployment's own keyspaces: the catalog
keyspace and the account keyspaces (`<keyspace_prefix>_account_` followed by a
12-digit account id). A keyspace that starts with `<keyspace_prefix>_` but is
not one of these, such as the keyspaces of a second deployment whose prefix
begins with this one (`extenddb_test` beside `extenddb`), stays in place.
`destroy` prints its name. `destroy` decides by name only: a keyspace that
another program made with the name `<keyspace_prefix>_catalog`, or with
`<keyspace_prefix>_account_` and 12 digits, is dropped.
`destroy` returns only after the nodes agree on the schema. It waits up to 30
seconds, or longer when a node is slow to answer. The wait compares the schema version of
the whole cluster, so schema changes by another deployment on the same cluster
can delay it. If the nodes do not agree, `destroy` returns an error. When it had
dropped keyspaces, the error says so, and `destroy` can be run again to wait
again.

## Building with Cassandra Support

The Cassandra backend is behind a feature flag. Backends are mutually exclusive
(a build enabling more than one is rejected at compile time), so disable the
default `postgres` feature:

```bash
cargo build --release --no-default-features --features cassandra
```

The binary is single-backend. To run Cassandra and another backend side by
side, build one binary per backend.

## Container Image

From release 0.1.15 on, the `extenddb/extenddb-cassandra` image is
published to Docker Hub, GHCR and ECR Public. It contains this build of
ExtendDB and no Cassandra server, client or Java runtime; Cassandra stays a
separate service. [`docker/README-cassandra.md`](https://github.com/ExtendDB/extenddb/blob/main/docker/README-cassandra.md) covers
running `init`, `serve` and `migrate` with the image, and a local reference
stack, `docker-compose.cassandra.yml`, that starts a password-authenticated
Cassandra node next to ExtendDB. The cluster requirements below apply to the
image unchanged.

## Initializing ExtendDB with Cassandra

Initialize against the authenticated local node from above. Pass the contact
point and the superuser credentials used to create the keyspaces and the
application role:

```bash
EXTENDDB_CASSANDRA_PASSWORD=cassandra ./target/release/extenddb init \
    --backend cassandra \
    --cassandra-contact-points 127.0.0.1:9042 \
    --cassandra-user cassandra \
    --config extenddb.toml
```

`init` reads the superuser password from `EXTENDDB_CASSANDRA_PASSWORD` when
`--cassandra-pass` is not given, which keeps it out of the process list.

The node must run `PasswordAuthenticator` (step 3). `init` always creates its
application role with a password, so it fails against an unauthenticated
(`AllowAllAuthenticator`) node; there is no credential-free path.

> **Authorizer.** The node may run `AllowAllAuthorizer` (the default) or
> `CassandraAuthorizer`. `init` reads the node's authorizer from
> `system_views.settings`; under any authorizer other than
> `AllowAllAuthorizer` it grants the application role SELECT, MODIFY, CREATE
> and ALTER on the catalog keyspace, CREATE ON ALL KEYSPACES (for
> CreateAccount), and SELECT, MODIFY, CREATE, ALTER and DROP on the default
> account's keyspace (DeleteTable drops the account's tables and DeleteAccount
> drops the keyspace). A keyspace that CreateAccount creates as the application
> role needs no grant: a role holds every permission on a keyspace it created.
> Under `AllowAllAuthorizer`, which grants everything and supports no GRANT,
> `init` grants nothing.

init creates:
- The catalog keyspace (`extenddb_catalog` by default)
- The default account's keyspace (`extenddb_account_<account id>` by default)
- The application role ExtendDB uses at serve time (named `extenddb` by
  default; override with `--extenddb-user` / `--extenddb-pass`), with the
  grants above when the node's authorizer is not `AllowAllAuthorizer`
- Admin user credentials (printed to stdout once; save them)
- A self-signed TLS certificate at `~/.extenddb/tls/cert.pem`
- The config file `extenddb.toml`

Further account keyspaces are created when accounts are added.

An `init` that stopped after its migrations and before the admin user is
finished by the next `init`, which writes the rows the catalog lacks. One that
stopped while it created the default account's keyspace, before the account's
row in `<prefix>_catalog.accounts`, leaves that keyspace with no account: the
next `init` creates another default account and keyspace, and the first
keyspace, whose id is in no `accounts` row, stays until you drop it with
`DROP KEYSPACE <prefix>_account_<id>`.

> **Save the admin credentials.** They are printed once and cannot be retrieved
> later.

## Config Mapping

init writes a `[storage.cassandra]` section to `extenddb.toml`. For example:

```toml
[storage]
backend = "cassandra"

[storage.cassandra]
contact_points = ["127.0.0.1:9042"]
username = <extenddb-user>      # From extenddb init args
password = <extenddb-pass>      # From extenddb init args
keyspace_prefix = "extenddb"
replication_factor = 1           # From --replication-factor (default 1)
datacenter = "datacenter1"       # From --datacenter (default datacenter1)
max_connections = 10

# Optional. Without this section the server connects in plaintext. init
# writes it when the file that --config <file> --overwrite names has it.
[storage.cassandra.tls]
ca_path = "/etc/extenddb/cassandra-ca.pem"
```

Fields:

- `contact_points`: one or more `host:port` entries. One reachable node is
  enough; the driver discovers the rest of the cluster.
- `username` / `password`: the application credentials ExtendDB uses at serve
  time. Required against any authenticated node (which `init` requires anyway).
- `keyspace_prefix`: prefix for this deployment's keyspaces (default
  `extenddb`). It may hold ASCII letters, digits and `_`, and must start with a
  letter (ExtendDB does not check this). It may hold at most 27 characters, so
  that `<keyspace_prefix>_account_` and a 12-digit id stay within Cassandra's
  48-character keyspace name limit. `init` refuses a longer prefix before it
  creates the role or any keyspace. Cassandra stores a
  keyspace name written without quotes in lower case, so ExtendDB lower-cases
  the prefix in this file, in a connection string and in
  `init --keyspace-prefix`. `Acme` and `acme` are the same prefix.
- `replication_factor`: keyspace replication factor. `init` creates its own
  keyspaces with `--replication-factor` (default `1`), or with this file's value
  for `init --overwrite`, and writes the same value here; see
  [Keyspace replication](#keyspace-replication) for a multi-node cluster.
- `datacenter`: the local datacenter name for `NetworkTopologyStrategy`. `init`
  creates its keyspaces in `--datacenter` (default `datacenter1`), or in this
  file's value for `init --overwrite`, and writes the same value here. It must name a datacenter the cluster has, and the names are case sensitive: against a node started
  with another name (for example `CASSANDRA_DC=dc1`), `init`, `serve` and
  every other command refuse to connect, with an error that names the
  cluster's datacenters, until you pass `--datacenter dc1` or set it here.
  The nodes of this datacenter coordinate every statement, and the nodes of
  other datacenters coordinate none, so `contact_points` can list nodes of
  other datacenters too. The server still connects to the nodes of every
  datacenter: the schema agreement wait reads `system.local` on every live
  node, and the driver's control connection starts on the first contact
  point that answers.
- `max_connections`: maximum connections per host.
- `[storage.cassandra.tls]`: TLS to the nodes; see
  [Connection encryption](#connection-encryption). Without the section the
  server connects in plaintext.

Edit these values in `extenddb.toml` after `init`. Unlike the PostgreSQL and
MongoDB backends, the Cassandra backend has no single connection-string field;
set `contact_points` and the other fields directly in the config section above.

> **Connections are plaintext unless `[storage.cassandra.tls]` is set.** Without
> the section, the role's password and item data cross the network in clear
> text. On any network that is not private to ExtendDB and Cassandra, configure
> the nodes for TLS and set the section as
> [Connection encryption](#connection-encryption) describes.

## Starting the Server

```bash
./target/release/extenddb serve --config extenddb.toml
```

## Verifying the Connection

```bash
# Health check
curl --cacert ~/.extenddb/tls/cert.pem https://127.0.0.1:18443/health

# List tables (should return empty on a fresh deployment)
export AWS_CA_BUNDLE=~/.extenddb/tls/cert.pem
aws dynamodb list-tables \
    --endpoint-url https://127.0.0.1:18443 \
    --region us-east-1
```

You can also confirm the keyspaces exist directly in Cassandra:

```bash
docker exec cassandra cqlsh -u cassandra -p cassandra \
    -e "DESCRIBE KEYSPACES" | tr ' ' '\n' | grep '^extenddb'
```

## Stopping

```bash
# ExtendDB
./target/release/extenddb stop --config extenddb.toml

# Docker Cassandra
docker stop cassandra
```

## Cluster Deployment

For deployment concerns common to every backend (single-node vs separated
topologies, containers, the production checklist, systemd, multi-instance
limits), see the [deployment guide](manuals/11-deployment-guide.md). This
section covers only what is specific to Cassandra.

> **Not recommended for production.** As of October 2026 the Cassandra
> backend is experimental. It has known limitations: some multi-entity
> management operations are not atomic, and a few concurrency issues are still
> open (see Known Limitations below). Treat a Cassandra deployment as
> evaluation or pre-production, and test it against your own workload before you
> depend on it.

### Keyspace replication

Use a replication factor of 3 or more for a multi-node cluster. Pass it to
`init`, which creates the catalog keyspace and the default account's keyspace
with it and writes it to the config:

```bash
./target/release/extenddb init --backend cassandra \
    --cassandra-contact-points cass-1:9042 \
    --replication-factor 3 --datacenter datacenter1 \
    --config extenddb.toml
```

Keyspaces created later (one per new account) take the value from the config
when `serve` starts, except an account keyspace that `migrate --yes` creates
for an account whose CreateAccount stopped before its keyspace, which takes
the catalog keyspace's replication. Cassandra keeps a keyspace's replication
until an `ALTER KEYSPACE` changes it, so editing the config later changes only
the account keyspaces created afterwards. At start-up, `serve` logs a warning
for each of the deployment's keyspaces whose replication differs from the
config's `replication_factor` and `datacenter`. Either can be wrong. If the
keyspace is right, set `replication_factor` and `datacenter` in the config to
match it. If the config is right, change the keyspace in the order below for
its change. If the config's `datacenter` is not one of the cluster's, the
config is wrong: `serve` refuses to start, with an error that names the
cluster's datacenters. Fix the config, and do not alter the keyspaces.

The order of `ALTER KEYSPACE` and `nodetool repair` depends on the change. The
wrong order can lose writes that Cassandra acknowledged. Stop every ExtendDB
server of the deployment before the first step, and start them again after the
last.

| Change | Order |
|---|---|
| Raise the replication factor, same datacenter | `ALTER KEYSPACE`, then `nodetool repair -full` on each node (steps below) |
| Lower the replication factor, same datacenter | `nodetool repair -full` on each node, then `ALTER KEYSPACE`, then `nodetool cleanup` on each node |
| Change the strategy (for example `SimpleStrategy`) or the datacenter | Follow [Changing keyspace replication strategy](https://docs.datastax.com/en/cassandra-oss/3.0/cassandra/operations/opsChangeKSStrategy.html) in the Cassandra documentation. Do not move the replicas with one `ALTER KEYSPACE`. |

Cassandra's own `system_auth` keyspace, which holds the roles ExtendDB logs in
with, starts at `SimpleStrategy` with replication factor 1 whatever `init` is
given. To raise replication on a cluster, for `system_auth` after any `init` or for
the deployment's keyspaces after an `init` at replication factor 1:

1. Set `replication_factor` in `extenddb.toml` (example below), before you
   start `serve` or, if it is already running, restart it before you create
   accounts.
2. Raise the replication of the keyspaces that already exist: `system_auth`
   and every keyspace whose name starts with the keyspace prefix
   (`DESCRIBE KEYSPACES` lists them):

   ```sql
   ALTER KEYSPACE system_auth
     WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};
   ALTER KEYSPACE extenddb_catalog
     WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3};
   -- and the same for each extenddb_account_<id> keyspace
   ```

3. Run `nodetool repair -full` on each node.

Use a replication factor no larger than the number of nodes in the datacenter.
`init` does not check this. With fewer nodes, `init` stops after it creates
the catalog keyspace, because its reads and writes need a quorum of replicas:
it prints `Cannot achieve consistency level QUORUM`. A second `init` with the same
`--replication-factor` stops the same way. A second `init` with another
`--replication-factor` is refused, because the catalog keyspace already has
the first one. To recover, lower the catalog keyspace's replication factor with
`ALTER KEYSPACE` (as above, with a value no larger than the node count), or
remove the keyspace with `DROP KEYSPACE`, but only when it holds no data: no
table, or for the catalog keyspace no table but `settings`. Then run `init`
again.
Logins read `system_auth` at `QUORUM` for the default superuser, so a
`system_auth` replication factor above the node count makes those logins fail
with `Cannot achieve consistency level QUORUM`.

ExtendDB runs each read and write at `LOCAL_QUORUM` or `LOCAL_SERIAL`, so a
request needs a quorum of its keyspace's replicas in the datacenter to be up.
When fewer replicas are up, a request that fails on a read before it writes
answers HTTP 503 (`ServiceUnavailable`). A request that fails on a write, or on
a read after it wrote, answers HTTP 500 (`InternalServerError`), because the
write can have applied. The authorization reads and ListTables also answer
HTTP 500.
A replication factor of 3 keeps serving while one replica is down; a replication
factor of 2 or 1, requests will fail when any replica is down. Use a replication
factor of 3 on at least three nodes for any production deployment. For how Cassandra
counts a quorum, see
[Tunable Consistency](https://cassandra.apache.org/doc/4.1/cassandra/architecture/dynamo.html#tunable-consistency)
in the Cassandra documentation.

Run `extenddb backup migrate-legacy` only when every replica of every account
keyspace is up. It reads the backup data that older versions wrote at `ALL`, so
it fails when any replica is down, even with a replication factor of 3. See
[Migrating legacy backups into the store](manuals/14-backup-and-restore.md#migrating-legacy-backups-into-the-store).

Run the `extenddb encryption-key` commands only when every replica of the
catalog keyspace is up. They read the key rows at `ALL`, and they write the key
ring and the stored secrets at `ALL`. So they fail when any replica is down,
even with a replication factor of 3.

ExtendDB creates its keyspaces with `NetworkTopologyStrategy`, with
`replication_factor` replicas in `datacenter`. Use the name your cluster's
nodes report (`nodetool status` prints it); in the `ALTER KEYSPACE` statements
above, replace `datacenter1` with it.

ExtendDB supports one Cassandra datacenter. A keyspace that also replicates to
a second datacenter still works, but `serve` logs the start-up warning for it
at every start.

With a replication factor of 1, the catalog has one replica, so a restart of
that node stops every request to it. A running server renews its serving
registration every 5 s and keeps serving while renewals fail. It tries its
renewals for 30 s after the last one that succeeded, so it keeps serving
through an outage of 25 to 30 s, depending on when the outage starts. After
that, 30 to 35 s after its last successful renewal, it answers new requests
with `ServiceUnavailable`, stops its background workers, and tries to register
again every second for up to 30 s.

It registers again, starts its workers again and serves on only when the
Cassandra driver has reconnected to the node within that time. Otherwise it
stops with exit 1. Run the server under a supervisor that starts it again,
such as systemd or Kubernetes.

```toml
[storage.cassandra]
contact_points = ["cass-1:9042", "cass-2:9042", "cass-3:9042"]
username = "extenddb"
password = "<application-password>"
keyspace_prefix = "extenddb"
replication_factor = 3
datacenter = "datacenter1"   # the name nodetool status prints
max_connections = 10
```

### Authentication

Run the cluster with authentication enabled: `init` requires
`PasswordAuthenticator` or stronger, since it creates its application role with
a password. Give ExtendDB a dedicated application role rather than the
`cassandra` superuser, and supply its credentials through `username` and
`password`; both are required.

`CassandraAuthorizer` works: when the node's authorizer is not
`AllowAllAuthorizer`, `init` grants the application role SELECT, MODIFY, CREATE
and ALTER on the catalog keyspace, CREATE ON ALL KEYSPACES, and those four and
DROP on the default account's keyspace; a keyspace the role creates itself
(CreateAccount) needs no grant. Under `AllowAllAuthorizer` `init` grants
nothing, since that authorizer grants everything.

### Connection encryption

Without `[storage.cassandra.tls]` the server connects over plain TCP, and the
role's password and item data travel in clear text. With the section, `serve`,
`init` and the other commands that connect to the nodes (`migrate`,
`settings`, `verify`, `encryption-key`) connect over TLS. `init` takes the
section from the file that `--config <file> --overwrite` names, and writes it
back into the file it generates:

```toml
[storage.cassandra.tls]
# enabled = true                 # false keeps the section and connects in plaintext
ca_path = "/etc/extenddb/cassandra-ca.pem"
# server_name = "cassandra.example.internal"
# client_cert_path = "/etc/extenddb/cassandra-client.pem"
# client_key_path = "/etc/extenddb/cassandra-client-key.pem"
```

- `enabled` is `true` when the section is present. `enabled = false` keeps the
  section in the file and connects in plaintext.
- `ca_path` is a PEM bundle of the certificate authorities that signed the node
  certificates. Without it, the server checks the node certificates against the
  platform's root certificates, which works when the cluster's CA is installed
  there. A relative `ca_path`, `client_cert_path` or `client_key_path` is made
  absolute against the working directory when the config is read, after a
  leading `~` expands. Every command then reads the same file, whatever its
  working directory is later, and `init` writes the absolute path.
- `server_name` is the name every node certificate is checked against, a DNS
  name or an IP address. Without it, a node that the server reaches through a
  contact point given as a host name is checked against that name. Every other
  node is checked against the IP address the server connects to it at: a
  contact point given as an IP address, and the other nodes, which the driver
  discovers from the cluster. Issue each node a certificate with its IP address
  in its Subject Alternative Names, and the host name of its contact point if
  it has one, or give the certificates a name they share and set `server_name`
  to it.
- `client_cert_path` and `client_key_path` are a PEM client certificate and its
  PEM private key (PKCS#8, PKCS#1 or SEC1), for nodes with
  `require_client_auth: true`. Set both or neither. The server applies the
  owner, mode and ACL checks of the KEK file's rule to the key file, not its
  check of the parent directories. Root or the server's user owns the file, and
  other users have no access. Its group has access only when root
  owns the file and the group is the server's effective group: a Kubernetes
  Secret volume with `fsGroup` gives the file that owner and group, as the
  deployment guide's [Containerized](manuals/11-deployment-guide.md#containerized)
  section describes for the KEK file. The server refuses to start with any
  other key file, and the message names the fix.

The server always checks the node certificate and the server name, and
negotiates TLS 1.2 or 1.3. No setting turns a check off. Each key has an
environment form, `EXTENDDB__STORAGE__CASSANDRA__TLS__<KEY>`
([extenddb.toml: Static Configuration](manuals/05-admin-guide.md#extenddbtoml-static-configuration)
in the admin guide). `init` and `destroy` read the section from the config file
only, and refuse to start while one of these variables is set.

#### Writing the file for init

Without a config file, `init` connects with no TLS section, so a node that
requires TLS refuses it. Write the file by hand and run
`init --config <file> --overwrite`. `init` reads these keys from the file and
refuses a flag that gives another value:

- `contact_points`: required.
- `username` and `password`: the application role that `init` creates, or
  uses when it exists. Without them, `init` uses `extenddb` and
  `extenddb-local-dev`.
- `replication_factor`: without it, `init` uses 3. On a cluster with fewer
  than three nodes, `init` then fails with `Cannot achieve consistency level
  QUORUM` after it creates the role and the catalog keyspace, and it refuses
  `--replication-factor 1` because the value conflicts with the file.
- `datacenter`, when the nodes' datacenter is not `datacenter1`, and
  `keyspace_prefix`, when it is not `extenddb`.
- `[storage.cassandra.tls]`, with the keys above.

`init` writes the other sections of the file itself.

On the nodes, `client_encryption_options` in `cassandra.yaml` turns TLS on. With
`optional: true` a node accepts both TLS and plaintext connections on its native
transport port, which is how to move a running deployment: enable TLS on the
nodes with `optional: true`, set the section on every server, restart them, then
set `optional: false` on the nodes. Cassandra 4.1 reads PEM key material
through `org.apache.cassandra.security.PEMBasedSslContextFactory`:

```yaml
client_encryption_options:
  enabled: true
  optional: false
  keystore: /etc/cassandra/certs/node.pem        # PKCS#8 key, then the certificate chain
  truststore: /etc/cassandra/certs/ca.pem        # required with require_client_auth
  require_client_auth: false
  ssl_context_factory:
    class_name: org.apache.cassandra.security.PEMBasedSslContextFactory
```

### Known Limitations

Understand these before you evaluate a Cassandra deployment. They are why the
backend is experimental rather than production-ready.

- **Non-atomic management operations.** Some multi-entity management operations
  (for example across the IAM entities) are not all-or-nothing on Cassandra.
  Cassandra has no multi-row ACID transaction, and ExtendDB uses lightweight
  transactions (LWT) for referential integrity, preventing the use of logged
  batches for atomicity. A failure part-way through such an operation can leave
  partial state.
- **Open concurrency issues.** A small number of concurrency/race conditions
  are known (observed as intermittent integration-test failures) and are being
  worked. Under concurrent load, outcomes may occasionally diverge from
  DynamoDB semantics.
- **Single-datacenter writes per table.** Reads and writes use `LOCAL_QUORUM`,
  so a read sees each write that its datacenter acknowledged before the read
  started. Lightweight transactions use `LOCAL_SERIAL`, and are linearizable
  within one datacenter. Serve writes for a given table from one Cassandra
  datacenter.
- **One instance per catalog.** Running more than one ExtendDB instance against
  one catalog is not supported; see the deployment guide's
  [Multi-Instance Considerations](manuals/11-deployment-guide.md#multi-instance-considerations).
  Stream sequence numbers carry a node component derived from each instance's
  bind address and port, so two instances with the same bind address and port
  on different hosts would derive the same one.
- **TTL throughput.** The TTL sweeper is sized for roughly 1,000 expirations
  per table per minute; a table expiring faster accumulates backlog. Enable TTL
  before opening a table to writes, or quiesce it briefly while enable and
  backfill complete.
- **Clock synchronization.** Keep Cassandra coordinators and ExtendDB hosts
  time-synchronized; request batches use explicit timestamps.
- **Batch size threshold.** Cassandra refuses a logged batch that writes more
  than one partition once its data passes `batch_size_fail_threshold` in
  `cassandra.yaml`, 50 KiB by default. PutItem, UpdateItem, DeleteItem (and the
  BatchWriteItem, PartiQL and ImportTable writes that go through them), the TTL
  sweep, the GSI queue worker and restores keep each such batch at or under
  24,000 bytes and run a larger item's rows as several batches, so they work on
  the default. TransactWriteItems, PartiQL ExecuteTransaction and the GSI
  backfill of UpdateTable still send an item's index rows in one batch and fail
  past the threshold; a higher threshold lets them commit larger items. Below
  24,000 bytes, Cassandra can refuse a batch ExtendDB keeps within its budget,
  and the request answers `InternalServerError`. A failure between two of an
  item's batches leaves the item written with its later index rows and stream
  record missing; see [ADR-0033](adr/0033-cassandra-large-write-batches.md).
- **No vector search.** The Cassandra backend does not implement vector indexes
  or `SearchVectors`; every vector operation is refused.

If you do evaluate a deployment, monitor the TTL expiration backlog, Cassandra
LWT latency, and background-worker health. The design decisions and their
rationale are documented in the Cassandra ADRs (`docs/adr/0010` to `0021`).

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
