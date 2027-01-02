---
description: "Build ExtendDB from source on Linux or macOS, start a database, initialize a deployment and run the server, with the steps for every backend."
---

# Install from source

A build from source gives you one binary for one storage backend. This page covers the whole path: installing the database, building, `extenddb init`, `extenddb serve`, and the smoke test. For a server in one command without a build, see [Getting started](start.md) (the development image) or [Docker Compose with PostgreSQL](local-dev-docker-compose.md).

## Prerequisites

- Rust 1.94.0 or newer (`rustup update`)
- A storage backend, one of: PostgreSQL 14 or newer, MongoDB 7.0 or newer running as a replica set, Apache Cassandra 4.1 or newer (see [Cassandra setup](cassandra-setup.md)), or SQLite, which needs nothing installed
- AWS CLI version 2, for the smoke test and the first requests
- Python 3.10 or newer, if you use the installer scripts (they create a virtual environment for the documentation build)

## Installer scripts

The repository ships one installer script per platform. Each needs the PostgreSQL client (`psql`), checks the other dependencies, builds the PostgreSQL binary, sets up a Python virtual environment for the documentation build, and renders the PDF documentation. The scripts report missing software and exit; they never install anything.

```bash
# Linux
scripts/install-linux.sh

# macOS
scripts/install-macos.sh
```

After a script completes, continue at [1. Install and start the database](#1-install-and-start-the-database) if PostgreSQL is not running yet, then at [3. Initialize the deployment](#3-initialize-the-deployment). For MongoDB, Cassandra or SQLite, follow steps 1 to 3 instead of the script.

## 1. Install and start the database

Skip this step for SQLite, or if your database is already running; continue at [2. Build ExtendDB](#2-build-extenddb).

### Install PostgreSQL

**Ubuntu or Debian**

```bash
sudo apt-get update
sudo apt-get install -y postgresql postgresql-client
sudo systemctl start postgresql
sudo systemctl enable postgresql
```

**Fedora or RHEL 9 and newer**

```bash
sudo dnf install -y postgresql-server postgresql
sudo postgresql-setup --initdb
sudo systemctl start postgresql
sudo systemctl enable postgresql
```

**Amazon Linux 2023**

```bash
sudo dnf install -y postgresql15-server postgresql15
sudo postgresql-setup --initdb
sudo systemctl start postgresql
sudo systemctl enable postgresql
```

**Amazon Linux 2**: install PostgreSQL 15 from the PGDG repository, after its two dependencies from the Amazon Linux 2 repositories, and run it as your own user with a data directory under your home:

```bash
sudo yum install -y libzstd libicu
sudo rpm -ivh --nodeps \
    https://download.postgresql.org/pub/repos/yum/reporpms/EL-7-x86_64/pgdg-redhat-repo-latest.noarch.rpm
sudo yum install -y --releasever=7 \
    --disablerepo="*" --enablerepo="pgdg15" \
    postgresql15-server postgresql15
/usr/pgsql-15/bin/initdb -D ~/pgdata --auth=trust --no-locale --encoding=UTF8
/usr/pgsql-15/bin/pg_ctl -D ~/pgdata -l ~/pgdata/server.log -o "-k /tmp" start
```

`-o "-k /tmp"` puts the server's socket in `/tmp`. The default socket directory, `/run/postgresql`, belongs to the `postgres` user, so a server run as your own user stops there on a `Permission denied` lock file.

**macOS (Homebrew)**

```bash
brew install postgresql@17
brew services start postgresql@17
export PATH="$(brew --prefix postgresql@17)/bin:$PATH"
```

The `postgresql@17` formula is keg-only, so its binaries (`pg_isready`, `psql`) are not on `PATH` until the export above or `brew link --overwrite postgresql@17`. On Homebrew the PostgreSQL superuser is your macOS user name, not `postgres`, with trust authentication over the local socket. The same is true of the Amazon Linux 2 setup above. To run the server without `brew services`, start it on the formula's data directory: `pg_ctl -D "$(brew --prefix)/var/postgresql@17" -l "$(brew --prefix)/var/postgresql@17/server.log" start` (`brew --prefix` is `/opt/homebrew` on Apple silicon).

Confirm the server accepts connections:

```bash
pg_isready
```

```
/var/run/postgresql:5432 - accepting connections
```

On macOS the socket directory shown is `/tmp`. For the Amazon Linux 2 setup, run `/usr/pgsql-15/bin/pg_isready -h /tmp`.

Vector indexes need the pgvector extension on the data database. `init` tries to create it and prints a notice when it is not installed; the server runs without it and refuses vector indexes until it is present.

### Install MongoDB

ExtendDB uses multi-document transactions, so MongoDB must run as a replica set, including a single node.

**Container**

```bash
docker run -d --name extenddb-mongo -p 127.0.0.1:27017:27017 mongo:7 --replSet rs0
docker exec extenddb-mongo mongosh --quiet --eval \
    'rs.initiate({_id: "rs0", members: [{_id: 0, host: "localhost:27017"}]})'
```

The member is named `localhost:27017`, the address the published port answers on, so `?replicaSet=rs0` finds the primary from the host. A bare `rs.initiate()` names the member after the container ID, which the host cannot resolve.

**Ubuntu or Debian**

```bash
curl -fsSL https://www.mongodb.org/static/pgp/server-7.0.asc | \
    sudo gpg -o /usr/share/keyrings/mongodb-server-7.0.gpg --dearmor
echo "deb [ signed-by=/usr/share/keyrings/mongodb-server-7.0.gpg ] \
    https://repo.mongodb.org/apt/ubuntu jammy/mongodb-org/7.0 multiverse" | \
    sudo tee /etc/apt/sources.list.d/mongodb-org-7.0.list
sudo apt-get update && sudo apt-get install -y mongodb-org
```

Add the replica set name to `/etc/mongod.conf`, restart `mongod`, then run `mongosh --eval "rs.initiate()"`:

```yaml
replication:
  replSetName: rs0
```

**macOS (Homebrew)**

```bash
brew tap mongodb/brew
brew install mongodb-community@7.0
```

Add the same `replication` block to the file that `brew --prefix mongodb-community@7.0` points at (`/opt/homebrew/etc/mongod.conf` on Apple silicon), then:

```bash
brew services restart mongodb-community@7.0
mongosh --eval "rs.initiate()"
```

Wait a few seconds for the primary election and confirm:

```bash
mongosh --eval "rs.status().ok"
```

```
1
```

### Install Cassandra

The test suite runs against the `cassandra:4.1` image with password authentication. A single node for development:

```bash
docker run -d --name extenddb-cassandra -p 127.0.0.1:9042:9042 \
    -e CASSANDRA_CLUSTER_NAME=extenddb -e HEAP_NEWSIZE=128M -e MAX_HEAP_SIZE=1024M \
    cassandra:4.1
```

Cassandra takes a minute or more to start. It is ready when this returns the version:

```bash
docker exec extenddb-cassandra cqlsh -e 'SELECT release_version FROM system.local'
```

`extenddb init` creates an application role with a password, which the image's default `AllowAllAuthenticator` rejects (`CassandraRoleManager doesn't support PASSWORD`). Switch the node to `PasswordAuthenticator` and restart it; the `cassandra` superuser with password `cassandra` then exists:

```bash
docker exec extenddb-cassandra sed -i \
    's/^authenticator: .*/authenticator: PasswordAuthenticator/' /etc/cassandra/cassandra.yaml
docker restart extenddb-cassandra
```

It is ready again when this returns the version (about 15 seconds):

```bash
docker exec extenddb-cassandra cqlsh -u cassandra -p cassandra \
    -e 'SELECT release_version FROM system.local'
```

## 2. Build ExtendDB

```bash
git clone https://github.com/ExtendDB/extenddb.git
cd extenddb
```

```bash
# PostgreSQL (the default feature)
cargo build --release

# MongoDB
cargo build --release --no-default-features --features mongodb

# Cassandra
cargo build --release --no-default-features --features cassandra

# SQLite
cargo build --release --no-default-features --features sqlite
```

The backend features are mutually exclusive: a build that enables more than one is rejected at compile time, and each build produces a single-backend binary at `target/release/extenddb`. To run two backends side by side, build one binary per backend.

Check the build:

```bash
./target/release/extenddb version
```

<!-- x-release-please-start-version -->
```
extenddb 1.3.0
catalog migration 17 (postgres)
commit ceb6a63a
built 2026-10-24T08:37:05Z
test-hooks disabled
```
<!-- x-release-please-end -->

`extenddb -V` prints the same.

## 3. Initialize the deployment

`extenddb init` creates the application database user, the catalog and data databases, applies the schema migrations, generates an AES-256-GCM key for access key storage, creates a default account and an `admin` user, generates a self-signed TLS certificate at `~/.extenddb/tls/`, and writes `extenddb.toml`. For PostgreSQL, Cassandra and SQLite, `init` writes the whole file: do not write one by hand first. MongoDB is the exception, below.

`init` connects as a database administrator to create the databases. Which flags you pass depends on the backend and on who that administrator is.

### Initialize on PostgreSQL

On a system PostgreSQL (Ubuntu, Debian, Fedora, RHEL, Amazon Linux 2023) the administrator is `postgres`. It has no password, and the packages let it in only over the local socket as the `postgres` operating system user. Give it a password. On Fedora, RHEL and Amazon Linux 2023, also switch TCP connections from `ident` to password authentication; Ubuntu and Debian already use `scram-sha-256` for TCP.

```bash
sudo -u postgres psql -c "ALTER ROLE postgres PASSWORD '<admin password>'"

# Fedora, RHEL and Amazon Linux 2023 only
sudo sed -i 's/^\(host .*\)ident$/\1scram-sha-256/' /var/lib/pgsql/data/pg_hba.conf
sudo systemctl reload postgresql
```

```bash
export EXTENDDB_PG_PASSWORD='<admin password>'
./target/release/extenddb init --pg-user postgres
```

Where PostgreSQL runs as your own user (Homebrew on macOS, the Amazon Linux 2 setup above), omit `--pg-user`; it defaults to your user name:

```bash
./target/release/extenddb init
```

For a remote server or Amazon Aurora, give the host and the administrator password. Put the password in `EXTENDDB_PG_PASSWORD` rather than on the command line:

```bash
export EXTENDDB_PG_PASSWORD='<admin password>'
./target/release/extenddb init \
    --pg-host my-cluster.cluster-xxxx.us-east-1.rds.amazonaws.com \
    --pg-user postgres
```

Without a password `init` connects with peer or ident authentication, which works only over a local Unix socket and only for a role named after your operating system user. To use a socket, pass the socket directory to `--pg-host` as an absolute path (`--pg-host /var/run/postgresql`).

### Initialize on MongoDB

The MongoDB build reads the connection string from the config file, so write a two-section `extenddb.toml` first and let `init` complete it. The `umask 077` creates the file readable by your user only, as `init` writes it:

```bash
(umask 077 && cat > extenddb.toml) <<'EOF'
[storage]
backend = "mongodb"

[storage.mongodb]
connection_string = "mongodb://localhost:27017/?replicaSet=rs0"
EOF

./target/release/extenddb init --backend mongodb --config extenddb.toml --overwrite
```

`--overwrite` lets `init` replace the seed file with the full config; without it `init` exits because the file exists. The databases are `extenddb_catalog` and `extenddb_data`; the MongoDB build does not take `--data-db` or `--catalog-db`. For a container on another port use `mongodb://localhost:27018/?replicaSet=rs0&directConnection=true`.

### Initialize on Cassandra

The Cassandra backend is experimental; see [Cassandra setup](cassandra-setup.md) for its current limitations and the full walkthrough.

```bash
export EXTENDDB_CASSANDRA_PASSWORD=cassandra
./target/release/extenddb init --backend cassandra \
    --cassandra-contact-points 127.0.0.1:9042 \
    --cassandra-user cassandra
```

The node must run `PasswordAuthenticator`. `init` always creates its application role with a password, so it fails against a stock node using the default `AllowAllAuthenticator`; there is no credential-free path.

`init` connects as the superuser named by `--cassandra-user`, creates the `extenddb` application role, the catalog keyspace and one keyspace for the default account (further accounts get their own on demand), and writes `[storage.cassandra]` with the contact points, the application role, `keyspace_prefix = "extenddb"` and `replication_factor = 1`:

```toml
[storage.cassandra]
contact_points = ["127.0.0.1:9042"]
username = <extenddb-user>      # From extenddb init args
password = <extenddb-pass>      # From extenddb init args
keyspace_prefix = "extenddb"
replication_factor = 1           # From --replication-factor (default 1)
datacenter = "datacenter1"       # From --datacenter (default datacenter1)
max_connections = 10
```

To override a default, pass the matching flag at init time:

- `--cassandra-contact-points host1:9042,host2:9042`: one or more contact points for a remote or multi-node cluster.
- `--cassandra-user` and `--cassandra-pass`: the superuser credentials `init` uses to create the keyspaces and the application role. The password can come from `EXTENDDB_CASSANDRA_PASSWORD` instead of the flag, as in the example above; without `--cassandra-user`, `init` connects as `$USER`, or as `cassandra` when `USER` is not set.
- `--extenddb-user` and `--extenddb-pass`: override the application role's name and password (default `extenddb` / `extenddb-local-dev`).
- `--keyspace-prefix myapp`: a different keyspace prefix, so one cluster can host more than one deployment.
- `--replication-factor 3`: the replication factor of the keyspaces (default `1`, for a single node). Use 3 or more for a multi-node cluster.
- `--datacenter dc1`: the datacenter the keyspaces replicate in (default `datacenter1`); use the name `nodetool status` prints.

For replication strategy, datacenter topology, authentication, authorization, and the fact that connections are unencrypted, see [Cassandra setup](cassandra-setup.md).

### Initialize on SQLite

```bash
./target/release/extenddb init --backend sqlite --sqlite-path extenddb.sqlite
```

The path is written into the generated config under `[storage.sqlite].path`, so `serve` finds it without further flags. `:memory:` gives an ephemeral database that is discarded on shutdown. At serve time the environment variable `EXTENDDB__STORAGE__SQLITE__PATH` overrides the config.

### Options

What `init` prints, abridged (the full output also names the certificate files it generated, lists every applied migration and, when the rendered documentation is absent, says that `/console/docs` is disabled):

```
=== extenddb init (backend: postgres) ===
--- Ensuring application user 'extenddb' exists...
    Created user 'extenddb'.
--- Creating database 'extenddb_catalog'...
    Created.
--- Creating database 'extenddb'...
    Created.
--- Creating the catalog through its migrations...
    Applied migration 1 baseline in extenddb_catalog
    Applied migration 1 baseline in extenddb
    ...
    Applied migration 11 attribute_name_escape in extenddb
    Recorded migration 12 unique_access_key_ids in extenddb_catalog as not applicable
    Applied migration 13 escape_control_chars in extenddb_catalog
    Applied migration 13 escape_control_chars in extenddb
    Recorded migration 14 principal_creation_seconds in extenddb_catalog as not applicable
    Applied migration 15 table_class_updates in extenddb_catalog
    Recorded migration 16 idempotency_token_ttl in extenddb_catalog as not applicable
    Recorded migration 17 login_attempts_by_source in extenddb_catalog as not applicable
--- Generating AES-256-GCM encryption key...
    Encryption key stored.
--- Creating default account '123456789012'...
    Account ID: 123456789012
--- Creating admin user 'admin'...
--- Recording data database connection in catalog...

  Admin credentials (shown once, save them now)
  Username: admin
  Password: <generated>

--- Generating extenddb.toml...
    Created extenddb.toml

=== extenddb init complete ===
Start the server with: extenddb serve --config extenddb.toml
```

Save the admin password: it is shown once and cannot be retrieved. The PostgreSQL `init` also prints the default account's ID, the account you create IAM users in. On PostgreSQL, SQLite and Cassandra, `manage list-accounts` prints it ([6. Smoke test](#6-smoke-test)). On MongoDB the account that `init` creates is not listed, and the server refuses access keys made under it, because its document has no `account_id` field ([#643](https://github.com/ExtendDB/extenddb/issues/643)); create an account to work in and use the `account_id` it prints:

```bash
export EXTENDDB_PASSWORD='<admin password>'
./target/release/extenddb manage --user admin create-account --account-name dev
```

`init` refuses to run when the catalog or data database already exists. To start over, run `extenddb destroy --config extenddb.toml --yes` with the same `--pg-user` or `--cassandra-user` as `init` first (see [Tear down](#tear-down)). It also refuses to overwrite an existing `extenddb.toml` unless `--overwrite` is given (`Error: Config file "extenddb.toml" already exists. Use --overwrite to delete and regenerate it.`, exit 255); with `--overwrite` it loads the PostgreSQL connection defaults from the existing file and writes a new one. On Cassandra, `init` aborts if the catalog is already initialized. If an earlier `init` stopped partway, `init` finishes it, when its `--replication-factor` and `--datacenter` match the ones the earlier `init` used. If `init` stops because its `--replication-factor` is larger than the number of nodes, an `init` with the same `--replication-factor` stops the same way. To go on, see [Keyspace replication](cassandra-setup.md#keyspace-replication).

| Flag | What it does |
|---|---|
| `--data-db <name>` | Data database name (default: the catalog's name without `_catalog`, `extenddb` for the default catalog); PostgreSQL |
| `--catalog-db <name>` | Catalog database name (default `extenddb_catalog`, or the config file's); PostgreSQL |
| `--extenddb-user <name>` | The application database user `init` creates (default `extenddb`); PostgreSQL and Cassandra |
| `--extenddb-pass <password>` | That user's password (default `extenddb-local-dev`, or `EXTENDDB_APP_PASSWORD`); PostgreSQL and Cassandra |
| `--pg-host <host>`, `--pg-port <port>` | PostgreSQL host (or absolute socket directory) and port |
| `--bind-addr <addr>` | Address the server binds to; also added to the certificate's Subject Alternative Names |
| `--tls-san <name>` | Another name or address for the certificate, repeatable (for example an in-cluster service name) |
| `--config <path>` | Where to write the config file (default `extenddb.toml`) |

If the certificate files already exist at `~/.extenddb/tls/`, `init` keeps them. To regenerate with different names, delete `cert.pem` and `key.pem` there and run `init` again with the `--bind-addr` and `--tls-san` values the clients will use; every address in a client's endpoint URL must be a SAN or TLS verification fails. To make a certificate yourself instead:

```bash
mkdir -p ~/.extenddb/tls
openssl req -x509 -newkey rsa:2048 -nodes \
  -keyout ~/.extenddb/tls/key.pem \
  -out ~/.extenddb/tls/cert.pem \
  -days 3650 \
  -subj "/CN=extenddb self-signed/O=extenddb" \
  -addext "subjectAltName=DNS:localhost,IP:127.0.0.1,DNS:myhost.example.com,IP:10.0.1.5"
chmod 600 ~/.extenddb/tls/key.pem
```

## 4. Verify the deployment

```bash
./target/release/extenddb verify --config extenddb.toml
```

```
=== extenddb verify ===
Config:           extenddb.toml
Catalog database: extenddb_catalog

--- Checking catalog migrations...
  OK: Current: the catalog is at migration 17
--- Checking catalog connection...
  OK: Connected to catalog.
--- Checking data database...
  OK: Connected to data database 'extenddb'.
--- Enumerating tables...
  Tables: 0
  Indexes: 0

=== HEALTHY: All checks passed ===
```

## 5. Start the server

```bash
./target/release/extenddb serve --config extenddb.toml
```

The banner follows an ASCII wordmark:

<!-- x-release-please-start-version -->
```
extenddb 1.3.0 (catalog migration 17) starting on 127.0.0.1:18443
  storage: postgres (postgresql://extenddb:***@localhost:5432/extenddb_catalog)
  backup store: none ([backup.store] is absent); CreateBackup writes in-catalog backups
```
<!-- x-release-please-end -->

It then prints:

```
extenddb server started (pid 8644, 127.0.0.1:18443)
```

The server runs as a daemon and logs to syslog. The banner says "starting": the socket accepts connections a moment later.

```bash
./target/release/extenddb status --config extenddb.toml
```

```
extenddb is running on port 18443 (pid 8644)
```

Read the logs:

```bash
# Linux
journalctl -t extenddb -f

# macOS
log stream --predicate 'processImagePath ENDSWITH "extenddb"' --level info
```

Stop it:

```bash
./target/release/extenddb stop --config extenddb.toml
```

```
extenddb stopped (pid 8644)
```

[Administration](manuals/05-admin-guide.md) covers the server lifecycle, the configuration file, runtime settings and monitoring.

## 6. Smoke test

The health endpoint needs no credential:

```bash
curl --cacert ~/.extenddb/tls/cert.pem https://127.0.0.1:18443/health
```

```json
{"components":{},"status":"healthy"}
```

That is the body of a PostgreSQL build. A SQLite build has a default backup store, `backups/` beside its database file, and its body names that store: `{"components":{"backup_store":{"kind":"filesystem","status":"healthy"}},"status":"healthy"}`.

Every DynamoDB request must be signed with an access key, so create an IAM user in the default account and give it a policy and a key. `extenddb manage` reads the server endpoint from `extenddb.toml` in the current directory; `--endpoint host:port` overrides it. Use the admin password that `init` printed. Put it in `EXTENDDB_PASSWORD`: `--password` works too, but the command then warns that the password is visible in process listings and shell history. The account ID is the `account_id` that `list-accounts` prints:

```bash
export EXTENDDB_PASSWORD='<admin password>'
./target/release/extenddb manage --user admin list-accounts
```

```json
[
  {
    "account_id": "123456789012",
    "account_name": "default",
    "created_at": "2026-11-25T11:49:45.772244Z"
  }
]
```

```bash
./target/release/extenddb manage --user admin \
    create-user --account-id <account-id> \
    --user-name alice --user-password '<console password>'

./target/release/extenddb manage --user admin \
    put-user-policy --account-id <account-id> --user-name alice \
    --policy-name FullAccess \
    --policy-document '{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dynamodb:*","Resource":"*"}]}'

EXTENDDB_PASSWORD='<console password>' ./target/release/extenddb manage --user <account-id>/alice \
    create-access-key
```

```json
{
  "access_key_id": "AKIAEXTENDDB...",
  "secret_access_key": "..."
}
```

The secret is shown once. Point the AWS CLI at the server and list tables. Set both region variables: an `AWS_REGION` already set in your shell would otherwise win over `AWS_DEFAULT_REGION`, and the request would fail with `InvalidSignatureException`.

```bash
export AWS_CA_BUNDLE=~/.extenddb/tls/cert.pem
export AWS_ENDPOINT_URL_DYNAMODB=https://127.0.0.1:18443
export AWS_DEFAULT_REGION=us-east-1
export AWS_REGION=us-east-1
export AWS_ACCESS_KEY_ID=<access_key_id>
export AWS_SECRET_ACCESS_KEY=<secret_access_key>
aws dynamodb list-tables
```

```json
{
    "TableNames": []
}
```

The management console is at `https://127.0.0.1:18443/console/`; log in as `admin` with the password `init` printed, or as `<account-id>/alice` with the console password.

The server is ready. [First requests](first-requests.md) walks through tables, items, batches, transactions and streams from here, and the [usage guide](manuals/03-usage-guide.md) has the SDK configuration for Java, Rust, JavaScript and Python.

## Upgrading after a `git pull`

When the new binary carries catalog migrations the deployment has not applied, `serve` and `verify` exit 3 and name the pending migrations. A daemon `serve` reads the catalog before it forks, so the shell gets the same exit code and message as from `serve --foreground`. Stop the server before you migrate: `migrate --yes` waits up to 60 seconds (`--lock-timeout`) for a server of release 0.1.15 or later to stop and then exits 6, and it does not detect a server of an earlier release.

```bash
./target/release/extenddb stop --config extenddb.toml
cargo build --release
./target/release/extenddb migrate --config extenddb.toml
./target/release/extenddb migrate --config extenddb.toml --yes
./target/release/extenddb serve --config extenddb.toml
```

The first `migrate` prints what is pending and changes nothing (exit status 3 when work is pending); the second applies it. Table data is not touched. The [upgrade manual](manuals/07-upgrade-manual.md) has the backup step, the rollback procedure and the per-release behavior changes.

## Tear down

Stop the server, then drop the databases.

```bash
./target/release/extenddb stop --config extenddb.toml
./target/release/extenddb destroy --config extenddb.toml --yes --pg-user postgres
```

On PostgreSQL, `destroy` connects as the same administrator `init` used: pass the same `--pg-user`, with `EXTENDDB_PG_PASSWORD` set, and omit `--pg-user` where PostgreSQL runs as your own user. It drops both databases; the `extenddb` application role, `extenddb.toml` and the certificate under `~/.extenddb/tls/` are left in place and a later `init` reuses them. On MongoDB it drops the two databases through the configured connection string. On SQLite it removes the database file and its `-wal` and `-shm` files. It leaves the `.lock` file and the default backup store directory `backups/` beside them. Remove `backups/` too before a new `init`; otherwise the new server reports that store as owned by another catalog (see the [backup store section](manuals/05-admin-guide.md#backup-store-and-the-extenddb-backup-commands) of the administration guide). `--yes` is required; there is no interactive prompt.

On Cassandra, `destroy` connects as the same administrator `init` used: pass the same `--cassandra-user`, with `EXTENDDB_CASSANDRA_PASSWORD` set (or `--cassandra-pass`). It drops the catalog keyspace and the account keyspaces. The `extenddb` application role is left in place, and a later `init` reuses it; drop it with `cqlsh` when it is no longer needed:

```bash
EXTENDDB_CASSANDRA_PASSWORD=cassandra ./target/release/extenddb destroy --config extenddb.toml --yes --cassandra-user cassandra
docker exec extenddb-cassandra cqlsh -u cassandra -p cassandra -e "DROP ROLE extenddb;"
```

Stop the database you started in step 1: `docker stop extenddb-mongo extenddb-cassandra` for the containers, `brew services stop postgresql@17` or `brew services stop mongodb-community@7.0` on macOS, `sudo systemctl stop postgresql` or `sudo systemctl stop mongod` on Linux.

## Linux and macOS differences

| Item | Linux | macOS (Homebrew) |
|---|---|---|
| PostgreSQL administrator | `postgres` (pass `--pg-user postgres`) | your user name (omit `--pg-user`) |
| Service manager | `systemctl` or `pg_ctl` | `brew services` or `pg_ctl` |
| Syslog reader | `journalctl -t extenddb` | `log stream --predicate 'processImagePath ENDSWITH "extenddb"'` |
| Socket directory in `pg_isready` | `/var/run/postgresql` | `/tmp` |

## Troubleshooting

| Symptom | Fix |
|---|---|
| `connection refused` on port 18443 | The server is not running: `./target/release/extenddb serve --config extenddb.toml` |
| `serve` exits 3 and names pending catalog migrations | Stop any running server, then `./target/release/extenddb migrate --config extenddb.toml --yes`, then start the server |
| `role "postgres" does not exist` | PostgreSQL runs as your user: omit `--pg-user` |
| `password authentication failed for user "postgres"` or `Peer authentication failed for user "postgres"` | Give the `postgres` role a password and pass it in `EXTENDDB_PG_PASSWORD` ([Initialize on PostgreSQL](#initialize-on-postgresql)) |
| `Ident authentication failed for user "postgres"` | The same, and switch the `host` lines of `pg_hba.conf` from `ident` to `scram-sha-256` as [Initialize on PostgreSQL](#initialize-on-postgresql) shows |
| `Database '<name>' already exists` from `init` | `./target/release/extenddb destroy --config extenddb.toml --yes`, with the same `--pg-user` or `--cassandra-user` as `init`, then `init` again |
| `destroy` exits 1 after about 5 s with `database "extenddb" is being accessed by other users` | A server or another client still has a session on the database. Stop the server (`./target/release/extenddb stop --config extenddb.toml`) and close the other sessions, then run `destroy` again |
| `UnrecognizedClientException` from the AWS CLI | The access key ID is unknown or inactive. Or the request carries a session token with a long-term key, or its date is more than 15 minutes from the server's clock. Check the ID `create-access-key` returned, remove any session token (such as `AWS_SESSION_TOKEN`) from the client's credentials, and check the client's clock |
| `InvalidSignatureException` from the AWS CLI | The secret does not match the access key ID, or the client signs for another region than the server's `[server] region` |
| `AccessDeniedException` | The user's policy does not allow the operation |
| `ResourceNotFoundException` right after `create-table` | The table is still `CREATING`; `aws dynamodb wait table-exists --table-name <name>` |

[Troubleshooting](troubleshooting.md) lists every startup, stop and runtime error message with its cause.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
