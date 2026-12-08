---
description: "Set up a single-node MongoDB replica set on a development machine for building and testing ExtendDB."
---

# Local MongoDB setup (development)

## Prerequisites

- MongoDB 7.0+ (for multi-document transactions)
- A replica set configuration (required even for single-node deployments)

## Installation

### macOS (Homebrew)

```bash
brew tap mongodb/brew
brew install mongodb-community@7.0
```

### Linux (Ubuntu/Debian)

```bash
curl -fsSL https://www.mongodb.org/static/pgp/server-7.0.asc | \
    sudo gpg -o /usr/share/keyrings/mongodb-server-7.0.gpg --dearmor
echo "deb [ signed-by=/usr/share/keyrings/mongodb-server-7.0.gpg ] \
    https://repo.mongodb.org/apt/ubuntu jammy/mongodb-org/7.0 multiverse" | \
    sudo tee /etc/apt/sources.list.d/mongodb-org-7.0.list
sudo apt-get update && sudo apt-get install -y mongodb-org
```

### Docker (recommended for development)

```bash
docker run -d --name extenddb-mongo \
    -p 127.0.0.1:27017:27017 \
    mongo:7 --replSet rs0
```

## Replica Set Initialization

MongoDB must run as a replica set for transactions and Change Streams.

### Single-node replica set (development)

```bash
# If using Docker:
docker exec extenddb-mongo mongosh --quiet --eval "rs.initiate()"

# If using a local install:
mongosh --eval "rs.initiate()"
```

Wait a few seconds for the replica set to elect a primary, then verify:

```bash
mongosh --eval "rs.status().ok"
# Should output: 1
```

### Homebrew (macOS) with replica set

Edit the MongoDB config to add replica set:

```bash
# Find the config file
brew --prefix mongodb-community@7.0
# Usually: /opt/homebrew/etc/mongod.conf
```

Add to `mongod.conf`:
```yaml
replication:
  replSetName: rs0
```

Restart and initiate:
```bash
brew services restart mongodb-community@7.0
mongosh --eval "rs.initiate()"
```

## Connection Details

| Setting | Value |
|---------|-------|
| Host | `localhost` |
| Port | `27017` |
| Replica set | `rs0` |
| Connection string | `mongodb://localhost:27017/?replicaSet=rs0` |

For the Docker container above, reached from the host, add `directConnection=true`,
because the replica set names its member by the container's hostname, which the
host cannot resolve:
```
mongodb://localhost:27017/?replicaSet=rs0&directConnection=true
```

## Building with MongoDB Support

The MongoDB backend is behind a feature flag. Backends are mutually exclusive
(a build enabling more than one is rejected at compile time), so disable the
default `postgres` feature:

```bash
cargo build --release --no-default-features --features mongodb
```

The binary is single-backend; to run PostgreSQL and MongoDB side by side, build
one binary per backend.

## Initializing ExtendDB with MongoDB

On MongoDB, `init` reads the connection string from `extenddb.toml`, so write
that file first, then run `init` with `--overwrite`, which regenerates the file
and keeps the connection string. The `umask 077` creates the file readable by
your user only, as `init` writes it:

```bash
(umask 077 && cat > extenddb.toml) <<'EOF'
[storage]
backend = "mongodb"

[storage.mongodb]
connection_string = "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
EOF
./target/release/extenddb init --backend mongodb --config extenddb.toml --overwrite
```

This creates:
- `extenddb_catalog` database (table metadata, IAM, settings)
- `extenddb_data` database (per-table item collections)
- Admin user credentials (printed to stdout)
- Self-signed TLS certificate at `~/.extenddb/tls/cert.pem`
- Config file `extenddb.toml`

The generated config will contain:
```toml
[storage]
backend = "mongodb"

[storage.mongodb]
connection_string = "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true"
```

## Starting the Server

```bash
./target/release/extenddb serve --config extenddb.toml
```

## Creating an Account for Your First Request

On MongoDB, `manage list-accounts` lists no account after `init`, because the
default account `init` writes has no 12-digit account ID. Create an account and
use its ID for the IAM user and access key. With the admin password in
`EXTENDDB_PASSWORD`:

```bash
ACCOUNT_ID=$(./target/release/extenddb manage --user admin \
    create-account --account-name dev | grep -o '[0-9]\{12\}' | head -n 1)
```

Then continue with `create-user`, `put-user-policy` and `create-access-key`
as in step 3 of [Make your first request](https://github.com/ExtendDB/extenddb/blob/main/README.md#make-your-first-request),
and configure the AWS CLI as in its step 4.

## Config Mapping

```toml
[storage]
backend = "mongodb"

[storage.mongodb]
connection_string = "mongodb://localhost:27017/?replicaSet=rs0"
# max_connections = 50
# max_catalog_connections = 20
```

`max_connections` limits data-operation connections. The catalog and
authentication clients share a separate pool controlled by
`max_catalog_connections`, so size that value for their combined management
and authorization concurrency.

Or via environment variable:
```bash
export EXTENDDB__STORAGE__MONGODB__CONNECTION_STRING="mongodb://localhost:27017/?replicaSet=rs0"
```

## Verifying the Connection

Run these after steps 3 and 4 of
[Make your first request](https://github.com/ExtendDB/extenddb/blob/main/README.md#make-your-first-request), which give
the AWS CLI an ExtendDB key and the certificate:

```bash
# Health check
curl --cacert ~/.extenddb/tls/cert.pem https://127.0.0.1:18443/health

# List tables (should return empty)
aws dynamodb list-tables \
    --endpoint-url https://127.0.0.1:18443 \
    --region us-east-1
```

## Differences from PostgreSQL Backend

- **Replica set required:** Even single-node MongoDB must be configured as a replica set.
- **DynamoDB Streams:** Inline record writes with atomic sequence numbers.
- **GSI propagation:** Synchronous inline updates during data operations.
- **Concurrency model:** Optimistic versioning with retry on conflict (vs row-level locking in PostgreSQL).

## Stopping

```bash
# ExtendDB
./target/release/extenddb stop --config extenddb.toml

# Docker MongoDB
docker stop extenddb-mongo

# Homebrew MongoDB
brew services stop mongodb-community@7.0
```

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
