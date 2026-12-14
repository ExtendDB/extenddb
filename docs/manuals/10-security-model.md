---
description: "The threat model, SigV4 authentication, IAM policy evaluation, TLS, console security and input validation."
---

# Security Model

> See [NOTICE](https://github.com/ExtendDB/extenddb/blob/main/docs/NOTICE.md) for important disclaimers.

This document describes the security architecture of ExtendDB, including the threat model, authentication and authorization mechanisms, transport security, and operational security controls.

## Threat Model

### What ExtendDB Protects

- **Data confidentiality**: Items stored in DynamoDB tables are accessible only to authenticated and authorized principals.
- **Data integrity**: Write operations are atomic (including stream records, index updates, and side effects). Concurrent writes serialize on PostgreSQL row locks.
- **Access control**: IAM policies enforce least-privilege access. Explicit Deny always takes precedence.
- **Credential security**: Access key secrets are encrypted at rest (AES-256-GCM). Console passwords are hashed (bcrypt).
- **Transport security**: TLS encrypts data in transit between clients and ExtendDB. TLS is mandatory: the server refuses to start without it.

### Trust Boundaries

1. **Client ↔ ExtendDB**: Untrusted. All input is validated. SigV4 signatures are verified. IAM policies are evaluated.
2. **ExtendDB ↔ PostgreSQL**: Trusted network. The PostgreSQL connection string contains credentials. Use TLS for the PostgreSQL connection in production (`sslmode=require` in the connection string).
3. **Admin ↔ Management API/Console**: Authenticated via admin credentials or IAM user credentials. CSRF tokens protect the web console.
4. **Catalog database contents**: Credential-equivalent in the default configuration. Without `[auth.encryption] key_file`, the AES-256-GCM key that encrypts access key secrets (the catalog key) lives in the catalog `settings` table alongside the ciphertext it protects, so read access to the catalog database yields every stored access key secret. With `key_file` set, the catalog holds only the data encryption key (DEK) wrapped under a key-encryption key (KEK) kept in a file on the server host, so a reader of the catalog or of a catalog copy gets no stored secret unless they also hold the KEK, or the copy predates the switch to the KEK file. On PostgreSQL the same table holds `data_database_connection_string`, the login for the data database; the console, the management API and the `settings` CLI mask it, and without `key_file` a reader of the catalog database gets it in full. After the switch that row is encrypted under the DEK as well. Treat catalog read access, and any catalog backup taken without a KEK file, as equivalent to holding those credentials. See [Credential Storage](#credential-storage) and [Attackers and what each gets](#attackers-and-what-each-gets).
5. **Server host**: Credential-equivalent as well. `extenddb.toml` holds the catalog connection string. A running server keeps the key that opens stored secrets (the catalog key or the DEK) and one SigV4 signing key per access key and scope date in the locked key store, memory that stays out of swap and out of core dumps; it holds no plaintext secret outside the moment of a cache miss. Read access to the config file yields the catalog login. Root on the host can read the server's memory and therefore the DEK, under every delivery route of the KEK file.

### Out of Scope

- **PostgreSQL security**: ExtendDB relies on PostgreSQL access controls and network security. Securing the PostgreSQL instance (firewall rules, TLS, authentication) is the operator's responsibility.
- **Operating system security**: File permissions on `extenddb.toml`, TLS keys, and the PID file are the operator's responsibility. The server sets the modes of the export files and of the import and export directories it creates ([Import and Export Files](#import-and-export-files)). With the SQLite backend, ExtendDB creates the database file with mode 0600. `init`, `migrate --yes`, `serve`, `settings`, `verify`, `destroy`, the `encryption-key` commands and the `backup` commands set the database file and its `-wal`, `-shm` and `-journal` files to 0600 if they are wider. If a mode cannot be set, `destroy` continues and the other commands fail (see `cannot set the mode of SQLite file` in `docs/troubleshooting.md`).
- **Key management**: ExtendDB generates the credential encryption key locally. By default it stores that key unwrapped in the catalog database. With `[auth.encryption] key_file` set, it keeps the key-encryption key in a file outside the catalog, which any tool that delivers a secret to a service as a file can hold: systemd credentials sealed to a Trusted Platform Module (TPM), a Kubernetes Secret volume, a Docker swarm or Podman secret (the admin guide's [Encryption Key](05-admin-guide.md#encryption-key) section). ExtendDB does not use a network key service, and it has no hardware key source of its own in this release: root on the running host can read the KEK file through every delivery route and the DEK from the server's memory. Deployments that must keep the key from root need protection below ExtendDB, for example an encrypted volume or a managed database with a customer-managed KMS key.

### Attackers and what each gets

The table gives, for each attacker, what a deployment on the catalog key (the default) exposes and what one on a KEK file exposes.

| Attacker | Catalog key (the default) | KEK file (`key_file` set) |
|---|---|---|
| A reader of a catalog copy | Every stored secret, because the copy holds the catalog key | No secret, unless the copy predates the switch to the KEK file (it holds the catalog key) or the reader also holds the KEK. A physical copy of PostgreSQL, MongoDB or Cassandra taken after the switch can still hold the deleted `encryption_key` row: a write-ahead log archive, an SSTable before compaction, an oplog entry. [Backups](#backup-and-recovery) says what to do about that |
| A reader of the server's memory (heap leak, core dump, swap) | The key that opens stored secrets, and the signing keys valid for one scope date, in locked pages that core dumps exclude. No plaintext secret outside the moment of a cache miss | The same, with the DEK as the key |
| Root on the running host | The catalog key and every secret | The DEK, under every delivery route |
| A catalog writer | Admin control, with no key (below) | The same |

A catalog writer, anyone who can write rows into the catalog database without an ExtendDB server, is out of scope. With no key at all, a writer can replace an admin's or an IAM user's password hash and take that user's control, write any policy document or role trust policy, and deny service by deleting or replacing the key rows. Encryption cannot protect against any of these. Each stored secret written under a DEK is bound to its row through the additional authenticated data (AAD) of AES-GCM (the catalog id, the table, the access key ID, the account, the user or role name, the session name and the expiry), so a writer who holds no key cannot reassign a secret to another principal, extend a session, or carry a secret into another deployment. A catalog key row that a writer inserts after the switch stops the server and is never taken as an old key by the commands the server's messages name.

Some plaintext stays in memory as today: the TLS private key inside rustls, the database passwords in the configuration and in the connection pools, and the console session tokens. The response of one CreateAccessKey or AssumeRole request holds a secret for the life of that request. The catalog keeps each session token in plaintext as the primary key of `iam_sessions`.

## Authentication

### Builtin IAM (`auth.provider = "builtin"`)

ExtendDB uses SigV4 signature verification with a local credential store and IAM policy engine. This is the only supported authentication mode; the server refuses to start without it. The `auth.provider` setting defaults to `"builtin"`. Setting it to `"none"` causes a startup error.

#### SigV4 Verification

The steps run in this order; every rejection is HTTP 400.

1. Extract the `Authorization` header (AWS4-HMAC-SHA256 scheme); absent: `MissingAuthenticationTokenException`
2. Parse credential scope, signed headers, and signature; malformed: `IncompleteSignatureException`. A request with more than one `host` or `authorization` header is refused before this point with a plain 400, as the service's front end does
3. Check `X-Amz-Date` against the server clock: more than 15 minutes of skew is `UnrecognizedClientException` (signature expired)
4. Check the credential scope: the region must be this server's `[server] region` and the service must be `dynamodb`; otherwise `InvalidSignatureException` carrying one sentence per failing part, region first, as the service reports it. The scope date must also be the `YYYYMMDD` prefix of `X-Amz-Date`, and its sentence comes after the region and service sentences
5. Look up the access key in the credential store (through the credential cache, see below); unknown: `UnrecognizedClientException`. The lookup also checks the session expiry of a temporary key, and refuses an expired session at once with `ExpiredTokenException`, before the signature check. It also reads whether the key is active, and step 9 applies that decision
6. Compare the session token: a temporary key must present its stored token, and a long-term key must present none; the decision is applied at step 9
7. Reconstruct the canonical request and the string-to-sign. `host` must be among the signed headers. Repeated headers contribute their values comma-joined. The hashed-payload line is the SHA-256 of the body the server received; a client-supplied `x-amz-content-sha256` header is not used for it, so a request whose body was altered after signing, or signed with a literal such as `UNSIGNED-PAYLOAD`, fails at step 8
8. Derive the signing key (HMAC-SHA256 chain over date, region, service, "aws4_request") and compare the computed signature with the provided one in constant time; mismatch: `InvalidSignatureException`
9. Apply the deferred decisions from steps 5 and 6, after the signature check so that failure paths take the same time: an inactive key or a wrong or missing token is `UnrecognizedClientException`

A request body's JSON syntax is checked before authentication at every nesting depth (the service does the same). A body that fails the check returns `SerializationException` whatever the signature. In a body nested deeper than 127 levels, the syntax check reads only the first JSON value. It follows the service in four places. It does not check UTF-8 or surrogate escapes in strings. It reads a number as `-` or a digit and any run of digits, `+`, `-`, `.`, `e` and `E` after it. It takes any byte from `0` to `g` (0x30 to 0x67) as one of the four after `\u`. It skips NUL, vertical tab and form feed between tokens. So bytes after that value, an invalid UTF-8 byte and a lone surrogate escape reach authentication. So do a number such as `01`, `1.`, `1e` or `-`, an escape such as `\u12G4`, and one of those three bytes between tokens. The parse after authentication reads a number written with leading zeros, such as `01`, as the decimal number its digits spell. It reads `1.` as 1 and `-` as 0. It refuses the others. A body nested deeper than 127 levels is parsed only after authentication, so an unauthenticated request never makes a worker thread recurse past that depth. Headers not named in `SignedHeaders` do not take part in verification; the service behaves the same way, and clients sign every `x-amz-*` header they send.

A body of zero bytes is the one exception to the check. It goes to authentication first, as on the service, and the parse refuses it after that.

#### Credential Types

| Prefix | Type | Lifetime |
|--------|------|----------|
| `AKIAEXTENDDB` | Long-term access key | Until deleted |
| `ASIAEXTENDDB` | Temporary (AssumeRole) | Configurable, default 1 hour |

#### Credential Storage

- Secret keys encrypted with AES-256-GCM. The key that encrypts them depends on `[auth.encryption] key_file`:
    - Not set (the default): the catalog key, generated during `extenddb init` and stored unwrapped in the catalog `settings` table, under the key `encryption_key`. The additional authenticated data (AAD) of each secret is its access key ID.
    - Set: the data encryption key (DEK), a 32-byte key that the catalog holds wrapped under the key-encryption key (KEK) in that file, in the `settings` row `encryption_key_ring`. The ring also records the KEK's id (an HMAC of the KEK, which identifies it without revealing it) and the state of an unfinished switch or rotation. The AAD of each secret binds it to its row (catalog id, table, access key ID, account, principal name, session name and expiry). The server reads the KEK file at startup, unwraps the DEK into the locked key store and wipes the KEK from memory. On PostgreSQL it also reads the file earlier, for the catalog check that runs before the server binds its port. That check unwraps the DEK into unlocked memory to open the encrypted connection string row. It wipes both keys by its end.
- Without a KEK file, the encryption key and the ciphertext it protects share one trust domain: anyone who can read the catalog database can decrypt every stored access key secret. Restrict catalog database access to the extenddb service account, and protect catalog backups to the same standard as the credentials themselves. With a KEK file, a catalog copy opens only with the KEK that its ring names.
- The management API and web console redact `encryption_key` and `encryption_key_ring` from settings responses. The key is readable only with catalog database access: a database client, or `extenddb settings get encryption_key --show-secret` on a host that holds the catalog connection string. `extenddb settings set` refuses both rows.
- The KEK file holds 32 random bytes in standard base64 with padding (44 characters), with at most one trailing newline. The server and every `extenddb encryption-key` command refuse a file that others can read, that is not owned by the server's user or root, or whose parent directories a user other than the owner can write to (the admin guide's [Encryption Key](05-admin-guide.md#encryption-key) section gives the rule in full and the delivery routes).
- `extenddb encryption-key` switches a deployment from the catalog key to a KEK file (`switch`), changes the KEK with no outage (`rewrap`), replaces the DEK (`rotate`), recovers a restored catalog whose KEK is lost (`reset`) and, on PostgreSQL, writes the encrypted connection string row (`set-data-connection`). `switch` and `rotate` rewrite every stored secret and run while every server is stopped. None of them revokes a credential: a secret that leaked before the run works until its access key is re-created.
- For a deployment that keeps the catalog key, the only key replacement is by hand, and it costs an outage. Replacing the key in the catalog `settings` table makes every stored access key secret and session credential unreadable. The server reads the key at startup and keeps it in memory, so a replacement takes these steps in order:
    1. Replace the value of `encryption_key` in the catalog `settings` table with 32 random bytes in standard base64, for example the output of `openssl rand -base64 32`. On MongoDB the key is the `value` field of the `settings` document whose `_id` is `encryption_key`. The server refuses to start, and each `extenddb backup` command refuses to run, when the value is not 32 bytes in standard base64.
    2. Restart every server that serves the catalog. From the restart on, each request signed with an old access key or an unexpired session credential fails with `InternalServerError` (HTTP 500). Once step 3 deletes an old key, a request signed with it fails with `UnrecognizedClientException`.
    3. Delete every access key and create a new one. For each client that uses AssumeRole session credentials, call AssumeRole again with `extenddb manage assume-role`. The web console and `extenddb manage` sign in with a password, so they still work for this step.
    4. Give each client its new credentials: an access key ID and secret, or the new session's access key ID, secret and session token. Until then, each of its requests fails.
- Console passwords hashed with bcrypt (cost factor 12)
- Signing keys derived from the credentials are cached in each server's memory; see Credential and Policy Caching below

#### Credential and Policy Caching

Each server keeps in-memory caches between the request path and the catalog database, so that a request does not read the catalog for every credential and policy lookup. The credential cache holds, for each access key, its principal fields, its session flag and expiry, the SHA-256 of its session token, and one SigV4 signing key per scope date in use (at most two, around midnight UTC), each in a slot of the locked key store. It holds no plaintext secret and no plaintext session token: a cache miss decrypts the stored secret, derives the signing key into its slot and wipes the secret, and the server compares a presented session token by its hash in constant time. The other caches hold parsed user, group and role inline policies, permissions boundaries, principal tags, resource tags, role-session data, user and role creation times, and each table's key and index definitions. Authorization decisions themselves are not cached: policies are evaluated on every request. Item data is not cached. This section covers the credentials that sign API requests; web console logins are described under Web Console Security.

The caches are on by default and are configured under `[auth.cache]` in `extenddb.toml` (see the Admin Guide):

| Setting | Default | Effect |
|---------|---------|--------|
| `enabled` | `true` | `false` makes every lookup read the catalog |
| `ttl_seconds` | `60` | The oldest a cached entry can be when it is used. Must be greater than 0 |
| `soft_ttl_seconds` | `30` | After this age an entry is still used, and a background read replaces it. Must not exceed `ttl_seconds` |
| `negative_ttl_seconds` | `5` | How long an empty answer is cached: an unknown access key ID, a missing table, or a principal with no policies, boundary or tags. Must not exceed `ttl_seconds` |
| `max_entries` | `10000` | Entries per cache; beyond this, entries are evicted. Must be greater than 0. Also sets the size of the locked key store: two 32-byte signing-key slots per entry (640,000 bytes for the default), plus one buffer per runtime worker thread |

These settings, whether set in the file or through `EXTENDDB__AUTH__CACHE__*` environment variables, are read at startup; changing them takes a restart. A server whose settings break one of the limits above refuses to start.

**How a change reaches the cache.** A change made on a server through the management API, the web console, or one of the DynamoDB operations named below takes effect on that server immediately. Deleting an access key, user or role, changing an inline policy, permissions boundary, group membership or a user's or role's tags, and calling `TagResource` or `UntagResource` drop the cached entries they affect before the call returns. `CreateTable`, `UpdateTable`, `DeleteTable`, `RestoreTableFromBackup` and `ImportTable` drop the table's key and index definitions, and `CreateTable` and `DeleteTable` also drop its tags. There is one exception. If a group change cannot list the group's members, the server logs a warning and those members' entries wait for `ttl_seconds`. Every other change is seen when the cached entry is next refreshed or expires, within `ttl_seconds`. That covers:

- a change made on one server, as seen by the other servers that serve the same catalog;
- a change written to the catalog database directly rather than through a server.

On those servers, a change to something that was cached as present (an access key, or a principal's existing policies, boundary or tags) takes up to `ttl_seconds` to arrive. A change to something that was cached as empty (a principal's first policy, boundary or tag) arrives within `negative_ttl_seconds`, because that is how long an empty answer is kept. Running more than one server on a catalog is not supported in this release (see the Deployment Guide); on SQLite, on Unix with the database on a local filesystem, a second server refuses to start. A request that has already been authorized when a credential is revoked is not stopped.

**Revoking access at once.** To make a revocation take effect immediately, for example during incident response, take these steps in order.

*Step 1: change the catalog.* Through the management API or console, delete the access key, the user, or the inline policy that grants the access, or remove the user from the group. The server that handles the call applies the change at once.

AssumeRole session credentials (`ASIAEXTENDDB...`) cannot be deleted one at a time, and a session can last up to 12 hours. A session's permissions come from its role's inline policies, so deleting the role's inline policies stops the role's sessions. This affects every session of that role.

*Step 2: flush the other servers.* On every other server that serves the same catalog, flush that server's cache. Run the command on that server's host with that server's config file, so that the CLI connects to that server and trusts its TLS certificate:

```bash
read -rs EXTENDDB_PASSWORD && export EXTENDDB_PASSWORD   # the admin password, not echoed
extenddb manage --config /path/to/extenddb.toml --user ADMIN_NAME cache invalidate SCOPE
unset EXTENDDB_PASSWORD
```

Replace `SCOPE` with the scope for what changed:

| Change | Scope |
|--------|-------|
| A deleted access key | `credential --access-key-id <id>` |
| A deleted account | `account --account-id <id>` |
| A user's keys, inline policies, boundary or tags, or a deleted user | `user --account-id <id> --user-name <name>` |
| A role's inline policies, boundary or tags, or a deleted role | `role --account-id <id> --role-name <name>` |
| A group's inline policy or membership | `group-members --account-id <id> --user-names <name>,<name>` (every member), or `all --yes` |
| A table's tags (`TagResource`, `UntagResource`) | `resource-tags --arn <table ARN>` |
| A deleted table, a table created again with the same name, or an updated table | `table-key-info --account-id <id> --table-name <name>`, and for a deleted or recreated table also `resource-tags --arn <table ARN>` |
| Unsure | `all --yes` |

Without `--endpoint`, the CLI connects to `server.bind_addr` and `server.port` from the config file (`127.0.0.1` when `bind_addr` is `0.0.0.0`). With `--endpoint https://<host>:<port>`, it connects to `<host>`. When TLS is on (`server.tls.enabled`, or an `https://` endpoint), it trusts only the certificate at `server.tls.cert_path` in the config file it reads, and that certificate must cover the address the CLI connects to. The certificate `extenddb init` creates covers `localhost`, `127.0.0.1`, `bind_addr` when it is a specific address, and each name given with `--tls-san`. A CA-signed certificate usually covers none of the first three, so with one use `--endpoint https://<name in the certificate>:<port>`, and make `cert_path` a PEM file that also holds the issuing CA's certificate. Do not use a load balancer's address: each call reaches one server behind it and reports success. The same flush is available to admins at `POST /management/cache/invalidate` and on the console's cache page, and each acts only on the server it reaches.

Instead of flushing, you can restart each server, which starts with empty caches. A server started with `auth.cache.enabled = false` (or `EXTENDDB__AUTH__CACHE__ENABLED=false` in its environment) reads the catalog on every request, at the cost of several catalog queries per request.

Flushing a cache does not revoke anything by itself: it only makes the server read the catalog again, so step 1 comes first. If step 2 is not done and the servers are not restarted, a change made in step 1 reaches the other servers within `ttl_seconds` (60 seconds by default). Lowering `ttl_seconds` shortens that window and adds catalog reads; lower `soft_ttl_seconds` and `negative_ttl_seconds` with it so that neither exceeds it.

## Authorization

### Policy Evaluation: 5-Phase IAM Algorithm

When `auth.provider = "builtin"`, every authenticated DynamoDB API request is authorized against IAM policies, except these, which get an answer without an IAM decision:

- `DescribeEndpoints`, which needs a signed request and no permission.
- `RestoreTableToPointInTime`, which is refused because point-in-time recovery is not supported. An `UpdateContinuousBackups` that enables point-in-time recovery is authorized like any other request and refused once its table is found.
- A request that the service also answers before its IAM decision: a table name, index name or ARN outside the model's constraints, an ARN of the wrong kind or in another account, a stream ARN in another partition or region, a batch or transaction with no items or too many, and a shard iterator the server did not issue (see [Differences from DynamoDB](../differences-from-dynamodb.md)). A name or ARN that breaks only a length bound, an empty one included, is authorized first, except a `ListStreams` `TableName` of 1, 2 or more than 255 characters and an empty `DescribeTable` `TableName`, which are refused first.
- A PartiQL request that is refused before any of its statements is authorized: a member outside its constraints, or a statement that does not parse or breaks a rule of its form. The server authorizes a PartiQL request per statement.
- A request the server cannot authorize because of a fault, such as a failed key lookup, which gets a server error.

In dev mode no request gets an IAM decision. The evaluation follows the same algorithm as AWS IAM:

1. **Explicit Deny**: scan all policies (identity, permissions boundary, session). If any Deny statement matches the action, resource, and conditions → **DENY**.
2. **Permissions Boundary**: if a permissions boundary is set on the user or role, it must contain an Allow statement matching the action, resource, and conditions. If not → **DENY**.
3. **Session Policy**: if the request uses AssumeRole credentials with a session policy, the session policy must contain a matching Allow. If not → **DENY**.
4. **Identity Allow**: scan identity policies (user inline policies, group inline policies, role inline policies). If any Allow statement matches → **ALLOW**.
5. **Implicit Deny**: no matching Allow found → **DENY**.

Policy sources collected for evaluation:
- User inline policies
- Group inline policies (for all groups the user belongs to)
- Role inline policies (if using AssumeRole)
- Session policies (if using AssumeRole)
- Permissions boundary (if set on the user or role)

### Fail-Closed Design

- **Unparseable policies deny**: A stored policy that cannot be parsed results in access denied, not silent skip. A corrupted Deny policy still denies; a corrupted Allow policy is treated as absent.
- **Auth before JSON parse**: SigV4 signature verification runs before the request body is parsed. Invalid signatures are rejected with constant-time comparison before any business logic executes.
- **Concurrent policy fetching**: Identity policies, group policies, and permissions boundaries are fetched concurrently from the catalog when they are not in the server's cache (see Credential and Policy Caching). All must succeed for evaluation to proceed.
- **Constant-time rejection for inactive keys**: Inactive or expired access keys are rejected without timing differences that could reveal key existence.
- **Policy document validation on write**: Policy documents are validated for JSON structure and size-capped at `max_policy_document_bytes` (6,144 bytes by default) when attached via the management API or the console. Invalid documents are rejected before storage. A `Version` other than the string `2012-10-17` or `2008-10-17` is refused; only a `2012-10-17` document expands policy variables. A stored policy is parsed with the same cap, so a policy stored before the cap was lowered no longer parses, and its principal is denied.
- **Expression depth and token limits**: Expression parsing enforces configurable depth (default 150) and token limits (default 4,096) to prevent resource exhaustion.

### Supported Condition Operators

The IAM policy engine supports the full set of condition operators relevant to DynamoDB access control:

| Category | Operators |
|----------|-----------|
| String | `StringEquals`, `StringNotEquals`, `StringEqualsIgnoreCase`, `StringLike`, `StringNotLike` |
| Numeric | `NumericEquals`, `NumericNotEquals`, `NumericLessThan`, `NumericLessThanEquals`, `NumericGreaterThan`, `NumericGreaterThanEquals` |
| Date | `DateEquals`, `DateNotEquals`, `DateLessThan`, `DateLessThanEquals`, `DateGreaterThan`, `DateGreaterThanEquals` |
| Boolean | `Bool` |
| Null check | `Null` |
| ARN | `ArnEquals`, `ArnNotEquals`, `ArnLike`, `ArnNotLike` |
| Set operators | `ForAllValues:*`, `ForAnyValue:*` (prefix applied to any base operator) |
| Existence | `IfExists` suffix (condition passes if key is absent) |

Set operators and `IfExists` can be combined: `ForAllValues:StringEqualsIfExists`.

### Supported Condition Keys

| Key | Type | Description |
|-----|------|-------------|
| `aws:PrincipalTag/<key>` | String | Tag on the authenticated principal (user or role) |
| `aws:ResourceTag/<key>` | String | Tag on the target DynamoDB table |
| `dynamodb:LeadingKeys` | Multi-valued string | Partition key values being accessed |
| `dynamodb:Attributes` | Multi-valued string | Top-level names of the attributes the request names (see below) |
| `dynamodb:Select` | String | The `Select` parameter value, or the value the read uses without one (see below) |
| `dynamodb:ReturnValues` | String | The `ReturnValues` parameter value, or `NONE` on a `PutItem`, `UpdateItem`, `DeleteItem` or transaction write item without one (see below) |
| `dynamodb:ReturnConsumedCapacity` | String | The `ReturnConsumedCapacity` parameter value, or `NONE` on the item, batch, transaction and `SearchVectors` requests the section below lists |
| `dynamodb:FullTableScan` | Boolean | `true` for Scan operations |
| `dynamodb:EnclosingOperation` | String | The enclosing operation for batch/transact sub-operations |
| `s3:prefix` | String | The `InputS3Configuration.S3KeyPrefix` of a bulk operation, in its `s3:ListBucket` evaluation |

Policy variables (e.g., `${aws:PrincipalTag/Team}`) are expanded in condition values in a `2012-10-17` document; a `2008-10-17` document, or one with no `Version`, compares the value as written, so `${aws:username}` is the literal text, as IAM does. In a `2012-10-17` document `${*}`, `${?}` and `${$}` stand for the literal characters `*`, `?` and `$`; in `StringLike`, `ArnLike` and `ArnEquals` the escaped character is matched literally while a `*` or `?` written in the policy is a wildcard (`a${*}` matches `a*` and not `abc`), and the result of an escape is not expanded again (`a${$}{x}` is the text `a${x}`). The `${key, 'default'}` form expands to `default` when the request does not carry `key`. Code points up to U+0020 around the key name are ignored, and so is whitespace (space, tab, newline, U+000B, U+000C and U+000D) around the quoted default, as in IAM. Inside a reference a `'` opens or closes a quoted span and a `}` inside it does not end the reference, so `${aws:username, '}x'}` expands to `}x`; a doubled `''` in a default stands for one `'`, so `${aws:username, 'x''y'}` expands to `x'y`; and an escape with a default is the escape, so `${*, 'x'}` is the character `*`. These rules were measured with the IAM policy simulator. A write of an inline user, group or role policy, a permissions boundary or a role trust policy refuses a reference that IAM refuses, in a condition value and in a `Resource` or `NotResource` pattern: one that no `}` closes, such as `a${` or `a${aws:username, '}'`, and one whose text is not an escape, a key name, or a key name, a `,` and one quoted default, such as `a${}`, `a${'x'}`, `a${aws user}` or `a${aws:username, 'x' 'y'}`. The error carries IAM's `MalformedPolicyDocument` message for the write path and `Version`, except that an `IpAddress` or `NotIpAddress` value in an identity policy with `Version` `2008-10-17` gets ExtendDB's malformed CIDR message. A role trust policy with `Version` `2008-10-17` or none stores such a value, and refuses it in an `Arn*` value only when no `}` follows the `${`, as IAM does, or, with ExtendDB's own message that names the key and the value, when the value does not have the six fields of an ARN. A session policy passed to AssumeRole is not checked this way. A stored policy that holds a reference the write now refuses is read as before: each `${` ends at the next `}`. A variable with no default whose key the request does not carry makes that value match nothing: a positive operator such as `StringEquals` does not match it and a negated operator such as `StringNotEquals` does, except that every `Arn*` operator is false against a request value that is not an ARN. A multivalued key such as `dynamodb:LeadingKeys` is not expanded; when the request carries it the value matches nothing, and a written default is used only when the request does not carry the key. Only the string and ARN operators (with or without `ForAnyValue:`, `ForAllValues:` or `IfExists`) expand variables. A numeric, date or address value written as a variable is compared as written. A `Bool` or `Null` value written as one is read as the boolean `false`, as IAM does, so `Null` then holds when the key is present and `Bool` holds when the request value is `false`. In an `Arn*` operator, a value that contains `${` needs the five `:` that separate an ARN's six fields written in the policy, as in `arn:aws:iam::123456789012:user/${aws:username}`; the IAM policy simulator refuses a policy whose value has fewer, such as `${aws:ResourceTag/owner}`, and ExtendDB fails that condition closed in a document of any `Version`, so a `Deny` applies and an `Allow` does not grant. In a `2012-10-17` document ExtendDB also fails the condition closed when a reference holds a `}` followed by a `:`, as a quoted default can, and the expanded value has two to five fields, such as `arn:aws:iam::${aws:PrincipalAccount, '}:'}`, and when the first field holds `${` and the expanded value has six fields, such as `${aws:PrincipalTag/kind, 'arn'}:aws:iam::123456789012:user/*`. How IAM evaluates these values was not measured. A role trust policy follows its own `Version`. Because a negated operator holds for an unresolved variable, an `Allow` written as `StringNotEquals` against `${aws:PrincipalTag/team}` grants to a caller without that tag; add a `Null` condition on the tag to require it.

### Access Control Patterns

ExtendDB supports the same access control patterns as AWS IAM:

**Identity-Based Access Control (IBAC)**: Attach policies directly to IAM users. Each user's policies define what they can do.

**Role-Based Access Control (RBAC)**: Create IAM groups with policies, add users to groups. Users inherit group policies. Create IAM roles for cross-account or service-to-service access.

**Attribute-Based Access Control (ABAC)**: Use `aws:PrincipalTag/*` and `aws:ResourceTag/*` condition keys to make access decisions based on tags. Example: allow users tagged `Department=Engineering` to access tables tagged `Department=Engineering`.

**Fine-Grained Access Control (FGAC)**: Use `dynamodb:LeadingKeys` to restrict access to specific partition key values. Use `dynamodb:Attributes` to restrict which attributes can be read or written. Example: allow a user to access only items where the partition key matches their user ID.

`dynamodb:LeadingKeys` is evaluated on `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `BatchGetItem`, `BatchWriteItem`, `TransactGetItems` and `TransactWriteItems`. A `Query` on a global secondary index binds the key to the index's partition key value (its first HASH attribute). `Scan` and `SearchVectors` target no single partition and carry no `dynamodb:LeadingKeys` value, so a `ForAllValues` condition does not fence them; fence a full-table read with `ForAnyValue:StringEquals` or a `Null` guard on the statement. A numeric partition key is compared as the normalized number on `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query` and `BatchGetItem`, and as Java's `BigDecimal` prints it (`10.0` stays `10.0`, `1E1` is `1E+1`) on `BatchWriteItem`, `TransactGetItems` and `TransactWriteItems`, which is what DynamoDB does.

`dynamodb:Attributes` holds the top-level names of the attributes a request names, with `ExpressionAttributeNames` placeholders resolved. A document path contributes its first name: a projection of `address.city` or `#a.city` gives `address`, and `tags[0]` gives `tags`. An entry of `AttributesToGet` is one name as written, dot included. The key holds:

| Operation | `dynamodb:Attributes` holds |
|-----------|-----------------------------|
| `GetItem` | The table's key attributes, `AttributesToGet`, and the attributes in `ProjectionExpression` |
| `PutItem` | The table's key attributes, the item's attributes, `Expected`, and the attributes in `ConditionExpression` |
| `UpdateItem` | The `Key` attributes, the table's key attributes, `AttributeUpdates`, `Expected`, the attributes in `ConditionExpression`, and the target of every `SET`, `REMOVE`, `ADD` and `DELETE` action in `UpdateExpression`; not the attributes a `SET` value reads |
| `DeleteItem` | The `Key` attributes, the table's key attributes, `Expected`, and the attributes in `ConditionExpression` |
| `Query` | The key attributes of the table and of the queried index, the attributes in `KeyConditionExpression` and `KeyConditions`, `AttributesToGet`, `QueryFilter`, `ExclusiveStartKey`, and the attributes in `FilterExpression` and `ProjectionExpression` |
| `Scan` | The table's key attributes, `AttributesToGet`, `ScanFilter`, `ExclusiveStartKey`, and the attributes in `FilterExpression` and `ProjectionExpression` |
| `SearchVectors` | No value, whatever `ProjectionExpression` and `SearchConditionExpression` name, as on DynamoDB (measured 2026-11-21) |
| `BatchGetItem` | Per table: the table's key attributes, `AttributesToGet`, and the attributes in `ProjectionExpression`, as for `GetItem`; the names in `Keys` add nothing |
| `BatchWriteItem` | Per table: the attributes of every `PutRequest` item and `DeleteRequest` key, and the table's key attributes, evaluated once with the union of the table's items |
| `TransactGetItems`, `TransactWriteItems` | Per item, what the single-item operation holds: `Get` as `GetItem`, `Put` as `PutItem`, `Update` as `UpdateItem`, `Delete` as `DeleteItem`; a `ConditionCheck` holds the table's key attributes and the attributes in its `ConditionExpression` |

The names come from the request alone. A `DeleteItem` holds the key attributes of the item it deletes, not the item's other attributes, and a read with no projection holds the key attributes while it returns every attribute of the item, so a `Deny` on `ForAnyValue:StringEquals` over an attribute blocks neither (measured on DynamoDB 2026-10-31). As in DynamoDB, a policy on `dynamodb:Attributes` does not stop an `UpdateItem` from copying a denied attribute's value into another attribute through a `SET` value: under a `Deny` on `ssn`, `SET #n = ssn` with `#n` for `name` is allowed, and a projection of `name` then returns the value (measured on DynamoDB 2026-11-01). A `Scan` holds the table's key attributes when it names no attribute, a `Select COUNT` `Scan` included, so a `Null` condition on the key does not match it: a `Deny` of `Scan` gated on `Null` with value `true` refuses neither a `Scan` with no projection nor a projected one, and an `Allow` of `Scan` gated on it grants neither a `Scan` with no projection nor a `Select COUNT` `Scan` (measured on DynamoDB 2026-11-01). Outside `SearchVectors`, a bare `StringNotEquals` on the key does not match whether the key is present or absent, so an `Allow` gated on it grants nothing; on DynamoDB it granted no `Scan`, whether the `Scan` named an attribute or not (measured 2026-11-01). On a `SearchVectors`, where the key has no value, a bare negated operator on it matches, as IAM matches one on an absent key: a `Deny` gated on `StringNotEquals` over the key refuses every search, a projected one included, and an `Allow` gated on it grants the search. An allowlist written as an `Allow` on `ForAllValues:StringEquals` must list the table's key attributes, because every item request other than `SearchVectors` holds them. For a `Query` of an index, and for a later page of a `Scan` of an index, it must also list the index's key attributes. A `Query` of an index holds the index's full key schema, its sort key included, when the key condition names only the index's partition key (measured on DynamoDB 2026-11-09 on a global secondary index). The first page of a `Scan` of an index, which carries no `ExclusiveStartKey`, holds the table's key attributes and not the index's. On DynamoDB an `Allow` of `Scan` whose list holds the table's keys and not the index's grants that `Scan` of a global secondary index, and a `Deny` on the global secondary index's partition key does not refuse it. An `Allow` whose list holds the table's keys and the projected name grants that `Scan` of a local secondary index (measured 2026-11-09), and a `Deny` on the local secondary index's sort key does not refuse it (measured 2026-11-10). The other rules for a local secondary index follow from that key content. A later page carries the previous page's `LastEvaluatedKey` as its `ExclusiveStartKey`, which holds the table's and the index's key attributes, and the key holds them. So an allowlist that omits the index's key attributes refuses a later page, and a `Deny` on one of them refuses it. DynamoDB answers the same (measured 2026-11-10). Under an `Allow` whose list holds the table's keys, alone or with the projected name, it refused a later page of a `Scan` of the global and of the local secondary index, and allowed a later page of a `Scan` of the table. A `Deny` on the global secondary index's partition key, or on the local secondary index's sort key, refused a later page of a `Scan` of that index. On a table that does not exist, a `Query` holds the names in its key condition, a non-key name included, so a `Deny` on one of them answers `AccessDeniedException` rather than `ResourceNotFoundException`; a `GetItem` or `BatchGetItem` holds nothing from its key, so under a `Deny` on the key attribute both answer `ResourceNotFoundException` (measured on DynamoDB 2026-11-09). The key is absent on every `SearchVectors` and, on a table that does not exist, on a `GetItem`, transaction `Get` or `BatchGetItem` that names no attribute outside its keys, a `Query` whose key condition the key condition parser refuses and that names none elsewhere, and a `Scan` that names none. The table above covers the item, batch and transaction operations. A PartiQL statement (`ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction`) is authorized by the engine, one statement at a time, with the `dynamodb:PartiQL*` action of its type. The engine fills `dynamodb:Attributes` with the table's key attributes and the top-level names the statement uses (measured 2026-11-03). For a read of an index, it holds the index's key attributes only when the statement names them (not measured).

A `Deny` on `dynamodb:Attributes` does not stop `ReturnValues` `ALL_OLD` or `ReturnValuesOnConditionCheckFailure` `ALL_OLD` from returning the whole stored item, the denied attribute included. Under a `Deny` on `ssn`, an `UpdateItem` of `name` with `ReturnValues` `ALL_OLD` returns the old item with `ssn` in it, and a `PutItem` whose condition fails and a `TransactWriteItems` `ConditionCheck` that fails, each with `ReturnValuesOnConditionCheckFailure` `ALL_OLD`, return the stored item with `ssn` in the error. DynamoDB does the same (measured 2026-11-01). ExtendDB returns the whole stored item in each of these cases, and on a `PutItem` with `ReturnValues` `ALL_OLD`, whose answer on DynamoDB was not measured. The IAM guide's guard against `ReturnValues` returning attributes is a condition on `dynamodb:ReturnValues`, which holds `NONE` on a write that carries no `ReturnValues` (see below). A write that sets `ReturnValuesOnConditionCheckFailure` `ALL_OLD` also holds `ALL_OLD` in that key. So an `Allow` gated on `dynamodb:ReturnValues` `NONE` refuses it, as on DynamoDB (measured 2026-12-08).

These entries were measured on DynamoDB on 2026-10-31 and 2026-11-01: the item attributes of `PutItem`; the target of a `SET`, `REMOVE`, `ADD` or `DELETE` action and the attributes a `SET` value reads; `ConditionExpression` on `PutItem`, `DeleteItem`, a `ConditionCheck` and a transaction `Delete`; `FilterExpression` on `Query` and `Scan`; `Expected` on `PutItem`, `AttributeUpdates`, `ScanFilter` and `QueryFilter`; `AttributesToGet` on `GetItem`, `Query`, `Scan` and `BatchGetItem`; the table's key attributes on `GetItem`, `Query`, `Scan`, `UpdateItem`, `DeleteItem` and a `DeleteRequest`; projected document paths; reads with no projection; `DeleteItem`; a transaction `Update`; the `BatchGetItem`, `TransactGetItems`, `BatchWriteItem` and `TransactWriteItems` forms of a projection and a put; and the evaluation of a `BatchWriteItem` once per table. These were measured on 2026-11-09, on a table keyed on a partition and a sort key with a global and a local secondary index: the table's sort key; the key attributes of a queried global secondary index (in the key, its sort key included); on the first page of a `Scan`, the key attributes of a scanned global secondary index and the sort key of a scanned local secondary index (not in the key); and the key condition of a `Query` and the `Keys` of a `BatchGetItem` on a table that does not exist. These were measured on 2026-11-10, on a table of the same shape holding two items: a later page of a `Scan` of each index and of the table (the start key's names are in the key), and the first page of a `Scan` of the local secondary index under a `Deny` on its sort key (not in the key). `ProjectionExpression` on `Query` and `Scan`, `Expected` and `ConditionExpression` on `UpdateItem`, and `Expected` on `DeleteItem` follow the rule measured for the same parameter on the other operations. `ExclusiveStartKey` adds its names as written. The start key of a `Scan` of an index also holds the index's key attributes, and the key holds them, as on DynamoDB (measured 2026-11-10). On a `Query`, and on a `Scan` of the table, a valid start key holds only key attributes that the key already holds, so DynamoDB cannot show whether it adds names of its own there.

`dynamodb:Select`, `dynamodb:ReturnValues` and `dynamodb:ReturnConsumedCapacity` hold the request's `Select`, `ReturnValues` and `ReturnConsumedCapacity`. When a request leaves the parameter out, the key holds the value the operation then uses, as on DynamoDB, so a condition decides the same way whether or not the caller writes that value out:

| Key | Requests | Value when the request has no such parameter |
|-----|----------|----------------------------------------------|
| `dynamodb:Select` | `GetItem`, `Query` and `Scan`, each table of a `BatchGetItem`, and each `Get` of a `TransactGetItems` | `SPECIFIC_ATTRIBUTES` with a `ProjectionExpression` or `AttributesToGet`, and `ALL_ATTRIBUTES` without one |
| `dynamodb:Select` | A `Query` or `Scan` with `IndexName` and no projection | `ALL_PROJECTED_ATTRIBUTES` |
| `dynamodb:ReturnValues` | `PutItem`, `UpdateItem` and `DeleteItem`, and the `Put`, `Update` and `Delete` items of a `TransactWriteItems` | `NONE` |
| `dynamodb:ReturnConsumedCapacity` | `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan` and `SearchVectors`, and each table or item of a `BatchGetItem`, `BatchWriteItem`, `TransactGetItems` or `TransactWriteItems` | `NONE` |

A `Query` or `Scan` that carries `Select` holds it as given. `GetItem`, `BatchGetItem` and `TransactGetItems` take no `Select` parameter, so their value comes from the projection alone, and a `Select` member in one of them is not read. The `Put`, `Update` and `Delete` items of a transaction take no `ReturnValues` parameter and hold `NONE`. A `BatchWriteItem` leaves `dynamodb:ReturnValues` absent; a `ConditionCheck` is treated the same, which was not measured. A batch or transaction request carries one `ReturnConsumedCapacity`, and each of its tables or items is evaluated with it. A member that the operation does not take sets no key. A `Select` member on a `GetItem`, `PutItem` or `DescribeTable` is not read, and neither is a `ReturnValues` member on a `GetItem` (measured on DynamoDB 2026-12-08).

A write that sets `ReturnValuesOnConditionCheckFailure` `ALL_OLD` returns the stored item when its condition fails, and `dynamodb:ReturnValues` also holds `ALL_OLD`. On a `PutItem`, `UpdateItem` or `DeleteItem` with no `ReturnValues`, or with `ReturnValues` `NONE`, the key holds `ALL_OLD` in place of `NONE`. The server authorizes two kinds of such writes once with each value. They are an `UpdateItem` with another `ReturnValues`, such as `ALL_NEW`, and the `Put`, `Update` and `Delete` items of a `TransactWriteItems`. An `Allow` must then grant both values, and a `Deny` on either value refuses the write.

So a `Deny` on `dynamodb:Select` `ALL_ATTRIBUTES` refuses a read with no projection, which returns the whole item. An `Allow` gated on `StringEquals` with `dynamodb:ReturnValues` `NONE` grants a write that carries no `ReturnValues` and does not set `ReturnValuesOnConditionCheckFailure` `ALL_OLD`. A `Query` or `Scan` of an index with no projection holds `ALL_PROJECTED_ATTRIBUTES`, even when the index projects every attribute, so a statement meant to refuse whole-item reads of a table and its indexes lists both `ALL_ATTRIBUTES` and `ALL_PROJECTED_ATTRIBUTES`.

These values were measured on DynamoDB on 2026-11-01: `dynamodb:Select` on `GetItem` and `Query` with and without a projection, on `Scan` without one and with `Select` `COUNT`, on `Query` with `Select` `COUNT`, on a `BatchGetItem` with and without a projection, and on a `TransactGetItems` `Get` without one; `dynamodb:ReturnValues` on `PutItem`, `UpdateItem` and `DeleteItem` with and without the parameter, on a `BatchWriteItem`, and on the `Put`, `Update` and `Delete` items of a `TransactWriteItems`; and `dynamodb:ReturnConsumedCapacity` on `GetItem` with and without the parameter, on a `BatchWriteItem` and on a `TransactGetItems` `Get`. `dynamodb:ReturnConsumedCapacity` on the other requests follows those, and a projection written as `AttributesToGet` follows the rule measured for `ProjectionExpression`; neither was measured directly. `dynamodb:ReturnConsumedCapacity` on a `SearchVectors` with and without the parameter was measured on 2026-12-04, 2026-12-08 and 2026-12-09. `SPECIFIC_ATTRIBUTES` on a `Scan` with a projection follows the `Query` and `GetItem` rows and was not measured, and a `TransactGetItems` `Get` with a projection was measured only against a `Deny` on `ALL_ATTRIBUTES`, which it passed, so its `SPECIFIC_ATTRIBUTES` value follows the `BatchGetItem` and `GetItem` rows. A `ConditionCheck` leaving `dynamodb:ReturnValues` absent was not measured. `ReturnValuesOnConditionCheckFailure` `ALL_OLD` was measured on DynamoDB on 2026-12-08. A `PutItem`, `UpdateItem` and `DeleteItem` with no `ReturnValues` and a `PutItem` with `ReturnValues` `NONE` were measured under an `Allow` gated on one value. An `UpdateItem` with `ReturnValues` `ALL_NEW` was measured under an `Allow` gated on one value and on two. The `Put`, `Update` and `Delete` items of a `TransactWriteItems` were measured the same way. A `Deny` gated on one value was measured beside an `Allow` of both values. The writes were a `PutItem` with no `ReturnValues` or with `ReturnValues` `NONE`, an `UpdateItem` with `ReturnValues` `ALL_NEW` and a `TransactWriteItems` `Put`. An `UpdateItem` or `DeleteItem` with `ReturnValues` `NONE` follows the `PutItem` rows and was not measured. The `Deny` side of an `UpdateItem` or `DeleteItem` and of a transaction `Update` or `Delete` follows these rows and was not measured. The server answers each of the measured requests as DynamoDB did. `ALL_PROJECTED_ATTRIBUTES` on a read of an index follows the DynamoDB API reference, which gives it as the default when a `Query` or `Scan` of an index has neither `Select` nor `ProjectionExpression`; it was not measured.

### Resource ARNs

Resources are identified by ARN: `arn:aws:dynamodb:<region>:<account-id>:table/<table-name>`. Wildcard matching (`*`, `?`) in policy Resource fields follows AWS IAM conventions. `NotResource` is also supported.

### Bulk Operations

`StartBulkPutItems` is gated by two IAM actions, both of which must allow
the request, and the operation it starts performs three S3 actions as its
caller (see S3 actions of a bulk operation below). The three control-plane
operations each have one action, and the resource each is evaluated against
differs per operation:

| Action | Resource evaluated |
|--------|--------------------|
| `dynamodb:StartBulkOperation` (required by `StartBulkPutItems`) | the account's wildcard: `arn:aws:dynamodb:<region>:<account-id>:bulk-operation/*` |
| `dynamodb:BulkPutItems` (required by `StartBulkPutItems`) | the table ARN: `arn:aws:dynamodb:<region>:<account-id>:table/<table-name>` |
| `dynamodb:DescribeBulkOperation` | the operation ARN from the request body: `arn:aws:dynamodb:<region>:<account-id>:bulk-operation/<operation-id>` |
| `dynamodb:CancelBulkOperation` | the operation ARN from the request body |
| `dynamodb:ListBulkOperations` | the account's wildcard: `arn:aws:dynamodb:<region>:<account-id>:bulk-operation/*` |

The five actions and their resources are the ones the hosted service
evaluates: the account-scoped control-plane action and the table-scoped
data-plane action for `StartBulkPutItems`, and one action per operation,
named for the operation, for Describe, Cancel, and List. The control-plane
check runs first, so a caller with neither grant receives a denial naming
`dynamodb:StartBulkOperation`. A statement granting
`dynamodb:StartBulkPutItems` grants nothing; that is the operation name,
not an IAM action.

`ListBulkOperations` is evaluated against the `bulk-operation/*` wildcard,
so an Allow that names a single operation ARN does not cover List; the
policy's Resource must match the wildcard form.

A bulk-operation resource carries no tags: the `bulk-operation/*`
wildcard and every operation ARN. For `DescribeBulkOperation`,
`CancelBulkOperation`, `ListBulkOperations`, and the
`dynamodb:StartBulkOperation` check of `StartBulkPutItems`,
`aws:ResourceTag/*` is absent. A condition on that key evaluates as for
any absent key: `StringEquals` and `StringLike` do not match, so a
tag-conditioned Allow never grants these actions, while a negated operator
(`StringNotEquals`, `StringNotLike`), an `IfExists` form and `Null` true
match, so a Deny written with one of them always applies to them. Only the
`dynamodb:BulkPutItems` check on the table ARN evaluates the table's tags.

The checks of a bulk operation carry no `dynamodb:LeadingKeys`,
`dynamodb:Attributes`, `dynamodb:Select`, `dynamodb:ReturnValues` or
`dynamodb:ReturnConsumedCapacity` value. A condition on one of these keys
evaluates as for any absent key. A bulk operation writes the stored item of
each row whose condition fails to its condition report, as `oldImage`. So
none of these policies keeps a bulk operation that `dynamodb:BulkPutItems`
allows from writing stored items to its condition report:

- a `Deny` on `dynamodb:ReturnValues` `ALL_OLD`
- an `Allow` gated on `StringEqualsIfExists` with `dynamodb:ReturnValues`
  `NONE`
- a `Deny` on `dynamodb:Attributes`

These keys were not measured on DynamoDB for the bulk operations.

#### S3 actions of a bulk operation

A bulk operation reads its input and writes its reports through three S3
actions, which the hosted service performs as the caller. ExtendDB evaluates
the same three actions for the caller against the caller's ExtendDB
policies, on both bulk stores, with the evaluation every other request gets:
identity and group policies, the permissions boundary, a role session's
session policy, and an explicit Deny first.

| Action | Resource evaluated | When |
|--------|--------------------|------|
| `s3:ListBucket` | the input bucket: `arn:aws:s3:::<bucket>` | On each claim that lists the input (normally the first), before the input bucket is checked |
| `s3:GetObject` | each input object: `arn:aws:s3:::<bucket>/<key>` | Before the object is opened, on a resumed run too, and at every checkpoint boundary while it is read |
| `s3:PutObject` | each report object and the manifest: `arn:aws:s3:::<bucket>/<key>` | At the first record of each report kind, on report object 0 of that kind; before each report object is written; and before the manifest is written |

The report keys are
`<S3KeyPrefix>/AWSDynamoDB/BulkOperation/<account>:<operation id>-0/output/errors/output-<NNNNN>.json.gz`,
the same under `condition-check-failures/`, and the manifest's is
`<S3KeyPrefix>/AWSDynamoDB/BulkOperation/<account>:<operation id>/manifest-files.json`,
so a statement on `arn:aws:s3:::<bucket>/<S3KeyPrefix>*` covers all of them.
The Usage Guide lists what each denial does to the operation.

The filesystem store writes a key with its empty and `.` segments removed,
and an S3-compatible service with a file backend can also resolve `..`, so
on the filesystem store and on the S3 store with `endpoint_url` set, the key
a write lands under can differ from the key composed from the request's
prefix. There `s3:PutObject` is evaluated on the key as composed and, when
it differs, on the key the store writes, and the write is allowed only when
both evaluations allow it. On the S3 store with `endpoint_url` set,
`s3:ListBucket` is evaluated the same way on the input prefix as given and
as the service resolves it. The filesystem store compares the input prefix
as given with the paths it finds, so it evaluates `s3:ListBucket` once. A
denial names the key whose evaluation denied; the composed key is evaluated
first. On AWS S3 the key as composed is the key S3 stores, and it is
evaluated alone. With `endpoint_url` set, Start refuses a prefix whose `..`
segments outnumber the segments before them (`../other/`), since the
service could resolve it into another bucket while the evaluations name a
key inside this one.

Condition keys in these evaluations:

- `s3:prefix`, on `s3:ListBucket`: the request's
  `InputS3Configuration.S3KeyPrefix` as given, or the empty string when the
  request has none, and in the second evaluation described above, the
  prefix as the service resolves it.
- `aws:SourceIp`, `aws:UserAgent`, and `aws:SecureTransport`: the values of
  the `StartBulkPutItems` request, recorded with the caller and used for
  every check of the operation.
- The principal's keys, such as `aws:PrincipalArn`, `aws:PrincipalTag/*`,
  and `aws:username`, resolve as on every request.
- `aws:ResourceAccount`: on the filesystem store, the caller's account,
  which owns every bucket directory there, so a Deny of `s3:*` with
  `StringNotEquals` `aws:ResourceAccount` `${aws:PrincipalAccount}` does
  not apply to the caller's own buckets. On the S3 store the key is absent:
  an S3 ARN carries no account, and ExtendDB does not know a bucket's owner.
  The same Deny there denies every S3 check of a bulk operation. A
  `Resource` or `NotResource` pattern that names `${aws:ResourceAccount}`
  matches no resource on the S3 store. There, a Deny with such a pattern in
  `Resource` does not apply, and an Allow with one does not grant. A Deny
  with one in `NotResource` applies to every S3 check.
- Absent: `s3:delimiter`, `s3:max-keys`,
  `s3:x-amz-server-side-encryption`,
  `s3:x-amz-server-side-encryption-aws-kms-key-id`, the S3 object tag keys,
  `aws:ResourceTag/*`, and every `dynamodb:` key. A condition on one of
  them evaluates as for any absent key.

In a `2012-10-17` document, policy variables in a statement's `Resource`
are expanded as for the DynamoDB actions (see Supported Policy Elements).
An Allow on `arn:aws:s3:::<bucket>/home/${aws:username}/*` then grants each
IAM user the keys under the folder named after that user. A role session has
no `aws:username`, so the same Allow grants it nothing. A `2008-10-17`
document, or one with no `Version`, matches the pattern as written, so the
same Allow there grants only the folder literally named `${aws:username}`.

A denial is `S3AccessDenied` with a message in S3's spelling, naming the
caller and the resource:

```
User: arn:aws:iam::<account-id>:user/<user> is not authorized to perform: s3:PutObject on resource: "arn:aws:s3:::<bucket>/<key>" because no identity-based policy allows the s3:PutObject action
```

A matching Deny statement gives `with an explicit deny in an identity-based
policy` in place of the `because` clause. A role session is named by its
`arn:aws:sts::<account-id>:assumed-role/<role>/<session>` ARN. ExtendDB has
no bucket policies, so the resource-based forms of S3's text do not occur,
and the message carries no request-id tail because no request reached S3.

A denial that a role session's session policy or a permissions boundary
decides has the same identity-based wording: a missing Allow in either gives
`because no identity-based policy allows`, and a Deny in a session policy
gives `with an explicit deny in an identity-based policy`.

`StartBulkPutItems` records its caller on the operation: the identity, a
role session's session policy, session tags, and token issue time as they
were at Start, and the request-level keys above. No response renders the
record. The runner evaluates `s3:ListBucket`, `s3:GetObject` and
`s3:PutObject` for the recorded caller. Identity policies, group policies,
the permissions boundary, and principal tags are read when each check runs,
so a policy changed during a load takes effect at the next check. The
recorded session data is evaluated in place of the session's current data,
so a session that expires or is removed during a load neither fails it nor
changes its access. An operation recorded with no caller, such as one
started in developer mode and resumed by a server outside it, fails its
first S3 check with `S3AccessDenied`, `Access Denied`. In developer mode no
S3 action is evaluated, as no other action is.

On the S3 store a check that passes is followed by the server's request to
S3, which S3 evaluates for the server's credentials. A denial S3 returns
carries S3's text and request ids, and the text reaches the caller in
`FailureMessage`. On AWS S3 an `AccessDenied` from S3 can name the principal
the server signs as and that principal's AWS account. The Admin Guide lists
the permissions those credentials need. An S3 code about the server's own
credentials, account, or clock, such as `InvalidAccessKeyId`,
`ExpiredToken`, or `RequestTimeTooSkewed`, reaches the caller as
`InternalServerError` without S3's text, and the server logs it. The store
sends its requests to AWS S3, or to `[bulk.s3] endpoint_url` when it is
set; endpoints named in the server's environment or in an AWS profile are
ignored.

On the S3 store the caller's ExtendDB policies and the buckets the server's
credentials reach are the only separation between ExtendDB accounts: a
caller whose policies allow the S3 actions on `*` reaches every bucket the
server's credentials reach, the buckets other ExtendDB accounts load from
included. Grant each account's callers the S3 actions on that account's
buckets only (see the Admin Guide).

The DynamoDB actions are evaluated when a request arrives: revoking
`dynamodb:StartBulkOperation` or `dynamodb:BulkPutItems` stops future
starts, and a load already running continues. The S3 actions are evaluated
while the load runs, so revoking `s3:GetObject` on its input fails a running
load `S3AccessDenied` at its next object or checkpoint boundary.
`CancelBulkOperation` stops a running load.

### Supported Policy Elements

- `Effect`: Allow, Deny
- `Action` / `NotAction`: DynamoDB actions (e.g., `dynamodb:PutItem`, `dynamodb:*`), and the three S3 actions a bulk operation performs (`s3:ListBucket`, `s3:GetObject`, `s3:PutObject`)
- `Resource` / `NotResource`: ARN patterns with wildcards. In a `2012-10-17` document, `${key}` policy variables in the pattern are expanded from the request before matching (for example `arn:aws:dynamodb:*:*:table/${aws:username}`); a wildcard written after a variable still matches; `${key, 'default'}` falls back to `default`; `${*}`, `${?}` and `${$}` stand for literal characters; a variable whose key the request does not carry, or that names a multivalued key such as `dynamodb:LeadingKeys` that the request carries, makes the pattern match nothing (a written default is used only when the key is absent); a `:` inside a substituted value does not separate ARN fields. A `2008-10-17` document, or one with no `Version`, matches the pattern as written, as IAM does. The trimming around the key name and around the quoted default, a quoted `}` or `''` in a default, an escape with a default and the references a write refuses follow the rules for condition values above, and a space inside the quotes of a default is kept. A tag whose value is the empty string expands to no characters, as in IAM: `table/${aws:PrincipalTag/team}*` matches every table for a caller tagged `team=""`, while with no `team` tag it matches nothing. To refuse such a caller, add a condition such as `StringLike` on `aws:PrincipalTag/team` with the value `?*` to the `Allow` statement (measured with the IAM policy simulator). A `Deny NotResource` statement on such a pattern spares every table for that caller (also measured), and that condition on it does not change this.
- `Condition`: Full condition block support (see operators and keys above)

## Transport Security

### TLS Configuration

TLS is mandatory. The server refuses to start with `tls.enabled = false`. ExtendDB uses rustls (no OpenSSL dependency).

- `extenddb init` generates a self-signed certificate and private key at `~/.extenddb/tls/`
- Production deployments should replace with CA-signed certificates
- When TLS is enabled, HSTS headers (`Strict-Transport-Security`) are sent automatically

```toml
[server.tls]
cert_path = "/etc/extenddb/tls/cert.pem"
key_path = "/etc/extenddb/tls/key.pem"
```

### Certificate Rotation

Replace the certificate and key files, then restart ExtendDB. There is no hot-reload for TLS certificates.

### Development image

Everything above describes a production build. The [`extenddb/extenddb-dev` image](../dev-image.md) is compiled with the `dev-mode` feature, which exists for local development and CI only. In that build the server listens on plain HTTP, seeds a published example access key on every start, and treats any request signed with a seeded key as authorized; SigV4 signatures are still verified and the standard `AWS_*` variables in the environment are never used as credentials. The feature compiles only with the SQLite backend and the image is published with its port bound to the loopback interface in every example. It must not be reachable from other machines.

## Web Console Security

An admin session can read and change every account. Every page and form under `/console/accounts/{account_id}` serves an IAM-user session its own account only. When `{account_id}` is not the session's own account, the handler redirects the session to `/console`. The handler makes this comparison before it looks up the account in the path, so another account's ID and an ID that no account has get the same answer. The accounts list, and the deployment's account count and admin count on the console home page, are for admin sessions only. In its own account an IAM-user session opens its own user page, which lists its access keys, and creates and deletes its own access keys: the access key reads and writes the management API gives the same user. The console has no form to change the password or import a key. Its own user page leaves out the user's inline policies, groups and tags, which the management API does not give it either. Every other page and form under its account redirects it to `/console`: the account page, the pages of the other users, every group and role page, and every form that changes a user, group, role or policy, its own user and its own policies included. The handler compares the user name in the path with the session's own before it reads anything about that user, so another user's name and a name that no user has get the same answer. The only read before that comparison is the session check, which reads the password hash of the session's own principal.

The management web console (`/console/*`) implements:

- **CSRF protection**: Unique tokens generated per session, injected into all forms via JavaScript, validated on every POST handler
- **Session management**: Server-side sessions that end 8 hours after login however active they are (the cookie's `Max-Age` is the same 8 hours), HttpOnly and `Secure` cookies with `SameSite=Strict` and `Path=/console` (a dev-mode build serves plain HTTP and leaves `Secure` off)
- **Session revocation**: A session is bound to the password hash its admin or IAM user logged in with. Every console request reads that hash from the catalog again. When the principal has been deleted, or its password has been changed, the session is removed and the request is redirected to the login page. This happens at the session's next request on every server that shares the catalog, because no server keeps a copy of the hash between requests. On Cassandra the read and the writes that change the hash use `LOCAL_QUORUM`, so a server in another datacenter sees the change once it has replicated there. If the catalog cannot be read, the request gets HTTP 503 and the session is kept. A refused request does not count as activity, so the 8 hour idle timeout keeps running during a catalog outage.
- **Security headers**: X-Content-Type-Options (nosniff), X-Frame-Options (DENY), Referrer-Policy (strict-origin-when-cross-origin)
- **Content-Security-Policy**: Every HTML response under `/console` carries `default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'`. The browser runs scripts only from the server's own origin, and the console's scripts are two of the three files under `/console/assets/`. An inline script, an event handler attribute or a `javascript:` URL does not run. The pages are styled by one file, `/console/assets/console.css`. A `style` attribute or a `<style>` element in a page has no effect, and the pages hold none. A script may set a style through `element.style`, which the policy does not govern. A delete form carries its question in a `data-confirm` attribute, and the script shows it as text.
- **HSTS**: Sent automatically (TLS is always enabled)
- **Login rate limiting**: Failed login attempts are counted per user and source address, and per source address, as described under [Login Rate Limiting](#login-rate-limiting).
- **Admin-only metrics**: The metrics dashboard (`/console/metrics`) and its data feed (`/console/metrics-data`) serve admin sessions only. The feed carries the table names, index names and traffic of every account, each request's or table's row under the account it was recorded for. An IAM-user session is redirected from the page and gets HTTP 403 with no metric data from the feed.

## Login Rate Limiting

The console login form, the management API (HTTP Basic auth) and the `/metrics` endpoint share one set of limits on failed logins. Attempts are stored in the catalog's `login_attempts` table, so every surface sees the same history.

- **5 failures per user and source address in 15 minutes.** After the fifth wrong password for a user from one address, further attempts for that user from that address are answered `429 Too Many Requests` until the oldest failure is 15 minutes old. Attempts for the same user from other addresses are not affected, so a third party who knows an admin's name cannot lock the admin out.
- **20 failures per source address in 15 minutes**, counted over all users. This caps guessing from one address at 20 passwords per 15 minutes however many names it tries.
- **Attempts are reserved before the password is checked.** An attempt counts against both limits from the moment it is admitted until its failure is recorded, so a burst of concurrent wrong passwords is admitted up to the cap and the rest are refused without a password check.
- **Bounded verification.** At most 4 bcrypt operations (password checks and password hashes) run at once per process. A login that waits more than 10 seconds for a slot is answered `500` and is not counted as a failure, since no password was checked.

A successful login is not recorded. A storage error before or during the password check is answered `500` and is not counted against the caller.

Every login that the limits admit runs one bcrypt check, or is answered `500` after waiting 10 seconds for a slot, whatever the name. When no admin or IAM user has the name, or the IAM user has no console password, that check runs against a fixed hash, and the login is answered and counted as a wrong password.

The source address is the peer address of the TCP connection, with an IPv4-mapped IPv6 address (`::ffff:a.b.c.d`) counted as the IPv4 address. Any other IPv6 address is counted by its /64 prefix, because a /64 is the block usually assigned to one host or site and a client can send from any address in it; all addresses in one /64 share one set of limits. ExtendDB does not read `X-Forwarded-For` or any other forwarded-address header (they are caller-supplied).

Callers that reach ExtendDB from one address share one set of limits. Five failures for a user from any of them refuse that user to all of them, and 20 failures in total refuse every user, until the oldest failure is 15 minutes old. Callers share an address in these cases:

- **A reverse proxy or load balancer** that opens its own connections to ExtendDB, so every request arrives from the proxy's address. Put a proxy or load balancer in front of ExtendDB only when it preserves the client address, or when callers behind it are trusted not to lock each other out.
- **The server host itself.** `extenddb manage` and a `/metrics` scraper running on the server host connect from the same address. A scraper with a stale password for an admin refuses that admin on the host after 5 failures, `extenddb manage` included.
- **A NAT gateway**, whose egress address is shared by every client behind it.

To recover an address that is refused, wait until its oldest failure is 15 minutes old, or delete the address's rows from the catalog's `login_attempts` table.

A password can be guessed against one user from many addresses at 5 attempts per address per 15 minutes; only the source-address limit and the strength of the password bound that. Use long passwords for admin users and restrict which networks can reach the management and console ports.

## Provisioned Throughput Throttling

ExtendDB includes a token bucket rate limiter for provisioned throughput enforcement. When `server.throttling_enabled = true` in `extenddb.toml`, read and write requests are throttled against the table's provisioned RCU/WCU limits. Requests that exceed the limit receive the throttle error the service sends for that bucket and billing mode (`ProvisionedThroughputExceededException` for provisioned capacity, `ThrottlingException` for an on-demand table at a hot key or at its default ceiling, `RequestLimitExceeded` for the account aggregate), HTTP 400, naming the throttled table and the limit in the reasons list; see `differences-from-dynamodb.md`.

Token buckets are in-memory operational state, not cached database state. They are recreated on server restart.

## Input Validation

### Defense in Depth

Input validation is layered:

1. **Server layer**: Request size limits, header validation, content-type checks
2. **Engine layer**: All user-supplied strings validated before reaching storage: table names, attribute names, expression strings, policy documents
3. **Storage layer**: Parameterized queries only: no dynamic SQL construction from user input

### Expression Limits

| Limit | Default | Description |
|-------|---------|-------------|
| Max expression tokens | 4,096 | Maximum tokens in a parsed expression |
| Max expression depth | 150 | Maximum nesting depth in expressions |
| Max policy document size | 6,144 bytes | Maximum size of an IAM policy document (`max_policy_document_bytes`) |

### Path Traversal Protection

Import and export file paths, and bulk operation paths beneath the
`[bulk.filesystem]` store root, are validated:
- `..` components rejected
- Paths namespaced per account: a caller in account `A` may only resolve paths
  under `<root>/A` for each configured root. Containment in the bare root is not
  sufficient, so tenants sharing an instance cannot read or overwrite each
  other's files. The account id comes from the authenticated identity, never
  from the request
- Containment is decided before any filesystem access, so a path belonging to
  another account answers identically whether or not the file exists
- Paths canonicalized, and containment re-checked afterwards so a symlinked
  ancestor cannot redirect out of the subtree
- Symlinks detected and rejected, including one planted at the export filename
- Export refuses to overwrite an existing file, so it cannot truncate a file it
  did not create
- An export that fails removes the file it created. On Unix it first checks
  that the path still names that file (the same device and inode), and leaves
  the path alone when it names another file, such as one a second export
  created after the first file was removed. The check and the unlink are two
  calls, so a file put at the path between them is removed. If the server
  cannot read the file's device and inode (it has no spare file descriptor),
  the export fails before it writes a line and unlinks the path without the
  check. On other platforms the export unlinks the path without the check.
  The unlink never follows a symlink, and a file the server cannot remove
  stays, with a warning in the server log
- Every file operation records the acting account, the operation and the resolved path
- Error messages use generic text (no raw paths leaked)

## Error Message Security

- DynamoDB-fidelity error messages reproduce the DynamoDB service exactly (no additional information)
- On the bulk S3 store, a `FailureMessage` S3 answered carries S3's text and S3's request ids, and an S3 denial names the principal the server signs as (see the Admin Guide, S3 store)
- Internal errors (database connection failures, SQL errors, I/O errors) are logged server-side but return generic messages to clients
- Stack traces, file paths, and SQL text are never exposed to clients

## Operational Security

### Credential Handling

- `extenddb init` prints admin credentials once; they are not stored in plaintext
- `extenddb manage` reads the password from the `EXTENDDB_PASSWORD` environment variable when `--password` is not given, so the password does not appear in process listings; an empty value counts as unset, so the command stops and sends no login
- `extenddb manage` prints a warning on stderr when it gets `--password`
- Access key secrets are shown once on creation, and no API or console page returns them again; a reader of the catalog database can still decrypt them (see [Credential Storage](#credential-storage))

### Logging

- The server logs to syslog when it runs as a daemon and to stderr with `--foreground`, and writes no log files of its own
- Some management operations are audit-logged at WARN, with target `extenddb::audit::manage` or `extenddb::audit::settings`: DeleteAdmin, user and role tag changes, AssumeRole (granted, and refused by the role's trust policy), and settings changes made through the management API. `extenddb settings set` changes the catalog without the server and prints its entry on its own standard output, so the server writes no audit entry for that change. Other management changes are not audit-logged. These include creating admin users, group membership and permissions boundary changes, password changes and credential import. Creating and deleting accounts, IAM users, groups, roles, access keys and policies are not audit-logged either
- Audit entries are WARN events, so none are written while the log level (`logging.level`, or the `log_level` setting, which overrides it) is `error`, or while `logging.level` is `off` or a filter that turns the `extenddb::audit` targets off
- Cache flushes (`cache invalidate`) are logged at INFO with the admin name, the scope and its selectors, so they are not recorded when the log level (`logging.level`, or the `log_level` setting, which overrides it) is `warn` or `error`
- Log messages do not contain secret keys, passwords, or item data. Access key IDs can appear, for example in cache flush records

### Default Configuration

- Binds to `127.0.0.1` (localhost only) by default
- Auth provider defaults to `builtin` (SigV4 + IAM policies). The server refuses to start with `auth.provider = "none"`.
- TLS is mandatory. `extenddb init` generates a self-signed certificate; production deployments should use CA-signed certificates.

### Import and Export Files

On Unix, an export file is created with mode 0600, and the directories the server creates to hold import and export files are created with mode 0700: a configured import or export root that does not exist at startup, and the account directory that the first export of an account creates under each export root. The modes are set when the file or directory is created, so the server's umask can only narrow them, and only the server's user and root can list the account directories it creates or read an export. Missing parent directories of a root are created 0755 (less the umask), so no directory the server creates is writable by group or others. A directory that already exists keeps its mode: a root the operator creates with group access keeps that access, and the export files in it are still 0600. Import files go under `<root>/<account id>`. When one directory is both an import root and an export root (the deprecated `import_export_root`, or one path under both `[import]` and `[export]`), the first export of an account creates `<root>/<account id>` 0700, so a group that puts import files there needs each `<root>/<account id>` created beforehand with the mode it wants. Import files keep the modes they were written with. A user who can write to a parent directory of a root can rename the root away and put a directory of their own in its place, and the server, which holds the root's path, would then read imports from it and write exports into it. At startup the server logs a warning for each root that has such a parent directory (writable by group or others without the sticky bit), naming the directory and its mode, and starts. Releases before v0.1.15 created these directories and files with the umask's modes (0755 and 0644 under umask 022, 0750 and 0640 for a daemon, whose umask is 027), and an upgrade does not change the modes of those that exist; the upgrade manual's [v0.1.15 entry](07-upgrade-manual.md#v0115-export-files-are-created-0600-and-the-import-and-export-directories-the-server-creates-0700) gives the command that tightens them.

### Backup and Recovery

Back the databases up with the backend's own tools (the admin guide's [Data Recovery](05-admin-guide.md#data-recovery) entry names each backend's databases), and keep table backups in a backup store whose access you restrict (the [Backup and Restore manual](14-backup-and-restore.md#securing-the-store)). On PostgreSQL the catalog and data databases are one copy: dump both with the server stopped (the admin guide's Data Recovery entry restores the dumps), or, when both databases are on one PostgreSQL server, take a base backup of that server and restore it with PostgreSQL's own procedure (the design guide allows the two databases on different PostgreSQL instances, which one base backup does not cover). With the default database names, and `umask 077` so that only the owner can read the files:

```bash
umask 077
pg_dump extenddb_catalog > catalog_backup.sql
pg_dump extenddb > data_backup.sql
```

Without `[auth.encryption] key_file`, the encryption key is stored in the catalog database, so a catalog dump contains both the key and the encrypted access key secrets. A catalog backup is then credential-equivalent: store it encrypted, restrict who can read it, and do not copy it to less-protected environments (for example a developer machine or a shared bucket) to reproduce an issue. With a KEK file, a dump taken after the switch holds the wrapped DEK and opens only with the KEK that its ring names; keep each KEK for as long as a copy wrapped under it is kept, and keep a copy of the KEK away from the host. A dump taken before the switch still holds the catalog key, and a physical copy of a PostgreSQL, MongoDB or Cassandra catalog taken after it can hold the deleted `encryption_key` row until its pages are overwritten: re-create the access keys that existed before the switch to end that exposure. Sessions expire within 12 hours.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
