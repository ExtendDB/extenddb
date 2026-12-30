# @extenddb/dev

A DynamoDB-compatible server for local development and CI, installed from npm.
One function call starts it on localhost: no Docker daemon, no JVM,
no AWS account, no configuration. Any AWS SDK, CLI, or tool that talks to
DynamoDB works against it unchanged.

The server is a single native binary (Rust, SQLite storage) downloaded for
your platform at install time. Linux binaries are statically linked and run
on any distribution; macOS (Intel and Apple silicon) and Windows are also
supported. Node 18 or later.

## Getting started

```bash
npm install --save-dev @extenddb/dev
```

```js
// quickstart.mjs -- run with: node quickstart.mjs
import { start } from "@extenddb/dev";
import { DynamoDBClient, ListTablesCommand } from "@aws-sdk/client-dynamodb";

const server = await start({ memory: true });
// server.endpoint    -> "http://127.0.0.1:53211" (ephemeral port)
// server.credentials -> { accessKeyId, secretAccessKey }
// server.region      -> "us-east-1"

const client = new DynamoDBClient({
  endpoint: server.endpoint,
  region: server.region,
  credentials: server.credentials,
});
await client.send(new ListTablesCommand({}));

await server.stop();
```

From CommonJS, use `const { start } = require("@extenddb/dev")` and wrap the
calls in an async function (top-level `await` is ESM-only).

## Options

`start(options)` accepts:

| Option | Default | Description |
|---|---|---|
| `storage` | `"file"` | `"file"` persists between runs; `"memory"` vanishes on stop. |
| `memory` | `false` | Shorthand for `storage: "memory"`. |
| `dbPath` | data dir | SQLite file location (file mode only). |
| `port` | ephemeral | Fixed port instead of an OS-assigned one. |
| `binary` | bundled | Path to an `extenddb` binary of this package's release, overriding the bundled one. |
| `startupTimeoutMs` | `15000` | The time budget of `start()`, shared by the binary's version check and the wait for the server to become healthy, counted from launch, or from the last catalog migration line the server prints if that is later. The server prints one every 5 s while it migrates, so a value under 5000 can give up during a migration. A health probe in flight at the deadline can add up to 1 s. |
| `onProgress` | none | A function called with each catalog migration line the server prints on stderr while it starts. `extenddb start` writes these lines to its stderr. |
| `detached` | `false` | Leave the server running after the calling process exits, once `start()` has resolved. The server's stderr goes to the returned `log` file. |

The returned object carries `endpoint`, `port`, `credentials`, `region`,
`storage`, and `stop()`, which shuts the server down and resolves when the
process has exited. With `detached`, it also carries `pid`, the server's
process ID, and `log`, the path of its log file. A process other than the
caller stops a detached server with `process.kill(pid)`.

When the server does not become healthy within `startupTimeoutMs`, `start()`
stops the server it spawned before it rejects. If the server exited first, the
error's `exitCode` and `signal` are the server's, and `extenddb start` exits
with the server's exit code.

In file mode, when an older release created the database, the server migrates
it before serving it. Before its first change it copies the database to
`<db>.pre-migration-<from>-to-<to>-<time>` in the same directory, `.extenddb/`
for the default path. A copy from a run that stopped before it changed the
database is removed by the next migration whose own copy has the same bytes.
Every other copy stays until you remove it.

`start()` runs only a binary of this package's release. It looks for the
binary in the `binary` option, then `EXTENDDB_BINARY`, then the platform
package, then `PATH`. Before it starts the server, it runs `extenddb version`
on that binary and compares the release with the package version. A binary
of another release stops `start()` with an error, and so does a binary whose
`version` command fails or prints no release. The error names the package
release, and the binary release when `start()` could read it. It also says
where the binary came from and how to get a binary of this release.

## Use in a test suite

Ephemeral ports mean parallel test shards never collide. With Vitest:

```js
// globalSetup.mjs
import { start } from "@extenddb/dev";

export default async function () {
  const server = await start({ memory: true });
  process.env.DDB_ENDPOINT = server.endpoint;
  process.env.AWS_ACCESS_KEY_ID = server.credentials.accessKeyId;
  process.env.AWS_SECRET_ACCESS_KEY = server.credentials.secretAccessKey;
  process.env.AWS_REGION = server.region;
  return () => server.stop();
}
```

Each account's data is isolated, so suites that need clean separation can use
distinct credentials rather than distinct servers.

## What it supports

The DynamoDB API surface for application development: tables, items,
expressions, queries and scans (including parallel scan), secondary indexes,
transactions, batch operations, TTL, streams, backup and restore, and vector
indexes with `SearchVectors`. Behavioral differences from the service are
documented in [Differences from DynamoDB](https://github.com/ExtendDB/extenddb/blob/main/docs/differences-from-dynamodb.md).

## Note

This package is built for local development and CI. The server speaks plain
HTTP on 127.0.0.1 and seeds AWS's documented example credential, printed at
startup; whoever holds it can do anything. Do not expose it beyond localhost
and do not keep real data in it. For a durable, TLS-terminated deployment,
use [`extenddb/extenddb-postgres`](https://hub.docker.com/r/extenddb/extenddb-postgres).

ExtendDB is an open source project maintained by AWS. It is not Amazon DynamoDB
and does not contain any DynamoDB source code. It is not an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates. ExtendDB is a
clean-room implementation that speaks the DynamoDB wire protocol.

More at [extenddb.org](https://extenddb.org) and
[github.com/ExtendDB/extenddb](https://github.com/ExtendDB/extenddb).
Licensed under Apache-2.0.
