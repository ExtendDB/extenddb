# ExtendDB PostgreSQL Container

This directory documents the registry-neutral ExtendDB PostgreSQL container
image.

## Image contents

The image contains the ExtendDB executable compiled with the `postgres` backend,
CA certificates, `tini`, the project license/notice, and generated Rust dependency
notices. It does **not** contain a PostgreSQL server or PostgreSQL data directory.

Provide PostgreSQL 14 or newer separately through RDS, Aurora PostgreSQL,
self-managed PostgreSQL, or the local Compose service.

## Security defaults

* Runs as UID/GID `10001:10001`.
* Supports a read-only root filesystem.
* Uses an exec-form entrypoint and forwards SIGTERM through `tini`.
* Removes setuid/setgid bits from runtime executables.
* Publishes only port 18443; the local Compose mapping binds to `127.0.0.1`.
* Writes configuration and TLS state only under `/var/lib/extenddb`, which must
  be a writable volume for `init` and read/write state management.
* Sends foreground logs to the container runtime.
* Uses `extenddb healthcheck` for liveness. This does not verify PostgreSQL
  readiness after startup.

## Build locally

Generate notices first if dependency metadata changed:

```bash
devtools/generate-software-license-notices
```

Build with explicit source metadata:

```bash
docker build \
  --build-arg VERSION="$(grep '^version' Cargo.toml | head -1 | sed 's/.*"\(.*\)".*/\1/')" \
  --build-arg VCS_REF="$(git rev-parse --short=12 HEAD)" \
  --build-arg BUILD_DATE="$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  -t extenddb-postgres:dev .
```

The Dockerfile pins both build and runtime images by digest. Update those digests
only in a reviewed change, and rebuild when security updates are available.

## One-command local development

The Compose file starts four roles:

1. `postgres`: a separate PostgreSQL 16.10 service.
2. `extenddb-volume-init`: gives UID 10001 ownership of the named state volume.
3. `extenddb-bootstrap`: runs `init` once. On later starts it runs the
   `migrate` preview, and `migrate --yes` when the preview exits 3 with
   migrations pending.
4. `extenddb`: runs only `serve --foreground` without PostgreSQL admin secrets.

Start the stack:

```bash
export VCS_REF="$(git rev-parse --short=12 HEAD)"
export BUILD_DATE="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
docker compose up -d --build
```

Check status and logs:

```bash
docker compose ps
docker compose logs extenddb-bootstrap
docker compose logs -f extenddb
```

Stop the stack but keep data:

```bash
docker compose down
```

Delete all local data:

```bash
docker compose down -v
```

The passwords in `docker-compose.yml` are development defaults. Override them
through shell variables or an untracked `.env` file. Never use them in a shared
or production environment.

## Automated local smoke test

The smoke test builds one uniquely tagged Compose image, confirms artifact
identity across init/bootstrap/serve, verifies non-root/read-only/capability
hardening, initializes PostgreSQL separately, provisions temporary ExtendDB API
credentials, and executes CreateTable/PutItem/GetItem. It also verifies restart
persistence, graceful SIGTERM shutdown, and a full Compose down/up cycle through
the existing-config migration path. Every run uses an isolated Compose project,
Docker-assigned loopback port, and disposable volumes and credentials.

Requirements: Docker, Docker Compose v2 (or `docker-compose`), AWS CLI, and
Python 3.

```bash
ci/smoke-test-container.sh
```

To test an already-built local image without rebuilding or retagging it:

```bash
EXTENDDB_IMAGE=extenddb-postgres:dev ci/smoke-test-container.sh
```

The prebuilt image must carry non-empty OCI version, revision, and creation-time
labels. The smoke test compares those labels with the binary's embedded build
metadata and leaves the supplied image untouched.

## Production lifecycle

Do not use the local Compose bootstrap behavior as the production control plane.
Use the same image for three explicit operations.

### Fresh deployment

Run exactly one bootstrap Job with PostgreSQL bootstrap credentials. Inject
`EXTENDDB_PG_PASSWORD` and `EXTENDDB_APP_PASSWORD` from the orchestrator's
secret store; do not put either value in command arguments.

```bash
extenddb init \
  --config /var/lib/extenddb/extenddb.toml \
  --backend postgres \
  --pg-host <postgres-host> \
  --pg-port 5432 \
  --pg-user <bootstrap-user> \
  --extenddb-user <application-user> \
  --bind-addr 0.0.0.0 \
  --tls-san <service-dns-name>
```

Persist the generated config and TLS files securely. The config and private key
are written mode 0600.

### Upgrade

Back up PostgreSQL, stop or scale down the serving containers, then run one
migration Job with the serving image and its config:

```bash
extenddb migrate \
  --config /var/lib/extenddb/extenddb.toml \
  --yes
```

The Job connects as the application role in the generated config, which does
all the schema work, so it needs no credential the serving container lacks.
To have it create the pgvector extension as well, add
`--pg-user <bootstrap-user>` and inject `EXTENDDB_PG_PASSWORD` from the
orchestrator's secret store into the Job only; without them the Job reports
whether pgvector is available and goes on. A backup taken by 0.1.14 or an
earlier release can restore without its secondary indexes, so take a new
backup of each table after the upgrade.

The serving container refuses a catalog behind its image: `serve` exits 3 and
prints the pending migrations, what to back up, and the command above.
`serve --migrate`, or `EXTENDDB__SERVER__CATALOG_UPGRADE=apply` in the serving
container's environment, makes the server apply the migrations itself before it
serves, through the same lock the Job takes. It exits 6 when the lock and the
running servers are not free within `[server] catalog_upgrade_lock_timeout`
seconds (60 by default), which bounds the whole wait, and when a migration holds
the lock as it registers. On Kubernetes keep the Job: the
[upgrade manual](../docs/manuals/07-upgrade-manual.md#deployment-recipes) gives
the reasons, and lists the
[exit codes of serve](../docs/manuals/07-upgrade-manual.md#exit-codes-of-serve).

### Steady state

Run only:

```bash
extenddb serve \
  --config /var/lib/extenddb/extenddb.toml \
  --foreground
```

Mount configuration/TLS state at `/var/lib/extenddb`, set the root filesystem
read-only, drop all capabilities, use the runtime default seccomp profile, and
apply CPU/memory limits in the orchestrator.

### Encryption key file

By default the catalog holds the key that encrypts stored secrets, so a copy of
the catalog opens every access key secret. To keep that key outside the catalog,
give the container a key-encryption key (KEK) file and set
`EXTENDDB__AUTH__ENCRYPTION__KEY_FILE` to its path (the admin guide's
[Encryption Key](../docs/manuals/05-admin-guide.md#encryption-key) section gives
the file format, the ownership rule and the `extenddb encryption-key` commands).
The server runs as uid 10001. It refuses a KEK file that neither root nor uid
10001 owns, and one that another user can read, except through the server's
group on a file that root owns; it cannot see who belongs to that group, so give
the group no other members. Each runtime must deliver the file with `uid`, `gid`
and `mode` set:

* Docker swarm: `--secret source=extenddb-kek,target=kek,uid=10001,gid=10001,mode=0400`.
  The default, root with mode 0444, is refused. Swarm keeps every secret in the
  Raft log of its managers with the log's key unencrypted on each manager's disk;
  `--autolock` keeps a copy of a manager's disk from giving the KEK, at the cost
  of an operator typing the unlock key after each manager restart.
* Podman: `--secret extenddb-kek,type=mount,uid=10001,gid=10001,mode=0400`.
* Kubernetes: a Secret volume with `defaultMode: 0400` and
  `securityContext: {runAsUser: 10001, runAsGroup: 10001, fsGroup: 10001}` on the
  pod, which gives the file to root with group 10001 at mode 0440.
* Compose file secrets are bind mounts that ignore `uid`, `gid` and `mode`: uid
  10001 must own the host file at mode 0400.

The server keeps the key and the cached signing keys in locked memory. The
default memlock limit is 64 KiB on kernels before 5.16, below the 640,000 bytes
the default cache size needs, so pass `--ulimit memlock=16777216:16777216` to
`docker run` (or the runtime's equivalent) on such hosts; with the key file set,
a server that cannot lock its memory refuses to start and names the limit it
needs. `--cap-add IPC_LOCK` alone does not raise the limit for uid 10001.

On kernels with upstream commit 97d34aa65c29, containers that run as uid 10001
on one host without a user namespace share one `memfd_secret` page count. A
server whose store does not fit in the remaining limit uses locked pages
(`key_store=locked pages`).

The switch to the KEK file and a later key replacement run while no server
runs, as one-off containers with the same secret: a one-off swarm service, a
`podman run`, or a Kubernetes Job while the Deployment has 0 replicas. Each runs
`extenddb encryption-key <command> --config /var/lib/extenddb/extenddb.toml`.
Keep a copy of the KEK away from the runtime's secret store: the store is not a
backup of it, and a catalog copy wrapped under a lost KEK keeps no stored secret.

## Known image limitations

* The repository has no backend-aware readiness endpoint; health is liveness.
* Generated software license notices cover distributed Rust packages. Debian
  package notices remain in `/usr/share/doc/*/copyright` with `dpkg` metadata intact.
* Local Compose uses a self-signed certificate and development passwords.
