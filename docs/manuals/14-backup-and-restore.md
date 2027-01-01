# Backup and Restore

> See [NOTICE](../NOTICE.md) for important disclaimers.

A filesystem backup store keeps every backup in the same failure domain as the host that holds it, so S3 is
the production recommendation: a lost host or disk loses a filesystem store's backups with it unless
something copies the root off the host, while an S3 bucket (or an S3-compatible server on other hardware)
survives the loss of the ExtendDB host and of its database.

This manual is for operators who plan, run and test backups. The admin guide is the reference for every
configuration key and command named here; the
[differences document](../differences-from-dynamodb.md#backup-and-restore) records how each backup operation
compares with Amazon DynamoDB's.

## Strategy

What a table backup is. `CreateBackup` takes one table's items and definition at one instant and writes
them to the configured backup store, the `[backup.store]` section: a directory (`kind = "filesystem"`) or
an S3 bucket and prefix (`kind = "s3"`). The request answers `CREATING` and a job of the server uploads the
backup; it becomes `AVAILABLE` when the upload ends. The backup is a consistent snapshot of the table on
PostgreSQL, SQLite and MongoDB. The catalog keeps a row per backup as the index that `ListBackups` and
`DescribeBackup` read, and the store holds the bytes, so a lost catalog loses the index, not the backups
([Recovering from catalog loss](#recovering-from-catalog-loss)).

Cassandra has no table snapshot. `CreateBackup` there writes the in-catalog format (inside the Cassandra
cluster, in the catalog keyspace and the account's keyspace) whatever the store, and that copy pages the live
table, so it is not point-in-time. A configured store serves restores into Cassandra of backups that another
backend wrote to the store, and `extenddb backup migrate-legacy` copies Cassandra's own backups into it
([Legacy backups](#legacy-backups)). For off-host copies of a Cassandra deployment use the cluster's own
snapshot tooling.

What a table backup is not:

- It does not hold the catalog: accounts, IAM users, groups, roles, policies, access keys, runtime settings
  and the encryption key rows live in the catalog database, which no table backup contains. Back the catalog up
  with the database's own tools (the admin guide's [Data Recovery](05-admin-guide.md#data-recovery) entry
  names the databases and gives the PostgreSQL commands), and keep that copy off the host as well. On
  PostgreSQL the catalog and data databases are one copy: dump both with the server stopped, or take a base
  backup of the PostgreSQL server that holds both. Without `[auth.encryption] key_file`, a catalog backup
  holds the encryption key that decrypts the access key secrets, and on PostgreSQL the application role's
  password: protect it as a secret, and create the dump files with `umask 077`. With a KEK file, the backup
  holds the data encryption key wrapped under the KEK and opens only with that KEK; [Recovering from catalog
  loss](#recovering-from-catalog-loss) says which key a restore needs. Create the dump files with `umask 077`
  in either case.
- It is not scheduled. ExtendDB has no backup scheduler: run `CreateBackup` from cron or your scheduler. As a
  crontab line, where every `%` must be escaped because cron turns an unescaped `%` into a newline:

  ```
  0 * * * * AWS_CA_BUNDLE=/path/to/cert.pem AWS_DEFAULT_REGION=us-east-1 aws dynamodb create-backup --table-name orders --backup-name orders-$(date +\%Y\%m\%d\%H\%M) --endpoint-url https://<host>:18443
  ```

  or put the command, with its `%` unescaped, in a script that cron runs. `AWS_CA_BUNDLE` (or the CLI's
  `--ca-bundle`) names the self-signed certificate `init` generates, `~/.extenddb/tls/cert.pem` of the user
  who ran it; without it the CLI fails certificate verification. Cron's environment names no region;
  `AWS_DEFAULT_REGION` gives the CLI one, which it otherwise needs from the user's `~/.aws/config`.
- It has no retention. A backup stays until `DeleteBackup` removes it. Your scheduler deletes the backups it
  no longer wants.
- It is not point-in-time recovery, which ExtendDB does not provide (below).

A plan that covers host loss, database loss and operator error therefore has three parts: table backups on a
schedule to an S3 store in another failure domain, database-level backups of the catalog, and a restore drill
run on a schedule ([Restore drill](#restore-drill)).

## RPO and RTO

### Recovery point

The recovery point objective equals the interval between two backups of a table. There is no point-in-time
recovery: `RestoreTableToPointInTime` answers `PointInTimeRecoveryUnavailableException`, and
`UpdateContinuousBackups` with `PointInTimeRecoveryEnabled` true answers
`ContinuousBackupsUnavailableException`. A restore brings the table back as it was at the backup's
`BackupCreationDateTime`, the instant the request opened the table's snapshot; every write acknowledged after
that instant is lost.

Per store kind:

| Store | Loss it survives | Recovery point |
|---|---|---|
| S3, a bucket outside the ExtendDB host and the database host | the ExtendDB host, the database, the catalog | the backup interval |
| filesystem, a root on the ExtendDB host | the database and the catalog, while the host's disk survives | the backup interval for database loss; for host loss, the interval of whatever copies the root off the host |
| filesystem, a root on a shared mount | as the mount's own storage | as the mount's own storage |
| in-catalog, inside the database (Cassandra always; PostgreSQL, MongoDB and in-memory SQLite without `[backup.store]`; `kind = "disabled"`) | the loss of a table, not of the database or its host | the backup interval while the database survives; none once it is lost, which for in-memory SQLite is at every restart |

### Recovery time

The recovery time is the restore's duration plus the time to bring a server back, and, after catalog loss,
the time to rebuild the catalog and run `extenddb backup sync`. A restore answers `CREATING` at once and the
table accepts reads and writes when it reports `ACTIVE`; every index, vector indexes included, is rebuilt from
the items during the restore, so the table is complete when it is `ACTIVE`.

Measured restore durations, from the request to `ACTIVE` as the client saw it. Host: 16 cores (Xeon
Platinum 8124M), 30 GiB, Linux 5.10; PostgreSQL 16 (with pgvector for the vector rows), MongoDB 7.0 as a
single-node replica set and Cassandra 4.1 as a single node, each in a container on loopback; SQLite as the
binary bundles it; release builds; a filesystem store on local disk; items of a 200-byte string under a
composite key with no secondary index unless the row says otherwise. Each figure is one run (a range is
several) on a host that ran other work, so the durations are upper bounds. The figures come from the
measurement records under `docs/design/` (`15-backup-restore-bench-*.md`), each on the release build it
names. Those builds predate later changes to the backup and restore code; the PR 11 record's 100k cells,
measured again on a release build after them, reproduce in kind (peaks within 8.4%, durations up to 32% longer
at a host load of 5.3 to 11.0 against 1.3 to 8.5 for the earlier cells; the record's "Reproduced on the
rebased tree"):

| Table | PostgreSQL | SQLite | MongoDB | Cassandra |
|---|---|---|---|---|
| 100k items | 1.1 s | 2.9 s | 3.9 to 8.9 s (unordered) | 6.1 s |
| 1M items, backup in key order | 9.5 s | 26.8 to 56.3 s | | 49.0 s |
| 1M items, unordered backup | 17.5 s | 66 to 90 s | 33.8 s (up to 5 s more in another run) | |
| 100k items, two GSIs | 6.2 to 9.9 s | 10.2 to 13.9 s | | |
| 300k items, two GSIs | 19.7 to 21.4 s | 51.7 to 51.9 s | | |
| 100k items with a 128-dimension vector and a vector index | 25 s | 22 s (28 s under `MALLOC_ARENA_MAX=1`) | | |
| 1M items with a 128-dimension vector and a vector index | 246 s | 214 s (283 s under `MALLOC_ARENA_MAX=1`) | | |

A server writes its own backups in key order for hash-only and single-range-key tables on PostgreSQL and
SQLite; MongoDB's backups and those of multi-part-key tables are unordered. On PostgreSQL the order also needs
the table's text key columns to have collation `C` or `POSIX`: tables created by a server of version 0.1.13 or
later declare them `TEXT COLLATE "C"`, and a table created by an older server keeps the database collation on
them (the technical-debt register's C-11 entry), so the server streams it unordered and logs a warning, "table
snapshot: key columns do not have collation "C"; streaming the table unordered (key_ordered = false) rather
than sorting it", naming the columns. Such a backup restores as the "unordered backup" row above: 17.5 s
against 9.5 s for 1M items on PostgreSQL. On MongoDB the table becomes
`ACTIVE` at the next cycle of the backend's backfill worker after the restore's load ends, and the worker
runs every 5 s, so a MongoDB restore takes the load's time plus up to 5 s: 3.9 to 8.9 s at 100k items over
five runs, and at 1M items 33.8 s in one run, which another run may exceed by up to one cycle. A table with
secondary indexes stays `CREATING` while that worker fills them from the loaded items. The worker fills at
most two indexes at once, over every restore the server runs, so one restore's GSI and LSI fill side by
side and two restores share the two slots. At 100k items with one GSI, and with a GSI and an LSI, the
restore took 22.0 to 23.9 s over four runs on a 192-core host at a 1-minute load of 4 to 5, of which the
load took 10.0 to 11.0 s by the catalog's record of its end; the rest is the worker's wait for its next
cycle and the index fill. The
worker reads each index's base documents in batches of up to 500 documents and 16 MiB as stored (the
encoded BSON documents), holds a batch in that form, decodes one document at a time, and writes the
batch's index rows, about as large, in one insert; with the driver's buffers a full batch of 97 items of
3,000 small maps allocated 95 MB, 5.7 times 16 MiB. The server's resident memory rises further, because
the allocator keeps freed memory.
Its peak during the fill of a GSI and an LSI holding every item (projection `ALL`), two runs each: 427 and
478 MiB for 300 items of 3,000 small maps (167 KB each), 525 and 544 MiB for 2,000 items of 350 KB
strings, and 44 and 49 MiB for 500 items of 100 small fields. The worker flips a restored table `ACTIVE`
only at the end of its cycle, after every index job of that cycle, the restore jobs first and then any live
`UpdateTable` index backfill one after another, so a restore whose indexes are full waits for every
later job of the same cycle, the time of two live backfills summed: with a 30,000-item and a 5,000-item
restore and an `UpdateTable` GSI on a 20,000-item table in one cycle, the 5,000-item table went `ACTIVE`
0 to 110 s after its indexes were full over four runs, while
the live GSI filled (37.1 to 113.5 s from its request, against 38.1 to 51.9 s alone). On a server
limited to two CPUs, GetItem on another table answered in 4.0 and 4.2 ms at the 99th percentile during the
fill, against 1.6 ms before it. The Cassandra rows restore a
SQLite backup copied into the Cassandra deployment's store, since Cassandra's own backups are in-catalog. The
vector rows' data files carry about 2.5 KB of line text per item, 9.5 times the plain rows' 265 bytes (the
plain rows' pad is one repeated character, so their files compress far better: 90 to 176 times smaller than
the vector rows' compressed files, 176 for the 1M key-ordered backup); their duration is not the index's cost
alone. In the runs paired with an indexed restore, the same 100k items without the vector index restored in
18.0 to 22.4 s on SQLite and 15.6 to 18.1 s on PostgreSQL. The record has three paired sets on SQLite. Two,
on a lightly loaded host (1-minute load 2.7 to 5.5), put the index at 18 to 21% of the 100k restore's
duration (18.0 to 18.3 s without it, 21.9 to 23.3 s with it). The third ran at load 5.4 to 13.1 and restored
the items in 20.5 to 22.4 s without the index and in 22.3 and 36.6 s with it; its two indexed runs differ by
14 s under that load, so it gives no share and is left out of the figure. On PostgreSQL the index is 33 to
47% of the duration (five pairs). The runs of each set or pair are from one measurement harness (the
measurement record's "Later runs on the same host" and "Runs on release builds of f78e9bc1").

Measured backup durations, `CreateBackup` to `AVAILABLE`, on the same host class: 1M items with two GSIs
36.1 s on PostgreSQL (the host loaded by two other 1M-item loads) and 12.45 s on SQLite; 500k items with two
GSIs 8.81 s on MongoDB; 1M items without a secondary index 13.5 s on MongoDB; 1M items with a 128-dimension
vector 243 s on PostgreSQL and 210 s on SQLite (222 s under `MALLOC_ARENA_MAX=1`).

Not measured: a database on another host, an S3 store's upload and download, the spool's disk, and the restore
of a Cassandra deployment's own in-catalog backups beyond 60,000 items (11.2 s for 60,000 on an earlier build,
the differences document's [Backup and Restore](../differences-from-dynamodb.md#backup-and-restore) section).
Time a restore drill on your own hardware and store; that figure, not this table, is your recovery time.

### Memory while a job runs

Every backup and restore job is bounded per server by `[backup] max_concurrent_jobs` (default 4); a request
over it waits up to 30 s for a slot and is then refused with `LimitExceededException`. Size the host for the
jobs it runs at once. The admin guide's `max_concurrent_jobs` row has the figures for tables of large items.
For the tables above and two more shapes, the process's peak over its idle figure while one job ran:

| Job | PostgreSQL | SQLite | MongoDB | Cassandra |
|---|---|---|---|---|
| restore, 1M items, key order | 16 MiB | 87 to 98 MiB | | 33 MiB |
| restore, 1M items, unordered | 16 MiB | 144 to 164 MiB | 52 MiB | |
| restore, 1M items with a 128-number vector and a vector index | 111 MiB | 501 to 552 MiB; 204 to 208 MiB under `MALLOC_ARENA_MAX=1` | | |
| backup, 1M items with a 128-number vector and a vector index | 104 MiB | 138 to 141 MiB; 58 MiB under `MALLOC_ARENA_MAX=1` (one run) | | |
| restore, 100k items with a 128-number list and no vector index | 60 to 71 MiB | 397 to 424 MiB; 184 to 186 MiB under `MALLOC_ARENA_MAX=1` | | |
| restore, 100k items with a 2,290-character string and no index | | 253 MiB; 130 MiB under `MALLOC_ARENA_MAX=1` | | |
| restore, 20,000 items with a 1,536-number vector and a vector index | | 669 MiB; 301 to 316 MiB under `MALLOC_ARENA_MAX=1` | | |
| backup, 20,000 items with a 1,536-number vector and a vector index | | 521 MiB | | |

On SQLite a restore holds its write batch, up to 10,000 items or 32 MiB of item text, and the decode chunks in
front of it, so for items of more than a few hundred bytes its memory grows with the item's size up to that
bound, whatever the attribute types, and the vector index is not what it belongs to. 100k items of about
2.5 KB of strings with no index held 253 MiB over idle, and 130 MiB under `MALLOC_ARENA_MAX=1` (two runs each),
against 38 MiB for 100k items of 200 bytes. Lists of numbers decode larger at the same text size: 100k items
of 128 numbers held 345 to 424 MiB over the measured runs with or without a vector index, and 184 to 195 MiB
under one arena; the figure also grows with the numbers per item (the 1,536-number row). On PostgreSQL the
vector index adds 27 to 53 MiB at 100k items (five pairs of runs with and without it). Under glibc's default allocator the SQLite vector restore's
peak is higher at 1M items than at 100k (552 against 354 MiB), and the 1M run levelled off after about 150 s;
no other size was measured. Under `MALLOC_ARENA_MAX=1` the same restores held 195 MiB at 100k and 204 MiB at
1M, at a cost in duration: 32% for one 1M restore (283 s against 214 s), and for two 100k restores running at
once 57.5 s against 24.9 s under the default arenas (279 against 697 MiB over idle for the pair). The
deployment guide's service unit carries `MALLOC_ARENA_MAX=1` commented out, because one allocator arena costs
the request path a few percent (3.5 to 9.2% on GetItem, Query and Scan on SQLite). Set it on a SQLite host
that restores tables of items of more than a few hundred bytes, or backs up tables of large items, and size
such a host per running restore from the points measured under it: 130 MiB for 100k items of 2.5 KB strings,
184 to 208 MiB for items of 128 numbers (100k and 1M), 301 to 316 MiB for 20,000 items of 1,536 numbers, and
more for larger items (the admin guide's `max_concurrent_jobs` row has the large-item figures). Without it,
size for the default-allocator figures, which these measurements do not bound. The peaks varied by up to about
20% between runs of one cell, idle or loaded (345 to 409 MiB over nine runs of the SQLite 100k vector restore).

## Configuration

The `[backup]` section's keys (the job bound, the heartbeat and reconciler intervals, `spool_path`) and the
`[backup.store]` section are documented in the [`[backup]`](../configuration.md#backup) and
[`[backup.store]`](../configuration.md#backupstore) sections of the Configuration page. The store's keys,
defaults and refusals are the backup store crate's, `crates/backup-store/src/config.rs`.

A filesystem store:

```toml
[backup.store]
kind = "filesystem"

[backup.store.filesystem]
path = "/var/lib/extenddb/backups"
```

The configured root must exist: the server does not create it and refuses to start, "backup root <path> is
not usable: No such file or directory (os error 2)". Create it owned by the server's user with mode `0700`, for example
`install -d -m 0700 -o <server user> /var/lib/extenddb/backups` ([A filesystem root](#a-filesystem-root) has
the rules for the directories above it).

An S3 store; a restore from S3 downloads to `spool_path`, which needs disk for the compressed size of the
backups being restored at once (on file-backed SQLite it defaults to `backup-spool/` beside the database file):

```toml
[backup]
spool_path = "/var/lib/extenddb/backup-spool"

[backup.store]
kind = "s3"

[backup.store.s3]
bucket = "my-extenddb-backups"
prefix = "extenddb/"
region = "us-east-1"
```

The spool is created `0700` when it is absent. An existing one must be owned by the server's user with mode
`0700`, under directories that follow the root's rules ([A filesystem root](#a-filesystem-root)), or the
server refuses to start, naming it (a spool left `0755` by `mkdir -p` under a `022` umask is refused,
"backup.spool_path ... is not private").

Credentials for S3 come from the AWS SDK's default chain (environment, shared config, instance or container
role) and are never in the file. A server with `kind = "s3"` also needs root certificates the SDK can parse
(a debug build with an `http://` endpoint too): the system store (the `ca-certificates` package, which the
deployment guide's image installs) or a bundle named by `SSL_CERT_FILE`. Without them every `https://`
request fails, and a debug build stops at startup, "TrustStore configured to enable native roots but no valid
root certificates parsed!". An S3-compatible server takes `endpoint`, and an `http://` endpoint needs
`force_path_style = true`
and a loopback host unless `allow_insecure_endpoint = true`. The S3-compatible material (the request checksums
some servers reject, TLS trust, conditional writes) is in
[`crates/backup-store/README.md`](https://github.com/ExtendDB/extenddb/blob/main/crates/backup-store/README.md).

Defaults: on file-backed SQLite an absent section is a filesystem store at `backups/` beside the database
file. On PostgreSQL, MongoDB, Cassandra and an in-memory SQLite database there is no default, and without a
store `CreateBackup` writes the in-catalog format with a deprecation warning ([Legacy
backups](#legacy-backups)). `kind = "disabled"` keeps a deployment on the in-catalog format on purpose.

Instances that share a catalog must share one store root: one S3 bucket and prefix, or one shared mount. A
host-local directory configured at one path on each host is not one root: once the catalog has backups there,
a second instance pointed at its own directory under that path starts with the store unhealthy. Before the
first backup nothing tells the directories apart: each instance creates its own identity file and store id,
the first backups split the rows between the two ids, and the next check reports an identity mismatch
(`/health` gives `"reason":"identity mismatch"`). `backup purge --confirm` refuses an unhealthy store ("fix
that before purging its backups"), plain `backup sync` and `--prune-missing` refuse it too ("sync changes no
row while the store is unhealthy"), `--adopt-store` takes only a root another catalog owns, and
`--forget-store` does not apply: both directories have the one root label, the configured root, which it
refuses. Two remedies exist. Keep one directory as the root: on a host whose instance uses the kept directory,
remove each row that carries the other directory's store id with `extenddb backup sync --forget-backup <arn>`
(`backup list` runs on an unhealthy store and prints every row of the root with its `store_id`; the option
runs on the unhealthy store, can be given once per ARN, deletes no object, and after the removals runs the
store's check once, printing "The configured store's check passes (store id <id>)" when no row of the other
id is left). A `DELETING` row among them is refused, naming its store id as one the identity check refuses;
remove it with the same command run with `[backup.store] kind = "disabled"`, as step 2 of [Moving a store to
a new root](#moving-a-store-to-a-new-root) does, and `DeleteBackup` it again once its backup is adopted. Then
copy the other directory's account directories, not its `extenddb-store.json`, into the kept directory, under
the [Restore drill](#restore-drill)'s copy rules: as the server's user, keeping directories `0700` and files
`0600` (`cp -rp` or `rsync -a`; a copy left `0755` by `tar`, by `rsync` without permissions or by `aws s3 cp
--recursive` under a `022` umask makes `backup sync` exit 1 naming the directory). Point every instance at
the kept directory over a shared mount, and run plain `backup sync`, which adopts the copied backups (the
deployment guide's [Multi-Instance
Considerations](11-deployment-guide.md#multi-instance-considerations)). Or restore the catalog from a copy
taken before the split ([The catalog is restored from a database
backup](#the-catalog-is-restored-from-a-database-backup)): keep the directory whose store id the restored
rows carry (rows of the root under the other directory's id make the next check report the mismatch again;
with no rows for the root, either directory), copy the other directory's account directories into it under
the same copy rules before `backup sync` (the backups that the other directory's instance took after the
catalog's copy are in neither the restored catalog nor the kept directory, and the sync adopts only what the
kept directory holds), and point every instance at the kept directory before the next backup. With an
`extenddb-store.json` copied from one directory to the other nothing detects the split, and a restart can
delete the only copy of a backup (the admin guide's
[backup store section](05-admin-guide.md#backup-store-and-the-extenddb-backup-commands)). Point every
instance at the shared root before the first backup, and never copy
`extenddb-store.json` between roots.

`extenddb destroy` removes the databases and leaves the store: the store is the copy that survives it.
`extenddb backup purge --confirm` is what deletes a store's backups. A catalog re-created with `init` finds
the old root's `extenddb-store.json` naming the old catalog; `extenddb backup sync --adopt-store` makes the
new catalog its owner, and until then the store is unhealthy, or, on file-backed SQLite with the default root,
unconfigured, with `CreateBackup` writing in-catalog backups ([The catalog is lost and
re-created](#the-catalog-is-lost-and-re-created)). Or configure a new root. `destroy` leaves the config file
too, and `init` refuses a config file that exists; `init --overwrite` regenerates the whole file from defaults,
keeping only the storage connection settings (values edited in the default sections revert too), so copy the
file aside first and put the copy back whole, apart from the storage settings, before the server starts. A
root that has to change while the catalog stays (a new volume, a new bucket) keeps its backups when its tree is
copied under the new root and `extenddb backup sync --move-store <old root>` re-points the rows ([Moving a
store to a new root](#moving-a-store-to-a-new-root)).

`/health` reports the store as the `backup_store` component, for example
`{"status":"healthy","components":{"backup_store":{"status":"healthy","kind":"filesystem"}}}`.
An unhealthy store (unreachable, or failing its identity check) is `status` `degraded`
with HTTP 200 kept, so a store outage never takes the data plane out of rotation; `CreateBackup`, and the
restore and delete of a backup in that store, are refused with a `ValidationException` until the next check
passes.

## Securing the store

### Encryption and integrity

Backup contents are DynamoDB JSON in gzip, in plaintext. Encryption at rest is the store's job: SSE-S3 or
SSE-KMS on the bucket (SSE-KMS needs `kms:GenerateDataKey` and `kms:Decrypt` on the key for the server's
role), or an encrypted filesystem for a filesystem root. Bucket versioning and Object Lock add protection
against deletion and ransomware; ExtendDB depends on neither. A restore verifies every data file's checksums
and the manifest's before it writes any item, so a corrupted file fails the restore, naming the file, and
leaves no table behind.

### A filesystem root

The root must be owned by the server's user with mode `0700`, and every directory above it must be owned by
root or by that user and not writable by group or others unless it carries the sticky bit. The server
refuses anything else at startup, naming the path, for example:

```
[backup.store] (filesystem path /srv/backups/extenddb) cannot be opened: permission denied: /srv/backups (an
ancestor of the backup root) has mode 0775 and is writable by group or others without the sticky bit; another
user could replace the backup root. chmod it to remove group and world write, or move the backup root
```

So a root under a directory a storage administrator owns, under an NFS mount owned by `nobody`, or under a
group-writable parent without the sticky bit (a `root:staff 0775` `/srv`) is refused; put the root under a
directory owned by root or by the server's user. A root of mode `0755` is refused with "chmod it to 0700".
The root itself must exist before the server starts; the directories the store creates under it are `0700`
and its files `0600`.

A copy tool that takes the root off the host (rsync, restic, borg) cannot read the tree as a member of a
group: run it as the server's user or as root, and have it copy the root as a whole while no backup job runs,
or copy whole backup prefixes whose `extenddb-manifest.json` is present (a prefix without that file is a
backup still being written).

The owner-only checks see the tree as the kernel reports it. They cannot observe a bind mount of the root or
of a directory under it, nor a filesystem without Unix permission semantics: a root on such a filesystem
mounted with a mask that makes it report `0700` passes the check while enforcing nothing. Both are the
operator's responsibility. The root also needs hard links, which the store's create-if-absent uses; some CIFS
and FUSE mounts refuse `link(2)`, and the server then reports the store as having failed validation.

### An S3 bucket

The least-privilege IAM policy for the server's role, its actions and the resources each applies to, is in
[`crates/backup-store/README.md`](https://github.com/ExtendDB/extenddb/blob/main/crates/backup-store/README.md) (the IAM item of its Behavior section).
The store's check probes each grant the policy lists and names a missing one. On an SSE-KMS bucket it does not
probe `kms:Decrypt`, which an upload's parts (`UploadPart`) and a restore's download (`GetObject`) use, so a
role without it passes the check and fails at the first job that needs it. Run the restore drill after any
change to the key policy.

Lifecycle rules for the bucket:

- `AbortIncompleteMultipartUpload` (one day): a process killed during an upload leaves a multipart upload
  that only a later deletion of the same prefix would sweep; the rule removes the rest.
- On a versioned bucket (an Object Lock bucket always is), deletions add delete markers and keep the
  noncurrent versions, which are billed: add `NoncurrentVersionExpiration` and `Expiration` with
  `ExpiredObjectDeleteMarker: true`, or use an unversioned bucket.

Objects are keyed `<prefix><account id>/<table name>/<backup id>/`, so each account's backups sit under a
prefix of their own. Write access to an account's prefix is backup-administrator authority for that account:
whoever can write there can delete the account's backups, or replace one with a backup of other items whose
checksums and manifest agree, which a restore then accepts. Grant the server's role the whole prefix, and
grant any other principal (a tenant's tooling, a copy job) at most its own account's prefix,
`arn:aws:s3:::<bucket>/<prefix><account id>/*`, with IAM prefix policies.

The AWS SDK's `trace` logs carry credentials: at `trace`, `aws_sigv4` logs the canonical request with the
session token and `aws_smithy_runtime` the `authorization` header. Do not enable those targets at `trace` in
production.

## What a backup costs the database

A backup holds its snapshot open from the request until its last data file is written, and each backend pays
for that while it runs. The figures below were measured for this manual; the measurement record
`docs/design/15-backup-restore-bench-pr11.md` ("Figures measured for the manual") has their method, build,
load and repeat runs.

- PostgreSQL. The snapshot is a read-only `REPEATABLE READ` transaction on the data database. While it is
  open, `VACUUM` cannot remove any row version that became dead after it started, in any table of the data
  database: every update and delete during the backup leaves its old row version in place until the backup
  ends. Measured on the host above: during a 25 s backup (100k items with a 128-dimension vector), 12,156
  `PutItem` overwrites of 1,000 200-byte items in another table grew that table from 0.4 to 4.4 MiB, about
  345 bytes per write, and a `VACUUM` run 10 s into the backup reported its 4,948 dead row versions as "dead
  but not yet removable"; the same writer for the same time with no backup left the table at 0.5 MiB. The
  first `VACUUM` after the backup removed every dead version, and the table keeps the space for later writes.
  Size the data database's disk for the update and delete volume of the longest backup.
- SQLite. The snapshot is a read transaction, which stops the WAL from being checkpointed past it, so the
  `-wal` file grows by the pages written during the backup, and how many pages a write changes depends on the
  table's indexes; a put that leaves the item's bytes unchanged writes almost no page. Measured on the host
  above, beside a 100k-item backup (items with a 128-dimension vector), with `PutItem` overwrites of 200-byte
  items in another table, each changing the item:
  - a table with no secondary index: 15,472 writes during a 22.8 s backup grew the `-wal` file from 4.0 to
    61.1 MiB, about 3.9 KB per write;
  - a table with two GSIs (each overwrite changing both index keys, `ALL` projection): 13,996 writes during
    a 25.6 s backup grew it from 4.1 to 1,294 MiB, about 82 to 97 KB per write over four runs, some 20
    to 24 pages per write. A GSI is asynchronous at a positive `index_propagation_delay_ms` (the default is 0 on PostgreSQL and SQLite, so this was measured at 10): the put queues each
    index write in `gsi_pending` inside the put's transaction, and later transactions apply and remove it,
    each appending every page it touched.

  The same writers for the same time with no backup left the file at 4.0 and 4.1 MiB. The file keeps its size
  after the backup, and after the server stops; later writes reuse it. Size the disk for the pages each write
  changes, about one 4 KiB page for a table with no index and about 24 for a table with two GSIs, times the
  writes during the longest backup.
- MongoDB. The server keeps snapshot history for `minSnapshotHistoryWindowInSeconds` (default 300). A backup
  whose read stays open longer may fail with `SnapshotTooOld`; the backup is then `FAILED` and must be taken
  again. A table that takes longer than the window to back up needs the parameter raised on the replica set
  (`setParameter`), which costs the server memory for the longer history. On the host above, 1M items of 200
  bytes backed up in 13.5 s.

On PostgreSQL each running job also holds a dedicated connection outside the pool, whose session advisory
lock is the job's claim; startup raises `pool_size` and `catalog_pool_size` to at least
`2 * max_concurrent_jobs + 10`, and `max_connections` must leave room for it (the deployment guide's
connection pool section). The claim's session sets TCP keepalives (30 s idle, then three probes 10 s apart),
so after the loss of the owner's host the database ends the session about a minute later. Another instance's
reconciler takes the job over only once that session has ended and the job's heartbeat is older than
`[backup] stale_job_after_secs` (default 300 s). An owner whose host still answers but whose process is
stopped (a paused VM, `SIGSTOP`) keeps its session, and with it the job, until it resumes. To end the
session, find it by its lock key, `backup:<backup id>` for a backup (the last component of the backup ARN)
and `<account id>/<table name>` for a restore into that table, and terminate it:

```sql
-- in the catalog database
SELECT l.pid FROM pg_locks l
 WHERE l.locktype = 'advisory' AND l.objsubid = 1 AND l.granted
   AND (l.classid::bigint << 32 | l.objid::bigint) = hashtextextended('backup:<backup id>', 4539474)
   AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database());
SELECT pg_terminate_backend(<pid>);
```

The job keeps writing until its next heartbeat (within one heartbeat period, 15 s by default), then stops
with no further store or catalog
access, and once its heartbeat is older than `stale_job_after_secs` the reconciler resolves it: a backup with
no complete manifest becomes `FAILED` (`DescribeBackup` answers `BackupNotFoundException`) and its partial
objects are deleted; a store-backed restore is resumed from its recorded progress (the differences document's
restore-interruption row). Do not terminate the session whose `application_name` is `extenddb serve`: that is
the server's own registration. The server then refuses requests with `ServiceUnavailable` and stops its
background work while it registers again, and every store-backed backup it is running fails (reason
`shutdown`) and must be taken again.

A transaction-mode pooler (PgBouncer with `pool_mode = transaction`) is unsupported for the
claim: the lock lands on a pooled server connection and is not released with the job. Reach the catalog
database directly or through a session-mode pooler.

## Restore drill

Run a drill on a schedule and after every change to the store, the hosts or the release. It proves that the
backups restore, and its duration is your recovery time.

Every `aws` command below is for the ExtendDB server: give each one `--endpoint-url https://<host>:18443`, with
`AWS_CA_BUNDLE` naming the server's certificate, as the crontab line above does. Without the flag the CLI sends
the request to Amazon DynamoDB, with whatever credentials the host's profile holds.

1. Pick a backup: `aws dynamodb list-backups --table-name orders`, or take one with `create-backup` and poll
   `aws dynamodb describe-backup --backup-arn <arn>` until `BackupStatus` is `AVAILABLE`. On the server,
   `extenddb backup list --config extenddb.toml` prints the store-backed backups with their size, item count
   and store; it runs beside a server.
2. Restore it under a new name:
   `aws dynamodb restore-table-from-backup --backup-arn <arn> --target-table-name orders-drill`. The answer is
   `CREATING` at once.
3. Poll `aws dynamodb describe-table --table-name orders-drill` until `TableStatus` is `ACTIVE` and every
   index reports `ACTIVE`. Until then the table answers reads with `ResourceNotFoundException`, and
   `DeleteTable` on it is refused. Note the elapsed time.
4. Compare: `aws dynamodb scan --table-name orders-drill --select COUNT` (follow `LastEvaluatedKey`) against
   the backup's `SourceTableDetails.ItemCount` from `describe-backup`, and read a few known keys with `get-item`.
   `DescribeTable` reports `ItemCount` 0 at `ACTIVE`, as the service does, until the table size refresh
   rewrites it (every 300 s, PostgreSQL and SQLite only), so count with a scan.
5. Delete the drill table: `aws dynamodb delete-table --table-name orders-drill --endpoint-url https://<host>:18443`.

A drill on the same server proves the backup. To prove the off-host copy, run it on a separate deployment:
copy the backup's prefix (`<account id>/<table name>/<backup id>/`, every object under it) under the drill
deployment's own store root, with the same relative path, as the drill server's user, keeping directories
`0700` and files `0600`. Create the `<account id>/` and `<table name>/` directories with `install -d -m 0700`
first, since `mkdir -p` under a `022` umask makes them `0755`, or copy the account directory whole; copy with
`cp -rp` or `rsync -a`, or run `chmod -R u=rwX,go=` on the account directory (`<root>/<account id>`)
afterwards. Then run `extenddb backup sync` there (below), and restore. The drill deployment needs the account
the backup's ARN names. A copy that lands readable by other users, as `aws s3 cp --recursive`, `tar` or
`rsync` without permissions under a `022` umask leave it, is refused: `backup sync` exits 1 naming the
directory ("permission denied: <directory> has mode 0755 and is accessible to other users; chmod it to 0700"),
a restore of such a backup is refused (`InternalServerError`; the server log names the directory), and when
the copy is the newest backup the store's next check marks the whole store unhealthy. An account or table
directory left `0755` stops the whole sync the same way, with the backups listed before it adopted. Run
`chmod -R u=rwX,go=` on the account directory and `extenddb backup sync` again.

A restore that fails (a checksum mismatch, found before any item is written, or an item the target refuses
during the load) removes its target,
and the server logs the reason with the backup ARN. A store-backed restore stopped by the server stopping is
resumed by a server's reconciler from its recorded progress; an in-catalog one is failed and its target
removed. If a resume finds a target holding more
items than the backup and no recorded progress, it fails as `target_not_empty` and leaves the target
`CREATING`; `extenddb backup remove-target --account <account id> <table>` removes it (the admin guide's
`backup` section).

## Recovering from catalog loss

The store holds every store-backed backup; the catalog holds the rows that index them, the accounts and IAM.
After a catalog is lost, bring the catalog back, then give it a row for each backup with `extenddb backup
sync`.

### The catalog is restored from a database backup

A catalog copy needs the key it was taken with. A copy taken while the deployment used the catalog key holds
that key in its `encryption_key` row and needs a configuration without `[auth.encryption] key_file`. A copy
taken after `extenddb encryption-key switch` holds the data encryption key (DEK) wrapped under a
key-encryption key (KEK), in its `encryption_key_ring` row, and needs the KEK whose id that ring names, on
the restoring host, with the same `[auth.encryption]` section; the server refuses a ring that names another
KEK and prints both ids. `rewrap` and `rotate` change no older copy, so keep each KEK for as long as a copy
wrapped under it is kept (the admin guide's [Encryption Key](05-admin-guide.md#encryption-key) section). A
physical copy of a PostgreSQL, MongoDB or Cassandra catalog taken after the switch (a write-ahead log
archive, an SSTable before compaction, an oplog entry) can still hold the deleted `encryption_key` row and
with it each secret that existed before the switch; re-create those access keys to end that exposure. If the
KEK of a copy is lost, see [The KEK of a catalog copy is lost](#the-kek-of-a-catalog-copy-is-lost).

Restore the catalog from its database backup (the admin guide's [Data
Recovery](05-admin-guide.md#data-recovery) entry). On PostgreSQL the catalog and data databases are one copy:
restore both, either from dumps taken together with the server stopped, into new, empty databases owned by the
application role as the entry gives it (restoring over the existing databases restores nothing), or from one
base backup of the PostgreSQL server that held both, with PostgreSQL's own procedure. On a new PostgreSQL
server create the application role before the dumps' restore and, when the server's address changed, set the
data database's address in the restored catalog, as the entry's last paragraph says: with a `psql UPDATE` of
the `data_database_connection_string` row for a catalog without a key ring, and with `extenddb encryption-key
set-data-connection` for a catalog with one, whose row is encrypted. On SQLite the database
file holds the catalog and the tables; restore it as the entry's SQLite row says. Either way every table returns to the copy's moment, and a table created after it is gone. The restored catalog has the same catalog id, so it still
owns the store root, and its accounts and IAM are back. Then run, with the servers stopped on SQLite and
beside them on the other backends:

```bash
extenddb backup sync --config extenddb.toml
```

Sync lists the root and inserts an `AVAILABLE` row for each complete backup the catalog has no row for (the
backups taken after the catalog's backup). It reports the prefixes it skipped (an incomplete backup, one the
catalog already has) and the `AVAILABLE` rows whose manifest is no longer in the store (backups deleted after
the catalog's backup); `extenddb backup sync --prune-missing` removes those rows and deletes nothing in the
store. When the newest of those rows is the catalog's newest `AVAILABLE` backup, the store is unhealthy (each
check looks for that backup's manifest, and `/health` reports `"reason":"manifest probe failed"`): both
commands refuse ("sync changes no row while the store is unhealthy"), as do `CreateBackup` and the restore and
delete of every backup in that store, and the state survives a restart. Putting that backup's prefix back from
a copy clears it. When the backup is gone for good, remove its row:

```bash
extenddb backup sync --forget-backup <arn> --config extenddb.toml
```

with the ARN the refusal and the server's log line name (`extenddb backup list` lists it too). First check that
the root is the one that holds the backups: a root that is not shared by every server (another host's directory
at the same path) shows the same refusal. An unmounted volume shows another one, "the root has no
extenddb-store.json but the catalog has rows for it", and `--forget-backup` leaves the rows of such a root ("the
configured root has no extenddb-store.json while the catalog holds rows for it (a volume that is not
mounted?)"), so its rows are not removed one by one from under an empty mount point. The command runs on the
unhealthy store, removes that row outright and deletes no
object, then runs the store's check once, writing nothing to the root, and prints it: "The configured store's
check passes", or the next `AVAILABLE` row whose manifest is gone, with the same command for it; repeat for that one (the option can be given more than
once, and an ARN whose row is already gone counts as done, so the same command line can be run again). Once the check
passes, `extenddb backup sync --prune-missing` removes the older rows whose manifest is gone, and each running
server finds the store healthy at its next reconciler cycle. To stay out of this state, take each catalog
backup right after the deletions your scheduler makes, so that the newest backup a catalog backup names is not
one deleted later.

Tables backed up after the copy can be restored, under their own names or others, once `backup sync` lists
their backups; their writes after their last backup are lost.

A PostgreSQL catalog database restored alone, beside a data database that survived, is a catalog older than
the tables, and gives this: a table created after the copy is not listed, and creating it again gives an empty
table while its old items stay in a table of the data database that nothing references; a table deleted after
the copy is listed and answers `ResourceNotFoundException` until it is deleted again. Restore the pair
instead.

### The KEK of a catalog copy is lost

A catalog copy taken after the switch to a KEK file opens only with the KEK that its `encryption_key_ring`
row names. When that KEK is gone, the stored secrets of the copy are gone with it: every access key secret
and every session secret. Everything else in the catalog is readable, and `extenddb encryption-key reset`
makes the copy serve again without them. With every server stopped:

1. Restore the copy as the section above says, and check it with `extenddb encryption-key status`, with
   `key_file` unset for that run: with `key_file` naming the lost file, `status` stops at the file rule and
   prints nothing about the ring. Without it, `status` prints the ring with its KEK id and marks it as not
   authenticated, since no KEK of yours opens it. The server itself refuses to start on it and prints the
   ring's KEK id beside the id of the configured KEK.
2. Create a new KEK file and keep a copy away from the host, then run the preview and read what it lists:

   ```bash
   extenddb encryption-key reset --config extenddb.toml --key-file /etc/extenddb/kek-2 --discard-secrets
   ```

   On PostgreSQL the command reads the data database connection string on standard input, in the preview
   too, because no key of the run opens the stored row: write the string to a file under `umask 077` and
   run the command with `< conn.txt`, as the admin guide's [`set-data-connection`](05-admin-guide.md#set-data-connection)
   paragraph shows.
3. Run it again with `--yes`. It deletes every `access_keys` and `iam_sessions` row and the `encryption_key`
   row if one exists, writes the connection string row under a new DEK on PostgreSQL, writes a new ring with
   that DEK under the new KEK, and prints the deleted access key IDs. Every user, role, policy, group, account
   and table stays. A run that stops before the ring write leaves the old ring, and the same command with the
   same standard input runs again from the start.
4. Set `key_file` to the new file and start the server.
5. Give the users their credentials back: create new access keys, or import the pairs the clients hold under
   their old IDs with `import-access-key`, as step 2 of [The catalog is lost and
   re-created](#the-catalog-is-lost-and-re-created) does, turning `allow_credential_import` on for the
   imports and off again after them. Clients that use AssumeRole call it again.

`reset` is for a lost KEK only. It refuses a ring whose KEK id equals the given KEK's id while a DEK fails to
unwrap: that ring has damage or a changed field, and its KEK is not lost. It also refuses a catalog key row
without a ring. A catalog with neither row lost its DEK with the ring, and `reset` treats it as a lost KEK.

### Restore a damaged or missing key ring

For a damaged ring, and for a catalog key row without a ring, restore a catalog copy taken before the change
and check it with `status`. A ring that says a switch or a DEK replacement did not finish, when no run of yours
stopped, is a ring row that a writer to the catalog database put back from an older copy: do not resume it,
because the resumed run would re-encrypt the rows that writer chose. Restore a catalog copy taken after your
last `encryption-key` run finished, and check it with `status`. When a run of yours did stop, resume it with
the same command; for a switch, unset `key_file` for the run. A ring under an older KEK, or whose DEK id is
lower than the one the last command printed, can be such a write-back as well; `status` prints both ids.

### The catalog is lost and re-created

When no catalog backup exists, `extenddb init` creates a new catalog with a new catalog id. `init` refuses a
config file that exists (exit 255, "Config file "<path>" already exists. Use --overwrite to delete and
regenerate it."), and `extenddb destroy` and a lost database disk both leave that file in place. `init
--overwrite` regenerates the whole file from defaults. Only the storage settings are carried over, as the new
catalog's (on PostgreSQL the connection string, on SQLite the database path); the other default sections
(`[server]`, `[server.tls]`, `[auth]`, `[auth.cache]`, `[logging]`, `[limits]`) come back with default
values, so a `port`, `bind_addr`, TLS path, cache `ttl_seconds` or limit you set in them is gone and the new
server listens on 18443; and `[backup]`,
`[backup.store]`, `[import]`, `[export]` and every other section you added are dropped. Copy the file aside
before running `init`, and before the new server starts put the copy back whole, taking only the regenerated
storage settings from the new file. A re-created catalog holds a new catalog key and no key ring, so leave
`[auth.encryption]` out of the copy you put back until `extenddb encryption-key switch --yes` has run on the
new catalog (the admin guide's [Encryption Key](05-admin-guide.md#encryption-key) section); with `key_file`
set, the server refuses a catalog that has the catalog key and no ring. Without `[backup.store]` a PostgreSQL, MongoDB or Cassandra server has
no store (`/health` shows no `backup_store` component, `CreateBackup` writes in-catalog backups, and `backup
sync --adopt-store` exits 1, "no backup store is configured"), and a SQLite server uses the default root beside
the database; when the store was configured elsewhere, that root is a new, empty directory, and `--adopt-store`
finds nothing there to adopt.

With the sections back, the store's `extenddb-store.json` still names the old catalog, so the new server
starts with the store unhealthy:

```
{"status":"degraded","components":{"backup_store":{"status":"unhealthy","kind":"filesystem","reason":"owned by another catalog"}}}
```

On file-backed SQLite with the default root (no `[backup.store]` section) the server instead logs a warning,
"the default root ... failed its check (extenddb-store.json names catalog <old id>; this catalog is <new
id>); the catalog has no backup rows for it, so the store is unconfigured and CreateBackup writes in-catalog
backups", and `/health` shows no `backup_store` component (`{"status":"healthy","components":{}}`). Until
the adoption below, `CreateBackup` answers `AVAILABLE` at once and writes an in-catalog backup into the
database file, the failure domain this manual's first paragraph warns about; such a backup stays in-catalog
after the adoption until `extenddb backup migrate-legacy` copies it into the store ([Legacy
backups](#legacy-backups)). Pause scheduled backups until the adoption, or
configure `[backup.store]` explicitly, which gives the unhealthy store above instead.

In both shapes plain `backup sync` refuses (exit 1, "owned by another catalog"). Then:

1. Stop every server of the old catalog, on every host. A server that still runs keeps acting on the root
   until a later check finds it adopted.
2. Start a server of the new catalog: `extenddb manage` works through its management API, and reads the
   admin password from `EXTENDDB_PASSWORD`, which keeps it out of the process list (without it or
   `--password` it refuses, "No password provided"). Re-create the accounts with their old account ids,
   `extenddb manage --user admin create-account --account-id <old id>
   --account-name <name>` (the admin guide's Accounts section), and their IAM users and policies. A backup is
   reachable only by callers of the account its ARN names. `create-access-key` makes new key pairs; to keep
   the clients' existing ones, import them. The server refuses an import unless the runtime setting
   `allow_credential_import` is `true`, and a re-created catalog has no value for it, which counts as
   `false`: `import-access-key` exits 1, "Error: HTTP 403: Credential import is disabled
   (allow_credential_import = false)", and the management API answers 403 with the same text. Turn it on
   first, beside the running server (the next import reads it; no restart):

   ```bash
   extenddb settings --config extenddb.toml set allow_credential_import true
   ```

   Then import each pair with `extenddb manage --user admin import-access-key --account-id
   <id> --user-name <user> --access-key-id <key id> --secret-access-key <secret> --yes`. While that command
   runs, the secret is in its arguments, which the process list shows to every user of the host. On a shared
   host send the pair to the management API instead, in a request body read from a file:
   `curl --cacert <cert> --netrc-file <netrc> -H 'Content-Type: application/json' --data @key.json
   https://<host>:18443/management/accounts/<id>/users/<user>/access-keys/import`, where `key.json` holds
   `{"access_key_id": "<key id>", "secret_access_key": "<secret>"}` and the netrc file the admin user's name
   and password, both created under `umask 077`; the answer is `Access key imported`. Once every pair is
   imported, turn the setting off again, `extenddb settings --config extenddb.toml set allow_credential_import
   false` (the deployment guide's production checklist); the imported pairs keep signing requests. On SQLite
   stop the server before step 3.
3. Adopt the root and sync it into the new catalog, on SQLite with the server stopped and on the other
   backends beside the running servers:

   ```bash
   extenddb backup sync --adopt-store --config extenddb.toml
   ```

   It rewrites `extenddb-store.json` to name the new catalog (keeping the store id), logs the change under
   `extenddb::audit`, and syncs:

   ```
   Adopted the root: extenddb-store.json named catalog <old id> and now names this catalog (store id <id>).
   ...
   --- Adopted (an AVAILABLE row inserted for each):
     arn:aws:dynamodb:us-east-1:<account>:table/orders/backup/<backup id>
   ...
   === extenddb backup sync complete: 1 backup(s) adopted, 0 prefix(es) skipped, 0 AVAILABLE row(s) whose manifest is gone ===
   ```

4. On SQLite start the server again; on the other backends the running servers find the store adopted at a
   later check. `/health` reports the `backup_store` component healthy (on SQLite's default root as well), the
   backups are `AVAILABLE`, and each restores as in the drill. The new catalog knows none of the old tables; restore each
   from its backup.

On SQLite every `backup sync` needs the server stopped, since it opens the database as the server does. On
PostgreSQL, MongoDB and Cassandra it runs beside servers and holds the catalog's maintenance claim while it
runs, during which `CreateBackup` and `RestoreTableFromBackup` on every instance answer
`LimitExceededException`; `--adopt-store`, `--prune-missing`, `--move-store`, `--forget-store` and
`--forget-backup` first wait, as `purge` does, until no backup
or restore job is running and no backup failed within `stale_job_after_secs` (a job that failed may still be
writing to its prefix), at most `2 * stale_job_after_secs`, and then refuse. Sync exits 0 when it completed
and 1 when it refused or skipped a prefix for a store or catalog error (run it again). It exits 6 when it
cannot open the catalog: beside a running server on SQLite ("another extenddb process is already using ..."),
or on the other backends while a migration runs. On a catalog `serve` would refuse it exits with `serve`'s
code: 3 with migrations pending (run `extenddb migrate`), 4 on a catalog a later release migrated with a
breaking migration, and 5 on one that needs attention (the upgrade manual's [catalog
status](07-upgrade-manual.md#the-catalog-status)).
The admin guide's `backup sync` paragraph has its options and output in full.

### An in-memory SQLite server

A server on an in-memory SQLite database (`[storage.sqlite] path = ":memory:"`) starts with a new, empty
catalog every time. With `[backup.store]` configured it adopts, at startup, a root that an earlier in-memory
server owned, and syncs the root's backups into its new catalog before it serves (on a filesystem store; an
S3 store in the reconciler's first cycle). The log line

```
backup store (filesystem) startup sync of the in-memory catalog: 1 backup(s) adopted, 0 prefix(es) skipped (0 of them reserved for exports or the change-log archive)
```

ends the window in which the earlier backups answer `BackupNotFoundException`. Tables, accounts and IAM do not
survive the restart; only the backups do. A backup is reachable only by callers of the account its ARN names,
and the in-memory server creates its default account with a new id at every start, so until that account
exists again the adopted backups answer `AccessDeniedException` and `ListBackups` lists none of them. After
each start, re-create the accounts with their old ids (`extenddb manage --user admin create-account
--account-id <old id> --account-name <name>`, as the admin user, with `EXTENDDB_PASSWORD` set to its
password: the `EXTENDDB_ADMIN_PASSWORD` the server started with or, without it, the one it printed at
start), then their
users, policies and keys; the backups then answer `DescribeBackup` and restore. Each start's catalog also has
no value for `allow_credential_import`, so an import of an old key pair is refused with the 403 of step 2 above, and
`extenddb settings` cannot set it: the command opens an in-memory catalog of its own and fails, "Error: Failed
to set setting: Internal("set_setting: error returned from database: (code: 1) no such table: settings")".
After each start, turn it on through the server's management API as the admin user before the imports, and
off again after them (`"false"`):

```bash
curl --cacert <cert> --netrc-file <netrc> -X PUT -H 'Content-Type: application/json' \
  --data '{"value": "true"}' https://<host>:18443/management/settings/allow_credential_import
```

The answer is `{"key":"allow_credential_import","value":"true"}`. Start a new in-memory server
only after the old one has exited. A root that a durable catalog owns is never adopted by an in-memory server.
Every `extenddb backup` command refuses an in-memory database (exit 1), since it would open a new, empty
catalog that ends with the command.

## Moving a store to a new root

Each backup's row names its store's root as the catalog stores it (the canonical directory of a filesystem
store; `s3://<bucket>/<prefix>` for S3, with `?endpoint=<url>` when an endpoint is set), so a tree copied to
a new root comes with no rows: configured with the new root, `extenddb backup sync` skips every copied prefix,
naming the row of the old store that holds it, and lists the old root's rows under "Rows of other stores".
`--move-store` re-points those rows at the configured store, and the backups keep their ARNs:

1. Reconfigure every server of the catalog to the new root, on every host, and restart it (on SQLite stop it:
   the move needs the serve lock). A server left on the old root keeps writing its backups there after the
   move, and nothing detects it beyond the next sync's report of other stores.
2. Copy the old root's tree under the new root, whole and with the same relative paths, as the server's user,
   keeping directories `0700` and files `0600`, and leave the old root's `extenddb-store.json` out of the
   copy: the servers restarted in step 1 gave the new root its own (`rsync -a --exclude=/extenddb-store.json
   /srv/backups/old/ /srv/backups/new/`; for S3, `aws s3 sync --exclude extenddb-store.json` between the two
   prefixes). Finish the copy before the move: the move checks the copy once, and the reconciler later deletes
   what the copy brought of the moved `FAILED` and `DELETED` backups. If the old root's `extenddb-store.json`
   was copied over the new root's, every running server's store turns unhealthy (an identity mismatch). With
   no backup taken under the new root since the restart, the move still runs; restart every server after it.
   With one taken (a server kept serving between the steps), the move refuses with the same mismatch:
   `extenddb backup list` names those backups under the new root's first store id; remove each row with
   `extenddb backup sync --forget-backup <arn>` (its bytes stay), run the move, whose sync adopts them again,
   and restart every server. A `DELETING` row among them (a `DeleteBackup` that had not finished) is refused,
   naming its store id as one the identity check refuses: its deletion waits on a check that cannot pass while
   the copied file and that row's id disagree. Remove it with the same command run with `[backup.store] kind =
   "disabled"` (its bytes stay), configure the new root again, run the move, whose sync adopts that backup
   too, restart every server, and `DeleteBackup` it again.
3. With the configuration naming the new root, run:

   ```bash
   extenddb backup sync --move-store /srv/backups/old --config extenddb.toml
   ```

   Give the old root byte for byte, as `extenddb backup list` printed it before the change or as plain sync's
   report of other stores prints it. A root that differs by a trailing `/`, or by an S3 root's `?endpoint=`
   suffix, has no rows; the command says so and lists the roots the catalog holds rows for.

The move needs the configured store healthy. It takes the maintenance claim, waits for the running jobs of the
configured store and of the old root, and checks every row of the old root against the copy:

- an `AVAILABLE` row needs its prefix complete under the new root: the manifest and its sidecar, the row's ARN,
  every data file at its recorded size, and the row's size and item count;
- a `CREATING` row whose job is dead is resolved `AVAILABLE` when the copy holds its complete backup. A copy
  without the complete backup stops the move and the row is left `CREATING`: a copy that lacks the manifest
  or a data file says nothing about the old root's prefix, and a `FAILED` row would have the reconciler delete
  the copy. Run a server configured with the old root (on SQLite, plain `extenddb backup sync` there), whose
  reconciler resolves the row against the old root, then copy that prefix again; or remove the row with
  `--forget-backup`. A `CREATING` row whose job still runs stops the move;
- a `DELETING` row has its deletion finished under the new root, which deletes what the copy brought of it;
- a `DELETING`, `DELETED` or `FAILED` row whose copied prefix holds a complete backup stops the move: moving
  that row would have the reconciler delete the backup. For a `DELETING` or `DELETED` row the backup was
  deleted: remove that prefix from the new root and run the move again. Removing the row with
  `--forget-backup` instead would have the next sync adopt the prefix, so the backup a client deleted would be
  `AVAILABLE` again and would have to be deleted again. For a `FAILED` row, remove the prefix, or remove the
  row with `--forget-backup` and let the next sync adopt the prefix.

Every row that stops the move is named with its reason in one run, and no row moves while any does (exit 1):

```
--- Stopping the move (no row is moved while any is listed here):
  arn:aws:dynamodb:us-east-1:<account>:table/orders/backup/<backup id> (AVAILABLE, account <account>): not a complete copy under the configured root: data file data/000001.json.gz is not in the store; copy the prefix again (or remove the row with --forget-backup)
```

Copy what is missing and run the command again, or remove the row with `extenddb backup sync --forget-backup
<arn>` and run the move again; the prefix is then reported as an incomplete backup by every sync until the
missing file is copied, and the next sync adopts it. With no row stopping it, the move rewrites the rows,
logs each under `extenddb::audit`, and syncs the new root:

```
=== extenddb backup sync --move-store complete: 3 row(s) moved, 0 resolved, 0 deletion(s) finished, 0 row(s) stopping the move, 0 gone during the move, 0 left under the old root ===
```

`DescribeBackup`, `ListBackups` and restores of the moved backups then work against the new root. A row still
under the old root after the rewrite (a `CreateBackup` of a server left on the old root) is listed and the
command exits 1: its prefix was written after the copy, so reconfigure that server, copy its prefix under the
new root (or `--forget-backup` it), and run the move again. The move rewrites the rows 500 at a time (on
Cassandra, which rewrites key by key, one row at a time), confirms its maintenance claim before each 500 rows and
reads the claim's state, with no write, before every call: a move whose claim another command took over (on
MongoDB and Cassandra, a move stopped for longer than `stale_job_after_secs`) writes nothing after the one call
it had sent or was about to send when it stopped (one row on Cassandra, up to 500 on MongoDB), and exits 1 with
the earlier rows moved and the rest listed under the old root; a second run moves them. A first Ctrl-C or
`SIGTERM` during the rewrite stops it the same way before its next call. On PostgreSQL
each slice is one statement in a transaction of its own, under a 30 s statement timeout (the admin guide's
`backup sync` paragraph has the figures). A move interrupted after its rewrite (a signal, a lost connection)
has moved its rows: run plain `extenddb backup sync`, since a second `--move-store` then finds no row under
the old root and says so. A row of the old root in the report of other stores the move's own sync prints (a
`CreateBackup` whose insert landed during that sync) is named and the command exits 1 ("a row landed under the
old root during the move"). Nothing under the old root is read or changed, and no object is copied. Before you
delete the old root, run plain `extenddb backup sync` and check that its report of other stores lists no row
of the old root: a server still configured with it, or a `CreateBackup` that read the maintenance claim before
the move took it and inserted its row after the move's report, can leave a row there whose bytes exist only
under the old root. On Cassandra that report reads each root's rows whatever status their status entry is
under, so a row of the old root is listed as a row; a line that counts only "status entries with no row of
that status behind them" names no row, and `extenddb backup sync --forget-store <old root>` removes those
entries. A restore that failed because it read a store other than the configured one is run again once its
backup's rows are moved. The move's memory grows with the rows of both roots: every backend reads a listing's
rows whole, and the move reads the old root's rows and the configured root's (for the check of one backup id
per account; the sync after the move reads them again), each about 23 KiB per row on PostgreSQL and 27 on
SQLite, above about 50 MiB, for a table with five GSIs, measured at 1,452 bytes of table description per row
(the figure grows with the description; the admin guide's `backup sync` paragraph has the figures).

To drop the rows of a root without moving them (a root that is gone, or one retired with its backups),
`extenddb backup sync --forget-store <root>` removes every row of that root outright, leaving no tombstone,
and deletes no object; it refuses the configured root. It runs on a store in any state and with no store
configured; a configured root that cannot be opened (a directory that does not exist: "[backup.store] ...
cannot be opened") stops it before anything is read, as it stops plain sync, and the same command with
`[backup.store] kind = "disabled"` runs it. Beside servers it waits a minute after taking the maintenance claim before its first removal of a
`FAILED` or `DELETED` row, and prints the wait: a reconciler cycle that began before the claim may be deleting
such a row's prefix, and its deletion stops within that time, checking its deadline before each removal, so
what it can still do once the command removes the row is the one removal (or one S3 request) in flight at that
deadline. That holds while the servers' processes keep running: a server paused for longer than the wait (a
stopped process, a frozen container or VM) in the middle of a deletion takes up that step when it resumes. A
`DELETING` row of another store keeps its bytes unless a server configured with that store finishes the
deletion (its reconciler does, the deletion the `DeleteBackup` asked for): if that root comes back with the
bytes, `backup sync` adopts the backup again. It waits for running jobs as `purge` does, and any running job
holds it, not only the jobs of the rows it removes: a backup job of the configured store (a `CREATING` or
`FAILED` row whose heartbeat is live), or a running restore from any backup. The wait lasts up to twice
`stale_job_after_secs` (600 s at the default), and the command refuses, exit 1, if a job is still running when
it ends; a `CREATING` or `FAILED` row whose job writes a heartbeat after the wait, and a row a restore is
reading, are left and named (exit 1): run it again once the job ends, and for the restore once it ends or, if
it failed, once its target is removed with `extenddb backup remove-target --account <id> <table>`. On
Cassandra it also sweeps the root's status entries: it deletes those that no row of the root stands behind,
writes again under its row's status one left under an earlier status (a status change whose entry batch
failed), and says how many of each. If the root comes back and is configured again, `backup sync` adopts its
backups again. `--forget-backup <arn>` does the same for one backup; for a `DELETING` row of the configured
store it first waits as for a `DELETED` row, then finishes the deletion its `DeleteBackup` asked for (the
per-row line says the command deleted its objects), which needs the store's check to pass, and refuses the row
otherwise. While the configured root has no `extenddb-store.json` and the catalog holds rows for it (an
unmounted volume), or on SQLite the default root is missing while the catalog holds rows for it (moved away,
or a link to a volume that is gone), `--forget-backup` refuses that root's rows and writes nothing to it:
mount the volume, or point `[backup.store]` at the root that holds the backups, then run it again.

## Legacy backups

A backup written in the in-catalog format (by an earlier release, by a server without a configured store or
with `kind = "disabled"`, and on Cassandra always) lives in the database the server uses: on PostgreSQL in
the catalog database, on SQLite in the database file, on MongoDB in the catalog and data databases, on
Cassandra in the catalog keyspace and the account's keyspace. It shares the database's failure domain, and a
lost database loses it.

Legacy backups stay listable, describable, restorable and deletable whether or not a store is configured:
`ListBackups` lists both kinds side by side. `extenddb backup list` lists only the store's rows. The
in-catalog format is deprecated: without a store `CreateBackup` logs a warning on each call ("is writing the
in-catalog backup format, which a later release stops creating; configure [backup.store] ..."), and a later
release stops creating it.

### Migrating legacy backups into the store

`extenddb backup migrate-legacy <arn>` copies one legacy backup into the configured store, and `extenddb
backup migrate-legacy --all` every legacy backup of every account that is not deleted, oldest first, and then
deletes what a stopped run left under the prefix of every deleted one (below). Give exactly one of the two; a
`<arn>` that is not a backup ARN exits 2 before anything is opened. Each backup keeps its ARN, backup id, name and `BackupCreationDateTime`: the items
are read through the in-catalog reader, checked one by one as a store-backed `CreateBackup` checks them,
written as data files under the backup's prefix, and the manifest is written last with `snapshot.kind`
`legacy_in_catalog`. Every object is written only if its key holds nothing (`If-None-Match: *` on S3, a
link that fails on an existing name on a filesystem root): an object already there stops the run and is left
as it is, so a run never replaces an object another run wrote. On Cassandra the items are read at
consistency `ALL`, since the in-catalog create wrote each one at `ONE`: a replica that does not answer fails
the backup ("a replica of the account keyspace did not answer; run again when every replica is up"), which a
later run tries again. The command then reads the prefix back as `backup sync` does (the sidecar, the digest,
the manifest, every data file at its listed size) and compares the item count with the one the legacy
backup recorded. Only then does it replace the legacy backup by the backup's catalog row, in one step: on
PostgreSQL and SQLite one transaction inserts the row and deletes the legacy row with its items and
definition; on MongoDB one transaction inserts the row and marks the document, after which the item
collection is dropped; on Cassandra the legacy row becomes the catalog row in place and the item buckets are
deleted. On PostgreSQL, SQLite and Cassandra a legacy row left `DELETED` is therefore always one a
`DeleteBackup` deleted; on MongoDB, a `DELETED` document without the `migrated_to_store` marker is.
`DescribeBackup`, `ListBackups`, `RestoreTableFromBackup` and `DeleteBackup` then
serve it from the store, and `extenddb backup list` lists it. `<arn>` may be spelt with another region, as
`DescribeBackup` accepts it.

What it costs. The command opens the catalog as `serve` does and takes the maintenance claim on every
backend for its whole run, so:

- Every backup and restore job of the catalog answers `LimitExceededException` until the command ends,
  on every server, and a second maintenance command (`backup purge --confirm`, the writing forms of `backup
  sync`, `backup remove-target`, another `backup migrate-legacy`) fails at once. Before its first copy the
  command waits, as `backup purge` does, until no backup or restore job of the store is running. On SQLite
  it first removes, as `backup purge` does, every legacy backup left `CREATING` (under the serve lock its
  create is dead), printing "removed the in-catalog backup <arn>: its CreateBackup or DeleteBackup did not
  finish" and logging the removal under `extenddb::audit`.
- On SQLite the server is stopped for it: beside a running server the command exits 6 and writes nothing.
- A command that was killed, or whose catalog connection ended, leaves the claim held until its heartbeat is
  older than `[backup] stale_job_after_secs` (300 s by default), on PostgreSQL as on MongoDB and Cassandra:
  until then the next maintenance command fails at once, naming the holder, and the jobs keep answering
  `LimitExceededException`. On SQLite the next command, under the serve lock, takes the claim at once, and a
  server's startup removes it.
- On PostgreSQL each backup's items are read in one `REPEATABLE READ` transaction on the catalog database,
  held for as long as that backup's copy takes, which holds back vacuum of the catalog database meanwhile.
  The legacy restore reads the same way.

To keep the window short, migrate in pieces with `<arn>`, one backup at a time, between scheduled backups.

The command prints one line per backup and a summary:

```
migrated arn:aws:dynamodb:us-east-1:123456789012:table/orders/backup/01793991641206-db64fc83 (account 123456789012): 303 items, 3158 bytes
refused arn:aws:dynamodb:us-east-1:123456789012:table/orders/backup/1793254932797-4116998c (account 123456789012): its backup id 1793254932797-4116998c has the 13-digit shape that 0.1.14 and earlier releases issued, and a store prefix carries only the 14-digit shape; restore it (RestoreTableFromBackup) and take a new backup of the restored table, which has a new ARN. Its in-catalog backup is kept

=== extenddb backup migrate-legacy complete: 1 migrated, 0 finished, 0 already in the store, 0 deleted, 1 refused, 0 skipped, 0 failed ===
```

The command's log lines (INFO and above, the store check's and the reconciler's among them) go to the same
standard output, the store check's before the command's first line. Each backup the command deleted or replaced anything for is also
logged there under `extenddb::audit` with the account and the ARN, whatever its line says (a migration, a
finish, a stopped run's copy deleted, a deleted backup's legacy record removed; a `refused`, `skipped` or
`failed` backup whose earlier copy the command deleted first; on Cassandra every finish, which writes the
row's list and status entries again and deletes the item buckets a stopped conversion left); a line that
changed nothing has no audit line.
`finished` names a backup an earlier run had copied and given its row, whose legacy rows the command now
removed, after reading the row's prefix back as it reads its own copy (a row whose prefix is gone, short of
the legacy backup's item count or another backup's refuses the backup instead, naming the row, with the
legacy backup kept); "already in the store" names an `<arn>` whose catalog row is in the store and AVAILABLE; `deleted`
names a backup that was deleted (the command deleted the copy a stopped run left under its prefix, if any,
and once nothing was left there removed its legacy record; the notes under the line say which, and `--all`
names no deleted backup it found nothing to do for), or an `<arn>` whose catalog row a `DeleteBackup` moved
to `DELETED`. Once its legacy record is removed, `<arn>` of that backup is refused as naming no backup.
`skipped` names a legacy backup that is `CREATING` (not on SQLite, where the command removed it first) or
`DELETING` (`DeleteBackup` again finishes a deletion that stopped, and answers `BackupNotFoundException`) or that was deleted while the command
ran, during its copy included; `failed` names a store or
catalog call that failed, which a later run tries again. A `refused` or `failed` line ends "Its in-catalog
backup is kept" only where one is: not for a deleted backup, nor after a replacement call whose answer did
not come, nor once the claim is lost (a command that took it over may have replaced the backup). The indented lines under a backup's line are its notes: a copy deleted, a copy left and why, a
record removed, a region other than the server's. With `--all` the command goes on past a refused, skipped
or failed backup and exits 1 at the end; it exits 0 when every backup it reached is in the store or deleted.
Before each step that cannot be undone (the manifest's write, each deletion under a prefix, the replacement,
a record's removal) the command waits for one heartbeat of its claim, and before the manifest's write, the
replacement and each deletion of a copy it runs the deletion fence (`extenddb-store.json` still names this
catalog); a claim lost there or earlier, or a root another catalog now owns, stops the run with what it wrote
left and the legacy backup kept, and the next run deletes what is left. A lost claim, a store found unhealthy, a failed
catalog call or a signal stop it with exit 1; a first `SIGINT` or `SIGTERM` is acted on
before the next backup and, inside a copy, at the writer's next step, and the objects the run recorded for
the copy in progress are deleted (a note under the backup's `failed` line says so; a put under way at the
signal may still store its object, which the next run deletes). A replacement already under way when the signal comes
finishes first, and the run then stops, whether or not another backup follows. A second `SIGINT` or `SIGTERM`
exits at once with status 130 and leaves what a kill leaves: the copy in progress under its prefix, which
the next run deletes, and on PostgreSQL, MongoDB and Cassandra the claim held until its heartbeat is older
than `stale_job_after_secs`.

What it refuses, keeping the legacy backup as it is. A refusal before the copy writes nothing, and one after
it deletes the copy, except where the list says the prefix is left:

- **Every backup that 0.1.14 or an earlier release took.** Their backup ids have the 13-digit shape those releases issued
  (13 digits with a hex suffix, or 13 bare digits), and a store prefix carries only the 14-digit shape. Only legacy backups taken by this release
  line migrate: those of a server without a store, with `kind = "disabled"`, and on Cassandra.
- A backup holding an item the item check refuses: a value the wire stores without validating it (#618,
  open in this release: `BatchWriteItem`, `TransactWriteItems`, `UpdateItem` on an absent item in the
  key it creates, and `ImportTable` store an `N` such as `1E126` as written, so a backup taken by this
  release can hold one too), or an item over this instance's `max_item_size_bytes` or key limits. The
  command logs each item's key and attribute, as a failed `CreateBackup` does.
- A SQLite backup taken before catalog 0.0.4, which recorded no table definition, so its vector indexes
  cannot be stated.
- What the legacy restore refuses too (a vector index, a multi-part key); a table name that cannot name a
  store prefix (only dots, or over 255 bytes); a backup name outside 3 to 255 characters of `a-z`, `A-Z`,
  `0-9`, `_`, `-` and `.`; a MongoDB backup with no item collection; an ARN that a catalog row of another
  store holds, or one of the configured store holds while `CREATING` or `FAILED`; an ARN in a partition
  other than `aws`, which no request to this server can address; and, at the replacement, a backup a restore
  target in `CREATING` still reads (`extenddb backup remove-target` removes the target first).
- A backup whose item count the copy does not reproduce ("the in-catalog backup records N items and its read
  gave M"): on PostgreSQL, SQLite and MongoDB the recorded count is wrong, and the legacy restore, which does
  not check the count, still restores it, so the way out below applies. On Cassandra the read was at `ALL`,
  so a replica that alone held some items may have lost them: run `nodetool repair` on the account's
  keyspace and run the command again, and do not take the way out below while a rerun after the repair
  still refuses, since the legacy restore reads at `ONE` and may restore fewer items. A read that a
  `DeleteBackup` ended short is reported `skipped` instead.
- A backup whose backup id a catalog row holds under another ARN or another account (a spelling with another
  region, a row a sync adopted from a copied tree; the backup id is unique in the catalog index on its own), or whose prefix holds a manifest naming another backup or one that does
  not read: the prefix, which carries no region, may hold that row's backup, so nothing under it is deleted.
  If the row is not a backup, remove it with `extenddb backup sync --forget-backup <its arn>` and run the
  command again; look at a manifest that names another backup before deleting it by hand. On Cassandra no
  table indexes the backup id, so only the manifest tells such a prefix. A row of the id that appears
  between the command's read and its replacement refuses the backup there, and the copy is left under the
  prefix for the same reason.
- A backup whose ARN an AVAILABLE catalog row of the configured store holds while its prefix does not read
  back as that backup (nothing there, fewer items than the legacy backup records, or another backup's
  manifest): the legacy backup is the only whole copy, so it is kept and the row named. Forget the row
  (`extenddb backup sync --forget-backup <arn>`) and run the command again, which copies the backup again.
- A deleted legacy backup whose ARN an AVAILABLE catalog row holds: a `backup sync` of a build that
  predates this command adopted a stopped run's copy, so the backup a client deleted is listed again.
  `DeleteBackup` its ARN again to delete it, or keep it; the command deletes nothing.

The way out for a refused backup, with the store configured:

1. Restore it under a new name: `aws dynamodb restore-table-from-backup --backup-arn <legacy arn>
   --target-table-name orders-moved --endpoint-url https://<host>:18443`, and wait for `ACTIVE`. For a
   refused item, correct the items the command's log names in the restored table.
2. `aws dynamodb create-backup --table-name orders-moved --backup-name <name> --endpoint-url
   https://<host>:18443` and wait for `AVAILABLE`. This is a store-backed backup with a new ARN and a new
   `BackupCreationDateTime`, of a table named `orders-moved`.
3. Check the new backup with a drill, then `aws dynamodb delete-backup` the legacy one and `aws dynamodb
   delete-table` the interim table, each with `--endpoint-url https://<host>:18443`.

To keep the original table name, restore into it only once that table is gone: deleting a live table to make
room loses every write since the legacy backup. While the table exists, `create-backup` of it is a
store-backed backup of that name with its current items; keep the legacy backup only for its older contents.
A backup taken by an earlier release may restore without its secondary indexes
(the upgrade manual's Current Status section); take a new backup of each table after an upgrade rather than
moving the old ones. A table with a vector index has no legacy backup this release took (the in-catalog
format refuses it); an earlier release's is refused by the command, as the legacy restore refuses it.

What a migrated backup reports. `BackupSizeBytes` becomes the store's bytes, and `SourceTableDetails`'
`TableSizeBytes` the sum of the copied items' sizes, so both can differ from what the legacy backup
reported; the ARN, the name, the backup id, the creation times and the item count do not change. The
source table recorded is the table the legacy restore would have created, with the table class, TTL and
stream settings it recorded, and with the table's and each index's throughput as the backup recorded
them, so `DescribeBackup` reports the same throughput before and after the migration: an index of a
provisioned table that recorded no throughput, or 0 and 0 (a table created on demand and switched to
provisioned with UpdateTable), still reports that, and a backup taken before catalog 0.0.4 with no
recorded throughput still reports 0 and 0. A restore of the copy creates what the legacy restore
created: such an index gets the table's throughput, and such a table 5 read and 5 write capacity
units. Besides the two sizes, one member of the answer can change: for a source that recorded no index, stream, TTL or SSE
setting (every backup taken before catalog 0.0.4 among them), the legacy `DescribeBackup` omits
`SourceTableFeatureDetails`, and the migrated backup reports it as `{}`, as every store-backed backup
and the service report it. The copy does not keep an `SSESpecification`'s own `KMSMasterKeyId`, only
`SSEType` `KMS`. No answer of the server reports a key id before or after the migration (every SSE
description names the account's `key/default` in the server's region, the region the legacy `DescribeBackup`
names, whatever region the backup's ARN carries), so `DescribeBackup` and a restored table's `DescribeTable`
answer the same.

A run that stops after it wrote some of a backup's objects and before its row (a crash, a lost claim, a
replacement whose answer did not come) leaves the legacy backup in place and the objects under its prefix.
A run that deletes its own copy (after a refusal, a failure or a signal) deletes only the objects it wrote,
each by its key, and on S3 only while the object's `ETag` is the one its put returned (a conditional
`DeleteObject` answered 409 `ConditionalRequestConflict` is sent again, as a conditional put is); on a
filesystem root it moves the file aside, removes it if its size and modification time are its own, and
otherwise puts it back. After a put whose answer did not come (the store may have kept the object), the run
reads the key back and records the object found there with the metadata the store reports; when that read
fails too, the run deletes nothing at that key and leaves it to the next run, since a deletion without a
condition could reach another run's object. On S3 the SDK retries a conditional put whose answer was lost
after S3 stored it, and S3 answers the retry 412: the run then stops on its own object, saying that an object
is already under the key (another run's, or its own put retried), and the next run deletes it. Only the deletion of what a stopped run left, once the command has found no catalog row of the
backup's id and no manifest naming another backup, removes everything under the prefix, and it starts no
removal more than two heartbeat periods after the claim's last confirmed beat. What no check covers is a
store call already under way when the process was stopped (SIGSTOP, a paused VM or container, a suspended
host): it completes when the process resumes, however long the stop. Such a put cannot replace another
run's object; it may add one, which stops the other run at that key. Such a deletion of an object this run
wrote reaches another run's object at that key only on S3 when the two have the same bytes (the same
`ETag`), or on a filesystem root when the process is stopped again between the move aside and the move back,
which leaves the other run's file under a hidden name. A walk under way completes its step under way: one
entry's removal on a filesystem root, one `DeleteObjects` request (up to 1,000 keys) on S3.
`backup sync` never adopts such a prefix while a legacy row holds its ARN, whatever the row's status. A
prefix a run left before its manifest is not a backup to sync, which reports it "not a complete backup: no
manifest"; once the manifest is there, sync skips the prefix with "an in-catalog backup (AVAILABLE) holds
this ARN; run extenddb backup migrate-legacy <arn>",
and, once a `DeleteBackup` deleted the legacy backup, with "an in-catalog backup with this ARN was deleted;
this prefix is a copy a stopped migration left, which extenddb backup migrate-legacy <arn> deletes". The
next run deletes the objects: it writes the copy again while the legacy backup is AVAILABLE; for a deleted
one it deletes them, lists the prefix again and, once nothing is left there, removes the deleted backup's
legacy record, and reports the backup `deleted`, with `<arn>` or `--all`. A backup `DeleteBackup` answered
`DELETED` therefore does not come back as a store-backed backup: its legacy record keeps `backup sync` off the
prefix, and goes only once the prefix is clean. A copy that one run could not delete (the store refused, or
the deletion fence did) is named in a note under the backup's line, and the next run deletes it. The release
that removes the in-catalog reader drops the legacy records with their tables, and its migration refuses while
a deleted legacy record whose backup id has the 14-digit shape remains: run `migrate-legacy --all` after the last
`DeleteBackup` of a legacy backup and before upgrading to that release.

On MongoDB a replacement that committed and stopped before the item collection was dropped leaves the legacy
document `DELETING` with its marker; the next run (`--all`, or `<arn>`) drops the collection and finishes it,
whatever happened to the store-backed backup since. A Cassandra migration that stopped after the row was
converted, or whose conversion's answer did not come, is finished by `migrate-legacy <arn>` (`--all` does
not list it, since it is no longer a legacy row, and the stop names `<arn>`); a conversion whose condition
failed at every attempt (a `DeleteBackup` or a restore's registration changed the row each time) wrote
nothing: the backup is `failed`, its copy deleted and its legacy backup unchanged, and a later run copies it
again; until then the backup is served by `DescribeBackup`, `ListBackups` and `RestoreTableFromBackup` but
`extenddb backup list` does not show it. Run `migrate-legacy <arn>` before deleting such a backup: once its
catalog row is deleted and removed, nothing deletes the item buckets the conversion left in the account's
keyspace until the release that drops `backup_items`.

On Cassandra, `CreateBackup` writes the in-catalog format whether or not a store is configured, so a
Cassandra deployment with a store gains legacy backups every day: run `migrate-legacy --all` after the
backup schedule to keep its backups off the cluster, until a later release writes store-backed backups
there. A backup still being created when it runs is reported `skipped`, and the command exits 1; the next run
copies it.

Memory. The command's peak resident memory did not grow with the backup's size on PostgreSQL, MongoDB
and Cassandra: 48 to 56 MiB for 1,000 and for 100,000 items of the job's measurement shape on PostgreSQL
(75 MiB once, beside a running server), and 56 MiB on MongoDB and 55 MiB on Cassandra,
measured on an earlier revision of the command, Cassandra's table without its GSIs (a debug build, 16 cores,
local NVMe; 8.2 to 12.4 s for 100,000 items). On SQLite it measured 55 to 149 MiB for 1,000
to 250,000 items (7.0 s for 100,000, 17 s for 250,000): the excess is the page cache of the command's
connections, 32 MB at most per connection (`cache_size`), so at most about 32 MB times `pool_size` (10 by
default) whatever the backup's size, and for a small backup it follows the size of the database file.

## What a restore preserves

A restore reproduces what Amazon DynamoDB's does, on every backend, with one gap (a GSI's on-demand throughput):

| Carried across | Not carried across |
|---|---|
| items, with every number's 38 digits | table class (a restore is `STANDARD`) |
| key schema and attribute definitions | stream settings |
| global and local secondary indexes, rebuilt from the items | TTL settings |
| billing mode and provisioned throughput, table and GSI | tags |
| the table's on-demand throughput | a GSI's on-demand throughput (ExtendDB records none) |
| SSE settings | deletion protection |
| vector indexes, into PostgreSQL and SQLite | auto scaling, IAM policies, CloudWatch settings |

Reapply what is not carried by hand after the restore. The overrides of `RestoreTableFromBackup`
(`BillingModeOverride`, `GlobalSecondaryIndexOverride`, `LocalSecondaryIndexOverride`,
`SSESpecificationOverride`, `OnDemandThroughputOverride`, `ProvisionedThroughputOverride`) apply as on the
service; `VectorIndexOverride` is refused.

Across backends: a store-backed backup restores into any backend, with these refusals, each before any table
is created or with the target removed:

- A backup with vector indexes is refused into MongoDB and Cassandra, which have no vector support.
- Into MongoDB, an `N` sort-key value of more than 34 significant digits fails the restore (the sort-key
  column is Decimal128); other numbers keep their 38 digits.

`DescribeTable` on a restored table reports `ItemCount` and `TableSizeBytes` 0 until the table size
refresh rewrites them (every 300 s, PostgreSQL and SQLite only). The differences document's [Backup and Restore](../differences-from-dynamodb.md#backup-and-restore)
section has each of these rows in full, with the multi-part-key preview and the restore's error texts.

## Moving data to and from Amazon DynamoDB

The backup format is the DynamoDB S3 export layout: each backup's `data/` directory holds gzip files of
DynamoDB JSON, one `{"Item": {...}}` object per line, beside the export's `manifest-summary.json` and
`manifest-files.json`, plus ExtendDB's own `extenddb-manifest.json` and its checksum file.

From ExtendDB to Amazon DynamoDB: upload a backup's `data/` files to an S3 bucket and run the service's
`ImportTable` with `InputFormat` `DYNAMODB_JSON`, `InputCompressionType` `GZIP`, an `S3BucketSource` whose
`S3KeyPrefix` is that directory, and `TableCreationParameters` built from the backup: the key schema from
`describe-backup`'s `SourceTableDetails`, the GSIs from its `SourceTableFeatureDetails` (for an on-demand
table give no `ProvisionedThroughput`, the table's or a GSI's: the backup reports each as 0 and 0, which
the SDK's parameter validation refuses; `BillingMode` comes from `SourceTableDetails`), and the attribute
types (`AttributeDefinitions`, which neither carries) from the
`source_table` object of the backup's `extenddb-manifest.json`. `TableCreationParameters` has no member for
local secondary indexes, so the service's import creates none; a table with LSIs arrives without them. That is
the layout the service's import reads; this release has not run the import against the service.

From Amazon DynamoDB to ExtendDB: export the table to S3 with `DYNAMODB_JSON`, download the export's data
files, decompress them and concatenate them into one file under an `[import]` path, in the calling account's
directory (`<import path>/<account id>/`), then call ExtendDB's `ImportTable` with a `FileSource` naming that
file and `InputFormat` `DYNAMODB_JSON`. Name the file by its canonical path in `FileSource.Path`: a path
through a symbolically linked directory is refused, "Path must resolve under one of the configured allowed
paths", whether or not the `[import] paths` entry is itself written through that link, and a file that is
itself a symbolic link is refused with `ValidationException` "Symbolic links are not allowed in import/export
paths". ExtendDB's `ImportTable` reads one uncompressed local file (a gzip file is refused, "I/O error reading
import file at line 1"), creates the table from `TableCreationParameters`, reads the whole file before it
writes the first item, completes before it answers, and skips the items that fail validation (keys that do not
match the key schema, an item over the size limit), counting them in `ErrorCount`; the file is bounded by
`max_import_file_bytes` (10 GiB) and `max_import_item_count` (10 million). The same works for one of
ExtendDB's own backup data files.

ExtendDB's `ExportTableToPointInTime` writes one uncompressed DynamoDB JSON file under an `[export]` path, in
the calling account's directory, at the path the request's `FilePath` member names (an ExtendDB member; a
request without it reads `S3Prefix` as the path, and `S3Bucket` is accepted and ignored, so a request naming
neither path is refused, "Either FilePath or S3Prefix must be provided"). It reads the table as it changes, so it is not a consistent snapshot. Reading a store prefix or a
DynamoDB export directly, with `ImportTable` or a restore, is planned (#748) and not in this release; `backup
sync` adopts only prefixes with an ExtendDB manifest.

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](../../LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
