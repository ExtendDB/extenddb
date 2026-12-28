---
description: "Each DynamoDB service quota and whether ExtendDB enforces it."
---

# Limits

Last updated: 2026-12-16

Source: [AWS DynamoDB Service Quotas](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/ServiceQuotas.html)

## Legend

- **Enforced**: ExtendDB validates and rejects requests that exceed this limit
- **Partial**: ExtendDB enforces the limit in some but not all code paths
- **Not enforced**: ExtendDB accepts requests that would exceed this limit on the DynamoDB service
- **N/A**: Limit does not apply to ExtendDB (e.g., provisioned throughput billing, global tables)

## Read/Write Throughput

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| Per-table RCU (provisioned) | 40,000 | Partial | `LimitsConfig::per_table_max_rcu`, configurable. CreateTable, ImportTable and UpdateTable check it. RestoreTableFromBackup does not check it. |
| Per-table WCU (provisioned) | 40,000 | Partial | `LimitsConfig::per_table_max_wcu`, configurable. CreateTable, ImportTable and UpdateTable check it. RestoreTableFromBackup does not check it. |
| Per-table read request units (on-demand) | 40,000 | Enforced | Default ceiling 12,000 RCU; an `OnDemandThroughput` read cap is stored but not enforced; the bucket starts with one second of the rate and accumulates unused capacity up to 300 seconds of it |
| Per-table write request units (on-demand) | 40,000 | Enforced | Default ceiling 4,000 WCU; an `OnDemandThroughput` write cap is stored but not enforced; the bucket starts with one second of the rate and accumulates unused capacity up to 300 seconds of it |
| Per-account RCU (provisioned) | 80,000 | Partial | `LimitsConfig::per_account_max_rcu`, configurable. CreateTable, ImportTable and UpdateTable check it. RestoreTableFromBackup does not check it. |
| Per-account WCU (provisioned) | 80,000 | Partial | `LimitsConfig::per_account_max_wcu`, configurable. CreateTable, ImportTable and UpdateTable check it. RestoreTableFromBackup does not check it. |
| Minimum throughput per table/GSI | 1 RCU / 1 WCU | Enforced | `validate_provisioned_throughput` rejects < 1 |
| Provisioned capacity decrease limit | 27 per day (4 + 1/hour) | Not enforced | No decrease tracking implemented |
| Table class changes | 2 per table in 30 days | Enforced | UpdateTable counts the changes of a table's class. After two in 30 days, it refuses a `TableClass` that names `STANDARD` or `STANDARD_INFREQUENT_ACCESS` with no other member, the class in force included, with `LimitExceededException`. A `TableClass` equal to the class in force and the class that CreateTable sets are not counted. UpdateTable serves a `TableClass` beside another member and does not count it |
| Reserved capacity per account | 1,000,000 units | N/A | ExtendDB has no reserved capacity concept |

## Tables

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| Maximum tables per account per region | 2,500 (adjustable to 10,000) | Partial | `LimitsConfig::max_tables_per_account`, configurable. CreateTable and ImportTable check it. RestoreTableFromBackup does not check it. |
| Table size | No practical limit | Enforced | ExtendDB has no table size limit |
| Table name length | 3 to 255 characters | Enforced | `validate_table_name`, `LimitsConfig` |
| Table name character set | `[a-zA-Z0-9_.-]` | Enforced | `validate_table_name_chars` |
| Key attribute name length | 1 to 255 characters | Partial | `validate_key_attribute_name_lengths` checks the key schemas and attribute definitions of a CreateTable. UpdateTable's GSI `Create`, ImportTable and RestoreTableFromBackup do not check the length. DynamoDB also refuses a key attribute name of more than 255 UTF-8 bytes, which ExtendDB accepts |

## Items

| Limit | DynamoDB Value | Status | Notes                                                                         |
|-------|---------------|--------|-------------------------------------------------------------------------------|
| Maximum item size | 400 KB (409,600 bytes) | Enforced | `LimitsConfig::max_item_size_bytes`. The engine enforces it on PutItem, BatchWriteItem, the transaction Put path and ImportTable; the PostgreSQL and SQLite storage layers enforce it on UpdateItem and the transaction Update path. Cassandra applies a fixed 409,600 to the finished item of an update with the put wording; MongoDB applies no limit on updates. The sizing calculation (item bytes, number cost, and the two UpdateItem limits) lives in [differences-from-dynamodb.md](differences-from-dynamodb.md#item-size). |
| Partition key size | 1 to 2,048 bytes | Enforced | `validate_key_sizes`, `LimitsConfig::max_partition_key_size_bytes`; on Query, `validate_query_key_sizes` checks each partition key value in the key condition, and the sum of the partition key values of an index with several HASH attributes |
| Sort key size | 1 to 1,024 bytes | Enforced | `validate_key_sizes`, `LimitsConfig::max_sort_key_size_bytes`; on Query, `validate_query_key_sizes` adds up the sort key values of the key condition, one per attribute (any operator; a `BETWEEN` counts its larger bound), and checks the total |
| Attribute name size | 1 to 65,535 bytes (64 KB) | Enforced | `validate_attribute_name_sizes`, `validate_expression_attribute_name_sizes`, `validate_attribute_updates_name_sizes`, `LimitsConfig::max_attribute_name_bytes`; UTF-8 bytes, top-level names and map keys at every depth. PutItem, BatchWriteItem.PutRequest, TransactWriteItems.Put and ImportTable check the item. PutItem, UpdateItem, DeleteItem and every TransactWriteItems member (Put, Update, Delete, ConditionCheck) check every `ExpressionAttributeNames` value and every map key inside every `ExpressionAttributeValues` value; UpdateItem also checks the names and values of `AttributeUpdates`. PutItem and UpdateItem report the name ahead of the table lookup; UpdateItem also reports it ahead of the condition and the index-key checks. TransactWriteItems checks every member, and BatchWriteItem every PutRequest, before any table lookup, so neither a missing table (in any member) nor a PutRequest item missing its key is reported first; a transaction fails as a whole with a top-level ValidationException. With an over-limit name in both expression maps, UpdateItem reports the `ExpressionAttributeNames` placeholder and a transacted Update or Put reports the `ExpressionAttributeValues` placeholder; a transacted Put with a long item name and a long `ExpressionAttributeNames` value reports the placeholder, a standalone PutItem the item. The message depends on the request form (`AttributeNameRequestForm`): PutItem, UpdateItem and DeleteItem answer `1 validation error detected: Attribute name is too large, must be less than 65536 bytes`, followed by ` for key #n` when the name came through `ExpressionAttributeNames`; a TransactWriteItems member answers `ExpressionAttributeNames contains invalid value: Attribute name is too large, must be less than 65536 bytes for key #n`, or `ExpressionAttributeValues contains invalid value: ... for key :v` for a map key inside a value; TransactWriteItems.Put and BatchWriteItem.PutRequest answer `Attribute name is too large, must be less than 65536 bytes` for a name in the item. |
| Attribute nesting depth | 32 levels | Enforced | `validate_item_nesting_depth`, applied on PutItem, UpdateItem, BatchWriteItem.PutRequest, TransactWriteItems.Put, ImportTable |
| Document path nesting | 32 levels | Partial | `MAX_PATH_LEVELS` in `extenddb_core::expression`: a path counts its first attribute and each attribute or index step (a `#name` is one level, a quoted PartiQL name is one). A path of 33 levels or more is refused with `The document path has too many nesting levels; nesting levels: N` in UpdateExpression (targets and values), ConditionExpression, FilterExpression, KeyConditionExpression, ProjectionExpression, a PartiQL `UPDATE` (targets, SET values and WHERE) and a PartiQL `SELECT` or `DELETE` `WHERE`, after the syntax and an undefined name in that path or one written ahead of it, and ahead of every value, function, operand, section and overlap check. A KeyConditionExpression gives the nesting text in place of the nested-attribute refusal, in one pass in text order: a path's names, then its levels, then the next value or path, so the names in the path, and the names and values written ahead of it, come first (#597 measured that order). A TransactWriteItems Update reads its ConditionExpression ahead of its UpdateExpression (#1543), so a fault in the condition comes ahead of a deep UpdateExpression path and of every other update fault, a syntax error included, as the service answers (#597 measured the depth row on 2026-11-12, and `SET q = :v junk` with the condition `#zz = :v` was measured on 2026-12-09). A PartiQL `UPDATE` takes its targets in written order and compares each with the ones ahead of it, and a ProjectionExpression compares the paths ahead of a deep path first. The `SELECT` and `DELETE` `WHERE` answer was measured once each on us-east-1 (`WHERE pk = 'x' AND sk = 's' AND a.b1...b32 = 1`, 33 levels), and the other WHERE shapes are not. A PartiQL `SELECT` or `DELETE` `WHERE` on a table that does not exist answers `ResourceNotFoundException` where the service refuses a 33-level path before the table lookup (known difference). Not covered: a PartiQL `SELECT` projection (#1695); a reserved word later in the expression is still reported first (#1567). |
| Number of attributes per item | No practical limit | Enforced | ExtendDB has no per-item attribute count limit                                |

## Secondary Indexes

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| GSIs per table | 20, vector indexes included | Partial | `LimitsConfig::max_gsis_per_table`, configurable. CreateTable counts the GSIs and vector indexes (`validate_gsi_count`), and so does an UpdateTable GSI `Create` (`refuse_past_the_gsi_limit`). An UpdateTable vector index `Create` is not counted |
| LSIs per table | 5 | Enforced | `validate_lsi_count`, `LimitsConfig::max_lsis_per_table`, configurable |
| Projected attributes across all indexes | 100 | Enforced | `validate_projected_attribute_total`: every `NonKeyAttributes` entry of every GSI and LSI counts, on CreateTable (and so RestoreTableFromBackup) and UpdateTable's GSI Create |
| Index name length | 3 to 255 characters | Enforced | `validate_index_name` |
| Index name character set | `[a-zA-Z0-9_.-]` | Enforced | `validate_index_name` |
| LSI item collection size | 10 GB | Not enforced | No item collection size tracking |

## Query and Scan

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| Response size per page | 1 MB (1,048,576 bytes) | Enforced | `read_helpers.rs` reads from storage in chunks and stops at the 1 MB page budget; applies whether or not items pass `FilterExpression` |
| `Limit` parameter (max items evaluated) | No maximum | Enforced | Honored in query/scan |
| Filter expression size | 4 KB | Enforced | `check_expression_size`, `LimitsConfig::max_expression_length_bytes` (raw bytes, pre-substitution) |
| Projection expression size | 4 KB | Enforced | `check_expression_size`, `LimitsConfig::max_expression_length_bytes` |
| Condition expression size | 4 KB | Enforced | `check_expression_size`, `LimitsConfig::max_expression_length_bytes` |
| Update expression size | 4 KB | Enforced | `check_expression_size`, `LimitsConfig::max_expression_length_bytes` |
| Key condition expression size | 4 KB | Enforced | `check_expression_size`, `LimitsConfig::max_expression_length_bytes` |
| Condition or filter expression with its names and values | 1 MB (1,048,576 bytes): the text plus, once per use, each name and value it holds | Enforced | `check_resolved_expression_size`, `LimitsConfig::max_resolved_expression_bytes`; not applied to PartiQL statements |
| Operators and functions in an expression | 300 | Enforced | `validate_operator_count`, `LimitsConfig::max_expression_operators`; condition, filter and key condition expressions, not on TransactWriteItems |
| Operands of an `IN` list | 100 | Enforced | `MAX_IN_OPERANDS`. The semantic pass (`walk_condition`) checks it after the operands of the list in condition, filter and key condition expressions, TransactWriteItems included. The PartiQL parser and the SearchVectors filter walk check the same limit. The legacy `ScanFilter`, `QueryFilter` and `Expected` are not counted, as on DynamoDB (measured 2026-12-15) |
| Document path length in an expression | 32 elements (each attribute name and list index counts as one) | Enforced | Every expression kind: `Invalid <Kind>: The document path has too many nesting levels; nesting levels: <n>`. Checked path by path in the order the paths appear, after each path's `#name` references, so an undefined `#name` in an earlier path or inside the long path is reported first, as on the service. A KeyConditionExpression checks its `:value` references in the same pass. A syntax error anywhere in the expression is reported first. Outside an UpdateExpression, ExtendDB checks reserved words on the whole expression before any path, where the service checks them in the same walk, so a long path followed by a reserved word answers the reserved word error |
| Expression attribute names | 2 MB total | Not enforced | Per-entry key/value validated (`serde_helpers`); no aggregate size validation |
| Expression attribute values | 2 MB (2,097,152 bytes) total, each placeholder counted with its value | Enforced | `check_expression_values_size`, `LimitsConfig::max_expression_values_bytes`; not applied to PartiQL statements |

## Batch Operations

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| BatchGetItem: max keys | 100 | Enforced | `MAX_BATCH_GET_KEYS` in `batch_get_item.rs` |
| BatchGetItem: response size | 16 MB | Enforced as measured | Keys over a per-table and a per-request byte budget go to `UnprocessedKeys` (`RESPONSE_BYTES_BUDGET`, `table_bytes_budget` in `batch_get_item.rs`); fitted to 389 KB items under distinct partition keys: a table of 20 keys or fewer is read whole, and a table of 21 keys or more is cut as 21 to 40 keys are. The service cuts a table of 11 to 20 keys on every key set measured, so such a table returns more items here (one table of 20 keys with ProjectionExpression `pk`: 20 here at 1920.0, 12 on the service at 1160.0; two such tables: 40 here, 26 or 28 on the service). From 7 to 10 keys the service cuts only some key names. Items of 200 KB, keys under one partition key and lists of 100 keys come back with more items than on the service |
| BatchWriteItem: max operations | 25 | Enforced | `MAX_BATCH_WRITE_ITEMS` in `batch_write_item.rs` |
| BatchWriteItem: max item size | 400 KB | Enforced | Item size validated per item |
| BatchWriteItem: max request size | 16 MB | Not enforced | No aggregate request size limit |

## Transactions

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| TransactWriteItems: max items | 100 | Enforced | `MAX_TRANSACT_WRITE_ITEMS` in `transact_write_items.rs` |
| TransactGetItems: max items | 100 | Enforced | `MAX_TRANSACT_GET_ITEMS` in `transact_get_items.rs` |
| TransactGetItems and ExecuteTransaction reads: response size | 4 MB | Enforced | `check_response_size` in `transact_get_items.rs`. Each returned item (after the projection) counts 8 bytes. Each of its attributes counts 1 byte, its name after the varint of the name's length, and its value. A string, number or binary value counts its size after the varint of that size, `BOOL` 1 byte and `NULL` none. A set counts the varint of its element count and each element's size after the varint of that size. A list or a map counts `P` bytes and the varint of `P`. `P` is the varint of the element count, the varint of the list's or map's item size, and `E`. `E` gives each element 1 byte and its value, and each map entry also its name after the varint of its length. A key with no item, and an item with no attribute, count 4 bytes. Over 4 MiB answers `ValidationException` "Payload in response is too large." (measured 2026-12-13 on 29 configurations of every attribute type). The 2026-12-15 measurements add lists and maps with an item size of 127, 128, 16,383 and 16,384 bytes. They also add a list, a string set and a map of 16,384 elements. |
| Transaction request size | 4 MB | Not enforced | No aggregate request size validation |
| Items per transaction across tables | No limit on table count | Enforced | ExtendDB supports cross-table transactions |

## DynamoDB Streams

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| Simultaneous shard readers | 2 (1 for global tables) | Not enforced | No concurrent reader tracking |
| Max write capacity with streams (provisioned) | 40,000 WCU | Enforced | Same as table WCU limit |
| GetRecords: max records per call | 1,000 | Enforced | A `Limit` under 1 answers `1 validation error detected: Value at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1`, a `Limit` over 1000 answers `One or more parameter values were invalid: Limit should be less than or equal to 1000` (both measured 2026-10-25) |
| GetRecords: size of a page | The page ends with the record that brings it to about 512 KiB, each INSERT record counting its item's size plus about 436 bytes | Enforced | `records_in_page` in `crates/engine/src/streams.rs`: a record counts its stored `SizeBytes` plus 436 bytes, a REMOVE record 436 bytes, and the page ends at 524,288 bytes. `handle_get_records` reads storage in batches of 16, 32, 64 and more records until the page total or the `Limit`. Measured 2026-12-16 on INSERT records of one shard: five 389,131-byte items come in pages of 2, 2 and 1, three of 260,000 bytes in one page, three of 262,000 bytes in pages of 2 and 1, 100 of 10,000 bytes in pages of 51 and 49. The 524,288 bytes and the 436 bytes a record are a fit to these pages, which with 436 bytes a record allow a total above 523,322 and up to 524,312 bytes. The service sometimes ends a page sooner, at a point that the request does not show. KEYS_ONLY, OLD_IMAGE and NEW_AND_OLD_IMAGES records count like NEW_IMAGE ones. MODIFY and REMOVE records: see "`GetRecords` page size" in `differences-from-dynamodb.md` |
| Shard iterator lifetime | 15 minutes | Enforced | Iterators older than 15 minutes are rejected with `ExpiredIteratorException` |

## API-Level Limits

| Limit | DynamoDB Value | Status | Notes                                    |
|-------|---------------|--------|------------------------------------------|
| ListTables: max per page | 100 | Enforced | `LimitsConfig::list_tables_max_per_page` |
| DescribeTable: request rate | No specific limit | N/A | ExtendDB does not rate-limit             |
| TagResource: max tags per resource | 50 | Not enforced | No tag count validation                  |
| Tag key length | 1 to 128 UTF-16 code units | Enforced | `validate_tags` in `crates/core/src/validation/tag.rs` |
| Tag value length | 0 to 256 UTF-16 code units | Enforced | `validate_tags` in `crates/core/src/validation/tag.rs` |

## Import from Amazon S3

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| Concurrent import jobs | 50 | N/A | ExtendDB import is synchronous, single-threaded |
| Max S3 objects per import | 50,000 | N/A | ExtendDB imports from local files |
| Total import size | 15 TB (us-east-1/us-west-2/eu-west-1), 1 TB (other) | N/A | No size limit on local import |

## Table Export to Amazon S3

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| Concurrent export tasks | 300 | N/A | ExtendDB export is synchronous, single-threaded |
| Total in-flight export size | 100 TB | N/A | No size limit on local export |
| Incremental export window | 15 minutes to 24 hours | N/A | ExtendDB does not support incremental export |

## Backup and Restore

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| Concurrent restores | 50 | Partial | Every backend: one server process runs at most `[backup] max_concurrent_jobs` (default 4, at most 1024) backup and restore jobs at once, `CreateBackup` and `RestoreTableFromBackup` together and not per account; a request that finds every slot held waits up to 30 s for one (holding nothing while it waits: the permit is the last of its checks) and is then refused with `LimitExceededException` ("Too many backup and restore jobs are running on this server (at most N at once, the [backup] max_concurrent_jobs bound); retry later") and creates nothing (storage-level and engine tests; measured on PostgreSQL with `max_concurrent_jobs = 1` on an earlier build that did not wait: a running restore made a CreateBackup and a second restore refuse in under 60 ms). On PostgreSQL `pool_size` and `catalog_pool_size` are raised to at least `2 * max_concurrent_jobs + 10` so every admitted job has a connection. SQLite also bounds the snapshot slots `CreateBackup` and table snapshots (#395) share, a count derived from `[storage.sqlite] pool_size` (the formula is stated once, on that setting's documentation in `SqliteConfig`; 4 for the default pool) so half the pool stays free for ordinary requests; a server raises a smaller `pool_size` to `2 * (max_concurrent_jobs + 1)`, at most 34 (the slots are capped at 16), with a warning naming both numbers, so the slot bound refuses no job the `max_concurrent_jobs` permit admitted (no change at the defaults: a pool of 10 has 4 slots for 4 jobs); above 16 jobs a 17th concurrent job is refused by the slot. A `CreateBackup` that finds no slot free is refused at once with the same `LimitExceededException`, its parenthesis naming that bound and its count in place of `max_concurrent_jobs` ("at most N at once, the [storage.sqlite] pool_size snapshot-slot bound"); PostgreSQL bounds open table snapshots at half its (raised) pool the same way, naming `[storage.postgres] pool_size snapshot-slot`; a PostgreSQL job whose dedicated claim connection the database server refuses is refused with the same exception naming the server's connection slots ("the database server has no connection slot left for the job"), with no count; the same error while `extenddb backup purge` holds the catalog's maintenance claim names a backup maintenance command and the claim, not a bound. A restore request on any backend that is not registered within 60 seconds (`RESTORE_REGISTRATION_TIMEOUT`) answers an internal error while the restore continues in the background. A restore from an S3 store holds the compressed backup size at `spool_path` while it runs; a restore's write batch on SQLite and Cassandra is bounded at 32 MiB of item text, measured on the serialized item (not on the service's `item_size_bytes`), and on Cassandra the item is serialized once more to measure it, a CPU cost per item the bound buys; a restore ends by counting the target against the manifest's item total, which on Cassandra is a full `COUNT(*)` of the restored table (one scan of a CREATING table, run once per restore and once more on a resume without recorded progress; no run has measured its cost past 12,000 rows, the largest Cassandra restore measured; a transient failure of this count is retried a few times, and a count that keeps failing leaves the record RUNNING for the reconciler to resume rather than failing the restore and removing its loaded target) |
| `BackupName` and `TableName` on `CreateBackup`, `TableName` on `ListBackups` | Length 3 to 255, `[a-zA-Z0-9_.-]+` | Enforced | The service model's constraints, with its texts ("1 validation error detected: Value '<v>' at 'backupName' failed to satisfy constraint: ...", "2 validation errors detected: ...; ..." when length and pattern both fail). Length is counted in characters. `BackupName` takes the model's 3 to 255; a `TableName` member takes the deployment's `[limits]` `min_table_name_length` and `max_table_name_length` (defaults 3 and 255), as `CreateTable` does, so a table the deployment can create can be listed and backed up whatever its name, as on the service: a name over 255 bytes (with `max_table_name_length` raised) or made only of dots fits no store prefix, so the store-backed create refuses it before it opens a snapshot or writes a row, and the in-catalog create (no store, Cassandra) carries it (see the differences document's backup creation row). Both members may also be the table's ARN; an ARN whose region is not the server's is `ValidationException` "1 validation error detected: Invalid AWS region in '<arn>'", the service's text. The value is echoed in the message as sent |
| `BackupArn` | 37 to 1024 characters | Maximum enforced; minimum implied | An ARN that starts with whitespace, or whose backup id, counted as sent with its line terminator, is one or two UTF-16 code units that end in whitespace, is `ValidationException` "Invalid Backup ARN". Then one trailing line terminator (`\n`, `\r\n`, `\r`, U+0085, U+2028 or U+2029) is stripped. `ValidationException` "Invalid Backup ARN" answers an absent, null or empty value and a string not of the backup ARN shape. It also answers a table name outside `[a-zA-Z0-9_.-]`, a value over 1024 bytes and a backup id under 3 UTF-16 code units, counted as sent. A backup id of 3 or more UTF-16 code units that is not one is "Invalid Request: BackupArn is not valid". So is an id with a control character or a `:` in it. So are an ARN of the caller's account in another partition or naming another service, and a region outside `[a-z0-9-]`. The service's id shape in upper-case hex is `BackupNotFoundException` in the `aws` partition. A backup ARN of another account gets the answer for another account before these checks: `AccessDeniedException` for an account the server does not hold. The server refuses one whose table name is outside the pattern first, with "Invalid Backup ARN" (#1354). On a restore, any other ARN whose account field is not the caller's, an S3 ARN included, is `AccessDeniedException` "Access is denied". `DescribeBackup` and `DeleteBackup` answer "Invalid Backup ARN" to such an ARN when it is not a table ARN (#1354). A restore answers the backup id, the region, the partition and the service after its `TargetTableName`. No minimum is checked: the shortest string of the right shape is longer than 37 characters. Another region of the caller's account resolves (the server's region is tried first, then the ARN as written). `ListBackups`'s `ExclusiveStartBackupArn` must also match the account, the region, and `TableName` when given |
| `ListBackups` page size | 100 | Enforced | `Limit` 1 to 100, default 100; more rows come back through `LastEvaluatedBackupArn` and `ExclusiveStartBackupArn`. Each request reads every backup of the account (or of the table, with `TableName`) and pages in memory, so walking N backups reads about N²/100 rows. `TimeRangeLowerBound`, `TimeRangeUpperBound`, and `BackupType` filter the list before paging; a bound before the epoch, or a lower bound above the upper bound ("Time range lower bound must be less than or equal to upper bound"), is `ValidationException` |
| Backup store | A backup lives in the service's own storage | N/A | `[backup.store]` selects where CreateBackup writes its backups on PostgreSQL, SQLite and MongoDB (Cassandra, any backend without a store, and SQLite on a platform where the serve lock is not taken (not Unix), write the in-catalog format) and where restores and deletes of store-backed backups read: a filesystem root (`backups/` beside a SQLite database file when the section is absent), an S3 bucket and prefix, or `disabled`. The knobs are `[backup]`: `data_file_target_bytes` 64 MiB (minimum 32 MiB), `heartbeat_interval_secs` 15, `stale_job_after_secs` 300 (at least three heartbeats), `failed_row_retention_secs` 7 days, `reconcile_interval_secs` 60, `max_concurrent_jobs` 4 per instance, `spool_path` (required with an S3 store except beside a SQLite database file). A filesystem store holds every backup's compressed size under its root, beside the database on the SQLite default, and `extenddb destroy` leaves it; a restore from an S3 store holds the compressed backup size at `spool_path` while it runs. Instances that share a catalog must share one store root; an unhealthy store refuses CreateBackup where it writes to the store and the restore and delete of store-backed backups with `ValidationException` naming the store's kind, and the server keeps serving (`/health` reports `degraded`). See the admin guide's `[backup.store]` |
| Backup data file | Not specified | N/A | A data file holds one item per line as DynamoDB JSON, gzip-compressed, in key order on a table whose key schema is orderable (`item_order` in the manifest); a line is at most 32 MiB (`MAX_LINE_BYTES`, which holds the largest line a 400 KB item can expand to, 27.7 MB); a file closes at the first item that takes its uncompressed bytes to or past `[backup] data_file_target_bytes` (default 64 MiB, minimum 32 MiB, the line cap), so it exceeds the knob by less than one line. The snapshot streams on PostgreSQL and SQLite page the table by key and cut each page at 64 MiB of item text (`SNAPSHOT_FETCH_BYTES`, a constant), so a page holds at most that plus one row; MongoDB's batches are bounded by the server's 16 MiB reply |
| Backup contents | Key schema, attribute definitions, items, indexes, billing mode, provisioned throughput, on-demand throughput (table and GSI level), SSE. Table class is not carried (a restore is `STANDARD`) | Partial | ExtendDB restores the same set, except a GSI's on-demand throughput (it records none per index); table class is not restored, as on the service. Streams, TTL, tags, and deletion protection are not restored, as on the service (a store-backed backup's manifest records the stream specification and TTL for `DescribeBackup`). With a configured store on PostgreSQL, SQLite and MongoDB the backup is written under the store's root and restores into the backend that took it, and into another backend once `extenddb backup sync` has given the backup a row in the target's catalog (the differences document's "Where backups live" row). Vector indexes are restored where the target supports them, and a backup of a multi-part-key table (the `limits.allow_multipart_table_keys` preview) restores with its item set intact (the engine's `a_multi_part_key_manifest_is_registered` and `tests/test_backup_job.py`'s multi-part cell, which restores such a backup on a server with the preview enabled and compares the restored item set with the source's); without one, and on Cassandra, it is stored inside the database the server uses, so take database-level backups for off-host copies there |
| Point-in-time recovery | 35-day window | N/A | Not supported: `UpdateContinuousBackups` refuses to enable it (`ContinuousBackupsUnavailableException`) and `RestoreTableToPointInTime` refuses every restore (`PointInTimeRecoveryUnavailableException`); use on-demand backups (see differences-from-dynamodb.md) |
| `RestoreTableFromBackup` overrides | `BillingModeOverride`, `ProvisionedThroughputOverride`, `GlobalSecondaryIndexOverride`, `LocalSecondaryIndexOverride`, `SSESpecificationOverride`, `OnDemandThroughputOverride`, `VectorIndexOverride` | Partial | All but `VectorIndexOverride` are applied as the service applies them: an index override list replaces the backup's indexes of that kind (empty restores none, a subset restores those, a GSI entry's throughput is the restored index's), `OnDemandThroughputOverride` is the restored table's on-demand throughput on an on-demand restore. Refused with `ValidationException` before the target is created: an index the backup does not have or a changed index definition, a throughput member contradicting the billing mode, `{0, 0}`, a `PROVISIONED` restore of a GSI without throughput ("Invalid Request: Must override ProvisionedThroughput if BillingMode is overridden to PROVISIONED for index <name>" with `BillingModeOverride` `PROVISIONED`, "Invalid Request: Must specify provisioned throughput for index <name>" without it), a GSI entry's `OnDemandThroughput` that sets a member on a `PROVISIONED` restore (on an on-demand restore it is accepted and not recorded), and `VectorIndexOverride`. See differences-from-dynamodb.md |

## Global Tables

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| MRSC global tables | 400 | N/A | ExtendDB does not support global tables |
| Backfill data per account/region/day | 10 TB | N/A | ExtendDB does not support global tables |

## Contributor Insights

| Limit | DynamoDB Value | Status | Notes |
|-------|---------------|--------|-------|
| All Contributor Insights quotas | Various | N/A | ExtendDB does not support Contributor Insights |

## Summary

### Enforcement Coverage

| Category | Enforced | Partial | Not Enforced | N/A |
|----------|----------|---------|--------------|-----|
| Throughput | 5 | 0 | 1 | 2 |
| Tables | 4 | 0 | 0 | 0 |
| Items | 6 | 0 | 0 | 0 |
| Secondary Indexes | 5 | 0 | 1 | 0 |
| Query/Scan | 2 | 0 | 5 | 0 |
| Batch Operations | 4 | 0 | 1 | 0 |
| Transactions | 4 | 0 | 1 | 0 |
| Streams | 3 | 0 | 1 | 0 |
| API-Level | 3 | 0 | 1 | 1 |
| Import/Export/Backup | 2 | 2 | 0 | 7 |
| Global Tables | 0 | 0 | 0 | 2 |
| Contributor Insights | 0 | 0 | 0 | 1 |
| **Total** | **38** | **2** | **11** | **13** |

### Unenforced Limits Requiring Tracking

The following unenforced limits are tracked in the repository's [technical debt ledger](https://github.com/ExtendDB/extenddb/blob/main/docs/technical-debt.md):

1. **Provisioned capacity decrease limit** (27/day): would require per-table decrease counter with hourly replenishment
2. **LSI item collection size** (10 GB): requires per-partition size tracking in storage layer
3. **Expression aggregate size limits**: the 2 MB total of names and values together requires adding the names to `check_expression_values_size`. The 1 MB limit of an update expression or a key condition expression with the values it uses, and of a projection expression with the names it uses, requires `check_resolved_expression_size` on those expressions. (The 2 MB values limit, the 1 MB condition and filter limit, and the per-expression 4 KB limits for condition/filter/projection/update/key-condition are enforced.)
4. **BatchWriteItem request size** (16 MB): requires aggregate request size tracking
5. **Transaction request size** (4 MB): requires aggregate request size tracking
6. **Tag count per resource** (50): requires count validation in TagResource

---

## License

Copyright 2026 ExtendDB contributors. Licensed under the Apache License, Version 2.0.
See [LICENSE](https://github.com/ExtendDB/extenddb/blob/main/LICENSE) for the full text.

This software is provided "as is" without warranty of any kind. ExtendDB is an open
source project maintained by AWS. It is not Amazon DynamoDB or an AWS service.
"DynamoDB" is a trademark of Amazon.com, Inc. or its affiliates.
