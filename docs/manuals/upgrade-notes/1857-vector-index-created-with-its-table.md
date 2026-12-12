### A vector index created with its table is CREATING until the table is ACTIVE

**What changed** (fixes #1857). On PostgreSQL and SQLite, a vector index that CreateTable creates with its table now has the status of the table. DynamoDB reports it so (measured 2026-12-12). The CreateTable answer reports each vector index `CREATING` while the table is `CREATING`. On PostgreSQL, DescribeTable does too, until the table and the index turn `ACTIVE` together. Earlier versions reported the index `ACTIVE` in the CreateTable answer, and on PostgreSQL in DescribeTable. With a `control_plane_delay_seconds` of 0 the table is `ACTIVE` at once, and the answers report `ACTIVE` as before.

RestoreTableFromBackup of a table with vector indexes now answers each vector index with no `IndexStatus`. DescribeTable of the target omits it until the restore ends, as DynamoDB does. Earlier versions reported the index `ACTIVE` in the RestoreTableFromBackup answer, and in DescribeTable on PostgreSQL. SQLite's DescribeTable reported it `CREATING`.

**Who is affected.** A client or tool that reads `IndexStatus` from these answers and expects `ACTIVE`. A client that waits for the index to report `ACTIVE` now waits until the table is `ACTIVE`, and its first SearchVectors or PutItem is then served.

A multi-server PostgreSQL deployment during a rolling upgrade. A server of an earlier version activates a table without its vector index. The index then stays `CREATING` until the stuck-build sweep of a server rebuilds it, within about 60 seconds. Until then SearchVectors on it answers `ValidationException` "The table does not have the specified index: <name>", and during the rebuild DescribeTable reports `Backfilling` true. Until every server runs this version, an older server reports the vector index of each table it creates `ACTIVE` while the table is `CREATING`. Its sweep can also rebuild the vector index of a `CREATING` table to `ACTIVE` before the table.

No catalog migration or configuration change is required.
