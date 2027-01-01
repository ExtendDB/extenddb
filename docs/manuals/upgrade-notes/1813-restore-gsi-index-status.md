### DescribeTable of a restore target answers its GSIs with no IndexStatus

**What changed** (fixes #1813). While RestoreTableFromBackup creates the target table, DescribeTable now answers each GSI of the target with no `IndexStatus`. DynamoDB answers so (measured 2026-12-29). The first DescribeTable after the restore has the table and each GSI `ACTIVE`, as before. Earlier versions reported each GSI `ACTIVE` in DescribeTable while the target was `CREATING` on PostgreSQL, SQLite and Cassandra, and `CREATING` on MongoDB. The RestoreTableFromBackup answer already had no `IndexStatus` on its GSIs.

**Who is affected.** A client or tool that reads `IndexStatus` of a GSI from DescribeTable while a restore target is `CREATING`. A client that waits for each GSI to report `ACTIVE` still works, since the status comes back when the table is `ACTIVE`. No catalog migration or configuration change is required.
