### MongoDB refreshes `ItemCount` and `TableSizeBytes` every 300 s

**What changed** (#1820). A MongoDB server rewrites the `ItemCount` and
`TableSizeBytes` of each `ACTIVE` table every 300 s, as the PostgreSQL and
SQLite servers do. Before, no MongoDB server ran the refresh, so
`DescribeTable` kept the figures a table was created or restored with (0 and 0
for a created table, the restore's `ItemCount` for a restored one), and an
in-catalog backup reported `BackupSizeBytes` 0. `ItemCount` is the number of
items in the table. `TableSizeBytes` is the `collStats` size of the table's
data collection, which is larger than the sum of the items' DynamoDB sizes.

**Who is affected.** Clients and dashboards of MongoDB deployments that read
`ItemCount`, `TableSizeBytes` or `BackupSizeBytes`. No catalog migration or
configuration change is required.
