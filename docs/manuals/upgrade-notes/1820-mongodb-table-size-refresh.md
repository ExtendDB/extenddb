### MongoDB refreshes `ItemCount` and `TableSizeBytes` every 300 s

**What changed** (#1820). A MongoDB server rewrites the `ItemCount` and
`TableSizeBytes` of each `ACTIVE` table every 300 s, as the PostgreSQL and
SQLite servers do. Before, no MongoDB server ran the refresh, so
`DescribeTable` kept the figures a table was created or restored with (0 and 0
for a created table, the restore's `ItemCount` for a restored one), and an
in-catalog backup reported `BackupSizeBytes` 0. `ItemCount` is the number of
items in the table. `TableSizeBytes` is the `collStats` size of the table's
data collection, which is larger than the sum of the items' DynamoDB sizes.
The first refresh also rewrites both figures of a table that 1.1.0 restored
on MongoDB, which kept the restore's `ItemCount` and a `TableSizeBytes` of 0:
such a table restored with 25 items, 5 of them deleted afterwards, read 25 and
0 until the first refresh and 20 and 3,820 after it.

**Who is affected.** Clients and dashboards of MongoDB deployments that read
`ItemCount`, `TableSizeBytes` or `BackupSizeBytes`. No catalog migration or
configuration change is required.
