### CreateTable, ImportTable and UpdateTable enforce the table quota and the provisioned-capacity maxima

**What changed** (#831, fixes #538). Earlier releases accepted `max_tables_per_account`, `per_table_max_rcu`, `per_table_max_wcu`, `per_account_max_rcu` and `per_account_max_wcu` under `[limits]` and did not enforce them. Each refusal below is `LimitExceededException`.

- `CreateTable` and `ImportTable` refuse a new table when the account already holds `max_tables_per_account` tables (default 2,500).
- `CreateTable` and `ImportTable` refuse a provisioned throughput that takes the account over its maximum (default 80,000 read and 80,000 write units). The account holds the sum of the provisioned units of its tables and their indexes. An on-demand table holds none. They also refuse a table throughput over the per-table maximum (default 40,000 of each), and a global secondary index throughput over the same maximum. The maximum applies to the table and to each index on its own, not to their sum.
- `UpdateTable` refuses a table throughput over the per-table maximum, and a change that takes the account over its maximum. A unit that the request does not raise is not refused, so a table above a maximum can still be lowered. A table that returns from on-demand to `PROVISIONED` raises every unit it sets. Two refusals of earlier releases come before the maxima: a `CREATING` or `DELETING` table, and an index `Create` that names an index the table holds. While DescribeTable reports `UPDATING` after another change, an `UpdateTable` that sets a provisioned throughput answers `ResourceInUseException`, `Attempt to change a resource which is still in use: Table IOPS are currently being updated. Table: <name>`, before the maxima. An index `Create` with a provisioned throughput and no table `ProvisionedThroughput` or `BillingMode` beside it answers `ResourceInUseException`, `Attempt to change a resource which is still in use: Can't create or delete indexes while table IOPS are being updated. Table: <name>`, where v1.1.0 applied it. An index `Create` beside a table `ProvisionedThroughput` or `BillingMode` gets the IOPS sentence, which v1.1.0 also gives when that member changes the units or the billing mode. DynamoDB's answer to that request is not measured.

`max_policy_document_bytes` now sets the size limit of a policy document. The management API, the console and `AssumeRole` check a new policy against it, and the server loads a stored policy with it. Earlier releases used 6,144 bytes on each of these paths, whatever the key held.

`RestoreTableFromBackup` checks none of these limits (#1481).

**Who is affected.**

- An account whose tables from earlier releases already hold more than an account maximum. It can create or import no provisioned table, and it can raise no table's units, until its tables hold less than that maximum. The server still accepts an on-demand `CreateTable` under the quota.
- An account that holds `max_tables_per_account` tables or more. The server refuses its next `CreateTable` or `ImportTable`: at the default, the 2,501st table.
- A table above the per-table maximum. The server refuses an `UpdateTable` that raises it and accepts one that lowers it.
- A deployment that set `max_policy_document_bytes` below 6,144. A stored policy above the key no longer loads, and requests of its principal get `AccessDeniedException`. The management API, the console and `AssumeRole` refuse a new policy above the key. A deployment that set the key above 6,144 now accepts policies up to the key.

**Before upgrading**, set these keys under `[limits]` for each account:

- `max_tables_per_account` above its table count.
- `per_account_max_rcu` and `per_account_max_wcu` above the sum of its provisioned units.
- `per_table_max_rcu` and `per_table_max_wcu` at or above the units that any table or index must still reach.

Keep `max_policy_document_bytes` at or above the size of the largest stored policy. No catalog migration is required.
