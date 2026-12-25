### RestoreTableFromBackup reports the target's billing mode

**What changed** (#1200). The `RestoreTableFromBackup` response now carries `BillingModeSummary` with the mode of the target table, `PROVISIONED` or `PAY_PER_REQUEST`, with no `LastUpdateToPayPerRequestDateTime`. For a `PROVISIONED` target, the `ProvisionedThroughput` of the table and of each global secondary index has `NumberOfDecreasesToday` 0. For an on-demand target, neither has it. The response has no `TableThroughputModeSummary`. Amazon DynamoDB answers the same way (measured 2026-12-24). Before this change, ExtendDB sent no `BillingModeSummary` for a `PROVISIONED` target, removed `NumberOfDecreasesToday` from the table in both modes, kept it on each index in both modes, and sent `TableThroughputModeSummary`. `DescribeTable` does not change.

**Who is affected.** Clients and tests that read the billing members of the `RestoreTableFromBackup` response. No catalog migration or configuration change is required.
