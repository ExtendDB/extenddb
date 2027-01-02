### LastIncreaseDateTime changes once the table is ACTIVE again

**What changed** (#1206). After an `UpdateTable` that raises the read or write units of a `PROVISIONED` table, `ProvisionedThroughput.LastIncreaseDateTime` is the instant of the request while the table is `UPDATING`, as before. Once the table is `ACTIVE` again, `DescribeTable` reports a later instant, the end of the `UPDATING` window. Amazon DynamoDB answers with an instant 0.4 s to 2.8 s after the request (measured 2026-11-19 to 2026-12-25); ExtendDB reports the end of its window, about `control_plane_delay_seconds` after the request. Before this change, ExtendDB reported the instant of the request in every answer. A table raised by an earlier release has no stored window end and keeps the instant of the request until its next raise.

**Who is affected.** Clients and tests that read `LastIncreaseDateTime` of a table after a raise has finished. No catalog migration or configuration change is required.
