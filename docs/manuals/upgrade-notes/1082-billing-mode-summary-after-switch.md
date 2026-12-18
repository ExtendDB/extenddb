### BillingModeSummary after a switch from PAY_PER_REQUEST to PROVISIONED

**What changed** (refs #1082). After an `UpdateTable` switches a table from `PAY_PER_REQUEST` to `PROVISIONED`, its answer and every later `DescribeTable` report `BillingModeSummary` with `BillingMode` `PROVISIONED` and the `LastUpdateToPayPerRequestDateTime` that the table reported before the switch. `TableThroughputModeSummary` reports the same mode and time. Amazon DynamoDB reports both members this way (measured 2026-12-18). Earlier releases sent neither member for a `PROVISIONED` table, on every backend.

**Who is affected.** A client that reads either member of a table switched to `PROVISIONED`, or that takes the presence of `BillingModeSummary` as a sign of `PAY_PER_REQUEST`. A table that an earlier release switched to `PROVISIONED` reports neither member until its next switch to `PROVISIONED`. No catalog migration and no configuration change is required.
