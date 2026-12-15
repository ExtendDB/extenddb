### UpdateTable keeps the on-demand ceiling that a request leaves out, and a table that goes `PROVISIONED` loses its ceilings

**What changed** (#2291, closes #1953). The `OnDemandThroughput` that UpdateTable stores changes, as DynamoDB gives it (measured 2026-11-13, 2026-11-14 and 2026-12-15):

- An UpdateTable whose `OnDemandThroughput` names one of `MaxReadRequestUnits` and `MaxWriteRequestUnits` changes that ceiling and keeps the stored value of the other one. v1.1.0 replaced the stored ceilings with the request's object, so the ceiling that the request left out was gone.
- UpdateTable stores a member that the request sets to -1 as absent. The UpdateTable answer reports the -1. DescribeTable and DescribeBackup leave the member out, and a table whose two members are absent reports no `OnDemandThroughput`. v1.1.0 stored the -1 and reported it.
- A switch to `PROVISIONED` drops the ceilings. A switch back to `PAY_PER_REQUEST` starts with only the ceilings that the request sends. v1.1.0 kept the ceilings through both switches.

**Who is affected.** A client that sends one member and expects the other ceiling to go must send that member as -1. A table that v1.1.0 switched to `PROVISIONED` keeps its stored ceilings, and reports them, until its next switch back to `PAY_PER_REQUEST`, which drops them. No catalog migration or configuration change is required. A table whose ceilings this version dropped stores an `OnDemandThroughput` with neither member. After a downgrade to v1.1.0, DescribeTable reports an `OnDemandThroughput` that holds no member for such a table. DescribeBackup reports the same for a backup of it.
