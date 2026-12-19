### MongoDB lists ProvisionedThroughput on each GSI in the CreateTable answer

**What changed** (fixes #2463). On MongoDB, the `CreateTable` answer of an on-demand table now lists `ProvisionedThroughput` on each global secondary index, with `ReadCapacityUnits` 0, `WriteCapacityUnits` 0 and `NumberOfDecreasesToday` 0. Amazon DynamoDB answers the same way (measured 2026-12-18), and so do `DescribeTable` on MongoDB and the `CreateTable` answers of the other backends. Earlier releases left the member off each such index in the MongoDB `CreateTable` answer.

**Who is affected.** A client on MongoDB that reads the `ProvisionedThroughput` of a GSI in the `CreateTable` answer of an on-demand table. No catalog migration and no configuration change is required.
