### UpdateTable reports LastDecreaseDateTime and NumberOfDecreasesToday

**What changed** (#1197). An `UpdateTable` that lowers `ReadCapacityUnits` or `WriteCapacityUnits` of a `PROVISIONED` table now sets `ProvisionedThroughput.LastDecreaseDateTime`, and counts the decrease in `NumberOfDecreasesToday` once the table is `ACTIVE` again. The count starts again each UTC day. The UpdateTable answer and `DescribeTable` report both, as Amazon DynamoDB does. Earlier releases sent no instant and a count of 0. The table record gains four members for this, on every backend.

**Who is affected.** A client that reads `LastDecreaseDateTime` or `NumberOfDecreasesToday`. No catalog migration and no configuration change is required.

A downgrade to an earlier version, and a rolling upgrade with several servers on one catalog. A server of an earlier version describes the table without error, and then drops the instant and the count at its next capacity `UpdateTable`, The count of that day then starts again.
