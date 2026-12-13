### CreateTable and UpdateTable read a capacity figure as DynamoDB does, and refuse a table figure above 1000000000000

**What changed** (#1167, fixes #1029). CreateTable and UpdateTable read a `ReadCapacityUnits` or `WriteCapacityUnits` figure as DynamoDB does. The same reader applies to a GSI figure, to the `TableCreationParameters` of ImportTable and to the `ProvisionedThroughputOverride` of RestoreTableFromBackup. The reader truncates a fraction toward zero, and it saturates a figure outside the 64-bit range, up to the largest 64-bit float. So `5.5` reads as 5, and `9223372036854775808` reads as `9223372036854775807`. 1.1.0 answered such a figure with `SerializationException`. A GSI figure of `0.5` reads as 0. CreateTable answers it with the member constraint, and the `Create` of UpdateTable with `ReadCapacityUnits and WriteCapacityUnits must both be greater than or equal to 1 for index: <name>`. A figure of 16 or more digits with a fraction can read as the next integer up, where DynamoDB truncates the written decimal (#1203). A table figure above 1000000000000 now gets `ValidationException` `Given value <n> for <unit> is out of bounds` on CreateTable, UpdateTable, ImportTable and the `ProvisionedThroughputOverride` of RestoreTableFromBackup. DynamoDB answers a `WriteCapacityUnits` above 1000000000000 in that override with `LimitExceededException` (#2175).

**Who is affected.**

- A table that an earlier release created with a figure above 1000000000000. RestoreTableFromBackup refuses a backup of such a table without an override. UpdateTable with a `ProvisionedThroughput` has to bring that figure to 1000000000000 or less in the same request.
- A client that expects `SerializationException` for a fraction or for a figure outside the 64-bit range.

No catalog migration or configuration change is required.
