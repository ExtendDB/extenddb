### CreateTable and UpdateTable read a capacity figure as DynamoDB does, and refuse a table figure above 1000000000000

**What changed** (#1167, fixes #1029). CreateTable and UpdateTable read a `ReadCapacityUnits` or `WriteCapacityUnits` figure as DynamoDB does. The reader truncates a fraction toward zero, and it saturates a figure outside the 64-bit range, up to the largest 64-bit float. So `5.5` reads as 5, and `9223372036854775808` reads as `9223372036854775807`. 1.1.0 answered such a figure with `SerializationException`. A table figure above 1000000000000 now gets `ValidationException` `Given value <n> for <unit> is out of bounds`.

**Who is affected.**

- A table that an earlier release created with a figure above 1000000000000. RestoreTableFromBackup refuses a backup of such a table without an override. UpdateTable with a `ProvisionedThroughput` has to bring that figure to 1000000000000 or less in the same request.
- A client that expects `SerializationException` for a fraction or for a figure outside the 64-bit range.

No catalog migration or configuration change is required.
