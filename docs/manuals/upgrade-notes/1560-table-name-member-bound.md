### A table name over 1024 characters is refused with the bound of the TableName member

**What changed** (#1560, #2768, #2776). The operations below refuse a table name over 1024 characters with `ValidationException`, before authorization and ahead of the other rules on the name, as DynamoDB does (measured 2026-12-28, 2026-12-29 and 2026-12-31). The name can hold letters, characters outside the pattern, spaces or a table ARN. The answer is one clause, `Member must have length less than or equal to 1024`, written as DynamoDB writes it for the operation:

- GetItem, PutItem, UpdateItem, DeleteItem, Query and Scan: `Value at 'TableName' failed to satisfy constraint: ...`, with no value quoted.
- CreateTable, DeleteTable, DescribeTable, UpdateTable, DescribeTimeToLive, UpdateTimeToLive, DescribeContinuousBackups, UpdateContinuousBackups, CreateBackup and ListBackups: `Value '<name>' at 'tableName' failed to satisfy constraint: ...`. These count the name in UTF-16 code units. The operations above count characters.
- BatchGetItem and BatchWriteItem: `Value at 'RequestItems.<key>' ...`. BatchWriteItem gave a map key sentence for such a key before.
- TransactGetItems and TransactWriteItems: `Value at 'TransactItems.<n>.member.<Op>.TableName' ...`.

A request whose other member has the wrong JSON type gets `SerializationException` first, and an operation without a top-level `TableName` ignores one.

In the operations that quote the name at `tableName`, a table ARN of another account gets the bound when that account exists in this deployment's catalog, or when the ARN is over 1600 UTF-8 bytes. A shorter ARN of an account that does not exist gets `AccessDeniedException`, as before.

SearchVectors, ListStreams, the `ExclusiveStartTableName` of ListTables, the `TargetTableName` of RestoreTableFromBackup, ImportTable, ExportTableToPointInTime, TagResource, ListTagsOfResource and DescribeStream answer a name or ARN over 1024 characters as before. Earlier answers were the 255 clause, the pattern clause, `ResourceNotFoundException` or `AccessDeniedException`, by operation.

**Who is affected.** A client, a test or an alarm that matches the earlier answers for a name over 1024 characters. A deployment whose `max_table_name_length` is above 1024 takes that maximum as the bound. No catalog migration or configuration change is required. After a rollback, the earlier answers return.
