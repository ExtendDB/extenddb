### Query reports a Select fault or a missing key condition ahead of the table lookup

**What changed** (#1474). `Query` checks the length of `TableName`, then a missing key condition, an empty legacy `KeyConditions` and the `Select` checks, before it looks up the table and the index, as Amazon DynamoDB does (measured 2026-12-25 and 2026-12-31). These requests now get `ValidationException` with the text of the first fault:

- A request with a `Select` fault or no key condition on a table that does not exist. Before this change, ExtendDB sent `ResourceNotFoundException`.
- The same request with an `IndexName` that does not exist. Before this change, ExtendDB sent `The table does not have the specified index: <name>`.
- The same request on a GSI or a vector index with `ConsistentRead`. Before this change, ExtendDB sent `Consistent reads are not supported on global secondary indexes`.
- The same request on a GSI that is still backfilling, on PostgreSQL. Before this change, ExtendDB sent `Cannot read from backfilling global secondary index`.
- A `TableName` that is empty, shorter than 3 or longer than 255 characters. Before this change, ExtendDB sent `ResourceNotFoundException` or the text of a later fault. An empty name and a name over 1024 characters get `Value at 'TableName' failed to satisfy constraint` with the member's bound.

**Who is affected.** Clients that detect a missing table or index from `Query` by `ResourceNotFoundException` or by the index text, and tests that expect the earlier texts. No catalog migration or configuration change is required.
