### A refused condition in `BatchExecuteStatement` names no table

**What changed** (fixes #2133, measured 2026-12-18). In `BatchExecuteStatement`, ExtendDB checks the WHERE condition and the update expression of an `UPDATE` or a `DELETE` statement when it translates the statement. Examples of a refusal are `begins_with(1, s)` and `b < attribute_exists(a)` in the WHERE, and `list_append(l, 1)` in the SET. DynamoDB answers the same for each of the changes below:

- The statement's `Responses` entry has the `Error` and no `TableName`. Before this change, the entry had `"TableName"` too.
- The statement counts as neither a read nor a write. A `SELECT` beside it runs. Before this change, the request failed with `Read and write requests together in the same batch is not supported.`
- The statement is not in the check for two statements on one item. Another write of the same item runs. Before this change, the request failed with `Provided list of item keys contains duplicates`.
- The refusal comes ahead of a key attribute update such as `SET pk = 'z'` and an index key value of the wrong type. It also comes ahead of a path into a key attribute such as `NOT pk.c = 1`. Before this change, each of those refusals came first, with `TableName`.

The statement checks and the translation of the WHERE and the SET still come ahead of the refusal, where DynamoDB answers the refusal first (#2491). A missing table and a key value of the wrong type are two of them. `ExecuteStatement` and `ExecuteTransaction` keep their answers to these refusals.

**Who is affected.** A client or a test that reads `TableName` from the entry of such a statement, or that expects one of the request failures above. No catalog migration or configuration change is required.
