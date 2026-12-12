### an index read with key info older than the table answers for the table the catalog has

**What changed** (#1770, refs #655). A `Query` or `Scan` with `IndexName`, an `ExecuteStatement` that reads an index, and a `BatchExecuteStatement` statement that reads an index can hold key info that is older than the table. The key info was read just before a `DeleteTable`, or before a `DeleteTable` and a `CreateTable` of the same name. The key-info cache of one server can also keep it while another server deletes the table or creates it again. 1.1.0 answered such a read with 400 `ValidationException` `The table does not have the specified index: <name>` (`The table does not have the specified index` for PartiQL), also for an index that the table has. Now:

- When the catalog has no table of that name, or has a new table that is `CREATING`, the read answers 400 `ResourceNotFoundException` `Requested resource not found`. In `BatchExecuteStatement` the statement answers the error `ResourceNotFound`. A projected call (`COUNT(*)`) keeps its own refusal.
- When the catalog has a new `ACTIVE` table under the name, a `Query`, a `Scan` and an `ExecuteStatement` run once more with the key info of the new table, and are authorized with it. They read the index of the new table, or answer the index refusal when the new table has no index of that name.
- When the catalog read that decides the answer fails, the read answers 500 `InternalServerError` or 503 `ServiceUnavailable`, not the index refusal.

DynamoDB answered 500 `InternalServerError` for an index of a deleted table, and for the table, from 3 s before to about 21 s after `DescribeTable` stopped finding it, and `ResourceNotFoundException` after that (us-east-1, 2026-12-09, two tables). ExtendDB answers `ResourceNotFoundException` at once.

On Cassandra, a read during a `DeleteTable` can still answer the index refusal. `DeleteTable` there removes the index rows before the table row. This stops when `DeleteTable` marks the table before it removes the rows (#598).

**Who is affected.** A client that reads `The table does not have the specified index` as the sign that a table was deleted or created again gets `ResourceNotFoundException` or the answer of the new table. No catalog migration or configuration change is required.
