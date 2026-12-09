### requests during a table's `DELETING` window get DynamoDB's answers

**What changed** (#505). While a table is `DELETING`:

- On PostgreSQL and SQLite, the data-plane requests are served: `PutItem`, `GetItem`, `UpdateItem`, `DeleteItem`, `Query`, `Scan`, and the batch and transaction calls. v1.1.0 answered them `ResourceNotFoundException`. A request that reaches a data table after the control plane dropped it still answers `ResourceNotFoundException`. DynamoDB serves the data plane for the first seconds of the window only (measured 2026-11-27). ExtendDB serves it for the whole window.
- `UpdateTable`, `TagResource` and `UntagResource` answer 400 `ResourceInUseException`, `Attempt to change a resource which is still in use: Table is being deleted: <name>`, on every backend. A `TagResource` with a key that has `ſ` (U+017F) in place of the `s` of `aws:`, such as `awſ:foo`, answers 400 `ValidationException` `One or more parameter values were invalid` instead, as DynamoDB does.
- On MongoDB and Cassandra a second `DeleteTable` is refused with that sentence too, where v1.1.0 answered 200. On MongoDB the control plane finishes a `DeleteTable` whose document is still `DELETING` 60 s after its mark (a step that failed, or a process that stopped).

**Who is affected.** Some clients read `ResourceNotFoundException` from the data plane as the sign that a `DeleteTable` began. On PostgreSQL and SQLite they get answers for the rest of the window, and must poll `DescribeTable` or `ListTables` instead. A retry loop of `UpdateTable` or the tag calls on a table being deleted gets `ResourceInUseException`. No catalog migration or configuration change is required.
