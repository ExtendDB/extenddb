### UpdateItem applies ADD at a list index

**What changed** (#940). An `ADD` whose path ends in a list index is applied in `UpdateItem`, `TransactWriteItems` and PartiQL `UPDATE`, including PartiQL `set_add` on a list element, as Amazon DynamoDB does (measured 2026-12-23). An `ADD` to a number adds, an `ADD` of a set joins an existing set, and an index at or past the end appends the value. The actions at such indexes apply in index order, whatever order they are written in, as do `SET` actions at those indexes when the expression holds an `ADD`. Before this change, ExtendDB refused every such `ADD` with `The document path provided in the update expression is invalid for update`. An expression that holds a `DELETE` at a list index and an `ADD` at a list index is still refused with that text.

**Who is affected.** Clients and tests that expect the earlier refusal. No catalog migration or configuration change is required.
