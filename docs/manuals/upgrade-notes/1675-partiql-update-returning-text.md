### PartiQL: an UPDATE with an unknown word after RETURNING gives the syntax error text

**What changed**: Issue #1675. `UPDATE ... RETURNING BOGUS *` in ExecuteStatement, BatchExecuteStatement and ExecuteTransaction now answers `Statement wasn't well formed, can't be processed: Expected ( MODIFIED | ALL ) ( NEW | OLD ) in each returning element.`, as DynamoDB does. It answered `Invalid returning clause`.

**Who is affected**: Clients that match the old text of this refusal. No catalog migration or configuration change is required.
