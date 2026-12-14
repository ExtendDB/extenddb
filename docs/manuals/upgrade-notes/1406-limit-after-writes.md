### a LIMIT after a PartiQL write or EXISTS statement gets the syntax error

**What changed** (#1406, for #1400). A LIMIT after an UPDATE, a DELETE with a WHERE, an INSERT or an `EXISTS(SELECT ...)` statement gets `Statement wasn't well formed, can't be processed: Unexpected token after expression`, as DynamoDB answers. Earlier releases answered `Unsupported clause: LIMIT`, and `EXISTS can only be used in ExecuteTransaction write requests.` for an EXISTS statement in ExecuteStatement and BatchExecuteStatement. A SELECT that ends at its LIMIT gets `Statement wasn't well formed, can't be processed: Unexpected term`.

**Who is affected.** A client that matches the text of these refusals. No catalog migration or configuration change is required.
