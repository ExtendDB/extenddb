### a SELECT in parentheses runs as the statement

**What changed** (fixes #1061). ExecuteStatement, BatchExecuteStatement and ExecuteTransaction run a SELECT in any number of pairs of parentheses, such as `(SELECT * FROM "t")` or `((SELECT * FROM "t" WHERE pk = 'a'))`, as the whole statement, as Amazon DynamoDB does. A missing table now gets ResourceNotFoundException.

Earlier releases answered `ValidationException` "Statement wasn't well formed, can't be processed: Unexpected term". The answers for the malformed forms now match the service:

- A missing closing parenthesis, such as `(SELECT * FROM "t"`, is "Expected RIGHT_PAREN".
- A clause after the closing parenthesis (WHERE, ORDER BY, an extra `)`, LIMIT) is "Unexpected token after expression" (was "Unexpected term").
- A LIMIT inside the parentheses is "Unsupported clause: LIMIT at <line>:<column>:1".
- BatchExecuteStatement and ExecuteTransaction returned the syntax error for `(SELECT ... WHERE <key>)` and now return the item.

A write in parentheses is not measured and keeps its earlier answer.

**Who is affected.** A client that sends a SELECT in parentheses and relied on the refusal. No catalog migration or configuration change is required.
