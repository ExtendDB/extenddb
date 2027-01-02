### a SELECT in parentheses runs as the statement

**What changed** (fixes #1061). ExecuteStatement, BatchExecuteStatement and ExecuteTransaction run a SELECT in any number of pairs of parentheses, such as `(SELECT * FROM "t")` or `((SELECT * FROM "t" WHERE pk = 'a'))`, as the whole statement, as Amazon DynamoDB does. A missing table is refused as the service refuses it: ResourceNotFoundException in ExecuteStatement, a per-statement `ResourceNotFound` error in BatchExecuteStatement, and TransactionCanceledException with a `ResourceNotFound` reason in ExecuteTransaction.

Earlier releases answered `ValidationException` "Statement wasn't well formed, can't be processed: Unexpected term". The answers for the malformed forms now match the service:

- A missing closing parenthesis, such as `(SELECT * FROM "t"`, is "Expected RIGHT_PAREN".
- A clause after the closing parenthesis (WHERE, ORDER BY, an extra `)`, LIMIT) is "Unexpected token after expression" (was "Unexpected term").
- A LIMIT inside the parentheses with no value after it is a term error, by what follows: `)`, `;`, a comma, the end of the statement, `*`, `[`, `<<` and a sign or NOT with nothing after it are "Unexpected term"; an operator (`=`, `<>`, `/`, `||`, AND, IN) is "Unexpected operator"; a reserved word is "Unexpected keyword". A value after the LIMIT, with or without a sign, NOT or an opening parenthesis before it, is "Unsupported clause: LIMIT" (next item).
- A LIMIT with a value inside the parentheses is "Unsupported clause: LIMIT at <line>:<column>:1", at the value, or after a sign or parenthesis at the token after it; after NOT it is at the NOT, with length 3.
- BatchExecuteStatement and ExecuteTransaction returned the syntax error for `(SELECT ... WHERE <key>)` and now return the item.
- The pairs are not held to the 2000-group nesting cap: a SELECT in 2001 or more pairs, which earlier releases refused with "expression nesting depth exceeded", now runs. The service reads about 2000 to 2200 pairs and answers InternalFailure from about 2500.

A write in parentheses is not measured and keeps its earlier answer.

**Who is affected.** A client that sends a SELECT in parentheses and relied on the refusal. No catalog migration or configuration change is required.
