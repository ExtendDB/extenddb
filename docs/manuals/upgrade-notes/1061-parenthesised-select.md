### a SELECT in parentheses runs as the statement

**What changed** (fixes #1061). ExecuteStatement runs `(SELECT * FROM "t")`, a SELECT in one pair of parentheses as the whole statement, and returns the table items, as Amazon DynamoDB does.

Earlier releases answered `ValidationException` "Statement wasn't well formed, can't be processed: Unexpected term". Two pairs of parentheses, a clause after the closing parenthesis, a write in parentheses, and the statement in BatchExecuteStatement and ExecuteTransaction are not measured on the service and keep their earlier answers.

**Who is affected.** A client that sends a SELECT in parentheses and relied on the refusal. No catalog migration or configuration change is required.
