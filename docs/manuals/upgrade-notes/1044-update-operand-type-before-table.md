### A PartiQL UPDATE with a non-number operand of `+` or `-` is refused before the table is read

**What changed** (#1044). A PartiQL `UPDATE` whose SET value adds or subtracts a literal that is not a number, or a `?` bound to such a value, is now refused with `Incorrect operand type for operator or function; operator or function: +, operand type: S` before the table is looked up, as DynamoDB does. On a table that does not exist the statement used to get `ResourceNotFoundException`. In `ExecuteTransaction` the refusal now carries the `Validation failed in TransactStatements[<n>]: ` prefix, on a table that exists and on one that does not. A missing table used to cancel the transaction with the `ResourceNotFound` reason.

**Who is affected.** Clients that send such a statement to a missing table, or that match the unprefixed text from `ExecuteTransaction`. Statements with number operands are unchanged. No catalog migration or configuration change is required.
