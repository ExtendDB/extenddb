### a PartiQL statement of just `count(*)` is refused as an unsupported aggregate call

**What changed** (fixes #1064). A statement that is only `count(*)`, with or without matching parentheses around it, such as `(count(*))` or `((count(*)));`, and with or without a trailing `;`, now answers `Unsupported operation: CallAgg` in ExecuteStatement, BatchExecuteStatement and ExecuteTransaction, as DynamoDB does (measured 2026-11-16 and 2026-12-15). 1.1.0 answered `Statement wasn't well formed, can't be processed: Unexpected term`. Both are a ValidationException. The same call after `NOT` or after `AND`/`OR` (`NOT count(*)`, `x OR count(*)`) now gets the EXISTS text, and `count(*); x` gets the semicolon text, each as DynamoDB does. `count(*)` inside a condition or a SET value and `*` as the argument of another call keep their answers.

**Who is affected.** A client that matches on the message of the refusal of these statements. No catalog migration or configuration change is required.
