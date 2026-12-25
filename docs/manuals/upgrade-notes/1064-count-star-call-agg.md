### a PartiQL statement of just `count(*)` is refused as an unsupported aggregate call

**What changed** (fixes #1064). A statement that is only `count(*)`, with or without matching parentheses around it, such as `(count(*))` or `((count(*)));`, and with or without a trailing `;`, now answers `Unsupported operation: CallAgg` in ExecuteStatement, BatchExecuteStatement and ExecuteTransaction, as DynamoDB does (measured 2026-11-16 and 2026-12-15). 1.1.0 answered `Statement wasn't well formed, can't be processed: Unexpected term`. Both are a ValidationException.

The same call after `NOT` or around `AND`/`OR` (`NOT count(*)`, `x OR count(*)`, `count(*) AND x`) now gets the EXISTS text, and `count(*); x` gets the semicolon text; `count(*)x`, `count(*), 1` and `count(*) FROM "t"` get `Unexpected token after expression` (measured 2026-12-16).

`count(*)` followed by `=`, `<>`, `+`, `*`, `IN`, `NOT IN`, `BETWEEN` or `LIKE` (also after `AND`/`OR`) now gets the EXISTS text, and followed by `IS MISSING` gets `Unsupported operation: IsType`; all of these answered `Unexpected term` before. These operator forms were measured in ExecuteStatement only (2026-12-17); BatchExecuteStatement and ExecuteTransaction give the ExecuteStatement answer and their service answers are not measured. `count(*)` followed by `<`, `<=`, `>`, `>=`, `-`, `/`, `%`, `||`, `NOT LIKE` or `NOT BETWEEN`, and `(count(*) OR x)`, keep `Unexpected term` and are not measured. In ExecuteTransaction the statements that get the EXISTS text answer 400 where DynamoDB answers a 500 `InternalFailure` for the forms measured (see differences-from-dynamodb.md).

A statement of `count(*)` inside more than 2000 parenthesized groups keeps the nesting refusal. `count(*)` inside a condition or a SET value and `*` as the argument of another call keep their answers.

**Who is affected.** A client that matches on the message of the refusal of these statements. No catalog migration or configuration change is required.
