### UpdateExpression refuses a sum in parentheses as a function operand

**What changed** (#1156). `UpdateItem` and `TransactWriteItems` refuse an `UpdateExpression` that puts a `+` or `-` inside parentheses that are a function operand, such as `SET a = if_not_exists(a, (:n + :n))`. The answer is the syntax error that Amazon DynamoDB sends, at the `+` or `-` (measured 2026-12-24). Parentheses around one function operand, such as `if_not_exists(a, (:n))`, and around a whole SET value, such as `SET a = (:n + :n)`, are still accepted. Before this change, ExtendDB ran the sum. A PartiQL `UPDATE` with a sum in a function argument, such as `SET a = if_not_exists(q, (a + 1) + 1)`, still runs, as on the service.

**Who is affected.** Clients that send a sum in parentheses as a function operand in an `UpdateExpression`. No catalog migration or configuration change is required.
