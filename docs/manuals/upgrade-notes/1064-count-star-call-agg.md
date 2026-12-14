### a PartiQL statement of just `count(*)` is refused as an unsupported aggregate call

**What changed** (fixes #1064). ExecuteStatement with the whole statement `count(*)` now answers `Unsupported operation: CallAgg`, as DynamoDB does (measured 2026-11-16). 1.1.0 answered `Statement wasn't well formed, can't be processed: Unexpected term`. Both are a ValidationException. `count(*)` inside a condition or a SET value, `*` as the argument of another call, and `count(*)` in ExecuteTransaction are not measured and keep their answers.

**Who is affected.** A client that matches on the message of the refusal of `count(*)` sent alone. No catalog migration or configuration change is required.
