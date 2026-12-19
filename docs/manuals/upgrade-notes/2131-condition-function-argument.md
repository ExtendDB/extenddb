### A condition function as an argument of `contains` or `attribute_type` in PartiQL

**What changed** (fixes #2131, measured 2026-12-18). In a PartiQL WHERE, `contains` takes a condition function other than `size` as either operand, and `attribute_type` takes one as its first operand. Examples are `contains(attribute_exists(a), 1)` and `attribute_type(attribute_exists(a), 'BOOL')`. The call is the BOOL that its condition gives. DynamoDB answers the same for each of the changes below:

- `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction` run such a statement. A write fails its condition or makes its change, and a `SELECT` returns the items whose condition holds. Before this change, each refused the statement with `The function is not allowed to be used this way in an expression; function: attribute_exists`.
- `begins_with` refuses such a call as either operand, and `attribute_type` refuses one as its second operand. The text is `Incorrect operand type for operator or function; operator or function: begins_with, operand type: BOOL`, with the name of the function. Before this change, the text was the one above.

The operand of `size` keeps the refusal `The function is not allowed to be used this way in an expression`, where DynamoDB names `size` and BOOL (#1434). A classic `ConditionExpression` keeps the refusal too, as on DynamoDB.

**Who is affected.** A client or a test that expects the refusal of these statements. No catalog migration or configuration change is required.
