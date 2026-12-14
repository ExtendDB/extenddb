### a condition or filter that repeats its first operand is refused

**What changed** (#1871, #1909). ExtendDB now refuses a
`ConditionExpression` or `FilterExpression` whose comparison, `BETWEEN`,
`IN`, `begins_with`, `contains` or `attribute_type` gets one document path
as its first operand and as another operand. It refuses the request before
it reads or writes an item. The refusal is `ValidationException` with the
text `The first operand must be distinct from the remaining operands for
this operator or function; operator: <operator>, first operand: <path>`.
ExtendDB resolves each `#name` before it compares the paths, so it refuses
`#one = #two` and `contains(a, #b)` when the names stand for `a`. It prints
the path as its steps: `[a]`, `[m, leaf]`, `[m, child, [1]]`. The text
starts with `Invalid FilterExpression:` on Scan and Query,
`1 validation error detected: Invalid ConditionExpression:` on PutItem,
UpdateItem and DeleteItem, and `Invalid ConditionExpression:` on
TransactWriteItems. 1.1.0 evaluated these conditions and filters. A Scan or
Query returned the items they matched, and a write or a transaction went
ahead or failed its condition. 1.1.0 refused `contains` with one operand
written twice only when it evaluated the condition on an item. A Scan or
Query that read no item got no refusal and returned no item. It gave that
refusal the `Invalid ConditionExpression:` label on a Scan as well, and
printed a nested path as `[m.leaf]`. It also refused `contains(:v, :v)`,
which ExtendDB now evaluates, as Amazon DynamoDB does. On MongoDB, an
UpdateItem or a DeleteItem still answers `Expected a path expression` when
the first operand of `contains` (#2161) or `begins_with` (#2124) is a value.

**Who is affected.** Clients that send a condition or filter that compares
an attribute with itself. No catalog migration or configuration change is
required.
