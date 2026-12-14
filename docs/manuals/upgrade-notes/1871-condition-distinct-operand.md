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

ExtendDB now also checks a `BETWEEN` in a condition or filter whose two
bounds are values, before it looks up the table. It refuses bounds of two
types, and a lower bound above the upper bound. It makes this check in the written order of the expression, as Amazon
DynamoDB does. The text is `The BETWEEN operator requires same data type for
lower and upper bounds` or `The BETWEEN operator requires upper bound to be
greater than or equal to lower bound`, then the two bounds. Before this
change, ExtendDB checked the bounds only when it evaluated the condition on
an item. A Scan or Query that evaluated no item returned no item and no
refusal, and a request for a table that does not exist got
`ResourceNotFoundException`.

A PartiQL statement whose `WHERE` holds such a `BETWEEN` now gets the
refusal on a table that exists, also when it reads no item. ExecuteStatement
answers `ValidationException`, BatchExecuteStatement answers the item error
`ValidationError`, and ExecuteTransaction answers `ValidationException` with
`Invalid ConditionExpression:`. Before this change, ExtendDB served a SELECT
or a DELETE whose key matched no item. It answered such an UPDATE with
`ConditionalCheckFailedException`, or with the item error
`ConditionalCheckFailed` in BatchExecuteStatement. It answered
ExecuteTransaction with `TransactionCanceledException`. For a table name that
no table carries, Amazon DynamoDB refuses each of these statements with the
bounds text (measured on 14 Dec 2026). ExtendDB answers there that the table
does not exist. The answers of Amazon DynamoDB for a table that exists were
not measured. A `BETWEEN` on the sort key next to an equality on the partition
key is a key condition, and ExtendDB still serves it.

**Who is affected.** Clients that send a condition or filter that compares
an attribute with itself, or a `BETWEEN` with value bounds of two types or
out of order. No catalog migration or configuration change is required.
