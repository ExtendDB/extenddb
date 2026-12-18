### ExtendDB refuses a PartiQL BETWEEN with refused bounds before the table lookup

**What changed** (#2332, refs #1920, fixes #2224). ExtendDB checks the bounds of each `BETWEEN` in the `WHERE` condition of a PartiQL statement before it looks up the table. It makes this check with the other checks of the statement. It refuses a `BETWEEN` whose two bounds are values of two types, or whose lower bound is above its upper bound, with the text DynamoDB gives. ExecuteStatement, BatchExecuteStatement and ExecuteTransaction make the check.

Three answers change. On a table whose sort key `sk` is a number, `SELECT * FROM "t" WHERE pk = 'a' AND sk BETWEEN 9 AND 1` answered HTTP 200 with no items before this change, and now gets `ValidationException` with `The BETWEEN operator requires upper bound to be greater than or equal to lower bound; lower bound operand: AttributeValue: {N:9}, upper bound operand: AttributeValue: {N:1}`. A refused `BETWEEN` on a table that does not exist gets the bounds refusal instead of `ResourceNotFoundException`. A statement with more than one fault can get another one of its refusals. For example, `score BETWEEN 9 AND 1 AND a = a` now gets the bounds refusal. Before this change, ExtendDB named the repeated operand `a`.

**Who is affected.** A client or a test that expects one of the earlier answers:

- HTTP 200 for a `BETWEEN` on a sort key whose bounds are out of order.
- `ResourceNotFoundException` for a refused `BETWEEN` on a table that does not exist.
- The earlier refusal of a statement with more than one fault.

No catalog migration or configuration change is required.
