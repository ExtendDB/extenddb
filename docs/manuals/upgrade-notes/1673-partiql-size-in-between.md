### a PartiQL size call may be the first operand of IN or BETWEEN

**What changed** (#1673). In a PartiQL `WHERE`, a call to `size` before `IN` or `BETWEEN` is now read as the operator's first operand, as DynamoDB reads it: `SELECT pk FROM T WHERE pk = 'a' AND size(a) IN [size(a)]` and `... AND size(a) BETWEEN a AND a` run. Before, both were refused with `ValidationException` `Statement wasn't well formed, can't be processed: Expected a comparison operator`. A `size` call before a comparison operator is read as before, and a `size` call before any other token keeps its earlier answer.

**Who is affected.** Clients that send a PartiQL statement whose `WHERE` tests the result of `size` with `IN` or `BETWEEN`. No catalog migration or configuration change is required.
