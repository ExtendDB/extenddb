### a PartiQL SELECT that repeats its first operand is refused

**What changed** (#1544). An `ExecuteStatement` `SELECT` on a table, with no index, whose `WHERE` repeats the first operand of `=`, `IN` or `BETWEEN` among the other operands, as in `a = a`, `a = @a`, `a IN <<a>>` or `a BETWEEN @a AND 2`, is refused with `ValidationException` `The first operand must be distinct from the remaining operands for this operator or function; operator: <op>, first operand: [<name>]`, before the table is read. 1.1.0 ran such a statement and returned the item. Every other statement keeps its 1.1.0 answer, including `UPDATE`, `DELETE`, `SELECT` on an index, `BatchExecuteStatement` and `ExecuteTransaction`, and a statement that another parse check already refuses.

**Who is affected.** Clients that send a `SELECT` whose `WHERE` compares an attribute with itself. No catalog migration or configuration change is required.
