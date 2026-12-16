### a PartiQL size call may be the first operand of IN or BETWEEN

**What changed** (#1673). In a PartiQL `WHERE`, a call to `size` before `IN` or `BETWEEN` is now read as the operator's first operand, as DynamoDB reads it (`NOT IN` and `NOT BETWEEN` included): `SELECT pk FROM T WHERE pk = 'a' AND size(a) IN [size(a)]` and `... AND size(a) BETWEEN a AND a` run. Before, both were refused with `ValidationException` `Statement wasn't well formed, can't be processed: Expected a comparison operator`. The `size` of a key attribute before `IN` or `BETWEEN` in a filter is refused with `Filter Expression can only contain non-primary key attributes: Primary key attribute: <key>`, as DynamoDB refuses it; `size(sk) = 1` still runs. The NOT forms of that refusal (`size(sk) NOT IN [1]`, `NOT size(sk) BETWEEN 2 AND 3`) and a `size(<key>)` inside an OR (`pk = 'p' AND (size(sk) IN [1] OR a = 1)`) get it too.

Two groups of statements that answered differently before now match DynamoDB:

- A `size` call followed by `NOT` and anything but `IN` or `BETWEEN` answers as DynamoDB does: `size(m) NOT = 1`, `size(m) NOT`, `size(m) NOT NOT IN [3]` and `size(m) NOT IS NULL` answer `Unexpected token after expression`, `(size(m) NOT = 1)` answers `Expected RIGHT_PAREN`, and `size(m) NOT LIKE 'x'` answers `Unsupported operator in Condition Expression. Operator: like`. Before, all six answered `Expected a comparison operator`.
- A `size` of a key attribute anywhere in an IN or BETWEEN is refused as a filter on the key, including the later operands: `pk = 'p' AND a IN [size(sk)]`, `a BETWEEN size(sk) AND 3` and `sk IN [size(sk)]` ran before and now answer `Filter Expression can only contain non-primary key attributes: Primary key attribute: sk`.

A `size` call before a comparison operator is read as before.

**Who is affected.** Clients that send a PartiQL statement whose `WHERE` tests the result of `size` with `IN` or `BETWEEN`. No catalog migration or configuration change is required.
