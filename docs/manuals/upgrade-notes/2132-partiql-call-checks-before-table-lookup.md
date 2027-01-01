### A PartiQL statement refuses a call with an operand of the wrong type before the table lookup

**What changed** (fixes #2132, #2126 and #2479, measured 2026-12-12, 2026-12-18, 2026-12-19 and 2027-01-01). ExtendDB now refuses a condition function call with an operand of the wrong type in the WHERE clause of a PartiQL statement. It does so before it looks up the table. It also refuses an `attribute_type` call with an unknown type name there. ExtendDB checks the calls in written order, each call ahead of the operand types of the comparison that takes it. This holds in `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction`. The texts are DynamoDB's, such as `Incorrect operand type for operator or function; operator or function: begins_with, operand type: N`. These requests get other answers than before this change:

- On a table that does not exist, `SELECT * FROM "t" WHERE pk = begins_with(a, 1)` gets the refusal for `begins_with`. Before this change, ExtendDB answered `ResourceNotFoundException`.
- In a `SELECT` that reads by key, `pk = 'p' AND begins_with(a, 1) AND samesk = sk` gets the refusal for `begins_with`, and `pk = 'p' AND size(size(a)) = sk` the refusal for `size`. Before this change, ExtendDB answered `Filter Expression can only contain non-primary key attributes: Primary key attribute: sk`.
- `size(true) < [1]`, `[1] < size(1)` and `size(1) = 1 AND b < true` get the refusal for `size`. Before this change, ExtendDB answered the operand type of `<`.
- `UPDATE "t" SET x = set_add(z, <<'a'>>) WHERE pk = 'a' AND begins_with(z, 1)` gets the refusal for `begins_with`. Before this change, ExtendDB answered the refusal of the `set_add` first argument.
- `SELECT * FROM "t" WHERE pk = 'w' AND begins_with(1, c) AND d = d` gets the refusal for `begins_with`. Before this change, ExtendDB answered the repeated first operand `[d]`.
- `SELECT a, a FROM "t" WHERE b < true` gets `Duplicate identifiers in select clause: a`. Before this change, ExtendDB answered the operand type of `<`. In `ExecuteStatement` ExtendDB now also checks the projection list before the table lookup. On a table that does not exist, ExtendDB answered `ResourceNotFoundException` before this change (#1900).
- In `ExecuteStatement`, a `SELECT` on a table that exists can name an identifier twice in its projection list, or hold two paths that overlap there. When the list also holds a call or a literal, the statement now gets the refusal of the call or the literal. For example, `SELECT a, a, COUNT(*) FROM "t"` gets `Unexpected path component at 1:14:5`. Before this change, ExtendDB answered `Duplicate identifiers in select clause: a`, or the refusal of the two paths that overlap.
- In `ExecuteStatement` and `BatchExecuteStatement`, `UPDATE "t" SET c = if_not_exists(b, b) WHERE pk = 'k1' AND sk = 's' AND begins_with(a, 1)` gets the refusal for `begins_with`. With `attribute_type(a, 'X')` in place of the `begins_with` call, it gets `Invalid attribute type name found; type: X, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}`. This holds on a table that exists and on one that does not. Before this change, ExtendDB answered the repeated first operand `[b]` of `if_not_exists`. In `ExecuteTransaction`, ExtendDB answered the refusal of the call before this change too.

These calls still get their refusal after the table lookup (#1407, #1415):

- a call with the wrong number of operands
- an `attribute_exists` or `attribute_not_exists` call whose operand is not a path
- a call other than `size` that `<`, `<=`, `>`, `>=` or `BETWEEN` takes
- a call other than `size` as the operand of another call, such as `begins_with(1, attribute_exists(c))` (#1434, #2517)

The calls and the `BETWEEN` bounds written after such a call get their refusal after the lookup too. So does a repeated first operand later in the same predicate, as in `x BETWEEN begins_with(1, c) AND contains(a, a)`. On a table that does not exist, ExecuteStatement answers that statement with `ResourceNotFoundException`, and ExecuteTransaction with `TransactionCanceledException` and the reason `ResourceNotFound` (#2587). Before this change, ExtendDB answered the repeated first operand `[a]` in both.

**Who is affected.** A client or a test that expects one of the earlier answers above. No catalog migration or configuration change is required.
