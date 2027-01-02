### A PartiQL statement with two faults reports the fault DynamoDB reports in more cases

**What changed** (#1837). For more PartiQL statements with two faults, ExtendDB now reports the fault that Amazon DynamoDB reports (measured 2026-12-29 and 2026-12-30 with `ExecuteStatement`, each statement sent twice). Before, ExtendDB reported the other fault or a syntax error.

- In an `UPDATE`, the faults of the `WHERE` condition are reported ahead of those of the `SET` values. This includes a number set with a member twice and a repeated first operand (`a = a`) in the condition. Before, a bag with a member twice or with two member types in a `SET` value was reported first.
- The refusals of the `SET` and `VALUE` parts are reported in written order. A number that breaks an item number rule, written before a bag with a member twice, is reported ahead of the bag.
- Arithmetic on a string or a boolean is reported ahead of a sign written after it.
- A sign before a value that is not a number in an item value (a name, a string, a list, a map or a bag) gets `Unsupported data type: neg under key root`, with `pos` for `+`, and `Neg` or `Pos` when the sign is inside the value. Before, it got `Statement wasn't well formed, can't be processed: Expected a literal value`. A sign before an Ion number, such as ``-`1` ``, gets the Ion text.
- A number of more than 38 digits written with a point or an exponent is rounded, so a refusal written after it is reported. An integer of more than 38 digits is refused for its digits first.
- A `RETURNING` clause that goes on past what it can hold, such as `RETURNING ALL OLD a` or a clause with a comma, is refused after the refusals of the values. A token after `*`, as in `RETURNING ALL OLD * x`, is a syntax error that is reported first.

**Who is affected.** A client that matches on the text of a `ValidationException` from a statement with two faults, or from a sign before a value that is not a number in an `INSERT` or `SET` value. No catalog migration or configuration change is required.
