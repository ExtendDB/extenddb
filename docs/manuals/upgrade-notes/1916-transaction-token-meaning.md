### a transaction sent again under its ClientRequestToken in another form replays

**What changed** (fixes #1916). TransactWriteItems and ExecuteTransaction compare a request sent again under a `ClientRequestToken` with the first request by what it writes. A retry that writes the same members in another form replays the first request, as DynamoDB does (measured 2026-12-17). Such a retry can have:

- a number spelt `1.0` or `1e0` in place of `1`, or a binary value without its `=` padding
- set members or update actions in another order
- other spacing, keyword case or placeholders in an expression
- the last terms of an `AND` or `OR` chain in parentheses, as in `a AND (b AND c)` for `a AND b AND c`, or parentheses around one term or around the whole condition
- `ReturnValuesOnConditionCheckFailure` `NONE` in place of no setting
- `ExpressionAttributeNames` or `ExpressionAttributeValues` on a member with no expression. Beside an expression, DynamoDB and ExtendDB refuse a name or a value that the expression does not use.

An ExecuteTransaction statement compares as DynamoDB reads it. The `WHERE` counts without its key equality and as written, with each `AND` and `OR` chain nested from the left, and `NOT` and a comparison with `TRUE` or `FALSE` as written. An `UPDATE` counts as `attribute_exists` of the partition key `AND` that, and a `DELETE` or an `EXISTS` as that alone. So these retries replay:

- `INSERT INTO t VALUE {'pk': 'k', 'a': 1}`, sent again as a `Put` of the item with `attribute_not_exists(pk)`
- `UPDATE t SET c = 'z' WHERE pk = 'k' AND a = 'x' AND b = 'y' AND n = 5`, sent again as an `Update` with `attribute_exists(pk) AND ((a = :v AND b = :w) AND n = :o)`
- `UPDATE ... WHERE pk = 'k' AND a IS NOT MISSING`, sent again as an `Update` with `attribute_exists(pk) AND NOT attribute_not_exists(a)`
- `DELETE FROM t WHERE pk = 'k' AND a = 'x'`, sent again as a `Delete` with `a = :v`

Before this change, each of these retries answered `IdempotentParameterMismatchException`. Other retries still answer `IdempotentParameterMismatchException`, as on DynamoDB. Examples are a retry with another value, and a retry with the terms of a condition in another order. Another example is a retry with the first terms of a chain in parentheses, as in `(a AND b) AND c`. A statement with `(a = 'x') = TRUE` sent again as a member with `a = :v` gets it too.

Some ExecuteTransaction retries replayed before this change and now answer `IdempotentParameterMismatchException`, as on DynamoDB. Examples are a retry with the `WHERE` of a statement grouped another way, as in `a = 'x' AND (b = 'y' AND n = 5)` for `a = 'x' AND b = 'y' AND n = 5`, and a retry with `NOT zz IS NOT MISSING` written as `zz IS MISSING` (#2410). Another example is a retry with `(a = 'x') = TRUE` written as `a = 'x'`.

**Who is affected.** A client or a test that expects `IdempotentParameterMismatchException` or a replay for one of these retries. During an upgrade, a token that the other version stored can answer `IdempotentParameterMismatchException` to an identical retry while the backend keeps the token. On MongoDB the same holds during a downgrade. This applies to a request with any of these:

- a `ConditionExpression` or an `UpdateExpression`
- an `ExpressionAttributeNames` or `ExpressionAttributeValues` map
- a number spelt other than as stored, or a `B` or `BS` value without its `=` padding
- a set out of order, or `ReturnValuesOnConditionCheckFailure` `NONE`

So it applies to every ExecuteTransaction write with an `INSERT`, `UPDATE` or `EXISTS` statement, or with a `DELETE` that has a condition beyond its key. PostgreSQL, SQLite and MongoDB keep a token for 10 minutes, and Cassandra keeps it with no expiry (#936). No catalog migration or configuration change is required.
