### a transaction sent again under its ClientRequestToken in another form replays

**What changed** (fixes #1916). TransactWriteItems and ExecuteTransaction compare a request sent again under a `ClientRequestToken` with the first request by what it writes. A retry that writes the same members in another form replays the first request, as DynamoDB does (measured 2026-12-17). Such a retry can have:

- a number spelt `1.0` or `1e0` in place of `1`, or a binary value without its `=` padding
- set members or update actions in another order
- other spacing, keyword case or placeholders in an expression
- the last terms of an `AND` or `OR` chain in parentheses, as in `a AND (b AND c)` for `a AND b AND c`, or parentheses around one term or around the whole condition
- `ReturnValuesOnConditionCheckFailure` `NONE` in place of no setting
- `ExpressionAttributeNames` or `ExpressionAttributeValues` that no expression uses

An ExecuteTransaction `INSERT` or `UPDATE` sent again as the TransactWriteItems `Put` or `Update` it runs as replays too. Before this change, each of these retries answered `IdempotentParameterMismatchException`. Other retries still answer `IdempotentParameterMismatchException`, as on DynamoDB. Examples are a retry with another value, and a retry with the terms of a condition in another order. Another example is a retry with the first terms of a chain in parentheses, as in `(a AND b) AND c`.

**Who is affected.** A client or a test that expects `IdempotentParameterMismatchException` for one of these retries. During an upgrade or a downgrade, a token that the other version stored can answer `IdempotentParameterMismatchException` to an identical retry while the backend keeps the token. This applies to a request with any of these:

- a `ConditionExpression` or an `UpdateExpression`
- an `ExpressionAttributeNames` or `ExpressionAttributeValues` map
- a number spelt other than as stored, or a `B` or `BS` value without its `=` padding
- a set out of order, or `ReturnValuesOnConditionCheckFailure` `NONE`

So it applies to every ExecuteTransaction write with an `INSERT`, `UPDATE` or `EXISTS` statement, or with a `DELETE` that has a condition beyond its key. PostgreSQL, SQLite and MongoDB keep a token for 10 minutes, and Cassandra keeps it with no expiry (#936). No catalog migration or configuration change is required.
