### a transaction sent again under its ClientRequestToken in another form replays

**What changed** (fixes #1916). TransactWriteItems and ExecuteTransaction compare a request sent again under a `ClientRequestToken` with the first request by what it writes. A retry that writes the same members in another form replays the first request, as DynamoDB does (measured 2026-12-17). Such a retry can have:

- a number spelt `1.0` or `1e0` in place of `1`
- set members or update actions in another order
- other spacing, keyword case, parentheses or placeholders in an expression
- `ReturnValuesOnConditionCheckFailure` `NONE` in place of no setting

An ExecuteTransaction `INSERT` or `UPDATE` sent again as the TransactWriteItems `Put` or `Update` it runs as replays too. Before this change, each of these retries answered `IdempotentParameterMismatchException`. A retry whose meaning differs, for example by a value or by the order of the terms of a condition, still answers `IdempotentParameterMismatchException`.

**Who is affected.** A client or a test that expects `IdempotentParameterMismatchException` for one of these retries. During an upgrade or a downgrade, a token that the other version stored can answer `IdempotentParameterMismatchException` to an identical retry while the backend keeps the token. This applies to a request with a `ConditionExpression` or an `UpdateExpression`, a number spelt other than as stored, a set out of order or `ReturnValuesOnConditionCheckFailure` `NONE`. So it applies to every ExecuteTransaction write with an `INSERT`, `UPDATE` or `EXISTS` statement. PostgreSQL, SQLite and MongoDB keep a token for 10 minutes, and Cassandra keeps it with no expiry (#936). No catalog migration or configuration change is required.
