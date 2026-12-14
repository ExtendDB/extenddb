### PartiQL: a token after a DELETE table and a batch SELECT with ORDER BY and no WHERE get the service's texts

**What changed**: Issue #1696. A DELETE with a token after the table that is not one alias, such as `DELETE FROM "t" 1 WHERE pk = 'q'`, `DELETE FROM "t" SET a = 1 WHERE pk = 'q'` or `DELETE FROM "t" foo bar WHERE pk = 'q'`, now answers `Statement wasn't well formed, can't be processed: Unexpected token after expression`, as DynamoDB does in ExecuteStatement. BatchExecuteStatement and ExecuteTransaction share the parse and give the same text. It answered the key-equality refusal or `Aliasing is not supported`. In BatchExecuteStatement, `SELECT * FROM "t" ORDER BY pk` now answers `Must have WHERE clause in the statement when using ORDER BY clause.` in place of the primary-key text.

**Who is affected**: Clients that match the old texts of these refusals. No catalog migration or configuration change is required.
