### TransactWriteItems answers a bad member table name with the pattern clause first

**What changed** (#1488). When a `TransactWriteItems` member table name is outside `[a-zA-Z0-9_.-]+` and also shorter than 3 or longer than 255 characters, the `2 validation errors detected:` message now lists the pattern clause first and the length clause second, as Amazon DynamoDB does (measured 2026-12-28 and 2026-12-30, 31 of 31 sends). 1.1.0, 1.2.0 and 1.3.0 listed the length clause first. This holds for Put, Delete, Update and ConditionCheck, and members stay in request order. Other operations keep their order. `ListTables` `ExclusiveStartTableName` is unchanged, because the service answers it with either order.

**Who is affected.** Clients that match the full message text of a `TransactWriteItems` validation error for a name that fails both checks. Clients that match only the error class, or one clause, are not affected. No catalog migration or configuration change is required.
