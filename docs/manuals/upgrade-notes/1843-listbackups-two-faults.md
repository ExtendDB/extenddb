### ListBackups lists the `Limit` and `BackupType` faults together

**What changed** (#1843). A `ListBackups` request whose `Limit` is outside 1 to 100 and whose `BackupType` is outside its set still gets a `ValidationException` with HTTP status 400. The message now has both clauses, the `limit` one first, as in `2 validation errors detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1; Value 'BAD' at 'backupType' failed to satisfy constraint: Member must satisfy enum value set: [ALL, AWS_BACKUP, USER, SYSTEM]`. Before, the message held only the `limit` clause.

**Who is affected.** A client or a test that matches the full text of this message. No catalog migration or configuration change is required.
