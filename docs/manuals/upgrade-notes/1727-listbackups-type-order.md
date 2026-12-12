### ListBackups lists the `BackupType` values in DynamoDB's order when it refuses a value

**What changed** (#1727). A `ListBackups` request with a `BackupType` outside its set still gets a `ValidationException` with HTTP status 400. The message now ends `Member must satisfy enum value set: [ALL, AWS_BACKUP, USER, SYSTEM]`, the order DynamoDB lists (measured on 2026-12-08). 1.1.0 listed the values as `[USER, SYSTEM, AWS_BACKUP, ALL]`. The values that are accepted do not change.

**Who is affected.** A client or a test that matches the full text of this message. No catalog migration or configuration change is required.
