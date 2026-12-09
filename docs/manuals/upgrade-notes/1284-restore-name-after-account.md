### RestoreTableFromBackup answers an override of another JSON kind and the `BackupArn` of another account before a refused `TargetTableName`

**What changed** (#1284, fixes #1245). When the server refuses the `TargetTableName` of a RestoreTableFromBackup, it now answers two other faults first, as DynamoDB does. A top-level override member of another JSON kind gets `SerializationException`, with the text of the restore's parse of its overrides. A `BackupArn` of another account gets the answer of the cross-account check. That answer is `AccessDeniedException` for an account that the deployment does not hold, and the owner-only `ValidationException` for one that it holds. A name that the server accepts gets the same answer as before.

1.1.0 refused a `TargetTableName` outside the pattern before these two checks, with the constraint clauses at `targetTableName`. It checked a name of another length after them, at `tableName`.

**Who is affected.** A client or a test that matches the 1.1.0 error type or text. It sends a `TargetTableName` outside the pattern together with an override of another JSON kind or a `BackupArn` of another account. The HTTP status does not change. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server answers such a request as 1.1.0 did.
