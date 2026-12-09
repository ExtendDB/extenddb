### RestoreTableFromBackup refuses a `TargetTableName` of another JSON type first

**What changed** (#1267, fixes #1246). A RestoreTableFromBackup `TargetTableName` that is neither a JSON string nor null gets `SerializationException` with the text `Start of structure or map found where not expected: TargetTableName`. DynamoDB answers such a value with SerializationException too. This answer comes before the checks of the value of `BackupArn` and of the overrides. A null `TargetTableName` is still an absent member.

1.1.0 read such a value as an absent member. It answered `1 validation error detected: Value null at 'targetTableName' failed to satisfy constraint: Member must not be null`, unless an earlier check of the request answered first.

**Who is affected.** A client or a test that sends a `TargetTableName` of another JSON type and matches the 1.1.0 error type or text. The HTTP status does not change. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server answers such a request as 1.1.0 did.
