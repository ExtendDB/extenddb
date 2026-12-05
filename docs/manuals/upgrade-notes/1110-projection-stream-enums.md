### a `ProjectionType` or `StreamViewType` outside its set gets `ValidationException`, and UpdateTable reads `ReplicaUpdates`

**What changed** (#1110). Two answers change, as DynamoDB gives them (measured 2026-11-13 to 2026-12-02):

- On CreateTable and UpdateTable, a `ProjectionType` or a `StreamViewType` outside its set gets HTTP 400 `ValidationException` with DynamoDB's text. 1.1.0 answered `SerializationException`. The message names each refused member at its path, for example `1 validation error detected: Value 'EVERY_ATTRIBUTE' at 'globalSecondaryIndexes.1.member.projection.projectionType' failed to satisfy constraint: Member must satisfy enum value set: [ALL, INCLUDE, KEYS_ONLY]`. It lists at most ten faults. UpdateTable gives this refusal before it checks that the table exists, so an existing table does not change. With a member of the wrong JSON type in the body, such as a structure that is not a JSON object, the request still gets `SerializationException`.
- UpdateTable reads `ReplicaUpdates`. A value that is neither null nor a list of JSON objects, such as `"x"` or `["x"]`, gets `SerializationException`. 1.1.0 did not read the member and accepted any value. ExtendDB does not act on a list of objects, as in 1.1.0.

**Who is affected.** A client, a test or an alarm that expects `SerializationException` for such an enum value, or that sends `ReplicaUpdates` in another form. No catalog migration or configuration change is required. After a rollback to 1.1.0, these requests get the 1.1.0 answers again.
