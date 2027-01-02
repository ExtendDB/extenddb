### BatchGetItem refuses a table value with no `Keys` at the member path of `Keys`

**What changed** (#1301, fixes #1283). A `BatchGetItem` table value with no `Keys`, such as `{}`, or with `"Keys": null`, now gets `ValidationException` with the text of Amazon DynamoDB: `1 validation error detected: Value null at 'requestItems.<table>.member.keys' failed to satisfy constraint: Member must not be null`. The server refuses it before the IAM decision, as it refuses a table with no key. These answers change from the earlier release:

- Such a request gets this `ValidationException` in place of `SerializationException` with the text of the deserializer.
- A principal with no policy gets this `ValidationException` in place of `AccessDeniedException`. When another table holds a `B` text that Amazon DynamoDB does not decode, such a principal gets `SerializationException` in place of `AccessDeniedException`. The answer of Amazon DynamoDB to such a principal is not measured.
- Beside more than 100 keys in all, such a request also gets the null clause of each such table in place of `SerializationException`. Amazon DynamoDB does not count the keys of all tables then, so the refusal does not give `Too many items requested for the BatchGetItem call`.

The same refusal names the other count faults of the request, at member paths of the same form. These are the table count over 100, which quotes the request map, and each table whose `Keys` list is empty or holds more than 100 keys. It lists at most 10 clauses. Amazon DynamoDB gave these answers on tables that do not exist (measured 2026-11-20 to 2026-12-07 and on 2027-01-02, each request twice). A value of another JSON type, or a `B` text that Amazon DynamoDB does not decode, in any table still gets `SerializationException` first. The WebAssembly build gives the same refusal.

**Where it still differs.**

- ExtendDB lists the tables in name order and lists the first 10 by name. It quotes a key as `Key` and a table value as `KeysAndAttributes`. Amazon DynamoDB orders and quotes them otherwise (see [Differences from DynamoDB](../differences-from-dynamodb.md)).
- Beside an unknown `ReturnConsumedCapacity`, the refusal lists the null clause alone, where Amazon DynamoDB lists the enum clause after it. A table name outside the pattern gets the map key clause of the server, where Amazon DynamoDB answers the null clause (#1300).
- Beside an empty table name, the server answers the empty name clause alone, and the WebAssembly build the null clause alone. Amazon DynamoDB lists its map key clause and the null clause (measured 2027-01-02, #2775).
- A table value of `null` still gets `SerializationException`, where Amazon DynamoDB answers `The list of keys in RequestItems for BatchGetItem is required: <table> has empty list` (#1646).

**Who is affected.** Clients and tests that send a table value with no `Keys` and match `SerializationException` or `AccessDeniedException` for it. No catalog migration or configuration change is required. After a rollback, the server answers such a request as before.
