### An empty table name in BatchGetItem and BatchWriteItem is refused before the lookup

**What changed** (fixes #1119). An empty `RequestItems` key of a `BatchGetItem` or `BatchWriteItem` now gets `ValidationException`, as Amazon DynamoDB answers it (measured 2026-12-24). The text is `1 validation error detected: Value at 'RequestItems.' failed to satisfy constraint: Member must have length greater than or equal to 1`. The message also lists each key over 1024 characters, a table ARN included, and in `BatchGetItem` each entry's empty `AttributesToGet` as `Value at 'RequestItems.<key>.member.AttributesToGet'` with the same constraint (measured 2026-12-31). It lists at most 10 clauses, the keys sorted, where the service varies the order. It comes ahead of the other table name faults of the request, an unknown `ReturnConsumedCapacity`, an unresolved `ProjectionExpression` placeholder and a mixed projection. ExtendDB gives the refusal before the IAM decision, as it gives the table name pattern fault. Before this change, ExtendDB answered `ResourceNotFoundException`, or the other fault first. `TransactWriteItems` answers an empty name in the same way since #1463 (see that note).

**Where it still differs.** A value that the handler's typed read refuses gets `SerializationException` first. That set is not the service's:

- A set element of another JSON type (`"SS": [5]`) gets the empty name text here, where the service answers `SerializationException` (#3124).
- A `BOOL` or `NULL` written as a string, an `S` of null, an unknown type descriptor and `ConsistentRead` written as a string get `SerializationException` here, where the service answers its map key sentence at `'requestItems'` (#1424, #1102, #629, #984).
- A missing or null required member gets `SerializationException` here, where the service lists both faults (#2775). A `BatchGetItem` table value with no `Keys` gets the empty name text instead (see the note for #1283).
- An attribute value with two type descriptors, with none, or a set with a null element gets the new text here, where the service answers its map key sentence at `'requestItems'` (#3124).
- An empty key beside a count fault is answered alone, where the service lists both: a `Keys` count, a `RequestItems` count over 100 in `BatchGetItem` or over 25 in `BatchWriteItem`, and a write request count of 26 or 0 (#2741).

**Who is affected.** Clients and tests that send an empty table name in these operations. No catalog migration or configuration change is required.
