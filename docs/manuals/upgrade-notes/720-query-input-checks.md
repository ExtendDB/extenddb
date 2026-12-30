### Query, GetItem and BatchGetItem check Limit, AttributesToGet, value nesting and start key numbers as the service does

**What changed** (#720, #2668). These checks now answer as Amazon DynamoDB does (measured 2026-12-18 to 2026-12-30).

- A `Limit` that is a float, has an exponent or is an integer outside int32 is read as an int32, truncated toward zero. On `Query` and `ExecuteStatement` the whole number the sent text spells is kept, so `ExecuteStatement` with `Limit` `1.99999999999999999999` returns 1 item, where ExtendDB returned 2. `Query` with `Limit` `0.5` gets `1 validation error detected: Value '0' at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1`, where ExtendDB sent `SerializationException`. Beside such a `Limit`, each fault of an `ExpressionAttributeValues` value ends in `for key :<name>`.
- An empty `AttributesToGet` on `Query`, `GetItem` and `BatchGetItem` gets the `Member must have length greater than or equal to 1` text. Before this change, `GetItem` and `BatchGetItem` returned 200 for it beside a `ProjectionExpression`, and `Query` sent an empty `ProjectionExpression` fault.
- An `ExpressionAttributeValues` value nested 33 levels deep on `Query` and `Scan` gets the item nesting text, even when no expression reads it.
- A bad number in an `ExclusiveStartKey` gets `The parameter cannot be converted to a numeric value: <text>`, where ExtendDB sent `The provided starting key is invalid`.

**Who is affected.** Clients and tests that expect the earlier answers from these requests. No catalog migration or configuration change is required.
