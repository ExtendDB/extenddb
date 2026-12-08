### `Query` reads a null `ExpressionAttributeNames` value as an empty name

**What changed** (#1520, part of it; Scan is not changed). `Query` reads a JSON null as an `ExpressionAttributeNames` value as an empty name, as DynamoDB does (measured 2026-11-25). These answers change on every backend:

- A null name alone answers `ValidationException` `ExpressionAttributeNames contains invalid value: Empty attribute name for key #a`, where 1.1.0 answered `SerializationException`. The check runs after the numbers and the `Select` check, so any fault those checks find answers first.
- A null name beside a malformed number, such as `{"N": "bob"}` under `:n`, answers `ExpressionAttributeValues contains invalid value: The parameter cannot be converted to a numeric value: bob for key :n`, where 1.1.0 answered the bare numeric text.
- A null name written ahead of an invalid or over-255-byte key answers that key's text, and beside a duplicate or empty set in `ExpressionAttributeValues` it answers the set's text in the wrapped `ExpressionAttributeValues contains invalid value: ... for key :d` form (measured 2026-12-07). Both answered `SerializationException` in 1.1.0.
- With several faulty names, such as two nulls, the name this reports can depend on the order the members are written in. DynamoDB answered one name per pair in the bodies measured, whichever order they were written in, so a body like that can answer a different placeholder here.

Bodies that the issue did not name also change. A null name beside a body member of the wrong JSON type answers that member's type text, for example `Limit` `"x"` and `ScanIndexForward` `"x"`, and a null name beside `ConsistentRead` `"true"` answers the empty name text. All of them answered `SerializationException` with the null text in 1.1.0. Scan, GetItem, UpdateItem and BatchGetItem still answer `SerializationException` for a null name.

**Who is affected.** A client that sends a null as an `ExpressionAttributeNames` value in a Query and matches the earlier text. No catalog migration is required.
