### `Query` reads a null `ExpressionAttributeNames` value as an empty name

**What changed** (#1520, part of it; Scan is not changed). `Query` reads a JSON null as an `ExpressionAttributeNames` value as an empty name, as DynamoDB does (measured 2026-11-25). Two answers change on every backend:

- A null name alone answers `ValidationException` `ExpressionAttributeNames contains invalid value: Empty attribute name for key #a`, where 1.1.0 answered `SerializationException`. The check runs after the numbers and the `Select` check, so any fault those checks find answers first.
- A null name beside a malformed number, such as `{"N": "bob"}` under `:n`, answers `ExpressionAttributeValues contains invalid value: The parameter cannot be converted to a numeric value: bob for key :n`, where 1.1.0 answered the bare numeric text.

Two bodies that the issue did not name also change: a null name beside `Limit` `"x"` answers the `Limit` type text, and a null name beside `ConsistentRead` `"true"` answers the empty name text. Both answered `SerializationException` in 1.1.0. Scan, GetItem, UpdateItem and BatchGetItem still answer `SerializationException` for a null name.

**Who is affected.** A client that sends a null as an `ExpressionAttributeNames` value in a Query and matches the earlier text. No catalog migration is required.
