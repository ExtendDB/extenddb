### A Scan with a null ExpressionAttributeNames value gets the empty name text

**What changed** (#1520). A Scan whose `ExpressionAttributeNames` maps a name to a JSON null got `SerializationException`. It now gets the checks DynamoDB makes for such a body, in its order, and last `ValidationException` with `ExpressionAttributeNames contains invalid value: Empty attribute name for key <name>` (measured in us-east-1 on 2026-12-25). A Query with a null name already took this order. On Scan and Query, beside a null name or a value DynamoDB cannot read as one type, these answers also change:

- The `Select`, `TotalSegments`, `ReturnConsumedCapacity`, `Segment` and `Limit` faults are listed in one message in that order, each with its value. A value outside the 32-bit range is shown as the bound, for example `Value '2147483647' at 'segment'`.
- A table ARN with a short table name, names with no expression, values with no expression, an invalid `ExclusiveStartKey`, the `Segment` and `TotalSegments` pairing, and an empty `ExpressionAttributeValues` are refused ahead of the names keys and the values.

**Who is affected.** A client, a test or an alarm that matches the old texts or exception types. No catalog migration or configuration change is required.
