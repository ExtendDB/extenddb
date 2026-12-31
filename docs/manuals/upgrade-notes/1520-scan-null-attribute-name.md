### A Scan with a null ExpressionAttributeNames value gets the empty name text

**What changed** (#1520). A Scan whose `ExpressionAttributeNames` maps a name to a JSON null got `SerializationException`. It now gets the checks DynamoDB makes for such a body, in its order, and last `ValidationException` with `ExpressionAttributeNames contains invalid value: Empty attribute name for key <name>` (measured in us-east-1 on 2026-12-25). Query and Scan both take the new order, so a Query with a null name or a value DynamoDB cannot read as one type also answers differently. On Scan and Query, beside such a body, these answers change:

- The `Select`, `TotalSegments`, `ReturnConsumedCapacity`, `Segment` and `Limit` faults are listed in one message in that order, each with its value. A value outside the 32-bit range is shown as the bound, for example `Value '2147483647' at 'segment'`, and a value written with a fraction is truncated.
- An empty `ExpressionAttributeNames` or `ExpressionAttributeValues` object in a request with no expression is refused with the `can only be specified when using expressions` text, as a non-empty one is.
- A Query with `KeyConditions` and a null name now gets the `can only be specified when using expressions` text for the names. A `Limit` outside the 32-bit range names its bound.
- A table ARN with a short table name, names with no expression, values with no expression, an invalid `ExclusiveStartKey`, and the `Segment` and `TotalSegments` pairing are refused ahead of the names keys and the values. An empty `ExpressionAttributeValues` is refused after the names keys and ahead of the values.

**Who is affected.** A client, a test or an alarm that matches the old texts or exception types. No catalog migration or configuration change is required.
