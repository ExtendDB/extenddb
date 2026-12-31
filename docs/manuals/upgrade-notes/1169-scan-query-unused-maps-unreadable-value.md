### Scan and Query answer the unused maps text beside a value they cannot read

**What changed** (#1169). A `Scan` or `Query` with `ExpressionAttributeValues` or `ExpressionAttributeNames` that no expression reads now answers the usage text when the request also holds a value the service cannot read, as Amazon DynamoDB does (measured 2026-12-24 and 2026-12-31). Such a value has no type descriptor, more than one, an unknown one, or a null. It can sit in `ExpressionAttributeValues`, `ExclusiveStartKey`, or the `AttributeValueList` of a `ScanFilter`, `QueryFilter` or `KeyConditions` entry. `Scan` answers `ExpressionAttributeValues can only be specified when using expressions: FilterExpression is null`, and `Query` answers `...: FilterExpression and KeyConditionExpression are null`. With `ExpressionAttributeNames` and no expression that reads a name, `ExpressionAttributeNames can only be specified when using expressions` comes first, for an empty names map and an invalid names key too.

Some requests get a new answer:

- `{"ExpressionAttributeValues": {":v": {"S": "x"}}, "ExclusiveStartKey": {"pk": {}}}` gets the usage text. Before this change, ExtendDB answered `The provided starting key is invalid: Supplied AttributeValue is empty, ...`.
- `{"ExpressionAttributeValues": {":v": {}}}` gets the usage text in place of `ExpressionAttributeValues contains invalid value: ...`.
- A null in a `ScanFilter` list beside an unused `ExpressionAttributeValues` gets a `ValidationException` with the usage text. Before this change, ExtendDB answered `SerializationException`.
- `{"NULL": false}`, an empty set or a set with a duplicate member in `ExclusiveStartKey` or a legacy list, beside an `ExpressionAttributeValues` that is not empty and no expression, gets `ExpressionAttributeValues can only be specified when using expressions` with no suffix. Before this change, ExtendDB answered the text of the value, such as `One or more parameter values were invalid: Null attribute value types must have the value of true`. An empty map, an invalid names key, a `Limit` of 0 and an invalid `ReturnConsumedCapacity` keep their own texts beside such a value.

A request with an expression that reads the values keeps its earlier answer. A missing `TableName` or one outside 3 to 255 characters, an empty `AttributesToGet`, an invalid `ConditionalOperator`, and a legacy condition with no `ComparisonOperator` or an invalid one keep their earlier answers too.

**Who is affected.** Clients and tests that expect the earlier texts from `Scan` and `Query`. No catalog migration or configuration change is required.
