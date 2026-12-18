### PutItem, UpdateItem and DeleteItem check the numbers of an Expected value right before its depth

**What changed** (#2135, #2177). `PutItem`, `UpdateItem` and `DeleteItem` check the numbers of a legacy `Expected` value right before its nesting depth. They check one value after another in list order, as Amazon DynamoDB does (measured 2026-12-18). ExtendDB 1.2.0 checked the numbers of every `Expected` value before the other checks of the request. A number that does not parse now comes after these faults:

- a value of 33 nested maps or lists ahead of it in the same `AttributeValueList`, which gets `1 validation error detected: Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit`
- a field fault in any entry: `Exists` beside a `ComparisonOperator`, `Exists` false beside a `Value`, a `Value` beside an `AttributeValueList`, an `AttributeValueList` with no `ComparisonOperator`, or a `ComparisonOperator` with no value
- a `ConditionalOperator` beside one entry
- `ExpressionAttributeValues` or `ExpressionAttributeNames` without an expression
- on `UpdateItem`, a number that does not parse in `ExpressionAttributeValues`, and an `AttributeUpdates` `ADD` of a type that `ADD` does not take

A number inside a value of 33 levels still gets the number text. ExtendDB sends the `ConditionalOperator` text without the `1 validation error detected: ` prefix that DynamoDB sends (#1881), and the `Exists` faults with the texts of #1077.

**Who is affected.** Clients and tests that expect the number text for a request that also has one of these faults. No catalog migration or configuration change is required.
