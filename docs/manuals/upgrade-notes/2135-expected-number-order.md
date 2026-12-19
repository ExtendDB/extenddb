### PutItem, UpdateItem and DeleteItem check the numbers of an Expected value right before its depth

**What changed** (#2135, #2177). `PutItem`, `UpdateItem` and `DeleteItem` check the numbers of a legacy `Expected` value right before its nesting depth. They check one value after another in list order, as Amazon DynamoDB does (measured 2026-12-18). ExtendDB 1.2.0 checked the numbers of every `Expected` value before the other checks of the `Expected` map and before the faults below. A number that does not parse now comes after these faults:

- a value of 33 nested maps or lists ahead of it in the same `AttributeValueList`, which gets `1 validation error detected: Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit`
- a field fault in any entry: `Exists` beside a `ComparisonOperator`, `Exists` false beside a `Value`, a `Value` beside an `AttributeValueList`, an `AttributeValueList` with no `ComparisonOperator`, or a `ComparisonOperator` with no value
- an entry with neither a `Value` nor a `ComparisonOperator`
- in an entry whose name sorts earlier: 33 levels, a wrong count of values, or a type the operator refuses
- a `ConditionalOperator` beside one entry
- `ExpressionAttributeValues` or `ExpressionAttributeNames` without an expression, and `ExpressionAttributeValues` over 2 MiB
- on `UpdateItem`, a number that does not parse in `ExpressionAttributeValues`, and an `AttributeUpdates` `ADD` or `DELETE` of a type the action refuses
- on `UpdateItem`, an `AttributeUpdates` `PUT` or `ADD` with no `Value`, and an unknown action

A number inside a value of 33 levels still gets the number text. At 128 JSON levels or more, DynamoDB sends the nesting text instead (#1858). When two entries hold faults, DynamoDB answered either one from one request to the next. ExtendDB answers the entry that sorts first, except an unknown operator, which still follows other entries' numbers, as in 1.2.0. Since #2527 it also follows the depth of their values. DynamoDB also put the entry with neither field ahead of a number. ExtendDB sends the `ConditionalOperator` text without the `1 validation error detected: ` prefix that DynamoDB sends (#1881). The `Exists` faults, the unknown operator and the entry with neither field get the texts of #1077. A `PUT` or `ADD` with no `Value` gets the text of #1899.

**Who is affected.** Clients and tests that expect the number text for a request that also has one of these faults. No catalog migration or configuration change is required.
