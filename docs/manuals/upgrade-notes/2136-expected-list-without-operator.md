### PutItem, UpdateItem and DeleteItem refuse an `Expected` entry with an `AttributeValueList` and no `ComparisonOperator`

**What changed** (fixes #2136, measured 2026-12-16). ExtendDB refuses a legacy `Expected` entry that has an `AttributeValueList` and no `ComparisonOperator` with `ValidationException`, and the write does not run. The text starts with `1 validation error detected: One or more parameter values were invalid: `, as on DynamoDB:

- An entry with a `Value` gets `Value and AttributeValueList cannot be used together for Attribute: <name>`, also beside `Exists` and with an empty list.
- Any other such entry gets `AttributeValueList can only be used with a ComparisonOperator for Attribute: <name>`, alone or beside `Exists`, whatever the types of its values.

A list that holds a value deep enough to make the request 128 JSON levels deep or more gets both texts without `1 validation error detected: `, as on DynamoDB.

For some values in the list, DynamoDB answers the text above and ExtendDB answers another refusal first:

- A number that does not parse gets the number text (#2177).
- `{}`, a value with two types and an empty set get the refusal of that value (#2339).

The check runs with the checks of the fields of every entry, before ExtendDB looks up the table. A table that does not exist gets the same answer. 1.1.0 ignored the list beside `Exists` or `Value`. It evaluated that condition, ran the write when the condition held, and answered `ResourceNotFoundException` for a table that does not exist. It refused `Exists` false beside a `Value` and a list with `One or more parameter values were invalid: Value cannot be used when Exists is set to false`, and an entry with only a list with `One or more parameter values were invalid: Value or ComparisonOperator must be specified`.

**Who is affected.** Clients that send such an entry beside `Exists` or `Value`, other than `Exists` false beside a `Value`: the request is now refused. Clients that read the refusal text: the text changes for a list alone and for `Exists` false beside a `Value` and a list. It also changes for a `Value` beside a list in a request 128 JSON levels deep or more. The error type and the HTTP status stay the same. No catalog migration or configuration change is required.
