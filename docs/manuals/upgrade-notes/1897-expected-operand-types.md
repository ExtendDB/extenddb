### PutItem, UpdateItem and DeleteItem refuse an `Expected` entry whose values its operator does not take

**What changed** (fixes #1897, measured 2026-12-12, 2026-12-13 and 2026-12-14). A legacy `Expected` entry with a `ComparisonOperator` now gets the value checks of a `ScanFilter` entry, after its value count. ExtendDB refuses the request with `ValidationException`, and the write does not run, when the entry holds:

- a value of a type its operator does not take, for example `GT` with a `BOOL`, `NULL`, `L`, `M`, `SS`, `NS` or `BS` value, or `CONTAINS` with an `NS` value
- values of two types
- a `BETWEEN` range whose lower bound is above its upper bound

The text starts with `1 validation error detected: One or more parameter values were invalid: `, as on DynamoDB. The check runs before ExtendDB looks up the table, so a table that does not exist gets the same answer. It comes after the checks of the fields of every entry, so a field fault in another entry, such as `Exists` beside a `ComparisonOperator`, is reported first. 1.1.0 evaluated these conditions. It answered `ConditionalCheckFailedException`, ran the write when the condition held, answered a `ConditionExpression` text for some `BETWEEN` and `BEGINS_WITH` entries, or answered `ResourceNotFoundException` for a table that does not exist.

**Who is affected.** Clients that send such an `Expected` entry: the request is now refused. No catalog migration or configuration change is required.
