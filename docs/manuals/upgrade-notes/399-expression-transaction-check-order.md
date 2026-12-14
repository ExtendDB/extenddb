### ExtendDB checks expressions and transactions in DynamoDB's order, with its messages

**What changed** (#507, #399). On every backend, ExtendDB checks the requests below in the order that DynamoDB checks them. For these requests it answers with DynamoDB's messages (measured in us-east-1 from 2026-10-14 to 2026-11-24), except where an item states a difference. #507 made these changes. With #399, the refusal of an `UpdateExpression` `DELETE` of a value that is not a set names `typeSet: ALLOWED_FOR_DELETE_OPERAND`. The #811 entry covers the refusal of overlapping update paths.

- These requests get `ValidationException`, where 1.1.0 served them:
  - a function name in the wrong case in an `UpdateExpression` or a condition, such as `IF_NOT_EXISTS(x, :v)` or `ATTRIBUTE_EXISTS(pk)`
  - a `DELETE` of a value that is not a set on an absent attribute
  - a repeated update section
  - a nested `list_append`, or an `if_not_exists` whose first operand is not a path
  - an undefined `#name` or `:value` in a Scan filter, or an undefined `:value` in a Query filter, which 1.1.0 answered with 200 when it evaluated no row
- ExtendDB refuses these requests with DynamoDB's text before it reads the table. 1.1.0 refused them only when it evaluated the update:
  - `+` or `-` on a placeholder that is not a number
  - an `UpdateExpression` `ADD` of the wrong type
  - `list_append` of a value that is not a list
  - a `DELETE` of a value that is not a set on a stored attribute
- PutItem, UpdateItem and DeleteItem put `1 validation error detected: ` in front of each expression-stage message, and leave out the `: ConditionExpression is null` suffix. The read, batch and transaction APIs return these messages without the prefix.
- GetItem, DeleteItem, UpdateItem, BatchGetItem and BatchWriteItem answer a key with a missing, mistyped or extra attribute with `The provided key element does not match the schema`. PutItem keeps its `Missing the key` and `Type mismatch for key` texts.
- ExtendDB checks each `ScanFilter`, `QueryFilter` and `KeyConditions` condition before the table lookup. It refuses these faults with `ValidationException` and DynamoDB's message:
  - the wrong number of values
  - a first value of a type that the operator does not take, or a value of another type than the first
  - a BETWEEN lower bound above its upper bound
  - in `KeyConditions`, a range key operator that DynamoDB does not index, such as `NE` or `CONTAINS`
- An unknown operator in these conditions gets `ValidationException` with `One or more parameter values were invalid: Invalid comparison operator`, also before the table lookup. DynamoDB answers `Value '<operator>' at 'scanFilter.<name>.member.comparisonOperator' failed to satisfy constraint: Member must satisfy enum value set: [...]` instead (measured in us-east-1 on 2026-12-10 and 2026-12-14, #1881). The path starts with `queryFilter` in a `QueryFilter` and with `keyConditions` in `KeyConditions`.
- A ScanFilter `BEGINS_WITH` with an `N` value got `Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: begins_with, operand type: N` in 1.1.0. It now gets `One or more parameter values were invalid: ComparisonOperator BEGINS_WITH is not valid for N AttributeValue type`.
- A legacy `AttributeUpdates` `ADD` of a value that is not a number or a set gets `1 validation error detected: One or more parameter values were invalid: ADD action is not supported for the type <type>` before the table lookup. ExtendDB refuses an `ADD` of a list the same way. DynamoDB answers 200 to that `ADD` on a table that exists (measured in us-east-1 on 2026-12-14, #2192). It creates the list on an absent attribute and appends to a stored list. A `DELETE` with a value that is not a set gets the same prefix with `DELETE action with value is not supported for the type <type>`.
- TransactWriteItems and TransactGetItems check in phases, and each phase covers every item before the next phase starts. TransactWriteItems and BatchWriteItem return `"ItemCollectionMetrics": {}` under `SIZE` when no table has a local secondary index.
- ExtendDB lists the `ConsumedCapacity` entries of TransactGetItems and TransactWriteItems in table creation order, oldest first. Two tables with the same stored creation time come in name order. This order is ExtendDB's own, and DynamoDB's order is not creation order (measured in us-east-1 on 2026-12-14, #2193).
- A Scan with `Segment` and no `TotalSegments` reports an expression error ahead of the missing parameter.
- PartiQL statements get the same refusals, without the expression prefix.

**Who is affected.** A client, a test or an alarm that matches the 1.1.0 texts or status codes of these requests. A client that relied on 1.1.0 to serve a request that DynamoDB refuses. On MongoDB, a table that an earlier release created keeps a creation time in whole seconds. ExtendDB lists two such tables created in the same second in name order in `ConsumedCapacity`. No catalog migration or configuration change is required. After a rollback to 1.1.0, these requests get the 1.1.0 answers again.
