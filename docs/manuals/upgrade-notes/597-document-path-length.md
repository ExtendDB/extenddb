### an expression document path of more than 32 elements is refused

**What changed** (#597). ExtendDB refuses a document path of more than 32 elements in an `UpdateExpression`, `ConditionExpression`, `ProjectionExpression`, `FilterExpression` or `KeyConditionExpression`, as Amazon DynamoDB does (measured in us-east-1 on 2026-10-26 and 2026-12-19). The answer is `ValidationException` with `Invalid <Kind>: The document path has too many nesting levels; nesting levels: <n>`. `<n>` is the number of elements of the path, and each attribute name and each list index counts as one. PutItem, UpdateItem and DeleteItem put `1 validation error detected: ` before the text, as DynamoDB does. 1.2.0 set no limit. It returned no attribute for such a path in a projection, and `attribute_exists` of it was false in a filter or a condition. A `SET` of it through a string, or a `SET` or `ADD` of it under a missing attribute, answered `The document path provided in the update expression is invalid for update`. A key condition on it answered `KeyConditionExpressions cannot have conditions on nested attributes`, which a nested path of 32 elements or fewer still gets. In a TransactWriteItems `Put`, ExtendDB now checks the `Item` nesting before the `Item` size and before most checks of the `Put`'s expressions. A `Put` of an `Item` 33 lists deep gets `Nesting Levels have exceeded supported limits: Attributes in the item have nested levels beyond supported limit`. It gets that error also when it has one of these faults, as on DynamoDB (measured in us-east-1 on 2026-11-12, 2026-12-19 and 2026-12-20):

- an `Item` over the size limit
- a `ConditionExpression` that is empty or over the size limit
- a syntax error, a reserved word, or an operand of the wrong type, such as `begins_with` on a number
- an undefined name or value, or an unused name or value
- `BETWEEN` bounds out of order

1.2.0 answered each of these with its own fault. The size check of the attribute names, the check for an empty `ExpressionAttributeNames` map and the checks of the `ExpressionAttributeValues` still answer before the nesting check. DynamoDB answers the nesting error there (#2593).

**Who is affected.** A client or a test that sends an expression with a path of more than 32 elements. Also a client or a test that sends a TransactWriteItems `Put` with an `Item` nested past the depth limit and one of those other faults. No catalog migration or configuration change is required.
