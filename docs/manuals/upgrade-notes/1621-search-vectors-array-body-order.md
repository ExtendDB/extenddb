### SearchVectors reads an array body in the service's member order

**What changed** (#1621). A `SearchVectors` body that is a JSON array is now read by position with the nine members in alphabetical order, as Amazon DynamoDB reads it (measured 2026-12-25): `ExpressionAttributeNames`, `ExpressionAttributeValues`, `IndexName`, `ProjectionExpression`, `ReturnConsumedCapacity`, `SearchConditionExpression`, `SearchVector`, `TableName`, `TopK`. An array of nine values gets the table name, index name and ARN checks of its object body. Before this change, the array was read with `IndexName`, `SearchVector`, `TableName` and `TopK` first, and a body in the service's order was refused.

**Who is affected.** Clients that send a `SearchVectors` body as a JSON array in the earlier order: those bodies now get `SerializationException`. No catalog migration or configuration change is required.
