### TransactGetItems and TransactWriteItems ignore unknown top-level members

**What changed** (#1579, closes #1535). TransactGetItems and TransactWriteItems now ignore every top-level member that is not part of the operation, as DynamoDB does (measured 2026-12-05 in us-east-1, each request twice). This includes a `TableName` of any type and a `TableName` sent twice. v1.1.0 refused such a request with 400 `SerializationException`; it now gets the answer of the same request without the member.

**Who is affected.** A client that sends an extra top-level member, such as a stray `TableName`, to these two operations. A request that v1.1.0 refused now succeeds. A request without such a member behaves as before. No catalog migration or configuration change is required.
