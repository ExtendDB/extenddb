### Query, Scan and SearchVectors refuse an IndexName of a bad length

**What changed** (fixes #1014). A Query, Scan or SearchVectors whose `IndexName` is shorter than 3 or longer than 255 characters gets `ValidationException` with `1 validation error detected: Value at 'IndexName' failed to satisfy constraint: Member must have length greater than or equal to 3` or `... less than or equal to 255`, as DynamoDB answers it (measured 2026-12-10). The length is counted in characters. On Query and Scan this answer comes ahead of the `TableName` pattern and ARN checks and ahead of the IAM decision. 1.1.0 answered a Query or Scan with `The table does not have the specified index: <name>`, or with the pattern text for a name outside `[a-zA-Z0-9_.-]+`, and did not check the upper bound for SearchVectors.

**Who is affected.** A client that matches the old texts. No catalog migration or configuration change is required.
