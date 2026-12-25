### A batch over its total in more than one account gets the single account text

**What changed** (#1548, #2415). A `BatchGetItem` or `BatchWriteItem` whose tables are in more than one account, and that is within its table and per-table counts but over its total of 100 keys or 25 requests, answers `ValidationException` "Invalid request! All tables in the request must be from a single account." where it answered "Too many items requested for the <operation> call", as Amazon DynamoDB does (measured 2026-12-25). An empty key value, an item without its key, two type descriptors in one value and a `B` value without its padding now get that text too, as on the service. Every other fault of the request keeps its answer. A batch outside its table or per-table counts still gets the count refusal.

**Who is affected.** Clients that send a batch with a table ARN of another account. No catalog migration or configuration change is required.
