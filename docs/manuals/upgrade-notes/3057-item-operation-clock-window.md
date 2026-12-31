### Item operations allow a request date at most 5 minutes from the clock

**What changed** (#3057). `PutItem`, `GetItem`, `DeleteItem`, `UpdateItem`, `Query`, `Scan`, `BatchGetItem`, `BatchWriteItem`, `TransactGetItems` and `TransactWriteItems` refuse a request whose `X-Amz-Date` is more than 5 minutes from the server's clock, as Amazon DynamoDB does (measured 2026-12-29). The 5 minute window applies only when the body reads as the operation's input. A body with a member of the wrong JSON type, a missing required member, a bad attribute value or a repeated name keeps 15 minutes and gets its own error. Every other operation keeps 15 minutes. Before this change, ExtendDB allowed 15 minutes on every operation.

**Who is affected.** Clients and test suites whose clock is 5 to 15 minutes from the server's clock. Their item operations now get `UnrecognizedClientException`. `EXTENDDB_DEV_IGNORE_CLOCK_SKEW` still skips both windows. No catalog migration or configuration change is required.
