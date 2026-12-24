### A write that gives up on the create race answers 503 on MongoDB and PostgreSQL

**What changed** (#1255). On MongoDB and PostgreSQL, a `PutItem` or an `UpdateItem` of a missing item that keeps losing the race to create it now answers HTTP 503 `ServiceUnavailable`, which the AWS SDKs retry. The write that gives up stores nothing. Inside a `BatchWriteItem`, such a put comes back in `UnprocessedItems` when another request of the batch applied, and the batch answers 503 when none did. The `BatchWriteItem` API reference lists an internal processing failure among the causes of `UnprocessedItems`. Before this change, these writes answered HTTP 500 `InternalServerError`, and a `BatchWriteItem` answered 500 after it had applied the requests ahead of the put.

**Who is affected.** Clients and monitoring that count these 500 answers. No catalog migration or configuration change is required.
