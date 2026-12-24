### PutItem on Cassandra under contention on one key

**What changed** (fixes #802). On Cassandra, a PutItem that loses its version check to other writers of the same key in all 21 attempts now answers 503 `ServiceUnavailable` with `Service is temporarily unavailable`. Earlier versions answered 400 `TransactionConflictException`. DynamoDB answered 200 to each of 2,016 unconditional puts from 32 writers on one key of a table with a GSI, with client retries off (measured 2026-12-23, twice). The SDKs retry a 503 with backoff, so a client with the default retry mode now sees the put commit where it saw the conflict. In a BatchWriteItem such a put is still returned in `UnprocessedItems`. A put that finds the item held by a transaction, by another writer's TTL claim or by a large DeleteItem answers as before.

**Who is affected.** A client on Cassandra that catches `TransactionConflictException` from PutItem. No catalog migration or configuration change is required.
