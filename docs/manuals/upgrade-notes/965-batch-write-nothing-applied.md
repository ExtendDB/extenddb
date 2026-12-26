### A BatchWriteItem that applies no request answers 500 after a conflict

**What changed** (#965). A `BatchWriteItem` in which no request applies, and every request was left over for a write conflict or a throttle, now answers 500 `InternalServerError` with `Internal server error`, as Amazon DynamoDB does (measured 2026-12-23: 4 shapes, 150 batches each, two runs). Earlier builds answered 503 `ServiceUnavailable`. The batch still answers 503 when a request was left over for a transient or connection fault of the backend. On MongoDB a write that lost its conflicts counts as a transient fault, so a batch of requests on contended items still answers 503 there. A batch in which every request was throttled still answers the first throttle error.

**Who is affected.** Clients that match the 503 of a batch on a held item. The SDKs retry both statuses. No catalog migration or configuration change is required.
