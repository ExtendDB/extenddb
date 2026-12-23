### `ExpiredTokenException` uses the `com.amazon.coral.service` namespace

**What changed** (fixes #2506). The `__type` of `ExpiredTokenException` is now `com.amazon.coral.service#ExpiredTokenException`, as DynamoDB sends it for a request signed with expired session credentials (measured 2026-12-10 and 2026-12-19). 1.2.0 sent `com.amazonaws.dynamodb.v20120810#ExpiredTokenException`. The HTTP status and the message do not change.

ExtendDB sends this error for a request signed with the credentials of a role session after the expiry time of the session. On MongoDB, it sends this error only until the TTL index on `expires_at` removes the session. A request after that gets `UnrecognizedClientException` (#2544).

**Who is affected.** Clients that compare the whole `__type` string with the 1.2.0 value. The AWS SDKs remove the part up to `#`, so the error code that they report does not change. No catalog migration or configuration change is required.
