### A session key sent without `X-Amz-Security-Token` gets `UnrecognizedClientException` after expiry

**What changed** (fixes #2586). A request signed with a session access key and no `X-Amz-Security-Token` header now gets `UnrecognizedClientException` with the message `The security token included in the request is invalid.` even after the session has expired, as DynamoDB answers (measured 2026-12-19). ExtendDB answered `ExpiredTokenException` for such a request. With the token header present, an expired session still gets `ExpiredTokenException`.

**Who is affected.** Clients that send a session access key without the token header and compare the error code. AWS SDKs send the token with a session's credentials. No catalog migration or configuration change is required.
