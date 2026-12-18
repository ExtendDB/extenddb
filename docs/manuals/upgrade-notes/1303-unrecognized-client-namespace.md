### `UnrecognizedClientException` uses the `com.amazon.coral.service` namespace

**What changed** (#1330, fixes #1303). The `__type` of `UnrecognizedClientException` is now `com.amazon.coral.service#UnrecognizedClientException`, as DynamoDB sends it for an access key that it does not know (measured 2026-11-21 and 2026-12-13). 1.2.0 sent `com.amazonaws.dynamodb.v20120810#UnrecognizedClientException`. The HTTP status and the message do not change.

ExtendDB sends this error for an access key that it does not know, an inactive key and a temporary key with no session token. It also sends it for a session token that does not resolve, for a role session removed between authentication and authorization (#1524), and for an `X-Amz-Date` more than 15 minutes from the server clock. For the last of these, DynamoDB sends `com.amazon.coral.service#InvalidSignatureException`. Its message starts with `Signature expired:` for a date before the clock and with `Signature not yet current:` for a date after it (measured 2026-12-13). #805 tracks that difference.

**Who is affected.** Clients that compare the whole `__type` string with the 1.2.0 value. The AWS SDKs remove the part up to `#`, so the error code that they report does not change. No catalog migration or configuration change is required.
