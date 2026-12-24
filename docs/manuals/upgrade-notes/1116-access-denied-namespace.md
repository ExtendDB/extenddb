### `AccessDeniedException` uses the `com.amazon.coral.service` namespace and the `Message` key

**What changed** (fixes #1116). The `__type` of `AccessDeniedException` is now `com.amazon.coral.service#AccessDeniedException`, and the body carries its text under `Message`, as DynamoDB sends it (measured 2026-11-18, 2026-11-20 and 2026-12-24). 1.3.0 sent `com.amazonaws.dynamodb.v20120810#AccessDeniedException` with the text under `message`. DynamoDB sends this body for `Access is denied`, which answers a resource of another account, and for a denial by an IAM policy. The HTTP status and the text do not change.

**Who is affected.** Clients that compare the whole `__type` string with the 1.3.0 value, and clients that read the text from the raw body under `message`. The AWS SDKs remove the part up to `#` and read either key, so the error code and message that they report do not change. No catalog migration or configuration change is required.
