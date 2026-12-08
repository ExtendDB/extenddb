### a `SerializationException` carries its message under `Message`

**What changed** (#1220, fixes #1143). A `SerializationException` carries its text under `Message`, the key DynamoDB sends for it (measured 2026-11-18 and 2026-11-20). 1.1.0 sent `message`. The change applies to every operation and to a body that fails the JSON read before an operation runs. The answers of the WebAssembly build change the same way. A `SerializationException` with no text carries neither key, as before. `TransactionCanceledException` and `IdempotentParameterMismatchException` keep `Message` ([the v1.1.0 entry](#v110-an-unknown-expression-character-scan-values-without-a-filter-and-two-error-bodies-answer-as-on-dynamodb)), and every other error keeps `message`. botocore reads either key.

**Who is affected.** A client that reads `message` from the raw body of a `SerializationException` finds the text under `Message` instead. No catalog migration or configuration change is required.
