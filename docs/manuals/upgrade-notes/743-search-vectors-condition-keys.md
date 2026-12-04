### SearchVectors sets `dynamodb:ReturnConsumedCapacity` to `NONE` when the request omits it, and sets no `dynamodb:Select` or `dynamodb:ReturnValues`

**What changed** (#743). A `SearchVectors` request that omits `ReturnConsumedCapacity` carries `dynamodb:ReturnConsumedCapacity` with the value `NONE`. One that sends it carries the value sent, as before. A `SearchVectors` request carries no `dynamodb:Select` and no `dynamodb:ReturnValues`, even when its body has a `Select` or `ReturnValues` member. In v1.1.0 the key was absent when the request omitted `ReturnConsumedCapacity`, and a `Select` or `ReturnValues` member was copied into its key. DynamoDB answers as ExtendDB now does (measured 2026-12-04 and 2026-12-08 in us-east-1, each request at least twice).

**Who is affected.** A SQLite deployment, or a PostgreSQL deployment with pgvector, with a policy that gates `dynamodb:SearchVectors` on one of these keys. A backend that does not serve `SearchVectors` (MongoDB, Cassandra, PostgreSQL without pgvector) refuses the request before the policy decision, as before. For a search that omits `ReturnConsumedCapacity`, a condition over `dynamodb:ReturnConsumedCapacity` now compares `NONE`:

- An `Allow` gated on `StringEquals`, `StringLike` or `ForAnyValue:StringEquals` with a value that matches `NONE`, or on `Null` `false`, now grants the search.
- An `Allow` gated on `StringEqualsIfExists` or `ForAllValues:StringEquals` with a value that does not match `NONE`, or on `StringNotEquals` with a value that matches `NONE`, no longer grants the search.
- A `Deny` gated on `StringEquals` or `StringEqualsIgnoreCase` with a value that matches `NONE` now refuses the search.
- A `Deny` gated on `StringNotEquals` or `StringNotEqualsIfExists` with a value that matches `NONE`, or on `Null` `true`, no longer refuses the search.

A condition over `dynamodb:Select` or `dynamodb:ReturnValues` now finds the key absent on every search, a search that sends the member included. A `Deny` gated on `Null` `true` or on `StringNotEquals` over the key refuses every search, an `Allow` gated on `StringEquals` or on `Null` `false` over the key grants none, and an `Allow` gated on `StringEqualsIfExists` over the key grants a search whatever member it sends. No catalog migration or configuration change is required.
