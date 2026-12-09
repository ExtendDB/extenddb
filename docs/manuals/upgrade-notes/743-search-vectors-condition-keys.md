### SearchVectors sets `dynamodb:ReturnConsumedCapacity` to `NONE` when the request omits it

**What changed** (#743). A `SearchVectors` request that omits `ReturnConsumedCapacity` carries `dynamodb:ReturnConsumedCapacity` with the value `NONE`. One that sends it carries the value sent, as before. In v1.1.0 the key was absent when the request omitted `ReturnConsumedCapacity`. DynamoDB answers as ExtendDB now does (measured 2026-12-04, 2026-12-08 and 2026-12-09 in us-east-1, each request at least twice).

**Who is affected.** A SQLite deployment, or a PostgreSQL deployment with pgvector, with a policy that gates `dynamodb:SearchVectors` on `dynamodb:ReturnConsumedCapacity`. A backend that does not serve `SearchVectors` (MongoDB, Cassandra, PostgreSQL without pgvector) refuses the request before the policy decision, as before. For a search that omits `ReturnConsumedCapacity`, every condition over the key now evaluates as if the request sent `NONE`. Before, the key was absent. So these string and `Null` conditions now match such a search, and before they did not:

- `StringEquals`, `StringEqualsIgnoreCase` or `StringLike`, alone or with `ForAnyValue:`, without `IfExists`, with a value that matches `NONE`.
- `StringNotEquals`, `StringNotEqualsIgnoreCase` or `StringNotLike` with `ForAnyValue:`, without `IfExists`, with no value that matches `NONE`.
- `Null` `false`.

These string and `Null` conditions no longer match such a search, and before they did:

- `StringNotEquals`, `StringNotEqualsIgnoreCase` or `StringNotLike`, alone, with `IfExists` or with `ForAllValues:`, with a value that matches `NONE`.
- `StringEquals`, `StringEqualsIgnoreCase` or `StringLike` with `IfExists` or with `ForAllValues:`, with no value that matches `NONE`.
- `Null` `true`.

An `Allow` gated on a condition in the first list now grants the search, and a `Deny` gated on it now refuses the search. An `Allow` gated on a condition in the second list no longer grants the search, and a `Deny` gated on it no longer refuses the search. No catalog migration or configuration change is required.
