### a table Scan answers a start key that does not fit the key schema with the short text

**What changed** (#1218, fixes #1174). A Scan of a table with an `ExclusiveStartKey` that does not fit the key schema gets `ValidationException` with `The provided starting key is invalid`, as DynamoDB answers it (measured 2026-11-19 and 2026-11-20). 1.1.0 answered `The provided starting key is invalid: The provided key element does not match the schema`. A start key that fits, a Query and a Scan of an index get the same answers as before.

**Who is affected.** A client that matches the longer text. No catalog migration or configuration change is required.
