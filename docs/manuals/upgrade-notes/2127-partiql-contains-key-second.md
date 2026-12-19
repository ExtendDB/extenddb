### A PartiQL `SELECT` read by key refuses `contains` with a key attribute second

**What changed** (fixes #2127, measured 2026-12-18). In a PartiQL `SELECT` that reads by key, `contains(a, sk)` has another attribute first and a key attribute second. ExtendDB now reads it as it reads `a = sk`, and reads `contains(size(a), sk)` as it reads `size(a) = sk`. So ExtendDB refuses such a statement with `ValidationException` and the message `Filter Expression can only contain non-primary key attributes: Primary key attribute: <key>`, as DynamoDB does. Before this change, ExtendDB ran it as a scan and returned the matching items. For example, `SELECT * FROM "t" WHERE pk = 'p' AND contains(samesk, sk)` answered HTTP 200 with items, and now gets the refusal for `sk`. With a value or a key attribute first, `contains('x', sk)` and `contains(sk, samesk)` still run as a scan. A `SELECT` with no key condition keeps its answer, and so does the WHERE of an `UPDATE` or a `DELETE`.

Inside an OR, the answer depends on the other conditions of the OR. ExtendDB and DynamoDB give these answers:

- `pk = 'p' AND (a = b OR contains(samesk, sk))` gets the same refusal for `sk`.
- `pk = 'p' AND (contains(samesk, sk) OR sk = 'r1')` and `pk = 'p' AND (a = b OR contains(size(a), sk))` get `ValidationException` with the message `Overlapping conditions with range keys are not supported in where clause`.
- `pk = 'p' AND contains(samesk, sk) OR pk = 'q'` returns the items of partition `q` and a `NextToken`. The request with that `NextToken` gets the refusal for `sk`.

For an `ExecuteStatement` request, ExtendDB authorizes such a statement as a read by key, as it authorizes `a = sk`. So `dynamodb:LeadingKeys` holds its partition key values, and `dynamodb:FullTableScan` is false. Before this change, ExtendDB authorized it as a scan, with `dynamodb:FullTableScan` true and no `dynamodb:LeadingKeys`. DynamoDB's IAM answer for such a statement is not measured. `ExecuteTransaction` and `BatchExecuteStatement` refuse such a `SELECT` before and after this change, because its WHERE does not hold the full primary key.

**Who is affected.** A client or a test that expects items from such a statement, and a caller under a `dynamodb:LeadingKeys` or `dynamodb:FullTableScan` condition that sends one. No catalog migration or configuration change is required.
