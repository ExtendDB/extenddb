### Scan sends the Select rule refusals with the prefix

**What changed** (#832). `Scan` sends the three `Select` refusals with the prefix `1 validation error detected: `, as Amazon DynamoDB does (measured 2026-12-23). The refusals are `Must specify the AttributesToGet or ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES` and `Cannot specify the ProjectionExpression when choosing to get ...` for `ALL_ATTRIBUTES`, `ALL_PROJECTED_ATTRIBUTES` and `COUNT`. Before this change, ExtendDB sent these `Scan` refusals without the prefix. `Query` already sent them with it.

**Who is affected.** Clients and tests that match the earlier `Scan` texts exactly. No catalog migration or configuration change is required.
