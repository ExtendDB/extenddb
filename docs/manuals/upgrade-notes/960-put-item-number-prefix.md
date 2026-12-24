### PutItem sends the number refusals of its item with the prefix

**What changed** (#960). `PutItem` sends the refusal of a number in its `Item` with the prefix `1 validation error detected: `, as Amazon DynamoDB does (measured 2026-12-24). This covers a number that is malformed, out of range or has more than 38 significant digits, at the top level and inside an `NS`, `L` or `M`. An empty `N` gets `The parameter cannot be converted to a numeric value: `, with the colon and the space. Before this change, ExtendDB sent these texts without the prefix and sent an empty `N` without the colon.

**Who is affected.** Clients and tests that expect the earlier `PutItem` texts. No catalog migration or configuration change is required.
