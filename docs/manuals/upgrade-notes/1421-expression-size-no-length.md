### The expression size refusal no longer ends with the expression's length

**What changed** (#1421). An expression over the 4096 byte limit gets `Invalid <Kind>: Expression size has exceeded the maximum allowed size;` with nothing after it, as Amazon DynamoDB sends it (measured 2026-12-24). Before this change, a Scan `FilterExpression` and a `ConditionExpression` in `TransactWriteItems` got ` expression size: N` after that text, where N is the expression's length in bytes. The other expressions and operations already sent the text with no length.

**Who is affected.** Clients and tests that expect the length in the text of these two refusals. No catalog migration or configuration change is required.
