### Scan answers an expression fault ahead of an invalid `Select`

**What changed** (refs #1391). A `Scan` with an invalid `Select` and a fault found by the checks of the expression members now answers that fault, as DynamoDB does (measured 2026-12-29 and 2026-12-30, each request twice). Earlier releases answered the `Select` text. The server makes these checks before the IAM decision when the `Select` is invalid, so a caller without permission gets the same `ValidationException`. When the expression members pass, the `Select` text answers, as before. A `Select` of `SPECIFIC_ATTRIBUTES`, `ALL_ATTRIBUTES`, `ALL_PROJECTED_ATTRIBUTES` or `COUNT` that does not fit the projection or the index now answers after the unused name and value checks, as on DynamoDB. Earlier releases answered the `Select` text first.

**Who is affected.** Clients that send a `Scan` with more than one fault and read the error text. No catalog migration or configuration change is required.
