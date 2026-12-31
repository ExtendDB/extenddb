### SearchVectors names the position of a missing member

**What changed** (#1461). A `SearchVectors` body that lacks `TableName`, `IndexName`, `SearchVector` or `TopK` now answers 400 `ValidationException` with the message ``missing field `<member>` at line L column C``, as Amazon DynamoDB does (measured 2026-12-24). L and C are the line and byte column of the body's closing brace. Before this change, the message ended at the member name.

**Who is affected.** Clients and tests that match the full message text. No catalog migration or configuration change is required.
