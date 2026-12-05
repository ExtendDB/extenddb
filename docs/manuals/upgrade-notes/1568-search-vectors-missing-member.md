### `SearchVectors` answers `ValidationException` for a body without a required member

**What changed** (#1568, refs #1461). A `SearchVectors` body that lacks `TableName`, `IndexName`, `SearchVector` or `TopK` now answers 400 `ValidationException` with the message ``missing field `<member>` ``, as DynamoDB does (measured 2026-11-24 and 2026-12-05). With two members missing, the answer names the member that comes first in that order. v1.1.0 answered 400 `SerializationException` "Start of structure or map found where not expected: missing field `<member>`". DynamoDB ends the message with ` at line L column N`, the position of the body's closing brace. ExtendDB does not add that suffix.

**Who is affected.** A client that catches `SerializationException` for a `SearchVectors` body with a missing member gets `ValidationException` after this change. A client that matches the full message text sees no position suffix. No catalog migration or configuration change is required.
