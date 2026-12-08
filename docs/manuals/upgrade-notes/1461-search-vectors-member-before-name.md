### `SearchVectors` names a missing required member before a table name, an index name or a `ReturnConsumedCapacity` fault

**What changed** (refs #1461 and #1568). A `SearchVectors` body that lacks `TableName`, `IndexName`, `SearchVector` or `TopK` now answers 400 `ValidationException` with the message ``missing field `<member>` `` even when the table name or index name is malformed, or when `ReturnConsumedCapacity` is a string outside `NONE`, `TOTAL` and `INDEXES`. Before, the table name's pattern error or the `ReturnConsumedCapacity` enum error answered. A body with every required member answers as before, and a `ReturnConsumedCapacity` that is not a string still answers `SerializationException`.

**Who is affected.** A client that sends such a body and matches the old pattern or enum error text. No catalog migration or configuration change is required.
