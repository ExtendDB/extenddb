### GetItem, PutItem, UpdateItem and DeleteItem answer a value of the wrong JSON type before the table name

**What changed** (#1479). A value of the wrong JSON type in one of these requests gets HTTP 400 `SerializationException` ahead of every check of the `TableName`, as on DynamoDB (measured 2026-12-24). The value can be a string or a number in place of a map or a string, at the top level or in an attribute value, or a `B` text that does not decode. Before this change, PutItem answered a `TableName` that was absent, null or of a bad length with its `ValidationException` first. All four operations answered a `TableName` outside the pattern with its `ValidationException`, and a table ARN of another account with `AccessDeniedException`.

A null attribute value, an unknown or second type descriptor, an empty attribute value, an enum value outside its set and an unknown member are not such a value. The table name is still answered first for them, as on DynamoDB. The text of the `SerializationException` is ExtendDB's own (#1012).

**Who is affected.** A client that sends a request with both faults. No catalog migration or configuration change is required. After a rollback, these requests get the answers of the earlier release again.
