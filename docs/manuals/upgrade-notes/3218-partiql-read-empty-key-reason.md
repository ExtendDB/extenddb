### An ExecuteTransaction read gives the schema reason for an empty key value

**What changed** (fixes #3218, measured 2027-01-02). In an `ExecuteTransaction` of `SELECT` statements, a member whose empty string or binary key value cancels the transaction now gets the reason `The provided key element does not match the schema`, as in Amazon DynamoDB. A key value of the wrong type gets the same reason. Before this change, ExtendDB gave the text `One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: <name>` as the reason, with `binary` in place of `string` for a binary value.

**Who is affected.** Clients and tests that read the cancellation reasons of an `ExecuteTransaction` read with an empty key value. No catalog migration or configuration change is required.
