### an arithmetic value for an index key names the number types and the index as DynamoDB does

**What changed** (#702). An `UpdateExpression` or a PartiQL `UPDATE` that
writes an arithmetic value (`a + b`, `a - b`) to a secondary index key of
another type is refused with `ValidationException`
`Type mismatch for Index Key ... Expected: S Actual: {N,HD,DOUBLE,FLOAT}`, as
Amazon DynamoDB answers. `ExecuteStatement` names five types and
`ExecuteTransaction` and `BatchExecuteStatement` name six. 1.3.0 wrote a bare `N`.
When an `UpdateItem` or `TransactWriteItems` request gives two index keys a
value of the wrong type, the answer names the first index in name order, and
the first key attribute of that index in key schema order, whatever the order of
the actions. 1.3.0 named the index of the first action.

**Who is affected.** Clients that match the text after `Actual:` or the index
name of this refusal. The request is refused as before and nothing is written.
No catalog migration or configuration change is required.
