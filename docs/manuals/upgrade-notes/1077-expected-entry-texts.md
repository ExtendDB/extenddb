### The Exists faults, an empty entry and an unknown operator of an Expected entry get DynamoDB's texts

**What changed** (#1077). `PutItem`, `UpdateItem` and `DeleteItem` refuse these legacy `Expected` entries with the text that Amazon DynamoDB sends, after `1 validation error detected: ` (measured 2026-12-24 in us-east-1, on a table that exists and on one that does not, each request twice):

| Entry `a` | Text after `1 validation error detected: ` |
|---|---|
| `Exists` beside a `ComparisonOperator` | `One or more parameter values were invalid: Exists and ComparisonOperator cannot be used together for Attribute: a` |
| `Exists` false beside a `Value` | `One or more parameter values were invalid: Value cannot be used when Exists is false for Attribute: a` |
| `Exists` true with no `Value` | `One or more parameter values were invalid: Value must be provided when Exists is true for Attribute: a` |
| `{}` | `One or more parameter values were invalid: Value must be provided when Exists is null for Attribute: a` |
| an unknown `ComparisonOperator` such as `FOO` | `Value 'FOO' at 'expected.a.member.comparisonOperator' failed to satisfy constraint: Member must satisfy enum value set: [IN, NULL, BETWEEN, LT, NOT_CONTAINS, EQ, GT, NOT_NULL, NE, LE, BEGINS_WITH, GE, CONTAINS]` |

Before this change, ExtendDB sent these texts with no prefix and no attribute name. It sent `Value or ComparisonOperator must be specified` for `{}` and `unknown ComparisonOperator: FOO` for an unknown operator. It read `Exists` true with no `Value` as `attribute_exists(a)` and ran the write: a PutItem whose item held `a` was written, and a table that does not exist got `ResourceNotFoundException`. The request is now refused before the table lookup, and the write does not run.

When the `Expected` values make the request 128 JSON levels deep or more, DynamoDB sends the four `Exists` and empty entry texts without `1 validation error detected: `, and ExtendDB does the same when the request has no `ExpressionAttributeValues`. In that form DynamoDB checks one entry after another in the order of a Java `HashMap` built from the entries, so a value of 33 or more nested levels in an entry comes ahead of these faults in a later entry. Before this change, ExtendDB answered an empty entry, `Exists` false with a `Value` or `Exists` beside a `ComparisonOperator` in the later entry there, and ExtendDB now answers the nesting text.

`UpdateItem` now checks the depth of its `AttributeUpdates` values ahead of the `Expected` entries and the table lookup, as DynamoDB does (measured 2026-12-31 in us-east-1, each request twice). A value of 32 to 61 nested maps now gets the nesting text after `1 validation error detected: `. Before this change it got the nesting text with no prefix. On a table that does not exist, a value of 32 maps or more now gets the nesting text. Before this change that request got `ResourceNotFoundException`.

**Who is affected.** Clients that send `{"Exists": true}` with no `Value`: the request is now refused. Clients that send an `UpdateItem` value of 32 maps or more, which get the new prefix, or the nesting text in place of `ResourceNotFoundException`. Clients and tests that match the old texts. No catalog migration or configuration change is required.
