### an `Expected` entry with the wrong number of values, or with both `Value` and `AttributeValueList`, gets DynamoDB's refusal

**What changed** (#1078, fixes #1042). PutItem, UpdateItem and DeleteItem refuse a legacy `Expected` entry with a `ComparisonOperator` in these cases, with `ValidationException`, and the write does not run. Each text starts with `1 validation error detected: One or more parameter values were invalid: `, as on DynamoDB (measured 2026-11-13, 2026-11-14, 2026-11-17 and 2026-12-13):

- The wrong number of values for the operator gets `Invalid number of argument(s) for the <operator> ComparisonOperator`. `NULL` and `NOT_NULL` take no value, and an empty `AttributeValueList` counts as no value.
- An entry with both `Value` and `AttributeValueList`, also with an empty list, gets `Value and AttributeValueList cannot be used together for Attribute: <name>`.
- An entry with neither field gets `Value or AttributeValueList must be used with ComparisonOperator: <operator> for Attribute: <name>`, except with `NULL` and `NOT_NULL`, which run their conditions.

An unknown operator with both fields or with neither field gets the text of that shape. With one field, it keeps the 1.1.0 text `One or more parameter values were invalid: unknown ComparisonOperator: <operator>`.

1.1.0 evaluated the condition of two kinds of these entries, and ran the write when the condition held. It ignored a `Value` or a list of one or more values beside `NULL` or `NOT_NULL`. For an entry with both fields, it used the list when the list had values, and `Value` when the list was empty. It refused a wrong number of values in that field with its own text. 1.1.0 refused the other entries with `ValidationException` and its own text, with no `1 validation error detected: ` prefix, for example `One or more parameter values were invalid: EQ requires exactly one AttributeValueList member`.

**Who is affected.** Clients that send `NULL` or `NOT_NULL` with a value, or an entry with both fields: 1.1.0 evaluated these conditions, and ExtendDB now refuses the request. Clients that read the text of the other refusals: the text changes, and the error type and the HTTP status stay the same. No catalog migration or configuration change is required.
