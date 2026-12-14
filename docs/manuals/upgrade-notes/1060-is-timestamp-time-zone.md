### PartiQL `IS TIMESTAMP WITH TIME ZONE` and `IS TIMESTAMP(n)` are refused as DynamoDB refuses them

**What changed** (#1060). ExtendDB read `WITH TIME ZONE` after `TIMESTAMP` in an `IS` test, and a precision in parentheses after `TIMESTAMP`, and answered `Unsupported data type for IS operator: TimestampType`. It now answers as DynamoDB does: `x IS TIMESTAMP WITH TIME ZONE` gets `Unexpected token after expression`, and `x IS TIMESTAMP(3)` gets `is type argument timestamp must have arity of 0..0`, both as `ValidationException`. `WITH TIME ZONE` and a precision after `TIME`, and a precision after `VARCHAR`, are read as before.

**Who is affected.** Callers that match on the old message text for these two statement forms. Both forms were refused before and still are. No catalog migration or configuration change is required.
