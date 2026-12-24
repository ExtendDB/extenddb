### every expression syntax error gets DynamoDB's token and near text

**What changed** (fixes #839). A `ConditionExpression`, `FilterExpression`, `KeyConditionExpression`, `UpdateExpression` or `ProjectionExpression` that does not parse now answers `Invalid <Member>: Syntax error; token: "<token>", near: "<text>"` for every fault, as Amazon DynamoDB does. The token is the one where the grammar stops, or `<EOF>`. The near text runs from the token before it to the token after it. 1.3.0 gave this text only for an operator or a keyword out of place. For other faults it gave its own text, such as `expected attribute name` for `a,,b`, `expected ')'` for `(#v = :v`, `unexpected token at position 3` for `#v = :v )`, `expected '='` for `SET a, b = :v` and `expected numeric index in brackets` for `l[-1]`. A name that starts with a digit, as in `1 = :v`, `a.1 = :v` or `SET a = 1`, is now a syntax error at the digit. 1.3.0 read it as an attribute name.

A syntax error now comes ahead of a reserved word in a condition, filter, key condition or projection. `status` as a `ConditionExpression` answers `token: "<EOF>", near: "status"`, and `some-name` answers `token: "-", near: "some-name"`. 1.3.0 answered `Attribute name is a reserved keyword` for both. An expression that parses still answers the reserved word, as in `status = :v`.

PutItem, UpdateItem and DeleteItem keep the `1 validation error detected: ` prefix on the condition and update messages.

**Who is affected.** Clients and tests that send an expression that does not parse and read the error text. No catalog migration or configuration change is required. After a rollback to 1.3.0, the server answers such a request as 1.3.0 did.
