### An `ExecuteTransaction` member's refusal names its position

**What changed** (fixes #2122 and #2001, measured 2026-12-18). In `ExecuteTransaction`, a refusal of a write member's SET values, WHERE condition or update expression starts with `Validation failed in TransactStatements[<i>]: `, where `<i>` is the member's position. It has no `Invalid ConditionExpression: ` or `Invalid UpdateExpression: ` label. DynamoDB answers the same. Before this change, ExtendDB gave these refusals the label of its `TransactWriteItems` step, or no prefix. These refusals change:

- An arithmetic operand that is not a number, for example `SET n = n + [1]`. The text was `Incorrect operand type for operator or function; operator or function: +, operand type: L` and is now `Validation failed in TransactStatements[0]: Incorrect operand type for operator or function; operator or function: +, operand type: L`.
- A `set_add` or `set_delete` parameter that is not a set.
- A `list_append` operand that is not a list, for example `list_append(l, 1)`. The text started with `Invalid UpdateExpression: `.
- A number as the first operand of `begins_with` in the WHERE of an `UPDATE`, for example `begins_with(1, s)`. The text started with `Invalid ConditionExpression: `.
- A condition function as an operand of `<` in the WHERE of an `UPDATE`, a `DELETE` or an `EXISTS` member, for example `b < attribute_exists(a)`. The text started with `Invalid ConditionExpression: `.

The order changes too. A refusal of a member's condition or update expression now comes ahead of the refusal of a later member's arithmetic operand. For example, `b < attribute_exists(a)` in one member comes ahead of `SET n = n + [1]` in the next one. Such a refusal also comes ahead of these answers for another member, before it or after it. Before this change, ExtendDB checked these expressions after it translated every member, so these answers came first:

- A missing table cancelled the request with `TransactionCanceledException` and the reason `ResourceNotFound` for that member.
- A key value of the wrong type cancelled the request with the reason `ValidationError`.
- A value nested 32 levels deep in an `INSERT` cancelled the request with the reason `ValidationError`.
- An item over 400 KB in an earlier member got `Item size has exceeded the maximum allowed size`.

DynamoDB answers the member's refusal in each case. A refusal from the parse or the parameters of a later member still comes first, where DynamoDB answers the earlier member. Examples are an empty bag `<<>>` and an empty set parameter in the later member.

`ExecuteStatement`, `BatchExecuteStatement` and `TransactWriteItems` keep their answers.

**Who is affected.** A client or a test that matches the old `ExecuteTransaction` texts, or that expects one of the answers in the list above beside such a refusal. No catalog migration or configuration change is required.
