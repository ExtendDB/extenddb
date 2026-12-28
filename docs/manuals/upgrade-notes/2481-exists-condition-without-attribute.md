### A transaction EXISTS whose condition names no attribute runs

**What changed** (#2481). An `EXISTS(SELECT * FROM "t" WHERE pk = 'a' AND sk = 'b' AND <condition>)` member of `ExecuteTransaction`, where the condition beside the key has only literal or parameter operands, such as `size('hello') = 5`, `size(?) = 5` or `begins_with('hello', 'h')`, now runs as DynamoDB runs it: the check holds or fails on its operands, and a check that fails cancels the transaction with `ConditionalCheckFailed`. Such a member was refused with the `ValidationException` `ExpressionAttributeNames must not be empty`.

**Who is affected.** Clients that send such a member. No catalog migration or configuration change is required.
