### TransactWriteItems refuses a member condition over 300 operators

**What changed** (#1045). `TransactWriteItems` counts the operators and functions of the `ConditionExpression` of each member, as Amazon DynamoDB does (measured 2026-12-24). A member condition with more than 300 operators gets `Invalid ConditionExpression: The expression contains too many operators; operator count: <n>` before the transaction runs. The count follows the semantic pass and comes before the `UpdateExpression`, the unused names and values, the condition size and every table lookup. An `UpdateExpression` is not counted. `max_expression_operators` now covers transactions. Before this change, ExtendDB ran such a transaction.

**Who is affected.** Clients that send a `TransactWriteItems` member whose condition has more than 300 operators. They get a `ValidationException` and the transaction does not run. No catalog migration or configuration change is required.
