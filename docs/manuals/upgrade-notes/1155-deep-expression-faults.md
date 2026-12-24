### Expressions with calls nested past the depth limit name their first fault

**What changed** (#1155, #2320). An `UpdateExpression`, `ConditionExpression` or `FilterExpression` whose function calls nest more than `max_expression_depth` levels (150 by default) is answered with its first fault, as Amazon DynamoDB answers it (measured 2026-12-24): a syntax error first, then the first semantic fault in written order, such as a nested `list_append`, an unknown function name, an undefined `:value`, a reserved word or `size` of a number. Before this change, ExtendDB answered `expression nesting depth exceeded`, or the refusal of the call at the limit. An expression past the limit with no fault, and a parenthesis or `NOT` chain past the limit, still answer `expression nesting depth exceeded`.

**Who is affected.** Clients and tests that match the earlier texts for such expressions. No catalog migration or configuration change is required.
