### GetItem, BatchGetItem, Query and Scan refuse an AttributesToGet list that names an attribute twice

**What changed** (#1852). A GetItem, BatchGetItem, Query or Scan whose `AttributesToGet` repeats a name gets HTTP 400 and a `ValidationException` with the message `One or more parameter values were invalid: Duplicate value in attribute name: a`, where `a` is the repeated name. DynamoDB answers these requests in this way (measured in us-east-1 on 13, 14 and 20 Nov 2026 and on 2026-12-10, per the issue). Earlier releases answered 200 and returned the attribute once. A Query with a `KeyConditionExpression` and a repeated name used to answer the mixed-parameters text; it now answers the duplicate text, as DynamoDB does.

The order of this check against the key checks, the table name checks and the other parameter checks is not measured, apart from the Query row above. A GetItem or Query that names a table ARN in another account still answers `AccessDeniedException`, because the cross-account refusal runs first.

**Who is affected.** A client that sends a repeated `AttributesToGet` name now gets an error. No catalog migration or configuration change is required.
