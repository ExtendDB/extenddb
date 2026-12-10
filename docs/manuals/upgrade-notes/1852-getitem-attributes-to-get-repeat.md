### GetItem refuses an AttributesToGet list that names an attribute twice

**What changed** (#1852). A GetItem whose `AttributesToGet` repeats a name gets HTTP 400 and a `ValidationException` with the message `One or more parameter values were invalid: Duplicate value in attribute name: a`, where `a` is the repeated name. DynamoDB answers this request in this way (measured 2026-12-10, two runs), before it looks up the table. Earlier releases answered 200 and returned the attribute once.

BatchGetItem, Query and Scan still accept a repeated name in `AttributesToGet`. DynamoDB's answer for them is not measured.

**Who is affected.** A client that sends a GetItem with a repeated `AttributesToGet` name now gets an error. No catalog migration or configuration change is required.
