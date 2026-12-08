### `Scan` checks its values against the number rules, before the table lookup and the IAM decision

**What changed** (#562, fixes #545). `Scan` checks the values of `ExpressionAttributeValues` before it looks the table up, as `Query` does from 1.1.0. On every backend:

- An `N` value that is not a number answers 400 `ValidationException` `The parameter cannot be converted to a numeric value: <value>`, or the overflow, underflow or 38-digit text. The check reads every value of the map, `NS` members and values inside `L` and `M` included. It also reads a value that the `FilterExpression` does not read, and the values of a request with no expression. DynamoDB gives the same texts (measured in us-east-1 on 2026-10-24, 2026-11-23 and 2026-12-03, each request twice). 1.1.0 did not check these values: `a = :n` with `:n` set to `{"N": "bob"}` matched no item and answered 200 with `Count: 0`. The same request on a table that does not exist answered `ResourceNotFoundException`. 1.1.0 answered a value that the `FilterExpression` does not read with `Value provided in ExpressionAttributeValues unused in expressions: keys: {:n}`, and a request with no expression with `ExpressionAttributeValues can only be specified when using expressions`. The [v1.1.0 `Query` entry](#v110-query-checks-its-values-against-the-number-rules-and-the-key-schema) says that Scan inputs are not checked. In 1.2.0, Scan still does not check the numbers in a legacy `ScanFilter` or in `ExclusiveStartKey` (#564).
- These checks run before the table lookup, in the order that DynamoDB uses for a request whose values it can read (measured 2026-11-19 and 2026-11-23):
  1. the `Limit`, `Segment` and `TotalSegments` ranges
  2. `ReturnConsumedCapacity`
  3. the mix of expression and non-expression parameters
  4. `ExpressionAttributeNames`
  5. the numbers
  6. an empty set or a set with a duplicate member
  7. `Select`

  So a Scan with more than one fault can get another `ValidationException` than in 1.1.0. 1.1.0 checked the ranges after the table lookup. `Limit` 0 now answers `1 validation error detected: Value at 'Limit' failed to satisfy constraint: Member must have value greater than or equal to 1`, the text that `Query` and DynamoDB give. 1.1.0 answered the same text with `Value '0' at 'limit'` in place of `Value at 'Limit'`, or `ResourceNotFoundException` on a table that does not exist. The `Segment` and `TotalSegments` texts change too, and some requests get DynamoDB's older form of these texts. The note on the `Limit`, `Segment` and `TotalSegments` texts (#850) describes both.
- The server runs the same checks before the IAM decision, as for `Query`. A request that fails one of the checks gets its answer also when the caller may not Scan the table. That answer is the check's `ValidationException`, or the `SerializationException` of a member of the wrong JSON type. 1.1.0 answered such a caller with `AccessDeniedException`. DynamoDB made the checks ahead of the IAM decision for a role allowed only `dynamodb:DescribeTable` (measured 2026-11-19).

**Who is affected.** A client, a test or an alarm that matches the 1.1.0 status codes or texts of these Scan requests. A client that relied on 1.1.0 to serve a Scan with a malformed number. No catalog migration or configuration change is required. After a rollback to 1.1.0, these requests get the 1.1.0 answers again.
