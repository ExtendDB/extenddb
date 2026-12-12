### the server reads a number with leading zeros in a request body as the plain number

**What changed** (#1344, fixes #1257). On a server, a request body can write a number with leading zeros, such as `01`, `-010` or `00.5`. The server reads it as the plain number, as DynamoDB does. The request gets the answer that the same body gets with the plain number. For example, on a table with two items, a Scan with `Limit` `01` returns 1 item.

1.1.0 answered such a body with a `SerializationException`, with the message `Start of structure or map found where not expected: ` and the JSON parser's error text.

**Who is affected.** A client or a test that sends a number with leading zeros and matches the 1.1.0 error. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server answers such a request as 1.1.0 did.
