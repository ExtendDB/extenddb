### the server reads a number that ends in a point, or a minus sign alone, in a request body

**What changed** (#1372, refs #1343). On a server, a request body can write a number whose digits end in a point, such as `1.` or `-1.`, or a minus sign alone, `-`. The server reads the first as its digits and the second as 0, as DynamoDB does. The request gets the answer that the same body gets with the plain number. For example, on a table with two items, a Scan with `Limit` `1.` returns 1 item, and a Scan with `Limit` `-` gets the `ValidationException` of `Limit` `0`. Other number forms, such as `1e`, `-.` or `1.e`, still get a `SerializationException` (#1343). The WebAssembly build still refuses both forms (#1471).

1.1.0 answered such a body with a `SerializationException`, with the message `Start of structure or map found where not expected: ` and the JSON parser's error text.

**Who is affected.** A client or a test that sends such a number and matches the 1.1.0 error. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server answers such a request as 1.1.0 did.
