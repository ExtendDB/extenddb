### a request body with a JSON syntax fault gets a `SerializationException` with no message

**What changed** (#1261, fixes #1195). On a server, a request body that is not valid JSON gets HTTP 400 and `{"__type":"com.amazon.coral.service#SerializationException"}` with no message member. DynamoDB answers the bodies of #1195 in this way (measured 2026-11-19 and 2026-11-20). 1.1.0 also sent the message `Start of structure or map found where not expected: ` with the JSON parser's error text. The WebAssembly build still sends the message (#1471).

These bodies get the same answer from ExtendDB, where DynamoDB answers them in another way:

- bytes other than white space after a complete JSON value, and a number written with a leading zero, which DynamoDB reads (#1008, #1257)
- a string with a byte that is not UTF-8, which DynamoDB answers with the message `malformed input around byte` and the byte offset when the request is signed (#1196)
- an unsigned empty body, which DynamoDB answers with `MissingAuthenticationTokenException` (#1259)

**Who is affected.** A client that reads the message of this `SerializationException` finds none. No catalog migration or configuration change is required.
