### A string with an invalid UTF-8 byte or a lone surrogate escape goes to authentication first

**What changed** (fixes #1196). On a server, a request body whose strings hold an invalid UTF-8 byte or a lone surrogate escape (such as `\ud800`) now goes to authentication first, as on DynamoDB (measured 2026-12-24 and 2026-12-25). With no signature, the answer is `MissingAuthenticationTokenException`. Signed for an access key that does not exist, it is `UnrecognizedClientException`, and with a wrong secret it is `InvalidSignatureException`. Before, each of these requests got `{"__type":"com.amazon.coral.service#SerializationException"}` with no message.

A signed body whose first value is an object with an invalid UTF-8 byte in a string still gets `SerializationException`. It now carries the message `malformed input around byte N`, where N is the offset DynamoDB names, also in a body nested past the parse limit. Before, it had no message. A body whose first value is not an object keeps the answer with no message.

These bodies still get another answer than DynamoDB gives:

- a lone surrogate escape, the bytes ED A0 to ED BF, or a bad byte in a member the operation does not read, which DynamoDB serves (#2868)
- a number outside the double range in a member the operation does not read (#2077)
- `\u12G4`, NUL, VT or FF in a body of 127 levels or less with no bad string before it, which is refused before authentication (#1433)
- bytes other than white space after the first value (#1008)

**Who is affected.** A client, a test or an alarm that matches the old answer to these bodies. No catalog migration or configuration change is required.
