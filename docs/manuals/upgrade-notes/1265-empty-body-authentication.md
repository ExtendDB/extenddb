### a request with an empty body goes to authentication first

**What changed** (#1265, fixes #1259). On a server, a request with an empty body gets the authentication error when its signature is missing or not valid, as DynamoDB answers. With no signature, the answer is `MissingAuthenticationTokenException`. Signed for an access key that does not exist, it is `UnrecognizedClientException`, and with a wrong secret it is `InvalidSignatureException`. A signed empty body still gets a `SerializationException` with no message.

1.1.0 checked the body before authentication. It answered an empty body with a `SerializationException` for every signature, with the message `Start of structure or map found where not expected: ` and the JSON parser's error text.

**Who is affected.** A client or a test that sends an empty body without a valid signature and matches the 1.1.0 error type. The HTTP status 400 does not change. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server answers such a request as 1.1.0 did.
