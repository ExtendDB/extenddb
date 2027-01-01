### A request body is read up to the end of its first JSON value

**What changed** (#1008). On a server, the bytes after the first JSON value of a request body are handled as DynamoDB handles them (measured 2026-12-23 to 2026-12-30). Before this change any byte other than white space after a complete value got a `SerializationException` with no message, before or after authentication.

- After a top-level object, the bytes are ignored on every operation except `SearchVectors`. A signed PutItem with ` tail`, `{}` or a second PutItem after its object stores the first item only, and answers as that object alone does. A tail that names another table does not change the table the request acts on or the table its authorization checks. One case differs before authentication: the tail counts toward the 127 level depth of the #1433 check. Unsigned, a first object with `\u12G4` in a string gets `SerializationException` alone, and `MissingAuthenticationTokenException` with a tail of 6,000 `[`. DynamoDB gives `MissingAuthenticationTokenException` to both.
- After a top-level array, the bytes are ignored before authentication only. Unsigned, `[] x` gets `MissingAuthenticationTokenException`. Signed, it still gets a `SerializationException` with no message.
- After a top-level string, number, `true`, `false` or `null`, one byte is ignored before authentication, and two or more bytes get a `SerializationException` with no message. Unsigned, `1x` gets `MissingAuthenticationTokenException`. Signed, it still gets a `SerializationException` with no message.
- The 16 MiB limit counts the bytes after the value, and the signature covers them.
- `SearchVectors` keeps its earlier answer. Its body is not read before authentication, and signed, any byte other than white space after its object gets a `SerializationException` with no message.

The entry for v1.2.0 lists "bytes other than white space after a complete JSON value" (#1008) among the bodies DynamoDB answers in another way. That item no longer applies. The WebAssembly build still refuses every byte after the value (#1471).

**Who is affected.** A client or test that sends bytes after a request body's object and expects a `SerializationException`. It now gets the answer of the object alone. No catalog migration or configuration change is required.
