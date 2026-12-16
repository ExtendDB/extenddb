### a `B` value that does not decode gets the `SerializationException` text of DynamoDB

**What changed** (#1260). A request with a `B` value or a `BS` member that does not decode as base64 still gets a `SerializationException` with HTTP status 400. Its message is now the text that DynamoDB sends for the value, or no message. 1.1.0 sent `Start of structure or map found where not expected: invalid base64: ` and the error of the decoder. The new message depends on the length of the value in UTF-8 bytes:

- A value of 1 byte, such as `a`, gets `Buffer is too short for base64 encoding`.
- The value `==` gets no message.
- Any other value whose length is not a multiple of 4, such as `abcde`, gets `Base64 encoded length is expected a multiple of 4 bytes but found: <length>`.
- A value whose length is a multiple of 4, made of bytes in `[A-Za-z0-9+/]` and then one to four `=`, gets `Invalid last non-pad Base64 character dectected`, with the spelling of DynamoDB. `YR==` and `Y===` are examples.
- Every other value that does not decode, such as `!!!!`, `YQ======` and `Y=======`, gets no message. The entry for #1355 gives the answers for a value with `=` or another character inside.

This applies to a value in an item, a key, an expression attribute value and a PartiQL parameter, also inside an `M` or an `L`. The values that decode do not change, and neither does the stored data. Other `SerializationException` texts keep the prefix. An ImportTable line with such a value got `Invalid DynamoDB item at line N` in 1.1.0. Now it ends the reading of its file, as the entry for #1370 gives. The request answers HTTP 200, and the import ends `FAILED`.

**Who is affected.** A client, a test or an alarm that matches the 1.1.0 text. No catalog migration or configuration change is required. After a rollback to 1.1.0, the server sends the 1.1.0 text again.
