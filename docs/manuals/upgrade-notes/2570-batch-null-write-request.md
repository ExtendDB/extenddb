### a batch outside its table counts gets DynamoDB's answer for an empty write request

**What changed** (#2588, refs #2570). The 1.3.0 entry for #1266 describes the `SerializationException` that refuses a `BatchWriteItem` outside its table counts when the batch holds a value of another JSON type. 1.3.0 reads `[]` in place of a write request as a request with no members, and answers such a batch with the `ValidationException` of its counts. It answers `[null]` or `[null, null]` there with `SerializationException` and the deserializer's text `invalid type: sequence, expected a map`. ExtendDB now reads an array of one or two nulls as it reads `[]`, as Amazon DynamoDB does. An array of three nulls or more is still a fault.

Amazon DynamoDB answers `SerializationException` with no message to a batch that holds such an empty write request and one of these values:

- a null in a list or as a map value, such as a null table value, a table's list `[null]` or an item `{"pk": null}`
- a `PutRequest` without its `Item` or a `DeleteRequest` without its `Key`, such as `{"PutRequest": {}}` or `"Item": null`
- an attribute value that does not hold exactly one of its members with a value other than null, such as `{"S": null}`, `{}`, `{"S": "a", "N": "1"}` or `{"X": "a"}`
- a string where a boolean goes, such as `{"BOOL": "true"}`

ExtendDB now gives that answer too when the batch holds no value of another JSON type. A null or unknown member of the request, a write request, a `PutRequest` or a `DeleteRequest` is not one of these values, apart from a null `Item` or `Key`. A batch can hold a null `PutRequest` or a null `ReturnConsumedCapacity` beside the empty write request and none of these values. Such a batch keeps the `ValidationException` of the counts, as on Amazon DynamoDB. Amazon DynamoDB gave these answers on 2026-12-19 and 2026-12-20. With `[]` as the empty write request, 1.3.0 answered these batches with the `ValidationException` of the counts. With `[null]` or `[null, null]`, it answered the `SerializationException` above.

**Who is affected.** A client or a test that sends such a batch outside its table counts and matches the 1.3.0 error type or text. A batch within its table counts gets the same answer as before. No catalog migration or configuration change is required. After a rollback to 1.3.0, the server answers such a request as 1.3.0 did.
