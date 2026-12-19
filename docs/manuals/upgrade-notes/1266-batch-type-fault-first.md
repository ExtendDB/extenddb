### a batch outside its table counts with a value of another JSON type gets `SerializationException`

**What changed** (#1285, refs #1266). The 1.2.0 entry for #1268 describes the `ValidationException` that refuses a `BatchWriteItem` or a `BatchGetItem` outside its table counts. Such a batch has more than 25 tables (`BatchWriteItem`) or more than 100 tables (`BatchGetItem`). A batch with no table is outside its counts too. So is one whose table has no request or key, or more than 25 requests or 100 keys. When such a batch also holds a value of another JSON type than its member takes, ExtendDB now answers `SerializationException`. The value can be in any table and at any element of a list. Examples are a number in place of a table's list of write requests and `{"Keys": 1}`. An array where an object goes is one too, apart from `[]` or an array of one or two nulls as a write request. Others are an attribute value `{"S": 1}` and a `ConsistentRead` of `"x"` or `"may not be empty"`. Amazon DynamoDB answers `SerializationException` to these requests over the table count (measured 2026-11-20, 2026-11-21, 2026-12-02 and 2026-12-19). The message is `Start of structure or map found where not expected: ` and the deserializer's text, which is not the text of Amazon DynamoDB (#1012). 1.2.0 answered such a batch with the `ValidationException` of its counts.

These values keep the `ValidationException` of the counts, as on Amazon DynamoDB (measured 2026-11-20, 2026-11-21, 2026-11-25, 2026-12-02 and 2026-12-19):

- a null, which is an absent member, such as the attribute value `{"S": null}`
- a string where a boolean goes that Amazon DynamoDB reads as a boolean, such as a `ConsistentRead` of `"true"`, `"TRUE"`, `"1"` or `"false"`
- an empty array `[]`, or an array of one or two nulls such as `[null]`, as a write request, which Amazon DynamoDB reads as one with no members
- a member that the request does not name, such as `X` in the attribute value `{"X": "a"}`

Amazon DynamoDB answers `SerializationException` to a batch that holds such a write request and a null at some other places (measured 2026-12-19, #2570). Examples are `[[], null]` and `[[null]]` beside a null table value. ExtendDB keeps the `ValidationException` there.

**Who is affected.** A client or a test that sends such a batch and matches the 1.2.0 error type or text. The HTTP status 400 does not change. A batch within its table counts gets the same answer as before. No catalog migration or configuration change is required. After a rollback to 1.2.0, the server answers such a request as 1.2.0 did.
