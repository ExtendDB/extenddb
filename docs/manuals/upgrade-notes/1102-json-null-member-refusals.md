### A JSON null in a key, an item or an AttributesToGet list is refused as DynamoDB refuses it

**What changed** (#1102). A JSON null in a `Key` or `Item` member, in an `ExpressionAttributeValues` entry of a write, in an `ExclusiveStartKey` member, or in an `AttributesToGet` list used to answer `SerializationException`. It now answers `ValidationException` with the text of DynamoDB. Where a body holds several such members, the answer follows the order DynamoDB reads them in, not the order they are written in. A `ScanIndexForward` of null is read as a missing member. An empty `AttributesToGet` name on GetItem, BatchGetItem, Query and Scan is refused with `Empty attribute name`; it was served before.

**Who is affected.** clients that sent a null in these members and matched on the exception type, and clients that sent an empty `AttributesToGet` name and got an item back. No catalog migration or configuration change is required.
