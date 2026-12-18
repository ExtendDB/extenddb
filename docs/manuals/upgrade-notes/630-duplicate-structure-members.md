### A member of a request structure written twice is still read last-wins

**What changed** (#630). Nothing changes for this case; the note says where the refusal of a repeated name stops. A request that writes a member of a request structure twice, such as `TableName` or `ReturnValues` at the top level, `Put` in a `TransactItems` element or `Exists` in an `Expected` entry, keeps the last value and runs, as in earlier releases. DynamoDB refuses it with HTTP 400 `SerializationException` `Duplicate key found in payload`. Only a name written twice in an attribute value or in a map of an item request is refused by this release.

**Who is affected.** A client that builds the body text by hand and repeats a structure member. A JSON encoder does not write one. No catalog migration or configuration change is required.
