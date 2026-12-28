### an empty index key sent through AttributeUpdates names the index

**What changed** (#423). An `UpdateItem` whose legacy `AttributeUpdates` sets
a global or local secondary index key attribute to an empty string or empty
binary with `PUT` is refused with the message Amazon DynamoDB gives:
`ValidationException` with `One or more parameter values are not valid. A
value specified for a secondary index key is not supported. The AttributeValue
for a key attribute cannot contain an empty string value. IndexName: <index>,
IndexKey: <attribute>` (`binary` for a binary key). The refusal comes before
the `Expected` condition is evaluated and before any action is applied. A
statement over the item size limit is refused with `Item size to update has
exceeded the maximum allowed size` first. 1.2.0 answered with the update
expression message, which names neither the index nor the attribute, and
answered `ConditionalCheckFailedException` when an `Expected` condition
failed. A statement within the limit whose finished item would exceed it now
gets the empty index key message, as Amazon DynamoDB answers; 1.2.0 answered
`Item size to update has exceeded the maximum allowed size`. Nothing is
written in either release. The same
value written by an `UpdateExpression` keeps the update expression message.

**Who is affected.** Clients that send `AttributeUpdates` with an empty value
for an index key and read the error message or code. No catalog migration or
configuration change is required.
