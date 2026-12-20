### an Expected map over the item size limit is refused

**What changed** (#1874). `PutItem`, `UpdateItem` and `DeleteItem` refuse an
`Expected` map larger than 409,600 bytes, as Amazon DynamoDB does. The map is
sized as an item is: the bytes of every attribute name, plus the size of every
`Value` and `AttributeValueList` member. The answer is `ValidationException`
with `Item size has exceeded the maximum allowed size`, and nothing is written.
The refusal follows the table lookup and the key checks and comes before the
condition is evaluated. A map of 409,600 bytes is evaluated. 1.2.0 set no limit
on the map. `ScanFilter` and `QueryFilter` keep no such limit.

**Who is affected.** Clients that send an `Expected` map of more than 409,600
bytes. A write that 1.2.0 applied, or answered with
`ConditionalCheckFailedException`, is now refused. A map of 100,000 entries
aborted the 1.2.0 server with a stack overflow. On a MongoDB table with no
stream and no GSI, 1.2.0 sent the condition of an `UpdateItem` or `DeleteItem`
to MongoDB as a filter. It did so only when MongoDB could evaluate each entry,
as it can `Exists: false` and a string value. MongoDB refused the filter of a
map of 100 such entries or more, and of some maps of 99, and 1.2.0 answered
HTTP 500. This release refuses such a map when it is over 409,600 bytes and
evaluates it otherwise. No catalog migration or configuration change is
required.
