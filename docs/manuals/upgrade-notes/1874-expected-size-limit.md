### an Expected map over the item size limit is refused

**What changed** (#1874). `PutItem`, `UpdateItem` and `DeleteItem` refuse an
`Expected` map larger than 409,600 bytes, as Amazon DynamoDB does. The map is
sized as an item is: the bytes of every attribute name, plus the size of every
`Value` and `AttributeValueList` member. The answer is `ValidationException`
with `Item size has exceeded the maximum allowed size`, and nothing is written.
The refusal follows the table lookup and the key checks and comes before the
condition is evaluated. A map of 409,600 bytes is evaluated. 1.1.0 evaluated a
larger map and applied the write when the condition held. `ScanFilter` and
`QueryFilter` keep no such limit.

**Who is affected.** Clients that send an `Expected` map of more than 409,600
bytes. A write that 1.1.0 applied, or answered with
`ConditionalCheckFailedException`, is now refused. No catalog migration or
configuration change is required.
