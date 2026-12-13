### UpdateTable refuses an index Create with more than 8 key schema elements, and answers its index rules in DynamoDB's order

**What changed** (#1693).

- An `UpdateTable` that carries `AttributeDefinitions` and a `GlobalSecondaryIndexUpdates` `Create` whose `KeySchema` has more than 8 elements answers 400 `ValidationException` `1 validation error detected: Value '[...]' at 'keySchema' failed to satisfy constraint: Member must have length less than or equal to 8`, before the table is read, as DynamoDB does. Earlier releases created such an index on an existing table.
- The index name, Create throughput and empty Create key schema rules of every element answer before any other index rule, so an element with two actions and a bad index name answers the name rule. The stream rules (`StreamEnabled` without a view type, a disable with a view type) and the table `WarmThroughput` rule answer after the index rules and after the billing mode and table throughput rules, as DynamoDB does.
- The index checks of an `UpdateTable`, and the merge of its `AttributeDefinitions` into an existing table's, no longer grow with the square of the request. A request of 50,000 keys and 50,000 definitions answers in about 0.1 s where it took about 7 s; requests up to the 16 MiB body limit of many index actions or many definitions answer in about a second or less.

**Who is affected.** A client that creates an index of more than 8 key schema elements through `UpdateTable` now gets `ValidationException`. An index that an earlier release created that way stays on its table after the upgrade. A client that sent one of the requests above with two faults gets the other fault's sentence. No catalog migration or configuration change is required.
