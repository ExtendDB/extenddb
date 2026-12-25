### A map or list in ExpressionAttributeValues over the item size limit is refused

**What changed** (#2251). A request whose `ExpressionAttributeValues` holds an `M` or `L` value of more than 409,600 bytes now gets `ExpressionAttributeValues contains invalid value: Item size has exceeded the maximum allowed size for key <placeholder>`, as Amazon DynamoDB answers (measured 2026-12-24). The value is sized as an item without its own 3 bytes of container and without the byte each of its own members adds. A top-level `S`, `B` or set is not checked. The check covers `UpdateItem`, `PutItem`, `DeleteItem`, `Query`, `Scan` and the items of `TransactWriteItems`. Before this change, ExtendDB served such a value in a condition and gave the update size text for a value in an update.

**Who is affected.** Clients and tests that send a map or list of this size in a condition, a filter or an update. No catalog migration or configuration change is required.
