### A `TransactWriteItems` replay with `ReturnItemCollectionMetrics` `SIZE` lists the item collections

**What changed** (#2026). A `TransactWriteItems` request sent again with the same `ClientRequestToken` and the same parameters is not applied a second time. With `ReturnItemCollectionMetrics` `SIZE`, the answer to that replay now has `ItemCollectionMetrics`, as on DynamoDB. It lists the item collections of the replay's write members. An earlier release answered the replay without the member. A request can have no member that writes to a table with a local secondary index. Its replay answers without the member, as before and as on DynamoDB.

A table of the request can be deleted and created again under its name between the first send and the replay. The replay leaves out each table created after the first send. DynamoDB does the same when the table had no local secondary index at the first send. When the table had one, DynamoDB lists its item collections and the replay does not (#2405). On Cassandra, a token does not expire (#1759). A replay there more than about 10 minutes after the first send answers the listed item collections and writes nothing. DynamoDB applies the write again.

**Who is affected.** A client that reads `ItemCollectionMetrics` from the answer to a retried `TransactWriteItems`. No catalog migration or configuration change is required.
