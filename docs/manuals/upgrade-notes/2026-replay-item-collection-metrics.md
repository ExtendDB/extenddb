### A `TransactWriteItems` replay with `ReturnItemCollectionMetrics` `SIZE` lists the item collections

**What changed** (#2026). A `TransactWriteItems` request sent again with the same `ClientRequestToken` and the same parameters is not applied a second time. With `ReturnItemCollectionMetrics` `SIZE`, the answer to that replay now has `ItemCollectionMetrics`, as on DynamoDB. It lists the item collections of the request's write members, as the answer to the first request does. An earlier release answered the replay without the member. A request can have no member that writes to a table with a local secondary index. Its replay answers without the member, as before and as on DynamoDB.

**Who is affected.** A client that reads `ItemCollectionMetrics` from the answer to a retried `TransactWriteItems`. No catalog migration or configuration change is required.
