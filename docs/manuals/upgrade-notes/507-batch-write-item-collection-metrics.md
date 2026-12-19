### `BatchWriteItem` with `ReturnItemCollectionMetrics: SIZE` always returns `ItemCollectionMetrics`

**What changed** (#536). A `BatchWriteItem` that asks for
`ReturnItemCollectionMetrics: SIZE` returns `"ItemCollectionMetrics": {}` when
no written item belongs to an item collection, as Amazon DynamoDB does. 1.1.0
left the member out of that response. Without `SIZE`, the member is still
absent.

**Who is affected.** Clients that check whether a `BatchWriteItem` response
has `ItemCollectionMetrics`. No catalog migration or configuration change is
required.
