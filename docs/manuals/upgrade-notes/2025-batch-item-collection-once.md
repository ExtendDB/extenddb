### BatchWriteItem lists each item collection once in ItemCollectionMetrics

**What changed** (fixes #2025). With `ReturnItemCollectionMetrics` `SIZE`, BatchWriteItem lists each item collection that the batch writes once in the table's `ItemCollectionMetrics` list, however many Puts and Deletes of the batch reach it. DynamoDB does the same (measured 2026-12-17). Earlier releases added one entry for each write, so a batch with two writes into one item collection listed that collection twice. Each entry keeps `SizeEstimateRangeGB` `[0.0, 1.0]`.

**Who is affected.** A client or a test that counts the entries of `ItemCollectionMetrics`, or that expects one entry for each write of a BatchWriteItem. No catalog migration or configuration change is required.
