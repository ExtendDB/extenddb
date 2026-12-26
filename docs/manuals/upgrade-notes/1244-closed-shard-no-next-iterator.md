### GetRecords on a closed shard read to its end leaves NextShardIterator out

**What changed** (#1244). `GetRecords` on a shard of a disabled stream always sent `NextShardIterator`, so a consumer that ends a shard on a missing `NextShardIterator` kept polling it. A page that reaches the last record of a closed shard now has no `NextShardIterator`, as DynamoDB Streams answers a `Limit` 1000 read, an iterator past the last record and a `LATEST` iterator (measured in us-east-1 on 2026-12-24). A page that holds `Limit` records keeps it, and so does every page of an open shard. DynamoDB also keeps `NextShardIterator` on a short page with records inside a closed shard when `Limit` is below about 50, and ExtendDB drops it there (#2875).

**Who is affected.** A stream consumer that polls a closed shard. It now ends the shard on the missing member. No catalog migration or configuration change is required.
