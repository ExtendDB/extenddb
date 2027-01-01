### Reads and writes on a table with a vector index bill each vector at 4 bytes per dimension

**What changed** (fixes #1870). On a table with a vector index, the read and write units of an item now use a billed size. It counts each attribute that a vector index covers as its name plus 4 bytes per dimension of the index, whatever value it holds. DynamoDB bills a list of numbers and an S value stored before the index was created so (measured). It refuses a write of another type under the attribute. Earlier releases counted the stored size of the attribute, as for any other attribute. The billed size applies from the first request after an `UpdateTable` creates or deletes a vector index. The change applies to `ConsumedCapacity` and to the `ConsumedReadCapacityUnits` and `ConsumedWriteCapacityUnits` metrics. It also applies to the units that the throttle buckets of the table take when `throttling_enabled` is on. The units of a global or local secondary index copy keep the stored size. So do the 400 KB item limit and the 1 MB page of a Query or Scan. DynamoDB ends the page of a Query, a Scan and a PartiQL read by the stored size (measured).

**Who is affected.**

- A client or a dashboard that reads the units of a table with a vector index. A vector whose stored size is less than 4 bytes per dimension, such as a list of `0.1`, now costs more units. A vector whose stored size is more than 4 bytes per dimension costs fewer.
- A table with a vector index when `throttling_enabled` is on. A workload whose vectors are stored in less than 4 bytes per dimension can now be throttled at a rate that earlier releases served.

No catalog migration or configuration change is required.
