### on Cassandra, a contended write retries over a window that grows to 256 ms: UpdateItem up to 40 times, PutItem and DeleteItem up to 20 times

**What changed** (#878, #1541). On Cassandra, an UpdateItem that loses its version check to another writer on the same item, or finds the item held by another owner, sleeps a random time and tries again, up to 40 times. In 1.1.0 it tried again up to 20 times, and the sleeps were below a window that grew from 2 ms to 16 ms, 286 ms in all if every window were used. They are now below the window that PutItem and DeleteItem use, 4 ms doubling to 256 ms, 8,956 ms in all. PartiQL `UPDATE` and a TTL table take the same retries. PutItem and DeleteItem now try again up to 20 times, 21 attempts in all, where 1.1.0 made 9. Their 20 sleeps add up to 3,836 ms, where the 8 sleeps of 1.1.0 added up to 764 ms.

The higher counts come from #1541. A put or update on a TTL table now releases the item's claim with one more Paxos round after its batch, before it answers. It no longer clears the claim in the item's own batch. The claim is held through that round, so other writers on the item find it held more often. In a test, 50 writers sent 20 calls each to one item of a TTL table on one Cassandra node, with SDK retries off. Per 1,000 calls, in three runs before #1541, three with #1541 and 9 attempts for PutItem and DeleteItem, and three with this release:

- PutItem answered `TransactionConflictException` to 13 to 38 calls before, 172 to 260 with 9 attempts, and 7 to 10 with this release.
- BatchWriteItem of that item and one other item returned UnprocessedItems for 11 to 39 calls before, 137 to 232 with 9 attempts, and 0 to 4 with this release.
- PutItem `attribute_not_exists` alternating with DeleteItem `attribute_exists` answered `TransactionConflictException` to 2 to 20 calls before, 23 to 36 with 9 attempts, and 0 with this release.
- UpdateItem `ADD` answered `TransactionConflictException` to no call in these nine runs. Its 99th percentile latency was 0.85 to 1.36 s before and 1.65 to 2.04 s with this release, which includes the Paxos round. With one writer, the median PutItem and `ADD` latency was 4 to 5 ms before and with this release.

Two things change:

- On a contended item one UpdateItem can now spend up to about 9 s asleep in the retries, plus the time of its 41 reads and writes, and one PutItem or DeleteItem up to about 3.8 s, plus the time of its 21. Under 1.1.0 the sleeps stopped at 286 ms and 764 ms. Fewer calls run out of attempts, and the calls that succeed late raise the tail latency. In the test above, the 99th percentile of PutItem rose from 0.74 to 0.77 s before #1541 to 2.13 to 2.19 s with this release.
- A call that still runs out of attempts answers 400 `TransactionConflictException`, after up to about 9 s for UpdateItem or 3.8 s for PutItem and DeleteItem, plus the reads and writes. botocore does not retry that answer.

**Who is affected.** Clients that send many writes to one item on Cassandra, most of all on a table with TTL enabled. A client with a request timeout below about 9 s for UpdateItem, or about 4 s for PutItem and DeleteItem, can time out on a contended call that 1.1.0 answered sooner. No catalog migration or configuration change is required.
