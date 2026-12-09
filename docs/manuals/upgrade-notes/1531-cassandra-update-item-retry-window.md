### on Cassandra, a contended UpdateItem retries over a window that grows to 256 ms

**What changed** (#878). On Cassandra, an UpdateItem that loses its version check to another writer on the same item, or finds the item held by another owner, sleeps a random time and tries again, up to 20 times. In 1.1.0 the sleeps were below a window that grew from 2 ms to 16 ms, 286 ms in all if every window were used. They are now below the window that PutItem and DeleteItem use, 4 ms doubling to 256 ms, 3,836 ms in all. PartiQL `UPDATE` and a TTL table take the same retries. The number of attempts, 21, does not change, and PutItem and DeleteItem, which make 9 attempts, behave as before. Two things change:

- On a contended item one UpdateItem can now spend up to about 3.8 s asleep in the retries, plus the time of its 21 reads and writes. Under 1.1.0 the sleeps stopped at 286 ms. Fewer calls run out of attempts: in a test of 50 threads sending `ADD` to one item on a busy node, 144 of 100,000 calls used every attempt on 1.1.0 and none did here.
- A call that still runs out of attempts answers 400 `TransactionConflictException`, and in one reviewer's runs it did so after 2.87 to 4.52 s. botocore does not retry that answer.

**Who is affected.** Clients that send many UpdateItem calls to one item on Cassandra. A client with a request timeout near 2 s can time out on a contended call that 1.1.0 answered sooner. No catalog migration or configuration change is required.
