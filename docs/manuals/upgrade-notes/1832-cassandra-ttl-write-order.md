### Cassandra: a TTL table keeps the later of a single-item write and a transaction

**What changed** (#1832). On a Cassandra table with TTL enabled, PutItem and
UpdateItem (BatchWriteItem puts and PartiQL INSERT and UPDATE statements
included) stamp the item they write with the Paxos ballot of the request's
own claim, and no longer with the ExtendDB host's clock. A DeleteItem stamps
its tombstones at its own claim's ballot or the item's write time, whichever
is later. Before, a
TransactWriteItems or ExecuteTransaction write sent right after one of these
writes, or one of these writes sent right after a transaction, could answer
200 and be lost when the host's clock and the Cassandra coordinator's
differed. Each of these writes now makes one more `LOCAL_QUORUM` read, of the
claim's write time, before its batch.

During a rolling upgrade, a host still on the earlier version stamps a
PutItem or UpdateItem with its own clock, and an upgraded host stamps one
with its claim's ballot. When the earlier host's clock runs ahead of the
Cassandra coordinator's, a PutItem or UpdateItem that an upgraded host serves
right after the earlier host's write lands below it. When the earlier host's
clock runs behind, a PutItem or UpdateItem that the earlier host serves right
after an upgraded host's PutItem, UpdateItem or DeleteItem lands below it. In
both cases the later write answers 200 and a read returns the earlier item,
or no item after a DeleteItem. After a DeleteItem the lost write's GSI row and
TTL queue entry stay, so a Query of a GSI returns an item that GetItem does
not find (#1965). Upgrade the hosts of a deployment together, or keep their
clocks in step with the coordinators' while both versions serve.

**Who is affected.** Deployments that write to TTL-enabled Cassandra tables
with PutItem, UpdateItem or DeleteItem and with TransactWriteItems or
ExecuteTransaction. No catalog migration or configuration change is required.
