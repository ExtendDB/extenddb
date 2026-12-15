### on Cassandra, a Scan, a Query or a PartiQL SELECT whose read times out at one row answers 503

**What changed** (#1624). On Cassandra, a Scan, a Query or a PartiQL SELECT reads again with half the rows, down to one, when a read times out (#1607). A request whose read still times out at one row now answers 503 `ServiceUnavailable` with `Service is temporarily unavailable`. 1.1.0 answered 500 `InternalServerError` to a read that timed out. A read that Cassandra refuses at one row for another reason, such as a read past too many deleted rows, still answers 500. A GetItem or BatchGetItem read that times out still answers 500.

**Who is affected.** Clients, alarms and dashboards that read the status of answers from a Cassandra deployment whose reads time out. The AWS SDKs retry both 500 and 503, so a client sees the new code only once its retries end. No catalog migration or configuration change is required. The other backends are not affected.
