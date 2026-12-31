### Control plane requests answer 503 when MongoDB or Cassandra cannot be reached before a write

**What changed** (#1451). UpdateTable answers 503 `ServiceUnavailable` with `Service is temporarily unavailable` for a storage error that clears on retry, as CreateTable does. Before this change it answered 500 `InternalServerError`. The requests below move from 500 to 503 when their catalog read fails because the backend cannot be reached, and nothing has been written:

- On MongoDB: UpdateTable, DescribeTable, DeleteTable and ListTables. The requests that read the table through DescribeTable's read move with it: the TTL and tag requests, CreateBackup and the point-in-time recovery requests. CreateTable, ImportTable and an UpdateTable that changes capacity move when their read of the account's table names fails.
- On Cassandra: DescribeTable, DeleteTable and UpdateTable, for a read that the coordinator refused, that no node took or that timed out. The requests that read the table through DescribeTable's read move with them, as on MongoDB. The v1.2.0 entry "on Cassandra, a request whose read times out answers 503" said that UpdateTable still answered 500 for such a read.

A fault after the request has written still answers 500, because the change can have applied. The AWS SDKs retry both 500 and 503, so a client sees the new code only once its retries end. SQLite and PostgreSQL answer as before.

**Who is affected.** Clients, alarms and dashboards that read the status of control plane answers from a MongoDB or Cassandra deployment that cannot always be reached. No catalog migration or configuration change is required.
