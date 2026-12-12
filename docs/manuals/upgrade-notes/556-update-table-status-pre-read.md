### UpdateTable on PostgreSQL reads the table's status before it takes the row lock

**What changed** (#569, closes #556). On PostgreSQL, `UpdateTable` reads the table's status before it locks the table's catalog row, and refuses a table that is not `ACTIVE` without waiting for the lock. Its transaction runs at `READ COMMITTED`, whatever the server's default isolation is. Two answers change:

- On a server whose `default_transaction_isolation` is `repeatable read` or `serializable`, an `UpdateTable` that waits for the row lock while another transaction updates the row applies once that transaction commits. v1.1.0 answered 500 `Internal server error`.
- An `UpdateTable` that arrives while an uncommitted `CREATING` to `ACTIVE` activation holds the row lock answers 400 `ResourceInUseException` `Table <name> is not in ACTIVE state`. v1.1.0 waited for the activation and applied the request. The window lasts as long as the activating transaction, and it opens only with a nonzero `control_plane_delay_seconds` or for a restore target.

**Who is affected.** Deployments on PostgreSQL. A client that gets the second answer retries once `DescribeTable` reports `ACTIVE`, as for any table that is not `ACTIVE`. No catalog migration or configuration change is required.
