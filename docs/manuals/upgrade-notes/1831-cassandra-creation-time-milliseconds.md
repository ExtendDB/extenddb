### on Cassandra, creation times are read to the millisecond, so a user or role recreated in the same second gets a new `aws:userid` (catalog migration 14)

**What changed** (fixes #1831). The Cassandra store read the creation times of users, roles, groups, policies, access keys and accounts in whole seconds. It read the issue time of a role session in whole seconds too. It now reads these times to the millisecond, as Cassandra stores them. The SQLite and MongoDB stores read them to the millisecond, and the PostgreSQL store reads them to the microsecond. ExtendDB derives the `aws:userid` of a user or role from its creation time. So a user or role deleted and created again in the same second now gets a new `aws:userid`. IAM also gives a new unique id to a principal created with the name of a deleted one. The `created_at` fields of the management API lists carry the milliseconds, except for the users and roles that migration 14 sets to whole seconds. So do the creation times that `extenddb encryption-key status` prints and the `aws:TokenIssueTime` of a role session.

**Migration 14, `principal_creation_seconds`, Cassandra.** An earlier release stored the creation time of a user or role to the millisecond and derived its `aws:userid` from the whole second. Migration 14 sets the stored creation time of each user and role, in every account, to that whole second. Each user and role then keeps its `aws:userid`, and the management API lists its creation time as the earlier release listed it. The migration writes only the users and roles whose creation time has a nonzero millisecond. Its ledger notes, which `migrate` and `verify` print, give the number of users and the number of roles that the last run changed. A table in which that run changed nothing gets no note. A user or role created after the migration keeps its milliseconds. A run that stops part way leaves each user and role either as it was or at its whole second. The next `extenddb migrate --yes` runs the migration again and writes only the rest.

The migration is breaking and not convergent: a server of 0.1.15, 1.0.0 or 1.1.0 refuses the migrated catalog, and `migrate --yes --reconverge` skips migration 14. Upgrade a Cassandra deployment in this order:

1. Stop every ExtendDB server that uses the deployment, including the servers of earlier releases.
2. Take a snapshot of the catalog keyspace and of every account keyspace on every node.
3. Run `extenddb migrate --yes` with the new binary.
4. Start the new servers.

If a server of an earlier release creates a user or role after migration 14, that server stores the creation time to the millisecond. This release then gives the principal another `aws:userid` than that server gave it. Going back to an earlier release means restoring the snapshots taken before the upgrade (see [Rollback Procedure](#rollback-procedure)).

On SQLite, PostgreSQL and MongoDB, `extenddb migrate --yes` records migration 14 as not applicable and changes no data.

**Who is affected.** On Cassandra, a client that reads `created_at` from the management API and expects whole seconds. Also on Cassandra, a policy that names the `aws:userid` of a user or role that a server of an earlier release created after migration 14 ran. Derive that id again from the `created_at` that a server of this release lists. A catalog migration is required on every backend: run `extenddb migrate --yes` once for migration 14. No configuration change is required.
