### on MongoDB, a restore's index backfill writes no row once the index is ACTIVE

**What changed** (#1815). On MongoDB, two servers on one catalog can both run the index backfill of a restore. A server whose batch was delayed past the moment the other server turned the restored table `ACTIVE` used to insert the index rows it had computed, so an item whose index key a client had changed in between kept a row under its old key, and a Query on the index returned it there. A restore batch now writes its rows in one transaction that writes nothing once the index is `ACTIVE`, and the catalog document of each restored index gains a `restore_batches` counter.

**Who is affected.** Deployments that run more than one server on one MongoDB catalog. A server of an earlier release on that catalog still writes its batches without this check, so the old hazard remains until every server on the catalog runs this release. No catalog migration or configuration change is required.
