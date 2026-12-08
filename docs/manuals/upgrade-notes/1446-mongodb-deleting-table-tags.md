### on MongoDB, a DELETING table keeps its tags for `aws:ResourceTag` until its catalog document goes

**What changed** (#604). On MongoDB, DeleteTable removes a table's tags and its catalog document in one transaction, as its last step. 1.1.0 removed the tags before the stream cleanup and the catalog delete, so for that part of the `DELETING` window, and after a DeleteTable that stopped there, a request whose policy reads `aws:ResourceTag` (DescribeTable, a second DeleteTable) found none of the table's tags when the server read them from storage. 1.2.0 finds them until the document goes. ListTagsOfResource is not affected: it answers `ResourceNotFoundException` for a table that is not `ACTIVE`, as in 1.1.0.

**Who is affected.** MongoDB deployments whose policies allow or deny on `aws:ResourceTag` for tables being deleted. No catalog migration or configuration change is required. PostgreSQL and SQLite already removed the tags and the catalog row together.
