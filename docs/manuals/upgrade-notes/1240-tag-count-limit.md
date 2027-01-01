### TagResource and CreateTable refuse more than 50 tags

**What changed** (#1240). `TagResource` and `CreateTable` refuse a request that would leave a table or stream with more than 50 tag keys, with `ValidationException` `Number of Tags exceed the current limit for the provided ResourceArn`, as Amazon DynamoDB does (measured 2026-12-24). A key the resource holds changes its value and counts once. Before this change, ExtendDB accepted any number of tags.

**Who is affected.** Clients and tests that tag a resource with more than 50 keys. A resource that holds more than 50 tags from an earlier version keeps them, and `ListTagsOfResource` and tag based authorization still read all of them. Every later `TagResource` on it is refused, a value change of a held key included, until `UntagResource` brings it to 50 or fewer. No catalog migration or configuration change is required.

**Several servers on one database.** One server process counts and writes the tags of a table under a lock on that table. Servers that share one PostgreSQL, MongoDB or Cassandra database do not share that lock, so concurrent `TagResource` calls sent to different servers can leave more than 50 tags. The table then recovers as described above.
