### per partition throttling is keyed by the partition key

**What changed** (#1583, fixes #779). With `throttling_enabled = true`, the
read and write buckets of one partition are keyed by the value of the table's
partition key in the `Key` or `Item` of a GetItem, PutItem, UpdateItem or
DeleteItem, with an `N` value normalized. So a hot partition key is throttled
whatever its other attributes are, as on Amazon DynamoDB. 1.1.0 keyed the
buckets by the text of the first attribute of the `Key` or `Item`, the first
by name, or the first on the wire on a build with the MongoDB backend. That
attribute could be the sort key or any attribute of an `Item`. Items that
shared that first value shared a bucket, `{"N": "5"}` and `{"S": "5"}` shared
one, and a first value that was a map, a list, a set, a BOOL or a NULL keyed
the empty string. A request whose `Key` or `Item` does not match the key
schema, a request for a table that does not exist, and a request that names
its table by ARN now take no partition bucket.

**Who is affected.** Deployments with `throttling_enabled = true`. Clients
that write or read one partition key at a high rate can now get a throttle
error (`ProvisionedThroughputExceededException` on a provisioned table,
`ThrottlingException` on an on-demand table) where 1.1.0 keyed the bucket on
the sort key or another attribute, and clients that spread their requests over
many partition keys no longer share a bucket because their first attribute
holds one value. The buckets are never dropped, so the throttle manager now
holds one bucket pair for each partition key value that a request named, about
230 bytes each at 100,000 values and 350 at a million with a 10-character
value (see Process Memory in the [deployment
guide](11-deployment-guide.md#process-memory)). No catalog migration or
configuration change is required.
