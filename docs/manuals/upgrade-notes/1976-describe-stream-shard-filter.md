### DescribeStream reads `ShardFilter`

**What changed** (#1976, measured 2026-12-12). DescribeStream reads the
`ShardFilter` member. A `CHILD_SHARDS` filter lists only the shards whose
`ParentShardId` is the filter's `ShardId`, so it lists none for a shard
without children, and it names a shard the stream does not have with
`ResourceNotFoundException` `Requested resource not found: Shard does not
exist`. A filter beside `ExclusiveStartShardId` is refused with
`ValidationException` `ShardFilter and ExclusiveStartShardId both should not
be specified in the request.` A `ShardId` under 28 or over 65 characters,
and a `Type` other than `CHILD_SHARDS`, are refused with the other member
constraints in one `validation errors detected` message. A `Limit` above 100
is not refused when a filter is sent. A `ShardFilter` that is a JSON array is
refused with `SerializationException`. A filter without a `Type` is answered
with HTTP 500 `InternalFailure` and no message, and one without a `ShardId`
with HTTP 500 `InternalServerError`, as DynamoDB answers them. 1.1.0 ignored
the member and answered with the page it gives when no filter is sent. An
empty `StreamArn` is now refused with `Invalid StreamArn` before the member
constraints, with or without a filter, where 1.1.0 answered a short
`ExclusiveStartShardId` or a `Limit` below 1 first.

**Who is affected.** Clients that send `ShardFilter`: they now get the
children of the named shard, or a refusal, where 1.1.0 gave every shard.
Clients that read the refusal of an empty `StreamArn`. No
catalog migration or configuration change is required.
