### GetShardIterator AT_SEQUENCE_NUMBER past a closed shard's end positions at its last record

**What changed** (#1582, fixes #521). On a closed shard, a `GetShardIterator`
of type `AT_SEQUENCE_NUMBER` with a number above the shard's
`EndingSequenceNumber` positions at the shard's last record, and `GetRecords`
returns that record, as Amazon DynamoDB Streams does for the ending number
plus 1 up to plus 10^18. 1.1.0 positioned such a number after the last record,
so `GetRecords` returned no records. An empty closed shard still returns no
records, and open shards keep the 1.1.0 positioning.

`StreamEngine::validate_shard` now returns
`Result<Option<String>, StorageError>`: the shard's `EndingSequenceNumber`, or
`None` while the shard is open. In 1.1.0 it returned
`Result<(), StorageError>`. Every backend in this repository is updated.

**Who is affected.** Clients that send `AT_SEQUENCE_NUMBER` with a number
above a closed shard's `EndingSequenceNumber` and expect no records. They now
get the last record. Maintainers of a storage backend outside this repository
update their `validate_shard` to return the shard's ending number. No catalog
migration or configuration change is required.
