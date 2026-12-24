### The key `$serde_json::private::RawValue` is an ordinary member of a request

**What changed** (#2076, measured 2026-12-13). A request body or any object in
it that has the key `$serde_json::private::RawValue`, in any spelling with JSON
escapes, reads that key as an ordinary member, as DynamoDB does. Earlier
releases read an object whose first key it was as the JSON text of the key's
string, so `{"$serde_json::private::RawValue": "{\"Limit\": 0}"}` was read as
`{"Limit": 0}`. An object whose value for the key was not a string, or was a
string that is not one JSON text, such as `{"$serde_json::private::RawValue":
"x"}`, was refused with `SerializationException`, before and after
authentication. The body of a request is now read with every key as a member:
an unknown member beside the known ones is ignored, a `Limit` given as an
object is refused as an object, and an unsigned request gets
`MissingAuthenticationTokenException`. Items, map attributes, expression
attribute values, start keys and PartiQL pages that hold the key are stored
and returned with it on every backend, where earlier releases refused them.

CreateTable's `SSESpecification` and RestoreTableFromBackup's
`SSESpecificationOverride` keep only the members DynamoDB reads, `Enabled`,
`SSEType` and `KMSMasterKeyId`, as the service does. So
`{"$serde_json::private::RawValue": "{\"Enabled\":true}"}` makes a table with no
`SSEDescription`, where earlier releases read it as `{"Enabled": true}` and
reported the table encrypted. An object or an array as the value of one of those
three members, such as `{"Enabled": {"a": 1}}` or `{"Enabled": [1]}`, is refused
with `SerializationException`, as DynamoDB refuses it, where earlier releases
accepted it, except when it held the key with a value that is not one JSON text.
UpdateTable refuses such an `SSESpecification` the same way and changes
nothing, where earlier releases answered `ValidationException` for one alone
and applied a `DeletionProtectionEnabled` beside it, with the same exception
(measured 2026-12-15).
The refusal comes before the request's other checks: beside a `BillingMode` or
`TableThroughputMode` outside its set, a `StreamSpecification` without
`StreamEnabled` or a `BillingModeOverride` outside its set, earlier releases
answered `ValidationException` for that member when the value did not hold the
key (measured 2026-12-15).
A table's stored `SSESpecification` and a backup's copy of it are read back with
every key a member.

**Who is affected.** Clients that send this key in a request body, an item, a
map attribute or an `SSESpecification`, and clients that send an object or an
array as the value of an `SSESpecification` member. No catalog migration or
configuration change is required.

**Downgrade.** An earlier release cannot read every item this release writes
with the key. On SQLite, PostgreSQL, MongoDB and Cassandra, GetItem of an item
with a map member named with the key, and a Scan of its table, answer
`InternalServerError`; an item with a top-level attribute named with the key
does the same on SQLite and MongoDB, and reads back on PostgreSQL and Cassandra
(measured 2026-12-13, twice on each backend). Delete or rewrite such items
before going back to an earlier release. A table or backup whose
`SSESpecification` held the key is stored without it, and on all four backends
an earlier release describes, backs up, restores and deletes such tables and
backups with the same encryption state (measured 2026-12-13, twice).
