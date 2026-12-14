### a capacity figure below 1 is refused with the member and the value

**What changed.** On a `PROVISIONED` table, a `ReadCapacityUnits` or
`WriteCapacityUnits` below 1 is refused with Amazon DynamoDB's text, which
names each member below 1 and its value, as in `1 validation error detected:
Value '0' at 'provisionedThroughput.readCapacityUnits' failed to satisfy
constraint: Member must have value greater than or equal to 1`. This covers
`CreateTable` with a table `ProvisionedThroughput`, the table throughput of
`UpdateTable`, and the `ProvisionedThroughputOverride` of
`RestoreTableFromBackup`, which names
`provisionedThroughputOverride.<member>`. `CreateTable` names the members of
the table and of its global secondary indexes in one message, the indexes in
position order first, as
`globalSecondaryIndexes.<n>.member.provisionedThroughput.<member>`, and names
at most 10. 1.1.0 answered `One or more parameter values were invalid:
ReadCapacityUnits and WriteCapacityUnits must both be greater than or equal to
1 for table` (`for index: <name>` for an index), and `UpdateTable` answered
`...must each be at least 1` (#1147). A `GlobalSecondaryIndexOverride` below 1
on a restore whose table is `PROVISIONED` now gets the `CreateTable` text for
the restored definition, where 1.1.0 answered `for index: <name>`.
`UpdateTable`'s index `Create` keeps the 1.1.0 text.

**Who is affected.** Clients that read the text of this `ValidationException`.
The error type and the HTTP status do not change. No catalog migration is
required.
