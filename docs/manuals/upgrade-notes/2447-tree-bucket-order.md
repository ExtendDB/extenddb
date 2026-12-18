### refusals order the names of a bucket that becomes a red-black tree as Amazon DynamoDB does

**What changed** (fixes #2447). Some refusals list the members of a request map, or name one member, in the order of a Java `HashMap` of the map. When a name joins a bucket that holds eight names or more, Amazon DynamoDB doubles a table of fewer than 64 buckets. In a table of 64 buckets or more, it makes the bucket a red-black tree and lists the root of the tree first. A map of 25 members or more starts at 64 buckets. A smaller map starts with fewer buckets and can get to 64 by these doublings. So a map of 11 to 24 members can get a tree too. For example, the 11 names `acf`, `agj`, `akn`, `aor`, `asv`, `awz`, `bac`, `beg`, `bik`, `bmo` and `bqs` share one bucket. The ninth and tenth of them double a table of 16 buckets to 32 and then 64, and the eleventh makes the tree. ExtendDB now gives that order in these answers:

- the echo of a statement list that `BatchExecuteStatement` or `ExecuteTransaction` refuses as too long
- the first faulty value of `ExpressionAttributeValues`
- the first faulty member of a PartiQL parameter map
- the two lists of the `CreateTable` text `Some AttributeDefinitions are not used`

ExtendDB checks the keys of both placeholder maps and the empty or null names in that order too, by its own choice. Their refusals can change in the same way. 1.2.0 listed the names of such a bucket in the order of the request. For example, an `UpdateItem` with 30 values, twelve of them empty and in one bucket of 64, now names `:arf`, as Amazon DynamoDB does. 1.2.0 named `:acw`, the first of the twelve in the request.

**Who is affected.** A client or a test that reads one of these texts for such a map. The order changes only when a name joins a bucket that holds eight names or more while the table has 64 buckets or more. A map or list of 10 names or fewer never gets there. No catalog migration or configuration change is required.
