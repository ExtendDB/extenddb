### Table descriptions list `AttributeDefinitions` by attribute name

**What changed** (#2009). A table description lists its `AttributeDefinitions` in the order of their `AttributeName`. Amazon DynamoDB lists them in this order in the answers of `CreateTable` and `UpdateTable` and in `DescribeTable` (measured 2026-12-15). The sort compares the UTF-16 code units of the names, so `B` comes before `b`, and U+1F600 comes before U+FF21. The sort applies on every backend, and also to tables that an earlier release created. The answer of `RestoreTableFromBackup` uses the same order. That answer was not measured. Earlier releases listed the definitions in the order the requests gave them.

**Who is affected.** A client that reads `AttributeDefinitions` by position, for example one that takes the first definition to be the partition key. A client that finds a definition by its `AttributeName` sees no change. No catalog migration or configuration change is required.
