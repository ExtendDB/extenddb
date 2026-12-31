### CreateTable refuses an index key on one attribute and words a second HASH key as DynamoDB does

**What changed** (#1073). `CreateTable` and `ImportTable` refuse a global or local secondary index whose key schema names one attribute as its HASH key and as its RANGE key, in either order. The answer is `ValidationException` `Both the Hash Key and the Range Key element in the KeySchema have the same name`, as Amazon DynamoDB answers (measured 2026-12-24). Before this change, ExtendDB created the table. A table key schema of two HASH elements now gets `Invalid KeySchema: The second KeySchemaElement is not a RANGE key type`, where ExtendDB answered `Second KeySchemaElement is not a RANGE type`. A restore of a recorded table skips the index rule, so a backup of such a table still restores.

**Who is affected.** Clients that create or import a table with such an index, and tests that match the earlier table key text exactly. No catalog migration or configuration change is required.
