### CreateTable refuses a key attribute name that is empty or longer than 255 characters

**What changed** (#1922). `CreateTable` refuses a key attribute name that is empty or longer than 255 characters with `ValidationException` and Amazon DynamoDB's text (measured 2026-12-15). The message has one clause for each such name, for example `Value '<name>' at 'keySchema.1.member.attributeName' failed to satisfy constraint: Member must have length less than or equal to 255`. The check covers the table's key schema, the attribute definitions and the key schemas of the global and local secondary indexes. 1.1.0 created the table.

**Who is affected.** Clients that create a table with such a name now get `ValidationException`. A table that an earlier release created with such a name keeps working and restores from a backup. `ImportTable` and the global secondary index `Create` of `UpdateTable` still accept such a name. No catalog migration or configuration change is required.
