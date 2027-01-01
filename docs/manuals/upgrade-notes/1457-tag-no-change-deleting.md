### TagResource and UntagResource that change no tag are served on a DELETING table

**What changed** (#1457). On a table that is `DELETING`, `UntagResource` of keys the table does not carry and `TagResource` of pairs the table already holds now answer 200 and write nothing, as Amazon DynamoDB does (measured 2026-12-24). A call that adds, changes or removes a tag still answers `ResourceInUseException`. An empty `Tags` or `TagKeys` list gets `ValidationException` (see the note for #1237). Before this change, ExtendDB refused every tag write on a `DELETING` table.

**Who is affected.** Clients and tests that expect `ResourceInUseException` for these calls. No catalog migration or configuration change is required.
