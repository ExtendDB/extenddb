### UpdateTimeToLive answers a CREATING table as a missing one

**What changed** (#1455). `UpdateTimeToLive` on a table that is `CREATING`, a restore target too, answers `ResourceNotFoundException` with the text it sends for a missing table, for an enable and for a disable, as Amazon DynamoDB does (measured 2026-12-24). Before this change, an enable got `ResourceInUseException` `Table <name> is not in ACTIVE state`, and a disable got `ValidationException` `TimeToLive is already disabled`. On a table in an `UPDATING` window, `UpdateTimeToLive` is served, as before.

**Who is affected.** Clients and tests that match the earlier answer for a `CREATING` table. No catalog migration or configuration change is required.
