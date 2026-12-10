### UpdateTimeToLive applies one of two concurrent disables, and answers a repeat on a changing table as on a steady one

**What changed** (#1540). `UpdateTimeToLive` writes a disable only while TTL is on for the attribute it read. Of two concurrent disables, one succeeds. The other gets `TimeToLive is already disabled`. v1.1.0 let both succeed on SQLite, PostgreSQL and MongoDB.

On PostgreSQL and Cassandra, a request that finds the table ENABLING or DISABLING is answered as if the table were in the state it is moving to. An enable naming another attribute gets `TimeToLive is active on a different AttributeName: current AttributeName is <name>`, a repeated enable of the same attribute gets `TimeToLive is already enabled`, and a repeated disable gets `TimeToLive is already disabled`. Before, these got `Time to live is being updated for this table`. An enable on a DISABLING table and a disable on an ENABLING table keep that text.

Two concurrent enables are not changed on SQLite, PostgreSQL and MongoDB: both succeed and the last write is in force, as on DynamoDB. On Cassandra, a second enable that finds TTL already on answers `TimeToLive is already enabled`, or the different-attribute text when it names another attribute. A repeated enable or disable on an `ACTIVE` or `DELETING` table that Cassandra refuses now answers `ValidationException`. v1.1.0 answered `ResourceInUseException` `Table <name> is not in ACTIVE state`.

**Who is affected.** A client on Cassandra that matches `ResourceInUseException` to retry a TTL change must handle `ValidationException`. A client on PostgreSQL or Cassandra that retries on `Time to live is being updated for this table` sees it less often. No catalog migration or configuration change is required.
