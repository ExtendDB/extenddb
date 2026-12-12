### UpdateTable and DescribeTable answer `UPDATING` while a change applies, and UpdateTable refuses a second capacity change in that time

**What changed** (#1093, closes #1043). Two answers change, as DynamoDB gives them (measured 2026-11-13, 2026-11-14 and 2026-11-17):

- An UpdateTable that changes `ProvisionedThroughput`, `BillingMode`, `TableClass` or `StreamSpecification` answers `TableStatus` `UPDATING`. DescribeTable then reports `UPDATING` for `control_plane_delay_seconds` (the default is 0.25), and `ACTIVE` after it. v1.1.0 answered `ACTIVE` at once. A member equal to the table's stored value changes nothing, and the request answers `ACTIVE` as in v1.1.0. A `DeletionProtectionEnabled`, `OnDemandThroughput` or `WarmThroughput` change alone answers `ACTIVE`.
- In that time, an UpdateTable that changes `ProvisionedThroughput` or `BillingMode` answers 400 `ResourceInUseException`, `Attempt to change a resource which is still in use: Table IOPS are currently being updated. Table: <name>`. v1.1.0 applied it. Of several such changes sent at one moment, one applies and the others get this 400.

In that time the table serves item operations, Query, Scan, TTL, tags and backups as an `ACTIVE` table does. With a `control_plane_delay_seconds` of 0, the table stays `ACTIVE` and UpdateTable refuses no change.

**Who is affected.** A client or script that sends a second capacity change right after the first one must wait until DescribeTable reports `ACTIVE`, as on DynamoDB. A deployment that sets `control_plane_delay_seconds` to 0 keeps the v1.1.0 answers. A tool that expects `ACTIVE` in the UpdateTable answer finds `UPDATING`. No catalog migration is required. Storage keeps the table `ACTIVE` and writes the end of the time to `status_transition_at`, so a rollback to v1.1.0 reads the same rows as `ACTIVE`.
