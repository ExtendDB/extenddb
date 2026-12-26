### CreateTable reads an SSESpecification without Enabled as DynamoDB does

**What changed** (#1122). `CreateTable` reads an `SSESpecification` whose `Enabled` is absent or null as enabled when it names an `SSEType` or a `KMSMasterKeyId`, as Amazon DynamoDB does (measured 2026-12-24). `{"SSEType": "KMS"}` now creates a table that `DescribeTable` reports as `ENABLED` with `SSEType` `KMS`. `{"SSEType": "AES256"}` is refused with `SSEType AES256 is not supported`, and a `KMSMasterKeyId` with no `SSEType` is refused with `SSEType KMS is required if KMSMasterKeyId is specified`. `{}` still creates a table without encryption. Before this change, ExtendDB stored such a specification and reported no encryption.

**Who is affected.** Clients that send an `SSESpecification` without `Enabled`. A table that an earlier version created this way keeps its stored specification, and `DescribeTable` still reports no `SSEDescription` for it. No catalog migration or configuration change is required.
