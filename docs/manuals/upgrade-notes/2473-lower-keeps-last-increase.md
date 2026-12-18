### UpdateTable that lowers a raised table keeps its LastIncreaseDateTime

**What changed** (fixes #2473). After an `UpdateTable` raises the units of a `PROVISIONED` table, an `UpdateTable` that lowers a unit and raises none now keeps `ProvisionedThroughput.LastIncreaseDateTime`. Its answer and each later `DescribeTable` report the instant that `DescribeTable` reported before the request. Amazon DynamoDB keeps the instant the same way (measured 2026-12-18). Earlier releases left the member out of these answers until the next raise, on every backend.

**Who is affected.** A client that reads `LastIncreaseDateTime` after it lowers the units of a table that it raised before. No catalog migration and no configuration change is required.
