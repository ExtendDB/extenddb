### ListBackups reads and checks its time bounds as DynamoDB does

**What changed** (#1986, #1997, #1998 and #1559). `ListBackups` reads `TimeRangeLowerBound` and `TimeRangeUpperBound` as whole milliseconds, with a half rounded up, as Amazon DynamoDB does (measured 2026-12-15). It compares the two bounds first. Then it checks the lower bound and then the upper bound against 1970-01-01T00:00:00Z and 5138-11-16T09:46:39.999Z. Each refusal is a `ValidationException` with DynamoDB's text:

- A lower bound above the upper bound gets `One or more parameter values were invalid: Time range lower bound must be less than or equal to upper bound`. 1.1.0 gave the same text without `One or more parameter values were invalid: `, and it checked each bound against the epoch first.
- A bound before the epoch gets `Invalid Request: The supplied <member> must not be before 1970-01-01T00:00:00Z`. 1.1.0 answered `Invalid Request: <member> must be a timestamp at or after 1970-01-01T00:00:00Z`.
- A bound after 5138-11-16T09:46:39.999Z gets `Invalid Request: The supplied <member> must not be after 5138-11-16T09:46:39.999Z`. 1.1.0 served such a bound.

A bound of -0.0005 s or more and below 0 now reads as the epoch, where 1.1.0 refused it. A bound with a fraction of a millisecond filters the listing at its rounded millisecond. That follows from the measured rounding, and it was not measured with a backup.

**Who is affected.** Clients that send a bound after 5138-11-16T09:46:39.999Z or a bound with a fraction of a millisecond, and clients that match the texts that 1.1.0 gave. No catalog migration or configuration change is required.
