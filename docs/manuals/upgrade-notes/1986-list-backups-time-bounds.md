### ListBackups reads and checks its time bounds as DynamoDB does

**What changed** (#1986, #1997, #1998, #1559 and #1984). `ListBackups` reads `TimeRangeLowerBound` and `TimeRangeUpperBound` as whole milliseconds, with a half rounded up, as Amazon DynamoDB does (measured 2026-12-15). It compares the two bounds first. Then it checks the lower bound and then the upper bound against 1970-01-01T00:00:00Z and 5138-11-16T09:46:39.999Z. Each refusal is a `ValidationException` with DynamoDB's text:

- A lower bound above the upper bound gets `One or more parameter values were invalid: Time range lower bound must be less than or equal to upper bound`. Earlier releases gave the same text without `One or more parameter values were invalid: `, and they checked each bound against the epoch first.
- A bound before the epoch gets `Invalid Request: The supplied <member> must not be before 1970-01-01T00:00:00Z`. Earlier releases answered `Invalid Request: <member> must be a timestamp at or after 1970-01-01T00:00:00Z`.
- A bound after 5138-11-16T09:46:39.999Z gets `Invalid Request: The supplied <member> must not be after 5138-11-16T09:46:39.999Z`. Earlier releases served such a bound.

A bound of -0.0005 s or more and below 0 now reads as the epoch, where earlier releases refused it. A bound with a fraction of a millisecond filters the listing at its rounded millisecond, and both bounds are inclusive. A backup created at the upper bound is listed, and so is a backup created at two equal bounds. Earlier releases left out both. DynamoDB gave these answers with a backup on 2026-12-15.

A JSON number in a request is now read as the nearest double to all of its digits. Earlier releases could read a number of 17 or more digits one unit in the last place off.

**Who is affected.** Clients that send a bound after 5138-11-16T09:46:39.999Z, a bound with a fraction of a millisecond, or an upper bound at a backup's creation time. Clients that match the texts that earlier releases gave. No catalog migration or configuration change is required.
