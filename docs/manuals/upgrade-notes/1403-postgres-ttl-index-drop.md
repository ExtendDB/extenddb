### on PostgreSQL, a TTL disable bounds its index drop's lock wait

**What changed** (#606). `UpdateTimeToLive` with `Enabled: false` drops the table's TTL index. The drop needs `ACCESS EXCLUSIVE`, and in 1.1.0 it waited with no timeout: behind a long reader, such as a table snapshot or an in-catalog backup, every later request on the table queued behind it until the reader finished. The drop now waits at most 1 s per attempt and retries for up to 5 s, so a reader stalls the table's other requests for at most 1 s at a time. The disable's answer changes in two ways:

- The call can take up to about 5 s longer while a reader holds the table. An `UpdateTimeToLive` that enables TTL on the same table during that wait waits for it.
- When the 5 s run out, the disable still answers 200 and logs `TTL index drop failed`. The index stays until the TTL worker's next pass (every 60 s) drops it, or an enable on another attribute replaces it. Until then, writes still evaluate the index's cast of the old attribute.

**Who is affected.** PostgreSQL deployments that disable TTL on tables with long readers. No catalog migration or configuration change is required. The other backends are not affected.
