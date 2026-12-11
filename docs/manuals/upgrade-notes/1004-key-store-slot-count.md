### The key store refuses a slot count that does not fit

**What changed.** Issue #1004. `serve` sizes its key store from `[auth.cache] max_entries`. A value so large that its key store bytes do not fit in the address space was multiplied without a check, so the size wrapped. `serve` now refuses to start and names `[auth.cache] max_entries`. `extenddb encryption-key reset` that stops after deleting access keys or sessions now lists the IDs whose delete had returned, in its refusal.

**Who is affected.** Only a configuration whose `max_entries` is at or above 2^57. No catalog migration and no other configuration change is required.
