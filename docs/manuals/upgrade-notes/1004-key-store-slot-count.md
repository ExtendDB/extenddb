### The key store refuses a slot count that does not fit

**What changed.** Issue #1004. `serve` sizes its key store from `[auth.cache] max_entries`. A value of about 2^57 or more made the byte count of the store wrap (release build) or panic (debug build), and the allocation of its free list that follows aborted the process. A count under that bound that the machine cannot hold also aborted the process in the allocator. `serve` now refuses to start in both cases, and the message names `[auth.cache] max_entries`. No setting of `require_locked_memory` lets such a store start. `extenddb encryption-key reset` that stops after deleting access keys or sessions now lists the access key and session IDs whose delete had returned, in its refusal.

**Who is affected.** Only a configuration whose `max_entries` is about 2^57 or more, or large enough that the machine cannot hold the store. No catalog migration and no other configuration change is required.
