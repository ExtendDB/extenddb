### The login refusal warning no longer names the principal

**What changed** (#918). When the login rate limiter refuses a principal from one address, it logs a warning. The warning used to hold the name the caller sent. It now holds the source address and the counts only. A client that sends a password in the name field no longer puts it in the log.

**Who is affected.** Operators who read this warning with a script and match on `principal "<name>"`. The line now reads `Login refused: a principal from <address> has <n> failed attempts and <m> in flight in window`. The limits and the answers to callers do not change. No catalog migration or configuration change is required.
