### MongoDB: the write concern refusal no longer quotes a `w` tag

**What changed** (#1795). Every command that connects to MongoDB refuses a connection string whose write concern is weaker than `majority`. The refusal named the value it found, and for a tag it printed the tag: `w=dc` gave `(found w=dc)`. It now prints a tag as `w=***`, so `w=dc` gives `(found w=***)`. A node count and `journal=false` are named as before (`(found w=1)`, `(found journal=false)`). The driver reads a `w` tag to the next `&`, so for a password that holds an unencoded `@` and an unencoded `?`, such as `mongodb://u:<a>@<b>/?w=<c>@host/`, the tag is the rest of the password, and the refusal printed `found w=<c>@host/`.

**Who is affected.** MongoDB operators whose connection string sets `w` to a tag, and scripts that match the tag in this message. The refusal and the setting it refuses are unchanged; only the tag is no longer printed. No catalog migration or configuration change is required.
