### The PostgreSQL unreadable vector warning writes the attribute name escaped

**What changed** (#1854). On PostgreSQL, a write logs a warning when the value stored under a vector index's attribute cannot be read as a vector, and the item is left unindexed. The warning held the attribute name as it was. It now holds it in its Debug form, so the text log format writes the name in quotes, with control characters such as line feed and escape escaped. In the JSON log format, `attribute` now holds that Debug form, so the string carries quotes and backslash escapes inside it.

**Who is affected.** Operators who read this warning with a script see `attribute` quoted. No catalog migration or configuration change is required.
