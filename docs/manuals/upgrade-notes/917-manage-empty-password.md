### `extenddb manage` takes an empty `EXTENDDB_PASSWORD` as unset

**What changed** (#917). `extenddb manage` takes an empty `EXTENDDB_PASSWORD` as unset. With no `--password`, it stops with `No password provided. Use --password VALUE or set EXTENDDB_PASSWORD.` and sends no request. Before this change it sent the empty password. When that is not the admin's password, the server counts a failed login, and after 5 failed logins for one principal from one address in 15 minutes it refuses that principal from that address until the oldest failure leaves the window. `--password ''` is still sent as given.

**Who is affected.** Scripts that run `extenddb manage` with `EXTENDDB_PASSWORD` set to an empty value, for an admin whose password is empty. Pass `--password ''` for that admin, and give it a password. No catalog migration or configuration change is required.
