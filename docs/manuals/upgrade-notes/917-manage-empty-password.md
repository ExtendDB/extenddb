### `extenddb manage` takes an empty `EXTENDDB_PASSWORD` as unset

**What changed** (#917). `extenddb manage` takes an empty `EXTENDDB_PASSWORD` as unset. With no `--password`, it stops with `No password provided. Use --password VALUE or set EXTENDDB_PASSWORD.` and sends no request. Before this change it sent the empty password. When that is not the admin's password, the server counts a failed login, and after 5 failed logins for one principal from one address in 15 minutes it refuses that principal from that address until the oldest failure leaves the window. `--password ''` is still sent as given.

**Who is affected.** Scripts that run `extenddb manage` with `EXTENDDB_PASSWORD` set to an empty value.

- For an admin whose password is empty, pass `--password ''`, and give the admin a password.
- For an admin with a real password, a script whose variable is empty by mistake got HTTP 401 and a counted failed login. It now exits 1 with `No password provided`, sends no request and counts nothing.
- The server also refuses every principal from one address after 20 failed logins from that address (`MAX_FAILURES_PER_IP`). A script that ran for several principals with an empty variable could lock out the address. It no longer sends those requests.

No catalog migration or configuration change is required.
