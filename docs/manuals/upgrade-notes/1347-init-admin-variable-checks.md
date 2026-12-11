### `init` and the SQLite development server check `EXTENDDB_ADMIN_USER` and `EXTENDDB_ADMIN_PASSWORD` as the management API does

**What changed** (#1347). `extenddb init` refuses an `EXTENDDB_ADMIN_USER`
that is not 1 to 64 letters, digits, `-` or `_`, and an
`EXTENDDB_ADMIN_PASSWORD` longer than 72 bytes, the bcrypt limit. These are
the checks the management API applies when it creates an admin. It also
refuses a value of either variable that is not valid UTF-8, where it was read
as unset before. The refusal names the variable and the rule, not the value.
`init` makes it after its check for an existing config file and before it
writes anything. An unset or empty variable is still no value, so the admin is
generated.

The SQLite server applies the same checks where it writes its admin row at
start, for an in-memory database and in a development build, and refuses to
start on a bad value. A start that finds its admin already in the database
writes no admin and checks neither variable, so it starts
as before whatever they hold.

Before this change both took any name, and for a password longer than 72
bytes stored a hash of the first 72 bytes only.

**Who is affected.** Scripts that run `init`, or start an in-memory SQLite
server or a development build on a database that has no admin yet, with a name
outside that set or a password over 72 bytes: shorten the password or change
the name. An admin that was created earlier with such a name or password still
exists and still signs in, and a development build that finds it still starts.
No catalog migration or configuration change is required.
