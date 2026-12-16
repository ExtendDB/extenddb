### A development build on a SQLite file writes its admin at the first start only

**What changed** (#2073). A development build serving a SQLite database file
wrote the admin that `EXTENDDB_ADMIN_USER` named, `admin` when it was unset or
empty, at every start that did not find an admin of that name. A start with
the variable changed or unset wrote a second admin beside the first, and the
first kept its password. The server now writes the admin only into a database
that holds no admin, as `extenddb init` does. A start that finds an admin
writes none and refuses neither variable. It logs a warning when
`EXTENDDB_ADMIN_USER` names an admin the database does not hold (the warning
names the admins it holds), when `EXTENDDB_ADMIN_PASSWORD` is set and not empty (no password
is changed), and when a value fails the management API's checks (the warning
gives the rule, not the value). Before this change, such a value, for example
the name `ops.admin` or a password over 72 bytes, stopped a start on a database
that held an admin of another name; that start now goes on.

**Who is affected.** Users of the `extenddb-dev` image or another development
build on a database file who change `EXTENDDB_ADMIN_USER` between starts and
expect a new admin: add it with `extenddb manage create-admin`. Admins that
earlier starts wrote stay in the database and still sign in; remove the ones
you do not use with `extenddb manage delete-admin`. In-memory databases are
not affected. No catalog migration or configuration change is required.
