### The PostgreSQL connection string is shown with its password hidden in every form

**What changed** (#1691). `extenddb serve` prints the PostgreSQL connection string in its `storage:` line, its startup log line and its refusals, and `migrate` prints it in its `Catalog:` line and its errors, with the password hidden. Before, only a user information password was hidden, from the last `:` before the first `@`: a password holding `@` or `:` was printed in part (`postgresql://u:pa:***@h/d` for the password `pa:SECRET`), the value of a `password` query parameter was printed (`postgres:///d?host=/tmp&password=X` as written), and a string that is not a URL was printed as written.

The string is now shown as the PostgreSQL driver reads it: without its tabs, line feeds and carriage returns, and without the C0 controls and spaces at either end. A string of the form `scheme://...`, of any scheme, is read as a URL:

- The user information ends at the last `@` before the first `/`, `?` or `#` after `//` (or `\` for a special scheme such as `http`), and the password, from the first `:` of the user information to that `@`, is shown as `***`, whatever characters it holds. When no `@` stands before the first `/`, `?` or `#`, a `:` there outside an IPv6 literal, or the last `:` before the first `@`, may start a password that holds a raw `/`, `?` or `#`, so everything from the earlier of the two to the last `@` is shown as `***`; the host can be hidden with it.
- A `password` or `sslpassword` query parameter (any case, percent-encoded or not) is shown as `***` together with the rest of the string, since an unencoded value may hold `&`.

Any other string, the libpq `key=value` form (`host=... password=...`) included, is shown as `***`. The driver refuses most such strings.

The driver's `ignoring unrecognized connect parameter` warning, which follows the `storage:` line, still prints the key and value of each query parameter the driver does not read, an `sslpassword` value among them.

**Who is affected.** Operators who read the startup line or the log. No catalog migration or configuration change is required.
