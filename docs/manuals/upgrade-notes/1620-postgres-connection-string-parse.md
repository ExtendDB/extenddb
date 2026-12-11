### `init`, `verify` and `destroy` read the PostgreSQL connection string as `serve` does

**What changed** (#1620, #1786). The parser behind `init`, `verify` and `destroy` now reads the connection string as sqlx does on the `serve` path. The user information ends at the last `@`, so a password with an `@` that is not percent-encoded is read whole. A `password`, `host`, `port`, `dbname` or `user` query parameter replaces the part of the same name, and the query is no longer part of the database name. 1.1.0 read a query password into the database name that `init` creates and `verify` prints, and its errors quoted part of a password. An error about the connection string now names the fault and quotes no part of the string.

Other behaviour changes:

- A connection string with no user (`postgresql://host:5432/db`) is refused with `Connection string missing user`, unless a `user` query parameter supplies one. 1.1.0 refused it with `missing '@' separator`.
- The scheme is read as sqlx reads it: `POSTGRESQL://` and a string with leading spaces are accepted.
- A string with no host, no port or no database is still refused, although sqlx would use defaults. An empty `host`, `dbname` or `user` query value counts as missing.
- `init` and `destroy` refuse a string whose query holds an option they cannot carry into the connections they open or the configuration `init` writes: `sslmode`, `sslrootcert`, `sslcert`, `sslkey`, `application_name`, `options`, `hostaddr`, `statement-cache-capacity` and their aliases, or any key other than `host`, `port`, `dbname`, `user` and `password`. The message names the options and never a value. `verify`, `serve` and `encryption-key set-data-connection` use the string as written and accept it.

**Who is affected.** Deployments whose connection string holds a query parameter, an unencoded `@` in the password, or no user. With a string that holds a query option from the list above, remove the option, run `init` or `destroy`, and add it back. With a `password` or `dbname` query parameter, `init` now creates the catalog database named in the path, not one named after the query. No catalog migration is required.
