### ImportTable checks its `TableCreationParameters` as CreateTable does

**What changed** (#1581, fixes #771). ImportTable runs CreateTable's checks on
`TableCreationParameters` before it reads the source, and refuses with
`ValidationException` and creates no table and no import, as Amazon DynamoDB
does. 1.1.0 created a table from parameters that CreateTable refuses. Among
them are a table name of 0, 2 or 256 characters, an import that leaves out
both `BillingMode` and `ProvisionedThroughput`, throughput on a
`PAY_PER_REQUEST` table, a capacity below 1, a key that no attribute
definition names, and an unused attribute definition. Two indexes of one name
now get HTTP 400 `One or more parameter values were invalid: Duplicate index
name: <name>`, where 1.1.0 answered HTTP 500 on SQLite and PostgreSQL. A model
clause names its member under `tableCreationParameters.`, as in `Value '0' at
'tableCreationParameters.provisionedThroughput.readCapacityUnits'`, except the
key schema length clause, which stays at `keySchema`. A table name whose
length in UTF-16 code units is outside the bounds gets `TableName must be at
least 3 characters long and at most 255 characters long`, and the server
checks that length before it authorizes the request. With other table name
bounds under `[limits]`, the length text names those bounds. A name that 1.1.0
refused with the model clauses at `tableCreationParameters.tableName` before
authorization, and whose length is outside the bounds, now gets the length
sentence instead. Examples are a name of one U+0000 and a name of 128 U+1F600,
which is 256 code units.

**Who is affected.** Clients and scripts that import into a table whose
`TableCreationParameters` CreateTable refuses, such as an import with no
`BillingMode` and no `ProvisionedThroughput`. They now get
`ValidationException`, and must send parameters that CreateTable accepts, for
example `BillingMode` `PAY_PER_REQUEST`. Clients and tests that match the
1.1.0 text of a refused table name. No catalog migration or configuration
change is required.
