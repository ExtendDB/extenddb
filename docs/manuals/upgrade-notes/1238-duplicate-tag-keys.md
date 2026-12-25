### TagResource, UntagResource and CreateTable refuse a repeated tag key

**What changed** (#1238, #1239). A request that names one tag key twice gets `ValidationException`, as Amazon DynamoDB answers (measured 2026-12-24): `Duplicate Tag Keys provided as input: Duplicate Tag Key found <key>` on `TagResource` and `CreateTable`, and `Duplicate Tag Keys provided as input: Duplicate Tag Key found, Key: <key>` on `UntagResource`. Keys are compared with case, so `env` and `Env` are two keys. Nothing is stored and no table is created. Before this change, `TagResource` stored the last value, `UntagResource` removed the key, and `CreateTable` answered HTTP 500 on SQLite and PostgreSQL and created the table on MongoDB and Cassandra.

**Who is affected.** Clients that send a tag key twice in one request. No catalog migration or configuration change is required.
