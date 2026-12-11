### a batch over its table count also names the tables outside their counts

**What changed** (#1268, fixes #1233). A `BatchWriteItem` of more than 25 tables, or a `BatchGetItem` of more than 100 tables, got the table count clause alone. Such a request can also have a table with no request or key, or with more than 25 requests or 100 keys. The refusal now lists the table count clause first, then the faults of those tables, as DynamoDB answers it. A `BatchWriteItem` refusal adds one Map value clause for all such tables, and both of its clauses quote the whole request map (measured 2026-12-02). A `BatchGetItem` refusal adds a clause for each such table, at most 10 clauses with the table count clause among them (measured 2026-11-20). The header counts the clauses that the refusal lists.

**Who is affected.** A client that matches the text of these refusals. The change does not affect a request within the table count. No catalog migration or configuration change is required.
