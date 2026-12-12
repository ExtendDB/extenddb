### UpdateItem is sized by its finished item and by the names and values it writes

**What changed** (#1859). On SQLite and PostgreSQL, a standalone UpdateItem is
held to two limits of 409,600 bytes. Amazon DynamoDB holds it to the same two
limits (measured in us-east-1 on 2026-12-09, 2026-12-10 and 2026-12-12). The
first is the finished item, with the key. The second is the statement. For
each `SET` or `ADD` clause, it counts each distinct attribute name in the target
path and each value placeholder of the clause, at its item size. 1.1.0 charged
a fixed amount for each clause, function, operator and path operand, and left
out the key. So it refused updates that DynamoDB stores. At the key
`{"pk": {"S": "K"}}`, `SET b = :pad` now stores a `:pad` of 409,596 bytes, and
1.1.0 refused a `:pad` over 409,577 bytes.

Two kinds of update that 1.1.0 applied can now be refused:

- A legacy `AttributeUpdates` request is sized by the values it gives, where
  1.1.0 sized the finished values. An `ADD` that brings a large number to 0
  counts the number given.
- An attribute name in the target paths of several clauses counts once for each
  clause, where 1.1.0 counted it once. This makes the statement figure larger
  when the name is long, for example more than 45 bytes in
  `SET n.a = :v, n.b = :w`.

**Who is affected.** Clients that write items near 409,600 bytes with UpdateItem
on SQLite or PostgreSQL. No catalog migration or configuration change is
required.
