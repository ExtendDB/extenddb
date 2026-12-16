### on MongoDB, concurrent conditional UpdateItem calls that create one item answer as the service does

**What changed** (#790). On the MongoDB backend, a conditional `UpdateItem`
that creates an item no longer replaces an item that another writer created
after it read the key. When the condition is `attribute_not_exists(pk)`, one
of the concurrent writers answers 200 and the others answer
`ConditionalCheckFailedException`, as Amazon DynamoDB does. 1.1.0 could answer
200 to more than one of them and keep only one writer's values, or answer
`InternalServerError` on a duplicate key error. When the condition also holds
on the created item, each writer answers 200 and its update applies to that
item. 1.1.0 could answer `ConditionalCheckFailedException` or
`InternalServerError` to such a writer, and lose its update.

A writer whose condition holds on the created item now takes the path that a
conditional update of an existing item takes. With many such writers on one
item, that path can leave most of them without an answer for over a minute,
as it does in 1.1.0 for concurrent conditional updates of an item that exists
(#1864).

**Who is affected.** Clients on the MongoDB backend that create items with a
conditional `UpdateItem` from more than one writer at a time, for example to
claim a unique key. A writer that 1.1.0 answered 200 or `InternalServerError`
after another writer created the item now answers as its condition decides on
the created item: `ConditionalCheckFailedException` when the condition fails
on it, and 200 when it holds, where 1.1.0 could answer
`ConditionalCheckFailedException` or `InternalServerError`. The change is on
tables without a global secondary index or a stream. No catalog migration or
configuration change is required.
