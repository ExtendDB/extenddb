### Local secondary index entries count toward the item size limit

**What changed**: PR #3073 (issue #1763). PutItem, BatchWriteItem, TransactWriteItems, PartiQL INSERT and UpdateItem on a table with a local secondary index now count each index entry toward the 409,600 byte item size limit, as DynamoDB does. A write that earlier builds stored now gets a ValidationException when the item with its entries is over the limit.

**Who is affected**: Users of tables with a local secondary index. With an `ALL` projection, the largest item halves to 204,800 bytes. A `KEYS_ONLY` or `INCLUDE` index lowers the limit by the size of its entries. Tables with no local index, or only global indexes, are not affected. No migration or configuration change is needed. Items already stored stay readable and deletable.
