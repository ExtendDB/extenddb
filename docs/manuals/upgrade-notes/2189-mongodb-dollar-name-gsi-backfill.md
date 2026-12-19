### On MongoDB, a GSI backfill indexes items with attribute names that begin with `$`

**What changed** (#2189, measured 2026-12-14). On the MongoDB backend, the backfill of a GSI added by UpdateTable went wrong on any item whose first attribute name in sorted order begins with `$`. It went wrong in one of two ways:

- When MongoDB could not read the item as an operator expression, for example with an index keyed on `$abc`, or an index keyed on `g` over items that also hold `$x`, the index stayed CREATING. The backfill indexed the items before the first such item, then stopped on that item and retried it indefinitely, logging `unknown operator: $abc` every 5 seconds.
- When MongoDB could read the item as an operator expression, that expression might not match the item. For example, with a table keyed on `$eq` and an index on `$ne`, the index went ACTIVE without those items, and nothing was logged. Queries and Scans of the index left them out silently.

The backfill now indexes such items, as DynamoDB does.

**Who is affected.** MongoDB deployments with a GSI added over items like these. An index stuck in CREATING finishes after the upgrade with no action. An index that went ACTIVE without some items stays incomplete after the upgrade, because its backfill is already finished: delete it with UpdateTable and add it again. Other backends are not affected. No catalog migration or configuration change is required.
