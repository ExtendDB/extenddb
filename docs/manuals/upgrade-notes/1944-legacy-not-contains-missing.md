### legacy NOT_CONTAINS fails on a missing attribute

**What changed** (fixes #1944). A legacy `NOT_CONTAINS` condition no longer holds of an item that lacks the attribute. A `ScanFilter` or `QueryFilter` with it now leaves such an item out, and an `Expected` with it now gets `ConditionalCheckFailedException` on PutItem, UpdateItem and DeleteItem, also when no item is stored on the key. 1.1.0 selected the item and applied the write. The expression `NOT contains(path, :v)` still holds of a missing attribute.

**Who is affected.** A client that relies on legacy `NOT_CONTAINS` to match items without the attribute. The expression form `NOT contains(path, :v)` keeps the 1.1.0 answer. No catalog migration or configuration change is required.
