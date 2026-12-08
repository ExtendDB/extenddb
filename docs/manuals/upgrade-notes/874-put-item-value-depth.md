### `PutItem` checks the nesting depth of `ExpressionAttributeValues` before the table lookup

**What changed** (#874). `PutItem` checks the nesting depth of every `ExpressionAttributeValues` value with its other condition checks, before it looks up the table and checks the item. Before this release that check ran after the table lookup and the item checks. The bulk put runner uses the same sequence for each row, so a row's condition fault carries the message `PutItem` returns.

**Who is affected.** A `PutItem` request that carries a value nested deeper than the limit, and also names a table that does not exist or carries an item that fails its checks, now gets the nesting-depth `ValidationException`. Before this release it got the error of the table lookup or of the item. A request with one of those faults alone gets the answer it got before. No catalog migration is required.
