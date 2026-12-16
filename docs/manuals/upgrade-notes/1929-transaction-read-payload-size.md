### a transaction read whose returned items count over 4 MiB is refused

**What changed** (#1929). A `TransactGetItems` or `ExecuteTransaction` read
whose returned items count more than 4 MiB answers `ValidationException`
`Payload in response is too large.`, as Amazon DynamoDB does. Each returned
item counts 8 bytes after the projection. Each of its attributes counts 1
byte, its name after the varint of the name's length, and its value. A
string, number or binary value counts its size after the varint of that
size. A `BOOL` counts 1 byte and a `NULL` none. A set counts the varint of
its element count and each element's size after the varint of that size. A
list or a map counts each element as 1 byte and its value. A map entry also
counts its name after the varint of its length. Three more varint lengths
count as well: of the list's or map's item size, of the element count and
of the whole. A key with no item, and an item with no attribute, count 4
bytes.
1.1.0 returned every item.

**Who is affected.** Clients that read about 4 MiB or more in one transaction.
No catalog migration or configuration change is required.
