### The single-item writes send value and name refusals as DynamoDB does

**What changed** (#1160, #1868, #2784). `PutItem`, `UpdateItem` and `DeleteItem` send a `NULL` of false, an empty `SS`, `NS` or `BS` and a set with duplicate members with the prefix `1 validation error detected: `, as Amazon DynamoDB does (measured 2026-12-24). This covers the item, the key, an `Expected` entry, an `AttributeUpdates` value and `ExpressionAttributeValues`. An empty name in `ExpressionAttributeNames` gets the prefix too.

The service reads the request in a later pass, and sends every refusal without the prefix, when a member of the operation holds a value it cannot read as one type (a JSON null, an empty value, a null payload, two type descriptors, another member beside one, or a null set member) or when a name is null. In that pass:

- a fault in the item, the key, `AttributeUpdates` or `Expected` comes first, and in the item the attributes are taken in the order the service visits them;
- then a fault of `ExpressionAttributeValues`, as `ExpressionAttributeValues contains invalid value: <text> for key <key>`, on every operation that reads the map through the common reader;
- then an empty name.

In `ExpressionAttributeValues` the key named is the first one with a fault in the order the service visits the map, whatever the kind of fault, so `{":a": {"NULL": false}, ":c": {}}` names `:c`. A null payload such as `{"S": null}` is named as an empty value, a null `NS` or `BS` member gets the service's own text, and a value with two descriptors names a fault in its payloads first. `Query` and `Scan` keep their own order of these checks (#2785).

Before this change, ExtendDB sent these texts without the prefix, named the first fault in map order and answered some of them with another text.

**Who is affected.** Clients and tests that expect the earlier texts. No catalog migration or configuration change is required.
