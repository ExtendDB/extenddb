### Scan and Query refuse a `ScanFilter` or `QueryFilter` value nested past 32 levels

**What changed** (#721, measured 2026-12-10). A value in the
`AttributeValueList` of a `ScanFilter` or `QueryFilter` condition may hold 32
maps or lists around its leaf. A value of 33 or more levels is refused with
`ValidationException` `Nesting Levels have exceeded supported limits:
Attributes in the item have nested levels beyond supported limit`, as
DynamoDB refuses it. An empty map or list at the bottom counts as a level. The
check runs before the table is looked up, so a table that does not exist gets
the same answer. Within a condition each value of up to 61 levels, in list
order, gets the number check and then the depth check, ahead of the operator,
value count and value type checks. A Query from a caller whose policy denies it gets the same answer
for a `QueryFilter` value. 1.1.0 served such a Scan or Query, and answered
`ResourceNotFoundException` for a table that does not exist.

**Who is affected.** Clients that send a legacy filter value nested 33 levels
or more: the request is now refused. No catalog migration or configuration
change is required.
