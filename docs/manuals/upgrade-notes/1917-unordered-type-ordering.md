### an ordering comparison of two equal BOOL, NULL, list, map or set values does not match

**What changed** (#1917). A `FilterExpression`, `ConditionExpression` or
PartiQL `WHERE` that compares two attributes of type BOOL, NULL, L, M, SS, NS
or BS with `<=`, `>=` or `BETWEEN` matches no item, also when the two values
are equal, as Amazon DynamoDB does. `a = b` still matches two equal values.
1.1.0 matched `a <= b`, `a >= b` and `a BETWEEN b AND b` when `a` and `b` held
equal values of one of these types. A Scan or Query returned the item, and a
PutItem, UpdateItem, DeleteItem or PartiQL write applied where it now answers
`ConditionalCheckFailedException`. A legacy `Expected` condition with `LE`,
`GE` or `BETWEEN` and a value of one of these types now answers
`ConditionalCheckFailedException` where 1.1.0 applied the write when the stored
value was equal. Comparisons of S, N and B values are unchanged.

**Who is affected.** Clients that compare two BOOL, NULL, list, map or set
attributes with `<=`, `>=` or `BETWEEN`. No catalog migration or
configuration change is required.
