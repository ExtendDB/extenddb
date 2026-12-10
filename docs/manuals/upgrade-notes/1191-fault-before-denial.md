### Query and GetItem check the body before the IAM decision

**What changed** (#1191). Query and GetItem run the checks that read no
table before the IAM decision, for every principal, so a principal the policy
denies gets the fault the table owner gets, as DynamoDB answers it. #1191
records this on DynamoDB for a principal with no Allow and for principals
fenced by `dynamodb:LeadingKeys` on Query (an undefined key condition value,
an undefined filter name, a `Limit` of 0, an `ExpressionAttributeNames` value
of another JSON type), and for a principal under a Deny on GetItem (an
`ExpressionAttributeNames` key that is not `#` and a name). The other checks
that read only the body follow the same rule: an unused name or value, an
invalid `Select` or `ReturnConsumedCapacity`, the projection and expression
checks, a key number that does not parse, a Query with neither key condition
parameter, and a `Select` that does not fit the projection or the index.
Each was measured with the table owner's session against a table ARN in
another account, which DynamoDB refuses with `AccessDeniedException` for a
body without a fault. A body without such a fault keeps its
`AccessDeniedException`, whether or not the table exists, and so does a key
condition whose shape needs the key schema, such as `pk > :v`. A Query with
neither key condition parameter, or with a `Select` that does not fit the
projection or the index, is now refused on a table that does not exist with
the `ValidationException` in place of `ResourceNotFoundException`. These
checks now also come ahead of the provisioned throughput check. 1.1.0
answered `AccessDeniedException` to a denied principal for each of these
faults, except the Query faults it checked before the decision: a `Limit` of
0, a `ReturnConsumedCapacity` outside its enum, expression and
non-expression parameters in one request, a name key that is not `#` and a
name, a number that does not parse in `ExpressionAttributeValues`, a name of
another JSON type beside such a fault, and an invalid `Select`. A body with a
string in `ConsistentRead` or `ScanIndexForward`, or a `Limit` that is not an
integer, is checked before the decision only by the checks the server made
there before this change, and every principal gets the same answer for it as
before. Its divergences from DynamoDB are tracked in #1845.

**Who is affected.** Clients that expect `AccessDeniedException` for a denied
Query or GetItem whose body has a fault: they now get the
`ValidationException` or `SerializationException` of that fault. Clients that
expect `ResourceNotFoundException` for a Query with neither key condition
parameter or a `Select` that does not fit on a table that does not exist. No
catalog migration or configuration change is required.
