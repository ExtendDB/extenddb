### a batch over its total count gets the fault of the request body first

**What changed** (fixes #1924). ExtendDB answers a batch over its total count
as Amazon DynamoDB does. Such a batch is a `BatchGetItem` of more than 100
keys or a `BatchWriteItem` of more than 25 write requests, in all its tables.
Each of its tables is under its own limit. ExtendDB checks the request body
first.
It answers `Too many items requested for the <operation> call` only when the
body has none of these faults:

- a value of another JSON type
- an unknown `ReturnConsumedCapacity` or `ReturnItemCollectionMetrics`
- a `ProjectionExpression` that does not parse, or that names a `#name` that
  is not defined
- an `ExpressionAttributeNames` entry that the expression does not use, or
  that comes with no expression
- expression and non-expression parameters in one request
- a `BatchGetItem` key listed twice in one table
- a `BatchGetItem` key value with two type descriptors
- a number that cannot be read
- an empty set
- an attribute name over the size limit
- a `B` value that Amazon DynamoDB does not read, such as `!`, `YR==` or
  `!!!!`

Amazon DynamoDB finds three faults while it counts the keys or write requests,
in a table order of its own. They are a number that cannot be read, an empty
set and a `BatchWriteItem` value with two type descriptors. It answers the
count for such a fault past the limit in that order, and the fault's text
otherwise (#2406). ExtendDB answers a number and an empty set with their own
text wherever they sit in that order. Amazon DynamoDB reads some `B` values
that ExtendDB refuses, such as `Y,Q=` or `_w==` (#1307, #2414). In a body with
such a value, ExtendDB answers the count to a number anywhere and to an empty
set after the value. 1.2.0 answered the count to both. Amazon DynamoDB answers
either fault after the value (#2437). ExtendDB gives the count to two type
descriptors in a `BatchWriteItem`, as 1.2.0 did.

The count still comes ahead of a table that does not exist and a key that
does not match the schema. It also comes ahead of a `BatchWriteItem` key listed
twice. A `B` value that Amazon DynamoDB reads and ExtendDB refuses, such as
`_w==` or `Y=Q=` (#1307, #2414), gets the count when it is the only fault.
Amazon DynamoDB reads such a value when it ends in `=` and holds only bytes
from `(` to DEL. The value must also decode once each byte outside the base64
alphabet in its last group of four reads as `/`. A `B` value that leaves out
its `=` padding, such as `YQ`, also gets the count when it is the only fault.

Some faults make ExtendDB read the values of the body again, in request
order. It answers the first fault of that second read, as Amazon DynamoDB
does. These faults are a `B` value that ExtendDB refuses, a value of another
JSON type and an unknown type descriptor. They are also two type descriptors,
a value with no type descriptor and an `SS` member that is null. In the second
read, a `B` value such as `YQ` gets `Base64 encoded length is expected a
multiple of 4 bytes but found: 2`. A `B` value that Amazon DynamoDB reads
passes, and any other refused `B` value gets its own text. A value of another
JSON type gets its type fault. So `Y,Q=` and then `YQ` get the length text,
and `_w==` and then `{"S": 1}` get the type fault. After `YQ`, an unknown enum
value, an empty set, a `NULL` of false and a set member listed twice keep their
own text. The server gives these answers before authorization, where it gave
the count. 1.2.0 answered the count first.

A dev-mode build of 1.2.0 answered the faults that its request deserializer
and its `B` padding check find ahead of the count. So a dev-mode client that
sent `YQ` over the total with no other fault got the base64 length text, and
it now gets the count.

**Who is affected.** Clients that send a batch over its total count with
another fault in the body. They get the other fault instead of the count.
Dev-mode clients that send a `B` value such as `YQ` over the total get the
count instead of the base64 length text. No catalog migration or
configuration change is required.
