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
- a key or value with two type descriptors
- a number that cannot be read
- an empty set
- an attribute name over the size limit
- a `BatchWriteItem` `B` value that does not decode as base64, such as `!`

The count still comes ahead of a table that does not exist and a key that
does not match the schema. It also comes ahead of a `BatchWriteItem` key listed
twice and a `BatchWriteItem` `B` value that leaves out its `=` padding, such as
`YQ`. One item can hold such a `B` value and then a value of another JSON
type. Amazon DynamoDB answers the base64 length text there, and ExtendDB
answers the text of the later value (#2330). The server gives these answers
before authorization, where it gave the count. 1.2.0 answered the count first.
A dev-mode build of 1.2.0 answered the faults that its request deserializer
and its `B` padding check find ahead of the count.

**Who is affected.** Clients that send a batch over its total count with
another fault in the body. They get the other fault instead of the count. No
catalog migration or configuration change is required.
