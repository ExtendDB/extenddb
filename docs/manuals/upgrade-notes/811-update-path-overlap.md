### an UpdateExpression whose document paths overlap or conflict is refused

**What changed** (#811). `UpdateItem` and a `TransactWriteItems` `Update`
refuse an `UpdateExpression` whose document paths conflict, as Amazon DynamoDB
does. Two paths conflict when they part at one element that one names as a map
member and the other as a list element, as in `SET a.b = :b, a[0] = :z`. The
answer is `ValidationException` with `Invalid UpdateExpression: Two document
paths conflict with each other; ...`, naming the two paths, and nothing is
written. `UpdateItem` puts `1 validation error detected: ` ahead of the text.
The conflict is refused ahead of the table lookup, the key checks and a key
attribute update. 1.1.0 applied a conflict whose actions all fit the stored
value, such as `REMOVE a.b, a[0]` on an item whose `a` is a map. It answered
any other with `The document path provided in the update expression is invalid
for update` from the action that did not fit.

An overlap, where one path is the other or leads into it, as in `SET a = :b,
a.b = :z`, `REMOVE a.b, a.b` or `ADD s :ss DELETE s :ss`, is refused the same
way with `... overlap with each other; ...` (#507). 1.1.0 applied an overlap
whose actions all fit the stored value. When three or more paths meet, the
refusal now names the pair that the service names (#811): path one is the last
path that meets a later path, and path two is the earliest later path that it
meets. `SET a.b = :b, a.c = :z, a = :b` names `[a, c]` and `[a]`.

A `TransactWriteItems` `Update` answers a fault of its `ConditionExpression`
(a syntax error, a reserved word, an undefined `#name` or `:value`, an operand
type) ahead of a fault of its `UpdateExpression`, as `UpdateItem` does (#811).
1.1.0 answered the `UpdateExpression` fault first.

An undefined `#name` or `:value` of the `ConditionExpression` or of an update
action is refused ahead of the path check, and nothing is written (#507). The
first undefined reference is named, reading the `ConditionExpression` first and
then each action, its path and then its value. The text starts with `Invalid
ConditionExpression: ` or `Invalid UpdateExpression: `, and on `UpdateItem`
with `1 validation error detected: `. On both operations the reference is
refused ahead of an unused name or value, and on `UpdateItem` ahead of a key
attribute update, where 1.1.0 answered those first. 1.1.0 read these references
only when it evaluated them. When evaluation did not reach the reference, 1.1.0
applied the request or answered `ConditionalCheckFailedException`. It applied
`SET x = if_not_exists(y, :q)` on an item that has `y`, and `SET x = :b` with
the condition `attribute_exists(pk) OR #q = :b` on an item that exists. It
answered `ConditionalCheckFailedException` to the condition
`attribute_not_exists(pk) AND #q = :b` on an item that exists. When evaluation
reached the reference, 1.1.0 refused the request, on `UpdateItem` without `1
validation error detected: `, and for the `ConditionExpression` and a right
side `#name` also without the prefix. 1.1.0 refused an undefined `#name` in the
path of an update action ahead of the `ConditionExpression` and without
`Invalid UpdateExpression: `, except a name after the first step of a path in a
`TransactWriteItems` `Update`.

**Who is affected.** Clients that send an expression whose paths meet, or an
expression that has an undefined `#name` or `:value`. A request that 1.1.0
applied, or answered with `ConditionalCheckFailedException`, because
evaluation did not reach an undefined reference is now refused, and nothing is
written. On `TransactWriteItems` the error code changes. 1.1.0 answered
`TransactionCanceledException` with a `ValidationError` reason for an overlap
or a conflict that it did not apply, and for an undefined `:value`, a
condition or right side `#name`, or a `#name` after the first step of a path,
in an `Update` that evaluation reached. It answered with a
`ConditionalCheckFailed` reason for a condition that failed before evaluation
reached the reference. This release answers `ValidationException` and runs no
item of the transaction. No catalog migration is required.
