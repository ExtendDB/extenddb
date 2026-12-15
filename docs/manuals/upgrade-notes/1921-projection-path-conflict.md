### a ProjectionExpression whose document paths conflict is refused

**What changed** (#1921). `GetItem`, `BatchGetItem`, `TransactGetItems`,
`Query`, `Scan` and `SearchVectors` refuse a `ProjectionExpression` whose
document paths conflict, as Amazon DynamoDB does. Two paths conflict when they
part at one element that one names as a map member and the other as a list
element, as in `a.b, a[1]`. The answer is `ValidationException` with `Invalid
ProjectionExpression: Two document paths conflict with each other; must remove
or rewrite one of these paths; path one: [a, b], path two: [a, [1]]`. 1.1.0
served such a request, or refused it for another fault that DynamoDB checks
after the conflict.

When three or more paths meet, the refusal now names the pair that the service
names, for an overlap and for a conflict. ExtendDB compares each path in
written order with the paths before it, the latest first. It names the first
pair that meets, with the earlier path as path one. `a.b, a.c, a` names
`[a, c]` and `[a]`, where 1.1.0 named `[a, b]` and `[a]`.

**Who is affected.** Clients that send a projection whose paths conflict, and
clients that read which paths an overlap refusal names. The error type and the
HTTP status of an overlap refusal do not change. No catalog migration or
configuration change is required.
