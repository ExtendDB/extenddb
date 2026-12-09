### a request refused in the authorization step counts in `UserErrors` and `RequestCount`

**What changed** (#1427). A request the server refuses in its authorization step now records `UserErrors` and `RequestCount` under the account and the operation, as a request the engine refuses does. The step refuses these requests before the IAM decision:

- a `TableName`, index name or ARN that breaks the naming rules
- a batch or transaction outside its count limits
- a malformed stream, backup, export or tag ARN
- a shard iterator the server cannot read
- a resource in another account

The IAM decision itself refuses with `AccessDeniedException`. 1.1.0 and earlier answered each of them with the same HTTP 400 and recorded no metric for it. A storage fault during the key lookup of that step records `SystemErrors` and `RequestCount`.

**Who is affected.** An operator who reads `UserErrors` or `RequestCount` from `/metrics` or the console sees the refused requests counted from this release. A client that sends a refused request shape in a loop raises `UserErrors` where 1.1.0 showed nothing. A request refused before the account is known still records no metric. Such a request has a missing or failed signature, an unknown operation or a body that does not parse. A throttled request still records the throttle metrics only. No catalog migration is required, and a rollback to 1.1.0 brings back the old counts.
