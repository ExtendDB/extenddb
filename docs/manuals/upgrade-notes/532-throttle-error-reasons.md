### a throttle error names the throttled resource and limit, and an on-demand table's throttle is a `ThrottlingException`

**What changed** (#532). The body of a request that the throttle refuses
carries a reasons list, as the throttle errors of Amazon DynamoDB do. Its one
`{reason, resource}` entry names the limit and the table ARN. The list is
`ThrottlingReasons` on `ProvisionedThroughputExceededException` and
`RequestLimitExceeded`, and `throttlingReasons` on `ThrottlingException`.
`ThrottlingReasons` comes after `__type` and before the message, and
`throttlingReasons` comes after the message, as the service wrote them on
2026-12-05. The member order of a `RequestLimitExceeded` body is not measured
and follows `ProvisionedThroughputExceededException`. The class follows the
bucket that refused the request:

- The capacity or a hot key of a provisioned table:
  `ProvisionedThroughputExceededException` with the 1.1.0 message, and the
  reason `Table{Read|Write}ProvisionedThroughputExceeded` or
  `Table{Read|Write}KeyRangeThroughputExceeded`.
- A hot key of an on-demand table: `ThrottlingException` with the message
  `Throughput exceeds the current capacity of your table or index. ...`, and
  the reason `Table{Read|Write}KeyRangeThroughputExceeded`.
- An on-demand table at its default ceiling: `ThrottlingException` with the
  same message, and the reason `Table{Read|Write}AccountLimitExceeded`.
- The account aggregate: `RequestLimitExceeded` with the message `Throughput
  exceeds the current throughput quota for your account. ...`, and the reason
  `Table{Read|Write}AccountLimitExceeded`.

The `__type` of `ThrottlingException` starts with
`com.amazon.coral.availability#`, as the service sends it. 1.1.0 answered
every refusal with `ProvisionedThroughputExceededException`, the provisioned
message and no reasons list.

**Who is affected.** Deployments that turn on the throttle, and the clients
there that read the class, the `__type` or the message of a throttle error.
The `server.throttling_enabled` key and the `throttling_enabled` runtime
setting turn the throttle on, and both are off by default. The SDKs read the
class name after the `#` and retry all three classes as throttles. No catalog
migration or configuration change is required.
