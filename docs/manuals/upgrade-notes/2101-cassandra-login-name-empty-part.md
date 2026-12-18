### Cassandra answers a login name with an empty part as an unknown name

**What changed** (#2101). On Cassandra, a management API (Basic auth) or
console login whose name has an empty account id, such as `/nobody` or
`/`, or whose name is empty, was answered 500 on every attempt,
and the rate limiter did not count it. Such a name is now answered as an
unknown name is on the other backends: `Invalid credentials` (401 on the
management API, the login page with the error on the console) for five
failures from one address, then 429. The password check runs against the
fixed hash, as for any unknown name, and the server no longer logs an ERROR
line for each attempt.

**Who is affected.** Clients of a Cassandra server that send such a name. No
catalog migration or configuration change is required.
