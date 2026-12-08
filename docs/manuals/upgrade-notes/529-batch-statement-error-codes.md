### a `BatchExecuteStatement` statement that fails with a throttle, a limit or an internal server error carries the code that the API Reference lists for it

**What changed** (#529). The `BatchStatementError` type of the API Reference
lists the codes that a failed statement can carry. In a
`BatchExecuteStatement` response, a statement that fails with an error in the
table below now carries the code that the table gives for it. 1.1.0 gave each
of them `ValidationError`.

| Error | `Code` |
|---|---|
| `InternalServerError` | `InternalServerError` |
| `ProvisionedThroughputExceededException` | `ProvisionedThroughputExceeded` |
| `ThrottlingException` | `ThrottlingError` |
| `RequestLimitExceeded` | `RequestLimitExceeded` |
| `ItemCollectionSizeLimitExceededException` | `ItemCollectionSizeLimitExceeded` |

The message does not change.

**Who is affected.** With the backends in this repository, the change applies
to a statement that fails with an internal server error. A client that reads
the `Code` of that statement finds `InternalServerError` where 1.1.0 sent
`ValidationError`. For a storage fault the message is `Internal server error`
in both releases. The other four errors reach a statement only from a backend
that returns them through `StorageError::Service`. No catalog migration or
configuration change is required.
