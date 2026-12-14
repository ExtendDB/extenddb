### an error body writes `__type` first

**What changed** (#1249, fixes #1222). An error body writes `__type` first, then `CancellationReasons` or `Item`, then the message, as DynamoDB writes them (measured 2026-11-20). A cancellation reason writes `Code`, `Item`, `Message`. In 1.1.0, a build without the MongoDB backend, such as the WebAssembly build, wrote the members in name order, so `CancellationReasons`, `Item` and `Message` came before `__type`. A build with the MongoDB backend wrote `__type`, then the message, then `CancellationReasons` or `Item`, and wrote a reason as `Code`, `Message`, `Item`. The new order applies in every build.

**Who is affected.** A client that compares the raw bytes of an error body, or reads its members in order. A client that looks up the members by name sees no change. No catalog migration or configuration change is required.
