### UpdateItem lists the `AttributeUpdates` actions in DynamoDB's order when it refuses an action

**What changed** (#2494). An `UpdateItem` request with an `AttributeUpdates` entry whose `Action` is outside its set still gets a `ValidationException` with HTTP status 400. The message now ends `Member must satisfy enum value set: [ADD, DELETE, PUT]`, the order that Amazon DynamoDB lists (measured on 2026-12-19). 1.2.0 listed the actions as `[ADD, PUT, DELETE]`. ExtendDB accepts the same actions as before.

**Who is affected.** A client or a test that matches the full text of this message. No catalog migration or configuration change is required.
