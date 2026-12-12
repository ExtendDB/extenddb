### ExtendDB reads a `B` value with `=` or another character inside as DynamoDB reads it

**What changed** (#1355). DynamoDB stores bytes for some `B` values that the standard base64 decoder refuses, such as a value with `=` or another character inside (measured 2026-11-21 and 2026-11-22). ExtendDB now reads such a value in the same way. This applies to an item, a key, an expression attribute value, a PartiQL parameter and a BatchWriteItem request. 1.1.0 refused each such value with `SerializationException`.

- `Y=Q=` and `A=Q=` store the bytes FF F4, the value `//Q=`, and `=YQ=` stores FD 84, the value `/YQ=`.
- Of the values that DynamoDB refuses, `A=B=` and `Y=R=` get `Invalid last non-pad Base64 character dectected`, and `Y=QA` and `Y!Q=` get no message. `YQ======` and `Y=======` now get no message too, where the entry for #1260 gives `Invalid last non-pad Base64 character dectected`.
- When such a value repeats the bytes of another member of a `BS`, the duplicates text lists each member as the base64 of its bytes. `["Y=Q=", "//Q="]` gets `One or more parameter values were invalid: Input collection [//Q=, //Q=]of type BS contains duplicates.`
- The echo of a BatchExecuteStatement or ExecuteTransaction list past its limit prints the `B` parameter `Y=Q=` as `java.nio.HeapByteBuffer[pos=0 lim=2 cap=2]`. 1.1.0 printed `b=null`.

ImportTable still refuses such a value, as DynamoDB's import does.

**Who is affected.** A client or a test that expects the refusal of such a value, or that matches the 1.1.0 texts. An IAM policy with a `dynamodb:LeadingKeys` condition on `B` partition key values. Except in PartiQL, the condition compares a key's text as sent. An Allow or a Deny on one spelling therefore does not cover another spelling of the same bytes. For example, a Deny on `//Q=` does not stop a PutItem on `Y=Q=`, which now writes the `//Q=` item. The unpadded values of #1313, such as `YQ` for `YQ==`, have the same effect. In PartiQL, the condition compares the base64 of the key's bytes, so a Deny on `//Q=` stops an ExecuteStatement on `Y=Q=`. Neither comparison was measured on DynamoDB. No catalog migration or configuration change is required, and the stored data does not change. After a rollback to 1.1.0, the server refuses such a value again. Items that 1.2.0 wrote hold the decoded bytes, which 1.1.0 reads as any other `B` value.
