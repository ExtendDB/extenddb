### CreateTable refuses the `SSESpecification` values that DynamoDB refuses, and CreateTable and UpdateTable refuse a `TableClass` outside its set

**What changed** (#1114). Each refusal below is an HTTP 400 `ValidationException` with DynamoDB's text (measured 2026-11-13 to 2026-11-18, for an empty `KMSMasterKeyId` on 2026-12-14, and for a `KMSMasterKeyId` beside `AES256` on 2026-12-18). Before this change, CreateTable created the table for each of the `SSESpecification` requests.

- An `SSEType` outside `[AES256, KMS]` and a `KMSMasterKeyId` that is empty or of more than 2048 characters are member faults. They go into one `N validation errors detected` message with the `ProjectionType` faults of the secondary indexes and the `StreamViewType` fault.
- `{"Enabled": true, "SSEType": "AES256"}` gets `One or more parameter values were invalid: SSEType AES256 is not supported`. With a `KMSMasterKeyId`, it gets `One or more parameter values were invalid: KMSMasterKeyId is only supported for KMS encryption type`.
- An `SSEType` with `Enabled` false gets `One or more parameter values were invalid: SSEType can not be specified if Enabled is false`. A `KMSMasterKeyId` with `Enabled` false gets the same sentence with `KMSMasterKeyId` in place of `SSEType`.
- A `KMSMasterKeyId` with `Enabled` true and no `SSEType` gets `One or more parameter values were invalid: SSEType KMS is required if KMSMasterKeyId is specified`.
- On CreateTable and UpdateTable, a `TableClass` outside `[STANDARD, STANDARD_INFREQUENT_ACCESS]` gets `Invalid table-class parameter provided. Please try again with a valid table-class value: [STANDARD, STANDARD_INFREQUENT_ACCESS].` Before this change, ExtendDB created or updated the table with that value, or answered another fault.

The `SSESpecification` sentences come ahead of a key schema, attribute definition or index fault in the same request, as on DynamoDB (measured 2026-12-18).

CreateTable also reads an `Enabled` written as a string. In any ASCII case, `"true"`, `"t"`, `"yes"`, `"y"` and `"1"` are true, and `"false"`, `"f"`, `"no"`, `"n"` and `"0"` are false. So `{"Enabled": "true", "SSEType": "KMS"}` creates a table with encryption, where ExtendDB created one without before this change. Another string, such as `"on"`, gets `SerializationException` with `Unexpected token received from parser`. This is how DynamoDB's UpdateTable read these strings. On 2026-12-02 it read `"TRUE"`, `"true"`, `"t"` and `"1"` as true, read `"FALSE"`, `"False"`, `"false"`, `"no"`, `"f"`, `"0"` and `"N"` as false, and refused `""`, `"on"` and `"maybe"`. On 2026-12-03 it read `"yes"` and `"y"` as true and `"n"` as false. The other ASCII cases of the ten strings come from other boolean members that DynamoDB reads the same way, such as `ConsistentRead` (measured 2026-11-10 to 2026-11-23). DynamoDB's CreateTable refused `"on"` the same way on 2026-12-14. On 2026-12-18 it read `"TRUE"` and `"true"` as true and `"no"` as false, and `{"Enabled": "TRUE", "SSEType": "KMS"}` created a table with `SSEDescription` `ENABLED` and `KMS`.

With `Enabled` absent or null, CreateTable still creates the table for these `SSESpecification` values, as it did before this change:

- `{"SSEType": "AES256"}` and `{"Enabled": null, "SSEType": "AES256"}`: DynamoDB answers `One or more parameter values were invalid: SSEType AES256 is not supported` (measured 2026-12-14).
- `{"KMSMasterKeyId": "alias/aws/dynamodb"}`: DynamoDB answers `One or more parameter values were invalid: SSEType KMS is required if KMSMasterKeyId is specified` (measured 2026-12-14).
- `{"SSEType": "KMS"}`: DynamoDB creates a table with `SSEDescription` `ENABLED` and `KMS` (measured 2026-11-18). ExtendDB creates one with no `SSEDescription`.

**Who is affected.** A client that sends one of these requests, or that sends `Enabled` as a string. A table that an earlier release created with a `TableClass` outside the set keeps it after the upgrade. No catalog migration or configuration change is required. After a rollback, these requests get the answers of the earlier release again.
