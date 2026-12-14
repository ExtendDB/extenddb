### CreateTable refuses the `SSESpecification` values that DynamoDB refuses, and CreateTable and UpdateTable refuse a `TableClass` outside its set

**What changed** (#1114). Each refusal below is an HTTP 400 `ValidationException` with DynamoDB's text (measured 2026-11-13 to 2026-11-18, and for an empty `KMSMasterKeyId` on 2026-12-14). 1.1.0 created the table for each of the `SSESpecification` requests.

- An `SSEType` outside `[AES256, KMS]` and a `KMSMasterKeyId` that is empty or of more than 2048 characters are member faults. They go into one `N validation errors detected` message with the other member faults.
- `{"Enabled": true, "SSEType": "AES256"}` gets `One or more parameter values were invalid: SSEType AES256 is not supported`.
- An `SSEType` with `Enabled` false gets `One or more parameter values were invalid: SSEType can not be specified if Enabled is false`. A `KMSMasterKeyId` with `Enabled` false gets the same sentence with `KMSMasterKeyId` in place of `SSEType`.
- A `KMSMasterKeyId` with `Enabled` true and no `SSEType` `KMS` gets `One or more parameter values were invalid: SSEType KMS is required if KMSMasterKeyId is specified`.
- On CreateTable and UpdateTable, a `TableClass` outside `[STANDARD, STANDARD_INFREQUENT_ACCESS]` gets `Invalid table-class parameter provided. Please try again with a valid table-class value: [STANDARD, STANDARD_INFREQUENT_ACCESS].` 1.1.0 created or updated the table with that value, or answered another fault.

CreateTable also reads an `Enabled` written as a string. In any ASCII case, `"true"`, `"t"`, `"yes"`, `"y"` and `"1"` are true, and `"false"`, `"f"`, `"no"`, `"n"` and `"0"` are false. So `{"Enabled": "true", "SSEType": "KMS"}` creates a table with encryption, where 1.1.0 created one without. Another string, such as `"on"`, gets `SerializationException` with `Unexpected token received from parser`. This is how DynamoDB's UpdateTable read these strings. On 2026-12-02 it read `"TRUE"`, `"true"`, `"t"` and `"1"` as true, read `"FALSE"`, `"False"`, `"false"`, `"no"`, `"f"`, `"0"` and `"N"` as false, and refused `""`, `"on"` and `"maybe"`. On 2026-12-03 it read `"yes"` and `"y"` as true and `"n"` as false. The other ASCII cases of the ten strings come from other boolean members that DynamoDB reads the same way, such as `ConsistentRead` (measured 2026-11-10 to 2026-11-23). On 2026-12-14 DynamoDB's CreateTable refused `"on"` the same way. This note cites no CreateTable measurement of the other strings.

With `Enabled` absent or null, CreateTable still creates the table for these `SSESpecification` values, as 1.1.0 does:

- `{"SSEType": "AES256"}` and `{"Enabled": null, "SSEType": "AES256"}`: DynamoDB answers `One or more parameter values were invalid: SSEType AES256 is not supported` (measured 2026-12-14).
- `{"KMSMasterKeyId": "alias/aws/dynamodb"}`: DynamoDB answers `One or more parameter values were invalid: SSEType KMS is required if KMSMasterKeyId is specified` (measured 2026-12-14).
- `{"SSEType": "KMS"}`: DynamoDB creates a table with `SSEDescription` `ENABLED` and `KMS` (measured 2026-11-18). ExtendDB creates one with no `SSEDescription`.

**Who is affected.** A client that sends one of these requests, or that sends `Enabled` as a string. A table that 1.1.0 created with a `TableClass` outside the set keeps it after the upgrade. No catalog migration or configuration change is required. After a rollback to 1.1.0, these requests get the 1.1.0 answers again.
