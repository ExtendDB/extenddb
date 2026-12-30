### CreateTable, UpdateTable, TagResource and RestoreTableFromBackup refuse a structure written as a JSON array

**What changed** (#1106). `CreateTable`, `UpdateTable`, `TagResource` and `RestoreTableFromBackup` refuse a member that the model types as a structure when the body gives it as a JSON array, for example a tag written as `["k", "v"]` or `"ProvisionedThroughput": [5, 5]`. They also refuse an enum or a boolean given as a JSON object, for example `"BillingMode": {"PAY_PER_REQUEST": null}` or `"DeletionProtectionEnabled": {"x": null}`. The answer is `SerializationException`, as Amazon DynamoDB answers (measured 2026-12-24 and 2026-12-30). It has no message for an array and the message `Start of structure or map found where not expected` for an object. The server answers it before it authorizes the request and before it checks the table name, the ARN or the backup ARN, and the request writes nothing.

When such a member is in the body, the first member of the wrong JSON type in body order answers, with the service's text for it. This includes members that ExtendDB does not otherwise read, for example `"GlobalTableSettingsReplicationMode": 5`, which gets `NUMBER_VALUE cannot be converted to String`.

A null entry in the `Tags` of `CreateTable` or `TagResource` gets `ValidationException` `Tag cannot be null`, in its place among the tag checks.

Before this change, ExtendDB read the array as the structure's members in their declaration order and the object as its one key. For most of these forms it then created the table, changed it or stored the tag. For the others it refused the request with a different message.

**Who is affected.** Clients that send these forms, which no AWS SDK does. Such a request now fails where it succeeded before, or fails with a different message, and a tag written as an array is no longer stored. No catalog migration or configuration change is required.
