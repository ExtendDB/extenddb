### CreateTable and an UpdateTable index `Create` check the key schema against `AttributeDefinitions`

**What changed** (#595, fixes #554 and #555). CreateTable and an UpdateTable GSI `Create` now answer `ValidationException` with DynamoDB's texts for these requests:

- A name defined twice in `AttributeDefinitions` gets `Attribute Name is duplicated: <name>`, beside a table key schema that does not repeat a name. 1.1.0 accepted it, or answered another check.
- A key schema with more keys than there are definitions gets `Invalid KeySchema: Some index key attribute have no definition`. 1.1.0 accepted it in a global secondary index key schema that repeats a name, and answered another text when no name repeats.
- A table key schema or an UpdateTable GSI `Create` whose HASH and RANGE elements name one attribute, in either order, gets `Both the Hash Key and the Range Key element in the KeySchema have the same name`. For the table key schema, 1.1.0 answered another text. It did not refuse the GSI `Create` in validation.
- A key with no definition gets a list of every key of the key schema and every definition, in DynamoDB's order. 1.1.0 named only the first key with no definition.

A request with more than one fault can get another error than from 1.1.0, in the order DynamoDB reports the faults. ImportTable checks its `TableCreationParameters` with the checks of CreateTable, so it gets the same answers. DynamoDB's answers to these ImportTable requests are not measured.

**Who is affected.** A client that sends one of these requests gets the new answer after the upgrade. A table that 1.1.0 created with a name defined twice, or with more index keys than definitions, keeps working, and RestoreTableFromBackup restores its backups. No catalog migration or configuration change is required.
