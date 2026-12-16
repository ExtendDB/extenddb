### CreateTable and an UpdateTable index `Create` check the key schema against `AttributeDefinitions`

**What changed** (#595, fixes #554 and #555). CreateTable and an UpdateTable GSI `Create` now answer `ValidationException` with DynamoDB's texts for these requests:

- A name defined twice in `AttributeDefinitions` gets `Attribute Name is duplicated: <name>`, beside a table key schema that does not repeat a name. 1.2.0 accepted it, or answered another check.
- A key schema with more keys than there are definitions gets `Invalid KeySchema: Some index key attribute have no definition`. 1.2.0 gave this answer already for an UpdateTable GSI `Create`, and for a CreateTable key schema that names one attribute in two elements. For a CreateTable key schema that names each attribute once, it answered another text.
- A table key schema or an UpdateTable GSI `Create` whose HASH and RANGE elements name one attribute, in either order, gets `Both the Hash Key and the Range Key element in the KeySchema have the same name`. For the table key schema, 1.2.0 answered another text. For the GSI `Create`, it created the index.
- A key with no definition gets a list of every key of the key schema and every definition, in DynamoDB's order. For CreateTable, 1.2.0 named only the first key with no definition and listed the definitions in request order. For an UpdateTable GSI `Create`, it listed every key and every definition in request order.

These answers are for the default configuration, with `allow_multipart_table_keys` off. The multi-part table key preview changes two of them. With it on, the HASH and RANGE sentence does not apply to a table key schema whose two elements name one attribute. With fewer definitions than keys, CreateTable refuses such a schema with `Invalid KeySchema: Some index key attribute have no definition`, where 1.2.0 accepted it.

A request with more than one fault can get another error than from 1.2.0, in the order DynamoDB reports the faults. ImportTable checks its `TableCreationParameters` with the checks of CreateTable, so it gets the same answers. DynamoDB's answers to these ImportTable requests are not measured.

**Who is affected.** A client that sends one of these requests gets the new answer after the upgrade. A table that 1.2.0 or an earlier release created with a name defined twice, or with more index keys than definitions, keeps working. RestoreTableFromBackup restores the backups of such a table. No catalog migration or configuration change is required.
