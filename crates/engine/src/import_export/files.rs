// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The file I/O of `ImportTable` and `ExportTableToPointInTime`, run once the
//! parent module's handler has found the operation enabled.
//!
//! extenddb imports from and exports to the local filesystem instead of S3.
//! Both operations are synchronous — they complete before returning.

use std::path::Path;
use std::time::SystemTime;

use serde_json::Value;

use super::extract_table_name_from_arn;
use crate::OperationContext;
use crate::create_table::storage_err_to_dynamo;
use crate::import_export_io::{
    ensure_account_dirs, read_items, validate_path, validate_path_parent,
};
use crate::private_fs::{create_private_dir_all, private_new_file_options};
use crate::serialize_output;
use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    CreateTableInput, ExportFormat, ImportStatus, ImportTableDescription, ImportTableInput,
    ImportTableOutput, Item, TableCreationParameters,
};
use extenddb_core::validation::number::operations::{ImportRowFault, import_row};
use extenddb_core::validation::{
    validate_attribute_name_sizes, validate_create_table, validate_item_keys,
    validate_item_nesting_depth, validate_item_size, validate_key_sizes,
};

/// The `ImportTable` work after the enabled check: create the table from
/// `TableCreationParameters`, then read the items from the local file named by
/// `FileSource` and insert them.
pub(super) async fn import_table(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: ImportTableInput = serde_json::from_value(body).map_err(crate::deserialize_error)?;

    let start_time = epoch_seconds();
    let tcp = &input.table_creation_parameters;
    let create_input = create_table_input_from_params(tcp);

    // The service refuses parameters CreateTable would refuse before it reads
    // the source: a bad name with an S3 bucket that does not exist is the
    // name's refusal (measured 2026-11-02 and 2026-12-04).
    validate_table_creation_parameters(&create_input, &ctx.limits)?;

    // Validate and canonicalize the source path before creating anything. Files
    // are namespaced per account, so a caller can only read beneath its own
    // subtree of a root. Validating first means a refused import leaves no
    // orphaned destination table behind.
    let source_path = validate_path(&input.file_source.path, &ctx.import_paths, &ctx.account_id)?;

    tracing::info!(
        account_id = %ctx.account_id,
        operation = "ImportTable",
        table_name = %tcp.table_name,
        resolved_path = %source_path.display(),
        "import/export file access"
    );

    // Check file size against limit.
    let file_meta = std::fs::metadata(&source_path).map_err(|_| {
        DynamoDbError::ValidationException("Cannot read source file metadata".to_owned())
    })?;
    if file_meta.len() > ctx.limits.max_import_file_bytes {
        return Err(DynamoDbError::ValidationException(format!(
            "Import file size ({} bytes) exceeds maximum ({} bytes)",
            file_meta.len(),
            ctx.limits.max_import_file_bytes
        )));
    }

    let table_desc = ctx
        .storage
        .create_table(&ctx.account_id, create_input)
        .await
        .map_err(storage_err_to_dynamo)?;

    let table_arn = table_desc.table_arn.clone();
    let table_id = table_desc.table_id.clone();

    // Drop any cached negative TableKeyInfo from a prior probe so subsequent
    // requests against the new table see it without TTL lag. (Tags aren't
    // propagated through ImportTable today, so resource_tags doesn't need
    // invalidation here — see create_table_input_from_params.)
    ctx.auth_cache
        .invalidate_table_key_info(&ctx.account_id, &tcp.table_name)
        .await;

    wait_for_table_active(ctx, &tcp.table_name).await?;

    let key_info = ctx
        .storage
        .table_key_info(&ctx.account_id, &tcp.table_name)
        .await
        .map_err(storage_err_to_dynamo)?;

    // Read items using spawn_blocking to avoid blocking the async runtime.
    let format = input.input_format;
    let format_options = input.input_format_options.clone();
    let max_items = ctx.limits.max_import_item_count;
    let items = tokio::task::spawn_blocking(move || {
        read_items(&source_path, format, format_options.as_ref(), max_items)
    })
    .await
    .map_err(|e| {
        tracing::error!(internal_error = %e, "import spawn_blocking failed");
        DynamoDbError::InternalServerError("Internal server error".to_owned())
    })??;

    let mut imported_count: i64 = 0;
    let mut error_count: i64 = 0;
    let mut processed_count: i64 = 0;
    // Created before the rows are read so that each row's log line names the
    // import it belongs to; `item_number` counts items, not file lines.
    let import_arn = format!("{}:import/{}", table_arn, uuid::Uuid::new_v4());
    let table_name = tcp.table_name.as_str();

    for item in items {
        processed_count += 1;
        // Numbers before the other checks: a row holding a value that is not
        // a number ends the import of the file whatever else the row holds,
        // and a row holding a number out of range is skipped (see
        // `import_row`).
        match import_row(&item) {
            Ok(()) => {}
            Err(ImportRowFault::OutOfRange(fault)) => {
                tracing::warn!(
                    import_arn = ?import_arn,
                    table_name = ?table_name,
                    item_number = processed_count,
                    error = %fault.text(),
                    "import: skipping item with a number out of range"
                );
                error_count += 1;
                continue;
            }
            Err(ImportRowFault::Malformed) => {
                tracing::warn!(
                    import_arn = ?import_arn,
                    table_name = ?table_name,
                    item_number = processed_count,
                    "import: item holds a value that is not a number; the rest of the file is not imported"
                );
                error_count += 1;
                break;
            }
        }
        if let Err(e) =
            validate_item_keys(&item, &key_info.key_schema, &key_info.attribute_definitions)
        {
            tracing::warn!(
                import_arn = ?import_arn,
                table_name = ?table_name,
                item_number = processed_count,
                error = ?e.to_string(),
                "import: skipping item with invalid keys"
            );
            error_count += 1;
            continue;
        }
        if let Err(e) = validate_item_nesting_depth(&item) {
            tracing::warn!(
                import_arn = ?import_arn,
                table_name = ?table_name,
                item_number = processed_count,
                error = ?e.to_string(),
                "import: skipping item with excessive nesting"
            );
            error_count += 1;
            continue;
        }
        if let Err(e) = validate_item_size(&item, ctx.limits.max_item_size_bytes) {
            tracing::warn!(
                import_arn = ?import_arn,
                table_name = ?table_name,
                item_number = processed_count,
                error = ?e.to_string(),
                "import: skipping oversized item"
            );
            error_count += 1;
            continue;
        }
        if let Err(e) = validate_attribute_name_sizes(
            &item,
            &ctx.limits,
            extenddb_core::validation::AttributeNameRequestForm::SingleItem,
        ) {
            tracing::warn!(
                import_arn = ?import_arn,
                table_name = ?table_name,
                item_number = processed_count,
                error = ?e.to_string(),
                "import: skipping item with oversized attribute name"
            );
            error_count += 1;
            continue;
        }
        if let Err(e) = validate_key_sizes(&item, &key_info.key_schema, &ctx.limits) {
            tracing::warn!(
                import_arn = ?import_arn,
                table_name = ?table_name,
                item_number = processed_count,
                error = ?e.to_string(),
                "import: skipping item with oversized key"
            );
            error_count += 1;
            continue;
        }

        let maps = extenddb_core::expression::ExpressionMaps::default();
        ctx.storage
            .put_item(&key_info, item, false, None, &maps, None)
            .await
            .map_err(storage_err_to_dynamo)?;
        imported_count += 1;
    }

    let end_time = epoch_seconds();

    // An import that refused any row is FAILED with `ItemValidationError`,
    // and the rows it accepted stay in the table (measured 2026-11-03 with
    // number rows, and 2026-11-11 with a row whose key has the wrong type).
    // The service's message sends the reader to its error log in CloudWatch;
    // ExtendDB writes each refused row to the server log instead.
    let (import_status, failure_code, failure_message) = if error_count > 0 {
        (
            ImportStatus::Failed,
            Some("ItemValidationError".to_owned()),
            Some(
                "Some of the items failed validation checks and were not imported. \
                 Please check the server log for more details."
                    .to_owned(),
            ),
        )
    } else {
        (ImportStatus::Completed, None, None)
    };

    let description = ImportTableDescription {
        import_arn,
        import_status,
        table_arn,
        table_id: Some(table_id),
        file_source: input.file_source,
        input_format: input.input_format,
        table_creation_parameters: input.table_creation_parameters,
        error_count,
        processed_item_count: processed_count,
        imported_item_count: imported_count,
        start_time: Some(start_time),
        end_time: Some(end_time),
        failure_code,
        failure_message,
    };

    serialize_output(&ImportTableOutput {
        import_table_description: description,
    })
}

/// The `ExportTableToPointInTime` work after the enabled check: read every
/// item of the table and write them to a local file.
pub(super) async fn export_table(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: extenddb_core::types::ExportTableToPointInTimeInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;

    let start_time = epoch_seconds();
    let export_format = input.export_format.unwrap_or(ExportFormat::DynamoDbJson);

    let table_name = extract_table_name_from_arn(&input.table_arn)?;

    let key_info = ctx
        .storage
        .table_key_info(&ctx.account_id, &table_name)
        .await
        .map_err(storage_err_to_dynamo)?;

    let table_desc = ctx
        .storage
        .describe_table(
            &ctx.account_id,
            extenddb_core::types::DescribeTableInput {
                table_name: table_name.clone(),
            },
        )
        .await
        .map_err(storage_err_to_dynamo)?;

    // Export files are namespaced per account. The account's subtree has to
    // exist before the output path can be canonicalized and jailed, so create
    // it first; this is idempotent and keeps the first export for a new account
    // from failing on a missing parent directory.
    ensure_account_dirs(&ctx.export_paths, &ctx.account_id)?;

    let output_path = validate_path_parent(
        input
            .resolve_file_path()
            .map_err(|e| DynamoDbError::ValidationException(e.to_owned()))?,
        &ctx.export_paths,
        &ctx.account_id,
    )?;
    // `validate_path_parent` has just required the parent to exist, so this
    // creates a directory only when another process removes it in between.
    if let Some(parent) = output_path.parent() {
        create_private_dir_all(parent).map_err(|_| {
            DynamoDbError::ValidationException("Cannot create output directory".to_owned())
        })?;
    }

    tracing::info!(
        account_id = %ctx.account_id,
        operation = "ExportTableToPointInTime",
        table_name = %table_name,
        resolved_path = %output_path.display(),
        "import/export file access"
    );

    let mut file = create_export_file(&output_path).await?;

    let mut item_count: i64 = 0;
    let max_export_items = ctx.limits.max_export_item_count;
    let mut exclusive_start_key: Option<Item> = None;
    loop {
        let (items, last_key) = ctx
            .storage
            .scan(
                &key_info,
                Some(1000),
                exclusive_start_key.as_ref(),
                None,
                None,
                None,
            )
            .await
            .map_err(storage_err_to_dynamo)?;

        item_count += i64::from(u16::try_from(items.len()).unwrap_or(u16::MAX));

        if u64::try_from(item_count).unwrap_or(u64::MAX) > max_export_items {
            return Err(DynamoDbError::ValidationException(format!(
                "Export item count exceeds maximum ({max_export_items})"
            )));
        }

        for item in &items {
            // One encoding for the export line and the backup data file.
            let line = extenddb_core::backup_format::encode_item_line(item).map_err(|e| {
                tracing::error!(internal_error = %e, "failed to serialize export item");
                DynamoDbError::InternalServerError("Internal server error".to_owned())
            })?;
            tokio::io::AsyncWriteExt::write_all(&mut file, &line)
                .await
                .map_err(|_| {
                    DynamoDbError::ValidationException("Cannot write export file".to_owned())
                })?;
        }

        if last_key.is_none() {
            break;
        }
        exclusive_start_key = last_key;
    }

    let end_time = epoch_seconds();
    let export_arn = format!("{}:export/{}", input.table_arn, uuid::Uuid::new_v4());

    let description = extenddb_core::types::ExportDescription {
        export_arn,
        export_status: extenddb_core::types::ExportStatus::Completed,
        table_arn: input.table_arn,
        table_id: Some(table_desc.table_id),
        export_format,
        item_count,
        billed_size_bytes: 0,
        start_time: Some(start_time),
        end_time: Some(end_time),
        failure_code: None,
        failure_message: None,
    };

    serialize_output(&extenddb_core::types::ExportTableToPointInTimeOutput {
        export_description: description,
    })
}

/// Create the export file, owner-only on Unix because it holds the table's
/// items.
///
/// `create_new` refuses to write when anything already exists at the path, so
/// an export cannot truncate a file it did not create. It also refuses an
/// existing symlink, including a dangling one, rather than following it.
pub(crate) async fn create_export_file(path: &Path) -> Result<tokio::fs::File, DynamoDbError> {
    private_new_file_options().open(path).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::AlreadyExists {
            DynamoDbError::ValidationException(
                "Export file already exists; choose a different FilePath".to_owned(),
            )
        } else {
            DynamoDbError::ValidationException("Cannot create export file".to_owned())
        }
    })
}

fn create_table_input_from_params(tcp: &TableCreationParameters) -> CreateTableInput {
    CreateTableInput {
        table_name: tcp.table_name.clone(),
        attribute_definitions: tcp.attribute_definitions.clone(),
        key_schema: tcp.key_schema.clone(),
        billing_mode: tcp.billing_mode,
        // ImportTable's TableCreationParameters has no TableThroughputMode
        // member; nothing to resolve.
        table_throughput_mode: None,
        provisioned_throughput: tcp.provisioned_throughput.clone(),
        // TableCreationParameters has no table-level WarmThroughput, and an
        // imported index's is cleared the same way. Imported tables and
        // indexes report the defaults.
        global_secondary_indexes: tcp.global_secondary_indexes.clone().map(|gsis| {
            gsis.into_iter()
                .map(|gsi| extenddb_core::types::GsiInput {
                    warm_throughput: None,
                    ..gsi
                })
                .collect()
        }),
        local_secondary_indexes: None,
        vector_indexes: None,
        stream_specification: None,
        sse_specification: None,
        tags: None,
        deletion_protection_enabled: None,
        table_class: None,
        on_demand_throughput: None,
        warm_throughput: None,
    }
}

/// CreateTable's checks on the table an import creates, with the answers
/// ImportTable gives (measured 2026-12-04): a table name of the wrong length
/// has its own sentence, a member constraint names the member under
/// `tableCreationParameters`, and the other refusals are CreateTable's.
fn validate_table_creation_parameters(
    input: &CreateTableInput,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    crate::backup_requests::check_length_first_table_name(
        &input.table_name,
        "tableCreationParameters.tableName",
        (limits.min_table_name_length, limits.max_table_name_length),
    )?;
    validate_create_table(input, limits).map_err(|e| match e {
        // shortcut: prefixes every "' at '", one inside a refused value too;
        // revisit if such a value needs its exact text.
        DynamoDbError::ValidationException(m) if m.contains(" detected: Value '") => {
            DynamoDbError::ValidationException(
                m.replace("' at '", "' at 'tableCreationParameters."),
            )
        }
        other => other,
    })
}

async fn wait_for_table_active(
    ctx: &OperationContext,
    table_name: &str,
) -> Result<(), DynamoDbError> {
    use extenddb_core::types::{DescribeTableInput, TableStatus};

    for _ in 0..120 {
        let desc = ctx
            .storage
            .describe_table(
                &ctx.account_id,
                DescribeTableInput {
                    table_name: table_name.to_owned(),
                },
            )
            .await
            .map_err(storage_err_to_dynamo)?;
        if desc.table_status == TableStatus::Active {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    Err(DynamoDbError::InternalServerError(format!(
        "Table {table_name} did not become ACTIVE within timeout"
    )))
}

fn epoch_seconds() -> f64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs_f64()
}

#[cfg(test)]
mod import_table_tests {
    use super::*;

    /// An imported index's WarmThroughput is not stored, as the table's is
    /// not: a value CreateTable refuses (-7) cannot reach the catalog.
    #[test]
    fn an_imported_gsi_warm_throughput_is_cleared() {
        let tcp: TableCreationParameters = serde_json::from_value(serde_json::json!({
            "TableName": "t",
            "AttributeDefinitions": [
                { "AttributeName": "pk", "AttributeType": "S" },
                { "AttributeName": "g", "AttributeType": "S" }
            ],
            "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": { "ReadCapacityUnits": 5, "WriteCapacityUnits": 5 },
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi",
                "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
                "Projection": { "ProjectionType": "ALL" },
                "ProvisionedThroughput": { "ReadCapacityUnits": 5, "WriteCapacityUnits": 5 },
                "WarmThroughput": { "ReadUnitsPerSecond": -7, "WriteUnitsPerSecond": 0 }
            }]
        }))
        .expect("parameters");
        let input = create_table_input_from_params(&tcp);
        assert_eq!(input.warm_throughput, None);
        let gsis = input.global_secondary_indexes.expect("the index is kept");
        assert_eq!(gsis.len(), 1);
        assert_eq!(gsis[0].index_name, "gsi");
        assert_eq!(gsis[0].warm_throughput, None);
        assert!(gsis[0].provisioned_throughput.is_some());
    }

    fn checked(tcp: serde_json::Value) -> Result<(), DynamoDbError> {
        let tcp: TableCreationParameters = serde_json::from_value(tcp).expect("parameters");
        validate_table_creation_parameters(
            &create_table_input_from_params(&tcp),
            &LimitsConfig::default(),
        )
    }

    fn refusal(tcp: serde_json::Value) -> String {
        match checked(tcp) {
            Err(DynamoDbError::ValidationException(m)) => m,
            other => panic!("expected ValidationException, got {other:?}"),
        }
    }

    /// The answers of ImportTable, measured on 2026-12-04.
    #[test]
    fn the_creation_parameters_get_create_tables_checks_in_import_words() {
        let on_demand = |name: &str, gsis: serde_json::Value| {
            serde_json::json!({
                "TableName": name,
                "AttributeDefinitions": [
                    { "AttributeName": "pk", "AttributeType": "S" },
                    { "AttributeName": "g", "AttributeType": "S" }
                ],
                "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
                "BillingMode": "PAY_PER_REQUEST",
                "GlobalSecondaryIndexes": gsis
            })
        };
        let index = |name: &str| {
            serde_json::json!({
                "IndexName": name,
                "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
                "Projection": { "ProjectionType": "ALL" }
            })
        };
        let length = "TableName must be at least 3 characters long and at most 255 \
                      characters long";
        for name in [String::new(), "ab".to_owned(), "a".repeat(256)] {
            assert_eq!(
                refusal(on_demand(&name, serde_json::json!([index("gsi1")]))),
                length
            );
        }
        assert_eq!(
            refusal(on_demand("ok-table", serde_json::json!([index("ab")]))),
            "1 validation error detected: Value 'ab' at \
             'tableCreationParameters.globalSecondaryIndexes.1.member.indexName' failed to \
             satisfy constraint: Member must have length greater than or equal to 3"
        );
        assert_eq!(
            refusal(on_demand(
                "ok-table",
                serde_json::json!([index("gsi1"), index("gsi1")])
            )),
            "One or more parameter values were invalid: Duplicate index name: gsi1"
        );
        assert!(checked(on_demand("ok-table", serde_json::json!([index("gsi1")]))).is_ok());
    }
}
