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
use extenddb_core::types::{
    CreateTableInput, ExportFormat, ImportStatus, ImportTableDescription, ImportTableInput,
    ImportTableOutput, Item, TableCreationParameters,
};
use extenddb_core::validation::number::operations::{ImportRowFault, import_row};
use extenddb_core::validation::{
    validate_attribute_name_sizes, validate_item_keys, validate_item_nesting_depth,
    validate_item_size, validate_key_sizes,
};

mod creation_parameters;
use creation_parameters::validate_table_creation_parameters;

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

    log_file_access(
        &ctx.account_id,
        "ImportTable",
        &tcp.table_name,
        &source_path,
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

    crate::table_limits::enforce_create_table(ctx, &create_input, true).await?;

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
        .map_err(after_create)?;

    // Read items using spawn_blocking to avoid blocking the async runtime.
    let format = input.input_format;
    let format_options = input.input_format_options.clone();
    let max_items = ctx.limits.max_import_item_count;
    let read = tokio::task::spawn_blocking(move || {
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

    // The line the reader could not read follows the items before it, so a
    // file that ends earlier at a value that is not a number never reaches
    // it, as on the service.
    let rows = read.items.into_iter().map(Ok).chain(read.unread.map(Err));
    for row in rows {
        processed_count += 1;
        let item = match row {
            Ok(item) => item,
            Err((line, fault)) => {
                tracing::warn!(
                    import_arn = ?import_arn,
                    table_name = ?table_name,
                    line,
                    error = fault,
                    "import: a line cannot be read; the rest of the file is not imported"
                );
                error_count += 1;
                break;
            }
        };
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
            .map_err(after_create)?;
        imported_count += 1;
    }

    let end_time = epoch_seconds();

    // An import that refused any row is FAILED with `ItemValidationError`,
    // and the rows it accepted stay in the table (measured 2026-11-03 with
    // number rows, 2026-11-11 with a row whose key has the wrong type, and
    // 2026-11-22 with lines the import cannot read).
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

    log_file_access(
        &ctx.account_id,
        "ExportTableToPointInTime",
        &table_name,
        &output_path,
    );

    let mut file = create_export_file(&output_path).await?;

    // The file at `output_path` is this export's own: `create_new` made it.
    // `write_export_file` answers once every line is flushed and synced, and
    // on any error or a dropped future removes the file while `output_path`
    // still names it.
    let item_count = crate::export_file::write_export_file(
        &mut file,
        &output_path,
        ctx.limits.max_export_item_count,
        |exclusive_start_key: Option<Item>| {
            let (storage, key_info) = (&ctx.storage, &key_info);
            async move {
                // An export reflects every write acknowledged before the
                // export time, so its pages are read consistent; a backend
                // that serves eventually consistent reads from a replica must
                // not serve these from it.
                storage
                    .scan(
                        key_info,
                        Some(1000),
                        exclusive_start_key.as_ref(),
                        None,
                        None,
                        None,
                        extenddb_storage::ReadOptions::new(true),
                    )
                    .await
                    .map_err(storage_err_to_dynamo)
            }
        },
    )
    .await?;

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
            .map_err(after_create)?;
        if desc.table_status == TableStatus::Active {
            return Ok(());
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    Err(DynamoDbError::InternalServerError(format!(
        "Table {table_name} did not become ACTIVE within timeout"
    )))
}

/// The answer to a storage error after the import created its table. The
/// request has written, so a `Transient` error answers 500, not 503.
fn after_create(error: extenddb_storage::error::StorageError) -> DynamoDbError {
    storage_err_to_dynamo(extenddb_storage::error::written(error))
}

/// Log the file an import reads or an export writes. The table name and the
/// path are Debug fields, which escape control characters, so a value that
/// holds a line break or a terminal escape sequence stays inside this one log
/// line. Both come from the request. Through the server only the path can hold
/// control characters, since the server checks the table name before the
/// handler runs (#830). The escape of the table name covers a caller that
/// reaches the handler without that check.
fn log_file_access(account_id: &str, operation: &str, table_name: &str, path: &Path) {
    tracing::info!(
        account_id = %account_id,
        operation,
        table_name = ?table_name,
        resolved_path = ?path,
        "import/export file access"
    );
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

    /// After the import created its table, a fault that would answer 503
    /// answers 500: the table exists, so a retry finds a different state.
    #[test]
    fn a_fault_after_the_create_is_an_internal_server_error() {
        use extenddb_storage::error::StorageError;
        for error in [
            StorageError::Transient("t".to_owned()),
            StorageError::Connection("c".to_owned()),
            StorageError::SnapshotExpired("s".to_owned()),
        ] {
            let what = format!("{error:?}");
            let err = after_create(error);
            assert!(
                matches!(err, DynamoDbError::InternalServerError(_)),
                "{what} answered {err:?}"
            );
        }
    }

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
}

#[cfg(test)]
mod file_access_log_tests {
    use std::sync::{Arc, Mutex};

    use serde_json::json;
    use tracing::instrument::WithSubscriber;

    use crate::{handle_create_table, handle_export_table, handle_import_table};

    #[derive(Clone, Default)]
    struct Capture(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Capture {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("capture lock").extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// A line feed, a forged log line, a carriage return and escape sequences.
    const FORGED: &str = "x\n2026-10-31T23:59:59.000000Z  INFO forged line\r\n\x1b[31mred\x1b[0m";

    /// The answer of `request` and what it logs, in the text format `serve`
    /// uses, without colours.
    async fn logged<F: std::future::Future>(request: F) -> (F::Output, String) {
        let capture = Capture::default();
        let writer = capture.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        let answer = request.with_subscriber(subscriber).await;
        let log = String::from_utf8(capture.0.lock().expect("capture lock").clone());
        (answer, log.expect("a UTF-8 log"))
    }

    /// The access record of `log`. A field logged with Display would end the
    /// record at the forged line feed, and the forged line, the carriage
    /// return and the escapes would reach the log.
    fn access_record(log: &str) -> &str {
        assert!(!log.contains('\r') && !log.contains('\x1b'), "{log:?}");
        let forged: Vec<&str> = log.lines().filter(|l| l.contains("forged line")).collect();
        assert_eq!(forged.len(), 1, "the lines with the forged text: {log:?}");
        assert!(forged[0].contains("import/export file access"), "{log:?}");
        forged[0]
    }

    /// `ImportTable` logs the table name and the path of the request.
    #[tokio::test]
    async fn the_import_handler_keeps_its_access_record_on_one_line() {
        let dir = tempfile::TempDir::new().expect("a scratch directory");
        let mut ctx = crate::test_context::catalog_context(&dir).await;
        let root = dir
            .path()
            .canonicalize()
            .expect("the scratch path")
            .join("imports");
        let file = root.join(&*ctx.account_id).join(format!("{FORGED}.json"));
        std::fs::create_dir_all(file.parent().expect("a parent")).expect("the account directory");
        std::fs::write(&file, "").expect("the import file");
        ctx.import_paths = Arc::from(vec![Arc::new(root)]);
        let request = json!({
            "FileSource": {"Path": file.display().to_string()},
            "InputFormat": "DYNAMODB_JSON",
            "TableCreationParameters": {
                "TableName": "orders",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }
        });
        let (_, log) = logged(handle_import_table(request, &ctx)).await;
        let record = access_record(&log);
        assert!(record.contains(r#"table_name="orders""#), "{record}");
        assert!(record.contains(r"/x\n2026-10-31"), "{record}");
    }

    /// `ExportTableToPointInTime` logs the path of the request.
    #[tokio::test]
    async fn the_export_handler_keeps_its_access_record_on_one_line() {
        let dir = tempfile::TempDir::new().expect("a scratch directory");
        let mut ctx = crate::test_context::catalog_context(&dir).await;
        let root = dir
            .path()
            .canonicalize()
            .expect("the scratch path")
            .join("exports");
        std::fs::create_dir(&root).expect("the export root");
        ctx.export_paths = Arc::from(vec![Arc::new(root.clone())]);
        handle_create_table(
            json!({
                "TableName": "orders",
                "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
                "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
                "BillingMode": "PAY_PER_REQUEST"
            }),
            &ctx,
        )
        .await
        .expect("CreateTable");
        let file = root.join(&*ctx.account_id).join(format!("{FORGED}.json"));
        let request = json!({
            "TableArn": format!("arn:aws:dynamodb:{}:{}:table/orders", ctx.region, ctx.account_id),
            "FilePath": file.display().to_string(),
        });
        let (answer, log) = logged(handle_export_table(request, &ctx)).await;
        answer.expect("ExportTableToPointInTime");
        let record = access_record(&log);
        assert!(record.contains(r#"table_name="orders""#), "{record}");
        assert!(record.contains(r"/x\n2026-10-31"), "{record}");
    }
}
