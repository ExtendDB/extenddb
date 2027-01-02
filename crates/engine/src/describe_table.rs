// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{DescribeTableInput, DescribeTableOutput, TableDescription};
use extenddb_core::validation::validate_table_name;

use crate::OperationContext;
use crate::create_table::storage_err_to_dynamo;
use crate::serialize_output;

pub async fn handle_describe_table(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: DescribeTableInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;

    validate_table_name(&input.table_name, &ctx.limits)?;

    let mut table_desc = ctx
        .storage
        .describe_table(&ctx.account_id, input)
        .await
        .map_err(storage_err_to_dynamo)?;

    // A backend must not tell a client an index is ready while it is still being
    // populated; the first search would silently undercount.
    table_desc.validate_vector_index_readiness()?;

    // Includes the RestoreSummary lifetime (dropped once not CREATING).
    table_desc.prepare_for_response();
    describe_output(table_desc)
}

/// The `DescribeTable` answer for a description that `prepare_for_response`
/// has run on, so it carries a `RestoreSummary` only while a restore creates
/// the table.
fn describe_output(table_desc: TableDescription) -> Result<Value, DynamoDbError> {
    let restoring = table_desc.restore_summary.is_some();
    let mut out = serialize_output(&DescribeTableOutput { table: table_desc })?;
    if restoring {
        remove_index_status(&mut out, "/Table/GlobalSecondaryIndexes");
        remove_index_status(&mut out, "/Table/VectorIndexes");
    }
    Ok(out)
}

/// Remove `IndexStatus` from each index of the array at `pointer`. The
/// service sends none for the GSIs and vector indexes in the
/// `RestoreTableFromBackup` answer, and none for them in `DescribeTable`
/// while the restore target is CREATING (vector indexes measured in us-east-1
/// on 2026-12-12, GSIs on 2026-12-09 and 2026-12-29).
pub(crate) fn remove_index_status(out: &mut Value, pointer: &str) {
    if let Some(indexes) = out.pointer_mut(pointer).and_then(Value::as_array_mut) {
        for index in indexes.iter_mut().filter_map(Value::as_object_mut) {
            index.remove("IndexStatus");
        }
    }
}

#[cfg(test)]
mod tests {
    use extenddb_core::types::{
        GsiDescription, IndexStatus, KeySchemaElement, KeyType, Projection, ProjectionType,
        RestoreSummary, TableStatus,
    };
    use serde_json::json;

    use super::*;
    use crate::index_helpers::tests::description;

    fn table(
        status: TableStatus,
        index: IndexStatus,
        gsi: IndexStatus,
        restore: bool,
    ) -> TableDescription {
        TableDescription {
            table_name: "t".to_owned(),
            table_status: status,
            global_secondary_indexes: Some(vec![GsiDescription {
                index_name: "g1".to_owned(),
                key_schema: vec![KeySchemaElement {
                    attribute_name: "g".to_owned(),
                    key_type: KeyType::Hash,
                }],
                projection: Projection {
                    projection_type: ProjectionType::All,
                    non_key_attributes: None,
                },
                index_status: serde_json::to_value(gsi)
                    .unwrap()
                    .as_str()
                    .unwrap()
                    .to_owned(),
                provisioned_throughput: None,
                index_size_bytes: 0,
                item_count: 0,
                index_arn: String::new(),
                warm_throughput: None,
                warm_throughput_record: None,
            }]),
            vector_indexes: Some(vec![description(index, None)]),
            restore_summary: restore.then(|| RestoreSummary {
                source_backup_arn: Some("arn".to_owned()),
                source_table_arn: Some("arn".to_owned()),
                restore_date_time: 1.0,
                restore_in_progress: true,
            }),
            ..Default::default()
        }
    }

    /// The `IndexStatus` of a GSI and of a vector index in `DescribeTable`, as
    /// the service reports it (vector index measured in us-east-1 on
    /// 2026-12-12, GSI on 2026-12-29): none while a restore creates the table,
    /// CREATING while `CreateTable` creates it, and ACTIVE once the table is
    /// ACTIVE.
    #[test]
    fn a_restore_targets_indexes_have_no_status_until_the_table_is_active() {
        use IndexStatus::{Active, Creating};
        // The GSI row with Active under a CREATING restore target is what
        // SQLite, PostgreSQL and Cassandra answer.
        let cases = [
            (TableStatus::Creating, Creating, Creating, true, None),
            (TableStatus::Creating, Creating, Active, true, None),
            (
                TableStatus::Creating,
                Creating,
                Creating,
                false,
                Some("CREATING"),
            ),
            (TableStatus::Active, Active, Active, true, Some("ACTIVE")),
            (TableStatus::Active, Active, Active, false, Some("ACTIVE")),
        ];
        for (status, index, gsi_status, restore, expected) in cases {
            let mut desc = table(status, index, gsi_status, restore);
            desc.prepare_for_response();
            let out = describe_output(desc).unwrap();
            let gsi = &out["Table"]["GlobalSecondaryIndexes"][0];
            let vix = &out["Table"]["VectorIndexes"][0];
            assert_eq!(gsi["IndexName"], "g1", "{out}");
            assert_eq!(vix["IndexName"], "vidx", "{out}");
            let expected = expected.map(|s| json!(s));
            assert_eq!(gsi.get("IndexStatus"), expected.as_ref(), "{out}");
            assert_eq!(vix.get("IndexStatus"), expected.as_ref(), "{out}");
        }
    }
}
