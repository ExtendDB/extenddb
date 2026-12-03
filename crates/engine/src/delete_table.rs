// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{DeleteTableInput, DeleteTableOutput, TableDescription, TableStatus};
use extenddb_core::validation::validate_table_name;

use crate::OperationContext;
use crate::create_table::storage_err_to_dynamo;
use crate::serialize_output;

pub async fn handle_delete_table(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: DeleteTableInput = serde_json::from_value(body).map_err(crate::deserialize_error)?;

    validate_table_name(&input.table_name, &ctx.limits)?;

    let table_name = input.table_name.clone();
    let table_desc = ctx
        .storage
        .delete_table(&ctx.account_id, input)
        .await
        .map_err(storage_err_to_dynamo)?;

    // Drop the cached TableKeyInfo so subsequent requests see the deletion
    // (or get a fresh negative-cache entry) immediately.
    ctx.auth_cache
        .invalidate_table_key_info(&ctx.account_id, &table_name)
        .await;

    // The deleted table's tags rows are gone; if a table with the same name
    // is recreated, ABAC must not see the prior tag map.
    let arn = format!(
        "arn:aws:dynamodb:{}:{}:table/{}",
        ctx.region, ctx.account_id, table_name
    );
    ctx.auth_cache.invalidate_resource_tags(&arn).await;

    let mut table_description = deleting_description(table_desc);
    // The service sends no LastIncreaseDateTime in this response, also after
    // a raise that DescribeTable reports (measured in us-east-1 on 2026-11-19).
    table_description.provisioned_throughput.last_increase_date_time = None;
    let output = DeleteTableOutput { table_description };
    serialize_output(&output)
}

/// The answer describes the table as DELETING whatever the backend read before
/// it deleted (Cassandra reported ACTIVE).
fn deleting_description(mut desc: TableDescription) -> TableDescription {
    desc.table_status = TableStatus::Deleting;
    desc.prepare_for_response();
    desc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_description_read_before_the_delete_answers_as_deleting() {
        let read_before_delete = TableDescription {
            table_name: "t".to_owned(),
            table_status: TableStatus::Active,
            creation_date_time: Some(1_700_000_000.0),
            ..Default::default()
        };
        let answer = deleting_description(read_before_delete);
        assert_eq!(answer.table_status, TableStatus::Deleting);
        assert_eq!(
            answer.creation_date_time, None,
            "a DELETING answer has no CreationDateTime"
        );
    }
}
