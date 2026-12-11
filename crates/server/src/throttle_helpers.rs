// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Throttle integration helpers for the server layer.
//!
//! Bridges the `ThrottleManager` (in `extenddb_core::throttle`) with the server's
//! request handling: classifying operations, extracting throughput from
//! responses, and managing bucket lifecycle.

use crate::leading_keys::{NumberForm, hash_attr, pk_from_map};
use extenddb_core::throttle::ThrottleManager;
use extenddb_core::types::{ScalarAttributeType, TableKeyInfo};
use serde_json::Value;

/// Convert a `TableDescription` to a `TableThroughput` for throttle registration.
pub(crate) fn table_description_to_throughput(
    desc: &extenddb_core::types::TableDescription,
) -> extenddb_core::throttle::TableThroughput {
    let is_on_demand = desc
        .billing_mode_summary
        .as_ref()
        .is_some_and(|bms| bms.billing_mode == extenddb_core::types::BillingMode::PayPerRequest);
    if is_on_demand {
        extenddb_core::throttle::TableThroughput::on_demand()
    } else {
        extenddb_core::throttle::TableThroughput::provisioned(
            desc.provisioned_throughput.read_capacity_units,
            desc.provisioned_throughput.write_capacity_units,
        )
    }
}

/// Classify a `DynamoDB` operation as read, write, or control-plane.
///
/// Returns `(is_read, is_write)`. Control-plane operations (`CreateTable`,
/// `DeleteTable`, etc.) return `(false, false)` and are not throttled.
/// Batch and transact operations are classified by their dominant type.
pub(crate) fn classify_data_operation(operation: &str) -> (bool, bool) {
    match operation {
        "GetItem" | "Query" | "Scan" | "BatchGetItem" | "TransactGetItems" => (true, false),
        "PutItem" | "DeleteItem" | "UpdateItem" | "BatchWriteItem" | "TransactWriteItems" => {
            (false, true)
        }
        _ => (false, false),
    }
}

#[cfg(test)]
mod tests;

/// Update throttle buckets after a successful table lifecycle operation.
///
/// - `CreateTable` / `DescribeTable`: registers the table's throughput.
/// - `UpdateTable`: updates the table's throughput.
/// - `DeleteTable`: removes the table's buckets.
///
/// Extracts throughput from the response body's `TableDescription` to avoid
/// an extra database round-trip.
pub(crate) fn update_throttle_buckets(
    throttle: &ThrottleManager,
    operation: &str,
    account_id: &str,
    table_name: Option<&str>,
    body: &Value,
) {
    let Some(tn) = table_name else { return };
    match operation {
        "CreateTable" | "UpdateTable" | "DescribeTable" => {
            if let Some(throughput) = extract_throughput_from_response(body) {
                throttle.register_table(account_id, tn, throughput);
            }
        }
        "DeleteTable" => {
            throttle.remove_table(account_id, tn);
        }
        _ => {}
    }
}

/// Extract table throughput configuration from a `CreateTable`/`UpdateTable`/
/// `DescribeTable` response body.
fn extract_throughput_from_response(
    body: &Value,
) -> Option<extenddb_core::throttle::TableThroughput> {
    let desc = body.get("TableDescription").or_else(|| body.get("Table"))?;

    // Check billing mode.
    let is_on_demand = desc
        .get("BillingModeSummary")
        .and_then(|bms| bms.get("BillingMode"))
        .and_then(|bm| bm.as_str())
        .is_some_and(|bm| bm == "PAY_PER_REQUEST");

    if is_on_demand {
        return Some(extenddb_core::throttle::TableThroughput::on_demand());
    }

    let pt = desc.get("ProvisionedThroughput")?;
    let rcu = pt.get("ReadCapacityUnits")?.as_i64()?;
    let wcu = pt.get("WriteCapacityUnits")?.as_i64()?;
    Some(extenddb_core::throttle::TableThroughput::provisioned(
        rcu, wcu,
    ))
}

/// Extract the partition key value from a request body for per-partition throttling.
///
/// For item-level operations (`GetItem`, `PutItem`, `DeleteItem`, `UpdateItem`),
/// reads the attribute that `key_info` names as the partition key from `Key`
/// or `Item`, in the form `dynamodb:LeadingKeys` uses, so `10`, `10.0` and
/// `1E1` name one partition. Returns `None` for batch, transact, query, scan,
/// and control-plane operations, when the table or the value is unknown, and
/// when the key attributes do not match the key schema's names and types, so
/// the engine's ValidationException answers that request, not a throttle.
pub(crate) fn extract_partition_value(
    input: &Value,
    operation: &str,
    key_info: Option<&TableKeyInfo>,
) -> Option<String> {
    let map = match operation {
        "GetItem" | "DeleteItem" | "UpdateItem" => input.get("Key")?,
        "PutItem" => input.get("Item")?,
        _ => return None,
    };
    let key_info = key_info?;
    let members = map.as_object()?;
    // A JSON copy of the core crate's `validate_key_shape_only`
    // (`validate_item_keys` for PutItem): the throttle runs before the engine
    // parses the body.
    let schema_matches = key_info.key_schema.iter().all(|e| {
        let declared = key_info
            .attribute_definitions
            .iter()
            .find(|d| d.attribute_name == e.attribute_name);
        let tag = match declared.map(|d| d.attribute_type) {
            Some(ScalarAttributeType::S) => "S",
            Some(ScalarAttributeType::N) => "N",
            Some(ScalarAttributeType::B) => "B",
            None => return false,
        };
        members
            .get(&e.attribute_name)
            .and_then(Value::as_object)
            .is_some_and(|v| v.len() == 1 && v.contains_key(tag))
    });
    if !schema_matches || (operation != "PutItem" && members.len() != key_info.key_schema.len()) {
        return None;
    }
    pk_from_map(
        map,
        hash_attr(&key_info.key_schema)?,
        NumberForm::Normalized,
    )
}
