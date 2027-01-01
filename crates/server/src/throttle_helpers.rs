// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Throttle integration helpers for the server layer.
//!
//! Bridges the `ThrottleManager` (in `extenddb_core::throttle`) with the server's
//! request handling: classifying operations, extracting throughput from
//! responses, and managing bucket lifecycle.

use crate::leading_keys::{NumberForm, hash_attr, pk_from_map};
use extenddb_core::error::DynamoDbError;
use extenddb_core::throttle::ThrottleManager;
use extenddb_core::types::{ScalarAttributeType, TableKeyInfo};
use serde_json::Value;

mod index;
#[cfg(test)]
mod index_tests;

pub(crate) use index::{
    extract_index_name, extract_index_throughputs_from_response,
    table_description_to_index_throughputs,
};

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
/// - `CreateTable` / `DescribeTable`: registers the table's throughput and
///   its provisioned global secondary indexes.
/// - `UpdateTable`: updates the table's throughput and replaces the index
///   set, so an index the update created gets buckets and one it deleted
///   stops holding back writes.
/// - `DeleteTable`: removes the table's buckets and its indexes'.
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
            if let Some(indexes) = extract_index_throughputs_from_response(body) {
                throttle.register_indexes(account_id, tn, indexes);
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

/// Record the throttle events of a batch whose entries a backend throttled.
///
/// A backend throttle that leaves requests or keys unprocessed returns a 200
/// that the server's own bucket never saw. CloudWatch counts the throttled
/// entries of a batch as read or write throttle events (one per request of a
/// `BatchWriteItem`; for a `BatchGetItem`, one per started 16 throttled keys
/// of a table), and counts the batch in `ThrottledRequests` only when every
/// entry was throttled, which answers the throttle error
/// (`record_error_metrics` counts that one). So this records one data point
/// per table in `throttled_tables` (`DispatchMetrics::throttled_tables` on a
/// 200, what `extenddb_engine::dispatch_with_throttle_events` kept for the
/// error), with the table's events as its value, and the account and the
/// table as the dimensions the bucket's own records carry. The response's
/// `UnprocessedItems` is no throttle count: it also holds requests deferred
/// for a transient, conflict or connection failure.
pub(crate) fn record_partial_batch_throttle(
    metrics: &extenddb_core::metrics::MetricsCollector,
    account_id: &str,
    operation: &str,
    throttled_tables: &std::collections::BTreeMap<String, u32>,
) {
    use extenddb_core::metrics::MetricName;
    let event = match operation {
        "BatchGetItem" => MetricName::ReadThrottleEvents,
        "BatchWriteItem" => MetricName::WriteThrottleEvents,
        _ => return,
    };
    for (table, entries) in throttled_tables {
        metrics.record(
            event,
            f64::from(*entries),
            Some(account_id),
            Some(table),
            None,
            Some(operation),
        );
    }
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

/// The throttle error the service sends for a refusal by `cause` on a table
/// billed as the cause says, naming `resource_arn` as the throttled resource:
/// the table ARN, or the index ARN for an [`ThrottleCause::Index`] cause.
///
/// Measured against the service (2026-10-20 and 2026-10-24, two Regions): a
/// provisioned table's own capacity gives `ProvisionedThroughputExceededException`
/// with `Table{Read|Write}ProvisionedThroughputExceeded` on every read and
/// write operation; a hot partition key on an on-demand table gives
/// `ThrottlingException` with `Table{Read|Write}KeyRangeThroughputExceeded`
/// on a write and on a `GetItem`, `BatchGetItem` or `TransactGetItems` read
/// (the reads measured 2026-12-05), and no reasons list on a `Query`. The
/// server reads a key only from the `Key` or `Item` of `GetItem`, `PutItem`,
/// `UpdateItem` and `DeleteItem`. It never checks a `Query` or `Scan` against
/// a key's bucket, so a hot-key `Query` is not refused here. A hot key on a
/// provisioned table was captured once on 2026-10-20 (a `BatchWriteItem`):
/// the provisioned class, the table message and
/// `TableWriteKeyRangeThroughputExceeded`; the read form follows the
/// documented grammar. A provisioned global secondary index past its own
/// capacity (2026-10-24 and 2026-10-25: 648 index reads, 104 `BatchWriteItem`
/// and 5,876 `PutItem`, `UpdateItem` and single-item `TransactWriteItems`)
/// gives the provisioned class with the index
/// ARN as the resource: a `Query` or `Scan` naming the index carries the
/// table message and `IndexReadProvisionedThroughputExceeded`; a base-table
/// write carries the index message and
/// `IndexWriteProvisionedThroughputExceeded`. Documented in the API Reference
/// (ThrottlingReason, PutItem Errors; read 2026-10-20) and not produced by
/// the probes: an on-demand table past its default ceiling and the account
/// aggregate carry `Table{Read|Write}AccountLimitExceeded`, on
/// `ThrottlingException` and `RequestLimitExceeded` respectively.
pub(crate) fn throttle_error(
    cause: &extenddb_core::throttle::ThrottleCause,
    read: bool,
    resource_arn: &str,
) -> DynamoDbError {
    use extenddb_core::error::{
        INDEX_WRITE_PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
        PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE, REQUEST_LIMIT_EXCEEDED_MESSAGE,
        THROTTLING_EXCEPTION_MESSAGE, ThrottlingReason,
    };
    use extenddb_core::throttle::ThrottleCause;
    let op = if read { "Read" } else { "Write" };
    let reason = |scope: &str, limit: &str| {
        vec![ThrottlingReason {
            reason: format!("{scope}{op}{limit}"),
            resource: resource_arn.to_owned(),
        }]
    };
    match cause {
        ThrottleCause::Table { on_demand: false } => {
            DynamoDbError::provisioned_throughput_exceeded(
                PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
                reason("Table", "ProvisionedThroughputExceeded"),
            )
        }
        // An index read carries the table message; an index write carries
        // its own, with no trailing period.
        ThrottleCause::Index { .. } if read => DynamoDbError::provisioned_throughput_exceeded(
            PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
            reason("Index", "ProvisionedThroughputExceeded"),
        ),
        ThrottleCause::Index { .. } => DynamoDbError::provisioned_throughput_exceeded(
            INDEX_WRITE_PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
            reason("Index", "ProvisionedThroughputExceeded"),
        ),
        ThrottleCause::Partition { on_demand: false } => {
            DynamoDbError::provisioned_throughput_exceeded(
                PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
                reason("Table", "KeyRangeThroughputExceeded"),
            )
        }
        ThrottleCause::Partition { on_demand: true } => DynamoDbError::throttling(
            THROTTLING_EXCEPTION_MESSAGE,
            reason("Table", "KeyRangeThroughputExceeded"),
        ),
        ThrottleCause::Table { on_demand: true } => DynamoDbError::throttling(
            THROTTLING_EXCEPTION_MESSAGE,
            reason("Table", "AccountLimitExceeded"),
        ),
        ThrottleCause::Account => DynamoDbError::request_limit_exceeded(
            REQUEST_LIMIT_EXCEEDED_MESSAGE,
            reason("Table", "AccountLimitExceeded"),
        ),
    }
}

#[cfg(test)]
mod throttle_error_tests {
    use extenddb_core::error::{
        DynamoDbError, PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE, REQUEST_LIMIT_EXCEEDED_MESSAGE,
        THROTTLING_EXCEPTION_MESSAGE,
    };
    use extenddb_core::throttle::ThrottleCause;

    use super::throttle_error;

    const ARN: &str = "arn:aws:dynamodb:us-east-1:123456789012:table/T";

    fn parts(err: &DynamoDbError) -> (&'static str, String, Vec<(String, String)>) {
        let class = match err {
            DynamoDbError::ProvisionedThroughputExceededException { .. } => "provisioned",
            DynamoDbError::ThrottlingException { .. } => "throttling",
            DynamoDbError::RequestLimitExceeded { .. } => "request-limit",
            other => panic!("not a throttle error: {other:?}"),
        };
        let reasons = err
            .throttling_reasons()
            .expect("throttle error")
            .iter()
            .map(|r| (r.reason.clone(), r.resource.clone()))
            .collect();
        (class, err.message().to_owned(), reasons)
    }

    /// Every arm of `throttle_error`, both directions: the error class, the
    /// message, the reason and the resource.
    #[test]
    fn maps_every_cause_and_direction() {
        let table = |on_demand| ThrottleCause::Table { on_demand };
        let one = |limit: &str| vec![(limit.to_owned(), ARN.to_owned())];
        // (cause, read, class, message, reasons)
        type Case = (
            ThrottleCause,
            bool,
            &'static str,
            &'static str,
            Vec<(String, String)>,
        );
        let cases: Vec<Case> = vec![
            (
                table(false),
                true,
                "provisioned",
                PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
                one("TableReadProvisionedThroughputExceeded"),
            ),
            (
                table(false),
                false,
                "provisioned",
                PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
                one("TableWriteProvisionedThroughputExceeded"),
            ),
            (
                ThrottleCause::Partition { on_demand: false },
                true,
                "provisioned",
                PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
                one("TableReadKeyRangeThroughputExceeded"),
            ),
            (
                ThrottleCause::Partition { on_demand: false },
                false,
                "provisioned",
                PROVISIONED_THROUGHPUT_EXCEEDED_MESSAGE,
                one("TableWriteKeyRangeThroughputExceeded"),
            ),
            (
                ThrottleCause::Partition { on_demand: true },
                true,
                "throttling",
                THROTTLING_EXCEPTION_MESSAGE,
                one("TableReadKeyRangeThroughputExceeded"),
            ),
            (
                ThrottleCause::Partition { on_demand: true },
                false,
                "throttling",
                THROTTLING_EXCEPTION_MESSAGE,
                one("TableWriteKeyRangeThroughputExceeded"),
            ),
            (
                table(true),
                true,
                "throttling",
                THROTTLING_EXCEPTION_MESSAGE,
                one("TableReadAccountLimitExceeded"),
            ),
            (
                table(true),
                false,
                "throttling",
                THROTTLING_EXCEPTION_MESSAGE,
                one("TableWriteAccountLimitExceeded"),
            ),
            (
                ThrottleCause::Account,
                true,
                "request-limit",
                REQUEST_LIMIT_EXCEEDED_MESSAGE,
                one("TableReadAccountLimitExceeded"),
            ),
            (
                ThrottleCause::Account,
                false,
                "request-limit",
                REQUEST_LIMIT_EXCEEDED_MESSAGE,
                one("TableWriteAccountLimitExceeded"),
            ),
        ];
        for (cause, read, class, message, reasons) in cases {
            let err = throttle_error(&cause, read, ARN);
            assert_eq!(
                parts(&err),
                (class, message.to_owned(), reasons),
                "{cause:?} read={read}"
            );
            assert_eq!(err.status_code(), 400);
        }
    }
}

/// The sum and the number of data points of `metric` for `account_id` and
/// `table`, or for every table of the account with `None`.
#[cfg(test)]
pub(crate) fn points(
    c: &extenddb_core::metrics::MetricsCollector,
    account_id: &str,
    metric: extenddb_core::metrics::MetricName,
    table: Option<&str>,
) -> (f64, u64) {
    c.query(&extenddb_core::metrics::MetricsQuery {
        account_id: Some(account_id.to_owned()),
        table_name: table.map(str::to_owned),
        metric: Some(metric),
        window: Some(extenddb_core::metrics::TimeWindow::AllTime),
        ..Default::default()
    })
    .iter()
    .fold((0.0, 0), |(sum, count), s| (sum + s.sum, count + s.count))
}

#[cfg(test)]
mod partial_batch_throttle_tests {
    use std::collections::BTreeMap;

    use extenddb_core::metrics::{MetricName, MetricsCollector};

    use super::{points, record_partial_batch_throttle};

    const ACCOUNT: &str = "111111111111";

    /// A batch's throttle events are recorded as read or write throttle
    /// events, and a partly served batch is left out of `ThrottledRequests`.
    /// Each row: the operation, the throttle events per table, and the read
    /// and write events expected per table as (sum, data points), one point
    /// per table carrying its events.
    #[test]
    fn a_partial_batch_records_one_throttle_event_point_per_table() {
        type Events<'a> = &'a [(&'a str, (f64, u64))];
        type Row<'a> = (&'a str, &'a [(&'a str, u32)], Events<'a>, Events<'a>);
        let rows: [Row; 4] = [
            (
                "BatchGetItem",
                &[("T", 3), ("U", 1)],
                &[("T", (3.0, 1)), ("U", (1.0, 1))],
                &[],
            ),
            ("BatchWriteItem", &[("T", 25)], &[], &[("T", (25.0, 1))]),
            ("BatchGetItem", &[], &[], &[]),
            ("GetItem", &[("T", 1)], &[], &[]),
        ];
        for (operation, throttled, reads, writes) in rows {
            let c = MetricsCollector::new();
            let throttled: BTreeMap<String, u32> = throttled
                .iter()
                .map(|(t, n)| ((*t).to_owned(), *n))
                .collect();
            record_partial_batch_throttle(&c, ACCOUNT, operation, &throttled);
            let row = format!("{operation} {throttled:?}");
            assert_eq!(
                points(&c, ACCOUNT, MetricName::ThrottledRequests, None),
                (0.0, 0),
                "{row}"
            );
            for (metric, expected) in [
                (MetricName::ReadThrottleEvents, reads),
                (MetricName::WriteThrottleEvents, writes),
            ] {
                let total = expected
                    .iter()
                    .fold((0.0, 0), |(sum, count), (_, (s, n))| (sum + s, count + n));
                assert_eq!(points(&c, ACCOUNT, metric, None), total, "{row} {metric:?}");
                for (table, sum_and_points) in expected {
                    assert_eq!(
                        points(&c, ACCOUNT, metric, Some(table)),
                        *sum_and_points,
                        "{row} {metric:?} {table}"
                    );
                }
            }
        }
    }
}
