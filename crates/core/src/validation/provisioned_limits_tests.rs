// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The measured sentences are the ones Amazon `DynamoDB` returned on
//! 2026-10-31 in us-east-1, on an account whose per-table and account maxima
//! were both 150,000 read and 200,000 write units, holding 61 and 46.

use super::*;
use crate::types::{BillingModeSummary, GsiDescription, Projection, ProjectionType};
use serde_json::json;

const REGION: &str = "us-east-1";

/// The limits of the measured account.
fn measured_limits() -> LimitsConfig {
    LimitsConfig {
        per_table_max_rcu: 150_000,
        per_table_max_wcu: 200_000,
        per_account_max_rcu: 150_000,
        per_account_max_wcu: 200_000,
        ..LimitsConfig::default()
    }
}

/// What the measured account held.
const MEASURED_RESERVED: CapacityUnits = CapacityUnits {
    read: 61,
    write: 46,
};

fn units(read: i64, write: i64) -> CapacityUnits {
    CapacityUnits { read, write }
}

fn throughput(read: i64, write: i64) -> ProvisionedThroughput {
    ProvisionedThroughput {
        read_capacity_units: read,
        write_capacity_units: write,
    }
}

fn gsi(name: &str, read: i64, write: i64) -> GsiDescription {
    GsiDescription {
        index_name: name.to_owned(),
        key_schema: Vec::new(),
        projection: Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
        index_status: "ACTIVE".to_owned(),
        provisioned_throughput: Some(ProvisionedThroughputDescription {
            read_capacity_units: read,
            write_capacity_units: write,
            ..ProvisionedThroughputDescription::default()
        }),
        index_size_bytes: 0,
        item_count: 0,
        index_arn: String::new(),
        warm_throughput: None,
        warm_throughput_record: None,
    }
}

/// A provisioned table holding `read` and `write` units, with `gsis`.
fn table(read: i64, write: i64, gsis: Vec<GsiDescription>) -> TableDescription {
    TableDescription {
        provisioned_throughput: ProvisionedThroughputDescription {
            read_capacity_units: read,
            write_capacity_units: write,
            ..ProvisionedThroughputDescription::default()
        },
        global_secondary_indexes: (!gsis.is_empty()).then_some(gsis),
        ..TableDescription::default()
    }
}

fn update(body: &serde_json::Value) -> UpdateTableInput {
    serde_json::from_value(body.clone()).expect("UpdateTable input")
}

fn create(body: &serde_json::Value) -> CreateTableInput {
    serde_json::from_value(body.clone()).expect("CreateTable input")
}

fn refusal(result: Result<(), DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::LimitExceededException(msg)) => msg,
        other => panic!("expected LimitExceededException, got {other:?}"),
    }
}

#[test]
fn update_table_over_the_per_table_maximum_is_the_measured_sentence() {
    let existing = table(5, 5, Vec::new());
    let check = |read, write| {
        let request = throughput(read, write);
        let after = units(read, write);
        check_update_table_capacity(
            Some(&request),
            &existing,
            MEASURED_RESERVED,
            after,
            &measured_limits(),
            REGION,
        )
    };
    assert_eq!(
        refusal(check(150_001, 5)),
        "The requested ReadCapacityUnits, 150001, is above the per table maximum for the \
         account in us-east-1. Per table maximum: 150000. Refer to the Amazon DynamoDB \
         Developer Guide for current limits and how to request higher limits."
    );
    assert_eq!(
        refusal(check(5, 200_001)),
        "The requested WriteCapacityUnits, 200001, is above the per table maximum for the \
         account in us-east-1. Per table maximum: 200000. Refer to the Amazon DynamoDB \
         Developer Guide for current limits and how to request higher limits."
    );
}

#[test]
fn create_table_over_the_maximum_is_the_measured_account_sentence() {
    let check = |read, write| {
        check_create_table_capacity(
            &provisioned_table((read, write), &[]),
            MEASURED_RESERVED,
            &measured_limits(),
            REGION,
        )
    };
    let read_sentence = "This request would have caused the ReadCapacityUnits limit to be \
                         exceeded for the account in us-east-1. Current ReadCapacityUnits \
                         reserved by the account: 61. Limit: 150000. Requested: 150001. Refer \
                         to the Amazon DynamoDB Developer Guide for current limits and how to \
                         request higher limits.";
    assert_eq!(refusal(check(150_001, 1)), read_sentence);
    assert_eq!(
        refusal(check(1, 200_001)),
        "This request would have caused the WriteCapacityUnits limit to be exceeded for the \
         account in us-east-1. Current WriteCapacityUnits reserved by the account: 46. Limit: \
         200000. Requested: 200001. Refer to the Amazon DynamoDB Developer Guide for current \
         limits and how to request higher limits."
    );
    // Both over: the read sentence.
    assert_eq!(refusal(check(150_001, 200_001)), read_sentence);
}

#[test]
fn a_gsi_create_over_the_maximum_is_the_measured_account_sentence() {
    let existing = table(1, 1, Vec::new());
    let check = |read, write| {
        let input = update(&json!({
            "TableName": "t",
            "AttributeDefinitions": [{ "AttributeName": "g", "AttributeType": "S" }],
            "GlobalSecondaryIndexUpdates": [{ "Create": {
                "IndexName": "gix",
                "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
                "Projection": { "ProjectionType": "ALL" },
                "ProvisionedThroughput": { "ReadCapacityUnits": read, "WriteCapacityUnits": write },
            }}],
        }));
        let after = update_table_capacity(&existing, &input).expect("a provisioned GSI");
        check_update_table_capacity(
            input.provisioned_throughput.as_ref(),
            &existing,
            MEASURED_RESERVED,
            after,
            &measured_limits(),
            REGION,
        )
    };
    assert_eq!(
        refusal(check(150_001, 1)),
        "This request would have caused the ReadCapacityUnits limit to be exceeded for the \
         account in us-east-1. Current ReadCapacityUnits reserved by the account: 61. Limit: \
         150000. Current ReadCapacityUnits provisioned for the table and indexes: 1. \
         Requested: 150002. Refer to the Amazon DynamoDB Developer Guide for current limits \
         and how to request higher limits."
    );
    assert_eq!(
        refusal(check(1, 200_001)),
        "This request would have caused the WriteCapacityUnits limit to be exceeded for the \
         account in us-east-1. Current WriteCapacityUnits reserved by the account: 46. Limit: \
         200000. Current WriteCapacityUnits provisioned for the table and indexes: 1. \
         Requested: 200002. Refer to the Amazon DynamoDB Developer Guide for current limits \
         and how to request higher limits."
    );
}

/// A provisioned `CreateTable` of a table at `table` read and write units,
/// with one global secondary index per `(name, read, write)` of `indexes`.
fn provisioned_table(table: (i64, i64), indexes: &[(&str, i64, i64)]) -> CreateTableInput {
    let throughput =
        |read: i64, write: i64| json!({ "ReadCapacityUnits": read, "WriteCapacityUnits": write });
    let mut body = json!({
        "TableName": "t",
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
        "AttributeDefinitions": [
            { "AttributeName": "pk", "AttributeType": "S" },
            { "AttributeName": "g", "AttributeType": "S" },
        ],
        "ProvisionedThroughput": throughput(table.0, table.1),
    });
    if !indexes.is_empty() {
        let indexes: Vec<_> = indexes
            .iter()
            .map(|&(name, read, write)| {
                json!({
                    "IndexName": name,
                    "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
                    "Projection": { "ProjectionType": "ALL" },
                    "ProvisionedThroughput": throughput(read, write),
                })
            })
            .collect();
        body["GlobalSecondaryIndexes"] = json!(indexes);
    }
    create(&body)
}

/// `CreateTable` at the default maxima, 40000 per table and 80000 per
/// account: the table's units, its indexes, what the account holds, and the
/// refusal, or `None` when the table is created. The two rows with one index
/// `gix`, at 20000 and at 40001 read units, were measured on 2026-11-27 at
/// these maxima: the service does not hold the table and its index together
/// to the per-table maximum. The order of a table and an index that are both
/// over it (the last row) was not measured.
#[test]
fn create_table_holds_the_table_and_each_index_to_the_default_maxima() {
    const GUIDE: &str = "Refer to the Amazon DynamoDB Developer Guide for current limits and \
                         how to request higher limits.";
    let per_table = |unit: &str, n: i64| {
        Some(format!(
            "The requested {unit}, {n}, is above the per table maximum for the account in \
             us-east-1. Per table maximum: 40000. {GUIDE}"
        ))
    };
    let per_index = |unit: &str, index: &str, n: i64| {
        Some(format!(
            "The requested {unit} for index {index}, {n}, is above the per index maximum for \
             the account in us-east-1. Per table maximum: 40000. {GUIDE}"
        ))
    };
    let account = |reserved: i64, requested: i64| {
        Some(format!(
            "This request would have caused the ReadCapacityUnits limit to be exceeded for the \
             account in us-east-1. Current ReadCapacityUnits reserved by the account: \
             {reserved}. Limit: 80000. Requested: {requested}. {GUIDE}"
        ))
    };
    let none = CapacityUnits::default();
    let read = "ReadCapacityUnits";
    let write = "WriteCapacityUnits";
    #[rustfmt::skip]
    let rows = vec![
        ((40_000, 40_000), vec![], units(40_000, 40_000), None),
        ((40_001, 1), vec![], none, per_table(read, 40_001)),
        ((1, 40_001), vec![], none, per_table(write, 40_001)),
        ((40_000, 1), vec![], units(40_001, 0), account(40_001, 40_000)),
        ((20_001, 1), vec![("gix", 20_000, 1)], none, None),
        ((1, 1), vec![("gix", 40_001, 1)], none, per_index(read, "gix", 40_001)),
        ((1, 1), vec![("a", 1, 1), ("b", 1, 40_001)], none, per_index(write, "b", 40_001)),
        ((40_000, 1), vec![("gix", 40_000, 1)], units(1, 0), account(1, 80_000)),
        ((1, 40_001), vec![("gix", 40_001, 1)], none, per_table(write, 40_001)),
    ];
    for (table, indexes, reserved, want) in rows {
        let input = provisioned_table(table, &indexes);
        let got = check_create_table_capacity(&input, reserved, &LimitsConfig::default(), REGION)
            .err()
            .map(|e| refusal(Err(e)));
        assert_eq!(got, want, "table {table:?}, indexes {indexes:?}");
    }
}

#[test]
fn update_table_at_each_maximum_is_accepted_and_one_above_is_refused() {
    let limits = LimitsConfig::default();
    let existing = table(10, 10, Vec::new());
    let check = |read, write, reserved| {
        let request = throughput(read, write);
        check_update_table_capacity(
            Some(&request),
            &existing,
            reserved,
            units(read, write),
            &limits,
            REGION,
        )
    };
    check(40_000, 40_000, units(10, 10)).expect("at the per-table maximum");
    assert_eq!(
        refusal(check(40_001, 10, units(10, 10))),
        "The requested ReadCapacityUnits, 40001, is above the per table maximum for the \
         account in us-east-1. Per table maximum: 40000. Refer to the Amazon DynamoDB \
         Developer Guide for current limits and how to request higher limits."
    );
    // The account holds 70,000 including this table's 10: raising it to 10,010
    // fills the account to 80,000, and 10,011 takes it one over.
    check(10_010, 10, units(70_000, 10)).expect("at the account maximum");
    assert_eq!(
        refusal(check(10_011, 10, units(70_000, 10))),
        "This request would have caused the ReadCapacityUnits limit to be exceeded for the \
         account in us-east-1. Current ReadCapacityUnits reserved by the account: 70000. \
         Limit: 80000. Current ReadCapacityUnits provisioned for the table and indexes: 10. \
         Requested: 10011. Refer to the Amazon DynamoDB Developer Guide for current limits \
         and how to request higher limits."
    );
}

#[test]
fn a_table_above_a_lowered_maximum_can_still_be_lowered() {
    let limits = LimitsConfig {
        per_table_max_rcu: 100,
        per_table_max_wcu: 100,
        per_account_max_rcu: 200,
        per_account_max_wcu: 200,
        ..LimitsConfig::default()
    };
    let existing = table(500, 500, Vec::new());
    let request = throughput(300, 300);
    check_update_table_capacity(
        Some(&request),
        &existing,
        units(1_000, 1_000),
        units(300, 300),
        &limits,
        REGION,
    )
    .expect("a decrease is not refused");
    // An on-demand table keeps the figures it held before the switch, and
    // holds none of them: a switch back to PROVISIONED at 300 raises it above
    // the per-table maximum. The account maximum admits the 300.
    let account_admits = LimitsConfig {
        per_account_max_rcu: 2_000,
        per_account_max_wcu: 2_000,
        ..limits
    };
    let on_demand = TableDescription {
        billing_mode_summary: Some(BillingModeSummary {
            billing_mode: BillingMode::PayPerRequest,
            last_update_to_pay_per_request_date_time: None,
        }),
        ..table(500, 500, Vec::new())
    };
    assert_eq!(
        refusal(check_update_table_capacity(
            Some(&request),
            &on_demand,
            units(1_000, 1_000),
            units(300, 300),
            &account_admits,
            REGION,
        )),
        "The requested ReadCapacityUnits, 300, is above the per table maximum for the account \
         in us-east-1. Per table maximum: 100. Refer to the Amazon DynamoDB Developer Guide for \
         current limits and how to request higher limits."
    );
}

#[test]
fn the_table_quota_admits_the_last_table_and_refuses_the_next() {
    let limits = LimitsConfig {
        max_tables_per_account: 3,
        ..LimitsConfig::default()
    };
    check_table_count(2, &limits).expect("the third table fills the quota");
    assert_eq!(
        refusal(check_table_count(3, &limits)),
        "There is a soft account quota of 3 tables."
    );
}

#[test]
fn create_table_capacity_sums_the_table_and_its_gsis() {
    let gsi = |name: &str, pt: serde_json::Value| {
        let mut index = json!({
            "IndexName": name,
            "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
            "Projection": { "ProjectionType": "ALL" },
        });
        if !pt.is_null() {
            index["ProvisionedThroughput"] = pt;
        }
        index
    };
    let provisioned = create(&json!({
        "TableName": "t",
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
        "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
        "ProvisionedThroughput": { "ReadCapacityUnits": 5, "WriteCapacityUnits": 7 },
        "GlobalSecondaryIndexes": [
            gsi("a", json!({ "ReadCapacityUnits": 10, "WriteCapacityUnits": 20 })),
            gsi("b", serde_json::Value::Null),
        ],
    }));
    assert_eq!(create_table_capacity(&provisioned), Some(units(15, 27)));
    let on_demand = create(&json!({
        "TableName": "t",
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
        "AttributeDefinitions": [{ "AttributeName": "pk", "AttributeType": "S" }],
        "BillingMode": "PAY_PER_REQUEST",
    }));
    assert_eq!(create_table_capacity(&on_demand), None);
}

#[test]
fn table_capacity_counts_gsis_and_nothing_for_on_demand() {
    let provisioned = table(5, 6, vec![gsi("a", 10, 20), gsi("b", 1, 2)]);
    assert_eq!(table_capacity(&provisioned), units(16, 28));
    let on_demand = TableDescription {
        billing_mode_summary: Some(BillingModeSummary {
            billing_mode: BillingMode::PayPerRequest,
            last_update_to_pay_per_request_date_time: None,
        }),
        ..table(5, 6, vec![gsi("a", 10, 20)])
    };
    assert_eq!(table_capacity(&on_demand), CapacityUnits::default());
}

#[test]
fn update_table_capacity_replaces_the_table_and_follows_index_changes() {
    let existing = table(5, 6, vec![gsi("kept", 10, 20), gsi("dropped", 100, 200)]);
    let created = json!({ "Create": {
        "IndexName": "new",
        "KeySchema": [{ "AttributeName": "g", "KeyType": "HASH" }],
        "Projection": { "ProjectionType": "ALL" },
        "ProvisionedThroughput": { "ReadCapacityUnits": 3, "WriteCapacityUnits": 4 },
    }});
    let input = update(&json!({
        "TableName": "t",
        "ProvisionedThroughput": { "ReadCapacityUnits": 50, "WriteCapacityUnits": 60 },
        "GlobalSecondaryIndexUpdates": [created, { "Delete": { "IndexName": "dropped" } }],
    }));
    assert_eq!(
        update_table_capacity(&existing, &input),
        Some(units(50 + 10 + 3, 60 + 20 + 4))
    );
    // Nothing that sets a throughput: no capacity to check.
    let tags_only = update(&json!({ "TableName": "t", "DeletionProtectionEnabled": true }));
    assert!(!changes_provisioned_capacity(&tags_only));
    assert_eq!(update_table_capacity(&existing, &tags_only), None);
    // Switching to on-demand: nothing provisioned afterwards.
    let to_on_demand = update(&json!({
        "TableName": "t",
        "BillingMode": "PAY_PER_REQUEST",
        "ProvisionedThroughput": { "ReadCapacityUnits": 50, "WriteCapacityUnits": 60 },
    }));
    assert_eq!(update_table_capacity(&existing, &to_on_demand), None);
}

/// An index `Update`'s units replace the units the index holds in the total,
/// also in a request that sets no table throughput.
#[test]
fn update_table_capacity_counts_an_index_update_at_its_new_units() {
    let existing = table(5, 6, vec![gsi("kept", 10, 20), gsi("raised", 1, 1)]);
    let input = update(&json!({
        "TableName": "t",
        "GlobalSecondaryIndexUpdates": [{ "Update": {
            "IndexName": "raised",
            "ProvisionedThroughput": { "ReadCapacityUnits": 300, "WriteCapacityUnits": 400 },
        }}],
    }));
    assert!(!changes_provisioned_capacity(&input));
    assert!(updates_index_capacity(&input));
    assert_eq!(
        update_table_capacity(&existing, &input),
        Some(units(5 + 10 + 300, 6 + 20 + 400))
    );
}

/// Measured 2027-01-01 on the measured account (per-table maximum 150,000
/// read units): an index `Update` at 150,001 read units of an index the
/// table does not have answers the per-index sentence. A unit at or below
/// what the index holds is not refused.
#[test]
fn an_index_update_above_the_per_table_maximum_is_refused() {
    let limits = measured_limits();
    let existing = table(5, 6, vec![gsi("held", 160_000, 1)]);
    let request = |name: &str, read: i64| {
        update(&json!({
            "TableName": "t",
            "GlobalSecondaryIndexUpdates": [{ "Update": {
                "IndexName": name,
                "ProvisionedThroughput": { "ReadCapacityUnits": read, "WriteCapacityUnits": 1 },
            }}],
        }))
    };
    let refused =
        check_index_update_capacity(&request("nope", 150_001), &existing, &limits, REGION)
            .expect_err("above the maximum");
    assert!(
        matches!(&refused, DynamoDbError::LimitExceededException(m) if m ==
            "The requested ReadCapacityUnits for index nope, 150001, is above the per index \
             maximum for the account in us-east-1. Per table maximum: 150000. Refer to the \
             Amazon DynamoDB Developer Guide for current limits and how to request higher \
             limits."),
        "{refused:?}"
    );
    check_index_update_capacity(&request("nope", 150_000), &existing, &limits, REGION)
        .expect("at the maximum");
    check_index_update_capacity(&request("held", 155_000), &existing, &limits, REGION)
        .expect("below what the index holds");
}

/// What the service answered one row of [`CAPACITY_FIGURES`].
enum Answer {
    /// `Given value <n> for <unit> is out of bounds`.
    Bounds(&'static str, &'static str),
    /// The minimum of 1, [`minimum`], with the table's write figure read as
    /// this.
    Minimum(&'static str),
    /// The minimum of 1 with the index's write figure read as this.
    IndexMinimum(&'static str),
    /// The account sentence for write units, [`account_write`], with this
    /// figure as `Requested`.
    Limit(&'static str),
    /// Passes these checks, with the table's write figure read as this.
    Passes(i64),
}

const MAX: &str = "9223372036854775807";
const PAST_MAX: &str = "9223372036854775808";
const READ: &str = "ReadCapacityUnits";
const WRITE: &str = "WriteCapacityUnits";
const INDEX_THROUGHPUT: &str = "globalSecondaryIndexes.1.member.provisionedThroughput";

/// The account sentence for the write units of a `CreateTable` that asks for
/// `requested` on the account of [`measured_limits`], which held 152.
fn account_write(requested: &str) -> String {
    format!(
        "This request would have caused the WriteCapacityUnits limit to be exceeded for the \
         account in us-east-1. Current WriteCapacityUnits reserved by the account: 152. Limit: \
         200000. Requested: {requested}. Refer to the Amazon DynamoDB Developer Guide for \
         current limits and how to request higher limits."
    )
}

/// The member constraint for a write figure below 1, read as `value`, of the
/// `ProvisionedThroughput` at `path`.
fn minimum(path: &str, value: &str) -> String {
    format!(
        "1 validation error detected: Value '{value}' at '{path}.writeCapacityUnits' failed to \
         satisfy constraint: Member must have value greater than or equal to 1"
    )
}

/// `UpdateTable` or `CreateTable`, the table's read and write figures as
/// JSON text, the write figure of an index `by-label` created beside the
/// table, and the service's answer. Measured in us-east-1 on 2026-11-14,
/// 2026-11-16 and 2026-11-18, on the account of [`measured_limits`], which
/// held 152 write units on 2026-11-18. The row after the `5.5` row was
/// measured on 2026-11-25, and the 4 rows after it in December 2026. The last 8
/// rows pin the reading through a 64-bit float, which differs from
/// `DynamoDB` (#1203). The comment above each row gives the service's answer,
/// measured in December 2026.
#[rustfmt::skip]
const CAPACITY_FIGURES: &[(bool, &str, &str, Option<&str>, Answer)] = {
    use Answer::{Bounds, IndexMinimum, Limit, Minimum, Passes};
    &[
        (true, "5", PAST_MAX, None, Bounds(MAX, WRITE)),
        (false, "5", PAST_MAX, None, Bounds(MAX, WRITE)),
        (false, PAST_MAX, "5", None, Bounds(MAX, READ)),
        (false, "1000000000001", "5", None, Bounds("1000000000001", READ)),
        (false, PAST_MAX, "0", None, Minimum("0")),
        (false, "5", "-9223372036854775809", None, Minimum("-9223372036854775808")),
        (false, "5", "5", Some("1000000000001"), Limit("1000000000006")),
        (true, "5", "1000000000000", None, Passes(1_000_000_000_000)),
        (true, "5", "1000000000001", None, Bounds("1000000000001", WRITE)),
        (false, "5", "5.5", None, Passes(5)),
        (true, PAST_MAX, PAST_MAX, None, Bounds(MAX, READ)),
        (true, "5", "9300000000000000000", None, Bounds(MAX, WRITE)),
        (true, "5", "1e19", None, Bounds(MAX, WRITE)),
        (true, "5", "1.9e19", None, Bounds(MAX, WRITE)),
        (false, "5", "5", Some("0.5"), IndexMinimum("0")),
        // DynamoDB: Minimum("0").
        (false, "5", "0.99999999999999999", None, Passes(1)),
        // DynamoDB: Passes(1).
        (false, "5", "1.9999999999999999", None, Passes(2)),
        // DynamoDB: passes the bound (ResourceNotFoundException on a missing table).
        (true, "5", "1000000000000.99999999", None, Bounds("1000000000001", WRITE)),
        // DynamoDB: Bounds("9007199254740993", WRITE).
        (true, "5", "9007199254740993.5", None, Bounds("9007199254740994", WRITE)),
        // DynamoDB wraps this and the next 3 modulo 2^64: Minimum("-9146744073709551616").
        (true, "5", "9.3e18", None, Bounds(MAX, WRITE)),
        // DynamoDB: Bounds("9146744073709551616", WRITE).
        (true, "5", "-9.3e18", None, Minimum("-9223372036854775808")),
        // DynamoDB: Minimum("-9223372036854775808").
        (true, "5", "9223372036854775808.5", None, Bounds(MAX, WRITE)),
        // DynamoDB: Minimum("-8446744073709551617").
        (true, "5", "9999999999999999999.9", None, Bounds(MAX, WRITE)),
    ]
};

/// The checks `CreateTable` runs on `body`, `validate_create_table` and then
/// `check_create_table_capacity` as `enforce_create_table` calls it, or the
/// checks of the table's figures `UpdateTable` runs, the minimum and then the
/// bound, and the table's write figure as read.
/// `tests/test_capacity_figure_bounds.py` sends the measured rows through the
/// server.
fn capacity_checks(update: bool, body: serde_json::Value) -> Result<i64, DynamoDbError> {
    let unreadable = |e: serde_json::Error| DynamoDbError::SerializationException(e.to_string());
    if update {
        let input: UpdateTableInput = serde_json::from_value(body).map_err(unreadable)?;
        let throughput = input.provisioned_throughput.unwrap();
        if let Some(e) = crate::validation::provisioned_below_minimum_error(
            throughput.read_capacity_units,
            throughput.write_capacity_units,
            "provisionedThroughput",
        ) {
            return Err(e);
        }
        check_table_capacity_bounds(&throughput)?;
        return Ok(throughput.write_capacity_units);
    }
    let input: CreateTableInput = serde_json::from_value(body).map_err(unreadable)?;
    let limits = measured_limits();
    crate::validation::validate_create_table(&input, &limits)?;
    check_create_table_capacity(&input, units(0, 152), &limits, REGION)?;
    Ok(input.provisioned_throughput.unwrap().write_capacity_units)
}

#[test]
fn a_capacity_figure_is_read_and_bounded_as_measured() {
    // Parsed the way the server parses a body, so a figure past the 64-bit
    // range reaches the reader in the same form.
    let figure = |text: &str| serde_json::from_str::<serde_json::Value>(text).unwrap();
    for (update, read, write, index_write, answer) in CAPACITY_FIGURES {
        let throughput =
            json!({ "ReadCapacityUnits": figure(read), "WriteCapacityUnits": figure(write) });
        let mut body = json!({ "TableName": "capacity", "ProvisionedThroughput": throughput });
        if !update {
            body["BillingMode"] = json!("PROVISIONED");
            body["KeySchema"] = json!([{ "AttributeName": "pk", "KeyType": "HASH" }]);
            body["AttributeDefinitions"] = json!([{ "AttributeName": "pk", "AttributeType": "S" }]);
        }
        if let Some(index_write) = index_write {
            let label = json!({ "AttributeName": "label", "AttributeType": "S" });
            body["AttributeDefinitions"]
                .as_array_mut()
                .unwrap()
                .push(label);
            body["GlobalSecondaryIndexes"] = json!([{
                "IndexName": "by-label",
                "KeySchema": [{ "AttributeName": "label", "KeyType": "HASH" }],
                "Projection": { "ProjectionType": "ALL" },
                "ProvisionedThroughput": { "ReadCapacityUnits": 5, "WriteCapacityUnits": figure(index_write) },
            }]);
        }
        let result = capacity_checks(*update, body.clone());
        match (answer, &result) {
            (Answer::Bounds(n, unit), Err(DynamoDbError::ValidationException(m)))
                if *m == format!("Given value {n} for {unit} is out of bounds") => {}
            (Answer::Minimum(value), Err(DynamoDbError::ValidationException(m)))
                if *m == minimum("provisionedThroughput", value) => {}
            (Answer::IndexMinimum(value), Err(DynamoDbError::ValidationException(m)))
                if *m == minimum(INDEX_THROUGHPUT, value) => {}
            (Answer::Limit(requested), Err(DynamoDbError::LimitExceededException(m)))
                if *m == account_write(requested) => {}
            (Answer::Passes(n), Ok(write)) if write == n => {}
            _ => panic!("{body}: got {result:?}"),
        }
    }
}

/// A `CreateTable` of a table at 5 read and 5 write units, with indexes at 5
/// read units and these write figures, on the account of
/// [`measured_limits`]. The sum of the write units saturates at `i64::MAX`,
/// so each row gets the account sentence with that sum. None of these rows
/// was measured except the first: `DynamoDB` reads an index figure of
/// 9223372036854775808 as 9223372036854775807 and answers the per-index
/// sentence for it (measured 2026-11-16 and 2026-11-18). The rows that would
/// tell a sum that wraps from other rules need `CreateTable`, so they were
/// not sent to the service.
#[test]
fn the_units_of_a_create_table_are_summed_up_to_i64_max() {
    let half = 4_611_686_018_427_387_904;
    for (writes, requested) in [
        (&[i64::MAX][..], MAX),
        (&[i64::MAX - 5][..], MAX),
        (&[i64::MAX - 4][..], MAX),
        (&[half][..], "4611686018427387909"),
        (&[half, half][..], MAX),
    ] {
        let indexes: Vec<_> = writes
            .iter()
            .zip(["a", "b"])
            .map(|(&w, n)| (n, 5, w))
            .collect();
        let input = provisioned_table((5, 5), &indexes);
        let check = check_create_table_capacity(&input, units(0, 152), &measured_limits(), REGION);
        assert_eq!(refusal(check), account_write(requested), "{indexes:?}");
    }
}
