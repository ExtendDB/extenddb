// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Utility functions for storage backends.
//!
//! Support generic functionality like ARN handling, key handling, item serialization, and
//! id validation.

mod arn;
mod backup_id;
mod catalog_version;
mod control_chars;
mod key;
#[cfg(test)]
mod key_merge_tests;
mod prefix;
mod scan_segment;
mod shard_stream;
mod table_class;
mod throughput;
mod warm_throughput;

pub use arn::{
    ARN_PARTITION, SHARD_DOES_NOT_EXIST, STREAM_DOES_NOT_EXIST, format_stream_label, index_arn,
    new_stream_label, parse_stream_arn, shard_does_not_exist, stream_arn, stream_does_not_exist,
    stream_label_creation_date_time, stream_not_found, table_arn,
};
pub use backup_id::{
    BackupArnError, BackupArnParts, MAX_BACKUP_ARN_LEN, backup_arn, backup_creation_date_time,
    backup_id_epoch_millis, check_backup_arn, format_backup_id, is_backup_id,
    is_backup_resource_arn, new_backup_id, parse_backup_arn,
};
pub use catalog_version::check_stored_catalog_version;
pub use control_chars::{
    escape_control, escape_json_keys, escape_json_strings, needs_escape, unescape_control,
    unescape_json_keys, unescape_json_strings,
};
pub use key::SortKeyValue;
pub use key::{
    composite_pk_to_text, effective_attribute_definitions, encode_netstring_composite,
    merge_attribute_definitions, parse_sk, pk_to_text, recover_sort_key_definitions,
    refuse_conditions_beyond_first_range, sk_column, sk_column_n, sk_info,
};
pub use prefix::string_prefix_upper_bound;
pub use scan_segment::scan_segment;
pub use shard_stream::shard_in_stream;
pub use table_class::{class_change_in_window, table_class_updates};
pub use throughput::{TableThroughputRecord, table_throughput_description};
pub use warm_throughput::{
    parse_warm_throughput_record, warm_throughput_record_for_create,
    warm_throughput_record_for_update, warm_throughput_record_json, warm_throughput_updating_until,
};

use extenddb_core::types::{BillingMode, TableDescription, TableStatus, UpdateTableInput};

use crate::error::StorageError;

/// Whether an UpdateTable's GSI actions must be refused because the GSIs named
/// in `building` are `CREATING`: any Create, or a Delete of a GSI that is not
/// one of them. The service answers both with LimitExceededException ("Only 1
/// online index can be created or deleted simultaneously per table").
#[must_use]
pub fn building_refuses(
    building: &[String],
    updates: &[extenddb_core::types::GlobalSecondaryIndexUpdate],
) -> bool {
    if building.is_empty() {
        return false;
    }
    updates.iter().any(|u| {
        u.create.is_some()
            || u.delete
                .as_ref()
                .is_some_and(|d| !building.contains(&d.index_name))
    })
}

/// The stored values that an UpdateTable's `BillingMode`,
/// `ProvisionedThroughput` and `TableClass` are compared with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoredCapacity<'a> {
    /// The table bills `PAY_PER_REQUEST`.
    pub pay_per_request: bool,
    /// The stored `ReadCapacityUnits` and `WriteCapacityUnits`.
    pub units: (i64, i64),
    /// The stored table class. `None` is `STANDARD`.
    pub table_class: Option<&'a str>,
}

/// Whether an UpdateTable changes the billing mode or the units of a table
/// stored as `stored`: a `BillingMode` other than the stored one, or units
/// other than the stored ones.
#[must_use]
pub fn changes_capacity(input: &UpdateTableInput, stored: &StoredCapacity<'_>) -> bool {
    let switches = input
        .billing_mode
        .is_some_and(|mode| (mode == BillingMode::PayPerRequest) != stored.pay_per_request);
    switches
        || input
            .provisioned_throughput
            .as_ref()
            .is_some_and(|tp| (tp.read_capacity_units, tp.write_capacity_units) != stored.units)
}

/// Whether an UpdateTable opens an `UPDATING` window of
/// `control_plane_delay_seconds` on a table stored as `stored`: it changes
/// the capacity, sets a `TableClass` other than the stored one, or changes the
/// stream. Amazon DynamoDB answers `TableStatus: UPDATING` to a
/// `ProvisionedThroughput` change, a `BillingMode` switch either way, a
/// `TableClass` change and a stream change, and a `DescribeTable` sent right
/// after reports `UPDATING` too, until the change applies; it answers `ACTIVE`
/// to a `DeletionProtectionEnabled`, an `OnDemandThroughput` or a
/// `WarmThroughput` change alone (measured in us-east-1 on 2026-11-13,
/// 2026-11-14 and 2026-11-17, the stream disable on 2026-10-24). A member
/// equal to the stored value opens no window, as before windows existed: the
/// service refuses units equal to the table's own (#1199), reports `ACTIVE`
/// in a `DescribeTable` sent right after a `TableClass` of `STANDARD` equal
/// to the class in force ([`answer_status`]), and its answer to a
/// `BillingMode` equal to the stored one is not measured. Storage keeps the
/// table `ACTIVE` and writes the window's end to `status_transition_at`;
/// [`reported_status`] reads it back.
#[must_use]
pub fn enters_updating(input: &UpdateTableInput, stored: &StoredCapacity<'_>) -> bool {
    changes_capacity(input, stored)
        || input
            .table_class
            .as_deref()
            .is_some_and(|class| class != stored.table_class.unwrap_or("STANDARD"))
        || input.stream_specification.is_some()
}

/// The refusal of an UpdateTable that changes the capacity of `table_name`
/// inside an `UPDATING` window, with the service's text (measured in us-east-1
/// on 2026-11-13, 2026-11-14 and 2026-11-17). A backend decides it in the
/// write that would open the window, so of capacity changes sent at the same
/// moment one applies.
#[must_use]
pub fn capacity_change_in_window(table_name: &str) -> StorageError {
    StorageError::IndexesInUse(format!(
        "Attempt to change a resource which is still in use: Table IOPS are currently \
         being updated. Table: {table_name}"
    ))
}

/// The refusal of a DeleteTable on a table with an index build in flight: a
/// global secondary index that is `CREATING`, or a vector index that an
/// UpdateTable is still building. The service answers both with this text
/// (measured in us-east-1 on 2026-12-12, twice for each kind of index).
#[must_use]
pub fn delete_table_index_build_in_flight() -> StorageError {
    StorageError::IndexesInUse(
        "Attempt to change a resource which is still in use: Cannot delete table while \
         indexes are being created, updated, or deleted."
            .to_owned(),
    )
}

/// The refusal `UpdateTable` gives a table whose catalog status is `status`.
/// A `DELETING` table (measured 2026-10-24) and a table that `CreateTable` is
/// still creating (`CREATING` and not a `restore_target`, measured
/// 2026-12-18) get their own sentences; every other status but `ACTIVE` gets
/// `TableNotActive`. Each store passes what the read that refuses the table
/// returned, so the answer cannot come from a later status.
///
/// # Errors
///
/// The refusal, for every status but `ACTIVE`.
pub fn refuse_unless_active(
    status: &str,
    restore_target: bool,
    table_name: &str,
) -> Result<(), StorageError> {
    match status {
        "ACTIVE" => Ok(()),
        "DELETING" => Err(StorageError::TableBeingDeleted(table_name.to_owned())),
        "CREATING" if !restore_target => {
            Err(StorageError::TableBeingCreated(table_name.to_owned()))
        }
        _ => Err(StorageError::TableNotActive(table_name.to_owned())),
    }
}

/// The UpdateTable response's status: `UPDATING` only when the request opened
/// the window, or names a `TableClass` of an `ACTIVE` table and opened none.
/// The service answers `UPDATING` to a `TableClass` of `STANDARD` on a table
/// created with no `TableClass`, and a `DescribeTable` sent right after
/// reports `ACTIVE` (measured in us-east-1 on 2026-12-16 and 2027-01-02); its
/// answer for another class in force is not measured. A request that opens
/// none answers `ACTIVE` inside another request's window, as the service
/// answers a `DeletionProtectionEnabled` change there (measured in us-east-1
/// on 2026-11-14).
pub fn answer_status(desc: &mut TableDescription, input: &UpdateTableInput, opened_window: bool) {
    if opened_window {
        return;
    }
    desc.table_status = match desc.table_status {
        TableStatus::Active if input.table_class.is_some() => TableStatus::Updating,
        TableStatus::Updating => TableStatus::Active,
        status => status,
    };
}

/// The status a description reports for a table stored as `stored` whose
/// `status_transition_at` is `transition_at`, at `now` on the clock that
/// wrote it: `UPDATING` for an `ACTIVE` table inside its window.
#[must_use]
pub fn reported_status<T: PartialOrd>(
    stored: TableStatus,
    transition_at: Option<T>,
    now: T,
) -> TableStatus {
    match transition_at {
        Some(at) if stored == TableStatus::Active && at > now => TableStatus::Updating,
        _ => stored,
    }
}

#[cfg(test)]
mod update_window_tests {
    use super::{
        StoredCapacity, TableDescription, TableStatus, answer_status, changes_capacity,
        enters_updating,
    };
    use serde_json::{Value, json};

    fn member(name: &str, value: Value) -> Value {
        json!({ name: value })
    }

    fn units(r: i64, w: i64) -> Value {
        member(
            "ProvisionedThroughput",
            json!({"ReadCapacityUnits": r, "WriteCapacityUnits": w}),
        )
    }

    fn provisioned(r: i64, w: i64) -> Value {
        let mut body = units(r, w);
        body["BillingMode"] = json!("PROVISIONED");
        body
    }

    /// The request's members, whether they change the capacity of a table
    /// stored as PROVISIONED 5/5 STANDARD (on demand when `ppr`), and whether
    /// they open a window.
    #[test]
    fn a_member_equal_to_the_stored_value_opens_no_window() {
        let on_demand = || member("BillingMode", json!("PAY_PER_REQUEST"));
        for (ppr, members, capacity, window) in [
            (false, units(5, 5), false, false),
            (false, units(5, 6), true, true),
            (false, units(6, 5), true, true),
            (false, provisioned(9, 9), true, true),
            (false, on_demand(), true, true),
            (true, on_demand(), false, false),
            (true, provisioned(5, 5), true, true),
            (false, member("TableClass", json!("STANDARD")), false, false),
            (
                false,
                member("TableClass", json!("STANDARD_INFREQUENT_ACCESS")),
                false,
                true,
            ),
            (
                false,
                member("StreamSpecification", json!({"StreamEnabled": false})),
                false,
                true,
            ),
            (
                false,
                member("DeletionProtectionEnabled", json!(true)),
                false,
                false,
            ),
        ] {
            let mut body = members.clone();
            body["TableName"] = json!("t");
            let input = serde_json::from_value(body).expect("input");
            let stored = StoredCapacity {
                pay_per_request: ppr,
                units: (5, 5),
                table_class: None,
            };
            assert_eq!(
                changes_capacity(&input, &stored),
                capacity,
                "{members}: capacity"
            );
            assert_eq!(
                enters_updating(&input, &stored),
                window,
                "{members}: window"
            );
            let named = StoredCapacity {
                table_class: Some("STANDARD"),
                ..stored
            };
            assert_eq!(
                enters_updating(&input, &named),
                window,
                "{members}: STANDARD stored"
            );
        }
    }

    /// The request's members, whether it opened the window, the status the
    /// description read, and the status the response reports.
    #[test]
    fn a_table_class_that_opens_no_window_answers_updating() {
        use TableStatus::{Active, Updating};
        let class = || member("TableClass", json!("STANDARD"));
        let protection = || member("DeletionProtectionEnabled", json!(true));
        for (members, opened, read, answer) in [
            (class(), false, Active, Updating),
            (class(), false, Updating, Active),
            (protection(), false, Active, Active),
            (protection(), false, Updating, Active),
            (units(6, 6), true, Updating, Updating),
        ] {
            let mut body = members.clone();
            body["TableName"] = json!("t");
            let input = serde_json::from_value(body).expect("input");
            let mut desc = TableDescription {
                table_status: read,
                ..Default::default()
            };
            answer_status(&mut desc, &input, opened);
            assert_eq!(desc.table_status, answer, "{members} {opened} {read:?}");
        }
    }
}

#[cfg(test)]
mod building_refuses_tests {
    use super::building_refuses;
    use extenddb_core::types::GlobalSecondaryIndexUpdate;

    fn updates(json: serde_json::Value) -> Vec<GlobalSecondaryIndexUpdate> {
        serde_json::from_value(json).expect("updates")
    }

    #[test]
    fn nothing_building_refuses_nothing() {
        let u = updates(serde_json::json!([{"Delete": {"IndexName": "a"}}]));
        assert!(!building_refuses(&[], &u));
    }

    #[test]
    fn a_create_or_a_delete_of_another_index_is_refused() {
        let building = vec!["b".to_owned()];
        let create = updates(serde_json::json!([{"Create": {
            "IndexName": "c",
            "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"}
        }}]));
        assert!(building_refuses(&building, &create));
        let other = updates(serde_json::json!([{"Delete": {"IndexName": "a"}}]));
        assert!(building_refuses(&building, &other));
    }

    #[test]
    fn a_delete_of_the_building_index_is_not_refused_here() {
        let building = vec!["b".to_owned()];
        let own = updates(serde_json::json!([{"Delete": {"IndexName": "b"}}]));
        assert!(!building_refuses(&building, &own));
    }
}
