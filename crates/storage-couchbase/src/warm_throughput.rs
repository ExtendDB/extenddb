// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Stored `WarmThroughput` for the `upstream-main` build (CB-79).
//!
//! ExtendDB `main` derives the `WarmThroughput` member of a description from a
//! record the backend stores (`TableDescription::warm_throughput_record`, and
//! one per global secondary index); the field is `#[serde(skip)]`, so a backend
//! that does not store it reports the defaults for ever and silently drops what
//! a CreateTable or UpdateTable sent. This backend keeps the records in one
//! unmodelled catalog member, [`KEY`], beside the description:
//!
//! ```json
//! "XWarm": { "t": <record>, "g": { "<index name>": <record>, ... } }
//! ```
//!
//! The record is the engine crate's own type, so the member's shape is the one
//! the other backends store as JSON. Nothing acts on the numbers (no pre-warming,
//! scaling or throttling); they are reported back. A reader that predates the
//! member ignores it (the catalog is read by member name), and a row without it
//! reports the defaults, as before.

use extenddb_core::types::{
    TableDescription, UpdateTableInput, WarmThroughput, WarmThroughputRecord,
};
use serde_json::{Map, Value};

/// The catalog row member that holds the records.
pub(crate) const KEY: &str = "XWarm";

fn record_value(r: &WarmThroughputRecord) -> Option<Value> {
    serde_json::to_value(r).ok()
}

fn record_from(v: &Value) -> Option<WarmThroughputRecord> {
    serde_json::from_value(v.clone()).ok()
}

/// Whether the request changes a stored record: a table-level `WarmThroughput`,
/// or a GSI `Update`/`Create` carrying one.
pub(crate) fn touches(input: &UpdateTableInput) -> bool {
    input.warm_throughput.is_some()
        || input
            .global_secondary_index_updates
            .iter()
            .flatten()
            .any(|u| {
                u.update
                    .as_ref()
                    .is_some_and(|a| a.warm_throughput.is_some())
                    || u.create
                        .as_ref()
                        .is_some_and(|a| a.warm_throughput.is_some())
            })
}

/// Write the description's records into a catalog document (replacing any the
/// document held, so a deleted index's record goes with it). Writes nothing when
/// no resource has a record.
pub(crate) fn store(doc: &mut Value, desc: &TableDescription) {
    let table = desc.warm_throughput_record.as_ref().and_then(record_value);
    let mut gsis = Map::new();
    for g in desc.global_secondary_indexes.iter().flatten() {
        if let Some(v) = g.warm_throughput_record.as_ref().and_then(record_value) {
            gsis.insert(g.index_name.clone(), v);
        }
    }
    let Some(obj) = doc.as_object_mut() else {
        return;
    };
    if table.is_none() && gsis.is_empty() {
        obj.remove(KEY);
        return;
    }
    let mut member = Map::new();
    if let Some(t) = table {
        member.insert("t".into(), t);
    }
    if !gsis.is_empty() {
        member.insert("g".into(), Value::Object(gsis));
    }
    obj.insert(KEY.into(), Value::Object(member));
}

/// Read the records of a catalog document into the description. A member that
/// is absent or does not parse reads as never set (the defaults are reported).
pub(crate) fn load(doc: &Value, desc: &mut TableDescription) {
    let Some(member) = doc.get(KEY) else {
        return;
    };
    desc.warm_throughput_record = member.get("t").and_then(record_from);
    for g in desc.global_secondary_indexes.iter_mut().flatten() {
        g.warm_throughput_record = member
            .get("g")
            .and_then(|m| m.get(&g.index_name))
            .and_then(record_from);
    }
}

/// The record a CreateTable (or a GSI `Create`) stores for its request: the
/// request as sent, `UPDATING` for the control-plane delay. `None` when none was
/// sent (the defaults are then reported).
pub(crate) fn for_create(
    spec: Option<&WarmThroughput>,
    delay_secs: f64,
    now: f64,
) -> Option<WarmThroughputRecord> {
    spec.map(|s| WarmThroughputRecord::from_request(s, now + delay_secs.max(0.0)))
}

/// Apply the request's warm throughput to the planned description: the table's
/// own, each GSI `Update`'s, and each GSI `Create`'s. The engine has validated the
/// values against the description it read; a record is merged over the stored one
/// (`WarmThroughputRecord::apply_update`: the larger of each side, the previous pair
/// kept for the window). Pure: `now` and the delay are the caller's.
pub(crate) fn apply(
    desc: &mut TableDescription,
    input: &UpdateTableInput,
    delay_secs: f64,
    now: f64,
) {
    let until = now + delay_secs.max(0.0);
    if let Some(spec) = &input.warm_throughput {
        desc.warm_throughput_record = Some(WarmThroughputRecord::apply_update(
            desc.warm_throughput_record,
            spec,
            input.provisioned_throughput.as_ref(),
            until,
            now,
        ));
    }
    for action in input.global_secondary_index_updates.iter().flatten() {
        if let Some(c) = &action.create
            && let Some(g) = desc
                .global_secondary_indexes
                .iter_mut()
                .flatten()
                .find(|g| g.index_name == c.index_name)
        {
            g.warm_throughput_record = for_create(c.warm_throughput.as_ref(), delay_secs, now);
        }
        if let Some(u) = &action.update
            && let (Some(spec), Some(g)) = (
                &u.warm_throughput,
                desc.global_secondary_indexes
                    .iter_mut()
                    .flatten()
                    .find(|g| g.index_name == u.index_name),
            )
        {
            g.warm_throughput_record = Some(WarmThroughputRecord::apply_update(
                g.warm_throughput_record,
                spec,
                None,
                until,
                now,
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn desc_with_gsi() -> TableDescription {
        serde_json::from_value(json!({
            "TableName": "t", "TableStatus": "ACTIVE", "ItemCount": 0, "TableSizeBytes": 0,
            "TableArn": "a", "TableId": "i", "DeletionProtectionEnabled": false,
            "KeySchema": [], "AttributeDefinitions": [],
            "ProvisionedThroughput": {"NumberOfDecreasesToday": 0, "ReadCapacityUnits": 0, "WriteCapacityUnits": 0},
            "GlobalSecondaryIndexes": [{
                "IndexName": "gsi", "KeySchema": [],
                "Projection": {"ProjectionType": "ALL"}, "IndexStatus": "ACTIVE",
                "IndexSizeBytes": 0, "ItemCount": 0, "IndexArn": "x"
            }]
        }))
        .expect("description")
    }

    fn input(v: Value) -> UpdateTableInput {
        let mut v = v;
        v["TableName"] = json!("t");
        serde_json::from_value(v).expect("input")
    }

    #[test]
    fn records_survive_the_catalog_document() {
        let mut d = desc_with_gsi();
        apply(
            &mut d,
            &input(json!({
                "WarmThroughput": {"ReadUnitsPerSecond": 24000, "WriteUnitsPerSecond": 8000},
                "GlobalSecondaryIndexUpdates": [{"Update": {
                    "IndexName": "gsi", "WarmThroughput": {"ReadUnitsPerSecond": 13000}}}]
            })),
            0.25,
            1000.0,
        );
        let mut doc = json!({"TableName": "t"});
        store(&mut doc, &d);
        let mut back = desc_with_gsi();
        load(&doc, &mut back);
        assert_eq!(back.warm_throughput_record, d.warm_throughput_record);
        let rec = back.warm_throughput_record.expect("table record");
        assert_eq!(rec.read_units_per_second, Some(24000));
        assert_eq!(rec.updating_until, 1000.25);
        let g = back.global_secondary_indexes.unwrap().remove(0);
        assert_eq!(
            g.warm_throughput_record.unwrap().read_units_per_second,
            Some(13000)
        );
    }

    #[test]
    fn a_document_without_the_member_reads_as_never_set_and_a_removed_record_goes() {
        let mut d = desc_with_gsi();
        load(&json!({"TableName": "t"}), &mut d);
        assert!(d.warm_throughput_record.is_none());
        let mut doc = json!({KEY: {"t": {"ReadUnitsPerSecond": 1}}});
        store(&mut doc, &d);
        assert!(doc.get(KEY).is_none(), "no record, no member");
        // A member that does not parse is never set.
        load(&json!({KEY: {"t": "garbage"}}), &mut d);
        assert!(d.warm_throughput_record.is_none());
    }

    #[test]
    fn an_update_inside_the_window_keeps_the_previous_pair_and_the_larger_side() {
        let mut d = desc_with_gsi();
        let first = input(json!({"WarmThroughput": {"ReadUnitsPerSecond": 20000}}));
        apply(&mut d, &first, 5.0, 100.0);
        let lower = input(json!({"WarmThroughput": {"ReadUnitsPerSecond": 15000}}));
        apply(&mut d, &lower, 5.0, 101.0);
        let r = d.warm_throughput_record.unwrap();
        assert_eq!(r.read_units_per_second, Some(20000), "never lowered");
        assert_eq!(r.previous_read_units_per_second, None, "the window's start");
        assert!(r.is_updating_at(105.0));
    }

    #[test]
    fn a_gsi_create_stores_the_request_and_touches_sees_every_carrier() {
        let mut d = desc_with_gsi();
        let create = input(json!({"GlobalSecondaryIndexUpdates": [{"Create": {
            "IndexName": "gsi", "KeySchema": [{"AttributeName": "g", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
            "WarmThroughput": {"ReadUnitsPerSecond": 12500, "WriteUnitsPerSecond": 4500}}}]}));
        assert!(touches(&create));
        assert!(!touches(&input(json!({"DeletionProtectionEnabled": true}))));
        apply(&mut d, &create, 0.0, 50.0);
        let g = d.global_secondary_indexes.unwrap().remove(0);
        let r = g.warm_throughput_record.unwrap();
        assert_eq!(
            (r.read_units_per_second, r.write_units_per_second),
            (Some(12500), Some(4500))
        );
    }
}
