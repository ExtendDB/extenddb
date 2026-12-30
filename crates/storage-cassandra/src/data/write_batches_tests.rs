// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! How a write's units become batches.

use super::*;
use cdrs_tokio::consistency::Consistency;
use cdrs_tokio::types::value::Value;

fn statement(name: &str, len: usize) -> BatchQuery {
    let head = format!("INSERT INTO ks.{name} (v) VALUES ('");
    let tail = "')";
    let fill = len - head.len() - tail.len();
    BatchQuery::new(
        BatchQuerySubj::QueryString(format!("{head}{}{tail}", "x".repeat(fill))),
        QueryValues::SimpleValues(vec![]),
    )
}

fn names(groups: &[Vec<BatchQuery>]) -> Vec<Vec<String>> {
    groups
        .iter()
        .map(|group| {
            group
                .iter()
                .map(|query| match &query.subject {
                    BatchQuerySubj::QueryString(cql) => cql
                        .trim_start_matches("INSERT INTO ks.")
                        .split(' ')
                        .next()
                        .unwrap_or_default()
                        .to_owned(),
                    BatchQuerySubj::PreparedId(_) => panic!("built as CQL strings"),
                })
                .collect()
        })
        .collect()
}

/// Statements within the budget are the one batch the write always sent.
#[test]
fn units_within_the_budget_are_one_batch() {
    let units = vec![
        vec![statement("a", 100)],
        vec![statement("b", 200), statement("c", 300)],
    ];
    assert_eq!(names(&pack(units, 600)), vec![vec!["a", "b", "c"]]);
}

/// At the budget the statements still share a batch; one byte over, the
/// last unit moves to a batch of its own.
#[test]
fn the_budget_is_inclusive() {
    let at = vec![vec![statement("a", 300)], vec![statement("b", 300)]];
    assert_eq!(pack(at, 600).len(), 1);
    let over = vec![vec![statement("a", 300)], vec![statement("b", 301)]];
    assert_eq!(names(&pack(over, 600)), vec![vec!["a"], vec!["b"]]);
}

/// A unit over the budget runs alone, and the small units on either side
/// of it keep their order and share batches where they fit.
#[test]
fn a_large_unit_runs_alone_between_the_small_ones() {
    let units = vec![
        vec![statement("a", 100)],
        vec![statement("b", 100)],
        vec![statement("big", 5_000)],
        vec![statement("c", 100)],
        vec![statement("d", 100)],
    ];
    assert_eq!(
        names(&pack(units, 1_000)),
        vec![vec!["a", "b"], vec!["big"], vec!["c", "d"]]
    );
}

/// The statements of one unit stay together even past the budget: they
/// write one partition key, which Cassandra does not check for size.
#[test]
fn a_unit_is_never_split() {
    let units = vec![
        vec![statement("a", 100)],
        vec![statement("old", 800), statement("new", 800)],
    ];
    assert_eq!(
        names(&pack(units, 1_000)),
        vec![vec!["a"], vec!["old", "new"]]
    );
}

fn index(kind: &str, key: &str) -> IndexMeta {
    use extenddb_core::types::{KeyType, Projection, ProjectionType};
    let element = |name: &str, key_type| KeySchemaElement {
        attribute_name: name.to_owned(),
        key_type,
    };
    IndexMeta {
        index_name: format!("{kind}-{key}"),
        index_id: format!("{kind}_{key}"),
        index_type: kind.to_owned(),
        key_schema: if kind == "LSI" {
            vec![element("pk", KeyType::Hash), element(key, KeyType::Range)]
        } else {
            vec![element(key, KeyType::Hash)]
        },
        projection: Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
        propagation_delay_ms: Some(0),
    }
}

fn image(key: &str, value: &str) -> Item {
    use extenddb_core::types::AttributeValue;
    let mut item = Item::new();
    item.insert("pk".to_owned(), AttributeValue::S("p".to_owned()));
    item.insert(key.to_owned(), AttributeValue::S(value.to_owned()));
    item.insert("data".to_owned(), AttributeValue::S("x".repeat(30_000)));
    item
}

fn index_batches(index: &IndexMeta, old: &Item, new: &Item) -> Vec<QueryBatch> {
    use extenddb_core::types::ScalarAttributeType;
    let definitions: Vec<AttributeDefinition> = ["pk", "k"]
        .iter()
        .map(|name| AttributeDefinition {
            attribute_name: (*name).to_owned(),
            attribute_type: ScalarAttributeType::S,
        })
        .collect();
    let base = vec![KeySchemaElement {
        attribute_name: "pk".to_owned(),
        key_type: extenddb_core::types::KeyType::Hash,
    }];
    let mut units = Units::default();
    units
        .push_index_rows(
            "ks",
            &base,
            &definitions,
            std::slice::from_ref(index),
            Some(old),
            Some(new),
            0,
            Some(1),
        )
        .unwrap();
    units.into_batches(None).unwrap()
}

/// An LSI row that moves within its partition is deleted and written in one
/// batch, past the budget, so a strongly consistent read of the partition
/// sees the item in the old row or the new one.
#[test]
fn an_lsi_move_is_one_batch() {
    let batches = index_batches(&index("LSI", "k"), &image("k", "a"), &image("k", "b"));
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].request.queries.len(), 2);
}

/// A GSI row that moves to another partition key is two statements on two
/// partitions, which may not share a batch past the budget.
#[test]
fn a_gsi_move_to_another_partition_is_two_batches() {
    let batches = index_batches(&index("GSI", "k"), &image("k", "a"), &image("k", "b"));
    assert_eq!(batches.len(), 2);
}

/// Bound values count toward the budget, as the text does.
#[test]
fn bound_values_count() {
    let mut units = Units::default();
    units.push(
        "INSERT INTO ks.q (v) VALUES (?)".to_owned(),
        QueryValues::SimpleValues(vec![Value::from("y".repeat(BATCH_BUDGET_BYTES))]),
    );
    units.push(
        "INSERT INTO ks.r (v) VALUES (1)".to_owned(),
        QueryValues::SimpleValues(vec![]),
    );
    assert!(units.bytes() > BATCH_BUDGET_BYTES);
    assert_eq!(units.into_batches(None).unwrap().len(), 2);
}

/// Every batch is at `LOCAL_QUORUM` and `LOCAL_SERIAL` and carries the
/// write timestamp it was given.
#[test]
fn every_batch_carries_the_levels_and_the_timestamp() {
    let mut units = Units::default();
    for name in ["a", "b", "c"] {
        units.push(
            format!(
                "INSERT INTO ks.{name} (v) VALUES ('{}')",
                "x".repeat(15_000)
            ),
            QueryValues::SimpleValues(vec![]),
        );
    }
    let batches = units.into_batches(Some(1_700_000_000_000_000)).unwrap();
    assert_eq!(batches.len(), 3);
    for batch in &batches {
        // consistency-policy-ok: asserts the level the policy set.
        assert_eq!(batch.request.consistency, Consistency::LocalQuorum);
        assert_eq!(
            batch.request.serial_consistency,
            // consistency-policy-ok: asserts the level the policy set.
            Some(Consistency::LocalSerial)
        );
        assert_eq!(batch.request.timestamp, Some(1_700_000_000_000_000));
        assert!(crate::cassandra_util::batch_level_error(batch).is_none());
    }
}

fn record_units(sizes: &[(&str, usize)], record_at: usize) -> Units {
    let mut units = Units::default();
    for (index, (name, len)) in sizes.iter().enumerate() {
        let BatchQuerySubj::QueryString(cql) = statement(name, *len).subject else {
            unreachable!("built as CQL strings");
        };
        if index == record_at {
            units.push_record(cql, None, "account");
        } else {
            units.push(cql, QueryValues::SimpleValues(vec![]));
        }
    }
    units
}

fn record_batch(record: Option<RecordBatch>) -> Option<usize> {
    record.map(|record| record.batch)
}

/// Within the budget the record is in the one batch. Past it, the record is
/// in the batch its unit lands in, which is not the first when earlier units
/// fill a batch.
#[test]
fn the_record_is_in_the_batch_its_unit_lands_in() {
    let small = record_units(&[("a", 100), ("r", 200)], 1);
    let (batches, record) = small.into_record_batches(None).unwrap();
    assert_eq!((batches.len(), record_batch(record)), (1, Some(0)));

    let split = record_units(&[("a", 100), ("big", 30_000), ("r", 30_000)], 2);
    let (batches, record) = split.into_record_batches(None).unwrap();
    assert_eq!((batches.len(), record_batch(record)), (3, Some(2)));

    let first = record_units(&[("r", 30_000), ("a", 100), ("big", 30_000)], 0);
    let (batches, record) = first.into_record_batches(None).unwrap();
    assert_eq!((batches.len(), record_batch(record)), (3, Some(0)));

    let shared = record_units(&[("big", 30_000), ("a", 100), ("r", 200)], 2);
    let (batches, record) = shared.into_record_batches(None).unwrap();
    assert_eq!((batches.len(), record_batch(record)), (2, Some(1)));
}

/// Appended units keep their record at its place after the units before
/// them, as a claimed write appends its effects to its base row.
#[test]
fn an_appended_record_keeps_its_place() {
    let mut base = record_units(&[("base", 30_000)], usize::MAX);
    base.append(record_units(&[("ttl", 100), ("r", 30_000)], 1));
    let (batches, record) = base.into_record_batches(Some(1)).unwrap();
    assert_eq!((batches.len(), record_batch(record)), (3, Some(2)));

    let mut base = record_units(&[("a", 100), ("b", 100)], usize::MAX);
    base.append(record_units(&[("r", 30_000)], 0));
    let (batches, record) = base.into_record_batches(None).unwrap();
    assert_eq!((batches.len(), record_batch(record)), (2, Some(1)));
}

/// A held delete's steps are one batch each; empty steps are skipped, and
/// the record is in its own step's batch.
#[test]
fn a_sequence_has_its_record_in_its_step() {
    let steps = vec![
        (record_units(&[("effects", 100)], usize::MAX), Some(1)),
        (Units::default(), Some(1)),
        (record_units(&[("r", 30_000)], 0), Some(1)),
        (record_units(&[("row", 100)], usize::MAX), Some(2)),
    ];
    let (batches, record) = sequence_batches(steps).unwrap();
    assert_eq!((batches.len(), record_batch(record)), (3, Some(1)));
    assert_eq!(batches[2].request.timestamp, Some(2));
}
