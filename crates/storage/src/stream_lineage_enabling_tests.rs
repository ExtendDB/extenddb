// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The stream of a table that is still `CREATING` (measured in us-east-1 on
//! 2026-12-28): DescribeStream answers `ENABLING` with no shards, also with a
//! `Limit` or an `ExclusiveStartShardId`, and GetShardIterator answers that
//! the stream does not exist. Once the table is `ACTIVE`, the stream is
//! `ENABLED` with its shards.

use super::*;
use extenddb_core::types::StreamDescription;
use crate::util::STREAM_DOES_NOT_EXIST;

const TID: &str = "0865b556-c8dd-433c-bb2a-f6a8fb6b6e65";
const LABEL: &str = "2026-12-28T19:47:27.777";

fn table(status: &str) -> TableStreamRow {
    TableStreamRow {
        table_name: "t1678".to_owned(),
        table_id: TID.to_owned(),
        table_status: status.to_owned(),
        stream_label: Some(LABEL.to_owned()),
        stream_specification: Some(StreamSpecification {
            stream_enabled: true,
            stream_view_type: Some(StreamViewType::NewImage),
        }),
    }
}

fn shards() -> Vec<ShardRow> {
    (0..SHARDS_PER_STREAM)
        .map(|i| ShardRow {
            table_id: TID.to_owned(),
            shard_id: shard_id(TID, LABEL, StreamViewType::NewImage, i).unwrap(),
            parent_shard_id: None,
            starting_sequence_number: "0".repeat(21),
            ending_sequence_number: None,
        })
        .collect()
}

fn describe(t: &TableStreamRow, limit: Option<i64>, start: Option<&str>) -> StreamDescription {
    describe_stream(
        "arn".into(),
        t,
        Vec::new(),
        LABEL.into(),
        &shards(),
        limit,
        start,
    )
    .unwrap()
}

#[test]
fn a_creating_table_has_an_enabling_stream() {
    assert!(matches!(
        stream_status(&table("CREATING"), LABEL),
        StreamStatus::Enabling
    ));
}

#[test]
fn an_enabling_stream_lists_no_shards() {
    let t = table("CREATING");
    let first = shards()[0].shard_id.clone();
    for (limit, start) in [(None, None), (Some(1), None), (None, Some(first.as_str()))] {
        let d = describe(&t, limit, start);
        assert_eq!(d.stream_view_type, StreamViewType::NewImage);
        assert!(d.shards.is_empty(), "{limit:?} {start:?}");
        assert!(d.last_evaluated_shard_id.is_none(), "{limit:?} {start:?}");
    }
}

#[test]
fn an_enabling_stream_has_no_shard_to_read() {
    let t = table("CREATING");
    for id in [
        shards()[0].shard_id.as_str(),
        "shardId-00000001700000000000-00000000",
    ] {
        match validate_shard(Some(&t), LABEL, &shards(), id) {
            Err(StorageError::TableNotFound(m)) => assert_eq!(m, STREAM_DOES_NOT_EXIST),
            other => panic!("{id}: {other:?}"),
        }
    }
}

/// A table that is UPDATING (for example for a GSI create) keeps its stream
/// ENABLED with its shards (measured in us-east-1 on 2026-12-28, two tables),
/// and so does an ACTIVE one.
#[test]
fn an_active_or_updating_table_has_an_enabled_stream_with_its_shards() {
    for status in ["ACTIVE", "UPDATING"] {
        let t = table(status);
        let d = describe(&t, None, None);
        assert!(matches!(d.stream_status, StreamStatus::Enabled), "{status}");
        assert_eq!(d.shards.len(), SHARDS_PER_STREAM as usize, "{status}");
        let p1 = describe(&t, Some(1), None);
        assert_eq!(p1.shards.len(), 1, "{status}");
        assert_eq!(
            p1.last_evaluated_shard_id,
            Some(p1.shards[0].shard_id.clone()),
            "{status}"
        );
        let first = shards()[0].shard_id.clone();
        assert!(
            validate_shard(Some(&t), LABEL, &shards(), &first)
                .unwrap()
                .is_none(),
            "{status}"
        );
    }
}

/// A DELETING table's stream is DISABLING and keeps listing its shards.
#[test]
fn a_deleting_table_has_a_disabling_stream_with_its_shards() {
    let d = describe(&table("DELETING"), None, None);
    assert!(matches!(d.stream_status, StreamStatus::Disabling));
    assert_eq!(d.shards.len(), SHARDS_PER_STREAM as usize);
}
