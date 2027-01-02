// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `closed_shard::has_no_more` against a store that answers each call as the
//! test sets it, including a record that lands between the two reads.

use std::collections::BTreeMap;
use std::sync::Mutex;

use extenddb_core::types::{
    DescribeStreamInput, StreamDescription, StreamEventName, StreamRecord, StreamRecordData,
    StreamViewType,
};
use extenddb_storage::BoxedFuture as BoxFuture;
use extenddb_storage::error::StorageError;
use extenddb_storage::{StreamEngine, StreamListResult, StreamRecordsResult};

use super::closed_shard::{ends_shard, has_no_more};

struct Shard {
    /// The answer of `validate_shard`: the ending number of a closed shard.
    validated: Result<Option<String>, StorageError>,
    /// The answer of the one read `has_no_more` makes.
    reread: Mutex<Option<StreamRecordsResult>>,
    reads: Mutex<Vec<(Option<String>, i64)>>,
    /// The answer of `closed_shard_stops_growing`.
    stops: bool,
}

impl Shard {
    fn new(validated: Result<Option<String>, StorageError>, reread: StreamRecordsResult) -> Self {
        Self {
            validated,
            reread: Mutex::new(Some(reread)),
            reads: Mutex::new(Vec::new()),
            stops: true,
        }
    }
}

fn record() -> StreamRecord {
    StreamRecord {
        event_id: String::new(),
        event_name: StreamEventName::Insert,
        event_version: "1.1".to_owned(),
        event_source: "aws:dynamodb".to_owned(),
        aws_region: "us-east-1".to_owned(),
        dynamodb: StreamRecordData {
            approximate_creation_date_time: 0,
            keys: BTreeMap::new(),
            new_image: None,
            old_image: None,
            sequence_number: "7".to_owned(),
            size_bytes: 1,
            stream_view_type: StreamViewType::KeysOnly,
        },
        user_identity: None,
    }
}

impl StreamEngine for Shard {
    fn write_stream_record(
        &self,
        _: &str,
        _: &StreamRecord,
        _: &str,
        _: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>> {
        unreachable!()
    }
    fn get_stream_records(
        &self,
        _: &str,
        _: &str,
        _: &str,
        after: Option<&str>,
        limit: i64,
    ) -> BoxFuture<'_, StreamRecordsResult> {
        self.reads
            .lock()
            .unwrap()
            .push((after.map(str::to_owned), limit));
        let answer = self.reread.lock().unwrap().take().expect("one read only");
        Box::pin(async move { answer })
    }
    fn describe_stream(
        &self,
        _: &str,
        _: &DescribeStreamInput,
    ) -> BoxFuture<'_, Result<StreamDescription, StorageError>> {
        unreachable!()
    }
    fn list_streams(
        &self,
        _: &str,
        _: Option<&str>,
        _: i64,
        _: Option<&str>,
    ) -> BoxFuture<'_, StreamListResult> {
        unreachable!()
    }
    fn cleanup_expired_stream_records(&self, _: i64) -> BoxFuture<'_, Result<u64, StorageError>> {
        unreachable!()
    }
    fn assign_shard(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> BoxFuture<'_, Result<String, StorageError>> {
        unreachable!()
    }
    fn next_sequence_number(&self, _: &str) -> BoxFuture<'_, Result<String, StorageError>> {
        unreachable!()
    }
    fn closed_shard_stops_growing(&self) -> bool {
        self.stops
    }
    fn validate_shard(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        let answer = match &self.validated {
            Ok(v) => Ok(v.clone()),
            Err(_) => Err(StorageError::TableNotFound("gone".to_owned())),
        };
        Box::pin(async move { answer })
    }
    fn latest_sequence_number(
        &self,
        _: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        unreachable!()
    }
    fn first_sequence_number_at_or_after(
        &self,
        _: &str,
        _: i64,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>> {
        unreachable!()
    }
}

async fn run(shard: &Shard) -> bool {
    has_no_more(shard, "acct", "arn", "shard", Some("5")).await
}

#[tokio::test]
async fn a_closed_shard_with_no_record_after_the_last_one_has_no_more() {
    let shard = Shard::new(Ok(Some("5".to_owned())), Ok((vec![], None)));
    assert!(run(&shard).await);
    assert_eq!(*shard.reads.lock().unwrap(), [(Some("5".to_owned()), 1)]);
}

#[tokio::test]
async fn a_record_that_landed_between_the_reads_keeps_the_iterator() {
    let shard = Shard::new(Ok(Some("6".to_owned())), Ok((vec![record()], None)));
    assert!(!run(&shard).await);
}

#[tokio::test]
async fn an_open_shard_is_not_read_again() {
    let shard = Shard::new(Ok(None), Ok((vec![], None)));
    assert!(!run(&shard).await);
    assert!(shard.reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_shard_the_store_does_not_resolve_counts_as_open() {
    let shard = Shard::new(
        Err(StorageError::TableNotFound(String::new())),
        Ok((vec![], None)),
    );
    assert!(!run(&shard).await);
    assert!(shard.reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_failed_second_read_keeps_the_iterator() {
    let shard = Shard::new(
        Ok(Some("5".to_owned())),
        Err(StorageError::TableNotFound(String::new())),
    );
    assert!(!run(&shard).await);
}

async fn ends(shard: &Shard, limit: i64) -> bool {
    ends_shard(shard, "acct", "arn", "shard", Some("5"), limit).await
}

#[tokio::test]
async fn a_page_ends_the_shard_from_limit_100() {
    let shard = Shard::new(Ok(Some("5".to_owned())), Ok((vec![], None)));
    assert!(ends(&shard, 100).await);
    let shard = Shard::new(Ok(Some("5".to_owned())), Ok((vec![], None)));
    assert!(ends(&shard, 1000).await);
}

#[tokio::test]
async fn a_page_below_limit_100_keeps_the_iterator_without_a_read() {
    let shard = Shard::new(Ok(Some("5".to_owned())), Ok((vec![], None)));
    assert!(!ends(&shard, 99).await);
    assert!(shard.reads.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_backend_whose_closed_shards_may_grow_keeps_the_iterator() {
    let mut shard = Shard::new(Ok(Some("5".to_owned())), Ok((vec![], None)));
    shard.stops = false;
    assert!(!ends(&shard, 1000).await);
    assert!(shard.reads.lock().unwrap().is_empty());
}
