// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DynamoDB` Streams types — stream records, shard iterators, and API input/output.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use super::attribute_value::AttributeValue;
use super::item::{Item, item_size_bytes};
use super::table::StreamViewType;

/// Event type for a stream record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StreamEventName {
    Insert,
    Modify,
    Remove,
}

impl StreamEventName {
    /// The record a write from `old` to `new` gets, or `None` when it gets
    /// none: a write that finds and leaves no item, or one that leaves the
    /// item as it was. The service writes no record for a write that leaves
    /// the item unchanged, in every view type and through every write
    /// operation (measured 2026-12-28, us-east-1).
    #[must_use]
    pub fn of_write(old: Option<&Item>, new: Option<&Item>) -> Option<Self> {
        match (old, new) {
            (None, Some(_)) => Some(Self::Insert),
            (Some(old), Some(new)) if old != new => Some(Self::Modify),
            (Some(_), None) => Some(Self::Remove),
            _ => None,
        }
    }
}

/// Shard iterator type for `GetShardIterator`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ShardIteratorType {
    TrimHorizon,
    Latest,
    AtSequenceNumber,
    AfterSequenceNumber,
    /// Start at the first record whose creation time is at or after
    /// `GetShardIteratorInput::timestamp`.
    AtTimestamp,
}

/// Stream status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StreamStatus {
    Enabling,
    Enabled,
    Disabling,
    Disabled,
}

/// The DynamoDB-specific portion of a stream record.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamRecordData {
    #[serde(rename = "ApproximateCreationDateTime")]
    pub approximate_creation_date_time: i64,
    #[serde(rename = "Keys")]
    pub keys: BTreeMap<String, AttributeValue>,
    #[serde(rename = "NewImage", skip_serializing_if = "Option::is_none")]
    pub new_image: Option<BTreeMap<String, AttributeValue>>,
    #[serde(rename = "OldImage", skip_serializing_if = "Option::is_none")]
    pub old_image: Option<BTreeMap<String, AttributeValue>>,
    #[serde(rename = "SequenceNumber")]
    pub sequence_number: String,
    /// What a writer stores is the size of the item the write left, which
    /// `GetRecords` cuts a page by. The answer carries
    /// [`stream_record_size_bytes`] instead.
    #[serde(rename = "SizeBytes")]
    pub size_bytes: i64,
    #[serde(rename = "StreamViewType")]
    pub stream_view_type: StreamViewType,
}

/// The `SizeBytes` of a stream record: the size of `Keys` plus the size of
/// each image the record carries, as `DynamoDB` Streams counts it.
#[must_use]
pub fn stream_record_size_bytes(
    keys: &BTreeMap<String, AttributeValue>,
    new_image: Option<&BTreeMap<String, AttributeValue>>,
    old_image: Option<&BTreeMap<String, AttributeValue>>,
) -> i64 {
    let bytes = [Some(keys), new_image, old_image]
        .into_iter()
        .flatten()
        .map(item_size_bytes)
        .sum::<usize>();
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

/// Identity of the principal that triggered a stream record.
///
/// For TTL-originated deletions, `DynamoDB` sets `Type` to `"Service"` and
/// `PrincipalId` to `"dynamodb.amazonaws.com"`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserIdentity {
    #[serde(rename = "Type")]
    pub identity_type: String,
    #[serde(rename = "PrincipalId")]
    pub principal_id: String,
}

/// A full stream record as returned by `GetRecords`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamRecord {
    #[serde(rename = "eventID")]
    pub event_id: String,
    #[serde(rename = "eventName")]
    pub event_name: StreamEventName,
    #[serde(rename = "eventVersion")]
    pub event_version: String,
    #[serde(rename = "eventSource")]
    pub event_source: String,
    #[serde(rename = "awsRegion")]
    pub aws_region: String,
    #[serde(rename = "dynamodb")]
    pub dynamodb: StreamRecordData,
    #[serde(rename = "userIdentity", skip_serializing_if = "Option::is_none")]
    pub user_identity: Option<UserIdentity>,
}

/// Shard description within a stream.
#[derive(Debug, Clone, Serialize)]
pub struct Shard {
    #[serde(rename = "ShardId")]
    pub shard_id: String,
    #[serde(rename = "ParentShardId", skip_serializing_if = "Option::is_none")]
    pub parent_shard_id: Option<String>,
    #[serde(rename = "SequenceNumberRange")]
    pub sequence_number_range: SequenceNumberRange,
}

/// Sequence number range for a shard.
#[derive(Debug, Clone, Serialize)]
pub struct SequenceNumberRange {
    #[serde(rename = "StartingSequenceNumber")]
    pub starting_sequence_number: String,
    #[serde(
        rename = "EndingSequenceNumber",
        skip_serializing_if = "Option::is_none"
    )]
    pub ending_sequence_number: Option<String>,
}

/// Stream description returned by `DescribeStream`.
#[derive(Debug, Clone, Serialize)]
pub struct StreamDescription {
    #[serde(rename = "StreamArn")]
    pub stream_arn: String,
    #[serde(rename = "StreamLabel")]
    pub stream_label: String,
    /// When the stream was requested, epoch seconds. The service returns it
    /// on every stream, enabled or disabled. Backends leave it `None`; the
    /// engine derives it from `stream_label` at the response boundary.
    #[serde(
        rename = "CreationRequestDateTime",
        skip_serializing_if = "Option::is_none"
    )]
    pub creation_request_date_time: Option<f64>,
    #[serde(rename = "StreamStatus")]
    pub stream_status: StreamStatus,
    #[serde(rename = "StreamViewType")]
    pub stream_view_type: StreamViewType,
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "KeySchema")]
    pub key_schema: Vec<super::key_schema::KeySchemaElement>,
    #[serde(rename = "Shards")]
    pub shards: Vec<Shard>,
    #[serde(
        rename = "LastEvaluatedShardId",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_evaluated_shard_id: Option<String>,
}

/// A stream summary returned by `ListStreams`.
#[derive(Debug, Clone, Serialize)]
pub struct StreamSummary {
    #[serde(rename = "StreamArn")]
    pub stream_arn: String,
    #[serde(rename = "StreamLabel")]
    pub stream_label: String,
    #[serde(rename = "TableName")]
    pub table_name: String,
}

// --- API Input/Output types ---

/// `DescribeStream` request.
#[derive(Debug, Deserialize)]
pub struct DescribeStreamInput {
    #[serde(rename = "StreamArn")]
    pub stream_arn: String,
    #[serde(rename = "Limit", default)]
    pub limit: Option<i64>,
    #[serde(rename = "ExclusiveStartShardId", default)]
    pub exclusive_start_shard_id: Option<String>,
}

/// `DescribeStream` response.
#[derive(Debug, Serialize)]
pub struct DescribeStreamOutput {
    #[serde(rename = "StreamDescription")]
    pub stream_description: StreamDescription,
}

/// `ListStreams` request.
#[derive(Debug, Deserialize)]
pub struct ListStreamsInput {
    #[serde(rename = "TableName", default)]
    pub table_name: Option<String>,
    #[serde(rename = "Limit", default)]
    pub limit: Option<i64>,
    #[serde(rename = "ExclusiveStartStreamArn", default)]
    pub exclusive_start_stream_arn: Option<String>,
}

/// `ListStreams` response.
#[derive(Debug, Serialize)]
pub struct ListStreamsOutput {
    #[serde(rename = "Streams")]
    pub streams: Vec<StreamSummary>,
    #[serde(
        rename = "LastEvaluatedStreamArn",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_evaluated_stream_arn: Option<String>,
}

/// `GetShardIterator` request.
#[derive(Debug, Deserialize)]
pub struct GetShardIteratorInput {
    #[serde(rename = "StreamArn")]
    pub stream_arn: String,
    #[serde(rename = "ShardId")]
    pub shard_id: String,
    #[serde(rename = "ShardIteratorType")]
    pub shard_iterator_type: ShardIteratorType,
    #[serde(rename = "SequenceNumber", default)]
    pub sequence_number: Option<String>,
    /// Epoch seconds, fractional milliseconds allowed. Used with
    /// `AT_TIMESTAMP`; the service refuses it with every other type.
    #[serde(rename = "Timestamp", default)]
    pub timestamp: Option<f64>,
}

/// `GetShardIterator` response.
#[derive(Debug, Serialize)]
pub struct GetShardIteratorOutput {
    #[serde(rename = "ShardIterator", skip_serializing_if = "Option::is_none")]
    pub shard_iterator: Option<String>,
}

/// `GetRecords` request.
#[derive(Debug, Deserialize)]
pub struct GetRecordsInput {
    /// `None` when the request leaves it out or sends null. No `default`, so
    /// an array body still needs both elements.
    #[serde(rename = "ShardIterator")]
    pub shard_iterator: Option<String>,
    #[serde(rename = "Limit", default)]
    pub limit: Option<i64>,
}

/// `GetRecords` response.
#[derive(Debug, Serialize)]
pub struct GetRecordsOutput {
    #[serde(rename = "Records")]
    pub records: Vec<StreamRecord>,
    #[serde(rename = "NextShardIterator", skip_serializing_if = "Option::is_none")]
    pub next_shard_iterator: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_write_that_leaves_the_item_unchanged_gets_no_record() {
        let item = |v: &str| -> Item { [("a".to_owned(), AttributeValue::S(v.to_owned()))].into() };
        let (x, y) = (item("x"), item("y"));
        let of = StreamEventName::of_write;
        assert_eq!(of(None, Some(&x)), Some(StreamEventName::Insert));
        assert_eq!(of(Some(&x), Some(&y)), Some(StreamEventName::Modify));
        assert_eq!(of(Some(&x), None), Some(StreamEventName::Remove));
        assert_eq!(of(Some(&x), Some(&x.clone())), None);
        assert_eq!(of(None, None), None);

        let one = |v: AttributeValue| -> Item { [("a".to_owned(), v)].into() };
        let n = |v: &str| AttributeValue::N(v.to_owned());
        let changes = [
            (n("1"), n("2")),
            (AttributeValue::B(vec![0, 1]), AttributeValue::B(vec![0, 2])),
            (
                AttributeValue::L(vec![n("1"), n("2")]),
                AttributeValue::L(vec![n("2"), n("1")]),
            ),
            (
                AttributeValue::M([("x".to_owned(), n("1"))].into()),
                AttributeValue::M([("x".to_owned(), n("2"))].into()),
            ),
        ];
        for (old, new) in changes {
            let (old, new) = (one(old), one(new));
            assert_eq!(of(Some(&old), Some(&new)), Some(StreamEventName::Modify));
            assert_eq!(of(Some(&old), Some(&old.clone())), None);
        }
    }

    #[test]
    fn user_identity_serializes_correctly() {
        let identity = UserIdentity {
            identity_type: "Service".to_owned(),
            principal_id: "dynamodb.amazonaws.com".to_owned(),
        };
        let json = serde_json::to_value(&identity).unwrap();
        assert_eq!(json["Type"], "Service");
        assert_eq!(json["PrincipalId"], "dynamodb.amazonaws.com");
    }

    #[test]
    fn stream_record_with_user_identity() {
        let record = StreamRecord {
            event_id: "test".to_owned(),
            event_name: StreamEventName::Remove,
            event_version: "1.1".to_owned(),
            event_source: "aws:dynamodb".to_owned(),
            aws_region: "us-east-1".to_owned(),
            dynamodb: StreamRecordData {
                approximate_creation_date_time: 0,
                keys: BTreeMap::new(),
                new_image: None,
                old_image: None,
                sequence_number: "1".to_owned(),
                size_bytes: 0,
                stream_view_type: super::super::table::StreamViewType::NewAndOldImages,
            },
            user_identity: Some(UserIdentity {
                identity_type: "Service".to_owned(),
                principal_id: "dynamodb.amazonaws.com".to_owned(),
            }),
        };
        let json = serde_json::to_value(&record).unwrap();
        let ui = &json["userIdentity"];
        assert_eq!(ui["Type"], "Service");
        assert_eq!(ui["PrincipalId"], "dynamodb.amazonaws.com");
    }

    #[test]
    fn stream_record_without_user_identity_omits_field() {
        let record = StreamRecord {
            event_id: "test".to_owned(),
            event_name: StreamEventName::Insert,
            event_version: "1.1".to_owned(),
            event_source: "aws:dynamodb".to_owned(),
            aws_region: "us-east-1".to_owned(),
            dynamodb: StreamRecordData {
                approximate_creation_date_time: 0,
                keys: BTreeMap::new(),
                new_image: None,
                old_image: None,
                sequence_number: "1".to_owned(),
                size_bytes: 0,
                stream_view_type: super::super::table::StreamViewType::NewAndOldImages,
            },
            user_identity: None,
        };
        let json = serde_json::to_value(&record).unwrap();
        assert!(json.get("userIdentity").is_none());
    }

    #[test]
    fn size_bytes_counts_keys_and_each_image() {
        let key = BTreeMap::from([("pk".to_owned(), AttributeValue::S("k2".to_owned()))]);
        let mut full = key.clone();
        full.insert("v".to_owned(), AttributeValue::S("abc".to_owned()));
        assert_eq!(stream_record_size_bytes(&key, None, None), 4);
        assert_eq!(stream_record_size_bytes(&key, Some(&full), None), 4 + 8);
        assert_eq!(
            stream_record_size_bytes(&key, Some(&full), Some(&key)),
            4 + 8 + 4
        );
    }
}
