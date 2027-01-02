// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DynamoDB` Streams operation handlers.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    DescribeStreamInput, DescribeStreamOutput, GetRecordsInput, GetRecordsOutput,
    GetShardIteratorInput, GetShardIteratorOutput, ListStreamsInput, ListStreamsOutput,
    ShardIteratorType, StreamDescription, StreamEventName, StreamRecord, StreamRecordData,
    saturated_int32, stream_record_size_bytes,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::stream_label_creation_date_time;
use serde_json::Value;

use crate::OperationContext;
use crate::serialize_output;
use crate::streams_iterator_params as iterator_params;
use crate::streams_sequence_number::{report_shards, reported_number};

/// Largest `Limit` `DescribeStream` accepts. The API Reference gives the
/// range 1 to 100 ("The upper limit is 100", minimum value 1,
/// <https://docs.aws.amazon.com/amazondynamodb/latest/APIReference/API_streams_DescribeStream.html>);
/// the service's refusals are quoted in `streams/describe_limit_tests.rs`.
const DESCRIBE_STREAM_LIMIT_MAX: i64 = 100;

/// Handle `DescribeStream`.
///
/// # Errors
///
/// Returns [`DynamoDbError::ResourceNotFoundException`] if the stream does not exist.
/// Returns [`DynamoDbError::ValidationException`] on invalid input, including
/// a `Limit` below 1 or above 100 (above 100 only without a `ShardFilter`).
/// An `ExclusiveStartShardId` over 65 characters that is not a shard of the
/// stream is refused too ([`start_over_max`]).
/// Returns HTTP 500 for a `ShardFilter` without `Type` or `ShardId`, as the
/// service does (`streams/describe_filter.rs`).
pub async fn handle_describe_stream(
    mut body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    // An absent or null StreamArn is answered as an empty one, after any
    // member of the wrong type (measured 2026-12-18).
    if let Some(members) = body.as_object_mut()
        && members.get("StreamArn").is_none_or(Value::is_null)
    {
        members.insert("StreamArn".to_owned(), Value::String(String::new()));
    }
    let filter = describe_filter::read(&body);
    let input: DescribeStreamInput = serde_json::from_value(body)
        .map_err(|e| DynamoDbError::SerializationException(e.to_string()))?;
    let filter = filter?;
    // An empty StreamArn is refused before any member constraint (measured
    // 2026-12-12); the server refuses a malformed one before the handler.
    extenddb_storage::util::parse_stream_arn(&input.stream_arn).map_err(storage_to_dynamo)?;
    // The service names every failed member constraint in one message before
    // it looks the stream up, and refuses a Limit above 100 only once it has
    // found the stream (measured in us-east-1; the answers are quoted in
    // streams/describe_limit_tests.rs).
    let mut clauses = Vec::new();
    let start_len = input
        .exclusive_start_shard_id
        .as_deref()
        .map(|s| s.chars().count());
    if start_len.is_some_and(|n| n < SHARD_ID_MIN_LEN) {
        clauses.push(clause(
            "exclusiveStartShardId",
            "have length greater than or equal to 28",
        ));
    } else if let Some(start) = input.exclusive_start_shard_id.as_deref()
        && start_over_max(
            ctx.storage.as_ref(),
            &ctx.account_id,
            &input.stream_arn,
            start,
        )
        .await?
    {
        clauses.push(clause(
            "exclusiveStartShardId",
            "have length less than or equal to 65",
        ));
    }
    clauses.extend(describe_filter::clauses(filter.as_ref()));
    if input.limit.is_some_and(|limit| limit < 1) {
        clauses.push(clause("limit", "have value greater than or equal to 1"));
    }
    if !clauses.is_empty() {
        return Err(DynamoDbError::ValidationException(
            extenddb_core::error::validation_errors_detected(&clauses),
        ));
    }
    let width = ctx.storage.sequence_number_width();
    if let Some(filter) = &filter {
        let mut stream_description =
            with_creation_request_date_time(describe_filter::describe(ctx, &input, filter).await?);
        report_shards(&mut stream_description.shards, width);
        return serialize_output(&DescribeStreamOutput { stream_description });
    }

    let mut desc = ctx
        .storage
        .describe_stream(&ctx.account_id, &input)
        .await
        .map_err(storage_to_dynamo)?;
    if input
        .limit
        .is_some_and(|limit| limit > DESCRIBE_STREAM_LIMIT_MAX)
    {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Limit cannot be greater than \
             the maximum: {DESCRIBE_STREAM_LIMIT_MAX}"
        )));
    }
    report_shards(&mut desc.shards, width);

    let output = DescribeStreamOutput {
        stream_description: with_creation_request_date_time(desc),
    };
    serialize_output(&output)
}

/// The service returns `CreationRequestDateTime` on every stream, enabled or
/// disabled. The label is the creation instant to the millisecond, so it is
/// derived here for every backend rather than stored by each.
fn with_creation_request_date_time(mut desc: StreamDescription) -> StreamDescription {
    desc.creation_request_date_time = stream_label_creation_date_time(&desc.stream_label);
    desc
}

/// Shortest `ExclusiveStartStreamArn` of `ListStreams` the service accepts
/// (measured 2026-10-24 and 2026-11-21 in us-east-1). The bounds count
/// characters (code points), not bytes and not UTF-16 code units. DynamoDB
/// Streams in us-east-1 (2026-12-12 and 2026-12-13, each value twice) gives
/// the minimum length sentence for 18 and 19 U+1F600 (36 and 38 code units)
/// and for `x` then 18 U+1F600 (19 characters, 37 code units). It gives
/// `Invalid StreamArn` for 512 and 513 U+1F600 (1024 and 1026 code units)
/// and for 1023 `x` then U+1F600 (1024 characters, 1025 code units).
pub const LIST_STREAMS_START_ARN_MIN_LEN: usize = 37;

/// Longest `ExclusiveStartStreamArn` of `ListStreams` the service accepts,
/// counted as the minimum is. A value of 1025 characters is refused
/// (measured 2026-11-21 in us-east-1). A value of exactly 1024 passes the
/// length check and gets `Invalid StreamArn` when it is not a stream ARN
/// (measured 2026-11-20 in us-east-1 for a stream ARN padded with `0`, #1888,
/// and 2026-12-12 for `x` repeated 1024 times and `é` repeated 1024 times).
pub const LIST_STREAMS_START_ARN_MAX_LEN: usize = 1024;

/// The length of a `ListStreams` start ARN as the two bounds count it.
fn start_arn_len(start: &str) -> usize {
    start.chars().count()
}

/// Whether a `ListStreams` start ARN is within the length bounds. The server
/// gate and `member_clauses` both use it, so the range is stated once.
#[must_use]
pub fn list_streams_start_arn_in_bounds(start: &str) -> bool {
    (LIST_STREAMS_START_ARN_MIN_LEN..=LIST_STREAMS_START_ARN_MAX_LEN)
        .contains(&start_arn_len(start))
}

/// The member constraint faults of a `ListStreams` request, `limit` first.
/// The service lists every one under one `N validation errors detected`
/// (measured 2026-11-21 in us-east-1 for `Limit` 0 beside a start ARN under
/// 37 characters, and on 2026-12-12 for `Limit` 0 beside 1025 characters,
/// with the members sent in either order). `Limit` above 100 is clamped to
/// 100 later. The service refuses it with `One or more parameter values were
/// invalid: Limit cannot be greater than the maximum allowed size: 100` (#621,
/// measured 2026-10-27).
fn member_clauses(limit: Option<i64>, start: Option<&str>) -> Vec<String> {
    let mut clauses = Vec::new();
    if limit.is_some_and(|l| l < 1) {
        clauses.push(clause("limit", "have value greater than or equal to 1"));
    }
    if let Some(start) = start
        && !list_streams_start_arn_in_bounds(start)
    {
        clauses.push(if start_arn_len(start) < LIST_STREAMS_START_ARN_MIN_LEN {
            clause(
                "exclusiveStartStreamArn",
                "have length greater than or equal to 37",
            )
        } else {
            clause(
                "exclusiveStartStreamArn",
                "have length less than or equal to 1024",
            )
        });
    }
    clauses
}

/// The `ListStreams` member constraint error for a request's `Limit` and
/// start ARN, or `None` when both pass. The server gate calls this for a
/// start ARN outside the length bounds that it refuses before the IAM
/// decision, so the answer is the one the handler gives.
#[must_use]
pub fn list_streams_member_error(limit: Option<i64>, start: Option<&str>) -> Option<DynamoDbError> {
    let clauses = member_clauses(limit, start);
    (!clauses.is_empty()).then(|| {
        DynamoDbError::ValidationException(extenddb_core::error::validation_errors_detected(
            &clauses,
        ))
    })
}

/// Handle `ListStreams`.
///
/// `Limit` below 1 and a start ARN under 37 or over 1024 characters are
/// refused together, before any lookup.
///
/// # Errors
///
/// Returns [`DynamoDbError::ValidationException`] on invalid input.
pub async fn handle_list_streams(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    let input: ListStreamsInput = serde_json::from_value(body)
        .map_err(|e| DynamoDbError::SerializationException(e.to_string()))?;
    if let Some(err) =
        list_streams_member_error(input.limit, input.exclusive_start_stream_arn.as_deref())
    {
        return Err(err);
    }

    let limit = input.limit.unwrap_or(100).min(100);
    let (streams, last_arn) = ctx
        .storage
        .list_streams(
            &ctx.account_id,
            input.table_name.as_deref(),
            limit,
            input.exclusive_start_stream_arn.as_deref(),
        )
        .await
        .map_err(storage_to_dynamo)?;

    let output = ListStreamsOutput {
        streams,
        last_evaluated_stream_arn: last_arn,
    };
    serialize_output(&output)
}

/// Handle `GetShardIterator`.
///
/// Encodes the shard ID and starting position into an iterator token
/// ([`encode_shard_iterator`]).
///
/// Validation runs in the service's order, measured 2026-10-23, 2026-11-20 and
/// 2026-11-23 (us-east-1): the members' JSON types, then the `StreamArn`
/// presence, then the model's constraints in one message (`SequenceNumber`
/// length, `ShardIteratorType` null or enum, `ShardId` null or length), then
/// the parameter rules per type, then stream and shard existence, then the
/// `SequenceNumber` refusal of `TRIM_HORIZON` and `LATEST`, then the form check
/// of the `SequenceNumber` of `AT_SEQUENCE_NUMBER` and `AFTER_SEQUENCE_NUMBER`.
///
/// # Errors
///
/// Returns [`DynamoDbError::ResourceNotFoundException`] if the stream/shard does not exist.
/// Returns [`DynamoDbError::ValidationException`] on invalid input.
pub async fn handle_get_shard_iterator(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    iterator_params::check_member_shapes(&body)?;
    constraint_violations(&body)?;

    let input: GetShardIteratorInput =
        serde_json::from_value(body).map_err(crate::deserialize_error)?;
    let shard_len = input.shard_id.chars().count();
    let at_timestamp_ms = iterator_params::validate_iterator_parameters(&input)?;

    // Validate the stream and shard exist before issuing an iterator.
    let ending = ctx
        .storage
        .validate_shard(&ctx.account_id, &input.stream_arn, &input.shard_id)
        .await
        .map_err(|e| shard_lookup_error(shard_len, e))?;
    iterator_params::refuse_sequence_number_after_shard(&input)?;

    let width = ctx.storage.sequence_number_width();
    let seq = match input.shard_iterator_type {
        ShardIteratorType::TrimHorizon => String::new(),
        ShardIteratorType::Latest => {
            // Resolve to the current max sequence number so only records
            // written after this point are returned by GetRecords.
            ctx.storage
                .latest_sequence_number(&input.shard_id)
                .await
                .map_err(storage_to_dynamo)?
                .unwrap_or_default()
        }
        ShardIteratorType::AtSequenceNumber => {
            let raw = input.sequence_number.as_deref().unwrap_or_default();
            resolve_at_sequence(ctx.storage.as_ref(), &input.shard_id, raw, width, ending).await?
        }
        ShardIteratorType::AfterSequenceNumber => {
            crate::streams_sequence_number::after_sequence_position(
                input.sequence_number.as_deref().unwrap_or_default(),
                width,
            )?
        }
        ShardIteratorType::AtTimestamp => {
            resolve_at_timestamp(
                ctx.storage.as_ref(),
                &input.shard_id,
                at_timestamp_ms.unwrap_or_default(),
                width,
            )
            .await?
        }
    };

    // All iterator types are encoded as AFTER_SEQUENCE_NUMBER in the token.
    // TRIM_HORIZON has seq="" which means "read from beginning".
    // LATEST has seq=<current max> which means "read after current position".
    let type_str = "AFTER_SEQUENCE_NUMBER";

    // Encode creation timestamp (seconds since epoch) for 15-minute expiration.
    // unwrap_or_default: returns epoch 0 if the system clock is before 1970,
    // which only makes the iterator expire on the next GetRecords.
    let created_at = web_time::SystemTime::now()
        .duration_since(web_time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let encoded = encode_shard_iterator(
        &input.shard_id,
        type_str,
        &seq,
        created_at,
        &input.stream_arn,
    );

    let output = GetShardIteratorOutput {
        shard_iterator: Some(encoded),
    };
    serialize_output(&output)
}

/// The model's checks on a `GetShardIterator` body before it is deserialized.
///
/// An absent, null or empty `StreamArn` is `Invalid StreamArn` on its own,
/// before any clause (measured 2026-11-23, us-east-1; the server refuses a
/// malformed one before the handler). Then the constraints join one message:
/// the `SequenceNumber` is 21 to 40 characters (measured 2026-10-24 with "0"
/// and 2026-12-08 and 2026-12-14 with 41 digits, which joins the other
/// clauses in the same order), the `ShardIteratorType` is present and a member, the `ShardId` is
/// present and at least 28 characters. The service joins every violation under
/// one `N validation errors detected`, in this order and with no value quoted
/// (measured 2026-11-20 and 2026-11-23, us-east-1). The `ShardId` maximum is
/// applied once the shard is not found (`shard_lookup_error`): the shards a
/// release before v0.1.14 wrote are named after the table, and a table name
/// over 40 characters (44 for v0.1.0 to v0.1.3) puts them past 65.
fn constraint_violations(body: &Value) -> Result<(), DynamoDbError> {
    if body
        .get("StreamArn")
        .and_then(Value::as_str)
        .is_none_or(str::is_empty)
    {
        return Err(DynamoDbError::ValidationException(
            extenddb_core::error::INVALID_STREAM_ARN.to_owned(),
        ));
    }
    let mut clauses = Vec::new();
    if let Some(n) = body.get("SequenceNumber").and_then(Value::as_str) {
        let len = n.chars().count();
        if len < 21 {
            clauses.push(clause(
                "sequenceNumber",
                "have length greater than or equal to 21",
            ));
        } else if len > 40 {
            clauses.push(clause(
                "sequenceNumber",
                "have length less than or equal to 40",
            ));
        }
    }
    match body.get("ShardIteratorType") {
        None | Some(Value::Null) => clauses.push(clause("shardIteratorType", "not be null")),
        Some(Value::String(t)) if !iterator_params::SHARD_ITERATOR_TYPES.contains(&t.as_str()) => {
            clauses.push(iterator_params::SHARD_ITERATOR_TYPE_ENUM_CLAUSE.to_owned());
        }
        _ => {}
    }
    match body.get("ShardId") {
        None | Some(Value::Null) => clauses.push(clause("shardId", "not be null")),
        Some(Value::String(s)) if s.chars().count() < SHARD_ID_MIN_LEN => {
            clauses.push(clause("shardId", "have length greater than or equal to 28"));
        }
        _ => {}
    }
    if clauses.is_empty() {
        return Ok(());
    }
    Err(DynamoDbError::ValidationException(
        extenddb_core::error::validation_errors_detected(&clauses),
    ))
}

/// Position for `AT_SEQUENCE_NUMBER` `raw`, from its stored number (empty
/// before the shard's first record). On a closed shard (`ending` is
/// `Some`) the number is capped at the shard's last record. MongoDB closes a
/// shard without a transaction, so a write that raced the close can hold a
/// record past the stored ending, and the cap is the latest stored number. On
/// the other backends that number is at or below the ending. The number is
/// parsed before the storage read, so a malformed number is refused as on an
/// open shard.
pub(crate) async fn resolve_at_sequence(
    storage: &dyn extenddb_storage::StreamEngine,
    shard_id: &str,
    raw: &str,
    width: usize,
    ending: Option<String>,
) -> Result<String, DynamoDbError> {
    let Some(n) = crate::streams_sequence_number::stored_number(raw, width)? else {
        return Ok(String::new());
    };
    let last = match ending {
        Some(_) => storage
            .latest_sequence_number(shard_id)
            .await
            .map_err(storage_to_dynamo)?
            .or(ending),
        None => None,
    };
    iterator_params::at_sequence_to_after(&n.to_string(), width, last.as_deref())
}

/// The AFTER position for an `AT_TIMESTAMP` request: at the first record
/// created at or after `at_ms`, or after the newest record when none
/// qualifies (the service's tip-plus-one resolution).
///
/// The tip is read before the seek. If the seek then finds nothing, the
/// iterator starts after that tip, and a record landing between the two
/// reads is still ahead of it. The other order would skip such a record.
pub(crate) async fn resolve_at_timestamp(
    storage: &dyn extenddb_storage::StreamEngine,
    shard_id: &str,
    at_ms: i64,
    width: usize,
) -> Result<String, DynamoDbError> {
    let tip = storage
        .latest_sequence_number(shard_id)
        .await
        .map_err(storage_to_dynamo)?;
    let first = storage
        .first_sequence_number_at_or_after(shard_id, at_ms)
        .await
        .map_err(storage_to_dynamo)?;
    match first {
        Some(first) => iterator_params::at_sequence_to_after(&first, width, None),
        None => Ok(tip.unwrap_or_default()),
    }
}

/// The answer when the shard a `GetShardIterator` names is not found: for a
/// `ShardId` of `shard_len` characters over the service's maximum, the model's
/// constraint sentence (the service checks it before any lookup, and never has
/// a shard that long); otherwise the storage layer's not-found answer. A shard
/// that long and found passes, so a stream from before v0.1.14 on a table whose
/// name is over 40 characters (44 for v0.1.0 to v0.1.3) stays readable.
fn shard_lookup_error(shard_len: usize, err: StorageError) -> DynamoDbError {
    if shard_len > SHARD_ID_MAX_LEN {
        return DynamoDbError::ValidationException(constraint(
            "shardId",
            "have length less than or equal to 65",
        ));
    }
    storage_to_dynamo(err)
}

/// Whether a `DescribeStream` `ExclusiveStartShardId` gets the 65 character
/// maximum clause. The service has no shard that long and refuses the id
/// before any lookup. A stream from before v0.1.14 on a table whose name is
/// over 40 characters (44 for v0.1.0 to v0.1.3) has such shards and returns
/// them as `LastEvaluatedShardId`, so a long id that is a shard of the stream
/// passes, as in [`shard_lookup_error`]. Only an id over the maximum is looked
/// up, and only a shard not found refuses it: a storage fault is the fault.
pub(crate) async fn start_over_max(
    streams: &dyn extenddb_storage::StreamEngine,
    account_id: &str,
    stream_arn: &str,
    start: &str,
) -> Result<bool, DynamoDbError> {
    if start.chars().count() <= SHARD_ID_MAX_LEN {
        return Ok(false);
    }
    match streams.validate_shard(account_id, stream_arn, start).await {
        Ok(_) => Ok(false),
        Err(StorageError::TableNotFound(_)) => Ok(true),
        Err(e) => Err(storage_to_dynamo(e)),
    }
}

/// Shard iterator expiration: 15 minutes (900 seconds), matching real `DynamoDB`.
const SHARD_ITERATOR_EXPIRY_SECS: u64 = 900;

/// The shortest and longest `ShardId` the service accepts.
const SHARD_ID_MIN_LEN: usize = 28;
const SHARD_ID_MAX_LEN: usize = 65;

/// The model's constraint sentence for a member value, as the service renders
/// it for the streams API (no value quoted; measured 2026-10-24 on `shardId`,
/// `exclusiveStartShardId`, `sequenceNumber`, `limit` and
/// `exclusiveStartStreamArn`).
fn constraint(member: &str, rule: &str) -> String {
    extenddb_core::error::validation_errors_detected(&[clause(member, rule)])
}

/// One constraint clause of [`constraint`], as the service joins several of
/// them under one `N validation errors detected` (measured 2026-11-20 on
/// `GetShardIterator`).
fn clause(member: &str, rule: &str) -> String {
    format!("Value at '{member}' failed to satisfy constraint: Member must {rule}")
}

/// The message for an expired shard iterator: an alias of
/// [`extenddb_core::error::EXPIRED_ITERATOR_MESSAGE`], kept under this name
/// for code that already uses it. The core constant's doc gives the
/// measurement. The authorization layer answers a pre-upgrade iterator with
/// this text, and the engine uses it when a current iterator ages out.
pub const SHARD_ITERATOR_EXPIRED_MESSAGE: &str = extenddb_core::error::EXPIRED_ITERATOR_MESSAGE;

/// A decoded shard iterator token.
///
/// A token is three segments joined by `|`, the form the service answers
/// (measured 2026-12-16, us-east-1): the stream ARN, the version `1`, and
/// base64 of `shard_id|type|seq|created_at|<random value>` followed by the
/// CRC-32 of the stream ARN, `|1|` and those fields. The random value makes
/// each token differ from every other one, and the checksum refuses an edited
/// token ([`decode_shard_iterator`]). The checksum has no key: the third
/// segment is readable, and a client that computes the checksum can build a
/// token.
/// The stream ARN of such a token is still authorized, and its shard is read
/// only as one of that stream's shards (`handle_get_records`).
///
/// An earlier release issued base64 of `shard_id|type|seq|created_at`, with
/// `|stream_arn` after it once the stream ARN was carried. Such a token
/// decodes with `stream_arn` `None`, so it is never read, and with
/// `created_at` when it has that shape, so it is answered as expired
/// ([`classify_shard_iterator`]). The stream ARN it carried is kept in
/// `earlier_stream_arn`, for the authorization layer to check.
pub struct ShardIterator {
    pub shard_id: String,
    pub iter_type: String,
    pub sequence: String,
    pub created_at: Option<u64>,
    pub stream_arn: Option<String>,
    /// The non-empty stream ARN field of a token an earlier release issued.
    earlier_stream_arn: Option<String>,
}

/// The longest `ShardIterator` the service accepts, in characters.
const SHARD_ITERATOR_MAX_LEN: usize = 2048;

/// The middle segment of a shard iterator, as the service answers it.
const ITERATOR_VERSION: &str = "1";

/// Encode a shard iterator token that carries the stream ARN it reads.
#[must_use]
pub fn encode_shard_iterator(
    shard_id: &str,
    iter_type: &str,
    sequence: &str,
    created_at: u64,
    stream_arn: &str,
) -> String {
    let nonce = uuid::Uuid::new_v4().simple();
    let mut third = format!("{shard_id}|{iter_type}|{sequence}|{created_at}|{nonce}").into_bytes();
    let checksum = iterator_checksum(stream_arn, &third);
    third.extend_from_slice(&checksum.to_be_bytes());
    let third = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, third);
    format!("{stream_arn}|{ITERATOR_VERSION}|{third}")
}

/// The CRC-32 of a token's stream ARN, version and third-segment fields.
fn iterator_checksum(stream_arn: &str, fields: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(format!("{stream_arn}|{ITERATOR_VERSION}|").as_bytes());
    hasher.update(fields);
    hasher.finalize()
}

/// Decode a shard iterator token. Returns `None` for a token this build did
/// not issue: another number of segments, a version that is not the integer
/// 1, a third segment that is not base64 or fails the checksum, or fields of
/// another shape. Trailing empty segments are dropped before the count, and
/// `01`, `001` and `+1` are the version 1, as on the service (measured
/// 2026-12-16, us-east-1). A token an earlier release issued has no `|` and
/// decodes without its stream ARN ([`ShardIterator`]). Every split is
/// bounded. Callers fail closed on `None`.
#[must_use]
pub fn decode_shard_iterator(token: &str) -> Option<ShardIterator> {
    if !token.contains('|') {
        return decode_earlier_release(token);
    }
    let segments: Vec<&str> = token.trim_end_matches('|').splitn(4, '|').collect();
    let [stream_arn, version, third] = segments[..] else {
        return None;
    };
    if stream_arn.is_empty() || version.parse::<i64>() != Ok(1) {
        return None;
    }
    let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, third).ok()?;
    let (fields, checksum) = bytes.split_at(bytes.len().checked_sub(4)?);
    if checksum != iterator_checksum(stream_arn, fields).to_be_bytes() {
        return None;
    }
    let fields: Vec<&str> = std::str::from_utf8(fields).ok()?.splitn(6, '|').collect();
    let [shard_id, iter_type, sequence, created_at, _nonce] = fields[..] else {
        return None;
    };
    Some(ShardIterator {
        shard_id: shard_id.to_owned(),
        iter_type: iter_type.to_owned(),
        sequence: sequence.to_owned(),
        created_at: Some(created_at.parse().ok()?),
        stream_arn: Some(stream_arn.to_owned()),
        earlier_stream_arn: None,
    })
}

/// A token an earlier release issued ([`ShardIterator`]), or `None` when
/// `encoded` is not base64 UTF-8 of at least two fields. `created_at` is set
/// only for that release's shape: a parseable timestamp, then a stream ARN or
/// nothing. So the third segment of a current token, sent alone, decodes
/// with no timestamp.
fn decode_earlier_release(encoded: &str) -> Option<ShardIterator> {
    let bytes = base64::Engine::decode(&base64::engine::general_purpose::STANDARD, encoded).ok()?;
    let token = String::from_utf8(bytes).ok()?;
    let parts: Vec<&str> = token.splitn(5, '|').collect();
    if parts.len() < 2 {
        return None;
    }
    let issued = parts
        .get(4)
        .is_none_or(|arn| arn.is_empty() || arn.starts_with("arn:"));
    Some(ShardIterator {
        shard_id: parts[0].to_owned(),
        iter_type: parts[1].to_owned(),
        sequence: parts.get(2).copied().unwrap_or("").to_owned(),
        created_at: parts
            .get(3)
            .and_then(|s| s.parse::<u64>().ok())
            .filter(|_| issued),
        stream_arn: None,
        earlier_stream_arn: parts
            .get(4)
            .filter(|arn| !arn.is_empty())
            .map(|arn| (*arn).to_owned()),
    })
}

/// How `GetRecords` must answer a shard iterator, decided before authorization.
#[derive(Debug)]
pub enum ShardIteratorClass {
    /// A current-format token carrying the stream ARN it reads.
    Stream(String),
    /// A token an earlier release issued: base64 with no `|`, of the fields
    /// before the stream ARN with a parseable timestamp, and the stream ARN
    /// (held here) or nothing after them. Answered with
    /// `ExpiredIteratorException` so a stream client renews it, rather than
    /// the non-retryable `Invalid ShardIterator` that would break every
    /// consumer reading across the upgrade. A stream ARN that an earlier
    /// release would not have issued makes it Invalid; the authorization
    /// layer checks that, as it checks a current token's stream ARN.
    Expired(Option<String>),
    /// A token that does not decode, or decodes to neither of the above.
    Invalid,
}

/// Classify a `GetRecords` shard iterator for the authorization layer, before
/// the resource is authorized.
///
/// A current token carries its stream ARN. A token an earlier release issued
/// carries no stream ARN that is read, and with a parseable timestamp it is
/// [`ShardIteratorClass::Expired`]. Anything that does not decode, or decodes
/// to fewer fields or an unparseable timestamp, is
/// [`ShardIteratorClass::Invalid`].
#[must_use]
pub fn classify_shard_iterator(token: &str) -> ShardIteratorClass {
    match decode_shard_iterator(token) {
        None => ShardIteratorClass::Invalid,
        Some(it) => match it.stream_arn {
            Some(arn) => ShardIteratorClass::Stream(arn),
            // No stream ARN: a token an earlier release issued, with a
            // parseable timestamp (created_at present); a shorter or
            // unparseable token stays Invalid.
            None if it.created_at.is_some() => ShardIteratorClass::Expired(it.earlier_stream_arn),
            None => ShardIteratorClass::Invalid,
        },
    }
}

/// Handle `GetRecords`.
///
/// Decodes the shard iterator, checks expiration, reads records from the
/// shard as one of the shards of the stream the iterator names, and returns
/// a new iterator.
///
/// # Errors
///
/// Returns [`DynamoDbError::ExpiredIteratorException`] if the iterator is older
/// than 15 minutes, or carries a timestamp and no stream ARN.
/// Returns [`DynamoDbError::ResourceNotFoundException`] if the stream does not
/// exist for the caller's account or the shard is not one of its shards.
/// Returns [`DynamoDbError::ValidationException`] on an invalid iterator,
/// which includes one with neither a stream ARN nor a timestamp.
pub async fn handle_get_records(
    body: Value,
    ctx: &OperationContext,
) -> Result<Value, DynamoDbError> {
    check_get_records_member_types(&body)?;
    // Before the typed parse and the Limit checks, so a Limit of any JSON
    // number gets the iterator's answer (measured 2026-12-18 and 2026-12-23).
    if body
        .as_object()
        .is_some_and(|members| members.get("ShardIterator").is_none_or(Value::is_null))
    {
        return Err(get_records_iterator_fault(&body));
    }
    let input: GetRecordsInput = serde_json::from_value(body)
        .map_err(|e| DynamoDbError::SerializationException(e.to_string()))?;
    let Some(shard_iterator) = input.shard_iterator.as_deref() else {
        return Err(DynamoDbError::ValidationException(
            extenddb_core::error::MISSING_SHARD_ITERATOR.to_owned(),
        ));
    };

    let it = decode_shard_iterator(shard_iterator)
        .ok_or_else(|| DynamoDbError::ValidationException("Invalid ShardIterator".to_owned()))?;

    // Check iterator expiration (15 minutes).
    if let Some(created_at) = it.created_at {
        let now = web_time::SystemTime::now()
            .duration_since(web_time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        if now.saturating_sub(created_at) > SHARD_ITERATOR_EXPIRY_SECS {
            return Err(DynamoDbError::ExpiredIteratorException(
                SHARD_ITERATOR_EXPIRED_MESSAGE.to_owned(),
            ));
        }
    }

    // The request was authorized against the stream ARN carried in the token.
    // The storage read below resolves the shard against that stream (table
    // name and stream label, within the caller's account) as part of the read:
    // SQLite in the statement that reads the records, PostgreSQL, MongoDB and
    // Cassandra after reading the table. A forged token that pairs an
    // authorized stream ARN with another stream's shard id reads nothing and
    // gets the "stream does not exist" answer. A token an earlier release
    // issued gets `no_stream_arn_error`, the answer of
    // `classify_shard_iterator`. The server answers such a token first, in
    // developer mode too, and it also checks the stream ARN the token
    // carries: one outside the server's partition, service and region and the
    // caller's account is `Invalid ShardIterator` there
    // (`getrecords_resource`). A caller that reaches the engine without the
    // server, through the WebAssembly build, has no such scope and gets
    // `ExpiredIteratorException` for that token.
    let Some(stream_arn) = it.stream_arn.as_deref() else {
        return Err(no_stream_arn_error(&it));
    };

    let limit = get_records_limit(
        input.limit.as_ref().map(|n| i64::from(saturated_int32(n))),
        shard_iterator,
    )?;

    // All iterator types are resolved to AFTER_SEQUENCE_NUMBER at
    // GetShardIterator time. Empty seq means "read from beginning".
    let after_sequence: Option<String> = if it.sequence.is_empty() {
        None
    } else {
        Some(it.sequence.clone())
    };

    // A page ends at `limit` records or at the record that brings it to the
    // page total (`records_in_page`). Storage is read in batches that double
    // from 16 records, each after the last record read, so a page of large
    // records reads 16 records, not `limit`. The loop ends at the page total,
    // at `limit` records, or at a batch shorter than asked, which storage
    // returns only when the shard has no more records to return now
    // (`StreamEngine::get_stream_records`). Every other batch returns all it
    // asked for, so `limit` 1000 takes at most six reads (16, 32, 64, 128,
    // 256 and 504). The next iterator starts after the last record in the
    // page, as it does after a page that `limit` ends.
    let mut records: Vec<StreamRecord> = Vec::new();
    let mut last_seq: Option<String> = None;
    let mut batch = 16_i64;
    let mut exhausted = false;
    loop {
        let read = i64::try_from(records.len()).unwrap_or(limit);
        let want = batch.min(limit - read);
        let (more, more_last) = ctx
            .storage
            .get_stream_records(
                &ctx.account_id,
                stream_arn,
                &it.shard_id,
                last_seq.as_deref().or(after_sequence.as_deref()),
                want,
            )
            .await
            .map_err(storage_to_dynamo)?;
        let got = i64::try_from(more.len()).unwrap_or(want);
        records.extend(more);
        last_seq = more_last.or(last_seq);
        if let Some(kept) = records_in_page(&records) {
            records.truncate(kept);
            last_seq = records.last().map(|r| r.dynamodb.sequence_number.clone());
            break;
        }
        if got < want {
            exhausted = true;
            break;
        }
        if read + got >= limit {
            break;
        }
        batch = batch.saturating_mul(2);
    }

    // A closed shard whose last record this read has returned gets no next
    // iterator at `Limit` 100 or more (`closed_shard::MIN_LIMIT`).
    let at_end = exhausted
        && closed_shard::ends_shard(
            ctx.storage.as_ref(),
            &ctx.account_id,
            stream_arn,
            &it.shard_id,
            last_seq.as_deref().or(after_sequence.as_deref()),
            limit,
        )
        .await;

    // Build next iterator, carrying the same stream ARN and a fresh timestamp
    // so the 15-minute window resets.
    let next_iterator = (!at_end).then(|| {
        let next_seq = last_seq.unwrap_or_else(|| it.sequence.clone());
        let now = web_time::SystemTime::now()
            .duration_since(web_time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        encode_shard_iterator(
            &it.shard_id,
            "AFTER_SEQUENCE_NUMBER",
            &next_seq,
            now,
            stream_arn,
        )
    });

    // The iterator above keeps the stored number. The records leave in the
    // form a client sees.
    let width = ctx.storage.sequence_number_width();
    for r in &mut records {
        r.dynamodb.sequence_number = reported_number(&r.dynamodb.sequence_number, width);
        report_size_bytes(&mut r.dynamodb);
    }

    let output = GetRecordsOutput {
        records,
        next_shard_iterator: next_iterator,
    };
    serialize_output(&output)
}

/// Set the `SizeBytes` a client sees: the size of `Keys` plus each image the
/// record carries. The stored value is the item size, which only the page
/// total reads (`records_in_page`).
fn report_size_bytes(data: &mut StreamRecordData) {
    data.size_bytes =
        stream_record_size_bytes(&data.keys, data.new_image.as_ref(), data.old_image.as_ref());
}

/// The answer for a token that carries no stream ARN, the same one
/// [`classify_shard_iterator`] gives the authorization layer. A token with a
/// timestamp comes from a build before the ARN was carried and is expired; one
/// without a timestamp is invalid.
fn no_stream_arn_error(it: &ShardIterator) -> DynamoDbError {
    if it.created_at.is_some() {
        DynamoDbError::ExpiredIteratorException(SHARD_ITERATOR_EXPIRED_MESSAGE.to_owned())
    } else {
        DynamoDbError::ValidationException("Invalid ShardIterator".to_owned())
    }
}

/// `GetRecords` with a `Limit` over 1000 (measured 2026-10-25 with 1001).
pub const GET_RECORDS_LIMIT_TOO_LARGE: &str =
    "One or more parameter values were invalid: Limit should be less than or equal to 1000";

/// The largest `Limit` `GetRecords` accepts.
const GET_RECORDS_MAX_LIMIT: i64 = 1000;

/// The page total at which a `GetRecords` page ends (`records_in_page`).
const GET_RECORDS_PAGE_BYTES: i64 = 524_288;

/// What each record adds to the page total besides its stored `SizeBytes`.
const GET_RECORDS_RECORD_BYTES: i64 = 436;

/// How many of `records` one `GetRecords` page holds once they reach the page
/// total: the records up to and including the one that brings the total to
/// [`GET_RECORDS_PAGE_BYTES`]. A record counts [`GET_RECORDS_RECORD_BYTES`]
/// plus its stored `SizeBytes` (the size of the item its write left), and a
/// REMOVE record counts [`GET_RECORDS_RECORD_BYTES`] alone. `None` while the
/// records stay under the total. A page always holds its first record.
///
/// Measured on `DynamoDB` Streams in us-east-1 on 2026-12-16, with INSERT
/// records of one shard: five 389,131-byte items come in pages of 2, 2 and 1,
/// three of 260,000 bytes in one page and three of 262,000 bytes in pages of 2
/// and 1, 100 of 10,000 bytes in pages of 51 and 49, and 450 of 1,000 to 1,002
/// bytes in pages of 365 and 85. The two constants are a fit to these pages:
/// with 436 bytes a record they allow a total above 523,322 and up to 524,312
/// bytes, and at 524,288 bytes a count from 435 to 438 bytes a record. A
/// `KEYS_ONLY` or `NEW_AND_OLD_IMAGES` record counts like a `NEW_IMAGE` one
/// (the 389,131-byte row in each). A binary attribute counts its bytes: three
/// 200,013-byte items with a binary value share a page, which their base64
/// text would not. The service sometimes ends a page before the total, at a
/// point that the request does not show (5 of 63 measured reads). A second
/// read from the same position ended at the same record. Here a page is
/// always the largest that the total and `limit` allow. Six REMOVE records of
/// 200,013-byte items come in one page on the service, as here. The service
/// ends pages of larger REMOVE records sooner, and gives a MODIFY record of
/// two 389,133-byte items a page of its own, where here a MODIFY record
/// counts its new item.
fn records_in_page(records: &[StreamRecord]) -> Option<usize> {
    let mut total = 0_i64;
    records
        .iter()
        .position(|r| {
            let size = if r.event_name == StreamEventName::Remove {
                0
            } else {
                r.dynamodb.size_bytes
            };
            total = total
                .saturating_add(size)
                .saturating_add(GET_RECORDS_RECORD_BYTES);
            total >= GET_RECORDS_PAGE_BYTES
        })
        .map(|last| last + 1)
}

/// The page size a `GetRecords` call asked for, or the service's refusal of
/// its members, after its `shard_iterator` decoded.
///
/// Measured 2026-10-25: `Limit` 0 and -1 get the model's constraint sentence,
/// 1001 the parameter sentence; 1 and 1000 are accepted. The bounds are
/// checked before storage runs, so the records read never carries a limit
/// under 1, which the backends read as a shard that is not the stream's (no
/// row) or refuse outright.
///
/// A `shard_iterator` over 2048 characters gets the model's length sentence
/// here, after it decoded: on the service only an iterator that decodes,
/// padded with `|` past 2048 characters, gets it, and every other iterator
/// over 2048 characters is `Invalid ShardIterator` or "Access is denied". With
/// `Limit` 0 the two clauses join one message, the `limit` clause first
/// (measured 2026-12-17, us-east-1). The length is not checked before the
/// iterator is read, so every split of the token is bounded
/// ([`decode_shard_iterator`]).
fn get_records_limit(limit: Option<i64>, shard_iterator: &str) -> Result<i64, DynamoDbError> {
    let mut clauses = Vec::new();
    if limit.is_some_and(|l| l < 1) {
        clauses.push(clause("limit", "have value greater than or equal to 1"));
    }
    if shard_iterator.chars().count() > SHARD_ITERATOR_MAX_LEN {
        clauses.push(clause(
            "shardIterator",
            "have length less than or equal to 2048",
        ));
    }
    if !clauses.is_empty() {
        return Err(DynamoDbError::ValidationException(
            extenddb_core::error::validation_errors_detected(&clauses),
        ));
    }
    match limit {
        Some(l) if l > GET_RECORDS_MAX_LIMIT => Err(DynamoDbError::ValidationException(
            GET_RECORDS_LIMIT_TOO_LARGE.to_owned(),
        )),
        Some(l) => Ok(l),
        None => Ok(GET_RECORDS_MAX_LIMIT),
    }
}

pub(crate) fn storage_to_dynamo(e: StorageError) -> DynamoDbError {
    match e {
        StorageError::Validation(msg) => DynamoDbError::ValidationException(msg),
        StorageError::TableNotFound(name) => DynamoDbError::ResourceNotFoundException(name),
        StorageError::Service(e) => crate::create_table::service_err_to_dynamo(e),
        other => {
            log_storage_fault!(other, "storage internal error");
            DynamoDbError::InternalServerError("Internal server error".to_owned())
        }
    }
}

mod closed_shard;
mod describe_filter;
mod get_records_iterator;
pub use get_records_iterator::{check_get_records_member_types, get_records_iterator_fault};

#[cfg(test)]
#[path = "streams_tests.rs"]
mod tests;

#[cfg(test)]
mod describe_limit_tests;

#[cfg(all(test, feature = "partiql"))]
mod missing_member_tests;

#[cfg(test)]
mod closed_shard_tests;

#[cfg(test)]
mod closed_shard_handler_tests;
