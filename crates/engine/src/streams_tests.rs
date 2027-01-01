// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the streams request handlers: iterator tokens, the measured
//! constraint sentences and the not-found answers.

/// `DescribeStream` renders `CreationRequestDateTime` as the label's
/// instant in epoch seconds, next to the members it already had, and
/// omits the member only when the label is not a timestamp.
#[test]
fn describe_stream_output_carries_creation_request_date_time() {
    use extenddb_core::types::{
        DescribeStreamOutput, StreamDescription, StreamStatus, StreamViewType,
    };
    let desc = StreamDescription {
        creation_request_date_time: None,
        stream_arn: "arn:aws:dynamodb:us-east-1:1:table/T/stream/2026-10-24T11:31:45.748"
            .to_owned(),
        stream_label: "2026-10-24T11:31:45.748".to_owned(),
        stream_status: StreamStatus::Disabled,
        stream_view_type: StreamViewType::KeysOnly,
        table_name: "T".to_owned(),
        key_schema: Vec::new(),
        shards: Vec::new(),
        last_evaluated_shard_id: None,
    };
    let v = crate::serialize_output(&DescribeStreamOutput {
        stream_description: super::with_creation_request_date_time(desc.clone()),
    })
    .unwrap();
    let sd = &v["StreamDescription"];
    assert_eq!(sd["CreationRequestDateTime"], 1_792_841_505.748);
    assert_eq!(sd["StreamLabel"], "2026-10-24T11:31:45.748");
    assert_eq!(sd["StreamStatus"], "DISABLED");

    let v = crate::serialize_output(&DescribeStreamOutput {
        stream_description: super::with_creation_request_date_time(StreamDescription {
            stream_label: "not-a-label".to_owned(),
            ..desc
        }),
    })
    .unwrap();
    assert!(
        v["StreamDescription"]
            .get("CreationRequestDateTime")
            .is_none()
    );
}

#[test]
fn shard_iterator_round_trip_backward_compat_and_fail_closed() {
    let stream = "arn:aws:dynamodb:us-east-1:1:table/T/stream/2026-10-20T16:17:40.188";
    let enc =
        super::encode_shard_iterator("shardId-1", "AFTER_SEQUENCE_NUMBER", "42", 1000, stream);
    let d = super::decode_shard_iterator(&enc).expect("decode");
    assert_eq!(d.shard_id, "shardId-1");
    assert_eq!(d.sequence, "42");
    assert_eq!(d.created_at, Some(1000));
    assert_eq!(d.stream_arn.as_deref(), Some(stream));
    // The stream ARN, the version and a base64 third segment, as the service
    // answers them; the same fields give another token each time.
    let segments: Vec<&str> = enc.split('|').collect();
    assert_eq!(segments[..2], [stream, "1"]);
    assert_eq!(segments.len(), 3);
    assert_ne!(
        enc,
        super::encode_shard_iterator("shardId-1", "AFTER_SEQUENCE_NUMBER", "42", 1000, stream)
    );

    // A token from an older build (four fields, no stream ARN) still
    // decodes, with stream_arn None, so the authorization layer can fail
    // closed on it.
    let old = base64::Engine::encode(
        &base64::engine::general_purpose::STANDARD,
        "shardId-2|AFTER_SEQUENCE_NUMBER|7|1000",
    );
    let d2 = super::decode_shard_iterator(&old).expect("decode old");
    assert_eq!(d2.shard_id, "shardId-2");
    assert_eq!(d2.created_at, Some(1000));
    assert_eq!(d2.stream_arn, None);

    // Garbage does not decode.
    assert!(super::decode_shard_iterator("!!!not base64!!!").is_none());
}

#[test]
fn stream_not_found_maps_to_resource_not_found_with_the_arn() {
    // `describe_stream` answers a stream ARN that names no stream with the
    // storage not-found error that carries the ARN.
    let arn = "arn:aws:dynamodb:us-east-1:1:table/T/stream/2026-10-20T16:17:40.188";
    match super::storage_to_dynamo(extenddb_storage::util::stream_not_found(arn)) {
        super::DynamoDbError::ResourceNotFoundException(msg) => assert_eq!(
            msg,
            format!("Requested resource not found: Stream: {arn} not found")
        ),
        other => panic!("expected ResourceNotFoundException, got {other:?}"),
    }
}

#[test]
fn stream_does_not_exist_maps_to_resource_not_found() {
    // The answer for a stream ARN that names no stream, and for a shard
    // that is not one of the stream's (`get_stream_records`).
    match super::storage_to_dynamo(extenddb_storage::util::stream_does_not_exist()) {
        super::DynamoDbError::ResourceNotFoundException(msg) => {
            assert_eq!(msg, "Requested resource not found: Stream does not exist");
        }
        other => panic!("expected ResourceNotFoundException, got {other:?}"),
    }
}

#[test]
fn get_records_limit_bounds_carry_the_measured_sentences() {
    let refused = |l: i64| match super::get_records_limit(Some(l), "") {
        Err(super::DynamoDbError::ValidationException(msg)) => msg,
        other => panic!("expected ValidationException for Limit {l}, got {other:?}"),
    };
    for l in [0, -1] {
        assert_eq!(
            refused(l),
            "1 validation error detected: Value at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1"
        );
    }
    assert_eq!(
        refused(1001),
        "One or more parameter values were invalid: Limit should be less than or equal to 1000"
    );
    assert_eq!(super::get_records_limit(Some(1), "").unwrap(), 1);
    assert_eq!(super::get_records_limit(Some(1000), "").unwrap(), 1000);
    assert_eq!(super::get_records_limit(None, "").unwrap(), 1000);
}

/// The page splits measured on `DynamoDB` Streams (`records_in_page`), by the
/// items' sizes, and the edges: records under the total give `None`, a record
/// over the total alone is still one page, a sum that would overflow stops the
/// page, and a REMOVE record counts its per-record bytes alone (six REMOVE
/// records of 200,013-byte items share one page on the service).
#[test]
fn a_get_records_page_ends_with_the_record_that_brings_it_to_512_kib() {
    use extenddb_core::types::StreamEventName::{Insert, Remove};
    use extenddb_core::types::{StreamEventName, StreamRecord, StreamRecordData, StreamViewType};
    let record = |event_name: StreamEventName, size_bytes: i64| StreamRecord {
        event_id: String::new(),
        event_name,
        event_version: "1.1".to_owned(),
        event_source: "aws:dynamodb".to_owned(),
        aws_region: "us-east-1".to_owned(),
        dynamodb: StreamRecordData {
            approximate_creation_date_time: 0,
            keys: std::collections::BTreeMap::new(),
            new_image: None,
            old_image: None,
            sequence_number: String::new(),
            size_bytes,
            stream_view_type: StreamViewType::KeysOnly,
        },
        user_identity: None,
    };
    let small: Vec<i64> = [vec![1_000; 10], vec![1_001; 90], vec![1_002; 350]].concat();
    let cases: Vec<(StreamEventName, Vec<i64>, Option<usize>)> = vec![
        (Insert, vec![389_131; 5], Some(2)),
        (Insert, vec![260_000; 3], Some(3)),
        (Insert, vec![262_000; 3], Some(2)),
        (Insert, vec![261_720; 3], Some(2)),
        (Insert, vec![300_011; 3], Some(2)),
        (Insert, vec![200_013; 3], Some(3)),
        (Insert, vec![10_000; 100], Some(51)),
        (Insert, small, Some(365)),
        (Insert, vec![100; 5], None),
        (Insert, vec![800_000, 1], Some(1)),
        (Insert, vec![i64::MAX, 1], Some(1)),
        (Insert, vec![], None),
        (Remove, vec![200_013; 6], None),
        (Remove, vec![i64::MAX; 3], None),
    ];
    for (event, sizes, kept) in cases {
        let records: Vec<StreamRecord> = sizes.iter().map(|&s| record(event, s)).collect();
        assert_eq!(
            super::records_in_page(&records),
            kept,
            "{event:?}: {} records, first {:?}",
            sizes.len(),
            sizes.first()
        );
    }
}

fn b64(s: &str) -> String {
    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, s)
}

/// `third` with the lowest bit of its last random-value byte flipped (the
/// byte before the 4-byte checksum, a hex digit, so the fields stay UTF-8).
fn flip_last_random_byte(third: &str) -> String {
    let engine = &base64::engine::general_purpose::STANDARD;
    let mut bytes = base64::Engine::decode(engine, third).expect("base64");
    let i = bytes.len() - 5;
    bytes[i] ^= 1;
    base64::Engine::encode(engine, bytes)
}

#[test]
fn the_shard_id_maximum_applies_once_the_shard_is_not_found() {
    // A shard of a table named with 41 characters, as a release before
    // v0.1.14 wrote it: 8 + 41 + 1 + 16 = 66 characters. Found, it is not
    // this function's case at all; not found, the model's sentence.
    let long = format!("shardId-{}-{:016}", "t".repeat(41), 3);
    assert_eq!(long.chars().count(), 66);
    let sentence = "1 validation error detected: Value at 'shardId' failed to satisfy constraint: Member must have length less than or equal to 65";
    for err in [
        extenddb_storage::util::shard_does_not_exist(),
        extenddb_storage::util::stream_does_not_exist(),
    ] {
        match super::shard_lookup_error(long.chars().count(), err) {
            super::DynamoDbError::ValidationException(msg) => assert_eq!(msg, sentence),
            other => panic!("expected ValidationException, got {other:?}"),
        }
    }
    // Within the bound, the lookup's own answer stands.
    match super::shard_lookup_error(65, extenddb_storage::util::shard_does_not_exist()) {
        super::DynamoDbError::ResourceNotFoundException(msg) => {
            assert_eq!(msg, extenddb_storage::util::SHARD_DOES_NOT_EXIST);
        }
        other => panic!("expected ResourceNotFoundException, got {other:?}"),
    }
}

/// An absent, null or empty `StreamArn` is `Invalid StreamArn` before any
/// clause, and every constraint violation of a body joins one message, in the
/// service's order (measured 2026-11-20 and 2026-11-23): sequenceNumber,
/// shardIteratorType, shardId (null before length).
#[test]
fn constraint_violations_join_one_message_in_the_service_order() {
    use serde_json::json;
    const SEQ: &str = "Value at 'sequenceNumber' failed to satisfy constraint: Member must have length greater than or equal to 21";
    const NULL: &str =
        "Value at 'shardIteratorType' failed to satisfy constraint: Member must not be null";
    const SHARD: &str = "Value at 'shardId' failed to satisfy constraint: Member must have length greater than or equal to 28";
    const SHARD_NULL: &str =
        "Value at 'shardId' failed to satisfy constraint: Member must not be null";
    const INVALID_ARN: &str = "Invalid StreamArn";
    let arn = "arn:aws:dynamodb:us-east-1:123456789012:table/T/stream/2026-10-23T14:03:56.871";
    let long = "shardId-00000001792764241200-b719fef1";
    let cases: &[(serde_json::Value, Option<String>)] = &[
        (
            json!({"StreamArn": arn, "ShardId": "shardId-short"}),
            Some(format!("2 validation errors detected: {NULL}; {SHARD}")),
        ),
        (
            json!({"StreamArn": arn, "ShardId": "shardId-short", "ShardIteratorType": null}),
            Some(format!("2 validation errors detected: {NULL}; {SHARD}")),
        ),
        (
            json!({"StreamArn": arn, "ShardId": "shardId-short", "ShardIteratorType": "BOGUS"}),
            Some(format!(
                "2 validation errors detected: {}; {SHARD}",
                super::iterator_params::SHARD_ITERATOR_TYPE_ENUM_CLAUSE
            )),
        ),
        (
            json!({"StreamArn": arn, "ShardId": long, "SequenceNumber": "0"}),
            Some(format!("2 validation errors detected: {SEQ}; {NULL}")),
        ),
        (
            json!({"StreamArn": arn, "ShardId": "shardId-short", "SequenceNumber": "0"}),
            Some(format!(
                "3 validation errors detected: {SEQ}; {NULL}; {SHARD}"
            )),
        ),
        (
            json!({"StreamArn": arn, "ShardId": long, "Timestamp": 1792764248.0}),
            Some(format!("1 validation error detected: {NULL}")),
        ),
        (
            json!({"StreamArn": arn, "ShardId": long, "ShardIteratorType": "at_timestamp"}),
            Some(format!(
                "1 validation error detected: {}",
                super::iterator_params::SHARD_ITERATOR_TYPE_ENUM_CLAUSE
            )),
        ),
        (
            json!({"StreamArn": arn, "ShardId": "shardId-short", "ShardIteratorType": "TRIM_HORIZON"}),
            Some(format!("1 validation error detected: {SHARD}")),
        ),
        // A missing or null ShardId is its null clause, in the shardId position.
        (
            json!({"StreamArn": arn, "ShardIteratorType": "TRIM_HORIZON"}),
            Some(format!("1 validation error detected: {SHARD_NULL}")),
        ),
        (
            json!({"StreamArn": arn, "ShardId": null, "ShardIteratorType": "TRIM_HORIZON"}),
            Some(format!("1 validation error detected: {SHARD_NULL}")),
        ),
        (
            json!({"StreamArn": arn, "SequenceNumber": "0"}),
            Some(format!(
                "3 validation errors detected: {SEQ}; {NULL}; {SHARD_NULL}"
            )),
        ),
        // An absent, null or empty StreamArn is refused alone, whatever else
        // the body would violate.
        (
            json!({"ShardId": long, "ShardIteratorType": "TRIM_HORIZON"}),
            Some(INVALID_ARN.to_owned()),
        ),
        (
            json!({"ShardId": "shardId-short"}),
            Some(INVALID_ARN.to_owned()),
        ),
        (
            json!({"StreamArn": null, "ShardId": long, "ShardIteratorType": "TRIM_HORIZON"}),
            Some(INVALID_ARN.to_owned()),
        ),
        (
            json!({"StreamArn": "", "ShardId": long, "ShardIteratorType": "TRIM_HORIZON"}),
            Some(INVALID_ARN.to_owned()),
        ),
        (
            json!({"StreamArn": null, "SequenceNumber": "0"}),
            Some(INVALID_ARN.to_owned()),
        ),
        (
            json!({"StreamArn": "", "ShardId": "shardId-short"}),
            Some(INVALID_ARN.to_owned()),
        ),
        (
            json!({"StreamArn": arn, "ShardId": long, "ShardIteratorType": "AT_TIMESTAMP", "SequenceNumber": "000000000000000000001"}),
            None,
        ),
        // A ShardIteratorType of another JSON type is the deserializer's case.
        (
            json!({"StreamArn": arn, "ShardId": long, "ShardIteratorType": 5}),
            None,
        ),
    ];
    for (body, expected) in cases {
        match (super::constraint_violations(body), expected) {
            (Ok(()), None) => {}
            (Err(super::DynamoDbError::ValidationException(m)), Some(e)) => {
                assert_eq!(&m, e, "body={body}");
            }
            (got, _) => panic!("body={body}: expected {expected:?}, got {got:?}"),
        }
    }
}

#[test]
fn the_constraint_sentences_match_the_measured_ones() {
    // `GetShardIterator` with a `ShardId` under 28 characters (measured
    // 2026-10-24 with `nope`).
    assert_eq!(
        super::constraint("shardId", "have length greater than or equal to 28"),
        "1 validation error detected: Value at 'shardId' failed to satisfy constraint: Member must have length greater than or equal to 28"
    );
    assert_eq!(
        super::constraint("limit", "have value greater than or equal to 1"),
        "1 validation error detected: Value at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1"
    );
}

/// On the service a `ShardIterator` over 2048 characters gets the length
/// sentence only once it decodes: an iterator padded with `|` to 2049
/// characters gets it, joined after the `limit` clause with `Limit` 0, and
/// `|` repeated 2049 times is `Invalid ShardIterator` (measured 2026-12-17,
/// us-east-1). An iterator padded to 2048 characters passes.
#[test]
fn a_shard_iterator_over_2048_characters_is_refused_once_it_decodes() {
    let stream = "arn:aws:dynamodb:us-east-1:1:table/T/stream/2026-10-20T16:17:40.188";
    let token =
        super::encode_shard_iterator("shardId-1", "AFTER_SEQUENCE_NUMBER", "42", 1000, stream);
    let padded = format!("{token:|<2049}");
    assert!(matches!(
        super::classify_shard_iterator(&padded),
        super::ShardIteratorClass::Stream(_)
    ));
    assert!(matches!(
        super::classify_shard_iterator(&"|".repeat(2049)),
        super::ShardIteratorClass::Invalid
    ));
    let refused = |limit: Option<i64>| match super::get_records_limit(limit, &padded) {
        Err(super::DynamoDbError::ValidationException(msg)) => msg,
        other => panic!("expected ValidationException for Limit {limit:?}, got {other:?}"),
    };
    let length = "Value at 'shardIterator' failed to satisfy constraint: Member must have length less than or equal to 2048";
    assert_eq!(
        refused(None),
        format!("1 validation error detected: {length}")
    );
    assert_eq!(
        refused(Some(0)),
        format!(
            "2 validation errors detected: Value at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1; {length}"
        )
    );
    assert_eq!(
        super::get_records_limit(None, &format!("{token:|<2048}")).unwrap(),
        1000
    );
}

#[test]
fn classify_current_token_is_stream() {
    let stream = "arn:aws:dynamodb:us-east-1:1:table/T/stream/2026-10-20T16:17:40.188";
    let enc =
        super::encode_shard_iterator("shardId-1", "AFTER_SEQUENCE_NUMBER", "42", 1000, stream);
    match super::classify_shard_iterator(&enc) {
        super::ShardIteratorClass::Stream(arn) => assert_eq!(arn, stream),
        other => panic!("expected Stream, got {other:?}"),
    }
}

#[test]
fn classify_old_format_four_fields_is_expired() {
    // Four pre-upgrade fields with a parseable timestamp, no stream ARN.
    let old = b64("shardId-2|AFTER_SEQUENCE_NUMBER|7|1000");
    assert!(matches!(
        super::classify_shard_iterator(&old),
        super::ShardIteratorClass::Expired(None)
    ));
}

#[test]
fn classify_undecodable_or_short_or_unparseable_is_invalid() {
    // Not base64.
    assert!(matches!(
        super::classify_shard_iterator("!!!not base64!!!"),
        super::ShardIteratorClass::Invalid
    ));
    // Three fields: decodes but is not the old four-field shape.
    let three = b64("shardId-3|AFTER_SEQUENCE_NUMBER|7");
    assert!(matches!(
        super::classify_shard_iterator(&three),
        super::ShardIteratorClass::Invalid
    ));
    // Four fields but an unparseable timestamp.
    let bad_ts = b64("shardId-4|AFTER_SEQUENCE_NUMBER|7|notanumber");
    assert!(matches!(
        super::classify_shard_iterator(&bad_ts),
        super::ShardIteratorClass::Invalid
    ));
}

/// An edited token is Invalid, as the service answers an edited token
/// (measured 2026-12-16, us-east-1), and a token an earlier release issued is
/// Expired. `third` is the token's third segment.
#[test]
fn an_edited_token_is_invalid_and_an_earlier_releases_token_is_expired() {
    let stream = "arn:aws:dynamodb:us-east-1:1:table/T/stream/2026-10-20T16:17:40.188";
    let token =
        super::encode_shard_iterator("shardId-1", "AFTER_SEQUENCE_NUMBER", "42", 1000, stream);
    let third = token.rsplit('|').next().expect("a third segment");
    let last = if token.ends_with('A') { "B" } else { "A" };
    let rows = [
        ("as issued", token.clone(), "Stream"),
        (
            "last character replaced",
            format!("{}{last}", &token[..token.len() - 1]),
            "Invalid",
        ),
        (
            "another table",
            format!("{}|1|{third}", stream.replace("/T/", "/U/")),
            "Invalid",
        ),
        (
            "an empty stream ARN, its checksum valid",
            super::encode_shard_iterator("shardId-1", "AFTER_SEQUENCE_NUMBER", "42", 1000, ""),
            "Invalid",
        ),
        ("version 2", format!("{stream}|2|{third}"), "Invalid"),
        (
            "first 11 characters cut",
            format!("{stream}|1|{}", &third[11..]),
            "Invalid",
        ),
        (
            "A repeated",
            format!("{stream}|1|{}", "A".repeat(third.len())),
            "Invalid",
        ),
        ("empty", format!("{stream}|1|"), "Invalid"),
        ("alone", third.to_owned(), "Invalid"),
        // The shape of a third segment whose checksum bytes are ASCII, so
        // it decodes as UTF-8 and reaches the check of the fifth field.
        (
            "alone, ending in four ASCII bytes",
            b64("shardId-1|AFTER_SEQUENCE_NUMBER|42|1000|00000000000000000000000000000000abcd"),
            "Invalid",
        ),
        // The last byte of the random value with its lowest bit flipped:
        // base64 of the same length that fails only the checksum.
        (
            "a byte of the third segment changed",
            format!("{stream}|1|{}", flip_last_random_byte(third)),
            "Invalid",
        ),
        ("four segments", format!("{token}|x"), "Invalid"),
        // The service drops trailing empty segments and reads the version as
        // an integer (measured 2026-12-16).
        ("one trailing |", format!("{token}|"), "Stream"),
        ("three trailing |", format!("{token}|||"), "Stream"),
        (
            "padded with | to 2048 characters",
            format!("{token:|<2048}"),
            "Stream",
        ),
        ("version 01", format!("{stream}|01|{third}"), "Stream"),
        ("version 001", format!("{stream}|001|{third}"), "Stream"),
        ("version +1", format!("{stream}|+1|{third}"), "Stream"),
        (
            "earlier, with the stream ARN",
            b64(&format!("shardId-1|T|42|1000|{stream}")),
            "Expired",
        ),
        (
            "earlier, before the stream ARN",
            b64("shardId-1|T|42|1000"),
            "Expired",
        ),
        // v0.1.14 issued the next iterator of a token without a stream ARN
        // with an empty fifth field.
        (
            "earlier, an empty stream ARN",
            b64("shardId-1|T|42|1000|"),
            "Expired",
        ),
    ];
    let wrong: Vec<_> = rows
        .iter()
        .filter_map(|(row, token, want)| {
            let got = format!("{:?}", super::classify_shard_iterator(token));
            (!got.starts_with(want)).then_some((*row, got))
        })
        .collect();
    assert!(wrong.is_empty(), "rows that classify wrong: {wrong:?}");
}

#[test]
fn a_token_without_a_stream_arn_gets_the_answer_the_authorization_layer_gives() {
    // Two and three fields have no timestamp (invalid), four fields with a
    // timestamp come from before the ARN was carried (expired), and a
    // timestamp that is not a number is invalid.
    for token in [
        b64("shardId-5|AFTER_SEQUENCE_NUMBER"),
        b64("shardId-3|AFTER_SEQUENCE_NUMBER|7"),
        b64("shardId-2|AFTER_SEQUENCE_NUMBER|7|1000"),
        b64("shardId-4|AFTER_SEQUENCE_NUMBER|7|notanumber"),
    ] {
        let it = super::decode_shard_iterator(&token).expect("the token decodes");
        let expected = match super::classify_shard_iterator(&token) {
            super::ShardIteratorClass::Expired(_) => {
                super::DynamoDbError::ExpiredIteratorException(
                    super::SHARD_ITERATOR_EXPIRED_MESSAGE.to_owned(),
                )
            }
            super::ShardIteratorClass::Invalid => {
                super::DynamoDbError::ValidationException("Invalid ShardIterator".to_owned())
            }
            super::ShardIteratorClass::Stream(_) => panic!("the token carries no stream ARN"),
        };
        assert_eq!(
            format!("{:?}", super::no_stream_arn_error(&it)),
            format!("{expected:?}")
        );
    }
}

// The shard lookup delegates a shard id within the length bound to
// `storage_to_dynamo`, so a backend-classified error reaches the client as that
// mapping gives it (`service_error_log_tests`).
#[test]
fn a_service_error_reaches_the_client_as_classified_through_the_shard_lookup() {
    for (error, body) in crate::service_error_log_tests::rows() {
        let got = super::shard_lookup_error(
            65,
            extenddb_storage::error::StorageError::Service(error.clone()),
        );
        assert_eq!(
            crate::service_error_log_tests::client_body(&got),
            body,
            "{error:?}"
        );
    }
}

/// `ListStreams` lists every failed member constraint in one message, `limit`
/// first (measured 2026-11-21 for `Limit` 0 beside a start ARN under 37
/// characters), and refuses a start ARN over 1024 characters with the maximum
/// sentence, `limit` first beside `Limit` 0 (measured 2026-12-12 in us-east-1,
/// with the members sent in either order).
#[test]
fn list_streams_member_clauses_join_in_one_message() {
    const LIMIT: &str = "Value at 'limit' failed to satisfy constraint: Member must have value greater than or equal to 1";
    const MIN: &str = "Value at 'exclusiveStartStreamArn' failed to satisfy constraint: Member must have length greater than or equal to 37";
    const MAX: &str = "Value at 'exclusiveStartStreamArn' failed to satisfy constraint: Member must have length less than or equal to 1024";
    let clauses =
        |limit: Option<i64>, start: Option<String>| super::member_clauses(limit, start.as_deref());
    let x = |n: usize| Some("x".repeat(n));
    assert!(clauses(None, None).is_empty());
    assert!(clauses(Some(1), x(37)).is_empty());
    assert!(clauses(Some(100), x(1024)).is_empty());
    assert_eq!(clauses(Some(0), None), [LIMIT]);
    assert_eq!(clauses(None, x(36)), [MIN]);
    assert_eq!(clauses(None, Some(String::new())), [MIN]);
    assert_eq!(clauses(Some(0), x(3)), [LIMIT, MIN]);
    assert_eq!(clauses(Some(-5), x(3)), [LIMIT, MIN]);
    assert_eq!(clauses(None, x(1025)), [MAX]);
    assert_eq!(clauses(Some(2), x(5000)), [MAX]);
    assert_eq!(clauses(Some(0), x(1025)), [LIMIT, MAX]);
    // Characters are counted, not bytes.
    assert!(clauses(None, Some("\u{e9}".repeat(1024))).is_empty());
    assert_eq!(clauses(None, Some("\u{e9}".repeat(1025))), [MAX]);
    // A character above U+FFFF counts as one character. The rows below are
    // the values sent to DynamoDB Streams in us-east-1 on 2026-12-12 and
    // 2026-12-13, each twice, (18 U+1F600 beside `Limit` 0 on 2026-12-16)
    // with the service's answers: 18 and 19 U+1F600 and `x` then 18 U+1F600
    // get the minimum sentence, and 512 and 513 U+1F600 and 1023 `x` then
    // U+1F600 pass the length check and get `Invalid StreamArn` later.
    let emoji = |n: usize| "\u{1F600}".repeat(n);
    let x_emoji = |x: usize, n: usize| Some(format!("{}{}", "x".repeat(x), emoji(n)));
    assert_eq!(clauses(None, x_emoji(1, 18)), [MIN]);
    assert_eq!(clauses(None, x_emoji(0, 18)), [MIN]);
    assert_eq!(clauses(None, x_emoji(0, 19)), [MIN]);
    assert!(clauses(None, x_emoji(0, 512)).is_empty());
    assert!(clauses(None, x_emoji(1023, 1)).is_empty());
    assert!(clauses(None, x_emoji(0, 513)).is_empty());
    assert_eq!(clauses(Some(0), x_emoji(0, 18)), [LIMIT, MIN]);
    assert_eq!(clauses(Some(0), x_emoji(1, 18)), [LIMIT, MIN]);
    assert_eq!(clauses(Some(0), x_emoji(0, 19)), [LIMIT, MIN]);
    assert_eq!(clauses(Some(0), x_emoji(1023, 1)), [LIMIT]);
    assert_eq!(clauses(Some(0), x_emoji(0, 513)), [LIMIT]);
    // The bounds themselves in characters: 1024 passes, 1025 does not.
    assert!(clauses(None, x_emoji(0, 1024)).is_empty());
    assert_eq!(clauses(None, x_emoji(0, 1025)), [MAX]);
    assert_eq!(
        extenddb_core::error::validation_errors_detected(&clauses(Some(0), x(3))),
        format!("2 validation errors detected: {LIMIT}; {MIN}")
    );
}

/// The `SizeBytes` of an answer is the size of `Keys` plus each image the
/// record carries, whatever size the writer stored (the item size).
#[test]
fn the_answer_size_counts_keys_and_each_image_the_record_carries() {
    use extenddb_core::types::{AttributeValue, StreamRecordData, StreamViewType};
    use std::collections::BTreeMap;
    type Image = BTreeMap<String, AttributeValue>;
    let key: Image = BTreeMap::from([("pk".to_owned(), AttributeValue::S("k".to_owned()))]);
    let mut item = key.clone();
    item.insert("v".to_owned(), AttributeValue::S("abc".to_owned()));
    let sized = |new: Option<&Image>, old: Option<&Image>| {
        let mut d = StreamRecordData {
            approximate_creation_date_time: 0,
            keys: key.clone(),
            new_image: new.cloned(),
            old_image: old.cloned(),
            sequence_number: "1".to_owned(),
            size_bytes: 999,
            stream_view_type: StreamViewType::NewAndOldImages,
        };
        super::report_size_bytes(&mut d);
        d.size_bytes
    };
    assert_eq!(sized(None, None), 3);
    assert_eq!(sized(Some(&item), None), 3 + 7);
    assert_eq!(sized(None, Some(&item)), 3 + 7);
    assert_eq!(sized(Some(&item), Some(&item)), 3 + 7 + 7);
}
