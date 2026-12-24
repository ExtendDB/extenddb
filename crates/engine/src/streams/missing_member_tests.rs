// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `DescribeStream` without a `StreamArn` and `GetRecords` without a
//! `ShardIterator`, as the handlers answer them. The server gives the same
//! `GetRecords` answer before the handler; tests/python/
//! test_streams_missing_member.py sends both on the wire.
//!
//! Measured on DynamoDB Streams in us-east-1 on 2026-12-18, each request
//! twice, SDK parameter validation off:
//!
//! ```text
//! DescribeStream {}, {"StreamArn": null}, {"Limit": 0}:
//! 400 ValidationException "Invalid StreamArn"
//! GetRecords {}, {"ShardIterator": null}, {"Limit": 0}:
//! 400 ValidationException "Invalid ShardIterator: Missing ShardIterator"
//! GetRecords {"ShardIterator": ""}:
//! 400 ValidationException "Invalid ShardIterator"
//! GetRecords {"Limit": 1.5}, {"ShardIterator": null, "Limit": 1.5},
//! {"Limit": 1e20} (2026-12-23):
//! 400 ValidationException "Invalid ShardIterator: Missing ShardIterator"
//! DescribeStream {"Limit": "x"}, {"StreamArn": null, "Limit": "x"}, and
//! GetRecords {"Limit": "x"}, {"ShardIterator": null, "Limit": "x"}:
//! 400 SerializationException (a member of the wrong type comes first);
//! for GetRecords "STRING_VALUE cannot be converted to Integer", and for
//! {"ShardIterator": null, "Limit": true} (2026-12-23) "TRUE_VALUE cannot be
//! converted to Integer"
//! ```

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;

use super::{handle_describe_stream, handle_get_records};
use crate::partiql::test_context::context;

fn validation(result: Result<Value, DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::ValidationException(m)) => m,
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

#[tokio::test]
async fn describe_stream_without_a_stream_arn_is_invalid_stream_arn() {
    let ctx = context(None).await;
    for body in [
        json!({}),
        json!({ "StreamArn": null }),
        json!({ "Limit": 0 }),
        json!({ "StreamArn": null, "ShardFilter": { "Type": "bad" }, "Limit": 0 }),
    ] {
        let got = validation(handle_describe_stream(body.clone(), &ctx).await);
        assert_eq!(got, extenddb_core::error::INVALID_STREAM_ARN, "{body}");
    }
}

#[tokio::test]
async fn get_records_without_a_shard_iterator_is_missing_shard_iterator() {
    let ctx = context(None).await;
    for (body, want) in [
        (json!({}), extenddb_core::error::MISSING_SHARD_ITERATOR),
        (
            json!({ "ShardIterator": null }),
            extenddb_core::error::MISSING_SHARD_ITERATOR,
        ),
        (
            json!({ "Limit": 0 }),
            extenddb_core::error::MISSING_SHARD_ITERATOR,
        ),
        (
            json!({ "Limit": 1.5 }),
            extenddb_core::error::MISSING_SHARD_ITERATOR,
        ),
        (
            json!({ "ShardIterator": null, "Limit": 1.5 }),
            extenddb_core::error::MISSING_SHARD_ITERATOR,
        ),
        (
            json!({ "Limit": 1e20 }),
            extenddb_core::error::MISSING_SHARD_ITERATOR,
        ),
        (json!({ "ShardIterator": "" }), "Invalid ShardIterator"),
    ] {
        let got = validation(handle_get_records(body.clone(), &ctx).await);
        assert_eq!(got, want, "{body}");
    }
}

#[tokio::test]
async fn a_wrong_type_member_is_answered_before_the_missing_one() {
    let ctx = context(None).await;
    for body in [
        json!({ "Limit": "x" }),
        json!({ "StreamArn": null, "Limit": "x" }),
    ] {
        let got = handle_describe_stream(body.clone(), &ctx).await;
        assert!(
            matches!(got, Err(DynamoDbError::SerializationException(_))),
            "{body}: {got:?}"
        );
    }
    for (body, want) in [
        (
            json!({ "Limit": "x" }),
            "STRING_VALUE cannot be converted to Integer",
        ),
        (
            json!({ "ShardIterator": null, "Limit": "x" }),
            "STRING_VALUE cannot be converted to Integer",
        ),
        (
            json!({ "ShardIterator": null, "Limit": true }),
            "TRUE_VALUE cannot be converted to Integer",
        ),
    ] {
        match handle_get_records(body.clone(), &ctx).await {
            Err(DynamoDbError::SerializationException(m)) => assert_eq!(m, want, "{body}"),
            other => panic!("{body}: expected SerializationException, got {other:?}"),
        }
    }
}
