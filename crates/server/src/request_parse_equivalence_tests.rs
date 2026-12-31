// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The check a request body gets before authentication refuses what the parse
//! after authentication refuses (#1416).
//!
//! `check_request_value` reads a body without a tree. These tests compare it
//! with `parse_request_value` over mutated bodies, pin the answer of the
//! handler to a body the two once disagreed on (an object whose first key is
//! `serde_json`'s raw value key), and pin the depth at which the handler stops
//! using the check.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri};
use extenddb_core::error::DynamoDbError;

use crate::AppState;
use crate::request_parse::{
    REQUEST_WORKER_STACK_SIZE, UNAUTHENTICATED_PARSE_DEPTH, check_before_authentication,
    check_request_value, nesting_depth, parse_request_value,
};
use crate::request_parse_memory_tests::{NoCaller, raw_wrapped, server_with};

/// The key `serde_json` reserves for a raw value, as a JSON string.
const RAW: &str = r#""$serde_json::private::RawValue""#;

/// [`RAW`] escaped for use inside a JSON string.
const RAW_IN_STRING: &str = r#"\"$serde_json::private::RawValue\""#;

#[test]
fn the_value_check_answers_as_the_parse_does_for_mutated_bodies() {
    // The pre-auth check of a shallow body must refuse exactly the bodies the
    // parse refuses. Each seed is cut short at every length and has each byte
    // replaced by each of a set of bytes (quote, escape, control byte, high
    // byte, digit, structural bytes); every result gets the same answer from
    // both. The last seeds carry the raw value key: as the first key, as a
    // later key, nested, with a string, a number and an object for a value,
    // with a second member, and with a raw value inside a raw value.
    let raw_seeds: Vec<Vec<u8>> = [
        format!(r#"{{{RAW}:"x"}}"#),
        format!(r#"{{{RAW}:"[1,2]"}}"#),
        format!(r#"{{{RAW}:"{{\"a\":01}}"}}"#),
        format!(r"{{{RAW}:1}}"),
        format!(r#"{{{RAW}:"1","y":2}}"#),
        format!(r#"{{"a":{{{RAW}:"[1]"}}}}"#),
        format!(r#"{{"y":1,{RAW}:"[1]"}}"#),
        format!(r#"{{{RAW}:"{{{RAW_IN_STRING}:\"[1]\"}}"}}"#),
        format!(r#"{{{RAW}:"[1] x"}}"#),
        format!(r#"{{{RAW}:"\ud800"}}"#),
        format!(r#"[{{{RAW}:"[1]"}},{{{RAW}:"x"}},{{{RAW}:"{{}}"}}]"#),
        format!(r#"[{{{RAW}:"[1]"}},{{"a":{{{RAW}:"{{}}"}}}}]"#),
    ]
    .into_iter()
    .map(String::into_bytes)
    .chain([raw_wrapped(3, b"[1,\"a\\n\"]"), raw_wrapped(3, b"[1,01]")])
    .collect();
    let mut seeds: Vec<&[u8]> = vec![
        br#"{"TableName":"t","Item":{"pk":{"S":"a\u00e9\n"},"n":{"N":"12"},"l":{"L":[{"BOOL":true},{"NULL":true}]}}}"#,
        br#"{"x": 01, "a": [00, -01, 01.5, 1e5, 1E-5, -0], "m": {"y": null}}"#,
        b"{\"k\":\"caf\xc3\xa9\",\"b\":[1,2,[3,[4]]]}",
        br"[1e400]",
        br#"{"a":"\ud83d\ude00","b":"\ud83d"}"#,
        br"  [ ]  ",
    ];
    seeds.extend(raw_seeds.iter().map(Vec::as_slice));
    let bytes = [
        b'"', b'\\', b'{', b'}', b'[', b']', b',', b':', b'0', b'-', b'.', b'e', b'+', 0x00, 0x0c,
        0x1f, 0x7f, 0x80, 0xff, b' ',
    ];
    let mut checked = 0_usize;
    let mut refused = 0_usize;
    let mut run = |body: &[u8]| {
        let depth = nesting_depth(body);
        let parsed = parse_request_value(body, depth).map(drop);
        let checked_value = check_request_value(body, depth);
        // Only the parse refuses bytes after a top-level array or scalar:
        // then the value alone must pass it.
        if let (Err(_), Ok(())) = (&parsed, &checked_value)
            && let Ok(end) = crate::request_syntax::skip_value(body)
            && crate::request_syntax::first_token(body) != Some(b'{')
            && end < body.len()
            && parse_request_value(&body[..end], depth).is_ok()
        {
            checked += 1;
            return;
        }
        assert_eq!(
            parsed.is_ok(),
            checked_value.is_ok(),
            "{:?}",
            String::from_utf8_lossy(body)
        );
        if let (Err(a), Err(b)) = (&parsed, &checked_value) {
            // After authentication an invalid UTF-8 byte names its offset; the
            // check before authentication never sends a text.
            if a.to_string().contains("malformed input around byte") {
                assert!(
                    matches!(b, DynamoDbError::SerializationException(m) if m.is_empty()),
                    "{b:?}"
                );
            } else {
                assert_eq!(a.to_string(), b.to_string());
            }
            refused += 1;
        }
        checked += 1;
    };
    for seed in seeds {
        for cut in 0..=seed.len() {
            run(&seed[..cut]);
        }
        for at in 0..seed.len() {
            for b in bytes {
                let mut body = seed.to_vec();
                body[at] = b;
                run(&body);
            }
        }
    }
    assert!(checked > 10_000, "{checked}");
    assert!(
        refused > 2_500 && refused < checked,
        "{refused} of {checked}"
    );
}

#[test]
fn the_raw_value_key_is_read_by_the_check_as_by_the_parse() {
    // Rows: a body, and whether the parse accepts it. The check gives the
    // same answer for each.
    let rows: Vec<(String, bool)> = vec![
        (format!(r#"{{{RAW}:"x"}}"#), false),
        (format!(r#"{{{RAW}:"[1,2]"}}"#), true),
        (format!(r"{{{RAW}:1}}"), false),
        (format!(r#"{{{RAW}:"1","y":2}}"#), false),
        (format!(r#"{{"y":1,{RAW}:"[1]"}}"#), true),
        (format!(r#"{{{RAW}:"{{{RAW_IN_STRING}:\"[1]\"}}"}}"#), true),
        (format!(r#"{{{RAW}:"{{{RAW_IN_STRING}:\"x\"}}"}}"#), false),
    ];
    let mut rows = rows;
    rows.extend([
        (
            String::from_utf8(raw_wrapped(5, b"[1,\"a\\n\"]")).unwrap(),
            true,
        ),
        (String::from_utf8(raw_wrapped(5, b"[1,01]")).unwrap(), false),
        (
            String::from_utf8(raw_wrapped(5, b"[1,\"\\ud800\"]")).unwrap(),
            false,
        ),
        (format!(r#"[{{{RAW}:"[1]"}},{{{RAW}:"x"}}]"#), false),
        (format!(r#"[{{{RAW}:"[1]"}},{{{RAW}:"{{}}"}}]"#), true),
        // The text of a raw value is read with `serde_json`'s default
        // recursion limit of 128 levels, by the check as by the parse. This
        // fails when the check disables the limit on that reader.
        (
            String::from_utf8(raw_wrapped(1, &nested(127, b"1"))).unwrap(),
            true,
        ),
        (
            String::from_utf8(raw_wrapped(1, &nested(128, b"1"))).unwrap(),
            false,
        ),
    ]);
    for (body, accepted) in &rows {
        let body = body.as_bytes();
        let depth = nesting_depth(body);
        assert_eq!(
            parse_request_value(body, depth).is_ok(),
            *accepted,
            "parse of {}",
            String::from_utf8_lossy(body)
        );
        assert_eq!(
            check_request_value(body, depth).is_ok(),
            *accepted,
            "check of {}",
            String::from_utf8_lossy(body)
        );
    }
}

/// `levels` nested arrays around `leaf`.
fn nested(levels: usize, leaf: &[u8]) -> Vec<u8> {
    [b"[".repeat(levels), leaf.to_vec(), b"]".repeat(levels)].concat()
}

#[test]
fn the_check_covers_a_body_nested_to_exactly_the_unauthenticated_depth() {
    // A body at `UNAUTHENTICATED_PARSE_DEPTH` levels gets the check that reads
    // it as the parse does, so a fault the parse refuses and the syntax walk
    // passes (a bad `\u` escape, a number ending in `e`) is refused. A body
    // one level deeper gets the syntax walk, which passes them. This fails if
    // the comparison in `check_before_authentication` moves by one level. A
    // lone surrogate and an invalid UTF-8 byte pass at every depth (#1196).
    let with_tail =
        |levels: usize, leaf: &[u8], tail: &[u8]| [nested(levels, leaf), tail.to_vec()].concat();
    let rows: [(&str, &[u8], &[u8]); 2] = [
        ("bad escape", br#""\u12G4""#, b""),
        ("number ending in e", b"1e", b""),
    ];
    for (name, leaf, tail) in rows {
        let at = with_tail(UNAUTHENTICATED_PARSE_DEPTH, leaf, tail);
        let past = with_tail(UNAUTHENTICATED_PARSE_DEPTH + 1, leaf, tail);
        assert_eq!(nesting_depth(&at), UNAUTHENTICATED_PARSE_DEPTH);
        assert_eq!(nesting_depth(&past), UNAUTHENTICATED_PARSE_DEPTH + 1);
        assert!(
            check_before_authentication(&at, nesting_depth(&at)).is_err(),
            "{name} at the depth"
        );
        assert!(
            check_before_authentication(&past, nesting_depth(&past)).is_ok(),
            "{name} one level past the depth"
        );
    }
}

/// An authentication provider that accepts every caller.
pub(crate) struct AnyCaller;

#[async_trait::async_trait]
impl extenddb_auth::AuthProvider for AnyCaller {
    async fn authenticate(
        &self,
        _headers: &HeaderMap,
        _body: &[u8],
    ) -> Result<extenddb_auth::AuthIdentity, DynamoDbError> {
        Ok(extenddb_auth::AuthIdentity::User {
            account_id: "123456789012".to_owned(),
            user_name: "dev".to_owned(),
        })
    }
}

/// `ListTables` with `body` on `state`: the status and the error type.
async fn answer(state: &Arc<AppState>, body: &[u8]) -> (StatusCode, String) {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-target",
        HeaderValue::from_static("DynamoDB_20120810.ListTables"),
    );
    let response = crate::handler::handle_request(
        State(state.clone()),
        Uri::from_static("/"),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        headers,
        Ok(Bytes::copy_from_slice(body)),
    )
    .await;
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let error = body["__type"].as_str().unwrap_or_default();
    (status, error.rsplit('#').next().unwrap().to_owned())
}

#[tokio::test]
async fn the_raw_value_key_is_refused_before_and_after_authentication() {
    // The body the check once accepted and the parse refused. Where the
    // caller is refused, the answer is the serialization fault, as on a build
    // without the check; where the caller is accepted, the parse after
    // authentication refuses it the same way. A body the parse accepts keeps
    // the answer of the caller's authentication.
    let refused = format!(r#"{{{RAW}:"x"}}"#);
    let accepted = format!(r#"{{{RAW}:"[1]"}}"#);
    let unknown = server_with(Arc::new(NoCaller)).await;
    let known = server_with(Arc::new(AnyCaller)).await;
    for (state, body, expected) in [
        (&unknown, &refused, "SerializationException"),
        (&known, &refused, "SerializationException"),
        (&unknown, &accepted, "MissingAuthenticationTokenException"),
    ] {
        let (status, error) = answer(state, body.as_bytes()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(error, expected, "{body}");
    }
}

/// `target` with `body` on `state`: the status, the error type and the error
/// message when the response carries one.
async fn target_answer(
    state: &Arc<AppState>,
    target: &'static str,
    body: &[u8],
) -> (StatusCode, String, Option<String>) {
    let mut headers = HeaderMap::new();
    headers.insert("x-amz-target", HeaderValue::from_static(target));
    let response = crate::handler::handle_request(
        State(state.clone()),
        Uri::from_static("/"),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        headers,
        Ok(Bytes::copy_from_slice(body)),
    )
    .await;
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let error = body["__type"].as_str().unwrap_or_default();
    let error = error.rsplit('#').next().unwrap().to_owned();
    let message = body["message"].as_str().map(str::to_owned);
    (status, error, message)
}

#[tokio::test]
async fn search_vectors_eof_faults_reach_the_handler_with_the_parser_text() {
    let state = server_with(Arc::new(AnyCaller)).await;
    let rows: [(&[u8], &str); 7] = [
        (b"", "EOF while parsing a value at line 1 column 0"),
        (b"  ", "EOF while parsing a value at line 1 column 2"),
        (b"\t", "EOF while parsing a value at line 1 column 1"),
        (b"\n", "EOF while parsing a value at line 2 column 0"),
        (b" \n  ", "EOF while parsing a value at line 2 column 2"),
        (
            br#"{"TableName":"#,
            "EOF while parsing a value at line 1 column 13",
        ),
        (
            br#"{"TableName":"x","#,
            "EOF while parsing a value at line 1 column 17",
        ),
    ];
    for (body, expected) in rows {
        let (status, error, message) =
            target_answer(&state, "DynamoDB_20120810.SearchVectors", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
        assert_eq!(error, "ValidationException", "{body:?}");
        assert_eq!(message.as_deref(), Some(expected), "{body:?}");
        let (status, error, message) =
            target_answer(&state, "DynamoDB_20120810.PutItem", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
        assert_eq!(error, "SerializationException", "{body:?}");
        assert_eq!(message, None, "{body:?}");
    }
    for body in [
        b"}".as_slice(),
        br#"{"TopK":01,"#.as_slice(),
        br#"{"TableName":123,"IndexName":"i","#.as_slice(),
        br#"{"TableName":"t","IndexName":"i","SearchVector":[{"N":1}],"#.as_slice(),
        br#"{"Unknown":1."#.as_slice(),
        br#"{"TableName":"t","IndexName":"i","SearchVector":[{"X":"1"}],"#.as_slice(),
        br#"{"TableName":"t","IndexName":"i","SearchVector":[{"S":"a","N":"1"}],"#.as_slice(),
    ] {
        let (status, error, message) =
            target_answer(&state, "DynamoDB_20120810.SearchVectors", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
        assert_eq!(error, "SerializationException", "{body:?}");
        assert_eq!(message, None, "{body:?}");
    }
    // Values the service reads cleanly stay clean, and these faults are its
    // own validation answers. `None` is the EOF text at the end of the body.
    for (body, expected) in [
        (
            br#"{"TableName":"t","IndexName":"i","SearchVector":[{"NULL":false}],"#.as_slice(),
            None,
        ),
        (
            br#"{"TableName":"t","IndexName":"i","SearchVector":[{"SS":[]}],"#.as_slice(),
            None,
        ),
        (
            br#"{"TableName":"t","IndexName":"i","SearchVector":[{"B":"Y"}],"#.as_slice(),
            None,
        ),
        (
            br#"{"TableName":"t","TableName":"u","#.as_slice(),
            Some("duplicate field `TableName` at line 1 column 28"),
        ),
        (
            br#"{"TopK":1,"TopK":2,"#.as_slice(),
            Some("duplicate field `TopK` at line 1 column 16"),
        ),
    ] {
        let expected = expected.map_or_else(
            || format!("EOF while parsing a value at line 1 column {}", body.len()),
            str::to_owned,
        );
        let (status, error, message) =
            target_answer(&state, "DynamoDB_20120810.SearchVectors", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
        assert_eq!(error, "ValidationException", "{body:?}");
        assert_eq!(message.as_deref(), Some(expected.as_str()), "{body:?}");
    }
    // A repeated key in a name or value map, and a top-level array, are type
    // faults. A repeated key inside an `M` value stays an EOF.
    for body in [
        br##"{"ExpressionAttributeNames":{"#a":"b","#a":"c"},"##.as_slice(),
        br#"{"ExpressionAttributeValues":{":a":{"S":"b"},":a":{"S":"c"}},"#.as_slice(),
        br#"["a""#.as_slice(),
    ] {
        let (status, error, message) =
            target_answer(&state, "DynamoDB_20120810.SearchVectors", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
        assert_eq!(error, "SerializationException", "{body:?}");
        assert_eq!(message, None, "{body:?}");
    }
    let (_, error, _) = target_answer(
        &state,
        "DynamoDB_20120810.SearchVectors",
        br#"{"ExpressionAttributeValues":{":a":{"M":{"k":{"S":"b"},"k":{"S":"c"}}},"#,
    )
    .await;
    assert_eq!(error, "ValidationException");
    // Deep cut bodies past the ceiling get the message-less refusal for every
    // operation, as main does.
    for levels in [6_000, 16_001, 20_000] {
        let body = format!("{{\"x\":{}", "[".repeat(levels));
        for target in [
            "DynamoDB_20120810.SearchVectors",
            "DynamoDB_20120810.PutItem",
        ] {
            let (status, error, message) = target_answer(&state, target, body.as_bytes()).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{levels}");
            assert_eq!(error, "SerializationException", "{levels}");
            assert_eq!(message, None, "{levels}");
        }
    }
}

/// The typed `SearchVectors` pass keeps `serde_json`'s recursion limit of 128,
/// as the service does: a cut body answers the EOF text up to 62 nested
/// `{"L":[` and a message-less `SerializationException` from 63. The handler
/// runs on a thread with [`REQUEST_WORKER_STACK_SIZE`] of stack, as it does in
/// the server.
#[test]
fn search_vectors_typed_pass_keeps_the_default_recursion_limit() {
    std::thread::Builder::new()
        .stack_size(REQUEST_WORKER_STACK_SIZE)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let state = server_with(Arc::new(AnyCaller)).await;
                    // The typed pass keeps serde_json's recursion limit of 128, as the service
                    // does: a cut body answers the EOF text up to 62 nested `{"L":[` and a
                    // message-less SerializationException from 63.
                    for (levels, validation) in [(20, true), (62, true), (63, false), (64, false)] {
                        let body = format!(
                            "{{\"TableName\":\"t\",\"SearchVector\":[{}",
                            "{\"L\":[".repeat(levels)
                        );
                        let expected =
                            format!("EOF while parsing a list at line 1 column {}", body.len());
                        let (status, error, message) = target_answer(
                            &state,
                            "DynamoDB_20120810.SearchVectors",
                            body.as_bytes(),
                        )
                        .await;
                        assert_eq!(status, StatusCode::BAD_REQUEST, "{levels}");
                        if validation {
                            assert_eq!(error, "ValidationException", "{levels}");
                            assert_eq!(message.as_deref(), Some(expected.as_str()), "{levels}");
                        } else {
                            assert_eq!(error, "SerializationException", "{levels}");
                            assert_eq!(message, None, "{levels}");
                        }
                    }
                });
        })
        .unwrap()
        .join()
        .unwrap();
}

#[tokio::test]
async fn search_vectors_authenticates_before_reading_the_body() {
    let state = server_with(Arc::new(NoCaller)).await;
    for body in [br#"{"TableName":"#.as_slice(), b"}".as_slice()] {
        let (status, error, _) =
            target_answer(&state, "DynamoDB_20120810.SearchVectors", body).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
        assert_eq!(error, "MissingAuthenticationTokenException", "{body:?}");
    }
    let (status, error, message) =
        target_answer(&state, "DynamoDB_20120810.PutItem", br#"{"TableName":"#).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(error, "SerializationException");
    assert_eq!(message, None);
}
