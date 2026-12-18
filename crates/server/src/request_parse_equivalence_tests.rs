// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The check a request body gets before authentication refuses what the parse
//! after authentication refuses (#1416).
//!
//! `check_request_value` reads a body without a tree. These tests compare it
//! with `parse_request_value` over mutated bodies, pin that both read
//! `serde_json`'s raw value key as an ordinary member, as the service does
//! (#2076), and pin the depth at which the handler stops using the check.

use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri};
use extenddb_core::error::DynamoDbError;

use crate::AppState;
use crate::request_parse::{
    UNAUTHENTICATED_PARSE_DEPTH, check_before_authentication, check_request_value, nesting_depth,
    parse_request_value,
};
use crate::request_parse_memory_tests::{NoCaller, server_with};

/// The key `serde_json` reserves for a raw value, as a JSON string.
const RAW: &str = r#""$serde_json::private::RawValue""#;

/// [`RAW`] escaped for use inside a JSON string.
const RAW_IN_STRING: &str = r#"\"$serde_json::private::RawValue\""#;

/// `leaf` as the string of `levels` raw value keys, one inside the other:
/// `{"$serde_json::private::RawValue":"<text>"}`, where `<text>` is the level
/// below as a JSON string. Each level escapes the quotes and backslashes of
/// every level below it.
fn raw_wrapped(levels: usize, leaf: &[u8]) -> Vec<u8> {
    let mut text = leaf.to_vec();
    for _ in 0..levels {
        let mut escaped = Vec::with_capacity(text.len() + 64);
        for &b in &text {
            if b == b'"' || b == b'\\' {
                escaped.push(b'\\');
            }
            escaped.push(b);
        }
        text = [
            br#"{"$serde_json::private::RawValue":""#.as_slice(),
            &escaped,
            br#""}"#,
        ]
        .concat();
    }
    text
}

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
        assert_eq!(
            parsed.is_ok(),
            checked_value.is_ok(),
            "{:?}",
            String::from_utf8_lossy(body)
        );
        if let (Err(a), Err(b)) = (&parsed, &checked_value) {
            assert_eq!(a.to_string(), b.to_string());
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
fn the_raw_value_key_is_an_ordinary_member_in_the_check_and_the_parse() {
    // Rows: a body, and the tree the parse builds, or `None` where the parse
    // refuses the body. The check accepts and refuses the same bodies, and
    // the parse keeps the key as a member. The service reads the key as an
    // ordinary member (measured 2026-12-13, us-east-1, signed ListTables,
    // twice each): `{<key>:"x"}`, `{<key>:1}`, `{<key>:"{\"Limit\":0}"}`,
    // `{<key>:"{"}`, the escaped key and the key nested in `x` are a 200, and
    // `{"Limit":{<key>:"0"}}` is the `SerializationException` of an object
    // where a number belongs.
    let raw = "$serde_json::private::RawValue";
    let rows: Vec<(String, Option<serde_json::Value>)> = vec![
        (
            format!(r#"{{{RAW}:"x"}}"#),
            Some(serde_json::json!({ raw: "x" })),
        ),
        (format!(r"{{{RAW}:1}}"), Some(serde_json::json!({ raw: 1 }))),
        (
            format!(r#"{{{RAW}:"{{\"Limit\":0}}"}}"#),
            Some(serde_json::json!({ raw: "{\"Limit\":0}" })),
        ),
        (
            format!(r#"{{{RAW}:"1","y":2}}"#),
            Some(serde_json::json!({ raw: "1", "y": 2 })),
        ),
        (
            format!(r#"{{"Limit":{{{RAW}:"0"}}}}"#),
            Some(serde_json::json!({ "Limit": { raw: "0" } })),
        ),
        (
            r#"{"\u0024serde_json::private::RawValue":"x"}"#.to_owned(),
            Some(serde_json::json!({ raw: "x" })),
        ),
        (
            r#"{"x":{"$serde_json::private::RawValu\u0065":"{}"}}"#.to_owned(),
            Some(serde_json::json!({ "x": { raw: "{}" } })),
        ),
        (
            format!(r#"{{{RAW}:"{{{RAW_IN_STRING}:\"x\"}}"}}"#),
            Some(serde_json::json!({ raw: format!("{{\"{raw}\":\"x\"}}") })),
        ),
        (
            format!(r#"{{{RAW}:"{{"}}"#),
            Some(serde_json::json!({ raw: "{" })),
        ),
        (
            format!(r#"[{{{RAW}:"[1]"}},{{{RAW}:"x"}}]"#),
            Some(serde_json::json!([{ raw: "[1]" }, { raw: "x" }])),
        ),
        // A string the parser refuses is refused under the key too.
        (format!(r#"{{{RAW}:"\ud800"}}"#), None),
        (format!(r#"{{{RAW}:"x",}}"#), None),
    ];
    for (body, tree) in &rows {
        let body = body.as_bytes();
        let depth = nesting_depth(body);
        let parsed = parse_request_value(body, depth).ok();
        assert_eq!(&parsed, tree, "parse of {}", String::from_utf8_lossy(body));
        assert_eq!(
            check_request_value(body, depth).is_ok(),
            tree.is_some(),
            "check of {}",
            String::from_utf8_lossy(body)
        );
    }
    // The text of a raw value key nested five levels, around a body the
    // service refuses as a member of its own, is one string: both accept it.
    let deep = nested(200, b"1");
    for leaf in [b"[1,01]".as_slice(), br#"[1,"a\n"]"#, &deep] {
        let body = raw_wrapped(5, leaf);
        let depth = nesting_depth(&body);
        assert_eq!(depth, 1);
        assert!(parse_request_value(&body, depth).is_ok());
        assert!(check_request_value(&body, depth).is_ok());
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
    // passes (a lone surrogate, a byte after the value, an invalid UTF-8
    // byte) is refused. A body one level deeper gets the syntax walk, which
    // passes them. This fails if the comparison in
    // `check_before_authentication` moves by one level.
    let with_tail =
        |levels: usize, leaf: &[u8], tail: &[u8]| [nested(levels, leaf), tail.to_vec()].concat();
    let rows: [(&str, &[u8], &[u8]); 3] = [
        ("lone surrogate", br#""\ud800""#, b""),
        ("invalid UTF-8 byte", b"\"\xff\"", b""),
        ("byte after the value", b"1", b"x"),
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
async fn the_raw_value_key_is_a_member_before_and_after_authentication() {
    // An unknown caller is refused at authentication, as for any body the
    // service reads (measured 2026-12-13, us-east-1, unsigned ListTables:
    // `MissingAuthenticationTokenException` for each body here). For a known
    // caller the service lists the tables for the first two bodies and
    // refuses the third with the serialization fault of a map where `Limit`
    // is a number (signed ListTables, the same day: 200, 200 and
    // `SerializationException`). The caller here holds no policy, so each
    // body the parse reads goes on to authorization and is refused there; the
    // `Limit` member is read by the operation, after authorization.
    let ignored = format!(r#"{{{RAW}:"x"}}"#);
    let replaced = format!(r#"{{{RAW}:"{{\"Limit\":0}}"}}"#);
    let nested_limit = format!(r#"{{"Limit":{{{RAW}:"0"}}}}"#);
    let unknown = server_with(Arc::new(NoCaller)).await;
    let known = server_with(Arc::new(AnyCaller)).await;
    for body in [&ignored, &replaced, &nested_limit] {
        let (status, error) = answer(&unknown, body.as_bytes()).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(error, "MissingAuthenticationTokenException", "{body}");
    }
    for (body, status, error) in [
        (&ignored, StatusCode::BAD_REQUEST, "AccessDeniedException"),
        (&replaced, StatusCode::BAD_REQUEST, "AccessDeniedException"),
        (
            &nested_limit,
            StatusCode::BAD_REQUEST,
            "AccessDeniedException",
        ),
    ] {
        assert_eq!(
            answer(&known, body.as_bytes()).await,
            (status, error.to_owned()),
            "{body}"
        );
    }
}
