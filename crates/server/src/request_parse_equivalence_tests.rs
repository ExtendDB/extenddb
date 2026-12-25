// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The check a request body gets before authentication refuses what the parse
//! after authentication refuses (#1416), except the two raw value texts that
//! `serde_json` refuses from 1.0.157. The check accepts those, so the caller's
//! authentication answers first.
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
    UNAUTHENTICATED_PARSE_DEPTH, check_before_authentication, check_request_value, nesting_depth,
    parse_request_value,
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
    // and with a second member. Seeds with a raw value inside a raw value, or
    // with a text that one byte turns into a text with whitespace at an end,
    // are left out: the parse refuses such a body and the check accepts it.
    // The next test pins them.
    let raw_seeds: Vec<Vec<u8>> = [
        format!(r#"{{{RAW}:"x"}}"#),
        format!(r#"{{{RAW}:"[1,2]"}}"#),
        format!(r#"{{{RAW}:"{{\"a\":01}}"}}"#),
        format!(r"{{{RAW}:1}}"),
        format!(r#"{{{RAW}:"1","y":2}}"#),
        format!(r#"{{"a":{{{RAW}:"[1]"}}}}"#),
        format!(r#"{{"y":1,{RAW}:"[1]"}}"#),
        format!(r#"{{{RAW}:"\ud800"}}"#),
        format!(r#"[{{{RAW}:"[1]"}},{{{RAW}:"x"}},{{{RAW}:"{{}}"}}]"#),
        format!(r#"[{{{RAW}:"[1]"}},{{"a":{{{RAW}:"{{}}"}}}}]"#),
    ]
    .into_iter()
    .map(String::into_bytes)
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
fn the_raw_value_key_is_read_by_the_check_as_by_the_parse() {
    // Rows: a body, and whether the parse accepts it. The check gives the
    // same answer for each.
    let rows: Vec<(String, bool)> = vec![
        (format!(r#"{{{RAW}:"x"}}"#), false),
        (format!(r#"{{{RAW}:"[1,2]"}}"#), true),
        (format!(r"{{{RAW}:1}}"), false),
        (format!(r#"{{{RAW}:"1","y":2}}"#), false),
        (format!(r#"{{"y":1,{RAW}:"[1]"}}"#), true),
        (format!(r#"{{{RAW}:"{{{RAW_IN_STRING}:\"x\"}}"}}"#), false),
        (format!(r#"{{{RAW}:"[1] x"}}"#), false),
    ];
    let mut rows = rows;
    rows.extend([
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
    // `serde_json` refuses these from 1.0.157 and the check accepts them: a
    // raw value inside a raw value, at any depth of its text, and a text with
    // whitespace at either end.
    for body in [
        format!(r#"{{{RAW}:"{{{RAW_IN_STRING}:\"[1]\"}}"}}"#),
        format!(r#"{{{RAW}:"[1,{{{RAW_IN_STRING}:\"2\"}}]"}}"#),
        String::from_utf8(raw_wrapped(5, b"[1,\"a\\n\"]")).unwrap(),
        format!(r#"{{{RAW}:" [1]"}}"#),
        format!(r#"{{{RAW}:"\t[1]"}}"#),
        format!(r#"{{{RAW}:"[1]\n"}}"#),
        format!(r#"{{{RAW}:"[1]\r"}}"#),
    ] {
        let body = body.as_bytes();
        let depth = nesting_depth(body);
        let shown = String::from_utf8_lossy(body);
        assert!(
            parse_request_value(body, depth).is_err(),
            "parse of {shown}"
        );
        assert!(check_request_value(body, depth).is_ok(), "check of {shown}");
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

/// `operation` with `body` on `state`: the status and the error type.
async fn answer(state: &Arc<AppState>, operation: &str, body: &[u8]) -> (StatusCode, String) {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-target",
        HeaderValue::from_str(&format!("DynamoDB_20120810.{operation}")).unwrap(),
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
    // the answer of the caller's authentication, and so does a body the parse
    // refuses only from `serde_json` 1.0.157, as DynamoDB answers. A known
    // caller gets the parse's refusal of such a body, where DynamoDB reads the
    // key as an ordinary member (#2076). The PutItem rows hold the raw values
    // in an item attribute. The last one nests 100 of them, each text 60
    // `{"L":[` wrappers around the next: `serde_json` 1.0.150 overflows the
    // stack on it, and so does any reader that reads each raw value text with
    // a new deserializer from inside the read of the text that holds it.
    let refused = format!(r#"{{{RAW}:"x"}}"#);
    let accepted = format!(r#"{{{RAW}:"[1]"}}"#);
    let whitespace = format!(r#"{{{RAW}:" [1]"}}"#);
    let nested = format!(r#"{{{RAW}:"{{{RAW_IN_STRING}:\"[1]\"}}"}}"#);
    let put_whitespace =
        format!(r#"{{"TableName":"t","Item":{{"pk":{{{RAW}:" {{\"S\":\"k\"}}"}}}}}}"#);
    let put_nested = put_item_of_raw_values(2);
    let put_deep = put_item_of_raw_values(100);
    let unknown = server_with(Arc::new(NoCaller)).await;
    let known = server_with(Arc::new(AnyCaller)).await;
    let (no_token, serialization) = (
        "MissingAuthenticationTokenException",
        "SerializationException",
    );
    for (state, operation, body, expected) in [
        (&unknown, "ListTables", &refused, serialization),
        (&known, "ListTables", &refused, serialization),
        (&unknown, "ListTables", &accepted, no_token),
        (&unknown, "ListTables", &whitespace, no_token),
        (&known, "ListTables", &whitespace, serialization),
        (&unknown, "ListTables", &nested, no_token),
        (&known, "ListTables", &nested, serialization),
        (&unknown, "PutItem", &put_whitespace, no_token),
        (&known, "PutItem", &put_whitespace, serialization),
        (&unknown, "PutItem", &put_nested, no_token),
        (&known, "PutItem", &put_nested, serialization),
        (&known, "PutItem", &put_deep, serialization),
    ] {
        let (status, error) = answer(state, operation, body.as_bytes()).await;
        let shown = &body[..body.len().min(200)];
        assert_eq!(status, StatusCode::BAD_REQUEST, "{operation} {shown}");
        assert_eq!(error, expected, "{operation} {shown}");
    }
}

/// A PutItem whose attribute `pk` is `levels` raw values, each text 60
/// `{"L":[` wrappers around the next. Quotes and backslashes are written as
/// `\u0022` and `\u005c`, so the body grows with the square of `levels`
/// (`raw_wrapped` doubles it at each level).
fn put_item_of_raw_values(levels: usize) -> String {
    let mut value = String::from(r#"{"S":"x"}"#);
    for _ in 0..levels {
        let text = format!("{}{value}{}", r#"{"L":["#.repeat(60), "]}".repeat(60));
        let text = text.replace('\\', r"\u005c").replace('"', r"\u0022");
        value = format!(r#"{{{RAW}:"{text}"}}"#);
    }
    format!(r#"{{"TableName":"t","Item":{{"pk":{value}}}}}"#)
}
