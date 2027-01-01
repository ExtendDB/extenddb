// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The bytes after the first value of a request body (#1008).
//!
//! Each row was sent twice to the service in us-east-1 on 2026-12-23,
//! 2026-12-24 and 2026-12-30, as GetItem, signed and unsigned.

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;

use crate::request_parse::{
    check_before_authentication, check_request_syntax, check_request_value, first_value_depth,
    nesting_depth, nesting_depths, parse_request_value, parse_request_value_for_operation,
};

fn parse(body: &[u8]) -> Result<Value, DynamoDbError> {
    parse_request_value(body, first_value_depth(body))
}

fn check(body: &[u8]) -> Result<(), DynamoDbError> {
    check_before_authentication(body, nesting_depth(body))
}

/// The message-less refusal the service sends for each refused row.
fn refused(answer: Result<impl std::fmt::Debug, DynamoDbError>, body: &[u8]) {
    let error = answer.expect_err(&format!("{:?}", String::from_utf8_lossy(body)));
    assert!(
        matches!(&error, DynamoDbError::SerializationException(m) if m.is_empty()),
        "{body:?}: {error:?}"
    );
}

#[test]
fn bytes_after_an_object_are_ignored() {
    // A GetItem body followed by each tail gets the answer of the body alone,
    // signed and unsigned.
    let first = br#"{"TableName":"t","Key":{"pk":{"S":"a"}}}"#;
    let want = parse(first).unwrap();
    let deep_tail = "[".repeat(5000);
    for tail in [
        " tail",
        "{}",
        "x",
        "}",
        "]",
        ",",
        "\0",
        "1",
        "{",
        "\"",
        deep_tail.as_str(),
    ] {
        let body = [first.as_slice(), tail.as_bytes()].concat();
        assert_eq!(parse(&body).unwrap(), want, "tail {tail:?}");
        assert_eq!(
            first_value_depth(&body),
            nesting_depth(first),
            "tail {tail:?}"
        );
        check(&body).unwrap();
        check_request_value(&body, first_value_depth(&body)).unwrap();
        check_request_syntax(&body).unwrap();
    }
}

#[test]
fn bytes_after_an_array_are_ignored_before_authentication_only() {
    // Unsigned, each body is a MissingAuthenticationTokenException. Signed,
    // each is a message-less SerializationException.
    let deep_tail = [b"[]".as_slice(), &b"{".repeat(6000)].concat();
    assert_eq!(first_value_depth(&deep_tail), 1);
    for body in [
        b"[] x".as_slice(),
        b"[]{}",
        b"[]\x01",
        b"[]\0",
        b"[1] x",
        &deep_tail,
    ] {
        check(body).unwrap();
        check_request_value(body, first_value_depth(body)).unwrap();
        check_request_syntax(body).unwrap();
        refused(parse(body), body);
    }
}

#[test]
fn one_byte_after_a_scalar_is_ignored_before_authentication_only() {
    // Unsigned, each body is a MissingAuthenticationTokenException. Signed,
    // each is a SerializationException, as the scalar alone is (#2078).
    for body in [
        b"1x".as_slice(),
        b"null}",
        b"null\0",
        b"null\x0b",
        b"1\xff",
        b"\"s\"x",
        b"\"s\"[",
        b"truex",
        b"falsex",
        b"-1x",
        b"01x",
    ] {
        check(body).unwrap();
        check_request_syntax(body).unwrap();
        refused(parse(body), body);
    }
    // White space is no tail.
    assert_eq!(parse(b"null ").unwrap(), json!(null));
}

#[test]
fn a_deep_tail_still_chooses_the_syntax_walk() {
    // The check before authentication goes by the depth of the whole body, so
    // a fault the syntax walk passes stays unrefused when the tail is deep.
    // Unsigned, each body is a MissingAuthenticationTokenException on the
    // service (measured 2026-12-30, us-east-1, each body twice).
    let tail = b"[".repeat(200);
    let faults: [&[u8]; 5] = [b"1e", b"\"\xff\"", br#""\ud800""#, b"1\x0b", br#""\u12G4""#];
    for fault in faults {
        let body = [
            br#"{"TableName": "t", "Limit": "#.as_slice(),
            fault,
            b"}",
            &tail,
        ]
        .concat();
        let body = body.as_slice();
        assert!(nesting_depth(body) > crate::request_parse::UNAUTHENTICATED_PARSE_DEPTH);
        check(body).unwrap_or_else(|e| panic!("{fault:?}: {e:?}"));
    }
}

#[test]
fn two_bytes_after_a_scalar_are_refused() {
    // Signed or unsigned, each body is a message-less SerializationException.
    let deep_tail = [b"1".as_slice(), &b"[".repeat(200)].concat();
    let deeper_tail = [b"\"s\"".as_slice(), &b"[".repeat(6000)].concat();
    for body in [
        b"1  ".as_slice(),
        b"null\0\0",
        b"1xyz",
        b"null x",
        b"true x",
        b"1{}",
        b"\"s\"{}",
        b"1 }",
        "1\u{e9}".as_bytes(),
        &deep_tail,
        &deeper_tail,
    ] {
        refused(check(body), body);
        refused(check_request_syntax(body), body);
        // White space after a value is JSON; the check above refuses it first.
        if body != b"1  " {
            refused(parse(body), body);
        }
    }
}

#[test]
fn the_first_value_depth_counts_past_an_inner_container() {
    // The parse reads the whole first object, so the scan must not stop where
    // an inner container closes.
    let body = [
        br#"{"a":{},"b":"#.as_slice(),
        &b"[".repeat(300),
        &b"]".repeat(300),
        b"}",
    ]
    .concat();
    assert_eq!(first_value_depth(&body), nesting_depth(&body));
    assert_eq!(first_value_depth(&body), 301);
}

#[test]
fn one_pass_gives_the_depth_of_the_body_and_of_its_first_value() {
    // Signed, a GetItem whose object is followed by 6000 `[` is a
    // ResourceNotFoundException (measured 2026-12-31, us-east-1, each body
    // twice), so the parse is bounded by the first value's depth only.
    let body = [
        br#"{"Key":{"pk":{"S":"a"}}}"#.as_slice(),
        &b"[".repeat(6000),
    ]
    .concat();
    let (whole, first) = nesting_depths(&body);
    assert_eq!((whole, first), (nesting_depth(&body), 3));
    assert!(whole > 5200, "{whole}");
    assert_eq!(parse(&body).unwrap(), json!({"Key": {"pk": {"S": "a"}}}));
    let open = b"[".repeat(6000);
    assert_eq!(nesting_depths(&open), (whole, whole));
}

#[test]
fn search_vectors_refuses_bytes_after_its_object() {
    let body = br#"{"TableName":"t","IndexName":"i","SearchVector":[{"N":"1"}],"TopK":1}"#;
    let with_tail = [body.as_slice(), b" x"].concat();
    let parse = |body: &[u8]| {
        parse_request_value_for_operation(body, first_value_depth(body), "SearchVectors")
    };
    parse(body).unwrap();
    assert!(matches!(
        parse(&with_tail),
        Err(DynamoDbError::SerializationException(m)) if m.is_empty()
    ));
}
