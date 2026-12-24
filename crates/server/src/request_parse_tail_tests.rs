// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The bytes after the first value of a request body (#1008).
//!
//! Each row was sent twice to the service in us-east-1 on 2026-12-23 and
//! 2026-12-24, as GetItem, signed and unsigned.

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;

use crate::request_parse::{
    check_before_authentication, check_request_syntax, check_request_value, nesting_depth,
    parse_request_value,
};

fn parse(body: &[u8]) -> Result<Value, DynamoDbError> {
    parse_request_value(body, nesting_depth(body))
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
        assert_eq!(nesting_depth(&body), nesting_depth(first), "tail {tail:?}");
        check_request_value(&body, nesting_depth(&body)).unwrap();
        check_request_syntax(&body).unwrap();
    }
}

#[test]
fn bytes_after_an_array_are_ignored_before_authentication_only() {
    // Unsigned, each body is a MissingAuthenticationTokenException. Signed,
    // each is a message-less SerializationException.
    let deep_tail = [b"[]".as_slice(), &b"{".repeat(6000)].concat();
    assert_eq!(nesting_depth(&deep_tail), 1);
    for body in [
        b"[] x".as_slice(),
        b"[]{}",
        b"[]\x01",
        b"[]\0",
        b"[1] x",
        &deep_tail,
    ] {
        check(body).unwrap();
        check_request_value(body, nesting_depth(body)).unwrap();
        check_request_syntax(body).unwrap();
        refused(parse(body), body);
    }
}

#[test]
fn one_byte_after_a_scalar_is_ignored() {
    // Unsigned, each body is a MissingAuthenticationTokenException. Signed,
    // each gets the answer of the scalar alone.
    for (body, want) in [
        (b"1x".as_slice(), json!(1)),
        (b"null}", json!(null)),
        (b"null\0", json!(null)),
        (b"null\x0b", json!(null)),
        (b"null ", json!(null)),
        (b"1\xff", json!(1)),
        (b"\"s\"[", json!("s")),
        (b"falsex", json!(false)),
        (b"-1x", json!(-1)),
        (b"01x", json!(1)),
    ] {
        check(body).unwrap();
        check_request_syntax(body).unwrap();
        assert_eq!(parse(body).unwrap(), want, "{body:?}");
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
        refused(parse(body), body);
    }
}
