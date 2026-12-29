// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Each row is a request measured on DynamoDB in us-east-1 on 2026-12-12,
//! sent twice with the same answer both times.

use super::*;

const VALID: &str = "AWS4-HMAC-SHA256 \
    Credential=AKIAEXTENDDBABCDEFGH/20261212/us-east-1/dynamodb/aws4_request, \
    SignedHeaders=content-type;host;x-amz-date;x-amz-target, \
    Signature=0000000000000000000000000000000000000000000000000000000000000000";

fn headers(operation: Option<&str>, authorization: Option<&str>) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if let Some(operation) = operation {
        headers.insert(
            "x-amz-target",
            format!("DynamoDB_20120810.{operation}").parse().unwrap(),
        );
    }
    if let Some(authorization) = authorization {
        headers.insert("authorization", authorization.parse().unwrap());
    }
    headers
}

/// [`answer`] with an `Authorization` header that ends in byte 0xE9, which is
/// not visible ASCII.
fn answer_with_byte_e9(operation: &str, authorization: &str, query: &str) -> Option<String> {
    let mut bytes = authorization.as_bytes().to_vec();
    bytes.push(0xE9);
    answer_with_bytes(operation, &bytes, query)
}

/// [`answer`] with an `Authorization` header of any bytes.
fn answer_with_bytes(operation: &str, authorization: &[u8], query: &str) -> Option<String> {
    let mut headers = headers(Some(operation), None);
    headers.insert(
        "authorization",
        http::HeaderValue::from_bytes(authorization).unwrap(),
    );
    match refuse_header_with_presigned_query(Some(query), &headers) {
        Ok(()) => None,
        Err(DynamoDbError::InvalidSignatureException(message)) => Some(message),
        Err(other) => panic!("unexpected refusal {other:?}"),
    }
}

/// `None` when the request goes on to authentication, or the refusal's message.
fn answer(operation: &str, authorization: Option<&str>, query: Option<&str>) -> Option<String> {
    match refuse_header_with_presigned_query(query, &headers(Some(operation), authorization)) {
        Ok(()) => None,
        Err(DynamoDbError::InvalidSignatureException(message)) => Some(message),
        Err(other) => panic!("unexpected refusal {other:?}"),
    }
}

const SIX: &str = "X-Amz-Algorithm=AWS4-HMAC-SHA256\
    &X-Amz-Credential=AKIAEXTENDDBABCDEFGH%2F20261212%2Fus-east-1%2Fdynamodb%2Faws4_request\
    &X-Amz-Date=20261212T120000Z&X-Amz-Expires=900&X-Amz-SignedHeaders=host\
    &X-Amz-Signature=0000000000000000000000000000000000000000000000000000000000000000";

#[test]
fn algorithm_parameter_beside_the_header_is_refused_without_a_message() {
    for query in [
        SIX,
        "X-Amz-Algorithm=AWS4-HMAC-SHA256",
        "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=abc",
        "X-Amz-Algorithm=foo",
        "X-Amz-Algorithm=",
        "X-Amz-Algorithm",
        "X%2DAmz%2DAlgorithm=AWS4-HMAC-SHA256",
        "X%2dAmz%2dAlgorithm=AWS4-HMAC-SHA256",
        "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Algorithm=AWS4-HMAC-SHA256",
        "foo=bar&X-Amz-Algorithm=AWS4-HMAC-SHA256",
        "X-Amz-Algorithm=AWS4%2DHMAC%2DSHA256",
        "&X-Amz-Algorithm=AWS4-HMAC-SHA256",
    ] {
        for operation in [
            "ListTables",
            "DescribeTable",
            "BatchWriteItem",
            "ListStreams",
        ] {
            assert_eq!(
                answer(operation, Some(VALID), Some(query)),
                Some(String::new()),
                "{operation} {query}"
            );
        }
    }
}

#[test]
fn other_query_strings_go_on_to_authentication() {
    for query in [
        None,
        Some(""),
        Some("X-Amz-Signature=abc"),
        Some("X-Amz-Credential=x&X-Amz-Date=y&X-Amz-Expires=900&X-Amz-SignedHeaders=host"),
        Some("x-amz-algorithm=AWS4-HMAC-SHA256"),
        Some("X-AMZ-ALGORITHM=AWS4-HMAC-SHA256"),
        Some("foo=bar"),
        Some("X-Amz-Foo=bar"),
        Some("X-Amz-Security-Token=abc"),
        Some("foo=X-Amz-Algorithm"),
        Some("X-Amz-AlgorithmX=AWS4-HMAC-SHA256"),
    ] {
        for operation in ["ListTables", "GetItem"] {
            assert_eq!(
                answer(operation, Some(VALID), query),
                None,
                "{operation} {query:?}"
            );
        }
    }
}

#[test]
fn no_authorization_header_is_left_to_authentication() {
    assert_eq!(answer("ListTables", None, Some(SIX)), None);
    assert_eq!(answer("GetItem", None, Some(SIX)), None);
}

#[test]
fn any_header_value_is_refused_on_the_other_operations() {
    for header in [
        "",
        "Basic dXNlcjpwYXNz",
        "AWS4-HMAC-SHA256 garbage",
        "AWS4-FOO Credential=AKIAEXTENDDBABCDEFGH/20261212/us-east-1/dynamodb/aws4_request, \
         SignedHeaders=host, Signature=abc",
        "AWS4-hmac-sha256 Credential=AKIAEXTENDDBABCDEFGH/20261212/us-east-1/dynamodb/aws4_request",
        "aws4 Credential=AKIAEXTENDDBABCDEFGH/20261212/us-east-1/dynamodb/aws4_request",
        VALID,
    ] {
        assert_eq!(
            answer("ListTables", Some(header), Some(SIX)),
            Some(String::new()),
            "{header}"
        );
    }
}

#[test]
fn algorithm_starting_aws4_in_another_case_is_left_to_the_parse() {
    let rest = &VALID["AWS4-HMAC-SHA256".len()..];
    for algorithm in ["aws4-hmac-sha256", "Aws4-HMAC-SHA256", "aWS4-HMAC-SHA256"] {
        let header = format!("{algorithm}{rest}");
        for operation in ["ListTables", "GetItem"] {
            assert_eq!(
                answer(operation, Some(&header), Some(SIX)),
                None,
                "{operation} {header}"
            );
            assert_eq!(
                answer_with_byte_e9(operation, &header, SIX),
                None,
                "{operation} {header} with byte 0xE9"
            );
        }
    }
}

#[test]
fn item_operations_name_both_when_the_header_names_a_recognised_key() {
    for operation in [
        "PutItem",
        "GetItem",
        "DeleteItem",
        "UpdateItem",
        "Query",
        "Scan",
        "BatchGetItem",
        "TransactGetItems",
        "TransactWriteItems",
    ] {
        assert_eq!(
            answer(operation, Some(VALID), Some(SIX)),
            Some(FOUND_BOTH.to_owned()),
            "{operation}"
        );
        assert_eq!(
            answer_with_byte_e9(operation, VALID, SIX),
            Some(FOUND_BOTH.to_owned()),
            "{operation} with byte 0xE9"
        );
        assert_eq!(
            answer_with_byte_e9(operation, VALID, "X%2DAmz%2DAlgorithm=x"),
            None,
            "{operation} with byte 0xE9 and an encoded name"
        );
        // U+00A0 before `Credential=` is not white space to the service, so
        // the part names no key and the refusal carries no message.
        let nbsp = VALID.replacen(" Credential=", " \u{a0}Credential=", 1);
        assert_eq!(
            answer_with_bytes(operation, nbsp.as_bytes(), SIX),
            Some(String::new()),
            "{operation} with U+00A0 before Credential="
        );
    }
}

#[test]
fn item_operation_message_follows_the_header_shape() {
    let cred = "Credential=AKIAEXTENDDBABCDEFGH/20261212/us-east-1/dynamodb/aws4_request";
    let rest = "SignedHeaders=host, Signature=abc";
    let found =
        |header: &str| answer("GetItem", Some(header), Some(SIX)) == Some(FOUND_BOTH.into());
    // Carry the message.
    for header in [
        format!("AWS4-HMAC-SHA256 {cred}, {rest}"),
        format!("AWS4-FOO {cred}, {rest}"),
        format!("AWS4-HMAC-SHA512 {cred}, {rest}"),
        format!("AWS4 {cred}, {rest}"),
        format!("AWS4X {cred}, {rest}"),
        format!("AWS4-hmac-sha256 {cred}, {rest}"),
        format!("AWS4-HMAC-SHA256  {cred}, {rest}"),
        format!("AWS4-HMAC-SHA256 {cred}"),
        format!("AWS4-HMAC-SHA256 {cred}, SignedHeaders=host"),
        format!("AWS4-HMAC-SHA256 Signature=abc, {cred}, SignedHeaders=host"),
        format!("AWS4-HMAC-SHA256 SignedHeaders=host, {cred}, Signature=abc"),
        format!("AWS4-HMAC-SHA256 garbage, {cred}, {rest}"),
        format!("AWS4-HMAC-SHA256 {cred},SignedHeaders=host,Signature=abc"),
        format!("AWS4-HMAC-SHA256 {cred}, {rest}, Foo=bar"),
        format!("AWS4-HMAC-SHA256 {cred}/extra, {rest}"),
        "AWS4-HMAC-SHA256 Credential=AKIAEXTENDDBABCDEFGH/, SignedHeaders=host".to_owned(),
        format!("AWS4-HMAC-SHA256 Credential=AKIAEXTENDDBABCDEFGH/20261212/us-east-1, {rest}"),
    ] {
        assert!(found(&header), "{header}");
    }
    // Refused without the message.
    for header in [
        "AWS4-HMAC-SHA256 garbage".to_owned(),
        "AWS4-HMAC-SHA256 a, b, c".to_owned(),
        "AWS4-HMAC-SHA256 a, b".to_owned(),
        "AWS4-HMAC-SHA256".to_owned(),
        "AWS4-HMAC-SHA256 Credential=x, SignedHeaders=y, Signature=z".to_owned(),
        format!("AWS4-HMAC-SHA256 Credential=x/y, {rest}"),
        format!("AWS4-HMAC-SHA256 Credential=/20261212/us-east-1/dynamodb/aws4_request, {rest}"),
        format!("AWS4-HMAC-SHA256 Credential=AKIAEXTENDDBABCDEFGH, {rest}"),
        format!("AWS4-HMAC-SHA256 Credential=, {rest}"),
        format!("AWS4-HMAC-SHA256 {rest}"),
        format!("AWS4-HMAC-SHA256 credential=AKIAEXTENDDBABCDEFGH/20261212, {rest}"),
        "AWS4-HMAC-SHA256 AKIAEXTENDDBABCDEFGH/20261212/us-east-1/dynamodb/aws4_request, host, abc"
            .to_owned(),
        format!("AWS4-HMAC-SHA256{cred}, {rest}"),
        format!("AWS4-HMAC-SHA256\t{cred}, {rest}"),
        format!("{cred}, {rest}"),
        format!("Foo {cred}, {rest}"),
        format!("AWS3-HMAC-SHA256 {cred}, {rest}"),
        format!("X {cred}, {rest}"),
        "aws4 Credential=AKIAEXTENDDBABCDEFGH/20261212".to_owned(),
        String::new(),
        "Basic dXNlcjpwYXNz".to_owned(),
    ] {
        assert_eq!(
            answer("GetItem", Some(&header), Some(SIX)),
            Some(String::new()),
            "{header}"
        );
    }
}

#[test]
fn item_operations_with_a_recognised_key_match_the_name_as_sent() {
    // GetItem and PutItem with a valid body and a recognised key: an encoded
    // name goes on to authentication; with the name as sent as well, the
    // refusal names both.
    for operation in ["GetItem", "PutItem", "Query", "Scan", "TransactGetItems"] {
        for query in [
            "X%2DAmz%2DAlgorithm=AWS4-HMAC-SHA256",
            "X%2dAmz%2dAlgorithm=AWS4-HMAC-SHA256",
            "X%2DAmz-Algorithm=AWS4-HMAC-SHA256",
            "%58-Amz-Algorithm=x",
        ] {
            assert_eq!(
                answer(operation, Some(VALID), Some(query)),
                None,
                "{operation} {query}"
            );
        }
        for query in [
            "X%2DAmz%2DAlgorithm=AWS4-HMAC-SHA256&X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&X%2DAmz%2DAlgorithm=AWS4-HMAC-SHA256",
        ] {
            assert_eq!(
                answer(operation, Some(VALID), Some(query)),
                Some(FOUND_BOTH.to_owned()),
                "{operation} {query}"
            );
        }
    }
}

#[test]
fn item_operations_without_a_recognised_key_decode_the_name() {
    // GetItem with a header that names no recognised key: the encoded name is
    // the parameter, and the refusal has no message.
    let rest = "SignedHeaders=host, Signature=abc";
    for header in [
        "AWS4-HMAC-SHA256 garbage".to_owned(),
        format!("AWS4-HMAC-SHA256 Credential=x/y, {rest}"),
        format!(
            "AWS4-HMAC-SHA256 Credential={}/20261212/us-east-1/dynamodb/aws4_request, {rest}",
            "B".repeat(20)
        ),
        "Basic dXNlcjpwYXNz".to_owned(),
    ] {
        for query in [
            "X%2DAmz%2DAlgorithm=AWS4-HMAC-SHA256",
            "X%2dAmz%2dAlgorithm=AWS4-HMAC-SHA256",
        ] {
            assert_eq!(
                answer("GetItem", Some(&header), Some(query)),
                Some(String::new()),
                "{header} {query}"
            );
        }
    }
}

#[test]
fn the_name_matcher_decodes_only_when_asked() {
    for (query, raw, decoded) in [
        ("X-Amz-Algorithm=a", true, true),
        ("X-Amz-Algorithm", true, true),
        ("foo&X-Amz-Algorithm=", true, true),
        ("X%2DAmz%2DAlgorithm=a", false, true),
        ("X%2dAmz%2dAlgorithm=a", false, true),
        ("%58%2D%41%6D%7A%2D%41%6C%67%6F%72%69%74%68%6D", false, true),
        ("X%252DAmz%252DAlgorithm=a", false, false),
        ("x-amz-algorithm=a", false, false),
        ("foo=X-Amz-Algorithm", false, false),
        ("", false, false),
    ] {
        assert_eq!(query_names_algorithm(query, false), raw, "{query} as sent");
        assert_eq!(
            query_names_algorithm(query, true),
            decoded,
            "{query} decoded"
        );
    }
}

/// Measured 2026-12-29 on GetItem, PutItem and Scan with
/// `X-Amz-Algorithm=AWS4-HMAC-SHA256`, each request twice: the refusal
/// carries the message for the key IDs the read by position takes, and has
/// no message for the others.
#[test]
fn item_operations_name_both_for_a_key_id_for_the_read_by_position() {
    let query = Some("X-Amz-Algorithm=AWS4-HMAC-SHA256");
    let header = |key: &str| {
        format!(
            "AWS4-HMAC-SHA256 Credential={key}/20261229/us-east-1/dynamodb/aws4_request, \
             SignedHeaders=host;x-amz-target, Signature={}",
            "0".repeat(64)
        )
    };
    let lead = "AWS4-HMAC-SHA256 garbage, \
        Credential=AKIAIOSFODNN7EXAMPLE/20261229/us-east-1/dynamodb/aws4_request, \
        SignedHeaders=host;x-amz-target";
    let second = "AWS4-HMAC-SHA256 k=v, \
        Credential=AKIAIOSFODNN7EXAMPLE/20261229/us-east-1/dynamodb/aws4_request";
    let tab = "AWS4-HMAC-SHA256\t\
        Credential=AKIAIOSFODNN7EXAMPLE/20261229/us-east-1/dynamodb/aws4_request, \
        SignedHeaders=host;x-amz-target, Signature=0";
    for operation in ["GetItem", "PutItem", "Scan"] {
        for key in [
            "AKIAIOSFODNN7EXAMPLE",
            "ASIAIOSFODNN7EXAMPLE",
            "AKIA2OSFODNN7EXAMPLE",
            "AKIAEXTENDDBABCD1234",
        ] {
            assert_eq!(
                answer(operation, Some(&header(key)), query),
                Some(FOUND_BOTH.to_owned()),
                "{operation} {key}"
            );
        }
        for header in [lead, second] {
            assert_eq!(
                answer(operation, Some(header), query),
                Some(FOUND_BOTH.to_owned()),
                "{operation} {header}"
            );
        }
        for key in [
            "AIDAIOSFODNN7EXAMPLE",
            "AROAIOSFODNN7EXAMPLE",
            "ACCAIOSFODNN7EXAMPLE",
            "AKIA1OSFODNN7EXAMPLE",
            "AKIA8OSFODNN7EXAMPLE",
            "AKIAIOSFODNN7EXAMPLEX",
            "AKIAIOSFODNN7EXAMPL",
            "akiaiosfodnn7example",
        ] {
            assert_eq!(
                answer(operation, Some(&header(key)), query),
                Some(String::new()),
                "{operation} {key}"
            );
        }
        let euro = header("AKIAIOSFODNN7EXAMPL\u{20ac}");
        assert_eq!(
            answer_with_bytes(
                operation,
                euro.as_bytes(),
                "X-Amz-Algorithm=AWS4-HMAC-SHA256"
            ),
            Some(String::new()),
            "{operation} euro"
        );
        assert_eq!(
            answer(operation, Some(tab), query),
            Some(String::new()),
            "{operation} tab"
        );
    }
}

#[test]
fn percent_decoding_keeps_a_stray_percent() {
    assert_eq!(percent_decoded(b"X%2DAmz"), b"X-Amz");
    assert_eq!(percent_decoded(b"a%2"), b"a%2");
    assert_eq!(percent_decoded(b"a%G1"), b"a%G1");
    assert_eq!(percent_decoded(b"%"), b"%");
}

/// The error name, or `None` when the request goes on to authentication.
fn refusal(operation: &str, authorization: &str, query: &str) -> Option<(&'static str, String)> {
    match refuse_header_with_presigned_query(
        Some(query),
        &headers(Some(operation), Some(authorization)),
    ) {
        Ok(()) => None,
        Err(DynamoDbError::InvalidSignatureException(m)) => Some(("InvalidSignatureException", m)),
        Err(DynamoDbError::InvalidQueryStringException(m)) => {
            Some(("InvalidQueryStringException", m))
        }
        Err(other) => panic!("unexpected refusal {other:?}"),
    }
}

// Measured 2026-12-14, each request twice.
#[test]
fn malformed_escape_beside_the_parameter_is_an_invalid_query_string() {
    let unrecognised = "AWS4-HMAC-SHA256 Credential=x/y, SignedHeaders=host, Signature=abc";
    let cases = [
        ("ListTables", VALID),
        ("DescribeTable", VALID),
        ("GetItem", "AWS4-HMAC-SHA256 garbage"),
        ("GetItem", ""),
        ("GetItem", unrecognised),
        ("ListTables", "AWS4-HMAC-SHA256 garbage"),
    ];
    for (operation, header) in cases {
        for query in [
            "X-Amz-Algorithm=x%",
            "X-Amz-Algorithm=x%4",
            "X-Amz-Algorithm=x%zz",
            "X-Amz-Algorithm=AWS4%2DHMAC-SHA256%",
            "foo=%&X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "foo=%zz&X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&foo=%",
        ] {
            assert_eq!(
                refusal(operation, header, query),
                Some(("InvalidQueryStringException", String::new())),
                "{operation} {header:?} {query}"
            );
        }
        // A well-formed escape keeps the refusal of the conflict.
        assert_eq!(
            refusal(operation, header, "X-Amz-Algorithm=%41"),
            Some(("InvalidSignatureException", String::new())),
            "{operation} {header:?}"
        );
    }
}

#[test]
fn malformed_escape_on_an_item_operation_with_a_recognised_key_names_both() {
    for operation in ["GetItem", "PutItem"] {
        for query in [
            "X-Amz-Algorithm=x%",
            "X-Amz-Algorithm=x%4",
            "X-Amz-Algorithm=x%zz",
            "X-Amz-Algorithm=%41",
            "foo=%&X-Amz-Algorithm=AWS4-HMAC-SHA256",
            "X-Amz-Algorithm=AWS4-HMAC-SHA256&foo=%",
        ] {
            assert_eq!(
                refusal(operation, VALID, query),
                Some(("InvalidSignatureException", FOUND_BOTH.to_owned())),
                "{operation} {query}"
            );
        }
    }
}

#[test]
fn malformed_escape_detection() {
    for (bytes, malformed) in [
        (&b"%"[..], true),
        (b"%4", true),
        (b"%zz", true),
        (b"%4g", true),
        (b"a%", true),
        (b"%%41", true),
        (b"%41", false),
        (b"%2d%2D", false),
        (b"%25", false),
        (b"abc", false),
        (b"", false),
    ] {
        assert_eq!(has_malformed_escape(bytes), malformed, "{bytes:?}");
    }
}
