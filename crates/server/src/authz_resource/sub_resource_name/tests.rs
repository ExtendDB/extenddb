// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use serde_json::{Value, json};

use super::{deny, is_denied_name, is_sub_resource_name};

const P: &str = "arn:aws:iam::123456789012:user/u";
const R: &str = "us-east-1";
const A: &str = "123456789012";

fn import(name: &str) -> Value {
    json!({ "TableCreationParameters": { "TableName": name } })
}

fn restore(name: &str) -> Value {
    json!({ "TargetTableName": name })
}

/// Names the service denied to an admin and to a caller with no policy,
/// without a reason clause, in the order of the measurements (2026-12-18).
#[test]
fn the_denied_names_are_the_two_and_four_or_more_piece_names() {
    let denied = [
        "a/b",
        "ab/c",
        "a/ ",
        "a/\u{0}",
        "a\u{0}/b",
        "x/\u{1F600}",
        "\u{e9}/b",
        "*/x",
        "/bcd",
        "oracle 797/x",
        "oracle-797:x/y",
        "table/oracle-797-x",
        "abc/d/",
        "abc/d//",
        "abc///d",
        "abc//d/e",
        "abc/d//f",
        "abc/d/e/f",
        "abc/d/e/f/",
        "abc/d/e/f/g",
        "abc/d/e/f/g/h/i",
        "///",
        "////",
        "//////////",
        "arn:aws:dynamodb:us-east-1:111122223333:table/t",
        "arn:aws:dynamodb:eu-west-1:111122223333:table/t",
        "arn:aws:dynamodb:us-east-1:123456789012:table/t",
        "arn:aws-cn:dynamodb:us-east-1:111122223333:table/t",
        "ARN:aws:dynamodb:us-east-1:111122223333:table/t",
        "arn:aws:dynamodb:us-east-1:123456789012:table/t/index/i",
        "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-01-01T00:00:00.000",
        "arn:aws:dynamodb:us-east-1:111122223333:table/a/table/b",
    ];
    for name in denied {
        assert!(is_sub_resource_name(name), "{name:?}");
    }
}

/// Names the service gave the ordinary answers: the pattern error to an admin.
#[test]
fn the_other_names_are_left_to_the_ordinary_checks() {
    let left = [
        "oracle-797-plain",
        "a//",
        "a//b",
        "a/b/c",
        "abc/d/e/",
        "abc//",
        "abc///",
        "abc////",
        "abc/",
        "oracle-797-x/",
        "//bc",
        "/b/c",
        "table/",
        "arn:",
        "arn:oracle-797-x",
        "arn:aws:s3:::oracle-797-bkt",
        "oracle-797:x",
    ];
    for name in left {
        assert!(!is_sub_resource_name(name), "{name:?}");
    }
}

/// The length check answers first: a name of 0 to 2 or of 256 and more UTF-16
/// units keeps the length sentence. 128 U+1F600 are 256 units.
#[test]
fn a_name_outside_the_length_bounds_is_left_to_the_length_check() {
    let slashes_ok = "/".repeat(255);
    let slashes_long = "/".repeat(256);
    let long_ok = format!("{}/b", "a".repeat(253));
    let long = format!("{}/b", "a".repeat(254));
    let wide = format!("{}/b", "\u{1F600}".repeat(127));
    let wide_ok = format!("{}/b", "\u{1F600}".repeat(126));
    for name in ["", "/", "//", "a/", "/b", &long, &wide, &slashes_long] {
        assert!(
            !is_sub_resource_name(name),
            "{} units",
            name.encode_utf16().count()
        );
    }
    for name in [long_ok.as_str(), wide_ok.as_str(), slashes_ok.as_str()] {
        assert!(
            is_sub_resource_name(name),
            "{} units",
            name.encode_utf16().count()
        );
    }
}

#[test]
fn import_denies_without_a_reason_clause_and_names_the_name_as_written() {
    let name = "arn:aws:dynamodb:us-east-1:111122223333:table/oracle-797-t";
    let err = deny("ImportTable", &import(name), P, R, A).unwrap_err();
    assert_eq!(
        err.to_string(),
        format!(
            "User: {P} is not authorized to perform: dynamodb:ImportTable on resource: \
             arn:aws:dynamodb:us-east-1:123456789012:table/{name}"
        )
    );
}

#[test]
fn restore_denies_on_scan_of_the_target_as_written() {
    let err = deny("RestoreTableFromBackup", &restore("a/b"), P, R, A).unwrap_err();
    assert_eq!(
        err.to_string(),
        format!(
            "User: {P} is not authorized to perform: dynamodb:Scan on resource: \
             arn:aws:dynamodb:us-east-1:123456789012:table/a/b"
        )
    );
}

#[test]
fn other_requests_pass() {
    assert!(deny("ImportTable", &import("a/b/c"), P, R, A).is_ok());
    assert!(deny("ImportTable", &json!({}), P, R, A).is_ok());
    assert!(
        deny(
            "ImportTable",
            &json!({ "TableCreationParameters": { "TableName": 7 } }),
            P,
            R,
            A
        )
        .is_ok()
    );
    assert!(deny("RestoreTableFromBackup", &restore("good-name"), P, R, A).is_ok());
    // CreateTable answers the pattern error for every slash name.
    assert!(deny("CreateTable", &json!({ "TableName": "a/b" }), P, R, A).is_ok());
    assert!(!is_denied_name(
        "CreateTable",
        &json!({ "TableName": "a/b" })
    ));
    assert!(is_denied_name("ImportTable", &import("a/b")));
    assert!(is_denied_name("RestoreTableFromBackup", &restore("a/b")));
}
