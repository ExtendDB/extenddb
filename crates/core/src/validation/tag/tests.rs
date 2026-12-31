// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::{
    validate_folded_tag_prefix, validate_stream_tags_member, validate_tag_key, validate_tag_keys,
    validate_tag_keys_member, validate_tag_value, validate_tags, validate_tags_member,
};
use crate::error::DynamoDbError;
use crate::types::Tag;

fn message(err: DynamoDbError) -> String {
    match err {
        DynamoDbError::ValidationException(m) => m,
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

fn tag(key: &str, value: &str) -> Tag {
    Tag {
        key: key.to_owned(),
        value: value.to_owned(),
    }
}

#[test]
fn accepts_the_characters_the_service_accepts() {
    for key in [
        "env",
        "Abc123 _.:/=+-@",
        "k\u{e9}y",
        "k\u{df}y",
        "k\u{4e2d}y",
        "k\u{434}y",
        "k\u{1c5}y",
        "k\u{2b0}y",
        "k\u{a0}y",
        "k\u{2028}y",
        "k\u{2029}y",
        "k\u{663}y",
        "k\u{2167}y",
        "k\u{b2}y",
        " lead",
        "trail ",
        " ",
        "aws",
        "xaws:foo",
        "k\u{8be}y",
        "k\u{10e80}y",
        "k\u{30000}y",
        &"k".repeat(128),
        &"\u{e9}".repeat(128),
        &"\u{20000}".repeat(64),
        &format!("{}\u{20000}", "a".repeat(126)),
    ] {
        assert!(validate_tag_key(key).is_ok(), "key {key:?}");
    }
    for value in [
        "",
        "Abc123 _.:/=+-@",
        "v\u{e9}x",
        "v\u{1c5}x",
        "v\u{2b0}x",
        "v\u{b2}x",
        "v\u{2029}x",
        "aws:foo",
        &"v".repeat(256),
        &"\u{e9}".repeat(256),
        &"\u{20000}".repeat(128),
    ] {
        assert!(validate_tag_value(value).is_ok(), "value {value:?}");
    }
}

#[test]
fn rejects_the_characters_the_service_rejects() {
    for bad in [
        '!',
        '#',
        '$',
        '%',
        '&',
        '*',
        '(',
        ',',
        ';',
        '<',
        '\'',
        '"',
        '\\',
        '`',
        '~',
        '^',
        '|',
        '{',
        '[',
        '?',
        '\t',
        '\n',
        '\u{1f600}',
        '\u{301}',
        '\u{93e}',
        '\u{200b}',
        // Letters and digits assigned after Unicode 13.0.
        '\u{870}',
        '\u{16ac0}',
        '\u{1e290}',
        '\u{31350}',
        '\u{2ebf0}',
        '\u{1c89}',
        '\u{323b0}',
    ] {
        let key = format!("k{bad}y");
        assert_eq!(
            message(validate_tag_key(&key).unwrap_err()),
            format!("The Tag Key provided is invalid, Key: {key}"),
            "key {key:?}"
        );
        let value = format!("v{bad}x");
        assert_eq!(
            message(validate_tag_value(&value).unwrap_err()),
            format!("The Tag Value provided is invalid, Value: {value}"),
            "value {value:?}"
        );
    }
}

#[test]
fn rejects_an_empty_key_and_an_over_length_key_or_value() {
    assert_eq!(
        message(validate_tag_key("").unwrap_err()),
        "The Tag Key provided is invalid, Key: "
    );
    // The limits count UTF-16 code units: U+20000 is two of them, `é` one.
    for long_key in [
        "k".repeat(129),
        "\u{e9}".repeat(129),
        "\u{20000}".repeat(65),
        format!("{}\u{20000}", "a".repeat(127)),
    ] {
        assert_eq!(
            message(validate_tag_key(&long_key).unwrap_err()),
            format!("The Tag Key provided is invalid, Key: {long_key}")
        );
    }
    for long_value in [
        "v".repeat(257),
        "\u{e9}".repeat(257),
        "\u{20000}".repeat(129),
    ] {
        assert_eq!(
            message(validate_tag_value(&long_value).unwrap_err()),
            format!("The Tag Value provided is invalid, Value: {long_value}")
        );
    }
}

#[test]
fn rejects_the_reserved_prefix_in_any_case() {
    for key in ["aws:foo", "AWS:foo", "Aws:foo", "aws:"] {
        assert_eq!(
            message(validate_tag_key(key).unwrap_err()),
            format!("Tag Key cannot be prefixed with aws:, Key: {key}"),
            "key {key:?}"
        );
    }
}

#[test]
fn checks_characters_before_the_reserved_prefix() {
    assert_eq!(
        message(validate_tag_key("aws:k!").unwrap_err()),
        "The Tag Key provided is invalid, Key: aws:k!"
    );
    let long = format!("aws:{}", "k".repeat(130));
    assert_eq!(
        message(validate_tag_key(&long).unwrap_err()),
        format!("The Tag Key provided is invalid, Key: {long}")
    );
}

#[test]
fn a_character_that_spans_byte_4_does_not_split_the_prefix_check() {
    // In the last three keys byte 4 falls inside a character, so slicing
    // the key at byte 4 would panic.
    for key in [
        "\u{4e2d}aws:",
        "\u{e9}aw",
        "ab\u{4e2d}",
        "\u{e9}\u{4e2d}",
        "abc\u{e9}",
    ] {
        assert!(validate_tag_key(key).is_ok(), "key {key:?}");
    }
}

#[test]
fn a_long_s_in_the_reserved_prefix_is_refused_by_the_later_check() {
    for key in ["aw\u{17f}:foo", "AW\u{17f}:foo", "Aw\u{17f}:"] {
        assert!(validate_tag_key(key).is_ok(), "key {key:?}");
        assert_eq!(
            message(validate_folded_tag_prefix(&[tag("ok", "v"), tag(key, "v")]).unwrap_err()),
            "One or more parameter values were invalid",
            "key {key:?}"
        );
    }
    for key in [
        "aw\u{17f}",
        "aw\u{17f}x:",
        "xaw\u{17f}:",
        "a\u{17f}w:",
        "ok",
    ] {
        assert!(
            validate_folded_tag_prefix(&[tag(key, "aw\u{17f}:foo")]).is_ok(),
            "key {key:?}"
        );
    }
}

#[test]
fn checks_the_key_before_the_value_and_tags_in_order() {
    assert_eq!(
        message(validate_tags(&[tag("k!", "v!")]).unwrap_err()),
        "The Tag Key provided is invalid, Key: k!"
    );
    assert_eq!(
        message(validate_tags(&[tag("ok1", "v!"), tag("k!", "ok2")]).unwrap_err()),
        "The Tag Value provided is invalid, Value: v!"
    );
    assert_eq!(
        message(validate_tags(&[tag("zk!", "v"), tag("ak#", "v")]).unwrap_err()),
        "The Tag Key provided is invalid, Key: zk!"
    );
}

#[test]
fn untag_keys_follow_the_same_key_rules() {
    assert!(validate_tag_keys(&["env".to_owned(), "team".to_owned()]).is_ok());
    assert_eq!(
        message(validate_tag_keys(&["ok".to_owned(), "k!".to_owned()]).unwrap_err()),
        "The Tag Key provided is invalid, Key: k!"
    );
    assert_eq!(
        message(validate_tag_keys(&["aws:foo".to_owned()]).unwrap_err()),
        "Tag Key cannot be prefixed with aws:, Key: aws:foo"
    );
}

#[test]
fn an_empty_tag_list_passes() {
    // The service refuses an empty Tags list with its own message; that
    // check is not part of this validator.
    assert!(validate_tags(&[]).is_ok());
    assert!(validate_tag_keys(&[]).is_ok());
}

#[test]
fn the_tags_member_is_checked_only_when_it_parses_as_a_tag_list() {
    let bad = serde_json::json!({"Tags": [{"Key": "k!", "Value": "v"}]});
    assert_eq!(
        message(validate_tags_member(&bad).expect_err("k!")),
        "The Tag Key provided is invalid, Key: k!"
    );
    let good = serde_json::json!({"Tags": [{"Key": "k", "Value": "v"}]});
    assert!(validate_tags_member(&good).is_ok());
    // A member that is not a tag list is left to the request's deserialization.
    assert!(validate_tags_member(&serde_json::json!({"Tags": "x"})).is_ok());
    assert!(validate_tags_member(&serde_json::json!({})).is_ok());
}

/// An absent or null `Key` or `Value` is an invalid one named `null`, in
/// its place in the request order (measured 2026-12-24).
#[test]
fn an_absent_or_null_tag_member_is_refused_in_its_place() {
    use serde_json::json;
    let key_null = "The Tag Key provided is invalid, Key: null";
    let value_null = "The Tag Value provided is invalid, Value: null";
    for (tags, expected) in [
        (json!([{"Value": "v"}]), key_null),
        (json!([{"Key": null, "Value": "v"}]), key_null),
        (json!([{}]), key_null),
        (json!([{"Key": "k"}]), value_null),
        (json!([{"Key": "k", "Value": null}]), value_null),
        (json!([{"Value": "v!"}]), key_null),
        (
            json!([{"Key": "k!", "Value": null}]),
            "The Tag Key provided is invalid, Key: k!",
        ),
        (
            json!([{"Key": "aws:x"}]),
            "Tag Key cannot be prefixed with aws:, Key: aws:x",
        ),
        (
            json!([{"Key": "ok", "Value": "v!"}, {"Value": "v"}]),
            "The Tag Value provided is invalid, Value: v!",
        ),
        (
            json!([{"Value": "v"}, {"Key": "k!", "Value": "v"}]),
            key_null,
        ),
        (
            json!([{"Key": "a"}, {"Key": "k!", "Value": "v"}]),
            value_null,
        ),
        (
            json!([{"Key": "a", "Value": "v"}, {"Key": "a"}]),
            value_null,
        ),
        (json!([{"Key": "aw\u{17f}:x"}]), value_null),
        (json!([{"Key": "k"}, null]), value_null),
        (
            json!([{"Key": "ok", "Value": "v"}, {"Value": "v"}, null]),
            key_null,
        ),
    ] {
        assert_eq!(
            message(validate_tags_member(&json!({"Tags": tags})).expect_err("refused")),
            expected,
            "tags {tags}"
        );
    }
    // The text `null` is a valid key and value.
    assert!(validate_tags_member(&json!({"Tags": [{"Key": "null", "Value": "null"}]})).is_ok());
    // A tag of the wrong JSON type anywhere, and a null tag before the
    // missing member, are left to the request's deserialization.
    for tags in [
        json!([null]),
        json!([null, {"Key": "k"}]),
        json!([{"Key": "k"}, null, {"Key": 5, "Value": "v"}]),
        json!([{"Key": "k"}, {"Key": 5, "Value": "v"}]),
        json!([{"Value": 5}]),
        json!([["k"]]),
    ] {
        assert!(
            validate_tags_member(&json!({"Tags": tags})).is_ok(),
            "tags {tags}"
        );
    }
}

#[test]
fn a_null_untag_key_is_refused_in_its_place() {
    use serde_json::json;
    for (keys, expected) in [
        (json!([null]), "The Tag Key provided is invalid, Key: null"),
        (
            json!(["ok", null]),
            "The Tag Key provided is invalid, Key: null",
        ),
        (
            json!(["k!", null]),
            "The Tag Key provided is invalid, Key: k!",
        ),
        (
            json!([null, "aws:x"]),
            "The Tag Key provided is invalid, Key: null",
        ),
    ] {
        assert_eq!(
            message(validate_tag_keys_member(&json!({"TagKeys": keys})).expect_err("refused")),
            expected,
            "keys {keys}"
        );
    }
    for body in [
        json!({"TagKeys": ["ok", "null"]}),
        json!({"TagKeys": [null, 7]}),
        json!({"TagKeys": null}),
        json!({}),
    ] {
        assert!(validate_tag_keys_member(&body).is_ok(), "body {body}");
    }
}

#[test]
fn a_repeated_key_is_refused_after_the_checks_of_its_own_tag() {
    let dup =
        |key: &str| format!("Duplicate Tag Keys provided as input: Duplicate Tag Key found {key}");
    let tags = [
        tag("owner", "p"),
        tag("env", "a"),
        tag("owner", "s"),
        tag("env", "b"),
    ];
    assert_eq!(message(validate_tags(&tags).unwrap_err()), dup("owner"));
    assert_eq!(
        message(validate_tags(&[tag("d", "1"), tag("d", "2"), tag("k!", "x")]).unwrap_err()),
        dup("d")
    );
    assert_eq!(
        message(validate_tags(&[tag("d", "1"), tag("d", "v!")]).unwrap_err()),
        "The Tag Value provided is invalid, Value: v!"
    );
    assert_eq!(
        message(validate_tags(&[tag("aws:x", "1"), tag("aws:x", "2")]).unwrap_err()),
        "Tag Key cannot be prefixed with aws:, Key: aws:x"
    );
    assert!(validate_tags(&[tag("d", "1"), tag("D", "2"), tag("d ", "3")]).is_ok());

    let keys = |k: &[&str]| k.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
    assert_eq!(
        message(validate_tag_keys(&keys(&["b", "a", "a", "b"])).unwrap_err()),
        "Duplicate Tag Keys provided as input: Duplicate Tag Key found, Key: a"
    );
    assert_eq!(
        message(validate_tag_keys(&keys(&["k!", "d", "d"])).unwrap_err()),
        "The Tag Key provided is invalid, Key: k!"
    );
    assert!(validate_tag_keys(&keys(&["d", "D"])).is_ok());
}

#[test]
fn the_member_validators_check_a_repeated_key_in_request_order() {
    use serde_json::json;
    let m0 = json!({"Key": "m0", "Value": "v"});
    assert_eq!(
        message(
            validate_tags_member(&json!({"Tags": [m0, m0, {"Key": "k"}]})).expect_err("refused")
        ),
        "Duplicate Tag Keys provided as input: Duplicate Tag Key found m0"
    );
    assert_eq!(
        message(validate_tags_member(&json!({"Tags": [{"Key": "m0"}, m0]})).expect_err("refused")),
        "The Tag Value provided is invalid, Value: null"
    );
    assert_eq!(
        message(
            validate_tag_keys_member(&json!({"TagKeys": ["a", "a", null]})).expect_err("refused")
        ),
        "Duplicate Tag Keys provided as input: Duplicate Tag Key found, Key: a"
    );
}

#[test]
fn a_tag_written_as_an_array_is_left_to_the_typed_read() {
    use serde_json::json;
    for tags in [
        json!([["k", null]]),
        json!([[null, "v"]]),
        json!([{"Key": "k"}, ["k2", "v"]]),
    ] {
        assert!(
            validate_tags_member(&json!({"Tags": tags})).is_ok(),
            "tags {tags}"
        );
    }
}

#[test]
fn a_stream_arn_leaves_a_wrong_typed_tag_to_the_request_read() {
    let arn = "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-01-01T00:00:00.000";
    let body = |tags| serde_json::json!({ "ResourceArn": arn, "Tags": tags });
    for tags in [
        serde_json::json!([{ "Key": "k" }, 5]),
        serde_json::json!([{ "Key": "k" }, { "Key": 5, "Value": "v" }]),
        serde_json::json!([{ "Key": "k" }, ["k2", "v"]]),
    ] {
        assert!(validate_stream_tags_member(&body(tags)).is_ok());
    }
    let m = message(
        validate_stream_tags_member(&body(serde_json::json!([{ "Key": "k" }]))).unwrap_err(),
    );
    assert!(m.contains("tags.1.member.value"), "{m}");
}

#[test]
fn a_repeated_key_beside_a_tag_written_as_an_array_is_refused() {
    use serde_json::json;
    let m0 = json!({"Key": "m0", "Value": "v"});
    let dup = "Duplicate Tag Keys provided as input: Duplicate Tag Key found m0";
    for tags in [
        json!([m0, m0, ["k", "v"]]),
        json!([["m0", "v"], m0]),
        json!([m0, ["m0", "v"]]),
        json!([["k", "v"], m0, m0]),
    ] {
        assert_eq!(
            message(validate_tags_member(&json!({"Tags": tags})).expect_err("refused")),
            dup,
            "tags {tags}"
        );
    }
}

#[test]
fn a_stream_arn_lists_every_absent_member() {
    use serde_json::json;
    let arn = "arn:aws:dynamodb:us-west-2:123456789012:table/t/stream/2026-01-01T00:00:00.000";
    let clause = |at: &str| {
        format!("Value null at 'tags.{at}' failed to satisfy constraint: Member must not be null")
    };
    let refusal = |tags| {
        message(
            validate_stream_tags_member(&json!({"ResourceArn": arn, "Tags": tags})).unwrap_err(),
        )
    };
    assert_eq!(
        refusal(json!([{}])),
        format!(
            "2 validation errors detected: {}; {}",
            clause("1.member.value"),
            clause("1.member.key")
        )
    );
    assert_eq!(
        refusal(json!([{"Value": "v"}, {"Key": "k"}])),
        format!(
            "2 validation errors detected: {}; {}",
            clause("1.member.key"),
            clause("2.member.value")
        )
    );
    assert_eq!(
        refusal(json!([null, {"Key": "k"}])),
        format!("1 validation error detected: {}", clause("2.member.value"))
    );
    assert_eq!(
        refusal(json!([{"Key": "k"}, null, {"Value": "v", "Key": null}])),
        format!(
            "2 validation errors detected: {}; {}",
            clause("1.member.value"),
            clause("3.member.key")
        )
    );
    let many = refusal(json!(vec![json!({}); 12]));
    assert!(
        many.starts_with("10 validation errors detected: "),
        "{many}"
    );
    assert_eq!(
        many.matches("Member must not be null").count(),
        10,
        "{many}"
    );
    assert!(many.ends_with(&clause("5.member.key")), "{many}");
}
