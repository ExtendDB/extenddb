// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Two request checks of the tag operations that the service makes before it
//! looks up the resource: the size of `ResourceArn` on any ARN, and, on a
//! stream ARN, the length bounds of `ResourceArn`, `Tags` and `TagKeys`.
//!
//! The service refuses a `ResourceArn` over 1600 UTF-8 bytes on
//! `TagResource`, `UntagResource` and `ListTagsOfResource`, on every resource
//! kind and in every account, with `ARNs must be at most 1600: <arn>`, before
//! it reads the request's other members: a 1601-byte ARN with no `Tags`, a
//! tag without `Value` or no `TagKeys` gets this sentence too. An ARN without
//! the `arn:` prefix, with an empty partition or service, or with fewer than
//! five colons (`Fourth colon ... not found`, `Fifth colon ... not found`)
//! gets its own sentence first, at any length (all measured 2026-12-09).
//! ExtendDB does not give those sentences; it leaves such an ARN to its other
//! checks.
//!
//! On a stream ARN in the caller's account, `TagResource` and `UntagResource`
//! then check the members against the model's length bounds: an ARN of at
//! most 1283 code points, a key of 1 to 128 and a value of 0 to 256, and
//! `ListTagsOfResource` checks the ARN bound. Every failed bound is listed in
//! the `N validation errors detected` form, ahead of `Invalid StreamArn`, the
//! region, the table and label lookups, the tag grammar, the `aws:` prefix, a
//! repeated key and the tag count. On a table ARN the service applies no such
//! check, and an over-long key or value gets the tag grammar's sentence. All
//! measured in us-east-1 on 2026-12-09 and 2026-12-10 for an administrator:
//! on the stream of a live table, of a deleted table, of a table that never
//! existed, with a label the table never had, in another region or partition,
//! of another service, with a table segment outside the pattern and with
//! U+0000 in the label. Another account's ARN answers `Access is denied`
//! first. The IAM decision runs before these bounds and before
//! `Invalid StreamArn`: for an empty region the administrator got an IAM
//! denial first, and a principal denied any of the three operations got the
//! IAM denial for a table segment outside the pattern and for U+0000 in the
//! label, where an allowed one got `Invalid StreamArn`.
//!
//! The service also lists a missing (`null`) member, a tag without `Key` or
//! `Value` or a request without `Tags` or `TagKeys`, in the same refusal.
//! These checks do not: such a request fails to deserialize first and gets
//! `SerializationException`.

use crate::arn::{SubResource, TableResource, fields, parse};
use crate::error::{DynamoDbError, INVALID_STREAM_ARN, validation_errors_detected};
use crate::types::Tag;

/// Longest tag key, in code points: 129 `é` and 129 U+20000 are refused here,
/// and 128 U+20000 passes this check and fails the grammar's UTF-16 bound.
const MAX_KEY_CHARS: usize = 128;

/// Longest tag value, in code points: 257 U+20000 are refused here, and 256
/// pass and fail the grammar's UTF-16 bound.
const MAX_VALUE_CHARS: usize = 256;

/// Longest stream `ResourceArn`, in code points: an ARN of 1000 code points
/// and 1400 UTF-8 bytes, and one of 1250 code points and 1290 UTF-16 units,
/// pass; one of 1284 code points with 100 `é` is refused.
const MAX_ARN_CHARS: usize = 1283;

/// Longest tag operation `ResourceArn`, in UTF-8 bytes: 1600 bytes of ASCII
/// or of `é` pass this check, 1601 bytes of ASCII, `é`, CJK or U+20000 do not.
const MAX_ARN_BYTES: usize = 1600;

/// The most failed bounds one refusal lists; its count then says 10 too (11
/// over-long keys answer `10 validation errors detected` with the first 10).
const MAX_PARTS: usize = 10;

const AT_MOST_128: &str = "Member must have length less than or equal to 128";
const AT_LEAST_1: &str = "Member must have length greater than or equal to 1";
const AT_MOST_256: &str = "Member must have length less than or equal to 256";
const AT_MOST_1283: &str = "Member must have length less than or equal to 1283";

/// Refuse a tag operation's `ResourceArn` over 1600 UTF-8 bytes. An ARN
/// without the `arn:` prefix or with fewer than five colons after it, or with
/// an empty partition or service, is left to the other checks, as the service
/// answers it with another sentence.
///
/// # Errors
///
/// `ValidationException` naming the ARN.
pub fn check_tag_resource_arn_size(arn: &str) -> Result<(), DynamoDbError> {
    let parsed = fields(arn).is_some_and(|f| !f.partition.is_empty() && !f.service.is_empty());
    if parsed && arn.len() > MAX_ARN_BYTES {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: ARNs must be at most {MAX_ARN_BYTES}: {arn}"
        )));
    }
    Ok(())
}

/// Whether a tag operation's `ResourceArn` takes the length checks below:
/// `arn:<partition>:<service>:<region>:<account>:table/<name>/stream/<label>`
/// with a non-empty partition and service, whatever the table segment and
/// label characters and whether the partition, service and region are this
/// deployment's. An empty partition or service is refused first with its own
/// sentence, and an empty label, a trailing segment or `STREAM` is not a
/// DynamoDB resource ARN to the service (measured).
#[must_use]
pub fn is_stream_tag_arn(arn: &str) -> bool {
    matches!(
        parse(arn),
        Some(TableResource { ref partition, ref service, sub: Some(SubResource::Stream(_)), .. })
            if !partition.is_empty() && !service.is_empty()
    )
}

/// Refuse a stream ARN whose table segment is outside the table name pattern
/// or whose label carries U+0000 with `Invalid StreamArn` (measured for
/// `DescribeStream`, `GetShardIterator`, the `ListStreams`
/// `ExclusiveStartStreamArn` and the tag operations). Any other ARN passes.
/// The server makes this check before it reads the catalog, and the tag
/// handlers make it again, so such an ARN never reaches storage. For the
/// `ListStreams` `ExclusiveStartStreamArn`, the server calls this for every
/// non-empty value. Outside 37 to 1024 characters, a refusal from here
/// becomes the length sentence, with the `limit` sentence first when `Limit`
/// is below 1 (measured 2026-11-21 and 2026-12-12).
///
/// # Errors
///
/// `ValidationException` `Invalid StreamArn`.
pub fn check_stream_arn(arn: &str) -> Result<(), DynamoDbError> {
    match parse(arn) {
        Some(TableResource {
            table,
            sub: Some(SubResource::Stream(label)),
            ..
        }) if super::validate_table_name_chars(&table).is_err() || label.contains('\u{0}') => Err(
            DynamoDbError::ValidationException(INVALID_STREAM_ARN.to_owned()),
        ),
        _ => Ok(()),
    }
}

fn part(value: &str, location: &str, constraint: &str) -> String {
    format!("Value '{value}' at '{location}' failed to satisfy constraint: {constraint}")
}

fn arn_over(arn: &str) -> bool {
    arn.chars().count() > MAX_ARN_CHARS
}

fn value_over(value: &str) -> bool {
    value.chars().count() > MAX_VALUE_CHARS
}

/// The constraint a key fails, if any.
fn key_fault(key: &str) -> Option<&'static str> {
    match key.chars().count() {
        0 => Some(AT_LEAST_1),
        n if n > MAX_KEY_CHARS => Some(AT_MOST_128),
        _ => None,
    }
}

/// Check the `ResourceArn` and `Tags` of a `TagResource` on the stream ARN
/// `arn` against the length bounds. The ARN is reported first, then each
/// tag's value before its key, and the tags in request order (measured). No
/// part past the tenth is built.
///
/// # Errors
///
/// `ValidationException` listing the failed bounds, up to 10.
pub fn check_stream_tag_lengths(arn: &str, tags: &[Tag]) -> Result<(), DynamoDbError> {
    let mut parts: Vec<String> = Vec::new();
    if arn_over(arn) {
        parts.push(part(arn, "resourceArn", AT_MOST_1283));
    }
    for (index, tag) in tags.iter().enumerate() {
        if parts.len() >= MAX_PARTS {
            break;
        }
        let n = index + 1;
        if value_over(&tag.value) {
            parts.push(part(
                &tag.value,
                &format!("tags.{n}.member.value"),
                AT_MOST_256,
            ));
        }
        if let Some(constraint) = key_fault(&tag.key) {
            parts.push(part(&tag.key, &format!("tags.{n}.member.key"), constraint));
        }
    }
    parts.truncate(MAX_PARTS);
    if parts.is_empty() {
        return Ok(());
    }
    Err(DynamoDbError::ValidationException(
        validation_errors_detected(&parts),
    ))
}

/// Check the `TagKeys` and `ResourceArn` of an `UntagResource` on the stream
/// ARN `arn` against the length bounds. Any key out of bounds fails the whole
/// member, reported once with the whole list as `[k1, k2]` and both bounds,
/// whichever failed, and before the ARN (measured, a list of 301 keys echoed
/// whole).
///
/// # Errors
///
/// `ValidationException` naming the `tagKeys` member, the `resourceArn`
/// member, or both.
pub fn check_stream_tag_key_lengths(arn: &str, keys: &[String]) -> Result<(), DynamoDbError> {
    let mut parts = Vec::new();
    if keys.iter().any(|k| key_fault(k).is_some()) {
        let list = format!("[{}]", keys.join(", "));
        let constraint = format!("Member must satisfy constraint: [{AT_MOST_128}, {AT_LEAST_1}]");
        parts.push(part(&list, "tagKeys", &constraint));
    }
    if arn_over(arn) {
        parts.push(part(arn, "resourceArn", AT_MOST_1283));
    }
    if parts.is_empty() {
        return Ok(());
    }
    Err(DynamoDbError::ValidationException(
        validation_errors_detected(&parts),
    ))
}

/// Check the `ResourceArn` of a `ListTagsOfResource` on the stream ARN `arn`
/// against its length bound (measured: 1284 code points are refused, with or
/// without 100 `é`, ahead of `Invalid StreamArn` and the region check; 1283
/// pass).
///
/// # Errors
///
/// `ValidationException` naming the `resourceArn` member.
pub fn check_stream_arn_length(arn: &str) -> Result<(), DynamoDbError> {
    if arn_over(arn) {
        return Err(DynamoDbError::ValidationException(
            validation_errors_detected(&[part(arn, "resourceArn", AT_MOST_1283)]),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    const STREAM: &str =
        "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-12-09T14:34:07.532";

    fn tag(key: &str, value: &str) -> Tag {
        Tag {
            key: key.to_owned(),
            value: value.to_owned(),
        }
    }

    fn message(result: Result<(), DynamoDbError>) -> String {
        match result {
            Err(DynamoDbError::ValidationException(m)) => m,
            other => panic!("expected ValidationException, got {other:?}"),
        }
    }

    fn key_part(key: &str, n: usize) -> String {
        part(key, &format!("tags.{n}.member.key"), AT_MOST_128)
    }

    #[test]
    fn stream_arns_of_every_scope_take_the_check() {
        assert!(is_stream_tag_arn(STREAM));
        for arn in [
            STREAM.replace(":aws:", ":aws-cn:"),
            STREAM.replace(":dynamodb:", ":s3:"),
            STREAM.replace(":us-east-1:", ":eu-west-1:"),
            STREAM.replace("table/t/", "table/bad!name/"),
            format!("{STREAM}\u{0}"),
        ] {
            assert!(is_stream_tag_arn(&arn), "{arn}");
        }
    }

    #[test]
    fn other_resources_do_not_take_the_check() {
        let table = "arn:aws:dynamodb:us-east-1:123456789012:table/t";
        for arn in [
            table.to_owned(),
            format!("{table}/index/g"),
            format!("{table}/stream/"),
            format!("{table}/stream"),
            format!("{STREAM}/extra"),
            format!("{table}/STREAM/2026-12-09T14:34:07.532"),
            STREAM.replace(":aws:", "::"),
            STREAM.replace(":dynamodb:", "::"),
            "foo/stream/2026-12-09T14:34:07.532".to_owned(),
            String::new(),
        ] {
            assert!(!is_stream_tag_arn(&arn), "{arn}");
        }
    }

    #[test]
    fn bounds_are_inclusive_and_counted_in_code_points() {
        let ok = [
            tag(&"k".repeat(128), &"v".repeat(256)),
            tag(&"\u{20000}".repeat(128), &"\u{20000}".repeat(256)),
            tag("k", ""),
        ];
        assert!(check_stream_tag_lengths(STREAM, &ok).is_ok());
        assert!(check_stream_tag_lengths(STREAM, &[]).is_ok());
        let astral = "\u{20000}".repeat(129);
        assert_eq!(
            message(check_stream_tag_lengths(STREAM, &[tag(&astral, "v")])),
            format!("1 validation error detected: {}", key_part(&astral, 1))
        );
    }

    #[test]
    fn one_over_long_key_or_value() {
        let key = "k".repeat(129);
        assert_eq!(
            message(check_stream_tag_lengths(
                STREAM,
                &[tag("ok", "v"), tag(&key, "v")]
            )),
            format!(
                "1 validation error detected: Value '{key}' at 'tags.2.member.key' failed to \
                 satisfy constraint: Member must have length less than or equal to 128"
            )
        );
        let value = "v".repeat(257);
        assert_eq!(
            message(check_stream_tag_lengths(STREAM, &[tag("k", &value)])),
            format!(
                "1 validation error detected: Value '{value}' at 'tags.1.member.value' failed \
                 to satisfy constraint: Member must have length less than or equal to 256"
            )
        );
        assert_eq!(
            message(check_stream_tag_lengths(STREAM, &[tag("", "v")])),
            "1 validation error detected: Value '' at 'tags.1.member.key' failed to satisfy \
             constraint: Member must have length greater than or equal to 1"
        );
    }

    #[test]
    fn a_value_is_reported_before_its_key_and_tags_in_order() {
        let (k1, v1, k2, v2) = (
            "k".repeat(129),
            "v".repeat(257),
            "q".repeat(130),
            "w".repeat(258),
        );
        let got = message(check_stream_tag_lengths(
            STREAM,
            &[tag(&k1, &v1), tag(&k2, &v2)],
        ));
        let want = [
            part(&v1, "tags.1.member.value", AT_MOST_256),
            key_part(&k1, 1),
            part(&v2, "tags.2.member.value", AT_MOST_256),
            key_part(&k2, 2),
        ];
        assert_eq!(
            got,
            format!("4 validation errors detected: {}", want.join("; "))
        );
    }

    #[test]
    fn the_list_stops_at_ten() {
        let tags: Vec<Tag> = (0..11)
            .map(|i| tag(&format!("{i:02}{}", "k".repeat(130)), "v"))
            .collect();
        let got = message(check_stream_tag_lengths(STREAM, &tags));
        let want: Vec<String> = (0..10).map(|i| key_part(&tags[i].key, i + 1)).collect();
        assert_eq!(
            got,
            format!("10 validation errors detected: {}", want.join("; "))
        );
    }

    #[test]
    fn an_over_long_arn_comes_first_on_tag_and_last_on_untag() {
        let arn = format!("{STREAM}{}", "x".repeat(1283 - STREAM.len() + 1));
        let fits = &arn[..arn.len() - 1];
        let arn_bound = part(&arn, "resourceArn", AT_MOST_1283);
        assert!(check_stream_tag_lengths(fits, &[tag("k", "v")]).is_ok());
        assert!(check_stream_tag_key_lengths(fits, &["k".to_owned()]).is_ok());
        assert_eq!(
            message(check_stream_tag_lengths(&arn, &[tag("k", "v")])),
            format!("1 validation error detected: {arn_bound}")
        );
        let key = "k".repeat(129);
        assert_eq!(
            message(check_stream_tag_lengths(&arn, &[tag(&key, "v")])),
            format!(
                "2 validation errors detected: {arn_bound}; {}",
                key_part(&key, 1)
            )
        );
        let got = message(check_stream_tag_key_lengths(
            &arn,
            std::slice::from_ref(&key),
        ));
        assert!(
            got.starts_with("2 validation errors detected: Value '["),
            "{got}"
        );
        assert!(got.ends_with(&format!("; {arn_bound}")), "{got}");
        // The ARN takes one of the ten places.
        let tags: Vec<Tag> = (0..10).map(|i| tag(&format!("{i}{key}"), "v")).collect();
        let got = message(check_stream_tag_lengths(&arn, &tags));
        assert!(got.starts_with(&format!("10 validation errors detected: {arn_bound}; ")));
        assert!(!got.contains("tags.10.member"), "{got}");
    }

    #[test]
    fn the_list_stops_at_ten_inside_a_tag() {
        // An over-long ARN, then five tags each with a 129 key and a 257
        // value: the tenth part is the fifth value, and the fifth key is not
        // listed (measured 2026-12-14, twice).
        let arn = format!("{STREAM}{}", "x".repeat(1300));
        let tags: Vec<Tag> = (0..5)
            .map(|i| {
                tag(
                    &format!("{i}{}", "k".repeat(128)),
                    &format!("{i}{}", "v".repeat(256)),
                )
            })
            .collect();
        let mut want = vec![part(&arn, "resourceArn", AT_MOST_1283)];
        for (i, t) in tags.iter().enumerate() {
            want.push(part(
                &t.value,
                &format!("tags.{}.member.value", i + 1),
                AT_MOST_256,
            ));
            want.push(key_part(&t.key, i + 1));
        }
        want.truncate(10);
        assert_eq!(
            message(check_stream_tag_lengths(&arn, &tags)),
            format!("10 validation errors detected: {}", want.join("; "))
        );
    }

    /// `base` padded with `c` and then ASCII to `chars` code points, `multi`
    /// of them `c`.
    fn mixed(base: &str, chars: usize, multi: usize, c: char) -> String {
        let mut s = base.to_owned();
        s.extend(std::iter::repeat_n(c, multi));
        let ascii = chars - s.chars().count();
        s.extend(std::iter::repeat_n('z', ascii));
        s
    }

    #[test]
    fn the_arn_bound_counts_code_points() {
        let base = "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/";
        let k = [tag(&"k".repeat(129), "v")];
        let key_only = format!("1 validation error detected: {}", key_part(&k[0].key, 1));
        for arn in [
            mixed(base, 1000, 400, 'é'),
            mixed(base, 1250, 40, '\u{20000}'),
        ] {
            assert!(arn.len() > MAX_ARN_CHARS && arn.len() <= MAX_ARN_BYTES);
            assert_eq!(message(check_stream_tag_lengths(&arn, &k)), key_only);
            assert!(check_stream_tag_lengths(&arn, &[tag("k", "v")]).is_ok());
            assert!(check_stream_arn_length(&arn).is_ok());
        }
        let over = mixed(base, 1284, 100, 'é');
        assert!(message(check_stream_tag_lengths(&over, &k)).starts_with("2 validation errors"));
        assert_eq!(
            message(check_stream_arn_length(&over)),
            format!(
                "1 validation error detected: {}",
                part(&over, "resourceArn", AT_MOST_1283)
            )
        );
        assert!(check_stream_arn_length(&mixed(base, 1283, 100, 'é')).is_ok());
    }

    #[test]
    fn an_arn_over_1600_bytes_is_refused_on_every_kind() {
        let table = "arn:aws:dynamodb:us-east-1:123456789012:table/";
        let refused = |arn: &str| {
            format!("One or more parameter values were invalid: ARNs must be at most 1600: {arn}")
        };
        for (base, c) in [
            (table, 'x'),
            (table, 'é'),
            (STREAM, '一'),
            (STREAM, '\u{20000}'),
        ] {
            let mut arn = base.to_owned();
            while arn.len() + c.len_utf8() <= MAX_ARN_BYTES {
                arn.push(c);
            }
            while arn.len() < MAX_ARN_BYTES {
                arn.push('y');
            }
            assert!(check_tag_resource_arn_size(&arn).is_ok(), "{}", arn.len());
            arn.push('y');
            assert_eq!(message(check_tag_resource_arn_size(&arn)), refused(&arn));
        }
        let other = format!("arn:aws:s3:::{}", "x".repeat(1600));
        assert_eq!(
            message(check_tag_resource_arn_size(&other)),
            refused(&other)
        );
        // Answered first by their own sentences.
        for arn in [
            format!("foo/{}", "x".repeat(1600)),
            format!("arn::dynamodb:us-east-1:1:table/{}", "x".repeat(1600)),
            format!("arn:aws::us-east-1:1:table/{}", "x".repeat(1600)),
            format!("arn:aws:{}", "x".repeat(1600)),
        ] {
            assert!(check_tag_resource_arn_size(&arn).is_ok(), "{arn}");
        }
    }

    #[test]
    fn segments_outside_the_pattern_or_a_nul_label_are_invalid() {
        assert!(check_stream_arn(STREAM).is_ok());
        for arn in [
            STREAM.replace("table/t/", "table/bad!name/"),
            STREAM.replace("table/t/", "table/t\u{0}/"),
            format!("{STREAM}\u{0}"),
        ] {
            assert_eq!(
                message(check_stream_arn(&arn)),
                "Invalid StreamArn",
                "{arn:?}"
            );
        }
        assert!(check_stream_arn("arn:aws:dynamodb:us-east-1:1:table/bad!name").is_ok());
        assert!(check_stream_arn("not-an-arn").is_ok());
    }

    #[test]
    fn tag_keys_fail_as_one_member() {
        let long = "k".repeat(129);
        let both = "Member must satisfy constraint: [Member must have length less than or \
                    equal to 128, Member must have length greater than or equal to 1]";
        let keys = vec!["ok".to_owned(), long.clone(), String::new()];
        assert_eq!(
            message(check_stream_tag_key_lengths(STREAM, &keys)),
            format!(
                "1 validation error detected: Value '[ok, {long}, ]' at 'tagKeys' failed to \
                 satisfy constraint: {both}"
            )
        );
        assert_eq!(
            message(check_stream_tag_key_lengths(STREAM, &[String::new()])),
            format!(
                "1 validation error detected: Value '[]' at 'tagKeys' failed to satisfy \
                 constraint: {both}"
            )
        );
        let fine = vec!["k".repeat(128), "\u{20000}".repeat(128)];
        assert!(check_stream_tag_key_lengths(STREAM, &fine).is_ok());
        assert!(check_stream_tag_key_lengths(STREAM, &[]).is_ok());
    }
}
