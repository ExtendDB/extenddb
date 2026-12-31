// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tag key and value validation, shared by `TagResource`, `UntagResource` and
//! `CreateTable.Tags`.

use std::collections::HashSet;

use unicode_general_category::{GeneralCategory, get_general_category};

use crate::error::DynamoDbError;
use crate::types::Tag;

/// Longest tag key the service accepts, in UTF-16 code units. A key of 64
/// U+20000 (two units each) is accepted and one of 65 is refused, and a key of
/// 127 ASCII letters and one U+20000 is refused (measured 2026-11-20). A key
/// of 128 two-byte UTF-8 characters such as `é` is one unit each and is
/// accepted.
const MAX_TAG_KEY_UNITS: usize = 128;

/// Longest tag value the service accepts, in UTF-16 code units: 128 U+20000
/// and 256 `é` are accepted, 129 U+20000 and 257 `é` are refused (measured
/// 2026-11-20).
const MAX_TAG_VALUE_UNITS: usize = 256;

/// Whether `c` is admissible in a tag key or value.
///
/// The grammar is `[\p{L}\p{Z}\p{N}_.:/=+\-@]`: any Unicode Letter (Lu, Ll,
/// Lt, Lm, Lo), Number (Nd, Nl, No) or Separator (Zs, Zl, Zp), plus the eight
/// listed characters. Measured against the service: `é`, `ß`, a CJK ideograph
/// and a Cyrillic letter are accepted, as are U+01C5 (Lt), U+02B0 (Lm), an
/// Arabic-Indic digit (Nd), a Roman numeral (Nl), U+00B2 (No), U+00A0 (Zs),
/// U+2028 (Zl) and U+2029 (Zp); U+0301 and U+093E (combining marks), U+200B
/// (a format character), an emoji, a tab, a newline and the other ASCII
/// punctuation characters are rejected.
///
/// The categories are those of Unicode 13.0, from `unicode-general-category`
/// 0.4.0. The service refuses letters and digits that later versions assign
/// (U+0870 and U+16AC0 from 14.0, U+31350 from 15.0, U+2EBF0 from 15.1,
/// U+1C89 from 16.0, U+323B0 from 17.0) and accepts the 13.0 additions U+08BE,
/// U+10E80 and U+30000 (measured 2026-11-20). `char::is_alphabetic` is not
/// used: it is the Alphabetic property, a superset of `\p{L}` that admits
/// Other_Alphabetic combining marks such as U+093E.
fn is_tag_char(c: char) -> bool {
    matches!(c, '_' | '.' | ':' | '/' | '=' | '+' | '-' | '@')
        || matches!(
            get_general_category(c),
            GeneralCategory::UppercaseLetter
                | GeneralCategory::LowercaseLetter
                | GeneralCategory::TitlecaseLetter
                | GeneralCategory::ModifierLetter
                | GeneralCategory::OtherLetter
                | GeneralCategory::DecimalNumber
                | GeneralCategory::LetterNumber
                | GeneralCategory::OtherNumber
                | GeneralCategory::SpaceSeparator
                | GeneralCategory::LineSeparator
                | GeneralCategory::ParagraphSeparator
        )
}

/// Validate one tag key.
///
/// An empty key, a key longer than 128 UTF-16 code units and a key holding a
/// character outside the tag grammar are all reported as an invalid key. The
/// length and character rules are applied before the reserved-prefix rule, so
/// `aws:k!` reports the invalid key rather than the prefix (measured).
///
/// # Errors
///
/// Returns `ValidationException`.
fn validate_tag_key(key: &str) -> Result<(), DynamoDbError> {
    if key.is_empty()
        || key.encode_utf16().count() > MAX_TAG_KEY_UNITS
        || !key.chars().all(is_tag_char)
    {
        return Err(DynamoDbError::ValidationException(format!(
            "The Tag Key provided is invalid, Key: {key}"
        )));
    }
    // `get` keeps a character that spans byte 4 from splitting: it yields None
    // when 4 is not a character boundary.
    if key
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("aws:"))
    {
        return Err(DynamoDbError::ValidationException(format!(
            "Tag Key cannot be prefixed with aws:, Key: {key}"
        )));
    }
    Ok(())
}

/// Validate one tag value. An empty value is accepted (measured).
///
/// # Errors
///
/// Returns `ValidationException`.
fn validate_tag_value(value: &str) -> Result<(), DynamoDbError> {
    if value.encode_utf16().count() > MAX_TAG_VALUE_UNITS || !value.chars().all(is_tag_char) {
        return Err(DynamoDbError::ValidationException(format!(
            "The Tag Value provided is invalid, Value: {value}"
        )));
    }
    Ok(())
}

/// Validate the tags of a `TagResource` or `CreateTable` request. Tags are
/// checked in request order: the key of a tag, then its value, then whether
/// an earlier tag has the same key, compared with case (measured 2026-12-24,
/// ahead of the ARN region, the table lookup, IAM and every other
/// `CreateTable` check after the table name).
///
/// # Errors
///
/// Returns `ValidationException` for the first key or value that is invalid
/// or the first key that repeats.
pub fn validate_tags(tags: &[Tag]) -> Result<(), DynamoDbError> {
    let mut seen = HashSet::with_capacity(tags.len());
    for tag in tags {
        validate_tag_key(&tag.key)?;
        validate_tag_value(&tag.value)?;
        if !seen.insert(tag.key.as_str()) {
            return Err(DynamoDbError::ValidationException(format!(
                "Duplicate Tag Keys provided as input: Duplicate Tag Key found {}",
                tag.key
            )));
        }
    }
    Ok(())
}

/// Refuse a tag key that starts with `aws:` once U+017F (`ſ`) is read as `s`,
/// such as `awſ:foo`, which `validate_tag_key` accepts. The service refuses
/// it on `TagResource` and `CreateTable` with this message, in a later check
/// than [`validate_tags`]: on `TagResource` an absent table and a key outside
/// the grammar later in the request are reported first. `UntagResource`
/// accepts such a key (all measured 2026-11-20).
///
/// # Errors
///
/// Returns `ValidationException`.
pub fn validate_folded_tag_prefix(tags: &[Tag]) -> Result<(), DynamoDbError> {
    let folds_to_prefix = |key: &str| {
        let mut folded = key.chars().map(|c| {
            if c == '\u{17f}' {
                's'
            } else {
                c.to_ascii_lowercase()
            }
        });
        "aws:".chars().all(|want| folded.next() == Some(want))
    };
    if tags.iter().any(|tag| folds_to_prefix(&tag.key)) {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid".to_owned(),
        ));
    }
    Ok(())
}

/// A tag as a request body carries it, where `Key` or `Value` may be absent or
/// null. `Tag` requires both.
#[derive(serde::Deserialize)]
struct RequestTag {
    #[serde(rename = "Key")]
    key: Option<String>,
    #[serde(rename = "Value")]
    value: Option<String>,
}

/// Validate a key that may be absent or null. The service refuses an absent
/// or null key or value as an invalid one named `null`, in the place of the
/// key or value in the request order, on `TagResource`, `UntagResource` and
/// `CreateTable` (measured 2026-12-24).
fn validate_read_tag_key(key: Option<&str>) -> Result<(), DynamoDbError> {
    key.map_or_else(
        || {
            Err(DynamoDbError::ValidationException(
                "The Tag Key provided is invalid, Key: null".to_owned(),
            ))
        },
        validate_tag_key,
    )
}

/// Validate the `Tags` member of a raw `TagResource` or `CreateTable` request
/// body. A tag with an absent or null `Key` or `Value` is refused here,
/// before the typed read that would refuse it as unreadable. A member that is
/// not a list, or holds a tag of the wrong JSON type anywhere, is left to the
/// request's deserialization, which reports it. A null tag is left to it too,
/// and the tags after it are not checked; the tags before it are, as the
/// service refuses `[{"Key": "k"}, null]` for the `Value` (measured
/// 2026-12-24).
///
/// # Errors
///
/// Returns `ValidationException` for the first key or value that is invalid.
pub fn validate_tags_member(input: &serde_json::Value) -> Result<(), DynamoDbError> {
    use serde::Deserialize;
    let Some(entries) = input.get("Tags").and_then(serde_json::Value::as_array) else {
        return Ok(());
    };
    let mut tags = Vec::with_capacity(entries.len());
    for entry in entries.iter().filter(|entry| !entry.is_null()) {
        // A sequence also reads as a tag; only an object is one (measured
        // 2026-12-28). Such a body gets main's check of the typed tags, which
        // refuses a repeated key.
        match RequestTag::deserialize(entry) {
            Ok(tag) if entry.is_object() => tags.push(tag),
            _ => {
                return Vec::<Tag>::deserialize(&input["Tags"])
                    .map_or(Ok(()), |tags| validate_tags(&tags));
            }
        }
    }
    let before_null = entries.iter().take_while(|entry| !entry.is_null()).count();
    let mut seen = HashSet::with_capacity(tags.len());
    for tag in tags.iter().take(before_null) {
        validate_read_tag_key(tag.key.as_deref())?;
        tag.value.as_deref().map_or_else(
            || {
                Err(DynamoDbError::ValidationException(
                    "The Tag Value provided is invalid, Value: null".to_owned(),
                ))
            },
            validate_tag_value,
        )?;
        if let Some(key) = tag.key.as_deref().filter(|key| !seen.insert(*key)) {
            return Err(DynamoDbError::ValidationException(format!(
                "Duplicate Tag Keys provided as input: Duplicate Tag Key found {key}"
            )));
        }
    }
    Ok(())
}

/// Whether `arn` names a stream of a table, by its resource part alone, so a
/// stream ARN with a bad table segment counts.
fn names_a_stream(arn: &str) -> bool {
    crate::arn::fields(arn).is_some_and(|fields| {
        let mut parts = fields.resource.split('/');
        parts.next() == Some("table") && parts.nth(1) == Some("stream")
    })
}

/// Validate the `Tags` member of a raw `TagResource` body that names a stream
/// of a table. The service refuses a tag with an absent or null `Key` or
/// `Value` there with its model constraint, ahead of the stream ARN checks. It
/// lists one clause per absent member over every tag, the `value` clause of a
/// tag before its `key` clause, names each tag by its 1-based position with
/// null tags counted, and lists the first 10 (measured 2026-12-28 and
/// 2026-12-31). A body that does not name a stream, holds no such tag, or
/// holds a tag or member of the wrong JSON type anywhere, passes: the request
/// read answers it.
///
/// # Errors
///
/// Returns `ValidationException` listing the absent or null members.
pub fn validate_stream_tags_member(input: &serde_json::Value) -> Result<(), DynamoDbError> {
    let named_by_stream = input
        .get("ResourceArn")
        .and_then(serde_json::Value::as_str)
        .is_some_and(names_a_stream);
    let Some(entries) = input.get("Tags").and_then(serde_json::Value::as_array) else {
        return Ok(());
    };
    if !named_by_stream {
        return Ok(());
    }
    let mut clauses = Vec::new();
    for (index, entry) in entries.iter().enumerate() {
        if entry.is_null() {
            continue;
        }
        if !entry.is_object() {
            return Ok(());
        }
        for (member, name) in [("Value", "value"), ("Key", "key")] {
            match entry.get(member) {
                None | Some(serde_json::Value::Null) => clauses.push(format!(
                    "Value null at 'tags.{}.member.{name}' failed to satisfy constraint: \
                     Member must not be null",
                    index + 1
                )),
                Some(serde_json::Value::String(_)) => {}
                Some(_) => return Ok(()),
            }
        }
    }
    if clauses.is_empty() {
        return Ok(());
    }
    clauses.truncate(super::CLAUSE_LIMIT);
    Err(DynamoDbError::ValidationException(
        crate::error::validation_errors_detected(&clauses),
    ))
}

/// Validate the `TagKeys` member of a raw `UntagResource` request body, where
/// a key may be null. A member that does not parse as a list of strings and
/// nulls is left to the request's deserialization.
///
/// # Errors
///
/// Returns `ValidationException` for the first key that is invalid.
pub fn validate_tag_keys_member(input: &serde_json::Value) -> Result<(), DynamoDbError> {
    use serde::Deserialize;
    let Some(Ok(keys)) = input.get("TagKeys").map(Vec::<Option<String>>::deserialize) else {
        return Ok(());
    };
    let mut seen = HashSet::with_capacity(keys.len());
    for key in &keys {
        validate_read_tag_key(key.as_deref())?;
        if let Some(key) = key.as_deref().filter(|key| !seen.insert(*key)) {
            return Err(DynamoDbError::ValidationException(format!(
                "Duplicate Tag Keys provided as input: Duplicate Tag Key found, Key: {key}"
            )));
        }
    }
    Ok(())
}

/// Validate the tag keys of an `UntagResource` request. The service applies the
/// same key rules there as on `TagResource`, and refuses a repeated key in the
/// same pass with its own wording (measured 2026-12-24).
///
/// # Errors
///
/// Returns `ValidationException` for the first key that is invalid or repeats.
pub fn validate_tag_keys(keys: &[String]) -> Result<(), DynamoDbError> {
    let mut seen = HashSet::with_capacity(keys.len());
    for key in keys {
        validate_tag_key(key)?;
        if !seen.insert(key.as_str()) {
            return Err(DynamoDbError::ValidationException(format!(
                "Duplicate Tag Keys provided as input: Duplicate Tag Key found, Key: {key}"
            )));
        }
    }
    Ok(())
}

/// The refusal of a `TagResource` (`untag` false) or `UntagResource` (`untag`
/// true) request whose `Tags` or `TagKeys` holds nothing. On a table ARN the
/// service answers an absent, null or empty list so, after the ARN shape and
/// account checks and before the IAM decision, a bad table segment, the
/// region and the table lookup. On a stream ARN it answers an empty list so
/// after the IAM decision and the table segment, label and region checks,
/// and an absent or null list with [`null_tag_list`] (measured 2026-12-24).
#[must_use]
pub fn empty_tag_list(untag: bool) -> DynamoDbError {
    let what = if untag { "Tag Key" } else { "Tag" };
    DynamoDbError::ValidationException(format!("Atleast one {what} needs to be provided as Input."))
}

/// The refusal of a tag operation on a stream ARN whose `Tags` or `TagKeys` is
/// absent or null. The service answers it after the IAM decision and ahead of
/// the table segment, label and region checks (measured 2026-12-24).
#[must_use]
pub fn null_tag_list(untag: bool) -> DynamoDbError {
    let member = if untag { "tagKeys" } else { "tags" };
    DynamoDbError::ValidationException(crate::error::validation_errors_detected(&[format!(
        "Value null at '{member}' failed to satisfy constraint: Member must not be null"
    )]))
}

/// Whether the `Tags` or `TagKeys` member of `input` is absent, null or an
/// empty array. Another JSON type is left to the request parse.
#[must_use]
pub fn tag_list_is_empty(input: &serde_json::Value, untag: bool) -> bool {
    tag_list_is_null(input, untag)
        || matches!(tag_list(input, untag), Some(serde_json::Value::Array(list)) if list.is_empty())
}

/// Whether the `Tags` or `TagKeys` member of `input` is absent or null.
#[must_use]
pub fn tag_list_is_null(input: &serde_json::Value, untag: bool) -> bool {
    matches!(tag_list(input, untag), None | Some(serde_json::Value::Null))
}

fn tag_list(input: &serde_json::Value, untag: bool) -> Option<&serde_json::Value> {
    input.get(if untag { "TagKeys" } else { "Tags" })
}

#[cfg(test)]
mod empty_list_tests {
    use super::{empty_tag_list, null_tag_list, tag_list_is_empty, tag_list_is_null};
    use crate::error::DynamoDbError;
    use serde_json::json;

    fn message(e: DynamoDbError) -> String {
        match e {
            DynamoDbError::ValidationException(m) => m,
            other => panic!("{other:?}"),
        }
    }

    /// The texts measured on 2026-12-24, "Atleast" as one word.
    #[test]
    fn the_refusals_carry_the_service_texts() {
        assert_eq!(
            message(empty_tag_list(false)),
            "Atleast one Tag needs to be provided as Input."
        );
        assert_eq!(
            message(empty_tag_list(true)),
            "Atleast one Tag Key needs to be provided as Input."
        );
        assert_eq!(
            message(null_tag_list(false)),
            "1 validation error detected: Value null at 'tags' failed to satisfy constraint: \
             Member must not be null"
        );
        assert_eq!(
            message(null_tag_list(true)),
            "1 validation error detected: Value null at 'tagKeys' failed to satisfy constraint: \
             Member must not be null"
        );
    }

    #[test]
    fn absent_null_and_empty_lists_hold_nothing() {
        for (untag, member) in [(false, "Tags"), (true, "TagKeys")] {
            assert!(tag_list_is_empty(&json!({}), untag));
            assert!(tag_list_is_empty(&json!({ member: null }), untag));
            assert!(tag_list_is_empty(&json!({ member: [] }), untag));
            assert!(!tag_list_is_empty(&json!({ member: ["k"] }), untag));
            // Another JSON type is the parse's to refuse.
            assert!(!tag_list_is_empty(&json!({ member: {} }), untag));
            assert!(!tag_list_is_empty(&json!({ member: "k" }), untag));
        }
        for (untag, member) in [(false, "Tags"), (true, "TagKeys")] {
            assert!(tag_list_is_null(&json!({}), untag));
            assert!(tag_list_is_null(&json!({ member: null }), untag));
            assert!(!tag_list_is_null(&json!({ member: [] }), untag));
            assert!(!tag_list_is_null(&json!({ member: "k" }), untag));
        }
        // Each operation reads its own member.
        assert!(tag_list_is_empty(&json!({"TagKeys": ["k"]}), false));
        assert!(tag_list_is_empty(
            &json!({"Tags": [{"Key": "k", "Value": "v"}]}),
            true
        ));
    }
}

#[cfg(test)]
mod tests;
