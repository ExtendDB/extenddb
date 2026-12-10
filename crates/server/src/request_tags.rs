// SPDX-License-Identifier: Apache-2.0

//! The tag condition keys a `DynamoDB` request populates.
//!
//! Three operations carry a tag set, and the AWS service authorization
//! reference (`dynamodb` v1.5) lists the condition keys each one populates:
//!
//! | operation | `aws:RequestTag/${TagKey}` | `aws:TagKeys` |
//! |---|---|---|
//! | `TagResource` | yes, from `Tags` | yes, from the `Tags` keys |
//! | `CreateTable` | yes, from `Tags` | yes, from the `Tags` keys |
//! | `UntagResource` | no | yes, from `TagKeys` |
//!
//! `UntagResource` names keys and no values, so it populates `aws:TagKeys`
//! alone; a statement on `aws:RequestTag/<key>` reads the key as absent for it.
//! Every other operation populates neither, including `ListTagsOfResource`,
//! which the reference gives no tag condition key.

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::validation::{validate_tag_keys, validate_tags_member};
use serde_json::Value;

/// The tag condition keys `operation` populates from `input`.
///
/// Returns `(request_tags, request_tag_keys)`: the tags for
/// `aws:RequestTag/<key>` and the tag keys for `aws:TagKeys`. Either is `None`
/// when the operation does not populate that key, which leaves it absent in
/// policy evaluation.
///
/// A duplicated tag key takes the LAST value in the request. `TagResource`
/// stores that value on SQLite, PostgreSQL and MongoDB: `tag_resource` walks the
/// tag list in request order and upserts each key, so the last occurrence wins
/// (Cassandra writes one `INSERT` per tag, and the order of two writes to one key
/// was not checked). Reading the request the same way keeps authorization and
/// `TagResource` on one value. `CreateTable` inserts its tags with a plain
/// `INSERT` on SQLite and PostgreSQL, so a repeated key aborts the request with
/// a server error before anything is stored, and the value authorization reads
/// is never written. The hosted service refuses a repeated key on both
/// operations with `ValidationException` (measured 2026-10-27).
///
/// `Tags` is read as the engine reads it, as a `Vec<Tag>`. serde accepts a tag
/// as an object (`{"Key": "k", "Value": "v"}`) and as a two-element array
/// (`["k", "v"]`), and the engine stores both, so both populate the keys. A
/// `Tags` value that does not parse as `Vec<Tag>` (an entry without a `Key` or
/// a `Value`, a non-string member, a wrong-length array) populates neither key:
/// the engine answers it with a `SerializationException` before it writes
/// anything.
pub(crate) fn tag_condition_keys(
    operation: &str,
    input: &Value,
) -> (Option<HashMap<String, String>>, Option<Vec<String>>) {
    match operation {
        "TagResource" | "CreateTable" => {
            let Some(raw) = input.get("Tags") else {
                return (None, None);
            };
            // The type the engine deserializes `Tags` into, so both readers
            // accept the same shapes. Reading through the reference leaves the
            // array in `input` uncopied.
            let Ok(tags) = <Vec<extenddb_core::types::Tag> as serde::Deserialize>::deserialize(raw)
            else {
                return (None, None);
            };
            let mut values: HashMap<String, String> = HashMap::with_capacity(tags.len());
            let mut keys: Vec<String> = Vec::with_capacity(tags.len());
            for tag in tags {
                keys.push(tag.key.clone());
                values.insert(tag.key, tag.value);
            }
            (Some(values), Some(keys))
        }
        "UntagResource" => {
            let Some(list) = input.get("TagKeys").and_then(Value::as_array) else {
                return (None, None);
            };
            let keys: Vec<String> = list
                .iter()
                .filter_map(|k| k.as_str().map(ToOwned::to_owned))
                .collect();
            (None, Some(keys))
        }
        _ => (None, None),
    }
}

/// The tag keys and values of a `TagResource` or `UntagResource` request,
/// checked with the engine's rules. A `Tags` or `TagKeys` member that does not
/// parse is left to the engine, which reports it after authorization.
///
/// # Errors
///
/// `ValidationException` for the first key or value outside the grammar.
pub(crate) fn validate_request_tags(operation: &str, input: &Value) -> Result<(), DynamoDbError> {
    use serde::Deserialize;
    match operation {
        "TagResource" => validate_tags_member(input),
        "UntagResource" => match input.get("TagKeys").map(Vec::<String>::deserialize) {
            Some(Ok(keys)) => validate_tag_keys(&keys),
            _ => Ok(()),
        },
        _ => Ok(()),
    }
}

/// The checks `table_name_gate` makes on a tag operation's `ResourceArn`
/// before the catalog is read: first the 1600-byte size, which the service
/// answers before the account check on every resource kind (measured
/// 2026-12-09), then [`crate::arn_gate::check_tag_resource_arn`], with the tag
/// checks it makes for a table ARN whose table segment fails the pattern.
///
/// A stream ARN passes the second step when the engine is to answer it after
/// the cross-account refusal and the IAM decision: on `TagResource` and
/// `UntagResource`, a stream ARN in `account_id` (the caller's account) or
/// one whose length bounds fail, and on `ListTagsOfResource` a stream ARN
/// over its length bound. The service gives a principal denied `TagResource`
/// or `UntagResource` the IAM `AccessDeniedException` for a stream ARN in the
/// caller's account with a table segment outside the pattern or U+0000 in
/// its label, and an allowed one `Invalid StreamArn` (measured 2026-12-10,
/// 8 requests each). The engine makes that check and the bounds check.
///
/// # Errors
///
/// `ValidationException` from the size, ARN or tag checks.
pub(crate) fn check_tag_resource_arn(
    operation: &str,
    input: &Value,
    arn: &str,
    account_id: &str,
) -> Result<(), DynamoDbError> {
    extenddb_core::validation::check_tag_resource_arn_size(arn)?;
    if answered_after_the_iam_decision(operation, input, arn, account_id) {
        return Ok(());
    }
    crate::arn_gate::check_tag_resource_arn(arn, || validate_request_tags(operation, input))
}

/// True when `arn` is a stream ARN that the engine answers after the IAM
/// decision (see [`check_tag_resource_arn`]). A member that does not parse is
/// left to the engine.
fn answered_after_the_iam_decision(
    operation: &str,
    input: &Value,
    arn: &str,
    account_id: &str,
) -> bool {
    use extenddb_core::validation::{
        check_stream_arn_length, check_stream_tag_key_lengths, check_stream_tag_lengths,
        is_stream_tag_arn,
    };
    use serde::Deserialize;
    if !is_stream_tag_arn(arn) {
        return false;
    }
    let in_account = extenddb_core::arn::fields(arn).is_some_and(|f| f.account == account_id);
    match operation {
        "TagResource" => {
            in_account
                || input
                    .get("Tags")
                    .map(Vec::<extenddb_core::types::Tag>::deserialize)
                    .is_some_and(|tags| {
                        tags.is_ok_and(|t| check_stream_tag_lengths(arn, &t).is_err())
                    })
        }
        "UntagResource" => {
            in_account
                || input
                    .get("TagKeys")
                    .map(Vec::<String>::deserialize)
                    .is_some_and(|keys| {
                        keys.is_ok_and(|k| check_stream_tag_key_lengths(arn, &k).is_err())
                    })
        }
        "ListTagsOfResource" => check_stream_arn_length(arn).is_err(),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn tag_resource_populates_both_keys() {
        let (tags, keys) = tag_condition_keys(
            "TagResource",
            &json!({"ResourceArn": "arn", "Tags": [{"Key": "env", "Value": "prod"}]}),
        );
        assert_eq!(
            tags.expect("TagResource carries tag values").get("env"),
            Some(&"prod".to_owned())
        );
        assert_eq!(keys.expect("TagResource names tag keys"), vec!["env"]);
    }

    #[test]
    fn create_table_populates_both_keys() {
        let (tags, keys) = tag_condition_keys(
            "CreateTable",
            &json!({"TableName": "t", "Tags": [{"Key": "env", "Value": "prod"}]}),
        );
        assert_eq!(
            tags.expect("CreateTable with Tags carries tag values")
                .get("env"),
            Some(&"prod".to_owned())
        );
        assert_eq!(keys.expect("CreateTable with Tags names keys"), vec!["env"]);
    }

    #[test]
    fn create_table_without_tags_populates_neither_key() {
        let out = tag_condition_keys("CreateTable", &json!({"TableName": "t"}));
        assert!(
            out.0.is_none() && out.1.is_none(),
            "CreateTable with no Tags leaves both keys absent"
        );
    }

    #[test]
    fn untag_resource_populates_tag_keys_only() {
        let (tags, keys) = tag_condition_keys(
            "UntagResource",
            &json!({"ResourceArn": "arn", "TagKeys": ["env", "owner"]}),
        );
        assert!(
            tags.is_none(),
            "UntagResource names no tag value, so aws:RequestTag stays absent"
        );
        assert_eq!(
            keys.expect("UntagResource names keys"),
            vec!["env", "owner"]
        );
    }

    #[test]
    fn list_tags_of_resource_populates_neither_key() {
        // The body carries the tag fields of the operations that populate the
        // keys, so an arm that read them for ListTagsOfResource would show here.
        let out = tag_condition_keys(
            "ListTagsOfResource",
            &json!({
                "ResourceArn": "arn",
                "Tags": [{"Key": "env", "Value": "prod"}],
                "TagKeys": ["env"]
            }),
        );
        assert!(out.0.is_none() && out.1.is_none());
    }

    #[test]
    fn unrelated_operation_populates_neither_key() {
        let out = tag_condition_keys(
            "PutItem",
            &json!({"TableName": "t", "Tags": [{"Key": "env", "Value": "prod"}]}),
        );
        assert!(
            out.0.is_none() && out.1.is_none(),
            "an operation the reference gives no tag condition key populates neither, \
             whatever the body carries"
        );
    }

    #[test]
    fn duplicate_tag_key_takes_the_last_value_and_keeps_both_keys() {
        let (tags, keys) = tag_condition_keys(
            "TagResource",
            &json!({"Tags": [{"Key": "env", "Value": "dev"}, {"Key": "env", "Value": "prod"}]}),
        );
        assert_eq!(
            tags.expect("tags present").get("env"),
            Some(&"prod".to_owned()),
            "the last occurrence is the value the upsert stores"
        );
        assert_eq!(
            keys.expect("keys present"),
            vec!["env", "env"],
            "aws:TagKeys keeps the keys the request named"
        );
    }

    #[test]
    fn case_variant_keys_are_separate_entries() {
        let (tags, keys) = tag_condition_keys(
            "TagResource",
            &json!({"Tags": [{"Key": "Env", "Value": "a"}, {"Key": "env", "Value": "b"}]}),
        );
        let tags = tags.expect("tags present");
        assert_eq!(tags.get("Env"), Some(&"a".to_owned()));
        assert_eq!(tags.get("env"), Some(&"b".to_owned()));
        assert_eq!(keys.expect("keys present"), vec!["Env", "env"]);
    }

    #[test]
    fn empty_tag_value_is_kept() {
        let (tags, _) = tag_condition_keys(
            "TagResource",
            &json!({"Tags": [{"Key": "env", "Value": ""}]}),
        );
        assert_eq!(
            tags.expect("tags present").get("env"),
            Some(&String::new()),
            "the empty tag value is a value, not an absent key"
        );
    }

    #[test]
    fn array_form_tag_populates_both_keys() {
        // serde reads a two-element array as a Tag, and the engine stores it, so
        // authorization has to read it too. A Deny on either key must apply.
        for operation in ["TagResource", "CreateTable"] {
            let (tags, keys) = tag_condition_keys(operation, &json!({"Tags": [["secret", "x"]]}));
            assert_eq!(
                tags.expect("an array-form tag carries a value")
                    .get("secret"),
                Some(&"x".to_owned()),
                "{operation}: aws:RequestTag/secret reads the array-form value"
            );
            assert_eq!(
                keys.expect("an array-form tag names a key"),
                vec!["secret"],
                "{operation}: aws:TagKeys lists the array-form key"
            );
        }
    }

    #[test]
    fn array_and_object_entries_in_one_list_both_count() {
        let (tags, keys) = tag_condition_keys(
            "TagResource",
            &json!({"Tags": [{"Key": "colour", "Value": "red"}, ["secret", "x"]]}),
        );
        let tags = tags.expect("tags present");
        assert_eq!(tags.get("colour"), Some(&"red".to_owned()));
        assert_eq!(tags.get("secret"), Some(&"x".to_owned()));
        assert_eq!(keys.expect("keys present"), vec!["colour", "secret"]);
    }

    #[test]
    fn malformed_tag_entry_populates_neither_key() {
        // The engine answers each of these with a SerializationException before
        // it writes anything, so there is no tag for a condition to read. The
        // valid entry beside the malformed one does not populate the keys either:
        // the whole list is refused.
        let valid = json!({"Key": "env", "Value": "prod"});
        for bad in [
            json!({"Value": "prod"}),
            json!({"Key": "env"}),
            json!({"Key": "env", "Value": null}),
            json!({"Key": 7, "Value": "prod"}),
            json!({"Key": "env", "Value": 7}),
            json!(["env"]),
            json!(["env", "prod", "extra"]),
            json!("env"),
            json!(null),
        ] {
            for operation in ["TagResource", "CreateTable"] {
                let out =
                    tag_condition_keys(operation, &json!({"Tags": [valid.clone(), bad.clone()]}));
                assert!(
                    out.0.is_none() && out.1.is_none(),
                    "{operation} with {bad} populated a key"
                );
            }
        }
    }

    #[test]
    fn empty_tag_list_yields_an_empty_set() {
        // RequestContext::build turns an empty set into an absent key; this
        // function reports what the request carried.
        let (tags, keys) = tag_condition_keys("TagResource", &json!({"Tags": []}));
        assert!(tags.expect("an empty object, not None").is_empty());
        assert!(keys.expect("an empty list, not None").is_empty());
    }

    #[test]
    fn non_array_tags_field_populates_neither_key() {
        let out = tag_condition_keys("TagResource", &json!({"Tags": "env=prod"}));
        assert!(out.0.is_none() && out.1.is_none());
    }

    #[test]
    fn non_string_tag_key_in_untag_resource_is_skipped() {
        let (_, keys) = tag_condition_keys("UntagResource", &json!({"TagKeys": [7, "env"]}));
        assert_eq!(keys.expect("keys present"), vec!["env"]);
    }

    /// For a body the engine stores, authorization reads the same tags in the
    /// same order, whichever shape the body uses. A `Tags` value the engine
    /// refuses populates neither key.
    #[test]
    fn authorization_reads_the_tags_the_engine_stores() {
        use extenddb_core::types::{CreateTableInput, Tag, TagResourceInput};

        let check =
            |operation: &str, body: &Value, stored: Result<Option<Vec<Tag>>, serde_json::Error>| {
                let (values, keys) = tag_condition_keys(operation, body);
                match stored {
                    Ok(Some(tags)) => {
                        let named: Vec<String> = tags.iter().map(|t| t.key.clone()).collect();
                        let last: HashMap<String, String> =
                            tags.into_iter().map(|t| (t.key, t.value)).collect();
                        assert_eq!(keys, Some(named), "{operation} keys for {body}");
                        assert_eq!(values, Some(last), "{operation} values for {body}");
                    }
                    Ok(None) | Err(_) => assert!(
                        values.is_none() && keys.is_none(),
                        "{operation} populated a key for {body}"
                    ),
                }
            };
        let create_table = json!({
            "TableName": "t",
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        });
        for tags in [
            json!([{"Key": "a", "Value": "1"}]),
            json!([["a", "1"]]),
            json!([{"Key": "a", "Value": "1"}, ["b", "2"], ["a", "3"]]),
            json!([{"Key": "a", "Value": "1", "Extra": true}]),
            json!([]),
            json!([{"Key": "a"}]),
            json!([["a"]]),
            json!([["a", "1", "2"]]),
            json!(["a"]),
            json!("a"),
            json!(null),
        ] {
            let body = json!({"ResourceArn": "arn", "Tags": tags});
            let stored = serde_json::from_value::<TagResourceInput>(body.clone());
            check("TagResource", &body, stored.map(|input| Some(input.tags)));

            let mut body = create_table.clone();
            body["Tags"] = tags;
            let stored = serde_json::from_value::<CreateTableInput>(body.clone());
            check("CreateTable", &body, stored.map(|input| input.tags));
        }
    }

    /// `UntagResource` names keys only. For a body the engine accepts,
    /// authorization reads the same keys. For a body it refuses, which removes
    /// nothing, authorization still reads the string elements, so a neighbour
    /// that is not a string cannot hide a key from a Deny.
    #[test]
    fn authorization_reads_the_keys_the_engine_removes() {
        use extenddb_core::types::UntagResourceInput;

        for tag_keys in [
            json!(["a", "b"]),
            json!([]),
            json!(["a", 7]),
            json!([null, "a"]),
            json!([["a"]]),
            json!("a"),
            json!(null),
        ] {
            let body = json!({"ResourceArn": "arn", "TagKeys": tag_keys});
            let (_, keys) = tag_condition_keys("UntagResource", &body);
            let named: Vec<String> =
                match serde_json::from_value::<UntagResourceInput>(body.clone()) {
                    Ok(input) => input.tag_keys,
                    Err(_) => tag_keys
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|k| k.as_str().map(ToOwned::to_owned))
                        .collect(),
                };
            assert_eq!(
                keys.unwrap_or_default(),
                named,
                "UntagResource keys for {body}"
            );
        }
    }

    #[test]
    fn aws_prefixed_and_long_tag_keys_are_carried_verbatim() {
        let long = "k".repeat(128);
        let (tags, keys) = tag_condition_keys(
            "TagResource",
            &json!({"Tags": [
                {"Key": "aws:cloudformation:stack-name", "Value": "s"},
                {"Key": long, "Value": "v"}
            ]}),
        );
        let tags = tags.expect("tags present");
        assert_eq!(
            tags.get("aws:cloudformation:stack-name"),
            Some(&"s".to_owned())
        );
        assert_eq!(tags.get(&long), Some(&"v".to_owned()));
        assert_eq!(keys.expect("keys present").len(), 2);
    }

    /// The gate's answer for a tag operation on `arn` with `input`, `None` when
    /// it passes the request on.
    fn gate(operation: &str, input: &Value) -> Option<String> {
        let arn = input["ResourceArn"].as_str().expect("ResourceArn");
        match check_tag_resource_arn(operation, input, arn, "123456789012") {
            Ok(()) => None,
            Err(DynamoDbError::ValidationException(m)) => Some(m),
            Err(other) => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn a_bad_stream_arn_in_the_callers_account_is_left_to_the_engine_on_tag_and_untag() {
        let own = "arn:aws:dynamodb:us-east-1:123456789012:table/t/stream/2026-12-10T00:00:00.000";
        let invalid = Some("Invalid StreamArn".to_owned());
        for arn in [
            own.replace("table/t/", "table/bad!x/"),
            format!("{own}\u{0}"),
        ] {
            let other = arn.replace(":123456789012:", ":111122223333:");
            let tag = |arn: &str, key: &str| {
                gate(
                    "TagResource",
                    &json!({"ResourceArn": arn, "Tags": [{"Key": key, "Value": "v"}]}),
                )
            };
            let untag = |arn: &str, key: &str| {
                gate(
                    "UntagResource",
                    &json!({"ResourceArn": arn, "TagKeys": [key]}),
                )
            };
            let list = |arn: &str| gate("ListTagsOfResource", &json!({"ResourceArn": arn}));
            let long = "k".repeat(129);
            assert_eq!(tag(&arn, "k"), None, "{arn:?}");
            assert_eq!(untag(&arn, "k"), None, "{arn:?}");
            assert_eq!(list(&arn), invalid, "{arn:?}");
            assert_eq!(tag(&other, "k"), invalid, "{other:?}");
            assert_eq!(untag(&other, "k"), invalid, "{other:?}");
            assert_eq!(list(&other), invalid, "{other:?}");
            // Over a length bound, the cross-account refusal answers first.
            assert_eq!(tag(&other, &long), None, "{other:?}");
            assert_eq!(untag(&other, &long), None, "{other:?}");
        }
    }

    #[test]
    fn list_tags_of_resource_leaves_a_stream_arn_over_its_bound_to_the_engine() {
        let base = "arn:aws:dynamodb:us-east-1:123456789012:table/bad!x/stream/";
        let fits = format!("{base}{}", "x".repeat(1283 - base.len()));
        let over = format!("{fits}x");
        let list = |arn: &str| gate("ListTagsOfResource", &json!({"ResourceArn": arn}));
        assert_eq!(list(&fits).as_deref(), Some("Invalid StreamArn"));
        assert_eq!(list(&over), None);
        let other = over.replace(":123456789012:", ":111122223333:");
        assert_eq!(list(&other), None);
        let huge = format!("{base}{}", "x".repeat(1600));
        assert!(list(&huge).is_some_and(|m| m.contains("ARNs must be at most 1600")));
    }
}
