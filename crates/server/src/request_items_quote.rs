// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The refusal of a `BatchGetItem` or `BatchWriteItem` `RequestItems` key that
//! `table_name_gate` turns away. The service quotes the whole `RequestItems`
//! value in it, and lists the enum faults of the same request after it
//! (measured 2026-12-24 in us-east-1, two sends per row).
//!
//! The value is compact JSON. Each table entry holds only the members its
//! operation reads, in name order, and no null member. A `WriteRequest` holds
//! `DeleteRequest` with only `Key`, then `PutRequest` with only `Item`. A `B`
//! value is written as padded base64. The enum faults follow the key fault:
//! `ReturnConsumedCapacity` (both operations), then `ReturnItemCollectionMetrics`
//! (`BatchWriteItem` only), each when it is a string outside its values.
//!
//! shortcut: the keys of the map and the attributes of an item keep the
//! request's order, because the service changes both from one send to the
//! next. Shapes the service answers with a Java object dump (a null or unknown
//! member in an attribute value, a null in `Keys`, an item, `M` or
//! `ExpressionAttributeNames`, a `BOOL` string, a null table entry or list
//! element, a `ConsistentRead` string) are quoted as JSON here (#2761), and so
//! are bodies the service refuses before this fault (a wrong JSON type, a
//! duplicate key, an empty list, a base64 value that does not decode, #2762).
//! Revisit with the object dump of the PartiQL echo writer.

use base64::Engine as _;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use extenddb_core::error::{DynamoDbError, validation_errors};
use serde_json::{Map, Value};

const GET: [&str; 5] = [
    "AttributesToGet",
    "ConsistentRead",
    "ExpressionAttributeNames",
    "Keys",
    "ProjectionExpression",
];
const WRITE: [&str; 2] = ["DeleteRequest", "PutRequest"];
const CAPACITY: [&str; 3] = ["INDEXES", "TOTAL", "NONE"];
const METRICS: [&str; 2] = ["SIZE", "NONE"];

/// Accepts the padding left out. The service refuses a value that does not
/// decode, or that has nonzero trailing bits, with a `SerializationException`
/// ahead of this fault (#2762), so ExtendDB quotes such a value as sent.
const LENIENT: GeneralPurpose = GeneralPurpose::new(
    &base64::alphabet::STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// The refusal of `operation` for the key fault `constraint`, with the whole
/// `RequestItems` value of `input` quoted and the enum faults listed after it.
pub(crate) fn refusal(
    operation: &str,
    input: &Value,
    items: &Map<String, Value>,
    constraint: &str,
) -> DynamoDbError {
    let whole = quote(operation, items);
    let mut faults = vec![(whole.as_str(), "requestItems", constraint)];
    faults.extend(enum_faults(input, operation == "BatchWriteItem"));
    DynamoDbError::ValidationException(validation_errors(&faults))
}

/// The enum faults of `input`: `ReturnConsumedCapacity`, then with `metrics`
/// `ReturnItemCollectionMetrics`, each when it is a string outside its values.
pub(crate) fn enum_faults(input: &Value, metrics: bool) -> Vec<(&str, &'static str, &'static str)> {
    let mut faults = Vec::new();
    let enums = [
        (
            "ReturnConsumedCapacity",
            "returnConsumedCapacity",
            &CAPACITY[..],
        ),
        (
            "ReturnItemCollectionMetrics",
            "returnItemCollectionMetrics",
            &METRICS[..],
        ),
    ];
    let clauses = [
        "Member must satisfy enum value set: [INDEXES, TOTAL, NONE]",
        "Member must satisfy enum value set: [SIZE, NONE]",
    ];
    for (i, (member, location, values)) in enums.into_iter().enumerate() {
        if i == 1 && !metrics {
            continue;
        }
        if let Some(text) = input.get(member).and_then(Value::as_str)
            && !values.contains(&text)
        {
            faults.push((text, location, clauses[i]));
        }
    }
    faults
}

/// The quoted value, written straight from the request's own values, so no
/// member of the item trees is cloned: one output buffer is all it adds.
fn quote(operation: &str, items: &Map<String, Value>) -> String {
    let writes = operation != "BatchGetItem";
    let mut out = vec![b'{'];
    for (i, (table, value)) in items.iter().enumerate() {
        comma(&mut out, i);
        raw(&mut out, table);
        out.push(b':');
        match value {
            Value::Array(requests) if writes => {
                out.push(b'[');
                for (i, request) in requests.iter().enumerate() {
                    comma(&mut out, i);
                    write_request(&mut out, request);
                }
                out.push(b']');
            }
            Value::Object(entry) if !writes => get_entry(&mut out, entry),
            other => raw(&mut out, other),
        }
    }
    out.push(b'}');
    String::from_utf8(out).expect("serde_json writes UTF-8")
}

fn comma(out: &mut Vec<u8>, index: usize) {
    if index > 0 {
        out.push(b',');
    }
}

fn raw(out: &mut Vec<u8>, value: &(impl serde::Serialize + ?Sized)) {
    serde_json::to_writer(&mut *out, value).expect("a JSON value serializes");
}

/// The members of `from` that the service reads, in the order of `names`,
/// without nulls.
fn known<'a>(
    from: &'a Map<String, Value>,
    names: &'a [&'a str],
) -> impl Iterator<Item = (&'a str, &'a Value)> {
    names
        .iter()
        .filter_map(|name| Some((*name, from.get(*name)?)))
        .filter(|(_, member)| !member.is_null())
}

fn get_entry(out: &mut Vec<u8>, entry: &Map<String, Value>) {
    out.push(b'{');
    for (i, (name, member)) in known(entry, &GET).enumerate() {
        comma(out, i);
        raw(out, name);
        out.push(b':');
        match member {
            Value::Array(keys) if name == "Keys" => {
                out.push(b'[');
                for (i, key) in keys.iter().enumerate() {
                    comma(out, i);
                    attributes(out, key);
                }
                out.push(b']');
            }
            other => raw(out, other),
        }
    }
    out.push(b'}');
}

fn write_request(out: &mut Vec<u8>, request: &Value) {
    let Value::Object(members) = request else {
        return raw(out, request);
    };
    out.push(b'{');
    for (i, (name, member)) in known(members, &WRITE).enumerate() {
        comma(out, i);
        raw(out, name);
        out.push(b':');
        let Value::Object(body) = member else {
            raw(out, member);
            continue;
        };
        let inner = if name == "PutRequest" { "Item" } else { "Key" };
        out.push(b'{');
        for (i, (name, value)) in known(body, &[inner]).enumerate() {
            comma(out, i);
            raw(out, name);
            out.push(b':');
            attributes(out, value);
        }
        out.push(b'}');
    }
    out.push(b'}');
}

/// Write a map of attribute values, each `B` as padded base64.
fn attributes(out: &mut Vec<u8>, map: &Value) {
    let Value::Object(map) = map else {
        return raw(out, map);
    };
    out.push(b'{');
    for (i, (name, value)) in map.iter().enumerate() {
        comma(out, i);
        raw(out, name);
        out.push(b':');
        attribute(out, value);
    }
    out.push(b'}');
}

fn attribute(out: &mut Vec<u8>, value: &Value) {
    let Value::Object(members) = value else {
        return raw(out, value);
    };
    out.push(b'{');
    for (i, (tag, member)) in members.iter().enumerate() {
        comma(out, i);
        raw(out, tag);
        out.push(b':');
        match (tag.as_str(), member) {
            ("B", Value::String(text)) => padded(out, text),
            ("BS", Value::Array(texts)) => {
                out.push(b'[');
                for (i, text) in texts.iter().enumerate() {
                    comma(out, i);
                    match text {
                        Value::String(text) => padded(out, text),
                        other => raw(out, other),
                    }
                }
                out.push(b']');
            }
            ("L", Value::Array(list)) => {
                out.push(b'[');
                for (i, element) in list.iter().enumerate() {
                    comma(out, i);
                    attribute(out, element);
                }
                out.push(b']');
            }
            ("M", map) => attributes(out, map),
            (_, other) => raw(out, other),
        }
    }
    out.push(b'}');
}

/// Write `text` with its padding when it decodes, and as sent otherwise.
fn padded(out: &mut Vec<u8>, text: &str) {
    match LENIENT.decode(text.as_bytes()) {
        Ok(bytes) => raw(
            out,
            &base64::engine::general_purpose::STANDARD.encode(bytes),
        ),
        Err(_) => raw(out, text),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const KEYS: &str = "Map keys must satisfy constraint: [Member must have length less than or equal to 255, Member must have length greater than or equal to 3, Member must satisfy regular expression pattern: [a-zA-Z0-9_.-]+]";

    fn message(operation: &str, input: Value) -> String {
        let items = input["RequestItems"].as_object().unwrap().clone();
        match refusal(operation, &input, &items, KEYS) {
            DynamoDbError::ValidationException(message) => message,
            other => panic!("{other:?}"),
        }
    }

    fn quoted(operation: &str, items: Value) -> String {
        let m = message(operation, json!({ "RequestItems": items }));
        let from = "1 validation error detected: Value '".len();
        m[from..m.find("' at 'requestItems'").unwrap()].to_owned()
    }

    /// Measured 2026-12-24: members in name order, no null or unknown member
    /// at any level, JSON escapes, `AttributesToGet` in request order.
    #[test]
    fn a_get_entry_is_quoted_with_its_known_members_in_name_order() {
        let get = json!({ "bad name": {
            "ProjectionExpression": "pk", "Foo": 1, "AttributesToGet": ["b", "a"],
            "ConsistentRead": true, "ExpressionAttributeNames": { "#a": "pk" },
            "Keys": [{ "pk": { "S": "q\"\\/\u{1}é" } }],
        }});
        assert_eq!(
            quoted("BatchGetItem", get),
            r##"{"bad name":{"AttributesToGet":["b","a"],"ConsistentRead":true,"ExpressionAttributeNames":{"#a":"pk"},"Keys":[{"pk":{"S":"q\"\\/\u0001é"}}],"ProjectionExpression":"pk"}}"##
        );
        let nulls =
            json!({ "bad name": { "AttributesToGet": null, "Keys": [{ "pk": { "S": "a" } }] } });
        assert_eq!(
            quoted("BatchGetItem", nulls),
            r#"{"bad name":{"Keys":[{"pk":{"S":"a"}}]}}"#
        );
    }

    /// Measured 2026-12-24: a write request holds `DeleteRequest` with `Key`
    /// only, then `PutRequest` with `Item` only.
    #[test]
    fn a_write_request_is_quoted_with_its_known_members_at_every_level() {
        let item = json!({ "pk": { "S": "a" } });
        let write = json!({ "bad name": [
            { "PutRequest": { "Item": item, "Foo": 1 }, "Foo": 1, "DeleteRequest": null },
            { "PutRequest": { "Item": item, "Foo": null },
              "DeleteRequest": { "Key": { "pk": { "S": "b" } }, "Foo": 1, "Bar": null } },
        ]});
        assert_eq!(
            quoted("BatchWriteItem", write),
            r#"{"bad name":[{"PutRequest":{"Item":{"pk":{"S":"a"}}}},{"DeleteRequest":{"Key":{"pk":{"S":"b"}}},"PutRequest":{"Item":{"pk":{"S":"a"}}}}]}"#
        );
    }

    /// Measured 2026-12-24: the service writes a `B` with its padding, in a
    /// key, a set, a list and a map. A padded value stays as sent. A value
    /// that does not decode is ExtendDB's choice, not measured: the service
    /// refuses it with a `SerializationException` first (#2762).
    #[test]
    fn a_binary_value_is_quoted_with_its_padding() {
        let get = json!({ "bad name": { "Keys": [{ "pk": { "B": "AAE" } }] } });
        assert_eq!(
            quoted("BatchGetItem", get),
            r#"{"bad name":{"Keys":[{"pk":{"B":"AAE="}}]}}"#
        );
        let item = json!({ "pk": { "S": "a" }, "s": { "BS": ["AAE", "YQ"] },
            "l": { "L": [{ "B": "YQ" }] }, "m": { "M": { "k": { "B": "YQ" } } },
            "bad": { "B": "-_8" }, "ok": { "B": "YQ==" } });
        let write = json!({ "bad name": [{ "PutRequest": { "Item": item } }] });
        assert_eq!(
            quoted("BatchWriteItem", write),
            r#"{"bad name":[{"PutRequest":{"Item":{"pk":{"S":"a"},"s":{"BS":["AAE=","YQ=="]},"l":{"L":[{"B":"YQ=="}]},"m":{"M":{"k":{"B":"YQ=="}}},"bad":{"B":"-_8"},"ok":{"B":"YQ=="}}}}]}"#
        );
    }

    /// The service changes the order of the keys from one send to the next
    /// (measured 2026-12-24), so no order is measured. This pins ExtendDB's
    /// own choice: the request's order.
    #[test]
    fn the_keys_keep_the_requests_order() {
        let items = json!({ "zz": {}, "bad name": {} });
        assert_eq!(quoted("BatchGetItem", items), r#"{"zz":{},"bad name":{}}"#);
    }

    /// Measured 2026-12-24: the key fault comes first, then
    /// `ReturnConsumedCapacity`, then `ReturnItemCollectionMetrics` of a
    /// `BatchWriteItem`, whatever the order in the body. A null or valid
    /// value adds nothing, and `BatchGetItem` ignores the metrics member.
    #[test]
    fn enum_faults_follow_the_key_fault_in_the_services_order() {
        let items = json!({ "bad name": [{ "PutRequest": { "Item": { "pk": { "S": "a" } } } }] });
        let both = json!({ "RequestItems": items, "ReturnItemCollectionMetrics": "X\"Y",
            "ReturnConsumedCapacity": "total" });
        let m = message("BatchWriteItem", both.clone());
        assert!(
            m.starts_with("3 validation errors detected: Value '{"),
            "{m}"
        );
        assert!(m.contains("; Value 'total' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]; Value 'X\"Y' at 'returnItemCollectionMetrics' failed to satisfy constraint: Member must satisfy enum value set: [SIZE, NONE]"), "{m}");
        let m = message(
            "BatchGetItem",
            json!({ "RequestItems": { "bad name": {} },
            "ReturnItemCollectionMetrics": "X", "ReturnConsumedCapacity": null }),
        );
        assert!(m.starts_with("1 validation error detected: "), "{m}");
        let m = message(
            "BatchGetItem",
            json!({ "RequestItems": { "bad name": {} },
            "ReturnConsumedCapacity": "TOTAL" }),
        );
        assert!(m.starts_with("1 validation error detected: "), "{m}");
    }
}
