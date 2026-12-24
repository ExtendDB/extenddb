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
//! member in an attribute value, a null table entry or list element, a
//! `ConsistentRead` string) are quoted as JSON here, and so are bodies the
//! service refuses before this fault (a wrong JSON type, a duplicate key, an
//! empty list). Revisit with the object dump of the PartiQL echo writer.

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

/// Accepts the padding left out, and refuses nonzero trailing bits as the
/// service does.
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
        if i == 1 && operation != "BatchWriteItem" {
            continue;
        }
        if let Some(text) = input.get(member).and_then(Value::as_str)
            && !values.contains(&text)
        {
            faults.push((text, location, clauses[i]));
        }
    }
    DynamoDbError::ValidationException(validation_errors(&faults))
}

fn quote(operation: &str, items: &Map<String, Value>) -> String {
    let writes = operation != "BatchGetItem";
    let quoted = items.iter().map(|(table, value)| {
        let value = match value {
            Value::Array(requests) if writes => {
                Value::Array(requests.iter().map(write_request).collect())
            }
            Value::Object(entry) if !writes => get_entry(entry),
            other => other.clone(),
        };
        (table.clone(), value)
    });
    Value::Object(quoted.collect()).to_string()
}

fn get_entry(entry: &Map<String, Value>) -> Value {
    let mut out = known(entry, &GET);
    if let Some(Value::Array(keys)) = out.get_mut("Keys") {
        keys.iter_mut().for_each(canonical_map);
    }
    Value::Object(out)
}

fn write_request(request: &Value) -> Value {
    let Value::Object(members) = request else {
        return request.clone();
    };
    let mut out = known(members, &WRITE);
    for (name, inner) in [("DeleteRequest", "Key"), ("PutRequest", "Item")] {
        if let Some(Value::Object(body)) = out.get(name) {
            let mut body = known(body, &[inner]);
            body.values_mut().for_each(canonical_map);
            out.insert(name.to_owned(), Value::Object(body));
        }
    }
    Value::Object(out)
}

/// The members of `from` that the service reads, in name order, without
/// nulls.
fn known(from: &Map<String, Value>, names: &[&str]) -> Map<String, Value> {
    names
        .iter()
        .filter_map(|name| Some(((*name).to_owned(), from.get(*name)?.clone())))
        .filter(|(_, member)| !member.is_null())
        .collect()
}

/// Write each `B` in the attribute values of `map` as padded base64.
fn canonical_map(map: &mut Value) {
    if let Value::Object(attributes) = map {
        attributes.values_mut().for_each(canonical);
    }
}

fn canonical(attribute: &mut Value) {
    let Value::Object(members) = attribute else {
        return;
    };
    for (tag, value) in members.iter_mut() {
        match (tag.as_str(), value) {
            ("B", Value::String(text)) => pad(text),
            ("BS", Value::Array(texts)) => {
                for text in texts {
                    if let Value::String(text) = text {
                        pad(text);
                    }
                }
            }
            ("L", Value::Array(list)) => list.iter_mut().for_each(canonical),
            ("M", map) => canonical_map(map),
            _ => {}
        }
    }
}

/// Re-encode `text` with its padding when it decodes, and keep it otherwise.
fn pad(text: &mut String) {
    if let Ok(bytes) = LENIENT.decode(text.as_bytes()) {
        *text = base64::engine::general_purpose::STANDARD.encode(bytes);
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
    /// key, a set, a list and a map. A value that does not decode, and a
    /// padded one, stay as sent.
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
