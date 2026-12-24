// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use serde::Deserialize;
use serde_json::{Value, json};

use super::{PlainValue, from_slice, from_str, option, option_object};

/// The key `serde_json` reserves for a raw value.
const RAW: &str = "$serde_json::private::RawValue";

#[test]
fn the_raw_value_key_is_an_ordinary_member() {
    // Rows: a JSON text and the tree it is. `Value`'s own reader reads the
    // first three as the text the string holds, or refuses them.
    let rows = [
        (format!(r#"{{"{RAW}":"x"}}"#), json!({ RAW: "x" })),
        (format!(r#"{{"{RAW}":1}}"#), json!({ RAW: 1 })),
        (
            format!(r#"{{"{RAW}":"{{\"Limit\":0}}"}}"#),
            json!({ RAW: "{\"Limit\":0}" }),
        ),
        (
            format!(r#"{{"Limit":{{"{RAW}":"0"}}}}"#),
            json!({ "Limit": { RAW: "0" } }),
        ),
        (
            r#"{"$serde_json::private::RawValue":"x"}"#.to_owned(),
            json!({ RAW: "x" }),
        ),
        (
            format!(r#"{{"m":{{"M":{{"{RAW}":{{"S":"y"}}}}}},"l":[{{"{RAW}":"[1]"}}]}}"#),
            json!({ "m": { "M": { RAW: { "S": "y" } } }, "l": [{ RAW: "[1]" }] }),
        ),
    ];
    for (text, tree) in &rows {
        assert_eq!(&from_str(text).unwrap(), tree, "{text}");
        assert_eq!(&from_slice(text.as_bytes()).unwrap(), tree, "{text}");
        // From a tree too, as `serde_json::from_value` reads one.
        let again = serde_json::from_value::<PlainValue>(tree.clone()).unwrap();
        assert_eq!(&again.0, tree, "{text}");
    }
    // The reader `PlainValue` replaces does read the key as a marker.
    assert!(serde_json::from_str::<Value>(&rows[0].0).is_err());
    assert_eq!(
        serde_json::from_str::<Value>(&rows[2].0).unwrap(),
        json!({ "Limit": 0 })
    );
}

#[test]
fn every_other_text_reads_as_value_reads_it() {
    // Each text is compared on its own, so an error in one does not hide the
    // others. The Ok rows hold a non-empty array, nested objects, a null in a
    // nested object and non-ASCII text, so a reader that reorders an array,
    // drops a character or a nested value differs from `Value`.
    let texts = [
        r#"{"a":1,"b":[true,null,-2,3.5,18446744073709551615,"x"],"c":{"d":"é","e":{"f":null}}}"#,
        r#"[1,[2,3],{"a":[4,{"b":null}]},"\u00e9\u4e2d😀"]"#,
        r#"{"k":"日本語","l":["é","ß"]}"#,
        "1e400",
        r#"[1e400]"#,
        r#"{"z":1,"a":2,"z":3}"#,
        "[]",
        "{}",
        r#""s""#,
        "-0",
        "1.0e-7",
        r#"{"a":"#,
        r#"{"a":1,}"#,
        r#"{"a":"\ud800"}"#,
        "[1] x",
        "",
    ];
    for text in texts {
        match (from_str(text), serde_json::from_str::<Value>(text)) {
            (Ok(plain), Ok(value)) => {
                assert_eq!(plain, value, "{text}");
                // Key order and a later duplicate are kept as `Value` keeps them.
                assert_eq!(plain.to_string(), value.to_string(), "{text}");
            }
            (Err(plain), Err(value)) => assert_eq!(plain.to_string(), value.to_string(), "{text}"),
            (plain, value) => panic!("{text}: {plain:?} against {value:?}"),
        }
    }
}

#[derive(Deserialize)]
struct Holder {
    #[serde(default, deserialize_with = "option")]
    value: Option<Value>,
    #[serde(default, deserialize_with = "option_object")]
    object: Option<serde_json::Map<String, Value>>,
}

#[test]
fn the_field_readers_read_the_key_as_a_member() {
    let body = json!({ "value": { RAW: "{\"Enabled\":true}" }, "object": { RAW: "x" } });
    let holder: Holder = serde_json::from_value(body).unwrap();
    assert_eq!(holder.value, Some(json!({ RAW: "{\"Enabled\":true}" })));
    assert_eq!(holder.object.unwrap().get(RAW), Some(&json!("x")));

    let empty: Holder = serde_json::from_value(json!({ "value": null, "object": null })).unwrap();
    assert_eq!((empty.value, empty.object), (None, None));
    let absent: Holder = serde_json::from_value(json!({})).unwrap();
    assert_eq!((absent.value, absent.object), (None, None));
    // A value that is not an object gets the type error `Map` gives.
    let refused = serde_json::from_value::<Holder>(json!({ "object": 1 })).err();
    assert_eq!(
        refused.map(|e| e.to_string()),
        Some("invalid type: integer `1`, expected a map".to_owned())
    );
}

/// An item with an attribute and a map member named [`RAW`], each one the
/// only member of its object where it can be: the service stores and returns
/// both (measured 2026-12-13, us-east-1, PutItem then GetItem, twice each).
fn raw_item() -> crate::types::Item {
    use crate::types::AttributeValue;
    let member =
        std::collections::BTreeMap::from([(RAW.to_owned(), AttributeValue::S("y".into()))]);
    crate::types::Item::from([
        ("pk".to_owned(), AttributeValue::S("p".into())),
        (RAW.to_owned(), AttributeValue::S("x".into())),
        ("m".to_owned(), AttributeValue::M(member.clone())),
        (
            "l".to_owned(),
            AttributeValue::L(vec![AttributeValue::M(member)]),
        ),
    ])
}

#[test]
fn an_item_with_the_raw_value_key_reads_back() {
    let item = raw_item();
    let text = serde_json::to_string(&item).unwrap();
    // From text, as a stored item is read, and from a tree, as a request is.
    assert_eq!(
        serde_json::from_str::<crate::types::Item>(&text).unwrap(),
        item
    );
    let tree = from_str(&text).unwrap();
    assert_eq!(
        serde_json::from_value::<crate::types::Item>(tree).unwrap(),
        item
    );
    // Through the backup data file format, whose lines the `AttributeValue`
    // reader reads.
    let (file, sums) = crate::backup_format::encode_data_file([item.clone()]).unwrap();
    let back = crate::backup_format::decode_data_file(&file, (&sums).into()).unwrap();
    assert_eq!(back, vec![item]);
}

#[derive(Deserialize)]
struct Placeholders {
    #[serde(
        default,
        deserialize_with = "crate::serde_helpers::deserialize_expression_values"
    )]
    values: Option<std::collections::HashMap<String, crate::types::AttributeValue>>,
    #[serde(
        default,
        deserialize_with = "crate::serde_helpers::deserialize_exclusive_start_key"
    )]
    start: Option<crate::types::Item>,
}

#[test]
fn expression_values_and_a_start_key_keep_the_raw_value_key() {
    use crate::types::AttributeValue;
    let map = json!({ "M": { RAW: { "S": "z" } } });
    let body = json!({ "values": { ":v": map }, "start": { "pk": { "S": "p" }, "m": map } });
    let read: Placeholders = serde_json::from_value(body).unwrap();
    let expected = AttributeValue::M(std::collections::BTreeMap::from([(
        RAW.to_owned(),
        AttributeValue::S("z".into()),
    )]));
    assert_eq!(read.values.unwrap()[":v"], expected);
    assert_eq!(read.start.unwrap()["m"], expected);
    // A value whose one member is the key has no type descriptor ExtendDB
    // knows, so it is refused, where `Value`'s own reader would read it as
    // `{"S":"p"}`. The service refuses a key attribute written that way
    // (measured 2026-12-13: GetItem with the key
    // `{"pk":{"$serde_json::private::RawValue":"{\"S\":\"p1\"}"}}`).
    let marker = json!({ "values": { ":v": { RAW: "{\"S\":\"p\"}" } } });
    assert!(serde_json::from_value::<Placeholders>(marker).is_err());
}

#[test]
fn the_free_form_fields_of_update_table_keep_the_raw_value_key() {
    // `UpdateTable` keeps `SSESpecification`, an index update's throughput
    // and each of `ReplicaUpdates` as JSON trees. Each keeps the key as a member, where `Value`'s own
    // reader would put the text `{"Enabled":true}` in its place.
    let member = json!({ RAW: "{\"Enabled\":true}" });
    let body = json!({
        "TableName": "t",
        "SSESpecification": member,
        "GlobalSecondaryIndexUpdates": [
            { "Update": { "IndexName": "g", "ProvisionedThroughput": member,
                          "OnDemandThroughput": member } }
        ],
        "ReplicaUpdates": [{ "Create": member }]
    });
    let read: crate::types::UpdateTableInput = serde_json::from_value(body.clone()).unwrap();
    assert_eq!(read.sse_specification, Some(member.clone()));
    let updates = read.global_secondary_index_updates.unwrap();
    let update = updates[0].update.as_ref().unwrap();
    assert_eq!(update.provisioned_throughput, Some(member.clone()));
    assert_eq!(update.on_demand_throughput, Some(member.clone()));
    let replica = json!({ "Create": member });
    assert_eq!(
        read.replica_updates,
        Some(vec![replica.as_object().unwrap().clone()])
    );
    let text: crate::types::UpdateTableInput = serde_json::from_str(&body.to_string()).unwrap();
    assert_eq!(text.sse_specification, read.sse_specification);
    assert_eq!(text.replica_updates, read.replica_updates);
    // A value that is not a list of objects gets the type errors `Vec` and
    // `Map` give.
    for (replicas, error) in [
        (json!(1), "invalid type: integer `1`, expected a sequence"),
        (json!([1]), "invalid type: integer `1`, expected a map"),
    ] {
        let body = json!({ "TableName": "t", "ReplicaUpdates": replicas });
        let refused = serde_json::from_value::<crate::types::UpdateTableInput>(body).err();
        assert_eq!(refused.map(|e| e.to_string()), Some(error.to_owned()));
    }
}

#[test]
fn an_export_reads_an_incremental_specification_holding_the_raw_value_key() {
    // `IncrementalExportSpecification` is accepted and not used. Read as
    // `Value`, `{"<key>": "x"}` would be the JSON text `x` and refuse the
    // request; read with the key a member, the request reads.
    for spec in [
        json!({ RAW: "x" }),
        json!({ RAW: 1, "ExportViewType": "NEW_IMAGE" }),
    ] {
        let body = json!({
            "TableArn": "arn:aws:dynamodb:us-east-1:000000000000:table/t",
            "S3Bucket": "b",
            "IncrementalExportSpecification": spec,
        });
        let read: Result<crate::types::ExportTableToPointInTimeInput, _> =
            serde_json::from_str(&body.to_string());
        assert!(read.is_ok(), "{spec}: {read:?}");
    }
}

#[test]
fn a_key_range_endpoint_reads_the_raw_value_key_as_a_member() {
    // A manifest `key_range` endpoint is read by the strict item reader,
    // payload and all. A payload object whose first key is the key is that
    // object, not the JSON text of its value.
    use crate::types::AttributeValue;
    let marker =
        format!(r#"{{"first":{{"pk":{{"S":{{"{RAW}":"\"a\""}}}}}},"last":{{"pk":{{"S":"b"}}}}}}"#);
    // `Value`'s own reader would read the payload as the string `a`.
    assert!(serde_json::from_str::<crate::backup_format::KeyRange>(&marker).is_err());
    let member = format!(
        r#"{{"first":{{"pk":{{"M":{{"{RAW}":{{"S":"x"}}}}}}}},"last":{{"pk":{{"S":"b"}}}}}}"#
    );
    let range: crate::backup_format::KeyRange = serde_json::from_str(&member).unwrap();
    assert_eq!(
        range.first["pk"],
        AttributeValue::M(std::collections::BTreeMap::from([(
            RAW.to_owned(),
            AttributeValue::S("x".into())
        )]))
    );
}
