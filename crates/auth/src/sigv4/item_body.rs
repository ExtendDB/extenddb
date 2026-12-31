// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Whether the body of an item operation reads as the operation's typed input.
//!
//! The service refuses a request date more than 5 minutes from its clock on
//! the ten item operations only when the body reads as the operation's input
//! shape: every member has the JSON type the shape gives it, every required
//! member is present and every attribute value is well formed. A body that
//! fails that read keeps the 15 minute window and is answered with its own
//! error. A body that reads but fails a later check (a table name that is too
//! short, an unknown member, an empty `Key`) gets the 5 minute window.
//!
//! These types only mirror the shapes. They build no tree and hold no value:
//! a member reads and is dropped, so the check is safe to run before the
//! caller is authenticated (#1416). Unknown members are skipped.
//!
//! shortcut: the service reads an empty list (and `[null]`) where a nested
//! structure is expected (`Expected` entries, `AttributeUpdates` entries, a
//! `WriteRequest`, a `TransactWriteItem`) as an empty structure. These types
//! refuse every list there, so such a body keeps 15 minutes. The engine
//! answers these bodies with an error, except a `PutRequest` that is `[{}]`
//! (it reads as no put). Revisit if the engine runs a body of this class.

#![allow(dead_code)] // The members are read to check their type and never used.

use std::collections::HashSet;
use std::marker::PhantomData;

use base64::Engine;
use base64::alphabet;
use base64::engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig};
use serde::Deserialize;
use serde::de::{DeserializeOwned, MapAccess, SeqAccess, Visitor};

/// The ten operations whose request date the service holds to 5 minutes.
pub(crate) const ITEM_OPERATIONS: [&str; 10] = [
    "PutItem",
    "GetItem",
    "DeleteItem",
    "UpdateItem",
    "Query",
    "Scan",
    "BatchGetItem",
    "BatchWriteItem",
    "TransactGetItems",
    "TransactWriteItems",
];

/// Whether `body` reads as the input of the item operation `operation`.
/// `false` for a name that is not an item operation.
pub(super) fn reads_as_input(operation: &str, body: &[u8]) -> bool {
    match operation {
        "PutItem" => reads::<PutItem>(body),
        "GetItem" => reads::<GetItem>(body),
        "DeleteItem" => reads::<DeleteItem>(body),
        "UpdateItem" => reads::<UpdateItem>(body),
        "Query" => reads::<Query>(body),
        "Scan" => reads::<Scan>(body),
        "BatchGetItem" => reads::<BatchGetItem>(body),
        "BatchWriteItem" => reads::<BatchWriteItem>(body),
        "TransactGetItems" => reads::<TransactGetItems>(body),
        "TransactWriteItems" => reads::<TransactWriteItems>(body),
        _ => false,
    }
}

fn reads<T: DeserializeOwned>(body: &[u8]) -> bool {
    serde_json::from_slice::<Obj<T>>(body).is_ok()
}

/// A shape read from a JSON object only: a derived struct would also read an
/// array as its members in order.
struct Obj<T>(T);

impl<'de, T: Deserialize<'de>> Deserialize<'de> for Obj<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjVisitor<T>(PhantomData<T>);
        impl<'de, T: Deserialize<'de>> Visitor<'de> for ObjVisitor<T> {
            type Value = Obj<T>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map")
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Obj<T>, A::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(Obj)
            }
        }
        deserializer.deserialize_map(ObjVisitor(PhantomData))
    }
}

/// A string, read and dropped.
struct Str;

impl<'de> Deserialize<'de> for Str {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct StrVisitor;
        impl Visitor<'_> for StrVisitor {
            type Value = Str;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a string")
            }

            fn visit_str<E>(self, _: &str) -> Result<Str, E> {
                Ok(Str)
            }
        }
        deserializer.deserialize_str(StrVisitor)
    }
}

/// A binary value: base64 of the standard alphabet, with the padding optional
/// and no stray bits after the last byte. Measured 2026-12-29: `AA`, `AAA`,
/// `AAAAAAA=` and the empty string read; `A`, `AB==`, `AAAA ` (a space), `-_-_`
/// and `AAA=AAAA` do not.
struct Bytes;

impl<'de> Deserialize<'de> for Bytes {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct BytesVisitor;
        impl Visitor<'_> for BytesVisitor {
            type Value = Bytes;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("base64")
            }

            fn visit_str<E: serde::de::Error>(self, text: &str) -> Result<Bytes, E> {
                const ENGINE: GeneralPurpose = GeneralPurpose::new(
                    &alphabet::STANDARD,
                    GeneralPurposeConfig::new()
                        .with_decode_padding_mode(DecodePaddingMode::Indifferent),
                );
                ENGINE
                    .decode(text)
                    .map(|_| Bytes)
                    .map_err(|_| E::custom("not base64"))
            }
        }
        deserializer.deserialize_str(BytesVisitor)
    }
}

/// A map from strings to `V`, read entry by entry and dropped. With `UNIQUE`,
/// a repeated name (compared after unescaping) does not read.
///
/// Measured 2026-12-31, 360 s from the clock, each body twice: a repeated name
/// in `Item`, `Key`, `ExclusiveStartKey`, `ExpressionAttributeNames`,
/// `ExpressionAttributeValues`, `RequestItems`, `Expected`, `AttributeUpdates`,
/// `KeyConditions`, `QueryFilter` or `ScanFilter` keeps 15 minutes and answers
/// `Duplicate key found in payload`. A repeated name in an `M` value or in an
/// element of a `BatchGetItem` `Keys` list gets 5 minutes.
struct Map<V, const UNIQUE: bool = true>(PhantomData<V>);

impl<'de, V: Deserialize<'de>, const UNIQUE: bool> Deserialize<'de> for Map<V, UNIQUE> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct MapVisitor<V, const UNIQUE: bool>(PhantomData<V>);
        impl<'de, V: Deserialize<'de>, const UNIQUE: bool> Visitor<'de> for MapVisitor<V, UNIQUE> {
            type Value = Map<V, UNIQUE>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Map<V, UNIQUE>, A::Error> {
                if !UNIQUE {
                    while map.next_key::<Str>()?.is_some() {
                        map.next_value::<V>()?;
                    }
                    return Ok(Map(PhantomData));
                }
                let mut names = HashSet::new();
                while let Some(name) = map.next_key::<String>()? {
                    if !names.insert(name) {
                        return Err(serde::de::Error::custom("duplicate name"));
                    }
                    map.next_value::<V>()?;
                }
                Ok(Map(PhantomData))
            }
        }
        deserializer.deserialize_map(MapVisitor(PhantomData))
    }
}

/// A list of `V`, read element by element and dropped.
struct List<V>(PhantomData<V>);

impl<'de, V: Deserialize<'de>> Deserialize<'de> for List<V> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ListVisitor<V>(PhantomData<V>);
        impl<'de, V: Deserialize<'de>> Visitor<'de> for ListVisitor<V> {
            type Value = List<V>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a list")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<List<V>, A::Error> {
                while seq.next_element::<V>()?.is_some() {}
                Ok(List(PhantomData))
            }
        }
        deserializer.deserialize_seq(ListVisitor(PhantomData))
    }
}

/// An attribute value: one descriptor, named as the service names it, with a
/// payload of the JSON type the descriptor gives it.
struct Av;

impl<'de> Deserialize<'de> for Av {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct AvVisitor;
        impl<'de> Visitor<'de> for AvVisitor {
            type Value = Av;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an attribute value")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Av, A::Error> {
                let Some(name) = map.next_key::<String>()? else {
                    return Err(serde::de::Error::invalid_length(0, &"one descriptor"));
                };
                match name.as_str() {
                    "S" | "N" => {
                        map.next_value::<Str>()?;
                    }
                    "B" => {
                        map.next_value::<Bytes>()?;
                    }
                    "SS" | "NS" => {
                        map.next_value::<List<Str>>()?;
                    }
                    "BS" => {
                        map.next_value::<List<Bytes>>()?;
                    }
                    "M" => {
                        map.next_value::<Map<Av, false>>()?;
                    }
                    "L" => {
                        map.next_value::<List<Av>>()?;
                    }
                    "NULL" | "BOOL" => {
                        map.next_value::<bool>()?;
                    }
                    _ => return Err(serde::de::Error::custom("unknown descriptor")),
                }
                // `serde_json` refuses a second entry when the map visitor returns.
                Ok(Av)
            }
        }
        deserializer.deserialize_map(AvVisitor)
    }
}

type Key = Map<Av>;

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Expected {
    value: Option<Av>,
    exists: Option<bool>,
    comparison_operator: Option<Str>,
    attribute_value_list: Option<List<Av>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Condition {
    comparison_operator: Str,
    attribute_value_list: Option<List<Av>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct AttributeUpdate {
    value: Option<Av>,
    action: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct GetItem {
    table_name: Str,
    key: Key,
    attributes_to_get: Option<List<Str>>,
    consistent_read: Option<bool>,
    return_consumed_capacity: Option<Str>,
    projection_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct PutItem {
    table_name: Str,
    item: Map<Av>,
    expected: Option<Map<Obj<Expected>>>,
    return_values: Option<Str>,
    return_consumed_capacity: Option<Str>,
    return_item_collection_metrics: Option<Str>,
    conditional_operator: Option<Str>,
    condition_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
    expression_attribute_values: Option<Map<Av>>,
    return_values_on_condition_check_failure: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DeleteItem {
    table_name: Str,
    key: Key,
    expected: Option<Map<Obj<Expected>>>,
    return_values: Option<Str>,
    return_consumed_capacity: Option<Str>,
    return_item_collection_metrics: Option<Str>,
    conditional_operator: Option<Str>,
    condition_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
    expression_attribute_values: Option<Map<Av>>,
    return_values_on_condition_check_failure: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct UpdateItem {
    table_name: Str,
    key: Key,
    attribute_updates: Option<Map<Obj<AttributeUpdate>>>,
    expected: Option<Map<Obj<Expected>>>,
    conditional_operator: Option<Str>,
    return_values: Option<Str>,
    return_consumed_capacity: Option<Str>,
    return_item_collection_metrics: Option<Str>,
    update_expression: Option<Str>,
    condition_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
    expression_attribute_values: Option<Map<Av>>,
    return_values_on_condition_check_failure: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Query {
    table_name: Str,
    index_name: Option<Str>,
    select: Option<Str>,
    attributes_to_get: Option<List<Str>>,
    limit: Option<i32>,
    consistent_read: Option<bool>,
    key_conditions: Option<Map<Obj<Condition>>>,
    query_filter: Option<Map<Obj<Condition>>>,
    conditional_operator: Option<Str>,
    scan_index_forward: Option<bool>,
    exclusive_start_key: Option<Key>,
    return_consumed_capacity: Option<Str>,
    projection_expression: Option<Str>,
    filter_expression: Option<Str>,
    key_condition_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
    expression_attribute_values: Option<Map<Av>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Scan {
    table_name: Str,
    index_name: Option<Str>,
    attributes_to_get: Option<List<Str>>,
    limit: Option<i32>,
    select: Option<Str>,
    scan_filter: Option<Map<Obj<Condition>>>,
    conditional_operator: Option<Str>,
    exclusive_start_key: Option<Key>,
    return_consumed_capacity: Option<Str>,
    total_segments: Option<i32>,
    segment: Option<i32>,
    projection_expression: Option<Str>,
    filter_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
    expression_attribute_values: Option<Map<Av>>,
    consistent_read: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct KeysAndAttributes {
    keys: List<Obj<KeyHolder>>,
    attributes_to_get: Option<List<Str>>,
    consistent_read: Option<bool>,
    projection_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
}

/// One key of a `BatchGetItem` table, read as the map it is. The service lets
/// a repeated name in it through to the 5 minute window.
struct KeyHolder;

impl<'de> Deserialize<'de> for KeyHolder {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Map::<Av, false>::deserialize(deserializer).map(|_| KeyHolder)
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BatchGetItem {
    request_items: Map<Obj<KeysAndAttributes>>,
    return_consumed_capacity: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct PutRequest {
    item: Map<Av>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct DeleteRequest {
    key: Key,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct WriteRequest {
    put_request: Option<Obj<PutRequest>>,
    delete_request: Option<Obj<DeleteRequest>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct BatchWriteItem {
    request_items: Map<List<Obj<WriteRequest>>>,
    return_consumed_capacity: Option<Str>,
    return_item_collection_metrics: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Get {
    key: Key,
    table_name: Str,
    projection_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactGetItem {
    get: Obj<Get>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactGetItems {
    transact_items: List<Obj<TransactGetItem>>,
    return_consumed_capacity: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ConditionCheck {
    key: Key,
    table_name: Str,
    condition_expression: Str,
    expression_attribute_names: Option<Map<Str>>,
    expression_attribute_values: Option<Map<Av>>,
    return_values_on_condition_check_failure: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Put {
    item: Map<Av>,
    table_name: Str,
    condition_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
    expression_attribute_values: Option<Map<Av>>,
    return_values_on_condition_check_failure: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Delete {
    key: Key,
    table_name: Str,
    condition_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
    expression_attribute_values: Option<Map<Av>>,
    return_values_on_condition_check_failure: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct Update {
    key: Key,
    update_expression: Str,
    table_name: Str,
    condition_expression: Option<Str>,
    expression_attribute_names: Option<Map<Str>>,
    expression_attribute_values: Option<Map<Av>>,
    return_values_on_condition_check_failure: Option<Str>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactWriteItem {
    condition_check: Option<Obj<ConditionCheck>>,
    put: Option<Obj<Put>>,
    delete: Option<Obj<Delete>>,
    update: Option<Obj<Update>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct TransactWriteItems {
    transact_items: List<Obj<TransactWriteItem>>,
    return_consumed_capacity: Option<Str>,
    return_item_collection_metrics: Option<Str>,
    client_request_token: Option<Str>,
}

#[cfg(test)]
mod tests {
    use super::reads_as_input;

    const AV: &str = r#"{"S":"x"}"#;

    fn get(key: &str) -> String {
        format!(r#"{{"TableName":"t","Key":{{"pk":{key}}}}}"#)
    }

    #[test]
    fn a_well_typed_body_reads() {
        assert!(reads_as_input("GetItem", get(AV).as_bytes()));
        assert!(reads_as_input(
            "GetItem",
            br#"{"TableName":"t","Key":{},"Extra":[1]}"#
        ));
    }

    #[test]
    fn a_body_with_a_type_fault_does_not_read() {
        for bad in [r"{}", r#"{"S":1}"#, r#"{"S":"x","N":"1"}"#, r#"{"Z":"x"}"#] {
            assert!(!reads_as_input("GetItem", get(bad).as_bytes()), "{bad}");
        }
        for body in [
            r#"{"TableName":5,"Key":{}}"#,
            r#"{"Key":{}}"#,
            r#"{"TableName":null,"Key":{}}"#,
            r#"{"TableName":"t","Key":{},"ConsistentRead":"yes"}"#,
            r#"["t",{}]"#,
            "",
        ] {
            assert!(!reads_as_input("GetItem", body.as_bytes()), "{body}");
        }
    }

    #[test]
    fn a_nested_fault_is_found_in_a_batch_and_a_transaction() {
        assert!(reads_as_input(
            "TransactGetItems",
            br#"{"TransactItems":[{"Get":{"TableName":"t","Key":{}}}]}"#
        ));
        assert!(!reads_as_input(
            "TransactGetItems",
            br#"{"TransactItems":[{"Get":{"TableName":"t"}}]}"#
        ));
        assert!(!reads_as_input(
            "BatchWriteItem",
            br#"{"RequestItems":{"t":[{"PutRequest":{}}]}}"#
        ));
        assert!(reads_as_input(
            "BatchGetItem",
            br#"{"RequestItems":{"t":{"Keys":[{"pk":{"S":"x"}}]}}}"#
        ));
    }

    #[test]
    fn binary_values_read_as_the_service_reads_them() {
        for good in ["", "AA", "AAA", "AAAA", "QQ==", "AAAAAAA=", "+/+/"] {
            let body = format!(r#"{{"TableName":"t","Item":{{"b":{{"B":"{good}"}}}}}}"#);
            assert!(reads_as_input("PutItem", body.as_bytes()), "{good}");
        }
        for bad in [
            "A", "x", "AB==", "AAB=", "AAAA ", "-_-_", "AAA=AAAA", "=", "é",
        ] {
            let body = format!(r#"{{"TableName":"t","Item":{{"b":{{"BS":["{bad}"]}}}}}}"#);
            assert!(!reads_as_input("PutItem", body.as_bytes()), "{bad}");
        }
    }

    #[test]
    fn a_binary_value_must_be_base64_and_a_value_has_one_descriptor() {
        let put = |item: &str| format!(r#"{{"TableName":"t","Item":{item}}}"#);
        assert!(!reads_as_input(
            "PutItem",
            put(r#"{"b":{"B":"x"}}"#).as_bytes()
        ));
        assert!(!reads_as_input(
            "PutItem",
            put(r#"{"b":{"S":"x","N":"1"}}"#).as_bytes()
        ));
        assert!(reads_as_input(
            "PutItem",
            put(r#"{"b":{"B":"AAAA"}}"#).as_bytes()
        ));
    }

    #[test]
    fn a_missing_required_member_and_a_list_for_a_structure_do_not_read() {
        assert!(!reads_as_input("GetItem", br#"{"TableName":"t"}"#));
        assert!(!reads_as_input(
            "PutItem",
            br#"{"TableName":"t","Item":{},"Expected":{"a":[{"S":"x"},true,"EQ",[{"S":"x"}]]}}"#
        ));
        assert!(reads_as_input(
            "PutItem",
            br#"{"TableName":"t","Item":{},"Expected":{"a":{"Exists":true}}}"#
        ));
    }

    #[test]
    fn each_operation_reads_its_typed_body_and_refuses_an_untyped_one() {
        let x = r#"{"pk":{"S":"x"}}"#;
        let e = r#"{"pk":{}}"#;
        for (operation, typed, untyped) in [
            (
                "PutItem",
                format!(r#"{{"TableName":"t","Item":{x}}}"#),
                format!(r#"{{"TableName":"t","Item":{e}}}"#),
            ),
            ("GetItem", get(AV), get("{}")),
            (
                "DeleteItem",
                format!(r#"{{"TableName":"t","Key":{x}}}"#),
                format!(r#"{{"TableName":"t","Key":{e}}}"#),
            ),
            (
                "UpdateItem",
                format!(r#"{{"TableName":"t","Key":{x}}}"#),
                format!(r#"{{"TableName":"t","Key":{e}}}"#),
            ),
            (
                "Query",
                r#"{"TableName":"t","Limit":1}"#.to_owned(),
                r#"{"TableName":"t","Limit":1.5}"#.to_owned(),
            ),
            (
                "Scan",
                r#"{"TableName":"t"}"#.to_owned(),
                r#"{"TableName":5}"#.to_owned(),
            ),
            (
                "BatchGetItem",
                format!(r#"{{"RequestItems":{{"t":{{"Keys":[{x}]}}}}}}"#),
                format!(r#"{{"RequestItems":{{"t":{{"Keys":[{e}]}}}}}}"#),
            ),
            (
                "BatchWriteItem",
                format!(r#"{{"RequestItems":{{"t":[{{"PutRequest":{{"Item":{x}}}}}]}}}}"#),
                format!(r#"{{"RequestItems":{{"t":[{{"PutRequest":{{"Item":{e}}}}}]}}}}"#),
            ),
            (
                "TransactGetItems",
                format!(r#"{{"TransactItems":[{{"Get":{{"TableName":"t","Key":{x}}}}}]}}"#),
                format!(r#"{{"TransactItems":[{{"Get":{{"TableName":"t","Key":{e}}}}}]}}"#),
            ),
            (
                "TransactWriteItems",
                format!(r#"{{"TransactItems":[{{"Put":{{"TableName":"t","Item":{x}}}}}]}}"#),
                format!(r#"{{"TransactItems":[{{"Put":{{"TableName":"t","Item":{e}}}}}]}}"#),
            ),
        ] {
            assert!(
                reads_as_input(operation, typed.as_bytes()),
                "{operation} {typed}"
            );
            assert!(
                !reads_as_input(operation, untyped.as_bytes()),
                "{operation} {untyped}"
            );
        }
    }

    #[test]
    fn a_repeated_name_does_not_read_except_in_a_map_value_and_a_batch_key() {
        let d = r#"{"pk":{"S":"x"},"p\u006b":{"S":"y"}}"#;
        for (operation, body) in [
            ("GetItem", format!(r#"{{"TableName":"t","Key":{d}}}"#)),
            ("PutItem", format!(r#"{{"TableName":"t","Item":{d}}}"#)),
            (
                "Query",
                r#"{"TableName":"t","ExpressionAttributeValues":{":v":{"S":"x"},":v":{"S":"y"}}}"#
                    .to_owned(),
            ),
            (
                "Scan",
                r##"{"TableName":"t","ExpressionAttributeNames":{"#a":"a","#a":"b"}}"##.to_owned(),
            ),
            (
                "BatchGetItem",
                r#"{"RequestItems":{"t":{"Keys":[]},"t":{"Keys":[]}}}"#.to_owned(),
            ),
            (
                "TransactWriteItems",
                format!(r#"{{"TransactItems":[{{"Put":{{"TableName":"t","Item":{d}}}}}]}}"#),
            ),
        ] {
            assert!(!reads_as_input(operation, body.as_bytes()), "{body}");
        }
        for (operation, body) in [
            (
                "PutItem",
                r#"{"TableName":"t","Item":{"m":{"M":{"a":{"S":"1"},"a":{"S":"2"}}}}}"#.to_owned(),
            ),
            (
                "BatchGetItem",
                format!(r#"{{"RequestItems":{{"t":{{"Keys":[{d}]}}}}}}"#),
            ),
            (
                "GetItem",
                r#"{"TableName":"t","Key":{},"Zz":1,"Zz":1}"#.to_owned(),
            ),
        ] {
            assert!(reads_as_input(operation, body.as_bytes()), "{body}");
        }
    }

    #[test]
    fn another_operation_does_not_read() {
        assert!(!reads_as_input("ListTables", b"{}"));
    }
}
