// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! How [`validate_key_attribute_name_lengths`] counts a name, with
//! `DynamoDB`'s answers measured in us-east-1 on 2026-12-15 (#1922), each
//! request twice. The other measured rows, and their order beside the other
//! `CreateTable` checks, are in `tests/test_key_attribute_name_length.py`.

use serde_json::json;

use super::validate_key_attribute_name_lengths;
use crate::error::{DynamoDbError, validation_errors};

/// 256 U+00E9 gets the length clauses. 128 U+1F600 (512 UTF-8 bytes and 256
/// UTF-16 code units) gets none; `DynamoDB` then refuses it with the sentence
/// of its 255-byte bound, which this check does not give.
#[test]
fn the_length_is_counted_in_characters() {
    let long = "Member must have length less than or equal to 255";
    let e256 = "\u{e9}".repeat(256);
    let rows = [
        ("\u{1F600}".repeat(128), None),
        (
            e256.clone(),
            Some(validation_errors(&[
                (&e256, "keySchema.1.member.attributeName", long),
                (&e256, "attributeDefinitions.1.member.attributeName", long),
            ])),
        ),
    ];
    for (name, expected) in rows {
        let input = serde_json::from_value(json!({
            "TableName": "t1922",
            "BillingMode": "PAY_PER_REQUEST",
            "KeySchema": [{ "AttributeName": name, "KeyType": "HASH" }],
            "AttributeDefinitions": [{ "AttributeName": name, "AttributeType": "S" }],
        }))
        .unwrap();
        let got = match validate_key_attribute_name_lengths(&input) {
            Ok(()) => None,
            Err(DynamoDbError::ValidationException(m)) => Some(m),
            Err(other) => panic!("{other:?}"),
        };
        assert_eq!(got, expected, "{} characters", name.chars().count());
    }
}
