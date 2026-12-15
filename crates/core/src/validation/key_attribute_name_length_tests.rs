// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! How [`validate_key_attribute_name_lengths`] counts a name, with
//! `DynamoDB`'s answers measured in us-east-1 on 2026-12-15 (#1922), each
//! request twice, and that a restore does not run the check. The other
//! measured rows, and their order beside the other `CreateTable` checks, are
//! in `tests/test_key_attribute_name_length.py`.

use serde_json::json;

use super::{validate_key_attribute_name_lengths, validate_recorded_table};
use crate::error::{DynamoDbError, validation_errors};
use crate::limits::LimitsConfig;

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

/// A restore checks the recorded table with [`validate_recorded_table`],
/// which does not run the check, so the backup of a table that an earlier
/// release created with a 256-character key attribute name still restores.
/// The name is the table's HASH key, then a GSI's HASH key. `CreateTable`
/// refuses both tables.
#[test]
fn a_recorded_table_with_a_256_character_key_attribute_name_still_passes() {
    let k256 = "k".repeat(256);
    let table_key = json!({
        "TableName": "t1922",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{ "AttributeName": k256, "KeyType": "HASH" }],
        "AttributeDefinitions": [{ "AttributeName": k256, "AttributeType": "S" }],
    });
    let gsi_key = json!({
        "TableName": "t1922",
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [{ "AttributeName": "pk", "KeyType": "HASH" }],
        "AttributeDefinitions": [
            { "AttributeName": "pk", "AttributeType": "S" },
            { "AttributeName": k256, "AttributeType": "S" },
        ],
        "GlobalSecondaryIndexes": [{
            "IndexName": "gsi1922",
            "KeySchema": [{ "AttributeName": k256, "KeyType": "HASH" }],
            "Projection": { "ProjectionType": "ALL" },
        }],
    });
    for body in [table_key, gsi_key] {
        let input = serde_json::from_value(body).unwrap();
        assert!(validate_key_attribute_name_lengths(&input).is_err());
        validate_recorded_table(&input, &LimitsConfig::default()).unwrap();
    }
}
