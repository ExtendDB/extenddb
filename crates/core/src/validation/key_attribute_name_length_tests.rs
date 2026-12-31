// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! That a restore does not check the length of a key attribute name, which
//! `CreateTable` refuses outside 1 to 255 characters (#1922). The measured
//! rows are in `tests/test_key_attribute_name_length.py`.

use serde_json::json;

use super::validate_recorded_table;
use crate::limits::LimitsConfig;

/// A restore checks the recorded table with [`validate_recorded_table`],
/// which does not check the length, so the backup of a table that an earlier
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
        validate_recorded_table(&input, &LimitsConfig::default()).unwrap();
    }
}
