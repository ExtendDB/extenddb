// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Query and Scan request/response types for Virtual `DynamoDB`.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use super::capacity::{ConsumedCapacity, ReturnConsumedCapacity};
use super::item::ConditionalOperator;
use super::{AttributeValue, Item};

/// Legacy condition used in `KeyConditions`, `QueryFilter`, and `ScanFilter`.
#[derive(Debug, Clone, Deserialize)]
pub struct Condition {
    #[serde(rename = "ComparisonOperator")]
    pub comparison_operator: String,
    #[serde(rename = "AttributeValueList", default)]
    pub attribute_value_list: Vec<AttributeValue>,
}

/// `Select` parameter — controls which attributes are returned.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Select {
    #[default]
    AllAttributes,
    AllProjectedAttributes,
    Count,
    SpecificAttributes,
}

impl<'de> Deserialize<'de> for Select {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        match s.as_str() {
            "ALL_ATTRIBUTES" => Ok(Self::AllAttributes),
            "ALL_PROJECTED_ATTRIBUTES" => Ok(Self::AllProjectedAttributes),
            "COUNT" => Ok(Self::Count),
            "SPECIFIC_ATTRIBUTES" => Ok(Self::SpecificAttributes),
            other => Err(serde::de::Error::custom(format!(
                "1 validation error detected: Value '{other}' at 'select' \
                 failed to satisfy constraint: Member must satisfy enum value set: \
                 [SPECIFIC_ATTRIBUTES, COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]"
            ))),
        }
    }
}

/// `Query` request body.
#[derive(Debug, Clone, Deserialize)]
pub struct QueryInput {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "IndexName")]
    pub index_name: Option<String>,
    #[serde(rename = "KeyConditionExpression")]
    pub key_condition_expression: Option<String>,
    #[serde(rename = "FilterExpression")]
    pub filter_expression: Option<String>,
    #[serde(rename = "ProjectionExpression")]
    pub projection_expression: Option<String>,
    #[serde(
        rename = "ExpressionAttributeNames",
        default,
        deserialize_with = "crate::serde_helpers::deserialize_expression_names"
    )]
    pub expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(
        rename = "ExpressionAttributeValues",
        default,
        deserialize_with = "crate::serde_helpers::deserialize_expression_values"
    )]
    pub expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    #[serde(rename = "ScanIndexForward", default = "default_true")]
    pub scan_index_forward: bool,
    #[serde(rename = "Limit")]
    pub limit: Option<i64>,
    #[serde(
        rename = "ExclusiveStartKey",
        default,
        deserialize_with = "crate::serde_helpers::deserialize_exclusive_start_key"
    )]
    pub exclusive_start_key: Option<Item>,
    #[serde(rename = "Select")]
    pub select: Option<Select>,
    #[serde(rename = "ConsistentRead")]
    pub consistent_read: Option<bool>,
    /// Controls whether consumed capacity information is returned.
    #[serde(rename = "ReturnConsumedCapacity", default)]
    pub return_consumed_capacity: ReturnConsumedCapacity,
    /// Legacy `KeyConditions` — desugared to `KeyConditionExpression`.
    #[serde(rename = "KeyConditions")]
    pub key_conditions: Option<HashMap<String, Condition>>,
    /// Legacy `QueryFilter` — desugared to `FilterExpression`.
    #[serde(rename = "QueryFilter")]
    pub query_filter: Option<HashMap<String, Condition>>,
    /// Legacy `AttributesToGet` — desugared to `ProjectionExpression`.
    #[serde(rename = "AttributesToGet")]
    pub attributes_to_get: Option<Vec<String>>,
    /// Logical operator for combining multiple legacy filter conditions.
    #[serde(rename = "ConditionalOperator")]
    pub conditional_operator: Option<ConditionalOperator>,
}

fn default_true() -> bool {
    true
}

/// `Query` response body.
#[derive(Debug, Clone, Serialize)]
pub struct QueryOutput {
    #[serde(rename = "Items", skip_serializing_if = "Option::is_none")]
    pub items: Option<Vec<Item>>,
    #[serde(rename = "Count")]
    pub count: i64,
    #[serde(rename = "ScannedCount")]
    pub scanned_count: i64,
    #[serde(rename = "LastEvaluatedKey", skip_serializing_if = "Option::is_none")]
    pub last_evaluated_key: Option<Item>,
    /// Consumed capacity (present when requested).
    #[serde(rename = "ConsumedCapacity", skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<ConsumedCapacity>,
}

/// `Scan` request body.
#[derive(Debug, Clone, Deserialize)]
pub struct ScanInput {
    #[serde(rename = "TableName")]
    pub table_name: String,
    #[serde(rename = "IndexName")]
    pub index_name: Option<String>,
    #[serde(rename = "FilterExpression")]
    pub filter_expression: Option<String>,
    #[serde(rename = "ProjectionExpression")]
    pub projection_expression: Option<String>,
    #[serde(
        rename = "ExpressionAttributeNames",
        default,
        deserialize_with = "crate::serde_helpers::deserialize_expression_names"
    )]
    pub expression_attribute_names: Option<HashMap<String, String>>,
    #[serde(
        rename = "ExpressionAttributeValues",
        default,
        deserialize_with = "crate::serde_helpers::deserialize_expression_values"
    )]
    pub expression_attribute_values: Option<HashMap<String, AttributeValue>>,
    #[serde(rename = "Limit")]
    pub limit: Option<i64>,
    #[serde(
        rename = "ExclusiveStartKey",
        default,
        deserialize_with = "crate::serde_helpers::deserialize_exclusive_start_key"
    )]
    pub exclusive_start_key: Option<Item>,
    #[serde(rename = "Select")]
    pub select: Option<Select>,
    #[serde(rename = "Segment")]
    pub segment: Option<i64>,
    #[serde(rename = "TotalSegments")]
    pub total_segments: Option<i64>,
    #[serde(rename = "ConsistentRead")]
    pub consistent_read: Option<bool>,
    /// Controls whether consumed capacity information is returned.
    #[serde(rename = "ReturnConsumedCapacity", default)]
    pub return_consumed_capacity: ReturnConsumedCapacity,
    /// Legacy `ScanFilter` — desugared to `FilterExpression`.
    #[serde(rename = "ScanFilter")]
    pub scan_filter: Option<HashMap<String, Condition>>,
    /// Legacy `AttributesToGet` — desugared to `ProjectionExpression`.
    #[serde(rename = "AttributesToGet")]
    pub attributes_to_get: Option<Vec<String>>,
    /// Logical operator for combining multiple legacy filter conditions.
    #[serde(rename = "ConditionalOperator")]
    pub conditional_operator: Option<ConditionalOperator>,
}

/// The value the service validates and uses for an int32 request member
/// written as a JSON number of at most 15 significant digits. The number is
/// read as a double, whose fraction `as` truncates toward zero, and a value
/// outside the int32 range is saturated to the nearer bound. The service
/// truncates the decimal as written, so a decimal of 16 or more significant
/// digits can read as the next integer in magnitude here:
/// `0.99999999999999999` reads as 1 here and as 0 in the service, and
/// `-100.999999999999999` as -101 here and -100 there (measured 2026-11-20,
/// us-east-1, #1203). The server writes a decimal `Query` or `Scan` int32
/// member as its truncated digits before this reads it.
///
/// Measured on `Scan` 2026-10-25 (us-east-1): `Limit: 1.5` and `Limit: 1.0`
/// return one item, `Limit: 1e2`, `Limit: 2147483648` and
/// `Limit: 9223372036854775808` are accepted, `Segment: 1.5` of
/// `TotalSegments: 2` returns the items of segment 1, `Limit: 0.0` is
/// reported as `0`, `Limit: -2147483649` as `-2147483648` and
/// `TotalSegments: 2147483648` as `2147483647`. Measured on `Scan` 2026-10-30
/// 12:40 UTC: `Limit: -1.5` is reported as `-1`, and `Limit: -0.5` and
/// `Limit: -0` as `0`.
#[must_use]
pub fn saturated_int32(number: &serde_json::Number) -> i32 {
    #[allow(clippy::cast_possible_truncation)]
    number.as_f64().map_or(0, |value| value as i32)
}

/// `Scan` response body.
#[derive(Debug, Clone, Serialize)]
pub struct ScanOutput {
    #[serde(rename = "Items", skip_serializing_if = "Option::is_none")]
    pub items: Option<Vec<Item>>,
    #[serde(rename = "Count")]
    pub count: i64,
    #[serde(rename = "ScannedCount")]
    pub scanned_count: i64,
    #[serde(rename = "LastEvaluatedKey", skip_serializing_if = "Option::is_none")]
    pub last_evaluated_key: Option<Item>,
    /// Consumed capacity (present when requested).
    #[serde(rename = "ConsumedCapacity", skip_serializing_if = "Option::is_none")]
    pub consumed_capacity: Option<ConsumedCapacity>,
}

#[cfg(test)]
mod tests {
    use super::saturated_int32;

    fn number(text: &str) -> serde_json::Number {
        serde_json::from_str(text).expect("a JSON number")
    }

    #[test]
    fn a_json_number_is_truncated_toward_zero_and_saturated_to_int32() {
        for (text, expected) in [
            ("1", 1),
            ("-2147483648", i32::MIN),
            ("2147483647", i32::MAX),
            ("-2147483649", i32::MIN),
            ("2147483648", i32::MAX),
            ("9223372036854775808", i32::MAX),
            ("-9223372036854775809", i32::MIN),
            ("1.5", 1),
            ("1.0", 1),
            ("0.0", 0),
            ("-1.5", -1),
            ("-0.5", 0),
            ("-0", 0),
            ("1e2", 100),
            ("1e40", i32::MAX),
            ("-1e40", i32::MIN),
        ] {
            assert_eq!(saturated_int32(&number(text)), expected, "{text}");
        }
    }
}
