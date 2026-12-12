// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests for the `begins_with` value check of [`parse_key_condition_expr`]:
//! the type of the `begins_with` value decides the refusal, not the sort key's
//! type (measured 2026-11-06).

use std::collections::HashMap;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::ExpressionMaps;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{AttributeDefinition, AttributeValue, ScalarAttributeType};

use crate::expression_helpers::parse_key_condition_expr;
use crate::query_key_values::{KEY_CONDITION_TYPE_MISMATCH, validate_key_condition_types};

const OPERAND_TYPE: &str = "Invalid KeyConditionExpression: Incorrect operand type for operator or \
                            function; operator or function: begins_with, operand type: ";

const SORT_KEY_TYPES: [ScalarAttributeType; 3] = [
    ScalarAttributeType::S,
    ScalarAttributeType::N,
    ScalarAttributeType::B,
];

fn values(pairs: Vec<(&str, AttributeValue)>) -> ExpressionMaps {
    ExpressionMaps::new(
        HashMap::new(),
        pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
    )
}

fn message(result: Result<(), DynamoDbError>) -> Option<String> {
    match result {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(msg)) => Some(msg),
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

/// The answer to `pk = :u AND begins_with(sk, :b)` with an S partition key and
/// a sort key of `sk_type`: the parse, then the type check that `handle_query`
/// runs later. `None` when both pass.
fn answer(sk_type: ScalarAttributeType, value: AttributeValue) -> Option<String> {
    let maps = values(vec![("u", AttributeValue::S("x".to_owned())), ("b", value)]);
    let definitions = [
        AttributeDefinition {
            attribute_name: "pk".to_owned(),
            attribute_type: ScalarAttributeType::S,
        },
        AttributeDefinition {
            attribute_name: "sk".to_owned(),
            attribute_type: sk_type,
        },
    ];
    let limits = LimitsConfig::default();
    message(
        parse_key_condition_expr("pk = :u AND begins_with(sk, :b)", &maps, &limits)
            .and_then(|shape| shape)
            .and_then(|key_condition| {
                validate_key_condition_types(&key_condition, &maps, &definitions)
            }),
    )
}

#[test]
fn number_and_bool_values_are_refused_with_their_type_on_every_sort_key_type() {
    for sk_type in SORT_KEY_TYPES {
        for (value, type_code) in [
            (AttributeValue::N("1".to_owned()), "N"),
            (AttributeValue::Bool(true), "BOOL"),
        ] {
            assert_eq!(
                answer(sk_type, value),
                Some(format!("{OPERAND_TYPE}{type_code}")),
                "{sk_type:?} sort key"
            );
        }
    }
}

#[test]
fn string_and_binary_values_pass_to_the_type_check_on_every_sort_key_type() {
    for sk_type in SORT_KEY_TYPES {
        for (value, value_type) in [
            (AttributeValue::S("1".to_owned()), ScalarAttributeType::S),
            (AttributeValue::B(vec![1]), ScalarAttributeType::B),
        ] {
            let expected = (value_type != sk_type).then(|| KEY_CONDITION_TYPE_MISMATCH.to_owned());
            assert_eq!(
                answer(sk_type, value),
                expected,
                "{value_type:?} value on {sk_type:?} sort key"
            );
        }
    }
}
