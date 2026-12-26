// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `TransactGetItems` table name checks of the engine, with the answers
//! of the service measured in us-east-1 on 2026-12-24 and a deployment whose
//! bounds differ from the service's.

use super::table_name_length::validate_transact_get_names;
use crate::error::DynamoDbError;
use crate::limits::LimitsConfig;

const SHORT: &str = "Member must have length greater than or equal to 3";
const LONG: &str = "Member must have length less than or equal to 255";
const EMPTY: &str = "Member must have length greater than or equal to 1";
const OVER: &str = "Member must have length less than or equal to 1024";

fn message(names: &[&str], limits: &LimitsConfig) -> Option<String> {
    match validate_transact_get_names(names, limits) {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(m)) => Some(m),
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

fn at(value: &str, n: usize, constraint: &str) -> String {
    format!(
        "Value '{value}' at 'transactItems.{n}.member.get.tableName' \
        failed to satisfy constraint: {constraint}"
    )
}

fn member(n: usize, constraint: &str) -> String {
    format!(
        "Value at 'TransactItems.{n}.member.Get.TableName' failed to satisfy constraint: {constraint}"
    )
}

#[test]
fn every_name_of_a_bad_length_is_listed_in_request_order() {
    let limits = LimitsConfig::default();
    let n256 = "n".repeat(256);
    let own = "arn:aws:dynamodb:us-east-1:123456789012:table/ab";
    let rows: [(Vec<&str>, Option<String>); 5] = [
        (vec!["abc", "table"], None),
        (
            vec!["ab"],
            Some(format!(
                "1 validation error detected: {}",
                at("ab", 1, SHORT)
            )),
        ),
        (
            vec!["ab", "abc", "x"],
            Some(format!(
                "2 validation errors detected: {}; {}",
                at("ab", 1, SHORT),
                at("x", 3, SHORT)
            )),
        ),
        (
            vec![&n256],
            Some(format!(
                "1 validation error detected: {}",
                at(&n256, 1, LONG)
            )),
        ),
        (
            vec!["ab", own],
            Some(format!(
                "2 validation errors detected: {}; {}",
                at("ab", 1, SHORT),
                at(
                    own,
                    2,
                    "Table name of ARN must have length greater than or equal to 3"
                )
            )),
        ),
    ];
    for (names, expected) in rows {
        assert_eq!(message(&names, &limits), expected, "{names:?}");
    }
}

#[test]
fn empty_names_and_names_over_1024_come_alone_and_ten_at_most() {
    let limits = LimitsConfig::default();
    let a1025 = "a".repeat(1025);
    assert_eq!(
        message(&["ab", "", &a1025], &limits),
        Some(format!(
            "2 validation errors detected: {}; {}",
            member(1, EMPTY),
            member(2, OVER)
        ))
    );
    let arn = format!(
        "arn:aws:dynamodb:us-east-1:123456789012:table/{}",
        "a".repeat(1100)
    );
    assert_eq!(
        message(&["ab", &arn], &limits),
        Some(format!("1 validation error detected: {}", member(1, OVER)))
    );
    let empties = [""; 11];
    let parts: Vec<String> = (0..10).map(|i| member(i, EMPTY)).collect();
    assert_eq!(
        message(&empties, &limits),
        Some(format!(
            "10 validation errors detected: {}",
            parts.join("; ")
        ))
    );
}

#[test]
fn the_deployments_bounds_apply() {
    let limits = LimitsConfig {
        min_table_name_length: 1,
        max_table_name_length: 2000,
        ..LimitsConfig::default()
    };
    let a1500 = "a".repeat(1500);
    assert_eq!(message(&["ab", &a1500], &limits), None);
    let a2001 = "a".repeat(2001);
    assert_eq!(
        message(&[&a2001], &limits),
        Some(format!("1 validation error detected: {}", member(0, OVER)))
    );
}
