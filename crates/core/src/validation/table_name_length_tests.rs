// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The member bound checks of an empty name, measured on the service in
//! us-east-1 on 2026-12-24 (see the module comment of `table_name_length`).

use super::{
    MEMBER_TOO_LONG, MEMBER_TOO_SHORT, TRANSACT_MEMBER_ORDER, check_request_items_member_bound,
    check_transact_member_bound,
};
use crate::error::{DynamoDbError, validation_errors_detected};

fn clauses(faults: &[(&str, &str)]) -> String {
    let parts: Vec<String> = faults
        .iter()
        .map(|(at, c)| format!("Value at '{at}' failed to satisfy constraint: {c}"))
        .collect();
    validation_errors_detected(&parts)
}

fn message(result: Result<(), DynamoDbError>) -> Option<String> {
    match result {
        Ok(()) => None,
        Err(DynamoDbError::ValidationException(m)) => Some(m),
        Err(other) => panic!("unexpected error {other:?}"),
    }
}

#[test]
fn request_items_keys_pass_without_an_empty_key_and_are_listed_sorted_with_one() {
    let long = "a".repeat(1025);
    let arn = format!(
        "arn:aws:dynamodb:us-east-1:123456789012:table/{}",
        "a".repeat(2000)
    );
    let keys = |k: &[&str]| k.iter().map(|k| (*k).to_owned()).collect::<Vec<String>>();
    assert_eq!(
        message(check_request_items_member_bound(&keys(&[&long, "ab"]), 255)),
        None
    );
    assert_eq!(
        message(check_request_items_member_bound(
            &keys(&[&long, "ab", ""]),
            255
        )),
        Some(clauses(&[
            ("RequestItems.", MEMBER_TOO_SHORT),
            (&format!("RequestItems.{long}"), MEMBER_TOO_LONG),
        ]))
    );
    assert_eq!(
        message(check_request_items_member_bound(&keys(&[&arn, ""]), 255)),
        Some(clauses(&[
            ("RequestItems.", MEMBER_TOO_SHORT),
            (&format!("RequestItems.{arn}"), MEMBER_TOO_LONG),
        ]))
    );
    // A deployment whose maximum is above 1024 can create the long name.
    assert_eq!(
        message(check_request_items_member_bound(&keys(&[&long, ""]), 1100)),
        Some(clauses(&[("RequestItems.", MEMBER_TOO_SHORT)]))
    );
}

#[test]
fn transact_names_take_arns_only_beside_an_empty_name_and_stop_at_ten() {
    let arn = format!(
        "arn:aws:dynamodb:us-east-1:123456789012:table/{}",
        "a".repeat(2000)
    );
    let at = |n: usize| format!("TransactItems.{n}.member.Put.TableName");
    assert_eq!(
        message(check_transact_member_bound([(0, "Put", arn.as_str())], 255)),
        None
    );
    assert_eq!(
        message(check_transact_member_bound(
            [(0, "Put", arn.as_str()), (1, "Put", "")],
            255
        )),
        Some(clauses(&[
            (&at(0), MEMBER_TOO_LONG),
            (&at(1), MEMBER_TOO_SHORT)
        ]))
    );
    let eleven: Vec<(usize, &str, &str)> = (0..11).map(|n| (n, "Put", "")).collect();
    let ten: Vec<String> = (0..10).map(at).collect();
    let ten: Vec<(&str, &str)> = ten.iter().map(|l| (l.as_str(), MEMBER_TOO_SHORT)).collect();
    assert_eq!(
        message(check_transact_member_bound(eleven, 255)),
        Some(clauses(&ten))
    );
}

#[test]
fn the_member_order_is_the_measured_one() {
    assert_eq!(
        TRANSACT_MEMBER_ORDER,
        ["ConditionCheck", "Delete", "Put", "Update"]
    );
}
