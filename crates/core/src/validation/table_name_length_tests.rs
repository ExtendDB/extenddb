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

/// [`check_request_items_member_bound`] over `keys`, the ones in `empty_lists`
/// with an empty `AttributesToGet`.
fn bound(keys: &[&str], empty_lists: &[&str], max: usize) -> Option<String> {
    let keys: Vec<String> = keys.iter().map(|k| (*k).to_owned()).collect();
    message(check_request_items_member_bound(
        keys.iter().map(|k| (k, empty_lists.contains(&k.as_str()))),
        max,
    ))
}

#[test]
fn request_items_keys_pass_without_an_empty_key_and_are_listed_sorted_with_one() {
    let long = "a".repeat(1025);
    let arn = format!(
        "arn:aws:dynamodb:us-east-1:123456789012:table/{}",
        "a".repeat(2000)
    );
    assert_eq!(bound(&[&long, "ab"], &[], 255), None);
    assert_eq!(
        bound(&[&long, "ab", ""], &[], 255),
        Some(clauses(&[
            ("RequestItems.", MEMBER_TOO_SHORT),
            (&format!("RequestItems.{long}"), MEMBER_TOO_LONG),
        ]))
    );
    assert_eq!(
        bound(&[&arn, ""], &[], 255),
        Some(clauses(&[
            ("RequestItems.", MEMBER_TOO_SHORT),
            (&format!("RequestItems.{arn}"), MEMBER_TOO_LONG),
        ]))
    );
    // A deployment whose maximum is above 1024 can create the long name.
    assert_eq!(
        bound(&[&long, ""], &[], 1100),
        Some(clauses(&[("RequestItems.", MEMBER_TOO_SHORT)]))
    );
}

#[test]
fn transact_names_take_arns_and_stop_at_ten() {
    let arn = format!(
        "arn:aws:dynamodb:us-east-1:123456789012:table/{}",
        "a".repeat(2000)
    );
    let at = |n: usize| format!("TransactItems.{n}.member.Put.TableName");
    assert_eq!(
        message(check_transact_member_bound([(0, "Put", arn.as_str())], 255)),
        Some(clauses(&[(&at(0), MEMBER_TOO_LONG)]))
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

/// An empty `AttributesToGet` is listed after its entry's key clause, and
/// only beside an empty key (measured 2026-12-31, each body twice).
#[test]
fn an_empty_attributes_to_get_is_listed_beside_an_empty_key() {
    let long = "a".repeat(1025);
    assert_eq!(bound(&["abc"], &["abc"], 255), None);
    assert_eq!(
        bound(&["", "abc"], &["", "abc"], 255),
        Some(clauses(&[
            ("RequestItems.", MEMBER_TOO_SHORT),
            ("RequestItems..member.AttributesToGet", MEMBER_TOO_SHORT),
            ("RequestItems.abc.member.AttributesToGet", MEMBER_TOO_SHORT),
        ]))
    );
    assert_eq!(
        bound(&["", &long], &[""], 255),
        Some(clauses(&[
            ("RequestItems.", MEMBER_TOO_SHORT),
            ("RequestItems..member.AttributesToGet", MEMBER_TOO_SHORT),
            (&format!("RequestItems.{long}"), MEMBER_TOO_LONG),
        ]))
    );
    let names: Vec<String> = (0..10).map(|n| format!("t{n:02}")).collect();
    let mut keys: Vec<&str> = names.iter().map(String::as_str).collect();
    keys.push("");
    let at: Vec<String> = names[..8]
        .iter()
        .map(|k| format!("RequestItems.{k}.member.AttributesToGet"))
        .collect();
    let mut want = vec![
        ("RequestItems.", MEMBER_TOO_SHORT),
        ("RequestItems..member.AttributesToGet", MEMBER_TOO_SHORT),
    ];
    want.extend(at.iter().map(|l| (l.as_str(), MEMBER_TOO_SHORT)));
    assert_eq!(bound(&keys, &keys, 255), Some(clauses(&want)));
}
