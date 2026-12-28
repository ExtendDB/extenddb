// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! How `CreateTable` adds capacity units past `i64::MAX`, as Amazon
//! `DynamoDB` answered in us-east-1 in December 2026.

use super::*;

/// A `CreateTable` of a table at 5 read and `table_write` write units, with
/// indexes `by-label`, `by-1` and `by-2` at 5 read units and these write
/// figures, and the service's answer: the account sentence with this
/// `Requested`, or the per-index sentence for this index and figure. Measured
/// in us-east-1 on 2026-12-25, each row twice, at the default maxima on an
/// account that held 130 write units. The sum of the account's units, the
/// table's and the indexes' wraps past `i64::MAX`. With more than one index
/// over the maximum the service names any one of them; these rows expect the
/// first.
#[test]
fn the_units_of_a_create_table_wrap_past_i64_max() {
    const GUIDE: &str = "Refer to the Amazon DynamoDB Developer Guide for current limits and \
                         how to request higher limits.";
    const TOP: i64 = i64::MAX;
    const HALF: i64 = 4_611_686_018_427_387_904;
    let account = |requested: &str| {
        format!(
            "This request would have caused the WriteCapacityUnits limit to be exceeded for the \
             account in us-east-1. Current WriteCapacityUnits reserved by the account: 130. \
             Limit: 80000. Requested: {requested}. {GUIDE}"
        )
    };
    let per_index = |index: &str, n: &str| {
        format!(
            "The requested WriteCapacityUnits for index {index}, {n}, is above the per index \
             maximum for the account in us-east-1. Per table maximum: 40000. {GUIDE}"
        )
    };
    #[rustfmt::skip]
    let rows: Vec<(i64, &[i64], String)> = vec![
        (5, &[1_000_000_000_001], account("1000000000006")),
        (5, &[HALF], account("4611686018427387909")),
        (5, &[TOP - 135], account("9223372036854775677")),
        (5, &[TOP - 134], per_index("by-label", "9223372036854775673")),
        (6, &[TOP - 136], account("9223372036854775677")),
        (6, &[TOP - 135], per_index("by-label", "9223372036854775672")),
        (5, &[TOP - 5], per_index("by-label", "9223372036854775802")),
        (5, &[TOP], per_index("by-label", MAX)),
        (5, &[HALF, HALF], per_index("by-label", "4611686018427387904")),
        (5, &[HALF, HALF - 6], per_index("by-label", "4611686018427387904")),
        (5, &[5, TOP], per_index("by-1", MAX)),
        (5, &[TOP, TOP, 80_000], account("80003")),
        (5, &[TOP, TOP, 79_868], account("79871")),
        (5, &[TOP, TOP, 79_867], per_index("by-label", MAX)),
        (5, &[TOP, TOP, TOP], per_index("by-label", MAX)),
        (5, &[200_001], account("200006")),
    ];
    let limits = LimitsConfig::default();
    assert_eq!(
        (limits.per_table_max_wcu, limits.per_account_max_wcu),
        (40_000, 80_000)
    );
    for (table_write, writes, answer) in rows {
        let indexes: Vec<_> = writes
            .iter()
            .zip(["by-label", "by-1", "by-2"])
            .map(|(&w, n)| (n, 5, w))
            .collect();
        let input = provisioned_table((5, table_write), &indexes);
        let check = check_create_table_capacity(&input, units(0, 130), &limits, REGION);
        assert_eq!(refusal(check), answer, "{table_write} {indexes:?}");
    }
}

/// Read units wrap like write units. A `CreateTable` of a table at 5 and 5,
/// with indexes `by-label`, `by-1` and `by-2` at these read and write
/// figures, on an account that held 136 read and 130 write units. Each row
/// got the per-index sentence for a read figure of 2^62 in us-east-1 on
/// 2026-12-28, each row twice. The service named either index over the
/// maximum; these rows expect the first.
#[test]
fn read_units_of_a_create_table_wrap_past_i64_max() {
    const QUARTER: i64 = 4_611_686_018_427_387_904;
    let per_index = format!(
        "The requested ReadCapacityUnits for index by-label, {QUARTER}, is above the per index \
         maximum for the account in us-east-1. Per table maximum: 40000. Refer to the Amazon \
         DynamoDB Developer Guide for current limits and how to request higher limits."
    );
    let rows: [&[(i64, i64)]; 3] = [
        &[(QUARTER, 5), (QUARTER, 5)],
        &[(QUARTER, 5), (QUARTER, 5), (20_000, 5)],
        &[(QUARTER, i64::MAX), (QUARTER, i64::MAX)],
    ];
    for figures in rows {
        let indexes: Vec<_> = figures
            .iter()
            .zip(["by-label", "by-1", "by-2"])
            .map(|(&(r, w), n)| (n, r, w))
            .collect();
        let input = provisioned_table((5, 5), &indexes);
        let check =
            check_create_table_capacity(&input, units(136, 130), &LimitsConfig::default(), REGION);
        assert_eq!(refusal(check), per_index, "{indexes:?}");
    }
}

/// With the per-table maximum raised to `u64::MAX`, no index is over it, so
/// a sum that wraps must not admit a request over the account maximum: the
/// account check runs again on a sum that saturates. Not measured: the
/// service's per-table quota stays below its account quota.
#[test]
fn a_wrapped_sum_never_admits_a_request_over_the_account_maximum() {
    let limits = LimitsConfig {
        per_table_max_rcu: u64::MAX,
        per_table_max_wcu: u64::MAX,
        ..LimitsConfig::default()
    };
    let account = |reserved: i64, requested: i64| {
        format!(
            "This request would have caused the WriteCapacityUnits limit to be exceeded for the \
             account in us-east-1. Current WriteCapacityUnits reserved by the account: \
             {reserved}. Limit: 80000. Requested: {requested}. Refer to the Amazon DynamoDB \
             Developer Guide for current limits and how to request higher limits."
        )
    };
    let top = i64::MAX;
    let quarter = 4_611_686_018_427_387_904;
    #[rustfmt::skip]
    let rows: Vec<(i64, Vec<i64>, String)> = vec![
        (0, vec![top], account(0, top)),
        (0, vec![top, top, top], account(0, top)),
        (0, vec![top, 2], account(0, top)),
        (0, vec![quarter, quarter], account(0, top)),
        (top, vec![80_001], account(top, 80_006)),
        (130, vec![top, top, 80_000], account(130, 80_003)),
    ];
    for (reserved, writes, answer) in rows {
        let names = ["by-label", "by-1", "by-2"];
        let indexes: Vec<_> = writes.iter().zip(names).map(|(&w, n)| (n, 5, w)).collect();
        let input = provisioned_table((5, 5), &indexes);
        let check = check_create_table_capacity(&input, units(0, reserved), &limits, REGION);
        assert_eq!(refusal(check), answer, "{reserved} {indexes:?}");
    }
}
