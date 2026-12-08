// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use serde_json::json;

fn message(result: Result<(), DynamoDbError>) -> String {
    match result {
        Err(DynamoDbError::ValidationException(m)) => m,
        other => panic!("expected ValidationException, got {other:?}"),
    }
}

fn transact(op: &str, n: usize) -> Value {
    let entry = if op == "TransactGetItems" {
        json!({"Get": {"TableName": "t", "Key": {"pk": {"S": "a"}}}})
    } else {
        json!({"ConditionCheck": {"TableName": "t", "Key": {"pk": {"S": "a"}},
               "ConditionExpression": "attribute_exists(pk)"}})
    };
    json!({ "TransactItems": vec![entry; n] })
}

fn bgi(tables: &[(&str, usize)]) -> Value {
    let key = json!({"pk": {"S": "a"}});
    let map: serde_json::Map<String, Value> = tables
        .iter()
        .map(|(t, n)| ((*t).to_owned(), json!({"Keys": vec![key.clone(); *n]})))
        .collect();
    json!({ "RequestItems": map })
}

fn bwi(tables: &[(&str, usize)]) -> Value {
    let put = json!({"PutRequest": {"Item": {"pk": {"S": "a"}}}});
    let map: serde_json::Map<String, Value> = tables
        .iter()
        .map(|(t, n)| ((*t).to_owned(), json!(vec![put.clone(); *n])))
        .collect();
    json!({ "RequestItems": map })
}

fn names(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("t{i:03}")).collect()
}

#[test]
fn transactions_outside_the_limits_fail() {
    for (op, member) in [
        ("TransactGetItems", "TransactGetItem"),
        ("TransactWriteItems", "TransactWriteItem"),
    ] {
        assert!(check_request_item_counts(op, &transact(op, 1)).is_ok());
        assert!(check_request_item_counts(op, &transact(op, 100)).is_ok());
        let m = message(check_request_item_counts(op, &transact(op, 101)));
        assert!(m.starts_with(&format!("1 validation error detected: Value '[{member}, ")));
        assert!(m.ends_with("Member must have length less than or equal to 100"));
        assert_eq!(m.matches(member).count(), 101);
        assert_eq!(
            message(check_request_item_counts(op, &transact(op, 0))),
            "1 validation error detected: Value '[]' at 'transactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
        );
    }
}

#[test]
fn batch_get_limits_in_order() {
    assert!(check_request_item_counts("BatchGetItem", &bgi(&[("a", 100)])).is_ok());
    assert_eq!(
        message(check_request_item_counts("BatchGetItem", &bgi(&[]))),
        "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
    );
    // 101 tables of one key each: the table count is reported, not the total.
    let many = names(101);
    let tables: Vec<(&str, usize)> = many.iter().map(|t| (t.as_str(), 1)).collect();
    assert_eq!(
        message(check_request_item_counts("BatchGetItem", &bgi(&tables))),
        "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length less than or equal to 100"
    );
    assert_eq!(
        message(check_request_item_counts(
            "BatchGetItem",
            &bgi(&[("a", 60), ("b", 41)])
        )),
        "Too many items requested for the BatchGetItem call"
    );
}

#[test]
fn batch_write_limits_in_order() {
    assert!(check_request_item_counts("BatchWriteItem", &bwi(&[("a", 25)])).is_ok());
    assert_eq!(
        message(check_request_item_counts("BatchWriteItem", &bwi(&[]))),
        "The requestItems parameter is required for BatchWriteItem"
    );
    assert_eq!(
        message(check_request_item_counts(
            "BatchWriteItem",
            &bwi(&[("a", 13), ("b", 13)])
        )),
        "Too many items requested for the BatchWriteItem call"
    );
}

#[test]
fn batch_count_refusals_name_each_path() {
    // The service's answers to these requests: BatchGetItem measured
    // 2026-11-20, and 2026-10-21 for the last two; BatchWriteItem, which
    // quotes the request map in each clause, 2026-11-25 and 2026-12-02.
    const LE25: &str = "Member must have length less than or equal to 25";
    const LE100: &str = "less than or equal to 100";
    const GE1: &str = "greater than or equal to 1";
    let at = |path: &str, bound: &str| {
        format!("Value at '{path}' failed to satisfy constraint: Member must have length {bound}")
    };
    let g = |t: &str, bound: &str| at(&format!("RequestItems.{t}.member.Keys"), bound);
    let one = |c: String| format!("1 validation error detected: {c}");
    let two = |a: String, b: String| format!("2 validation errors detected: {a}; {b}");
    let many = names(101);
    let first = |n: usize, count: usize| -> Vec<(&str, usize)> {
        many[..n].iter().map(|t| (t.as_str(), count)).collect()
    };
    let ten = |clause: &dyn Fn(&str) -> String| {
        let clauses: Vec<String> = many[..10].iter().map(|t| clause(t)).collect();
        format!("10 validation errors detected: {}", clauses.join("; "))
    };
    // `n` tables of one item, except none in `empty` and `big.1` at `big.0`.
    let mix = |n: usize, empty: std::ops::Range<usize>, big: Option<(usize, usize)>| {
        let mut tables = first(n, 1);
        tables[empty].iter_mut().for_each(|t| t.1 = 0);
        if let Some((i, count)) = big {
            tables[i].1 = count;
        }
        tables
    };
    let gap = |n: usize, empty: std::ops::Range<usize>| mix(n, empty, None);
    // The table count clause, then `tables`.
    let over = |tables: &[String]| {
        let clauses = [&[at("RequestItems", LE100)][..], tables].concat();
        format!(
            "{} validation errors detected: {}",
            clauses.len(),
            clauses.join("; ")
        )
    };
    // The table count clause, then `clause` of each table from t001 to t009.
    // Past 9 failed tables, the service named another 9 on each send, so
    // the rows with 10 failed tables expect the first 9 in name order.
    let nine = |bound: &str| {
        let tables: Vec<String> = many[1..10].iter().map(|t| g(t, bound)).collect();
        over(&tables)
    };
    // A `BatchWriteItem` of `tables`, refused in one clause for each of
    // `constraints`, each quoting the request map.
    let bw = |tables: &[(&str, usize)], constraints: &[&str]| {
        let map: Vec<String> = tables
            .iter()
            .map(|(t, n)| format!("{t}=[{}]", vec!["WriteRequest"; *n].join(", ")))
            .collect();
        let clauses: Vec<String> = constraints
            .iter()
            .map(|c| {
                let map = map.join(", ");
                format!("Value '{{{map}}}' at 'requestItems' failed to satisfy constraint: {c}")
            })
            .collect();
        let errors = if clauses.len() > 1 { "errors" } else { "error" };
        let refusal = format!(
            "{} validation {errors} detected: {}",
            clauses.len(),
            clauses.join("; ")
        );
        ("BatchWriteItem", bwi(tables), refusal)
    };
    let both = [LE25, MAP_VALUE];
    let bg = "BatchGetItem";
    let cases = [
        bw(&[("t.2", 26)], &[MAP_VALUE]),
        bw(&[("a", 26), ("b", 26)], &[MAP_VALUE]),
        bw(&[("a", 1), ("b", 26)], &[MAP_VALUE]),
        bw(&first(11, 26), &[MAP_VALUE]),
        bw(&first(26, 1), &[LE25]),
        bw(&[("a", 1), ("b", 0)], &[MAP_VALUE]),
        bw(&[("a", 26), ("b", 0)], &[MAP_VALUE]),
        bw(&[("a", 20), ("b", 10), ("c", 0)], &[MAP_VALUE]),
        bw(&first(11, 0), &[MAP_VALUE]),
        bw(&gap(26, 13..14), &both),
        bw(&gap(30, 13..14), &both),
        bw(&gap(26, 1..10), &both),
        bw(&gap(26, 1..11), &both),
        bw(&mix(26, 5..6, Some((9, 26))), &both),
        (
            bg,
            bgi(&[("a", 101), ("b", 101)]),
            two(g("a", LE100), g("b", LE100)),
        ),
        (bg, bgi(&first(11, 101)), ten(&|t| g(t, LE100))),
        (
            bg,
            bgi(&[("a", 101), ("b", 0)]),
            two(g("a", LE100), g("b", GE1)),
        ),
        (bg, bgi(&[("a", 60), ("b", 41), ("c", 0)]), one(g("c", GE1))),
        (bg, bgi(&gap(101, 50..51)), over(&[g("t050", GE1)])),
        (bg, bgi(&gap(101, 1..10)), nine(GE1)),
        (bg, bgi(&gap(101, 1..11)), nine(GE1)),
        (
            bg,
            bgi(&mix(101, 5..6, Some((9, 101)))),
            over(&[g("t005", GE1), g("t009", LE100)]),
        ),
        (bg, bgi(&[("a", 101)]), one(g("a", LE100))),
        (bg, bgi(&[("a", 1), ("b", 0)]), one(g("b", GE1))),
    ];
    let failed: Vec<String> = cases
        .into_iter()
        .enumerate()
        .filter_map(|(row, (op, body, expected))| {
            let got = message(check_request_item_counts(op, &body));
            (got != expected).then(|| format!("row {row}: {got}"))
        })
        .collect();
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    // The quoted map lists the tables in name order, whatever order they
    // come in.
    let (_, _, expected) = bw(&[("a", 1), ("b", 26)], &[MAP_VALUE]);
    let got = check_batch_counts("BatchWriteItem", &[("b", Some(26)), ("a", Some(1))]);
    assert_eq!(message(got), expected);
}

#[test]
fn malformed_entries_in_order() {
    // Measured 2026-11-20 and 2026-11-21, 2026-11-25 for rows 17 and 18,
    // 2026-12-02 for rows 4, 13, 15 and 17 to 37, and 2026-12-07 for rows 8
    // to 11 and 38. Rows 0 to 3, 6, 7, 20 and 21 to 36 have the service's
    // error type. Rows 4, 8 to 10, 13 to 15 and 37 have its text outside the
    // quoted map. Row 11 has its text, and rows 16 to 19 pin this server's
    // answer, which has the service's type only. Rows 5, 12 and 38 are within
    // the counts, where the check passes, and the service refuses row 38 with
    // a text of its own. Rows 22 to 31 hold a fault that a typed parse stops
    // at in an earlier table and a value of another type in a later one,
    // then the two in the other order.
    let many = names(101);
    // `n` tables of one item each, with the value of `odd` at its indexes.
    let body = |op: &str, n: usize, odd: &[(usize, Value)]| {
        let tables: Vec<(&str, usize)> = many[..n].iter().map(|t| (t.as_str(), 1)).collect();
        let mut body = if op == "BatchGetItem" {
            bgi(&tables)
        } else {
            bwi(&tables)
        };
        for (i, value) in odd {
            body["RequestItems"][many[*i].as_str()] = value.clone();
        }
        body
    };
    let count = |limit: usize| {
        format!(
            "Value at 'RequestItems' failed to satisfy constraint: Member must have length less than or equal to {limit}"
        )
    };
    let one = |c: String| format!("1 validation error detected: {c}");
    // The clause of the table at `i`, whose value has no `Keys`.
    let null = |i: usize| {
        format!(
            "Value null at 'requestItems.{}.member.keys' failed to satisfy constraint: Member must not be null",
            many[i]
        )
    };
    // The refusal of 101 tables with `clauses`: the table count clause, which
    // quotes the request map, then `clauses`.
    let tables: Vec<String> = many
        .iter()
        .map(|t| format!("{t}=KeysAndAttributes"))
        .collect();
    let beside_null = |clauses: &[String]| {
        let count = format!(
            "Value '{{{}}}' at 'requestItems' failed to satisfy constraint: Member must have length less than or equal to 100",
            tables.join(", ")
        );
        let clauses = [&[count][..], clauses].concat();
        format!(
            "{} validation errors detected: {}",
            clauses.len(),
            clauses.join("; ")
        )
    };
    // The `BatchWriteItem` table count clause, which quotes the 26 tables.
    let map: Vec<String> = many[..26]
        .iter()
        .map(|t| format!("{t}=[WriteRequest]"))
        .collect();
    let quoted = || {
        one(format!(
            "Value '{{{}}}' at 'requestItems' failed to satisfy constraint: Member must have length less than or equal to 25",
            map.join(", ")
        ))
    };
    // A write list of one put whose attribute `x` is `v`.
    let put_x = |v: Value| json!([{"PutRequest": {"Item": {"pk": {"S": "a"}, "x": v}}}]);
    // A get of one key with the `ConsistentRead` string `v`.
    let read = |v: &str| json!({"Keys": [{"pk": {"S": "a"}}], "ConsistentRead": v});
    // Faults that a typed parse stops at, and a value of another type.
    let null_keys = || json!({"Keys": null});
    let null_s = || put_x(json!({"S": null}));
    let bool_text = || put_x(json!({"BOOL": "true"}));
    let empty_value = || put_x(json!({}));
    let num = || json!(1);
    let ser = || "SerializationException".to_owned();
    let ok = || "Ok".to_owned();
    let (bw, bg) = ("BatchWriteItem", "BatchGetItem");
    let cases = [
        (bw, 26, vec![(5, json!(1))], ser()),
        (bw, 26, vec![(5, json!(1)), (9, json!([]))], ser()),
        (bw, 26, vec![(5, json!({}))], ser()),
        (bw, 26, vec![(5, json!([1]))], ser()),
        (bw, 26, vec![(5, json!([{}]))], quoted()),
        (bw, 2, vec![(1, json!(1))], ok()),
        (bg, 101, vec![(5, json!(1))], ser()),
        (bg, 101, vec![(5, json!({"Keys": 1}))], ser()),
        (bg, 101, vec![(5, json!({}))], beside_null(&[null(5)])),
        (
            bg,
            101,
            vec![(5, json!({"Keys": null}))],
            beside_null(&[null(5)]),
        ),
        (
            bg,
            101,
            vec![(5, json!({})), (9, json!({"Keys": []}))],
            beside_null(&[
                null(5),
                format!(
                    "Value '[]' at 'requestItems.{}.member.keys' failed to satisfy constraint: Member must have length greater than or equal to 1",
                    many[9]
                ),
            ]),
        ),
        (bg, 2, vec![(1, json!({}))], one(null(1))),
        (bg, 2, vec![(1, json!(1))], ok()),
        (bw, 26, vec![(5, put_x(json!({"S": null})))], quoted()),
        (bw, 26, vec![(5, put_x(json!({"X": "a"})))], quoted()),
        (bw, 26, vec![(5, put_x(json!({"BOOL": "true"})))], quoted()),
        (bg, 101, vec![(5, read("true"))], one(count(100))),
        (bg, 101, vec![(5, read("TRUE"))], one(count(100))),
        (bg, 101, vec![(5, read("1"))], one(count(100))),
        (bg, 101, vec![(5, read("false"))], one(count(100))),
        (bg, 101, vec![(5, read("x"))], ser()),
        (
            bg,
            101,
            vec![(5, json!({"Keys": 1, "ConsistentRead": "true"}))],
            ser(),
        ),
        (bg, 101, vec![(0, read("true")), (5, num())], ser()),
        (bg, 101, vec![(0, num()), (5, read("true"))], ser()),
        (bg, 101, vec![(0, null_keys()), (5, num())], ser()),
        (bg, 101, vec![(0, num()), (5, null_keys())], ser()),
        (bw, 26, vec![(0, null_s()), (5, num())], ser()),
        (bw, 26, vec![(0, num()), (5, null_s())], ser()),
        (bw, 26, vec![(0, bool_text()), (5, num())], ser()),
        (bw, 26, vec![(0, num()), (5, bool_text())], ser()),
        (bw, 26, vec![(0, empty_value()), (5, num())], ser()),
        (bw, 26, vec![(0, num()), (5, empty_value())], ser()),
        (
            bw,
            26,
            vec![(0, json!([{"PutRequest": {}}])), (5, num())],
            ser(),
        ),
        (bg, 101, vec![(5, json!([]))], ser()),
        (bw, 26, vec![(5, json!([[]]))], ser()),
        (bw, 26, vec![(5, json!([{"PutRequest": []}]))], ser()),
        (bw, 26, vec![(5, put_x(json!({"S": 1})))], ser()),
        (bw, 26, vec![(5, empty_value())], quoted()),
        (bg, 2, vec![(1, Value::Null)], ok()),
    ];
    let failed: Vec<String> = cases
        .into_iter()
        .enumerate()
        .filter_map(|(row, (op, n, odd, expected))| {
            let got = match check_request_item_counts(op, &body(op, n, &odd)) {
                Ok(()) => ok(),
                Err(DynamoDbError::SerializationException(_)) => ser(),
                Err(DynamoDbError::ValidationException(m)) => m,
                Err(other) => format!("{other:?}"),
            };
            (got != expected).then(|| format!("row {row}: {got}"))
        })
        .collect();
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    assert!(check_request_item_counts("TransactWriteItems", &json!({})).is_ok());
    assert!(check_request_item_counts("Query", &transact("TransactGetItems", 101)).is_ok());
}

#[test]
fn batch_get_tables_without_keys() {
    // The service's clauses, measured 2026-11-20 for rows 0 to 2,
    // 2026-11-21 for rows 3 to 8, 2026-11-25 for rows 4 and 6, 2026-11-25
    // and 2026-12-02 for rows 5 and 9 to 11, and 2026-12-07 for rows 10, 12
    // and 13. Rows 3 to 5, 9 and 10 list the tables in name order, which is
    // this server's order. The service lists the same clauses in an order of
    // its own, and in row 9 any 10 of the 11. Rows 6 and 7 compare the type
    // only. Beside a count fault, the service names a table with no Keys with
    // the count clause at its model's path (rows 10 and 13), or alone in
    // place of the count of all keys (rows 11 and 12). Row 13 quotes the 101
    // keys in this server's form. Each row goes through the check before
    // authorization and through the check of the parsed request.
    let null = |t: &str| {
        format!(
            "Value null at 'requestItems.{t}.member.keys' failed to satisfy constraint: Member must not be null"
        )
    };
    let one = |c: String| format!("1 validation error detected: {c}");
    let two = |a: &str, b: &str| format!("2 validation errors detected: {}; {}", null(a), null(b));
    let get = |items: Value| json!({ "RequestItems": items });
    let keys = || json!({"Keys": [{"pk": {"S": "a"}}]});
    let n_keys = |n: usize| json!({"Keys": vec![json!({"pk": {"S": "a"}}); n]});
    let ser = || "SerializationException".to_owned();
    let eleven: serde_json::Map<String, Value> =
        names(11).into_iter().map(|t| (t, json!({}))).collect();
    let ten: Vec<String> = names(10).iter().map(|t| null(t)).collect();
    let cases = [
        (get(json!({"t000": keys(), "t001": {}})), one(null("t001"))),
        (
            get(json!({"t000": keys(), "t001": {"Keys": null}})),
            one(null("t001")),
        ),
        (get(json!({"t000": {}})), one(null("t000"))),
        (get(json!({"t000": {}, "t001": {}})), two("t000", "t001")),
        (
            get(json!({"t000": {}, "t001": keys(), "t002": {"Keys": null}})),
            two("t000", "t002"),
        ),
        (
            get(json!({"zz": {}, "a": {}, "mmm": {}})),
            format!(
                "3 validation errors detected: {}; {}; {}",
                null("a"),
                null("mmm"),
                null("zz")
            ),
        ),
        (
            get(json!({"t000": {"Keys": null, "ConsistentRead": "x"}})),
            ser(),
        ),
        (
            get(json!({"t000": {"Keys": null, "ProjectionExpression": 5}})),
            ser(),
        ),
        (
            get(json!({"t000": {"Keys": []}})),
            one(
                "Value at 'RequestItems.t000.member.Keys' failed to satisfy constraint: Member must have length greater than or equal to 1".to_owned(),
            ),
        ),
        (
            get(Value::Object(eleven)),
            format!("10 validation errors detected: {}", ten.join("; ")),
        ),
        (
            get(json!({"t000": {}, "t001": {"Keys": []}})),
            format!(
                "2 validation errors detected: {}; Value '[]' at 'requestItems.t001.member.keys' failed to satisfy constraint: Member must have length greater than or equal to 1",
                null("t000")
            ),
        ),
        (
            get(json!({"t000": n_keys(60), "t001": n_keys(41), "t002": {}})),
            one(null("t002")),
        ),
        (
            get(json!({"t000": n_keys(60), "t001": n_keys(41), "t002": {"Keys": null}})),
            one(null("t002")),
        ),
        (
            get(json!({"t000": n_keys(101), "t001": {}})),
            format!(
                "2 validation errors detected: Value '[{}]' at 'requestItems.t000.member.keys' failed to satisfy constraint: Member must have length less than or equal to 100; {}",
                vec!["Key"; 101].join(", "),
                null("t001")
            ),
        ),
    ];
    let failed: Vec<String> = cases
        .into_iter()
        .enumerate()
        .filter_map(|(row, (body, expected))| {
            let raw = check_request_item_counts("BatchGetItem", &body);
            let parsed = serde_json::from_value::<BatchGetItemInput>(body)
                .map_err(crate::deserialize_error)
                .and_then(|input| check_batch_get(&input));
            let got: Vec<String> = [raw, parsed]
                .into_iter()
                .map(|checked| match checked {
                    Ok(()) => "Ok".to_owned(),
                    Err(DynamoDbError::SerializationException(_)) => ser(),
                    Err(DynamoDbError::ValidationException(m)) => m,
                    Err(other) => format!("{other:?}"),
                })
                .collect();
            got.iter()
                .any(|got| *got != expected)
                .then(|| format!("row {row}: {got:?}"))
        })
        .collect();
    assert!(failed.is_empty(), "{}", failed.join("\n"));
}
