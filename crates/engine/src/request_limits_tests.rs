// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use super::*;
use serde_json::json;

fn check(operation: &str, body: &Value) -> Result<(), DynamoDbError> {
    check_request_item_counts(operation, body, &LimitsConfig::default())
}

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
    let keys = |n: usize| -> Vec<Value> {
        (0..n)
            .map(|i| json!({"pk": {"S": format!("k{i}")}}))
            .collect()
    };
    let map: serde_json::Map<String, Value> = tables
        .iter()
        .map(|(t, n)| ((*t).to_owned(), json!({"Keys": keys(*n)})))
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
fn found_keeps_the_faults_that_a_refusal_lists() {
    // Of 13 faults the refusal lists and counts the first 10, as the
    // service does for 12 `Expected` entries with a bad operator
    // (measured 2026-12-17). The list keeps no more than those.
    let mut found = Found::default();
    for n in 0..11 {
        found.add("BOGUS", &format!("e{n}"), "c");
    }
    found.null("item");
    found.one_of(Some(&json!("BOGUS")), "returnValues", &["NONE"]);
    assert_eq!(found.0.len(), MAX_PARTS);
    let m = message(found.into_result());
    assert!(
        m.starts_with("10 validation errors detected: Value 'BOGUS' at 'e0' "),
        "{m}"
    );
    assert!(
        m.ends_with("Value 'BOGUS' at 'e9' failed to satisfy constraint: c"),
        "{m}"
    );
}

#[test]
fn transactions_outside_the_limits_fail() {
    // Measured 2026-12-24 on both operations.
    for op in ["TransactGetItems", "TransactWriteItems"] {
        assert!(check(op, &transact(op, 1)).is_ok());
        assert!(check(op, &transact(op, 100)).is_ok());
        assert_eq!(
            message(check(op, &transact(op, 101))),
            "1 validation error detected: Value at 'TransactItems' failed to satisfy constraint: Member must have length less than or equal to 100"
        );
        assert_eq!(
            message(check(op, &transact(op, 0))),
            "1 validation error detected: Value at 'TransactItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
        );
    }
}

#[test]
fn batch_get_limits_in_order() {
    assert!(check("BatchGetItem", &bgi(&[("a", 100)])).is_ok());
    assert_eq!(
        message(check("BatchGetItem", &bgi(&[]))),
        "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length greater than or equal to 1"
    );
    // 101 tables of one key each: the table count is reported, not the total.
    let many = names(101);
    let tables: Vec<(&str, usize)> = many.iter().map(|t| (t.as_str(), 1)).collect();
    assert_eq!(
        message(check("BatchGetItem", &bgi(&tables))),
        "1 validation error detected: Value at 'RequestItems' failed to satisfy constraint: Member must have length less than or equal to 100"
    );
    assert_eq!(
        message(check("BatchGetItem", &bgi(&[("t-a", 60), ("t-b", 41)]))),
        "Too many items requested for the BatchGetItem call"
    );
    // A fault of the body comes ahead of the total (measured 2026-12-09).
    let mut body = bgi(&[("t-a", 60), ("t-b", 41)]);
    body["RequestItems"]["t-a"]["ProjectionExpression"] = json!("a,,b");
    assert_eq!(
        message(check("BatchGetItem", &body)),
        "Invalid ProjectionExpression: Syntax error; token: \",\", near: \",,b\""
    );
}

#[test]
fn batch_write_limits_in_order() {
    assert!(check("BatchWriteItem", &bwi(&[("a", 25)])).is_ok());
    assert_eq!(
        message(check("BatchWriteItem", &bwi(&[]))),
        "The requestItems parameter is required for BatchWriteItem"
    );
    assert_eq!(
        message(check("BatchWriteItem", &bwi(&[("t-a", 13), ("t-b", 13)]))),
        "Too many items requested for the BatchWriteItem call"
    );
    let mut body = bwi(&[("t-a", 13), ("t-b", 13)]);
    body["ReturnConsumedCapacity"] = json!("BOGUS");
    assert!(
        message(check("BatchWriteItem", &body)).starts_with(
            "1 validation error detected: Value 'BOGUS' at 'returnConsumedCapacity'"
        )
    );
    // Two type descriptors, in the first request of a table too, keep the
    // count (see the module docs).
    let mut body = bwi(&[("t-a", 13), ("t-b", 13)]);
    body["RequestItems"]["t-a"][0]["PutRequest"]["Item"]["v"] = json!({"S": "a", "N": "1"});
    assert_eq!(
        message(check("BatchWriteItem", &body)),
        "Too many items requested for the BatchWriteItem call"
    );
}

#[test]
fn each_handler_checks_the_total() {
    // A dev-mode build and the WebAssembly build run no check before the
    // handler, so the handler's own total is the only one there.
    let limits = LimitsConfig::default();
    let body = bgi(&[("t-a", 60), ("t-b", 41)]);
    let get = crate::batch_get_item::check_request(Cow::Owned(body), &limits);
    assert_eq!(
        message(get.map(drop)),
        "Too many items requested for the BatchGetItem call"
    );
    let body = bwi(&[("t-a", 13), ("t-b", 13)]);
    let write = crate::batch_write_item::check_request(Cow::Owned(body), &limits);
    assert_eq!(
        message(write.map(drop)),
        "Too many items requested for the BatchWriteItem call"
    );
}

#[test]
fn the_service_reads_these_refused_texts() {
    // Measured 2026-12-17 in a batch over the total, each body twice. The
    // standard decoder refuses each text, and the second reading of
    // `decode_padded_base64` reads the first ones (#1307).
    for text in [
        "_w==",
        "-w==",
        "Y=Q=",
        "=YQ=",
        "Y(Q=",
        "Y{Q=",
        "Y\u{7f}Q=",
        "YWJjY,Q=",
    ] {
        assert_eq!(reread_fault([&json!({ "B": text })]), None, "{text}");
    }
    for text in [
        "==", "-_-_", "YQ=A", "YQ==YQ==", "Y,QjYQ==", "!!!!", "Y Q=", "Y'Q=", "YQ\u{e9}",
        "w_==", "YQ,=", ",,==",
    ] {
        let fault = reread_fault([&json!({ "B": text })]);
        assert!(
            fault.is_some_and(|refusal| is_base64_refusal(&refusal)),
            "{text}"
        );
    }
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
        format!(
            "Value at '{path}' failed to satisfy constraint: Member must have length {bound}"
        )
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
            let got = message(check(op, &body));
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
    // 2026-12-02 for rows 4, 13, 15, 17 to 33 and 35 to 37, and 2026-12-07
    // for rows 8 to 11 and 96. Rows 0 to 3, 6, 7, 20, 21 to 33, 35 and 36
    // have the service's error type. Rows 8 to 10, 13 to 15 and 37 have its
    // text outside the quoted map. Rows 4 and 34 have its error type and
    // constraint: since 2026-12-18 it sends that clause without the quoted
    // map (#2535). Row 11 has its text, and rows 16 to 19 pin this server's
    // answer, which has the service's type only. Rows 5, 12 and 96 are within
    // the counts, where the check passes, and the service refuses row 96 with
    // a text of its own. Rows 22 to 31 hold
    // a fault that a typed parse stops at in an earlier table and a value
    // of another type in a later one, then the two in the other order.
    // Row 38, a table with no requests beside a map where a list goes,
    // has the service's error type (measured 2026-12-18). So do rows 39
    // to 47 (measured 2026-12-19). Rows 39 and 40 hold
    // a string with a phrase of a `ValidationException` text where a
    // boolean goes, and rows 41 and 42 a number at the second element of a
    // list. The service reads an empty array in place of a write request as
    // a request with no members, so rows 34 and 43 get the count clause, as
    // row 4 does. It refuses an array that holds a value there (rows 44 and
    // 45), and an empty array in place of a key or an attribute value (rows
    // 46 and 47). Row 48 holds a `ReturnConsumedCapacity` of 1 ahead of
    // `RequestItems` and a number as a later write request. The service
    // names the member written first (measured 2026-12-19), so the row
    // checks the text, which names the type `ReturnConsumedCapacity` takes.
    // Rows 49 and 50 hold two values of another type in two tables and in
    // one list. The service names the one written first there too
    // (measured 2026-12-19).
    // Row 51 holds a phrase of a `ValidationException` text as a table
    // value. Rows 52 to 67 put a value of another type at
    // each member the walk reads that no earlier row reaches: the
    // `DeleteRequest` key, `N`, `B`, each set, `M`, `L`, `NULL`, the
    // `Return` members, a key of a `BatchGetItem`, `ProjectionExpression`,
    // `ExpressionAttributeNames` and `AttributesToGet`. Rows 49 to 67 have
    // the service's error type (measured 2026-12-19).
    // Rows 68 to 76 put an array with a null in it in place of a write
    // request or a key (measured 2026-12-19), and rows 77 to 84 hold more
    // forms of these. Rows 85 to 92 and 95 put `[null, null]` or `[null]`
    // in place of a write request beside another value, and rows 93 and 94
    // put `[null]` or `[]` there beside a null within the counts, where the
    // check passes. Rows 97 to 129 and 130 to 162 are the rows of `beside`
    // with `[]` and with `[null]` (measured 2026-12-19 and 2026-12-20).
    let many = names(101);
    const AHEAD: usize = usize::MAX;
    // `n` tables of one item each, with the value of `odd` at its indexes.
    // The members of a value at `AHEAD` go ahead of `RequestItems`.
    let body = |op: &str, n: usize, odd: &[(usize, Value)]| {
        let tables: Vec<(&str, usize)> = many[..n].iter().map(|t| (t.as_str(), 1)).collect();
        let mut body = if op == "BatchGetItem" {
            bgi(&tables)
        } else {
            bwi(&tables)
        };
        for (i, value) in odd {
            if *i == AHEAD {
                let mut ahead = value.as_object().unwrap().clone();
                ahead.extend(body.as_object().unwrap().clone());
                body = Value::Object(ahead);
            } else {
                body["RequestItems"][many[*i].as_str()] = value.clone();
            }
        }
        body
    };
    let count = |limit: usize| {
        format!(
            "Value at 'RequestItems' failed to satisfy constraint: Member must have length less than or equal to {limit}"
        )
    };
    let one = |c: String| format!("1 validation error detected: {c}");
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
    // A write list of one put whose attribute `x` is `v`.
    let put_x = |v: Value| json!([{"PutRequest": {"Item": {"pk": {"S": "a"}, "x": v}}}]);
    // A write list of one put of the item `v`, and of one delete of the key `v`.
    let item = |v: Value| json!([{"PutRequest": {"Item": v}}]);
    let key = |v: Value| json!([{"DeleteRequest": {"Key": v}}]);
    // A get of one key with its member `m` set to `v`.
    let get = |m: &str, v: Value| {
        let mut entry = json!({"Keys": [{"pk": {"S": "a"}}]});
        entry[m] = v;
        entry
    };
    // A get of one key with the `ConsistentRead` string `v`.
    let read = |v: &str| get("ConsistentRead", json!(v));
    // Faults that a typed parse stops at, and a value of another type.
    let null_keys = || json!({"Keys": null});
    let null_s = || put_x(json!({"S": null}));
    let bool_text = || put_x(json!({"BOOL": "true"}));
    let empty_value = || put_x(json!({}));
    let num = || json!(1);
    let ser = || "SerializationException".to_owned();
    // A `SerializationException` with no message.
    let bare = String::new;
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
        (bw, 26, vec![(5, json!([[]]))], quoted()),
        (bw, 26, vec![(5, json!([{"PutRequest": []}]))], ser()),
        (bw, 26, vec![(5, put_x(json!({"S": 1})))], ser()),
        (bw, 26, vec![(5, empty_value())], quoted()),
        (bw, 2, vec![(0, json!([])), (1, json!({"x": 1}))], ser()),
        (bg, 101, vec![(5, read("may not be empty"))], ser()),
        (
            bw,
            26,
            vec![(5, put_x(json!({"BOOL": "parameter values were invalid"})))],
            ser(),
        ),
        (
            bg,
            101,
            vec![(5, json!({"Keys": [{"pk": {"S": "a"}}, 1]}))],
            ser(),
        ),
        (
            bw,
            26,
            vec![(5, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}}}, 1]))],
            ser(),
        ),
        (
            bw,
            26,
            vec![(5, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}}}, []]))],
            quoted().replace("t005=[WriteRequest]", "t005=[WriteRequest, WriteRequest]"),
        ),
        (bw, 26, vec![(5, json!([[1]]))], ser()),
        (bw, 26, vec![(5, json!([[{}]]))], ser()),
        (bg, 101, vec![(5, json!({"Keys": [[]]}))], ser()),
        (bw, 26, vec![(5, put_x(json!({"L": [[]]})))], ser()),
        (
            bw,
            26,
            vec![
                (AHEAD, json!({"ReturnConsumedCapacity": 1})),
                (5, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}}}, 1])),
            ],
            "Start of structure or map found where not expected: invalid type: integer `1`, expected a string".to_owned(),
        ),
        (
            bw,
            26,
            vec![(3, json!(1)), (9, put_x(json!({"S": 1})))],
            "Start of structure or map found where not expected: invalid type: integer `1`, expected a sequence".to_owned(),
        ),
        (
            bw,
            26,
            vec![(5, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}, "x": {"S": 1}}}}, 1]))],
            "Start of structure or map found where not expected: invalid type: integer `1`, expected a string".to_owned(),
        ),
        (bw, 26, vec![(5, json!("may not be empty"))], ser()),
        (
            bw,
            26,
            vec![(5, json!([{"DeleteRequest": {"Key": {"pk": {"S": 1}}}}]))],
            ser(),
        ),
        (bw, 26, vec![(5, put_x(json!({"N": 1})))], ser()),
        (bw, 26, vec![(5, put_x(json!({"B": 1})))], ser()),
        (bw, 26, vec![(5, put_x(json!({"SS": ["a", 1]})))], ser()),
        (bw, 26, vec![(5, put_x(json!({"NS": ["1", 1]})))], ser()),
        (bw, 26, vec![(5, put_x(json!({"BS": ["YQ==", 1]})))], ser()),
        (bw, 26, vec![(5, put_x(json!({"M": {"a": {"S": 1}}})))], ser()),
        (
            bw,
            26,
            vec![(5, put_x(json!({"L": [{"S": "a"}, {"S": 1}]})))],
            ser(),
        ),
        (bw, 26, vec![(5, put_x(json!({"NULL": 1})))], ser()),
        (
            bw,
            26,
            vec![(AHEAD, json!({"ReturnConsumedCapacity": 1}))],
            ser(),
        ),
        (
            bw,
            26,
            vec![(AHEAD, json!({"ReturnItemCollectionMetrics": 1}))],
            ser(),
        ),
        (bg, 101, vec![(5, json!({"Keys": [{"pk": {"S": 1}}]}))], ser()),
        (bg, 101, vec![(5, get("ProjectionExpression", json!(1)))], ser()),
        (
            bg,
            101,
            vec![(5, get("ExpressionAttributeNames", json!({"#a": 1})))],
            ser(),
        ),
        (bg, 101, vec![(5, get("AttributesToGet", json!(["a", 1])))], ser()),
        (
            bg,
            101,
            vec![(AHEAD, json!({"ReturnConsumedCapacity": 1}))],
            ser(),
        ),
        (bw, 26, vec![(5, json!([[null]]))], quoted()),
        (bw, 26, vec![(5, json!([[null, null]]))], quoted()),
        (
            bw,
            26,
            vec![(5, json!([[null], {"PutRequest": {"Item": {"pk": {"S": "a"}}}}]))],
            quoted().replace("t005=[WriteRequest]", "t005=[WriteRequest, WriteRequest]"),
        ),
        (bw, 26, vec![(5, json!([[null, null, null]]))], ser()),
        (bw, 26, vec![(5, json!([[null, {}]]))], ser()),
        (bw, 26, vec![(5, json!([[{}, null]]))], ser()),
        (bw, 26, vec![(5, json!([[null, []]]))], ser()),
        (bw, 26, vec![(5, json!([[[null]]]))], ser()),
        (bg, 101, vec![(5, json!({"Keys": [[null]]}))], ser()),
        (
            bw,
            26,
            vec![(5, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}}}, [null]]))],
            quoted().replace("t005=[WriteRequest]", "t005=[WriteRequest, WriteRequest]"),
        ),
        (bw, 26, vec![(0, json!([[null]]))], quoted()),
        (bw, 26, vec![(13, json!([[null]]))], quoted()),
        (bw, 26, vec![(25, json!([[null]]))], quoted()),
        (bw, 26, vec![(5, json!([[null, null, null, null]]))], ser()),
        (bw, 26, vec![(5, json!([[null, 1]]))], ser()),
        (bw, 26, vec![(5, json!([[null, "a"]]))], ser()),
        (
            bw,
            26,
            vec![(5, json!([[null, {"PutRequest": {"Item": {"pk": {"S": "a"}}}}]]))],
            ser(),
        ),
        (bw, 26, vec![(5, json!([[null, null]])), (7, json!(null))], bare()),
        (bw, 26, vec![(5, json!([[null, null]])), (7, json!([{"PutRequest": null}]))], quoted()),
        (bw, 26, vec![(5, json!([[null, null]])), (7, json!([{"DeleteRequest": null}]))], quoted()),
        (
            bw,
            26,
            vec![(AHEAD, json!({"ReturnConsumedCapacity": null})), (5, json!([[null, null]]))],
            quoted(),
        ),
        (
            bw,
            26,
            vec![(AHEAD, json!({"ReturnItemCollectionMetrics": null})), (5, json!([[null, null]]))],
            quoted(),
        ),
        (bw, 26, vec![(5, json!([[null, null]])), (7, json!([{"PutRequest": {}}]))], bare()),
        (
            bw,
            26,
            vec![(5, json!([[null], [null]]))],
            quoted().replace("t005=[WriteRequest]", "t005=[WriteRequest, WriteRequest]"),
        ),
        (bw, 26, vec![(5, json!([[null]])), (7, json!([[null]]))], quoted()),
        (bw, 2, vec![(0, json!([[null]])), (1, json!(null))], ok()),
        (bw, 2, vec![(0, json!([[]])), (1, json!(null))], ok()),
        (
            bw,
            26,
            vec![(5, json!([[null]])), (7, put_x(json!({"M": {"a": {"S": "b", "X": null}}})))],
            bare(),
        ),
        (bg, 2, vec![(1, Value::Null)], ok()),
    ];
    // Each value beside the empty write request `e` at t005: the service
    // answers the first 25 with a `SerializationException` with no message
    // and the last 8 with the count clause (measured 2026-12-19 and
    // 2026-12-20, for `[]` and `[null]`).
    let beside = |e: Value| {
        [
            (vec![(5, json!([e, null]))], bare()),
            (vec![(5, json!([null, e]))], bare()),
            (vec![(5, json!([e, {"PutRequest": {"Item": {"pk": {"S": "a"}}}}, null]))], bare()),
            (vec![(5, json!([e, {"PutRequest": {"Item": {"pk": null}}}]))], bare()),
            (vec![(5, json!([e])), (7, json!(null))], bare()),
            (vec![(3, json!(null)), (5, json!([e]))], bare()),
            (vec![(5, json!([e])), (7, json!([null]))], bare()),
            (vec![(5, json!([e])), (7, item(json!(null)))], bare()),
            (vec![(5, json!([e])), (7, item(json!({"pk": null})))], bare()),
            (vec![(5, json!([e])), (7, item(json!({"pk": {"S": null}})))], bare()),
            (vec![(5, json!([e])), (7, item(json!({"pk": {"S": "a"}, "NULL": null})))], bare()),
            (vec![(5, json!([e])), (7, put_x(json!({"L": [null]})))], bare()),
            (vec![(5, json!([e])), (7, put_x(json!({"M": {"a": null}})))], bare()),
            (vec![(5, json!([e])), (7, put_x(json!({"SS": [null]})))], bare()),
            (vec![(5, json!([e])), (7, key(json!(null)))], bare()),
            (vec![(5, json!([e])), (7, key(json!({"pk": null})))], bare()),
            (vec![(5, json!([e])), (7, put_x(json!({"X": "a"})))], bare()),
            (vec![(5, json!([e])), (7, put_x(json!({"S": "a", "N": "1"})))], bare()),
            (vec![(5, json!([e])), (7, empty_value())], bare()),
            (vec![(5, json!([e])), (7, bool_text())], bare()),
            (vec![(5, json!([e])), (7, json!([{"PutRequest": {}}]))], bare()),
            (vec![(5, json!([e])), (7, json!([{"DeleteRequest": {}}]))], bare()),
            (vec![(5, json!([e])), (7, put_x(json!({"M": null})))], bare()),
            (vec![(5, json!([e])), (7, put_x(json!({"S": "a", "X": null})))], bare()),
            (vec![(5, json!([e])), (7, put_x(json!({"NULL": null})))], bare()),
            (vec![(5, json!([e])), (7, json!([{"PutRequest": null}]))], quoted()),
            (vec![(5, json!([e])), (7, json!([{"DeleteRequest": null}]))], quoted()),
            (vec![(AHEAD, json!({"ReturnConsumedCapacity": null})), (5, json!([e]))], quoted()),
            (vec![(AHEAD, json!({"ReturnItemCollectionMetrics": null})), (5, json!([e]))], quoted()),
            (vec![(AHEAD, json!({"X": null})), (5, json!([e]))], quoted()),
            (
                vec![(5, json!([e])), (7, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}, "X": null}}]))],
                quoted(),
            ),
            (
                vec![(5, json!([e])), (7, json!([{"PutRequest": {"Item": {"pk": {"S": "a"}}}, "DeleteRequest": {"Key": {"pk": {"S": "a"}}}}]))],
                quoted(),
            ),
            (vec![(5, json!([e])), (7, put_x(json!({"NULL": false})))], quoted()),
        ]
        .map(|(odd, expected)| (bw, 26, odd, expected))
    };
    let failed: Vec<String> = cases
        .into_iter()
        .chain(beside(json!([])))
        .chain(beside(json!([null])))
        .enumerate()
        .filter_map(|(row, (op, n, odd, expected))| {
            let got = match check(op, &body(op, n, &odd)) {
                Ok(()) => ok(),
                // A row that gives the text of its SerializationException
                // checks the text.
                Err(DynamoDbError::SerializationException(m)) if expected != ser() => m,
                Err(DynamoDbError::SerializationException(_)) => ser(),
                Err(DynamoDbError::ValidationException(m)) => m,
                Err(other) => format!("{other:?}"),
            };
            (got != expected).then(|| format!("row {row}: {got}"))
        })
        .collect();
    assert!(failed.is_empty(), "{}", failed.join("\n"));
    assert!(check("TransactWriteItems", &json!({})).is_ok());
    assert!(check("Query", &transact("TransactGetItems", 101)).is_ok());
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
    // keys in this server's form. Beside a table with no Keys, the service
    // answers a `B` text it does not decode with its `SerializationException`
    // (row 14, measured 2027-01-02), and the row checks the text. Each row
    // goes through the check before authorization and through the handler's
    // request checks.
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
        (
            get(json!({"t000": {}, "t001": {"Keys": [{"pk": {"B": "!"}}]}})),
            "Buffer is too short for base64 encoding".to_owned(),
        ),
    ];
    let limits = LimitsConfig::default();
    let failed: Vec<String> = cases
        .into_iter()
        .enumerate()
        .filter_map(|(row, (body, expected))| {
            let raw = check("BatchGetItem", &body);
            let handler =
                crate::batch_get_item::check_request(Cow::Owned(body), &limits).map(drop);
            let got: Vec<String> = [raw, handler]
                .into_iter()
                .map(|checked| match checked {
                    Ok(()) => "Ok".to_owned(),
                    // A row that gives the text of its SerializationException
                    // checks the text.
                    Err(DynamoDbError::SerializationException(m)) if expected != ser() => m,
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
