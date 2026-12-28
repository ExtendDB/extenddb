//! The items, page ends and metrics of an index `Scan` that reads table
//! items, on the table of the parent module.

use serde_json::{Value, json};
use tempfile::TempDir;

use crate::test_context::catalog_context;

use super::{SIZES, answer, item, page, put, s, scan, table, units, used};

#[tokio::test]
async fn the_scanned_items_come_from_the_table() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let got = answer(
        &ctx,
        page("lkx", &json!({"ProjectionExpression": "small, sk"})),
    )
    .await
    .unwrap();
    assert_eq!(
        got["Items"],
        json!([{"small": s("s"), "sk": s("0")}, {"small": s("s"), "sk": s("1")}, {"small": s("s"), "sk": s("2")}])
    );
    let whole = answer(&ctx, page("lkx", &json!({"Select": "ALL_ATTRIBUTES"})))
        .await
        .unwrap();
    let expected: Vec<Value> = SIZES.iter().map(|(i, b)| item(i, *b)).collect();
    assert_eq!(whole["Items"], json!(expected));
    // Limit 1 pages: the arms of each page and its key (measured).
    let mut start: Option<Value> = None;
    for (i, table_units) in [("0", 1.0), ("1", 2.0), ("2", 3.0)] {
        let mut body = page("lkx", &json!({"Select": "ALL_ATTRIBUTES", "Limit": 1}));
        if let Some(key) = start.take() {
            body["ExclusiveStartKey"] = key;
        }
        let got = answer(&ctx, body).await.unwrap();
        assert_eq!(
            units(&got, "lkx"),
            (table_units + 1.0, table_units, 1.0),
            "{i}"
        );
        assert_eq!(
            got["LastEvaluatedKey"],
            json!({"pk": s("p9"), "sk": s(i), "l": s(i)})
        );
        start = Some(got["LastEvaluatedKey"].clone());
    }
    // Each segment reads its own entries' items; together they hold all three.
    let mut seen = Vec::new();
    for segment in 0..2 {
        let got = answer(
            &ctx,
            scan("lkx", &json!({"ProjectionExpression": "small, sk", "Segment": segment, "TotalSegments": 2})),
        )
        .await
        .unwrap();
        for it in got["Items"].as_array().unwrap() {
            assert_eq!(it["small"], s("s"));
            seen.push(it["sk"]["S"].as_str().unwrap().to_owned());
        }
    }
    seen.sort();
    assert_eq!(seen, ["0", "1", "2"]);
}

/// An LSI no item is in: no entry and no item read. The service charges a
/// unit a partition on each arm (8, 4 and 4 on the measured table); a page
/// here is charged one block on the `Table` arm, as a Query that returns no
/// entry is.
#[tokio::test]
async fn an_empty_lsi_scan_reads_no_item() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    for (extra, expected) in [
        (json!({"ProjectionExpression": "small"}), (2.0, 1.0, 1.0)),
        (json!({"Select": "ALL_ATTRIBUTES"}), (2.0, 1.0, 1.0)),
        (
            json!({"ProjectionExpression": "small", "ConsistentRead": false}),
            (1.0, 0.5, 0.5),
        ),
        (json!({"ProjectionExpression": "sk"}), (1.0, 0.0, 1.0)),
        (json!({"Select": "COUNT"}), (1.0, 0.0, 1.0)),
    ] {
        let got = answer(&ctx, page("lex", &extra)).await.unwrap();
        assert_eq!(got["Count"], 0, "{extra}");
        assert!(got.get("LastEvaluatedKey").is_none(), "{extra}");
        assert_eq!(units(&got, "lex"), expected, "{extra}");
    }
}

/// Fifteen items of 100,000 bytes under one key, each with an `a` of 50,000
/// bytes that `lix` holds. Measured (two sends each, consistent): a Scan
/// that reads the items gets pages of 7, 7 and 1 on `lix` (the first two
/// charged 175 on the `Table` arm) and 11 and 4 on `lkx` (the first charged
/// 275 and 1), `Limit` 4 pages of 4 charged 100 and 1, and a Scan served by
/// `lix` gets the 15 on one page.
#[tokio::test]
async fn an_item_read_counts_toward_the_scan_page() {
    let dir = TempDir::new().unwrap();
    let ctx = catalog_context(&dir).await;
    let def = |n: &str| json!({"AttributeName": n, "AttributeType": "S"});
    let hash = |n: &str| json!({"AttributeName": n, "KeyType": "HASH"});
    let range = |n: &str| json!({"AttributeName": n, "KeyType": "RANGE"});
    crate::handle_create_table(
        json!({
            "TableName": "tbl", "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [def("pk"), def("sk"), def("l")],
            "KeySchema": [hash("pk"), range("sk")],
            "LocalSecondaryIndexes": [
                {"IndexName": "lkx", "KeySchema": [hash("pk"), range("l")], "Projection": {"ProjectionType": "KEYS_ONLY"}},
                {"IndexName": "lix", "KeySchema": [hash("pk"), range("l")],
                 "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a"]}}
            ]
        }),
        &ctx,
    )
    .await
    .expect("CreateTable");
    for i in 0..15 {
        let mut it = json!({
            "pk": s("big"), "sk": s(&format!("{i:02}")), "l": s(&format!("{i:02}")),
            "small": s("s"), "a": s(&"i".repeat(50_000)),
        });
        it["pad"] = s(&"p".repeat(100_000 - used(&it) - 3));
        put(&ctx, it).await;
    }
    let pages = |index: &'static str, extra: Value| {
        let ctx = &ctx;
        async move {
            let mut out = Vec::new();
            let mut start: Option<Value> = None;
            loop {
                let mut body = scan(index, &json!({"ConsistentRead": true}));
                for (k, v) in extra.as_object().unwrap() {
                    body[k] = v.clone();
                }
                if let Some(key) = start.take() {
                    body["ExclusiveStartKey"] = key;
                }
                let got = answer(ctx, body).await.unwrap();
                let table = got["ConsumedCapacity"]["Table"]["CapacityUnits"]
                    .as_f64()
                    .unwrap();
                let index_units =
                    got["ConsumedCapacity"]["LocalSecondaryIndexes"][index]["CapacityUnits"]
                        .as_f64()
                        .unwrap();
                out.push((got["Count"].as_u64().unwrap(), table, index_units));
                match got.get("LastEvaluatedKey") {
                    Some(key) => start = Some(key.clone()),
                    None => break,
                }
            }
            out
        }
    };
    let small = json!({"ProjectionExpression": "small"});
    let lix = pages("lix", small.clone()).await;
    assert_eq!(lix.iter().map(|p| p.0).collect::<Vec<_>>(), [7, 7, 1]);
    assert_eq!((lix[0].1, lix[1].1), (175.0, 175.0));
    let lkx = pages("lkx", small.clone()).await;
    assert_eq!(lkx.iter().map(|p| p.0).collect::<Vec<_>>(), [11, 4]);
    assert_eq!((lkx[0].1, lkx[0].2), (275.0, 1.0));
    let limited = pages("lkx", json!({"ProjectionExpression": "small", "Limit": 4})).await;
    assert_eq!(
        limited.iter().map(|p| p.0).collect::<Vec<_>>(),
        [4, 4, 4, 3]
    );
    for p in &limited[..3] {
        assert_eq!((p.1, p.2), (100.0, 1.0));
    }
    let served = pages("lix", json!({"ProjectionExpression": "a"})).await;
    assert_eq!(served.iter().map(|p| p.0).collect::<Vec<_>>(), [15]);
    assert_eq!(served[0].1, 0.0);
}

/// The table read is metered: the units the throttle and the
/// `ConsumedReadCapacityUnits` metric see are the page total, table arm
/// included, whether or not the client asked for `ConsumedCapacity`.
#[tokio::test]
async fn the_scan_table_read_counts_in_the_dispatch_metrics() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    for (extra, rcu) in [
        (json!({"ProjectionExpression": "small"}), 7.0),
        (
            json!({"ProjectionExpression": "small", "ConsistentRead": false}),
            3.5,
        ),
        (
            json!({"ProjectionExpression": "small", "ReturnConsumedCapacity": "NONE"}),
            7.0,
        ),
        (json!({"ProjectionExpression": "sk"}), 1.0),
    ] {
        let got = crate::handle_scan(page("lkx", &extra), &ctx).await.unwrap();
        assert!(
            (got.metrics.read_capacity_units - rcu).abs() < f64::EPSILON,
            "{extra}: {}",
            got.metrics.read_capacity_units
        );
    }
}

/// A legacy `ScanFilter` on an LSI Scan that reads the items is evaluated on
/// the item, and every item read is charged whether or not it passes. With
/// no projection the Scan reads the index alone and the filter sees the
/// entry. Measured: the service charged all 32 items of a `KEYS_ONLY` LSI
/// Scan with `AttributesToGet` and a `ScanFilter` that 10 passed, and `Table`
/// 0 with `Count` 0 for the same filter without `AttributesToGet`.
#[tokio::test]
async fn a_scan_filter_on_an_lsi_scan_that_reads_items_sees_the_item() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let filter = |value: &str| json!({"small": {"ComparisonOperator": "EQ", "AttributeValueList": [s(value)]}});
    for (extra, count, arms) in [
        (
            json!({"AttributesToGet": ["small", "sk"], "ScanFilter": filter("s")}),
            3,
            (7.0, 6.0, 1.0),
        ),
        (
            json!({"AttributesToGet": ["small", "sk"], "ScanFilter": filter("zz")}),
            0,
            (7.0, 6.0, 1.0),
        ),
        (json!({"ScanFilter": filter("s")}), 0, (1.0, 0.0, 1.0)),
    ] {
        let got = answer(&ctx, page("lkx", &extra)).await.unwrap();
        assert_eq!(
            (&got["Count"], &got["ScannedCount"]),
            (&json!(count), &json!(3)),
            "{extra}"
        );
        assert_eq!(units(&got, "lkx"), arms, "{extra}");
        assert_eq!(
            got["LastEvaluatedKey"],
            json!({"pk": s("p9"), "sk": s("2"), "l": s("2")}),
            "{extra}"
        );
        if count == 3 {
            assert_eq!(got["Items"][0], json!({"small": s("s"), "sk": s("0")}));
        }
    }
}

/// Each segment of a parallel Scan charges and keys its own pages by the
/// rule of a Scan without `Segment` (measured with one storage partition a
/// segment, where the summed arms of each segment matched). Here the three
/// entries share one partition key, so one segment holds them all.
#[tokio::test]
async fn each_segment_of_a_parallel_scan_charges_and_keys_its_own_pages() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let segment = |n: u32, extra: Value| {
        let mut body = page(
            "lkx",
            &json!({"ProjectionExpression": "small, sk", "Segment": n, "TotalSegments": 2}),
        );
        for (k, v) in extra.as_object().unwrap() {
            body[k] = v.clone();
        }
        body
    };
    let mut full = None;
    for n in 0..2 {
        let got = answer(&ctx, segment(n, json!({}))).await.unwrap();
        if got["Count"] == 3 {
            assert_eq!(units(&got, "lkx"), (7.0, 6.0, 1.0));
            assert_eq!(
                got["LastEvaluatedKey"],
                json!({"pk": s("p9"), "sk": s("2"), "l": s("2")})
            );
            full = Some(n);
        } else {
            assert_eq!(
                (&got["Count"], &got["ScannedCount"]),
                (&json!(0), &json!(0))
            );
            assert!(got.get("LastEvaluatedKey").is_none(), "{got}");
            assert_eq!(units(&got, "lkx"), (2.0, 1.0, 1.0));
        }
    }
    let full = full.expect("one segment holds the three entries");
    // Limit 1 pages of that segment, each with its own key and arms.
    let mut start: Option<Value> = None;
    for (i, table_units) in [("0", 1.0), ("1", 2.0), ("2", 3.0)] {
        let mut body = segment(full, json!({"Limit": 1}));
        if let Some(key) = start.take() {
            body["ExclusiveStartKey"] = key;
        }
        let got = answer(&ctx, body).await.unwrap();
        assert_eq!(got["Items"], json!([{"small": s("s"), "sk": s(i)}]));
        assert_eq!(
            units(&got, "lkx"),
            (table_units + 1.0, table_units, 1.0),
            "{i}"
        );
        assert_eq!(
            got["LastEvaluatedKey"],
            json!({"pk": s("p9"), "sk": s(i), "l": s(i)})
        );
        start = Some(got["LastEvaluatedKey"].clone());
    }
    let mut body = segment(full, json!({"Limit": 1}));
    body["ExclusiveStartKey"] = start.unwrap();
    let got = answer(&ctx, body).await.unwrap();
    assert_eq!(got["Count"], 0);
    assert!(got.get("LastEvaluatedKey").is_none(), "{got}");
    assert_eq!(units(&got, "lkx"), (2.0, 1.0, 1.0));
}
