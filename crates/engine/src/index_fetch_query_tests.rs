// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `handle_query` on a SQLite catalog, against the answers the service gave
//! in us-east-1 on 2026-12-28 (each request twice). The table `tbl` has the
//! key `pk`, `sk`, the GSIs `gkx` (`KEYS_ONLY`) and `gix` (`INCLUDE` `a`) on
//! `g`, and the LSIs `lkx` (`KEYS_ONLY`) and `lix` (`INCLUDE` `a`) on `l`. It
//! holds three items under `p9` of 1,024, 5,120 and 9,216 bytes and one of
//! 233 bytes under `p8`.

use serde_json::{Value, json};
use tempfile::TempDir;

use crate::OperationContext;
use crate::test_context::catalog_context;

const SIZES: [(&str, usize); 3] = [("0", 1024), ("1", 5120), ("2", 9216)];

fn s(text: &str) -> Value {
    json!({"S": text})
}

/// The item of `p9` with sort key `i`, padded with `d` to `bytes`.
fn item(i: &str, bytes: usize) -> Value {
    let mut item = json!({
        "pk": s("p9"), "sk": s(i), "l": s(i), "g": s("g1"), "a": s(&format!("a{i}")),
        "small": s("s"), "c": s(&format!("cv{i}")),
    });
    let used: usize = item
        .as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| k.len() + v["S"].as_str().unwrap().len())
        .sum();
    item["d"] = s(&"x".repeat(bytes - used - 1));
    item
}

async fn table(dir: &TempDir) -> OperationContext {
    let ctx = catalog_context(dir).await;
    let def = |n: &str| json!({"AttributeName": n, "AttributeType": "S"});
    let hash = |n: &str| json!({"AttributeName": n, "KeyType": "HASH"});
    let range = |n: &str| json!({"AttributeName": n, "KeyType": "RANGE"});
    crate::handle_create_table(
        json!({
            "TableName": "tbl", "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [def("pk"), def("sk"), def("g"), def("l")],
            "KeySchema": [hash("pk"), range("sk")],
            "GlobalSecondaryIndexes": [
                {"IndexName": "gkx", "KeySchema": [hash("g")], "Projection": {"ProjectionType": "KEYS_ONLY"}},
                {"IndexName": "gix", "KeySchema": [hash("g")],
                 "Projection": {"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a"]}}
            ],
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
    let mut items: Vec<Value> = SIZES.iter().map(|(i, b)| item(i, *b)).collect();
    items.push(json!({
        "pk": s("p8"), "sk": s("0"), "l": s("0"), "g": s("g8"), "a": s("a"),
        "small": s("s"), "c": s("cv"), "d": s(&"y".repeat(200)),
    }));
    for it in items {
        let _ = crate::handle_put_item(json!({"TableName": "tbl", "Item": it}), &ctx)
            .await
            .expect("PutItem");
    }
    ctx
}

fn gsi(extra: &Value) -> Value {
    let mut body = json!({
        "TableName": "tbl", "IndexName": "gix", "KeyConditionExpression": "g = :g",
        "ExpressionAttributeValues": {":g": s("g1")}, "ReturnConsumedCapacity": "INDEXES",
    });
    merge(&mut body, extra);
    body
}

fn lsi(extra: &Value) -> Value {
    let mut body = json!({
        "TableName": "tbl", "IndexName": "lkx", "KeyConditionExpression": "pk = :p",
        "ExpressionAttributeValues": {":p": s("p9")}, "ReturnConsumedCapacity": "INDEXES",
        "ConsistentRead": true,
    });
    merge(&mut body, extra);
    body
}

fn merge(body: &mut Value, extra: &Value) {
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
}

async fn answer(ctx: &OperationContext, body: Value) -> Result<Value, String> {
    crate::handle_query(body, ctx)
        .await
        .map(|r| r.body)
        .map_err(|e| e.message().to_owned())
}

fn refused(attrs: &str, index: &str) -> String {
    format!(
        "One or more parameter values were invalid: Global secondary index {index} does not project [{attrs}]"
    )
}

#[tokio::test]
async fn a_gsi_query_that_projects_an_unprojected_attribute_is_refused() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let legacy = |attrs: Value| {
        json!({
            "TableName": "tbl", "IndexName": "gix",
            "KeyConditions": {"g": {"ComparisonOperator": "EQ", "AttributeValueList": [s("g1")]}},
            "AttributesToGet": attrs,
        })
    };
    let rows = [
        (
            gsi(&json!({"ProjectionExpression": "pk, c"})),
            refused("c", "gix"),
        ),
        (
            gsi(&json!({"ProjectionExpression": "d, c, small"})),
            refused("d, c, small", "gix"),
        ),
        (
            gsi(&json!({"ProjectionExpression": "#n", "ExpressionAttributeNames": {"#n": "c"}})),
            refused("c", "gix"),
        ),
        (
            gsi(&json!({"ProjectionExpression": "c[0], a.x"})),
            refused("c", "gix"),
        ),
        (
            gsi(&json!({"IndexName": "gkx", "ProjectionExpression": "a"})),
            refused("a", "gkx"),
        ),
        (legacy(json!(["c", "pk"])), refused("c", "gix")),
        (legacy(json!(["d", "c"])), refused("d, c", "gix")),
        (
            gsi(&json!({"Select": "SPECIFIC_ATTRIBUTES", "ProjectionExpression": "c"})),
            refused("c", "gix"),
        ),
        (
            gsi(&json!({"ProjectionExpression": "c",
                "ExclusiveStartKey": {"pk": s("p9"), "sk": s("0"), "g": s("g1")}})),
            refused("c", "gix"),
        ),
    ];
    for (body, expected) in rows {
        assert_eq!(answer(&ctx, body.clone()).await, Err(expected), "{body}");
    }
    // The GSI copies propagate after the writes, so the answer is not checked
    // for its items here, only for passing the check.
    let ok = answer(&ctx, gsi(&json!({"ProjectionExpression": "a, g, pk, sk"}))).await;
    assert!(ok.is_ok(), "{ok:?}");
}

#[tokio::test]
async fn the_gsi_refusal_comes_after_the_other_checks() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let rows = [
        (
            json!({"ConsistentRead": true}),
            "Consistent reads are not supported on global secondary indexes",
        ),
        (
            json!({"ExclusiveStartKey": {"pk": s("p9"), "sk": s("0")}}),
            "The provided starting key is invalid",
        ),
        (
            json!({"ExclusiveStartKey": {"pk": s("p9"), "sk": s("0"), "g": s("zz")}}),
            "The provided starting key is outside query boundaries based on provided conditions",
        ),
        (
            json!({"ExpressionAttributeValues": {":g": {"N": "1"}}}),
            "One or more parameter values were invalid: Condition parameter type does not match schema type",
        ),
        (
            json!({"KeyConditionExpression": "pk = :g"}),
            "Query condition missed key schema element: g",
        ),
        (
            json!({"ProjectionExpression": "c, g.x"}),
            "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: g",
        ),
    ];
    for (extra, expected) in rows {
        let mut body = gsi(&json!({"ProjectionExpression": "c"}));
        merge(&mut body, &extra);
        let got = answer(&ctx, body).await.unwrap_err();
        assert!(got.starts_with(expected), "{extra}: {got}");
    }
}

/// `(ConsumedCapacity total, Table arm, index arm)` of an `INDEXES` answer.
type Arms = (f64, f64, f64);

/// The [`Arms`] of an `INDEXES` answer.
fn units(answer: &Value, index: &str) -> Arms {
    let cc = &answer["ConsumedCapacity"];
    (
        cc["CapacityUnits"].as_f64().unwrap(),
        cc["Table"]["CapacityUnits"].as_f64().unwrap(),
        cc["LocalSecondaryIndexes"][index]["CapacityUnits"]
            .as_f64()
            .unwrap(),
    )
}

#[tokio::test]
async fn an_lsi_query_reads_unprojected_attributes_from_the_table() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let atg = json!({
        "TableName": "tbl", "IndexName": "lkx", "ReturnConsumedCapacity": "INDEXES", "ConsistentRead": true,
        "KeyConditions": {"pk": {"ComparisonOperator": "EQ", "AttributeValueList": [s("p9")]}},
        "AttributesToGet": ["d", "sk"],
    });
    let rows: [(Value, &str, usize, Arms); 15] = [
        (
            lsi(&json!({"ProjectionExpression": "small"})),
            "lkx",
            3,
            (7.0, 6.0, 1.0),
        ),
        (
            lsi(&json!({"ProjectionExpression": "small", "ConsistentRead": false})),
            "lkx",
            3,
            (3.5, 3.0, 0.5),
        ),
        (
            lsi(&json!({"Select": "ALL_ATTRIBUTES"})),
            "lkx",
            3,
            (7.0, 6.0, 1.0),
        ),
        (atg, "lkx", 3, (7.0, 6.0, 1.0)),
        (
            lsi(&json!({"ProjectionExpression": "small", "ScanIndexForward": false})),
            "lkx",
            3,
            (7.0, 6.0, 1.0),
        ),
        (
            lsi(&json!({"Select": "SPECIFIC_ATTRIBUTES", "ProjectionExpression": "small.x, d[0]"})),
            "lkx",
            3,
            (7.0, 6.0, 1.0),
        ),
        (
            lsi(&json!({"ProjectionExpression": "nope"})),
            "lkx",
            3,
            (7.0, 6.0, 1.0),
        ),
        (
            lsi(
                &json!({"ProjectionExpression": "small", "KeyConditionExpression": "pk = :p AND l > :z",
                "ExpressionAttributeValues": {":p": s("p9"), ":z": s("0")}}),
            ),
            "lkx",
            2,
            (6.0, 5.0, 1.0),
        ),
        (
            lsi(
                &json!({"ProjectionExpression": "small", "ExpressionAttributeValues": {":p": s("p8")},
                "ConsistentRead": false}),
            ),
            "lkx",
            1,
            (1.0, 0.5, 0.5),
        ),
        (
            lsi(&json!({"IndexName": "lix", "ProjectionExpression": "a, small"})),
            "lix",
            3,
            (7.0, 6.0, 1.0),
        ),
        (
            lsi(
                &json!({"IndexName": "lix", "ProjectionExpression": "a, small", "ConsistentRead": false}),
            ),
            "lix",
            3,
            (3.5, 3.0, 0.5),
        ),
        (
            lsi(
                &json!({"ProjectionExpression": "small", "ExpressionAttributeValues": {":p": s("missing")}}),
            ),
            "lkx",
            0,
            (2.0, 1.0, 1.0),
        ),
        (
            lsi(
                &json!({"ProjectionExpression": "small", "ExpressionAttributeValues": {":p": s("missing")},
                "ConsistentRead": false}),
            ),
            "lkx",
            0,
            (1.0, 0.5, 0.5),
        ),
        // Served by the index alone.
        (
            lsi(&json!({"ProjectionExpression": "sk"})),
            "lkx",
            3,
            (1.0, 0.0, 1.0),
        ),
        (
            lsi(&json!({"IndexName": "lix", "ProjectionExpression": "a"})),
            "lix",
            3,
            (1.0, 0.0, 1.0),
        ),
    ];
    for (body, index, count, expected) in rows {
        let got = answer(&ctx, body.clone()).await.unwrap();
        assert_eq!(got["Count"], count, "{body}");
        assert_eq!(units(&got, index), expected, "{body}");
    }
    assert_eq!(totals(&ctx).await, [1.0, 1.0, 7.0]);
}

/// The totals of `Select` `COUNT`, then `ProjectionExpression` `sk` and
/// `small` with `TOTAL`: the first two read no item, the last gives the sum
/// of the arms (measured: 1, 1 and 7).
async fn totals(ctx: &OperationContext) -> Vec<f64> {
    let mut out = Vec::new();
    for extra in [
        json!({"Select": "COUNT"}),
        json!({"ProjectionExpression": "sk", "ReturnConsumedCapacity": "TOTAL"}),
        json!({"ProjectionExpression": "small", "ReturnConsumedCapacity": "TOTAL"}),
    ] {
        let got = answer(ctx, lsi(&extra)).await.unwrap();
        if extra["ReturnConsumedCapacity"] == "TOTAL" {
            assert!(got["ConsumedCapacity"].get("Table").is_none(), "{extra}");
        }
        out.push(got["ConsumedCapacity"]["CapacityUnits"].as_f64().unwrap());
    }
    out
}

#[tokio::test]
async fn the_items_come_from_the_table() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let got = answer(&ctx, lsi(&json!({"ProjectionExpression": "small, sk"})))
        .await
        .unwrap();
    assert_eq!(
        got["Items"],
        json!([
            {"small": s("s"), "sk": s("0")},
            {"small": s("s"), "sk": s("1")},
            {"small": s("s"), "sk": s("2")},
        ])
    );
    let whole = answer(&ctx, lsi(&json!({"Select": "ALL_ATTRIBUTES", "Limit": 1})))
        .await
        .unwrap();
    assert_eq!(whole["Items"], json!([item("0", 1024)]));
    assert_eq!(units(&whole, "lkx"), (2.0, 1.0, 1.0));
}

#[tokio::test]
async fn a_limit_ends_the_page_where_it_ends_without_the_read() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let first = answer(
        &ctx,
        lsi(&json!({"ProjectionExpression": "small", "Limit": 2})),
    )
    .await
    .unwrap();
    assert_eq!(first["Count"], 2);
    assert_eq!(
        first["LastEvaluatedKey"],
        json!({"pk": s("p9"), "sk": s("1"), "l": s("1")})
    );
    assert_eq!(units(&first, "lkx"), (4.0, 3.0, 1.0));
    let rest = answer(
        &ctx,
        lsi(&json!({"ProjectionExpression": "small", "Limit": 2,
            "ExclusiveStartKey": first["LastEvaluatedKey"].clone()})),
    )
    .await
    .unwrap();
    assert_eq!(rest["Count"], 1);
    assert!(rest.get("LastEvaluatedKey").is_none());
    assert_eq!(units(&rest, "lkx"), (4.0, 3.0, 1.0));
}

/// Fifteen items of 100,000 bytes, each with an `a` of 50,000 bytes that
/// the `INCLUDE` LSI holds. Measured in us-east-1 (two sends, on items of
/// this shape): a consistent Query that reads the items gets pages of 7, 7
/// and 1 on the `INCLUDE` LSI and 11 and 4 on the `KEYS_ONLY` one; one served
/// by the index gets the 15 on one page.
#[tokio::test]
async fn an_item_read_counts_toward_the_page() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    for i in 0..15 {
        let mut it = json!({
            "pk": s("q"), "sk": s(&format!("{i:02}")), "l": s(&format!("{i:02}")),
            "small": s("g1"), "a": s(&format!("i{}", "x".repeat(49_999))),
        });
        let used: usize = it
            .as_object()
            .unwrap()
            .iter()
            .map(|(k, v)| k.len() + v["S"].as_str().unwrap().len())
            .sum();
        it["d"] = s(&"x".repeat(100_000 - used - 1));
        let _ = crate::handle_put_item(json!({"TableName": "tbl", "Item": it}), &ctx)
            .await
            .expect("PutItem");
    }
    let pages = |index: &'static str, projection: &'static str| {
        let ctx = &ctx;
        async move {
            let mut sizes = Vec::new();
            let mut start: Option<Value> = None;
            loop {
                let mut body = lsi(
                    &json!({"IndexName": index, "ProjectionExpression": projection,
                    "ExpressionAttributeValues": {":p": s("q")}}),
                );
                if let Some(key) = start.take() {
                    body["ExclusiveStartKey"] = key;
                }
                let got = answer(ctx, body).await.unwrap();
                sizes.push(got["Count"].as_u64().unwrap());
                match got.get("LastEvaluatedKey") {
                    Some(key) => start = Some(key.clone()),
                    None => break,
                }
            }
            sizes
        }
    };
    assert_eq!(pages("lix", "small").await, [7, 7, 1]);
    assert_eq!(pages("lkx", "small").await, [11, 4]);
    assert_eq!(pages("lix", "a").await, [15]);
}

/// The table read is metered: the units the throttle and the
/// `ConsumedReadCapacityUnits` metric see are the page total, table arm
/// included, whether or not the client asked for `ConsumedCapacity`.
#[tokio::test]
async fn the_table_read_counts_in_the_dispatch_metrics() {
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
        let got = crate::handle_query(lsi(&extra), &ctx).await.unwrap();
        assert!(
            (got.metrics.read_capacity_units - rcu).abs() < f64::EPSILON,
            "{extra}: {}",
            got.metrics.read_capacity_units
        );
    }
}
