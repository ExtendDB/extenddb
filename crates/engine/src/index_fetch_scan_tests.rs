// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `handle_scan` on a SQLite catalog, against the answers the service gave
//! in us-east-1 on 2026-12-28 (each request twice). The table `tbl` has the
//! key `pk`, `sk`, the GSIs `gkx` (`KEYS_ONLY`), `gix` (`INCLUDE` `a`) on
//! `g` and `gex` (`KEYS_ONLY`) on `ge`, and the LSIs `lkx` (`KEYS_ONLY`),
//! `lix` (`INCLUDE` `a`) and `lax` (`ALL`) on `l` and `lex` (`KEYS_ONLY`) on
//! `le`. No item has `ge` or `le`. It holds three items under `p9` of
//! 1,024, 5,120 and 9,216 bytes and one under `p7` in no index.
//!
//! The service charges a Scan at least a unit for each storage partition it
//! reads, so its answers are compared here on pages that end inside the
//! partition of `p9`: `Limit` 3 on the measured table, which also held an
//! item under `p8` in another partition.

use serde_json::{Value, json};
use tempfile::TempDir;

use extenddb_core::settings_keys::INDEX_PROPAGATION_DELAY_MS;

use crate::OperationContext;
use crate::test_context::catalog_context_with;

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
    item["d"] = s(&"x".repeat(bytes - used(&item) - 1));
    item
}

fn used(item: &Value) -> usize {
    item.as_object()
        .unwrap()
        .iter()
        .map(|(k, v)| k.len() + v["S"].as_str().unwrap().len())
        .sum()
}

async fn table(dir: &TempDir) -> OperationContext {
    // GSI rows applied on the write, so the GSIs hold the items too.
    let ctx = catalog_context_with(dir, &[(INDEX_PROPAGATION_DELAY_MS, "0")]).await;
    let def = |n: &str| json!({"AttributeName": n, "AttributeType": "S"});
    let hash = |n: &str| json!({"AttributeName": n, "KeyType": "HASH"});
    let range = |n: &str| json!({"AttributeName": n, "KeyType": "RANGE"});
    let lsi = |name: &str, key: &str, projection: Value| json!({"IndexName": name, "KeySchema": [hash("pk"), range(key)], "Projection": projection});
    let keys_only = json!({"ProjectionType": "KEYS_ONLY"});
    let include_a = json!({"ProjectionType": "INCLUDE", "NonKeyAttributes": ["a"]});
    crate::handle_create_table(
        json!({
            "TableName": "tbl", "BillingMode": "PAY_PER_REQUEST",
            "AttributeDefinitions": [def("pk"), def("sk"), def("g"), def("l"), def("ge"), def("le")],
            "KeySchema": [hash("pk"), range("sk")],
            "GlobalSecondaryIndexes": [
                {"IndexName": "gkx", "KeySchema": [hash("g")], "Projection": keys_only},
                {"IndexName": "gix", "KeySchema": [hash("g")], "Projection": include_a},
                {"IndexName": "gex", "KeySchema": [hash("ge")], "Projection": keys_only}
            ],
            "LocalSecondaryIndexes": [
                lsi("lkx", "l", keys_only.clone()),
                lsi("lix", "l", include_a.clone()),
                lsi("lex", "le", keys_only.clone()),
                lsi("lax", "l", json!({"ProjectionType": "ALL"})),
            ]
        }),
        &ctx,
    )
    .await
    .expect("CreateTable");
    let mut items: Vec<Value> = SIZES.iter().map(|(i, b)| item(i, *b)).collect();
    items.push(json!({"pk": s("p7"), "sk": s("0"), "small": s("s"), "c": s("cv7")}));
    for it in items {
        put(&ctx, it).await;
    }
    ctx
}

async fn put(ctx: &OperationContext, item: Value) {
    let _ = crate::handle_put_item(json!({"TableName": "tbl", "Item": item}), ctx)
        .await
        .expect("PutItem");
}

fn scan(index: &str, extra: &Value) -> Value {
    let mut body =
        json!({"TableName": "tbl", "IndexName": index, "ReturnConsumedCapacity": "INDEXES"});
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    body
}

async fn answer(ctx: &OperationContext, body: Value) -> Result<Value, String> {
    crate::handle_scan(body, ctx)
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
async fn a_gsi_scan_that_projects_an_unprojected_attribute_is_refused() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let start = json!({"pk": s("p9"), "sk": s("0"), "g": s("g1")});
    let rows = [
        (
            scan("gix", &json!({"ProjectionExpression": "pk, c"})),
            refused("c", "gix"),
        ),
        (
            scan("gix", &json!({"ProjectionExpression": "d, c, small"})),
            refused("d, c, small", "gix"),
        ),
        (
            scan(
                "gix",
                &json!({"ProjectionExpression": "#n", "ExpressionAttributeNames": {"#n": "c"}}),
            ),
            refused("c", "gix"),
        ),
        (
            scan("gix", &json!({"ProjectionExpression": "c.x, a"})),
            refused("c", "gix"),
        ),
        (
            scan("gix", &json!({"ProjectionExpression": "c.x, c.y"})),
            refused("c", "gix"),
        ),
        (
            scan("gkx", &json!({"ProjectionExpression": "a"})),
            refused("a", "gkx"),
        ),
        (
            scan("gix", &json!({"AttributesToGet": ["c", "pk"]})),
            refused("c", "gix"),
        ),
        (
            scan("gix", &json!({"AttributesToGet": ["d", "c"]})),
            refused("d, c", "gix"),
        ),
        (
            scan(
                "gix",
                &json!({"Select": "SPECIFIC_ATTRIBUTES", "ProjectionExpression": "c"}),
            ),
            refused("c", "gix"),
        ),
        // A filter's attributes are not named; an empty index is refused too.
        (
            scan(
                "gix",
                &json!({"ProjectionExpression": "d", "FilterExpression": "c = :c",
                "ExpressionAttributeValues": {":c": s("cv0")}}),
            ),
            refused("d", "gix"),
        ),
        (
            scan("gex", &json!({"ProjectionExpression": "small"})),
            refused("small", "gex"),
        ),
        (
            scan(
                "gix",
                &json!({"ProjectionExpression": "c", "Segment": 1, "TotalSegments": 2}),
            ),
            refused("c", "gix"),
        ),
    ];
    for (body, expected) in rows {
        assert_eq!(answer(&ctx, body.clone()).await, Err(expected), "{body}");
    }
    let ok = answer(
        &ctx,
        scan("gix", &json!({"ProjectionExpression": "a, g, pk, sk"})),
    )
    .await
    .unwrap();
    assert_eq!((&ok["Count"], &ok["ScannedCount"]), (&json!(3), &json!(3)));
    assert_eq!(ok["Items"][0]["a"], s("a0"), "{ok}");
    // A filter on an attribute the index does not hold is served, and is
    // evaluated on the index entry, which does not hold it (measured: Count
    // 0, ScannedCount 4 on the four items of the measured index).
    let ok = answer(
        &ctx,
        scan(
            "gix",
            &json!({"FilterExpression": "c = :c", "ExpressionAttributeValues": {":c": s("cv0")}}),
        ),
    )
    .await
    .unwrap();
    assert_eq!((&ok["Count"], &ok["ScannedCount"]), (&json!(0), &json!(3)));
    // Ahead of every ExclusiveStartKey check: a key without the index key, a
    // key for either segment, a key with another index key value.
    for extra in [
        json!({"ExclusiveStartKey": {"pk": s("p9"), "sk": s("0")}}),
        json!({"ExclusiveStartKey": start.clone()}),
        json!({"ExclusiveStartKey": start.clone(), "Segment": 0, "TotalSegments": 2}),
        json!({"ExclusiveStartKey": start.clone(), "Segment": 1, "TotalSegments": 2}),
        json!({"ExclusiveStartKey": {"pk": s("p9"), "sk": s("0"), "g": s("zz")}}),
    ] {
        let mut body = scan("gix", &json!({"ProjectionExpression": "c"}));
        for (k, v) in extra.as_object().unwrap() {
            body[k] = v.clone();
        }
        assert_eq!(
            answer(&ctx, body).await,
            Err(refused("c", "gix")),
            "{extra}"
        );
    }
}

#[tokio::test]
async fn the_gsi_refusal_comes_after_the_request_checks() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let rows = [
        (
            json!({"ConsistentRead": true}),
            "Consistent reads are not supported on global secondary indexes",
        ),
        (
            json!({"Limit": 0}),
            "1 validation error detected: Value at 'Limit' failed to satisfy constraint",
        ),
        (
            json!({"ProjectionExpression": "c, g.x"}),
            "Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: g",
        ),
        (
            json!({"Segment": 0}),
            "The TotalSegments parameter is required but was not present in the request",
        ),
        (
            json!({"Select": "COUNT"}),
            "1 validation error detected: Cannot specify the ProjectionExpression when choosing to get only the Count",
        ),
        (
            json!({"ExpressionAttributeNames": {"#u": "u"}}),
            "Value provided in ExpressionAttributeNames unused in expressions: keys: {#u}",
        ),
        (
            json!({"ExpressionAttributeValues": {":zz": s("z")}}),
            "ExpressionAttributeValues can only be specified when using expressions",
        ),
        (
            json!({"FilterExpression": "a = "}),
            "Invalid FilterExpression: Syntax error; token: \"<EOF>\", near: \"= \"",
        ),
        (
            json!({"Select": "ALL_ATTRIBUTES"}),
            "1 validation error detected: Cannot specify the ProjectionExpression when choosing to get ALL_ATTRIBUTES",
        ),
        (
            json!({"ReturnConsumedCapacity": "BAD"}),
            "1 validation error detected: Value 'BAD' at 'returnConsumedCapacity' failed to satisfy constraint: Member must satisfy enum value set: [INDEXES, TOTAL, NONE]",
        ),
        // The service's text; this message goes on to name the two values.
        (
            json!({"Segment": 2, "TotalSegments": 2}),
            "The Segment parameter is zero-based and must be less than parameter TotalSegments",
        ),
    ];
    for (extra, expected) in rows {
        let mut body = scan("gix", &json!({"ProjectionExpression": "c"}));
        for (k, v) in extra.as_object().unwrap() {
            body[k] = v.clone();
        }
        let got = answer(&ctx, body).await.unwrap_err();
        assert!(got.starts_with(expected), "{extra}: {got}");
    }
}

/// `(ConsumedCapacity total, Table arm, index arm)` of an `INDEXES` answer.
type Arms = (f64, f64, f64);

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

/// A page of `Limit` 3 of `index`, consistent unless `extra` says otherwise.
fn page(index: &str, extra: &Value) -> Value {
    let mut body = scan(index, &json!({"Limit": 3, "ConsistentRead": true}));
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    body
}

#[tokio::test]
async fn an_lsi_scan_reads_unprojected_attributes_from_the_table() {
    let dir = TempDir::new().unwrap();
    let ctx = table(&dir).await;
    let eventual = json!({"ConsistentRead": false});
    let small = |more: Value| {
        let mut extra = json!({"ProjectionExpression": "small"});
        for (k, v) in more.as_object().unwrap() {
            extra[k] = v.clone();
        }
        extra
    };
    let filter = |text: &str, value: &str| json!({"FilterExpression": text, "ExpressionAttributeValues": {":v": s(value)}});
    let rows: Vec<(&str, Value, (u64, u64), Arms)> = vec![
        ("lkx", small(json!({})), (3, 3), (7.0, 6.0, 1.0)),
        ("lkx", small(eventual.clone()), (3, 3), (3.5, 3.0, 0.5)),
        // Eventually consistent when ConsistentRead is absent.
        (
            "lkx",
            json!({"ProjectionExpression": "small", "ConsistentRead": null}),
            (3, 3),
            (3.5, 3.0, 0.5),
        ),
        (
            "lkx",
            json!({"Select": "ALL_ATTRIBUTES"}),
            (3, 3),
            (7.0, 6.0, 1.0),
        ),
        (
            "lkx",
            json!({"Select": "ALL_ATTRIBUTES", "ConsistentRead": false}),
            (3, 3),
            (3.5, 3.0, 0.5),
        ),
        (
            "lkx",
            json!({"AttributesToGet": ["d", "sk"]}),
            (3, 3),
            (7.0, 6.0, 1.0),
        ),
        (
            "lix",
            json!({"ProjectionExpression": "a, small"}),
            (3, 3),
            (7.0, 6.0, 1.0),
        ),
        (
            "lix",
            json!({"ProjectionExpression": "a, small", "ConsistentRead": false}),
            (3, 3),
            (3.5, 3.0, 0.5),
        ),
        (
            "lkx",
            json!({"Select": "SPECIFIC_ATTRIBUTES", "ProjectionExpression": "small.x, d[0]"}),
            (3, 3),
            (7.0, 6.0, 1.0),
        ),
        (
            "lkx",
            json!({"ProjectionExpression": "nope"}),
            (3, 3),
            (7.0, 6.0, 1.0),
        ),
        (
            "lkx",
            json!({"ProjectionExpression": "small", "Segment": 0, "TotalSegments": 1}),
            (3, 3),
            (7.0, 6.0, 1.0),
        ),
        // The filter sees the table item when the page reads it.
        (
            "lkx",
            small(
                json!({"FilterExpression": "l > :v", "ExpressionAttributeValues": {":v": s("0")}}),
            ),
            (2, 3),
            (7.0, 6.0, 1.0),
        ),
        (
            "lkx",
            {
                let mut f = filter("sk = :v", "1");
                f["Select"] = json!("ALL_ATTRIBUTES");
                f
            },
            (1, 3),
            (7.0, 6.0, 1.0),
        ),
        (
            "lkx",
            small(filter("small = :v", "s")),
            (3, 3),
            (7.0, 6.0, 1.0),
        ),
        // Served by the index alone: the filter sees the index entry.
        ("lkx", filter("small = :v", "s"), (0, 3), (1.0, 0.0, 1.0)),
        (
            "lkx",
            {
                let mut f = filter("small = :v", "s");
                f["Select"] = json!("COUNT");
                f
            },
            (0, 3),
            (1.0, 0.0, 1.0),
        ),
        (
            "lkx",
            json!({"ScanFilter": {"small": {"ComparisonOperator": "EQ", "AttributeValueList": [s("s")]}}}),
            (0, 3),
            (1.0, 0.0, 1.0),
        ),
        (
            "lix",
            json!({"ProjectionExpression": "a"}),
            (3, 3),
            (1.0, 0.0, 1.0),
        ),
        (
            "lix",
            json!({"ProjectionExpression": "a", "ConsistentRead": false}),
            (3, 3),
            (0.5, 0.0, 0.5),
        ),
        (
            "lkx",
            json!({"ProjectionExpression": "sk"}),
            (3, 3),
            (1.0, 0.0, 1.0),
        ),
        ("lkx", json!({}), (3, 3), (1.0, 0.0, 1.0)),
        ("lkx", json!({"Select": "COUNT"}), (3, 3), (1.0, 0.0, 1.0)),
        (
            "lkx",
            json!({"Select": "COUNT", "ConsistentRead": false}),
            (3, 3),
            (0.5, 0.0, 0.5),
        ),
        (
            "lkx",
            json!({"Select": "ALL_PROJECTED_ATTRIBUTES"}),
            (3, 3),
            (1.0, 0.0, 1.0),
        ),
        // An ALL LSI holds every attribute.
        ("lax", small(json!({})), (3, 3), (4.0, 0.0, 4.0)),
        (
            "lax",
            json!({"Select": "ALL_ATTRIBUTES"}),
            (3, 3),
            (4.0, 0.0, 4.0),
        ),
    ];
    let last = json!({"pk": s("p9"), "sk": s("2"), "l": s("2")});
    for (index, extra, (count, scanned), expected) in rows {
        let mut body = page(index, &extra);
        if extra.get("ConsistentRead") == Some(&Value::Null) {
            body.as_object_mut().unwrap().remove("ConsistentRead");
        }
        let got = answer(&ctx, body.clone()).await.unwrap();
        assert_eq!(
            (got["Count"].as_u64(), got["ScannedCount"].as_u64()),
            (Some(count), Some(scanned)),
            "{body}"
        );
        assert_eq!(units(&got, index), expected, "{body}");
        assert_eq!(got["LastEvaluatedKey"], last, "{body}");
    }
    for (extra, total) in [
        (
            json!({"ProjectionExpression": "small", "ReturnConsumedCapacity": "TOTAL"}),
            7.0,
        ),
        (
            json!({"ProjectionExpression": "small", "ReturnConsumedCapacity": "TOTAL", "ConsistentRead": false}),
            3.5,
        ),
    ] {
        let got = answer(&ctx, page("lkx", &extra)).await.unwrap();
        assert!(got["ConsumedCapacity"].get("Table").is_none(), "{extra}");
        assert_eq!(
            got["ConsumedCapacity"]["CapacityUnits"].as_f64(),
            Some(total),
            "{extra}"
        );
    }
}

#[path = "index_fetch_scan_page_tests.rs"]
mod page_tests;
