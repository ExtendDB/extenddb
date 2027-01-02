// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Capacity throttling tests — mirrors Java `CapacityThrottlingTests`.

use crate::test_base::*;
use crate::vector_index_unsupported::call;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, KeySchemaElement, KeyType, ProvisionedThroughput,
    ReturnConsumedCapacity, ScalarAttributeType,
};

async fn create_on_demand_table(name: &str) {
    let c = client();
    c.create_table()
        .table_name(name)
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("pk")
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("pk")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .billing_mode(BillingMode::PayPerRequest)
        .send()
        .await
        .unwrap();
    wait_for_active(c, name).await;
}

async fn create_provisioned_table(name: &str, rcu: i64, wcu: i64) {
    let c = client();
    c.create_table()
        .table_name(name)
        .key_schema(
            KeySchemaElement::builder()
                .attribute_name("pk")
                .key_type(KeyType::Hash)
                .build()
                .unwrap(),
        )
        .attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name("pk")
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        )
        .billing_mode(BillingMode::Provisioned)
        .provisioned_throughput(
            ProvisionedThroughput::builder()
                .read_capacity_units(rcu)
                .write_capacity_units(wcu)
                .build()
                .unwrap(),
        )
        .send()
        .await
        .unwrap();
    wait_for_active(c, name).await;
}

#[tokio::test]
async fn get_item_consumed_capacity_total() {
    let c = client();
    let table = format!("CapGet_{}", ts());
    create_on_demand_table(&table).await;

    c.put_item()
        .table_name(&table)
        .item("pk", s("cap_test_1"))
        .item("data", s("some data value"))
        .send()
        .await
        .unwrap();

    let resp = c
        .get_item()
        .table_name(&table)
        .key("pk", s("cap_test_1"))
        .return_consumed_capacity(ReturnConsumedCapacity::Total)
        .send()
        .await
        .unwrap();

    let cap = resp.consumed_capacity().unwrap();
    assert_eq!(cap.table_name().unwrap(), table.as_str());
    assert!(cap.capacity_units().unwrap() > 0.0);

    c.delete_table().table_name(&table).send().await.ok();
}

#[tokio::test]
async fn put_item_consumed_capacity_total() {
    let c = client();
    let table = format!("CapPut_{}", ts());
    create_on_demand_table(&table).await;

    let resp = c
        .put_item()
        .table_name(&table)
        .item("pk", s("cap_test_2"))
        .item("data", s("write data"))
        .return_consumed_capacity(ReturnConsumedCapacity::Total)
        .send()
        .await
        .unwrap();

    let cap = resp.consumed_capacity().unwrap();
    assert_eq!(cap.table_name().unwrap(), table.as_str());
    assert!(cap.capacity_units().unwrap() > 0.0);

    c.delete_table().table_name(&table).send().await.ok();
}

#[tokio::test]
async fn scan_consumed_capacity_total() {
    let c = client();
    let table = format!("CapScan_{}", ts());
    create_on_demand_table(&table).await;

    for i in 0..3 {
        c.put_item()
            .table_name(&table)
            .item("pk", s(&format!("scan_cap_{i}")))
            .send()
            .await
            .unwrap();
    }

    let resp = c
        .scan()
        .table_name(&table)
        .return_consumed_capacity(ReturnConsumedCapacity::Total)
        .send()
        .await
        .unwrap();

    let cap = resp.consumed_capacity().unwrap();
    assert!(cap.capacity_units().unwrap() > 0.0);

    c.delete_table().table_name(&table).send().await.ok();
}

#[tokio::test]
async fn no_consumed_capacity_by_default() {
    let c = client();
    let table = format!("CapNone_{}", ts());
    create_on_demand_table(&table).await;

    c.put_item()
        .table_name(&table)
        .item("pk", s("no_cap_test"))
        .send()
        .await
        .unwrap();

    let resp = c
        .get_item()
        .table_name(&table)
        .key("pk", s("no_cap_test"))
        .send()
        .await
        .unwrap();

    assert!(resp.consumed_capacity().is_none());

    c.delete_table().table_name(&table).send().await.ok();
}

#[tokio::test]
async fn per_partition_write_throttling() {
    let c = client();
    let table = format!("ThrottlePartW_{}", ts());
    // Use a provisioned table with 1 WCU so the per-table bucket (1 token)
    // is exhausted quickly, making per-partition throttling observable.
    create_provisioned_table(&table, 100, 1).await;

    let big_value = "x".repeat(10_000); // ~10 KB = 10 WCU per write
    let mut throttled = 0u32;
    let mut succeeded = 0u32;

    for i in 0..50 {
        match c
            .put_item()
            .table_name(&table)
            .item("pk", s("hot_partition"))
            .item("data", s(&big_value))
            .item("seq", n(i))
            .send()
            .await
        {
            Ok(_) => succeeded += 1,
            Err(e) => {
                let code = err_code(&e).unwrap_or("");
                if code.contains("ProvisionedThroughputExceeded")
                    || code.contains("ThrottlingException")
                {
                    throttled += 1;
                }
            }
        }
    }

    assert!(
        throttled > 0,
        "Expected some writes throttled. Succeeded: {succeeded}, Throttled: {throttled}"
    );

    c.delete_table().table_name(&table).send().await.ok();
}

#[tokio::test]
async fn provisioned_table_write_throttling() {
    // Real DynamoDB has burst capacity that absorbs 50 rapid writes at 1 WCU.
    if is_real_dynamodb() {
        return;
    }
    let c = client();
    let table = format!("ThrottleProvW_{}", ts());
    create_provisioned_table(&table, 5, 1).await;

    let mut throttled = 0u32;
    let mut succeeded = 0u32;

    for i in 0..50 {
        match c
            .put_item()
            .table_name(&table)
            .item("pk", s(&format!("prov_key_{i}")))
            .item("data", s(&format!("value_{i}")))
            .send()
            .await
        {
            Ok(_) => succeeded += 1,
            Err(e) => {
                let code = err_code(&e).unwrap_or("");
                if code.contains("ProvisionedThroughputExceeded")
                    || code.contains("ThrottlingException")
                {
                    throttled += 1;
                }
            }
        }
    }

    assert!(
        throttled > 0,
        "Expected some writes throttled (1 WCU). Succeeded: {succeeded}, Throttled: {throttled}"
    );

    c.delete_table().table_name(&table).send().await.ok();
}

#[tokio::test]
async fn provisioned_table_read_throttling() {
    // Real DynamoDB has burst capacity that absorbs 50 rapid reads at 1 RCU.
    if is_real_dynamodb() {
        return;
    }
    let c = client();
    let table = format!("ThrottleProvR_{}", ts());
    create_provisioned_table(&table, 1, 5).await;

    c.put_item()
        .table_name(&table)
        .item("pk", s("read_throttle_key"))
        .item("data", s("value"))
        .send()
        .await
        .unwrap();

    let mut throttled = 0u32;
    let mut succeeded = 0u32;

    for _ in 0..50 {
        match c
            .get_item()
            .table_name(&table)
            .key("pk", s("read_throttle_key"))
            .consistent_read(true)
            .send()
            .await
        {
            Ok(_) => succeeded += 1,
            Err(e) => {
                let code = err_code(&e).unwrap_or("");
                if code.contains("ProvisionedThroughputExceeded")
                    || code.contains("ThrottlingException")
                {
                    throttled += 1;
                }
            }
        }
    }

    assert!(
        throttled > 0,
        "Expected some reads throttled (1 RCU). Succeeded: {succeeded}, Throttled: {throttled}"
    );

    c.delete_table().table_name(&table).send().await.ok();
}

/// An on-demand table with partition key `zpk` and sort key `ask`, so the sort
/// key sorts before the partition key.
async fn create_on_demand_composite_table(name: &str) {
    let c = client();
    let key = |n: &str, t: KeyType| {
        KeySchemaElement::builder()
            .attribute_name(n)
            .key_type(t)
            .build()
            .unwrap()
    };
    let attr = |n: &str| {
        AttributeDefinition::builder()
            .attribute_name(n)
            .attribute_type(ScalarAttributeType::S)
            .build()
            .unwrap()
    };
    c.create_table()
        .table_name(name)
        .key_schema(key("zpk", KeyType::Hash))
        .key_schema(key("ask", KeyType::Range))
        .attribute_definitions(attr("zpk"))
        .attribute_definitions(attr("ask"))
        .billing_mode(BillingMode::PayPerRequest)
        .send()
        .await
        .unwrap();
    wait_for_active(c, name).await;
}

/// Sends one request as raw JSON, so the attributes reach the server in the
/// order written, and returns the HTTP status and the error `__type`, or None
/// for a 200.
async fn raw(target: &str, body: &str) -> (u16, Option<String>) {
    let (status, text) = call(target, body).await;
    let error = (status != 200).then(|| {
        let v: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
        let t = v["__type"].as_str().unwrap_or(&text);
        t.rsplit('#').next().unwrap_or(t).to_owned()
    });
    (status, error)
}

/// The number of `ThrottlingException` answers among `requests`, the class
/// a hot key on an on-demand table gets. Any other error fails the test.
async fn count_throttled(target: &str, requests: impl Iterator<Item = String>) -> u32 {
    let mut throttled = 0;
    for (i, body) in requests.enumerate() {
        match raw(target, &body).await {
            (200, None) => {}
            (400, Some(t)) if t == "ThrottlingException" => throttled += 1,
            other => panic!("{target} {i}: {other:?}"),
        }
    }
    throttled
}

/// Ten 390,000-byte writes (381 WCU each) with `a` written, and sorted, before
/// `pk`. A partition takes 1,000 WCU a second and the table 4,000, so only the
/// partition bucket can refuse them.
fn big_writes(table: &str, pk: fn(u32) -> String, a: fn(u32) -> String) -> Vec<String> {
    let v = "v".repeat(390_000);
    (0..10)
        .map(|i| {
            format!(
                r#"{{"TableName":"{table}","Item":{{"a":{{"S":"{}"}},"pk":{{"S":"{}"}},"v":{{"S":"{v}"}}}}}}"#,
                a(i),
                pk(i)
            )
        })
        .collect()
}

#[tokio::test]
async fn per_partition_write_throttling_follows_the_partition_key() {
    // The service splits a hot partition on its own schedule, so its counts
    // vary between runs.
    if is_real_dynamodb() {
        return;
    }
    let one = format!("ThrottlePkOne_{}", ts());
    let ten = format!("ThrottlePkTen_{}", ts());
    create_on_demand_table(&one).await;
    create_on_demand_table(&ten).await;

    let hot_writes = big_writes(&one, |_| "hot".to_owned(), |i| format!("a{i}"));
    let hot = count_throttled("PutItem", hot_writes.into_iter()).await;
    let cold_writes = big_writes(&ten, |i| format!("cold{i}"), |_| "same".to_owned());
    let cold = count_throttled("PutItem", cold_writes.into_iter()).await;

    client().delete_table().table_name(&one).send().await.ok();
    client().delete_table().table_name(&ten).send().await.ok();
    assert!(hot > 0, "ten writes to one partition: {hot} throttled");
    assert_eq!(cold, 0, "ten writes to ten partitions: {cold} throttled");
}

/// 100 strongly consistent reads of 390,000-byte items (96 RCU each) with the
/// sort key `ask` written, and sorted, before `zpk`. A partition takes 3,000
/// RCU a second and the table 12,000, so only the partition bucket can refuse
/// them.
async fn big_reads(table: &str, zpk: fn(u32) -> String, ask: fn(u32) -> String) -> u32 {
    let v = "v".repeat(390_000);
    for i in 0..10 {
        let item = format!(
            r#"{{"TableName":"{table}","Item":{{"ask":{{"S":"{}"}},"v":{{"S":"{v}"}},"zpk":{{"S":"{}"}}}}}}"#,
            ask(i),
            zpk(i)
        );
        assert_eq!(raw("PutItem", &item).await, (200, None), "put {i}");
        // A hot partition refills 1,000 WCU a second; each write takes 381.
        tokio::time::sleep(std::time::Duration::from_millis(400)).await;
    }
    let reads = (0..100).map(|i| {
        format!(
            r#"{{"TableName":"{table}","Key":{{"ask":{{"S":"{}"}},"zpk":{{"S":"{}"}}}},"ConsistentRead":true,"ProjectionExpression":"zpk"}}"#,
            ask(i % 10),
            zpk(i % 10)
        )
    });
    count_throttled("GetItem", reads).await
}

#[tokio::test]
async fn per_partition_read_throttling_follows_the_partition_key() {
    if is_real_dynamodb() {
        return;
    }
    let one = format!("ThrottlePkReadOne_{}", ts());
    let ten = format!("ThrottlePkReadTen_{}", ts());
    create_on_demand_composite_table(&one).await;
    create_on_demand_composite_table(&ten).await;

    let hot = big_reads(&one, |_| "hot".to_owned(), |i| format!("k{i}")).await;
    let cold = big_reads(&ten, |i| format!("z{i}"), |_| "same".to_owned()).await;

    client().delete_table().table_name(&one).send().await.ok();
    client().delete_table().table_name(&ten).send().await.ok();
    assert!(hot > 0, "100 reads of one partition: {hot} throttled");
    assert_eq!(cold, 0, "100 reads of ten partitions: {cold} throttled");
}

#[tokio::test]
async fn a_key_that_does_not_match_the_schema_is_refused_on_a_busy_partition() {
    if is_real_dynamodb() {
        return;
    }
    let table = format!("ThrottlePkBadKey_{}", ts());
    create_on_demand_table(&table).await;
    let busy = big_writes(&table, |_| "7".to_owned(), |i| format!("a{i}"));
    // All ten writes: with five, the partition refills between them on a slow
    // runner, and none is throttled.
    let throttled = count_throttled("PutItem", busy.into_iter()).await;

    let refused = [
        (
            "PutItem",
            format!(r#"{{"TableName":"{table}","Item":{{"pk":{{"N":"7"}}}}}}"#),
        ),
        (
            "UpdateItem",
            format!(r#"{{"TableName":"{table}","Key":{{"pk":{{"N":"7"}}}}}}"#),
        ),
        (
            "DeleteItem",
            format!(r#"{{"TableName":"{table}","Key":{{"aa":{{"S":"x"}},"pk":{{"S":"7"}}}}}}"#),
        ),
    ];
    let mut answers = Vec::new();
    for (target, body) in &refused {
        answers.push((*target, raw(target, body).await));
    }

    client().delete_table().table_name(&table).send().await.ok();
    assert!(throttled > 0, "the partition was not busy");
    for (target, answer) in answers {
        assert_eq!(
            answer,
            (400, Some("ValidationException".to_owned())),
            "{target}"
        );
    }
}
