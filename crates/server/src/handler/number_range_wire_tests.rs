// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! A capacity figure past the range of a 64-bit float in a request body,
//! driven through `handle_request`: each row is the whole body Amazon DynamoDB
//! answered in us-east-1 on 2026-12-25, 2026-12-28, 2026-12-29 or 2026-12-30 (each
//! request sent twice, the same answer both times).

use serde_json::{Value, json};

use super::throttle_wire_tests::{build_state, call_raw};

const MISSING: &str = "number-range-missing";
const TABLE: &str = "number-range-t";

fn invalid(message: &str) -> Value {
    json!({"__type": "com.amazon.coral.validate#ValidationException", "message": message})
}

fn bounds(unit: &str) -> Value {
    invalid(&format!(
        "Given value 9223372036854775807 for {unit} is out of bounds"
    ))
}

fn minimum(value: &str, unit: &str) -> Value {
    invalid(&format!(
        "1 validation error detected: Value '{value}' at 'provisionedThroughput.{unit}' failed \
         to satisfy constraint: Member must have value greater than or equal to 1"
    ))
}

fn update(read: &str, write: &str) -> String {
    update_member(read, "WriteCapacityUnits", write)
}

fn update_member(read: &str, member: &str, write: &str) -> String {
    format!(
        r#"{{"TableName":"{MISSING}","ProvisionedThroughput":{{"ReadCapacityUnits":{read},"{member}":{write}}}}}"#
    )
}

fn create(table: &str, keys: &str, read: &str, write: &str) -> String {
    format!(
        r#"{{"TableName":"{table}",{keys},"BillingMode":"PROVISIONED","ProvisionedThroughput":{{"ReadCapacityUnits":{read},"WriteCapacityUnits":{write}}}}}"#
    )
}

const ONE_KEY: &str = r#""AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"}]"#;
const TWO_HASH_KEYS: &str = r#""AttributeDefinitions":[{"AttributeName":"pk","AttributeType":"S"},{"AttributeName":"sk","AttributeType":"S"}],"KeySchema":[{"AttributeName":"pk","KeyType":"HASH"},{"AttributeName":"sk","KeyType":"HASH"}]"#;

#[tokio::test]
async fn a_capacity_figure_past_the_float_range_is_read_as_the_service_reads_it() {
    let (state, _) = build_state().await;
    let z400 = format!("1{}", "0".repeat(400));
    let (neg_z400, z400_5) = (format!("-{z400}"), format!("{z400}.5"));
    let wcu = bounds("WriteCapacityUnits");
    let rcu = bounds("ReadCapacityUnits");
    let min = minimum("-9223372036854775808", "writeCapacityUnits");
    let zero = minimum("0", "writeCapacityUnits");
    let refused = json!({"__type": "com.amazon.coral.service#SerializationException"});
    // A token over 100 characters with integer part 0 and 23 zeros or more
    // at the start of its fraction.
    let long = |sign: &str, zeros: usize, len: usize| {
        let head = format!("{sign}0.{}1", "0".repeat(zeros));
        format!("{head}{}e400", "0".repeat(len - head.len() - 4))
    };
    let (long_zero, long_max) = (long("", 23, 101), long("", 23, 100));
    let (long_22, long_neg) = (long("", 22, 101), long("-", 23, 101));
    let long_neg_min = long("-", 23, 100);
    let (long_lead_zero, long_lead_max) = (long("0", 23, 101), long("0", 23, 100));
    // A token over 100 characters with a nonzero integer part reads 0 one
    // exponent later than a shorter one; leading zeros count.
    let pad =
        |head: &str, len: usize| format!("{head}{}e2147483647", "0".repeat(len - head.len() - 11));
    let (long_int_max, long_int_zero) = (pad("1.", 101), pad("1.", 100));
    let (long_int_min, long_lead_int) = (pad("-1.", 101), pad("01.", 101));
    let pt = r#""ProvisionedThroughput":{"ReadCapacityUnits":1e400,"WriteCapacityUnits":5}"#;
    let repeats = [
        update_member("1e400", "ReadCapacityUnits", "5"),
        update_member("5", "ReadCapacityUnits", "1e400"),
        update_member("1e400", "Read\\u0043apacityUnits", "5"),
        format!(r#"{{"TableName":"{MISSING}",{pt},{pt}}}"#),
        format!(r#"{{"TableName":"{MISSING}","TableName":"{MISSING}",{pt}}}"#),
        format!(
            r#"{{"TableName":"{MISSING}",{pt},"StreamSpecification":{{"StreamEnabled":true,"StreamEnabled":true}}}}"#
        ),
    ];
    let siblings = format!(
        r#"{{"TableName":"{MISSING}",{pt},"GlobalSecondaryIndexUpdates":[{{"Update":{{"IndexName":"gix",{}}}}}]}}"#,
        pt.replace("1e400", "5")
    );
    let rows: Vec<(&str, String, &Value)> = vec![
        ("UpdateTable", update("5", "1e400"), &wcu),
        ("UpdateTable", update("5", "1E400"), &wcu),
        ("UpdateTable", update("5", "1.5e400"), &wcu),
        ("UpdateTable", update("5", "1e2147483646"), &wcu),
        ("UpdateTable", update("5", "0.1e2147483647"), &wcu),
        ("UpdateTable", update("5", "1.7976931348623158e308"), &wcu),
        ("UpdateTable", update("5", &z400), &wcu),
        ("UpdateTable", update("5", &z400_5), &wcu),
        ("UpdateTable", update("1e400", "5"), &rcu),
        ("UpdateTable", update(&z400, "5"), &rcu),
        ("UpdateTable", update("5", "-1e400"), &min),
        ("UpdateTable", update("5", &neg_z400), &min),
        ("UpdateTable", update("5", "-1.7976931348623158e308"), &min),
        ("UpdateTable", update("5", "1e2147483647"), &zero),
        ("UpdateTable", update("5", "1E2147483647"), &zero),
        ("UpdateTable", update("5", "10e2147483646"), &zero),
        ("UpdateTable", update("5", &long_zero), &zero),
        ("UpdateTable", update("5", &long_neg), &zero),
        ("UpdateTable", update("5", &long_max), &wcu),
        ("UpdateTable", update("5", &long_22), &wcu),
        ("UpdateTable", update("5", &long_neg_min), &min),
        ("UpdateTable", update("5", &long_lead_zero), &zero),
        ("UpdateTable", update("5", &long_lead_max), &wcu),
        ("UpdateTable", update("5", &long_int_max), &wcu),
        ("UpdateTable", update("5", &long_int_zero), &zero),
        ("UpdateTable", update("5", &long_int_min), &min),
        ("UpdateTable", update("5", &long_lead_int), &wcu),
        ("UpdateTable", update("5", "1e2147483648"), &refused),
        // The retry reads this body, which a debug build once panicked on.
        (
            "DescribeTable",
            r#"{"TableName":"t","X":{"WriteCapacityUnits":1e-9223372036854775808},}"#.to_owned(),
            &refused,
        ),
        ("UpdateTable", siblings.clone(), &rcu),
        (
            "UpdateTable",
            update_member("5", "Write\\u0043apacityUnits", "1e400"),
            &wcu,
        ),
        ("CreateTable", create(TABLE, ONE_KEY, "5", "1e400"), &wcu),
        ("CreateTable", create(TABLE, ONE_KEY, "5", &neg_z400), &min),
        (
            "CreateTable",
            create(TABLE, TWO_HASH_KEYS, "5", "1e400"),
            &wcu,
        ),
        (
            "CreateTable",
            create(TABLE, TWO_HASH_KEYS, "5", &z400),
            &wcu,
        ),
        ("CreateTable", create(TABLE, ONE_KEY, "5", "01e400"), &wcu),
        ("CreateTable", create(TABLE, ONE_KEY, "1e400", "05"), &rcu),
        (
            "CreateTable",
            create(TABLE, ONE_KEY, "1e400", "1e400"),
            &rcu,
        ),
        ("CreateTable", create("1e400", ONE_KEY, "5", "1e400"), &wcu),
        // Only a number that parses as one JSON number is read.
        (
            "CreateTable",
            create(TABLE, ONE_KEY, "5", "+1e400"),
            &refused,
        ),
        (
            "CreateTable",
            create(TABLE, ONE_KEY, "5", "1e400").replacen("}}", "},}", 1),
            &refused,
        ),
    ];
    let rows = rows
        .into_iter()
        .chain(repeats.into_iter().map(|b| ("UpdateTable", b, &refused)));
    for (operation, body, want) in rows {
        let (status, answer) = call_raw(&state, operation, body.clone()).await;
        let shown = &body[..body.len().min(160)];
        assert_eq!(status, 400, "{shown}: {answer}");
        assert_eq!(&answer, want, "{shown}");
    }
    // In range once the leading zeros go, so the parse reads it. The service
    // also names the table in the message (#1055).
    let (status, answer) = call_raw(&state, "UpdateTable", update("5", "007")).await;
    let not_found = json!("com.amazonaws.dynamodb.v20120810#ResourceNotFoundException");
    assert_eq!((status, &answer["__type"]), (400, &not_found), "{answer}");
}
