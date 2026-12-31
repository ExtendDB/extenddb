// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A request whose index `Create` has a throughput below 1, an empty key
//! schema or a key `AttributeName` outside 1 to 255 characters skips the
//! member constraints and keeps the answers of the rules
//! after them: the table figures after the billing mode rules, the index
//! names one at a time, and the `Create` sentence. DynamoDB lists the
//! `Create`'s clauses with the others in one message (measured in us-east-1
//! on 2026-12-18 and, for the key name, 2026-12-19, twice per request, on a
//! table name that does not exist, given beside each row); those differences
//! are tracked in #2455 and, for the key name, #2271.

use std::sync::Arc;

use extenddb_core::types::UpdateTableInput;
use extenddb_storage_sqlite::SqliteEngine;
use serde_json::{Value, json};

use super::create_keeps_its_sentence;
use crate::OperationContext;
use crate::update_table::handle_update_table;

const CREATE_BELOW_ONE: &str = "One or more parameter values were invalid: ReadCapacityUnits \
     and WriteCapacityUnits must both be greater than or equal to 1 for index: gix";
const EMPTY_KEY_SCHEMA: &str =
    "One or more parameter values were invalid: KeySchema must not be empty for GSI creation";
const UNDEFINED_KEY: &str = "One or more parameter values were invalid: Some index key \
     attributes are not defined in AttributeDefinitions. Keys: [{key}], AttributeDefinitions: [k0]";
const AT_LEAST_ONE: &str = "Member must have value greater than or equal to 1";
const SHORT: &str = "Member must have length greater than or equal to 3";

fn pt(read: i64, write: i64) -> Value {
    json!({ "ReadCapacityUnits": read, "WriteCapacityUnits": write })
}

/// A `Create` of `gix` keyed on `key_count` HASH elements, with `throughput`
/// when it is not `Null`.
fn create(throughput: Value, key_count: usize) -> Value {
    let keys: Vec<Value> = (0..key_count)
        .map(|i| json!({ "AttributeName": format!("k{i}"), "KeyType": "HASH" }))
        .collect();
    let mut action = json!({
        "IndexName": "gix",
        "KeySchema": keys,
        "Projection": { "ProjectionType": "ALL" },
    });
    if !throughput.is_null() {
        action["ProvisionedThroughput"] = throughput;
    }
    json!({ "Create": action })
}

/// A `Create` of `gix` keyed on the one HASH element `key`, without a
/// throughput.
fn create_on(key: &str) -> Value {
    json!({ "Create": {
        "IndexName": "gix",
        "KeySchema": [{ "AttributeName": key, "KeyType": "HASH" }],
        "Projection": { "ProjectionType": "ALL" },
    } })
}

fn undefined_key(key: &str) -> String {
    UNDEFINED_KEY.replace("{key}", key)
}

fn update(name: &str, throughput: Value) -> Value {
    json!({ "Update": { "IndexName": name, "ProvisionedThroughput": throughput } })
}

fn delete(name: &str) -> Value {
    json!({ "Delete": { "IndexName": name } })
}

/// A request to the missing table `edbv-missing` with `updates`, a definition
/// of `k0`, and the members of `extra`.
fn request(updates: Value, extra: Value) -> Value {
    let mut body = json!({
        "TableName": "edbv-missing",
        "AttributeDefinitions": [{ "AttributeName": "k0", "AttributeType": "S" }],
        "GlobalSecondaryIndexUpdates": updates,
    });
    for (key, value) in extra.as_object().expect("an object") {
        body[key] = value.clone();
    }
    body
}

fn clause(value: &str, path: &str, constraint: &str) -> String {
    format!("Value '{value}' at '{path}' failed to satisfy constraint: {constraint}")
}

fn detected(clauses: &[String]) -> String {
    let n = clauses.len();
    format!(
        "{n} validation error{} detected: {}",
        if n == 1 { "" } else { "s" },
        clauses.join("; ")
    )
}

fn both_zero(prefix: &str) -> Vec<String> {
    vec![
        clause("0", &format!("{prefix}.writeCapacityUnits"), AT_LEAST_ONE),
        clause("0", &format!("{prefix}.readCapacityUnits"), AT_LEAST_ONE),
    ]
}

async fn context() -> OperationContext {
    let account = "000000000000";
    let storage = SqliteEngine::new_in_memory("us-east-1", account, 409_600)
        .await
        .expect("an in-memory catalog opens");
    crate::test_context::context_on(Arc::new(storage), account)
}

async fn answer(ctx: &OperationContext, body: Value) -> (String, String) {
    let e = handle_update_table(body, ctx).await.expect_err("refused");
    (e.error_type().to_owned(), e.message().to_owned())
}

fn keeps(updates: Value) -> bool {
    let input: UpdateTableInput =
        serde_json::from_value(request(updates, json!({}))).expect("a request");
    create_keeps_its_sentence(&input)
}

/// The rule follows the `Create` checks of `validate_gsi_updates`: a figure
/// below 1 in a given throughput, or no key element. A key name outside 1 to
/// 255 characters counts too.
#[test]
fn a_create_keeps_its_sentence_by_the_create_rules() {
    let k255 = "k".repeat(255);
    let k256 = "k".repeat(256);
    let e256 = "\u{e9}".repeat(256);
    let e255 = "\u{e9}".repeat(255);
    for (what, updates, expected) in [
        ("a Create at 0 and 0", json!([create(pt(0, 0), 1)]), true),
        (
            "a Create at a read of 0",
            json!([create(pt(0, 5), 1)]),
            true,
        ),
        (
            "a Create at a write of 0",
            json!([create(pt(5, 0), 1)]),
            true,
        ),
        (
            "a Create at a read of -1",
            json!([create(pt(-1, 5), 1)]),
            true,
        ),
        (
            "a Create without keys",
            json!([create(Value::Null, 0)]),
            true,
        ),
        (
            "an Update, then a Create at 0",
            json!([update("g2x", pt(5, 5)), create(pt(0, 0), 1)]),
            true,
        ),
        ("a Create at 1 and 1", json!([create(pt(1, 1), 1)]), false),
        (
            "a Create without a throughput",
            json!([create(Value::Null, 1)]),
            false,
        ),
        ("a Create of 9 keys", json!([create(Value::Null, 9)]), false),
        ("an Update at 0", json!([update("g2x", pt(0, 0))]), false),
        ("a Create keyed on ''", json!([create_on("")]), true),
        ("a Create keyed on 256 k", json!([create_on(&k256)]), true),
        (
            "a Create keyed on 256 e-acute",
            json!([create_on(&e256)]),
            true,
        ),
        (
            "an Update at 0, then a Create keyed on ''",
            json!([update("g2x", pt(0, 0)), create_on("")]),
            true,
        ),
        (
            "an Update at 0, then a Create keyed on 256 k",
            json!([update("g2x", pt(0, 0)), create_on(&k256)]),
            true,
        ),
        ("a Create keyed on 'z'", json!([create_on("z")]), false),
        ("a Create keyed on 255 k", json!([create_on(&k255)]), false),
        (
            "a Create keyed on 255 e-acute",
            json!([create_on(&e255)]),
            false,
        ),
    ] {
        assert_eq!(keeps(updates), expected, "{what}");
    }
}

/// Through the handler, these requests answer as before the member
/// constraints answered together.
#[tokio::test]
async fn a_create_below_one_or_without_keys_keeps_the_earlier_answer() {
    let ctx = context().await;
    let short_delete = clause(
        "ab",
        "globalSecondaryIndexUpdates.2.member.delete.indexName",
        SHORT,
    );
    let short_update = clause(
        "ab",
        "globalSecondaryIndexUpdates.1.member.update.indexName",
        SHORT,
    );
    let k256 = "k".repeat(256);
    let rows: Vec<(&str, Value, String)> = vec![
        // DynamoDB: 3 clauses, the Create's key name and then the Update's two.
        (
            "a Create keyed on '', then an Update at 0",
            request(json!([create_on(""), update("g2x", pt(0, 0))]), json!({})),
            undefined_key(""),
        ),
        // DynamoDB: 3 clauses, the Update's two and then the Create's key name.
        (
            "an Update at 0, then a Create keyed on ''",
            request(json!([update("g2x", pt(0, 0)), create_on("")]), json!({})),
            undefined_key(""),
        ),
        // DynamoDB: 3 clauses, the Create's key name and then the Update's two.
        (
            "a Create keyed on 256 characters, then an Update at 0",
            request(
                json!([create_on(&k256), update("g2x", pt(0, 0))]),
                json!({}),
            ),
            undefined_key(&k256),
        ),
        // DynamoDB: 3 clauses, the Update's two and then the Create's key name.
        (
            "an Update at 0, then a Create keyed on 256 characters",
            request(
                json!([update("g2x", pt(0, 0)), create_on(&k256)]),
                json!({}),
            ),
            undefined_key(&k256),
        ),
        // DynamoDB: 4 clauses, the Create's two and then the Update's two.
        (
            "a Create at 0 and 0, then an Update at 0",
            request(
                json!([create(pt(0, 0), 1), update("g2x", pt(0, 0))]),
                json!({}),
            ),
            CREATE_BELOW_ONE.to_owned(),
        ),
        // DynamoDB: 3 clauses, `Value '[]' at '...create.keySchema'` first.
        (
            "a Create with an empty key schema, then an Update at 0",
            request(
                json!([create(Value::Null, 0), update("g2x", pt(0, 0))]),
                json!({}),
            ),
            EMPTY_KEY_SCHEMA.to_owned(),
        ),
        // DynamoDB: 3 clauses, the Update's two and then the Create's read.
        (
            "an Update at 0, then a Create at a read of 0",
            request(
                json!([update("g2x", pt(0, 0)), create(pt(0, 5), 1)]),
                json!({}),
            ),
            CREATE_BELOW_ONE.to_owned(),
        ),
        // DynamoDB: 2 clauses, the Create's read and the Delete name.
        (
            "a Create at a read of 0, then a short Delete name",
            request(json!([create(pt(0, 5), 1), delete("ab")]), json!({})),
            CREATE_BELOW_ONE.to_owned(),
        ),
        // DynamoDB: 3 clauses, the table's two and the Create's read.
        (
            "a table throughput of 0 and a Create at a read of 0",
            request(
                json!([create(pt(0, 5), 1)]),
                json!({ "ProvisionedThroughput": pt(0, 0) }),
            ),
            detected(&both_zero("provisionedThroughput")),
        ),
        // DynamoDB: 2 clauses, the Create's read and the Delete name.
        (
            "a table throughput, a Create at a read of 0, then a short Delete name",
            request(
                json!([create(pt(0, 5), 1), delete("ab")]),
                json!({ "ProvisionedThroughput": pt(5, 5) }),
            ),
            detected(std::slice::from_ref(&short_delete)),
        ),
        // DynamoDB: 3 clauses, the table's two and the Create's read.
        (
            "BillingMode PAY_PER_REQUEST, a table throughput of 0 and a Create at a read of 0",
            request(
                json!([create(pt(0, 5), 1)]),
                json!({ "BillingMode": "PAY_PER_REQUEST", "ProvisionedThroughput": pt(0, 0) }),
            ),
            "One or more parameter values were invalid: Neither ReadCapacityUnits nor \
             WriteCapacityUnits can be specified when BillingMode is PAY_PER_REQUEST"
                .to_owned(),
        ),
        // DynamoDB: 4 clauses, the key schema, the Update name, its two figures.
        (
            "a Create with an empty key schema, then a short Update name at 0",
            request(
                json!([create(Value::Null, 0), update("ab", pt(0, 0))]),
                json!({}),
            ),
            EMPTY_KEY_SCHEMA.to_owned(),
        ),
        // DynamoDB: 4 clauses, the Update name, its two figures, the Create's read.
        (
            "a short Update name at 0, then a Create at a read of 0",
            request(
                json!([update("ab", pt(0, 0)), create(pt(0, 5), 1)]),
                json!({}),
            ),
            detected(std::slice::from_ref(&short_update)),
        ),
    ];
    for (what, body, message) in rows {
        assert_eq!(
            answer(&ctx, body).await,
            ("ValidationException".to_owned(), message),
            "{what}"
        );
    }
}

/// A Create at 1 and 1, without a throughput, or keyed on an undefined name
/// of 1 or 255 characters keeps the member answer (measured: the Update's two
/// clauses).
#[tokio::test]
async fn a_create_at_one_or_without_a_throughput_keeps_the_member_answer() {
    let ctx = context().await;
    let zero2 = both_zero("globalSecondaryIndexUpdates.2.member.update.provisionedThroughput");
    let k255 = "k".repeat(255);
    for (what, first) in [
        ("a Create at 1 and 1", create(pt(1, 1), 1)),
        ("a Create without a throughput", create(Value::Null, 1)),
        ("a Create keyed on 'z'", create_on("z")),
        ("a Create keyed on 'zz'", create_on("zz")),
        ("a Create keyed on 255 characters", create_on(&k255)),
    ] {
        let body = request(json!([first, update("g2x", pt(0, 0))]), json!({}));
        assert_eq!(
            answer(&ctx, body).await,
            ("ValidationException".to_owned(), detected(&zero2)),
            "{what}"
        );
    }
}
