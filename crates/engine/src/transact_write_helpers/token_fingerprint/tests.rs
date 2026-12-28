// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the retry of a token that version 1.2.0 stored.
//!
//! Each pinned fingerprint is the one a 1.2.0 server stored for the request
//! beside it (measured 2026-12-28 on SQLite and PostgreSQL, one request
//! each, read from the `idempotency_tokens` table).

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::ExpressionMaps;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    Item, ReturnConsumedCapacity, ReturnItemCollectionMetrics, ReturnValuesOnConditionCheckFailure,
};
use extenddb_storage::{IdempotencyKey, TransactWriteOp};
use serde_json::{Value, json};

use super::{TokenFingerprints, fingerprint_as_written};
use crate::dispatch;
use crate::test_context::catalog_context;

const NO_RCC: ReturnConsumedCapacity = ReturnConsumedCapacity::None;
const NO_RICM: ReturnItemCollectionMetrics = ReturnItemCollectionMetrics::None;
const TABLE: &str = "vf2582";

/// A Put of `{pk: token, v: N value}`, with `attribute_not_exists(pk)` as
/// its condition when `condition` is set, under `token`.
fn put(token: &str, value: &str, condition: bool) -> Value {
    let mut member = json!({"TableName": TABLE, "Item": {"pk": {"S": token}, "v": {"N": value}}});
    if condition {
        member["ConditionExpression"] = json!("attribute_not_exists(pk)");
    }
    json!({"TransactItems": [{"Put": member}], "ClientRequestToken": token})
}

#[cfg(feature = "partiql")]
/// The statement of an `ExecuteTransaction` that inserts `{pk: token, v:
/// value}`, under `token`.
fn insert(token: &str, value: &str) -> Value {
    json!({
        "TransactStatements": [{"Statement": format!(
            "INSERT INTO \"{TABLE}\" VALUE {{'pk': '{token}', 'v': {value}}}"
        )}],
        "ClientRequestToken": token,
    })
}

/// The `INSERT` of `{pk: token, v: value, m: {a: [1, 'b']}}` with
/// `ReturnConsumedCapacity` `TOTAL`, under `token`.
#[cfg(feature = "partiql")]
fn insert_returning(token: &str, value: &str) -> Value {
    let text = format!(
        "INSERT INTO \"{TABLE}\" VALUE {{'pk': '{token}', 'v': {value}, 'm': {{'a': [1, 'b']}}}}"
    );
    let mut body = statement(text, token);
    body[RCC] = json!("TOTAL");
    body
}

/// An `ExecuteTransaction` of the one statement `text` under `token`.
#[cfg(feature = "partiql")]
fn statement(text: String, token: &str) -> Value {
    json!({"TransactStatements": [{"Statement": text}], "ClientRequestToken": token})
}

/// The `UPDATE` of `v` to `value` where `v = 1`, under `token`.
#[cfg(feature = "partiql")]
fn update(token: &str, value: &str) -> Value {
    let text = format!("UPDATE \"{TABLE}\" SET v = {value} WHERE pk = '{token}' AND v = 1");
    statement(text, token)
}

/// The `DELETE` where `v = value`, under `token`.
#[cfg(feature = "partiql")]
fn delete(token: &str, value: &str) -> Value {
    let text = format!("DELETE FROM \"{TABLE}\" WHERE pk = '{token}' AND v = {value}");
    statement(text, token)
}

/// `put` with the Return field `name` set to `value`.
fn put_returning(token: &str, value: &str, name: &str, setting: &str) -> Value {
    let mut body = put(token, value, true);
    body[name] = json!(setting);
    body
}

/// The two Return fields of `body`, `NONE` when absent.
fn returns(body: &Value) -> (ReturnConsumedCapacity, ReturnItemCollectionMetrics) {
    let rcc = match body["ReturnConsumedCapacity"].as_str() {
        Some("TOTAL") => ReturnConsumedCapacity::Total,
        Some("INDEXES") => ReturnConsumedCapacity::Indexes,
        _ => NO_RCC,
    };
    let ricm = match body["ReturnItemCollectionMetrics"].as_str() {
        Some("SIZE") => ReturnItemCollectionMetrics::Size,
        _ => NO_RICM,
    };
    (rcc, ricm)
}

const RCC: &str = "ReturnConsumedCapacity";
const RICM: &str = "ReturnItemCollectionMetrics";

/// (request, the fingerprint 1.2.0 stored for it)
fn stored_by_1_2_0() -> [(Value, &'static str); 7] {
    [
        (put("cond-same-1798458174", "1", true), "aa6c7360397889df"),
        (put("cond-same-1798458242", "1", true), "fd785187604b3364"),
        (put("plain-same-1798458174", "1", false), "7367629f89bf490f"),
        (put("plain-same-1798458242", "1", false), "1cb63f8219f8fa3d"),
        (
            put_returning("x-rcc-total", "1", RCC, "TOTAL"),
            "c8f5dbf0646563c6",
        ),
        (
            put_returning("x-rcc-indexes", "1", RCC, "INDEXES"),
            "775aba5a21867d47",
        ),
        (
            put_returning("x-ricm-size", "1", RICM, "SIZE"),
            "d82c0ac70fbc929e",
        ),
    ]
}

#[test]
fn the_written_fingerprint_is_the_one_1_2_0_stored() {
    for (body, stored) in stored_by_1_2_0() {
        let token = body["ClientRequestToken"].as_str().unwrap();
        let (rcc, ricm) = returns(&body);
        assert_eq!(
            fingerprint_as_written(&body, token, rcc, ricm),
            stored,
            "{body}"
        );
    }
}

/// A member with no expression hashes the same in both versions, so only
/// the one with a condition carries a second fingerprint.
#[test]
fn only_a_request_that_hashes_otherwise_carries_the_1_2_0_fingerprint() {
    for (body, stored) in stored_by_1_2_0() {
        let token = body["ClientRequestToken"].as_str().unwrap();
        let (rcc, ricm) = returns(&body);
        let f = TokenFingerprints::of(&body, &body, token, rcc, ricm, &LimitsConfig::default());
        let has_condition = body["TransactItems"][0]["Put"]
            .get("ConditionExpression")
            .is_some();
        assert_eq!(
            f.earlier().as_deref(),
            has_condition.then_some(stored),
            "{body}"
        );
        assert_eq!(f.current == stored, !has_condition, "{body}");
    }
}

/// Store `token` with `fingerprint`, as a 1.2.0 server stored it for its
/// first send, beside the item that send left: `{pk: token, v: N value}`,
/// or no item when `value` is `None`.
async fn store_as_1_2_0(
    ctx: &crate::OperationContext,
    token: &str,
    fingerprint: &str,
    value: Option<&str>,
) {
    let key_info = ctx.table_key_info(TABLE).await.unwrap();
    let key: Item = serde_json::from_value(json!({"pk": {"S": token}})).unwrap();
    let mut item = key.clone();
    if let Some(value) = value {
        item.insert(
            "v".to_owned(),
            serde_json::from_value(json!({"N": value})).unwrap(),
        );
    }
    let maps = ExpressionMaps::default();
    let rvoccf = ReturnValuesOnConditionCheckFailure::None;
    let op = match value {
        Some(_) => TransactWriteOp::Put {
            key_info: &key_info,
            item: &item,
            condition: None,
            maps: &maps,
            return_values_on_ccf: rvoccf,
            stream: None,
        },
        None => TransactWriteOp::Delete {
            key_info: &key_info,
            key: &key,
            condition: None,
            maps: &maps,
            return_values_on_ccf: rvoccf,
            stream: None,
        },
    };
    let key = IdempotencyKey {
        account_id: &ctx.account_id,
        token,
        fingerprint,
    };
    ctx.storage
        .transact_write_items(&[op], Some(key))
        .await
        .unwrap();
}

/// The class of the error a request answers, or "200" for a 200.
async fn answer(ctx: &crate::OperationContext, operation: &str, body: Value) -> String {
    match dispatch(operation, body, ctx, "").await {
        Ok(_) => "200".to_owned(),
        Err(DynamoDbError::IdempotentParameterMismatchException(_)) => "mismatch".to_owned(),
        Err(e) => format!("{e:?}"),
    }
}

/// A context on a catalog with the table, where each `(token, fingerprint,
/// value)` of `stored` was stored by 1.2.0 for its first send.
async fn upgraded(
    dir: &tempfile::TempDir,
    stored: &[(&str, &str, Option<&str>)],
) -> crate::OperationContext {
    let ctx = catalog_context(dir).await;
    let table = json!({
        "TableName": TABLE,
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
    });
    let _ = dispatch("CreateTable", table, &ctx, "").await.unwrap();
    for (token, fingerprint, value) in stored {
        store_as_1_2_0(&ctx, token, fingerprint, *value).await;
    }
    ctx
}

/// The answer to each `(operation, request, expected)` row, in order, and
/// the expected ones.
async fn answers(
    ctx: &crate::OperationContext,
    rows: &[(&str, Value, &str)],
) -> (Vec<String>, Vec<String>) {
    let mut answered = Vec::new();
    for (operation, body, _) in rows {
        answered.push(answer(ctx, operation, body.clone()).await);
    }
    let expected = rows.iter().map(|(.., e)| (*e).to_owned()).collect();
    (answered, expected)
}

/// A token that 1.2.0 stored for a `TransactWriteItems` member with a
/// condition, with or without a Return field, replays an identical retry
/// after the upgrade. A retry that changes a value, that writes a number
/// otherwise or that leaves out the Return field answers
/// `IdempotentParameterMismatchException`, as on 1.2.0. The first send's
/// item exists, so a retry that wrote again would fail its condition.
#[tokio::test]
async fn a_token_stored_by_1_2_0_replays_an_identical_retry() {
    let dir = tempfile::tempdir().unwrap();
    let stored = [
        ("cond-same-1798458174", "aa6c7360397889df", Some("1")),
        ("cond-changed-1798458174", "d4d4aa3cefe0e31b", Some("1")),
        ("cond-variant-1798458174", "0e5849a3d8397a9b", Some("1")),
        ("x-rcc-total", "c8f5dbf0646563c6", Some("1")),
        ("x-rcc-total-chg", "ec26fb0a8b6172f8", Some("1")),
        ("x-rcc-indexes", "775aba5a21867d47", Some("1")),
        ("x-rcc-indexes-chg", "9e65e1322ab67015", Some("1")),
        ("x-ricm-size", "d82c0ac70fbc929e", Some("1")),
        ("x-ricm-size-chg", "3da3a6ffde6c1bba", Some("1")),
    ];
    let ctx = upgraded(&dir, &stored).await;
    let op = "TransactWriteItems";
    let rows = [
        (op, put("cond-same-1798458174", "1", true), "200"),
        (op, put("cond-same-1798458174", "1", true), "200"),
        (op, put("cond-changed-1798458174", "2", true), "mismatch"),
        (op, put("cond-variant-1798458174", "1.0", true), "mismatch"),
        (op, put_returning("x-rcc-total", "1", RCC, "TOTAL"), "200"),
        (op, put_returning("x-rcc-total", "1", RCC, "TOTAL"), "200"),
        (
            op,
            put_returning("x-rcc-total-chg", "2", RCC, "TOTAL"),
            "mismatch",
        ),
        (
            op,
            put_returning("x-rcc-indexes", "1", RCC, "INDEXES"),
            "200",
        ),
        (
            op,
            put_returning("x-rcc-indexes-chg", "2", RCC, "INDEXES"),
            "mismatch",
        ),
        (op, put_returning("x-ricm-size", "1", RICM, "SIZE"), "200"),
        (
            op,
            put_returning("x-ricm-size-chg", "2", RICM, "SIZE"),
            "mismatch",
        ),
        (op, put("x-rcc-total", "1", true), "mismatch"),
    ];
    let (answered, expected) = answers(&ctx, &rows).await;
    assert_eq!(answered, expected);
}

/// A token that 1.2.0 stored for an `ExecuteTransaction` `INSERT` (one with
/// `ReturnConsumedCapacity` `TOTAL` among them), `UPDATE` or `DELETE`
/// replays an identical retry after the upgrade, and a retry with another
/// value answers `IdempotentParameterMismatchException`. The `UPDATE` and
/// `DELETE` have a condition beyond their key, so the member this version
/// compares differs from the member 1.2.0 hashed. A retry that wrote again
/// would fail: each `INSERT` finds its item, each `UPDATE` finds `v` 2, and
/// each `DELETE` finds an item with `v` 2 put after the first send.
#[cfg(feature = "partiql")]
#[tokio::test]
async fn a_statement_token_stored_by_1_2_0_replays_an_identical_retry() {
    let dir = tempfile::tempdir().unwrap();
    let stored = [
        ("pq-same-1798458174", "271e60d100472eb1", Some("1")),
        ("pq-changed-1798458174", "d3b6deeabf5cd80a", Some("1")),
        ("upd-same-1798459421", "5d75d7282e87a9e2", Some("2")),
        ("upd-changed-1798459421", "1ec0f1046da361c9", Some("2")),
        ("del-same-1798459421", "7b2ff5ac4b188649", None),
        ("del-changed-1798459421", "c565550c75c1d7dd", None),
        ("x-pq-rcc", "0e2c6ca3efc9fa36", Some("1")),
        ("x-pq-rcc-chg", "eba70f7b4e9a5d8c", Some("1")),
    ];
    let mut ctx = upgraded(&dir, &stored).await;
    // An item at each DELETE key that its `v = 1` does not match, so a retry
    // that deleted again would fail.
    for token in ["del-same-1798459421", "del-changed-1798459421"] {
        let item = json!({"pk": {"S": token}, "v": {"N": "2"}});
        let put = json!({"TableName": TABLE, "Item": item});
        let _ = dispatch("PutItem", put, &ctx, "").await.unwrap();
    }
    // A PartiQL write asks its item authorizer, which allows everything here.
    ctx.item_authorizer = Some(crate::partiql::test_context::Fixed::allowing());
    let op = "ExecuteTransaction";
    let rows = [
        (op, insert("pq-same-1798458174", "1"), "200"),
        (op, insert("pq-same-1798458174", "1"), "200"),
        (op, insert("pq-changed-1798458174", "2"), "mismatch"),
        (op, update("upd-same-1798459421", "2"), "200"),
        (op, update("upd-same-1798459421", "2"), "200"),
        (op, update("upd-changed-1798459421", "3"), "mismatch"),
        (op, delete("del-same-1798459421", "1"), "200"),
        (op, delete("del-same-1798459421", "1"), "200"),
        (op, delete("del-changed-1798459421", "5"), "mismatch"),
        (op, insert_returning("x-pq-rcc", "1"), "200"),
        (op, insert_returning("x-pq-rcc", "1"), "200"),
        (op, insert_returning("x-pq-rcc-chg", "2"), "mismatch"),
    ];
    let (answered, expected) = answers(&ctx, &rows).await;
    assert_eq!(answered, expected);
}

/// A token this version stores keeps the comparison by meaning: a retry
/// that writes a number otherwise or spaces its condition otherwise
/// replays, and a changed value answers `IdempotentParameterMismatchException`.
#[tokio::test]
async fn a_token_stored_by_this_version_compares_by_meaning() {
    let dir = tempfile::tempdir().unwrap();
    let ctx = upgraded(&dir, &[]).await;
    let token = "fresh";
    let mut spaced = put(token, "1", true);
    spaced["TransactItems"][0]["Put"]["ConditionExpression"] = json!("attribute_not_exists( pk )");
    let op = "TransactWriteItems";
    let rows = [
        (op, put(token, "1", true), "200"),
        (op, put(token, "1", true), "200"),
        (op, put(token, "1.0", true), "200"),
        (op, spaced, "200"),
        (op, put(token, "2", true), "mismatch"),
    ];
    let (answered, expected) = answers(&ctx, &rows).await;
    assert_eq!(answered, expected);
}
