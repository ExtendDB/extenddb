// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Unit tests for the refusal of an `EXISTS(SELECT ...)` statement in
//! ExecuteStatement and in a statement of BatchExecuteStatement.

use serde_json::{Value, json};

use extenddb_core::error::DynamoDbError;
use extenddb_core::partiql::parser::EXISTS_OUTSIDE_TRANSACTION as EXISTS;

use super::PartiqlExecutor;
use super::test_context::{block_on, context};

const TWO_TYPES: &str = "Supplied AttributeValue has more than one datatypes set, must contain \
                         exactly one of the supported datatypes";

/// Each statement, the `Parameters` it is sent with, and the message both
/// operations answer for it, measured on a table of 40 characters keyed on
/// `pk` (S): 2026-11-13 and 2026-11-14 for the first two, 2026-11-18 for the
/// others. The parse decides every other measured statement on both
/// operations, and the parser's tests hold those.
fn statements() -> Vec<(String, Option<Value>, &'static str)> {
    let t = format!("\"{}\"", "t".repeat(40));
    let missing = format!("\"{}-missing\"", "t".repeat(40));
    [
        ("EXISTS(SELECT * FROM <t> WHERE pk = ?)", None, EXISTS),
        (
            "EXISTS(SELECT * FROM <t> WHERE pk = 1 AND s < true)",
            None,
            EXISTS,
        ),
        (
            "EXISTS(SELECT * FROM <t> WHERE pk = ?)",
            Some(json!([{ "S": "a", "N": "1" }])),
            TWO_TYPES,
        ),
        ("EXISTS(SELECT * FROM <missing> WHERE pk = 1)", None, EXISTS),
    ]
    .into_iter()
    .map(|(statement, parameters, message)| {
        let statement = statement.replace("<t>", &t).replace("<missing>", &missing);
        (statement, parameters, message)
    })
    .collect()
}

#[test]
fn exists_outside_a_transaction_is_refused_ahead_of_its_other_faults() {
    block_on(async {
        let ctx = context(None).await;
        for (statement, parameters, message) in statements() {
            let mut member = json!({ "Statement": statement });
            if let Some(parameters) = parameters {
                member["Parameters"] = parameters;
            }
            let refusal = ctx.execute_statement(member.clone()).await.err();
            assert!(
                matches!(&refusal, Some(DynamoDbError::ValidationException(m)) if m == message),
                "{statement}: {refusal:?}"
            );
            let batch = ctx
                .batch_execute_statement(json!({ "Statements": [member] }))
                .await
                .map(|answer| answer.body)
                .map_err(|e| format!("{e:?}"));
            assert_eq!(
                batch,
                Ok(json!({ "Responses": [
                    { "Error": { "Code": "ValidationError", "Message": message } },
                ]})),
                "{statement}"
            );
        }
    });
}

/// An `ExecuteTransaction` `EXISTS` member whose further condition names no
/// attribute runs as the service runs it (measured 2026-12-28 on a pk(S)/sk(S)
/// table, each shape twice): `size('hello') = 5`, `size(?) = 5` with the S
/// parameter `hello` and `begins_with('hello', 'h')` hold, also on a key
/// that holds no item, and the other member is written; beside `a = 1` on
/// an item where a is 1 the condition holds, and beside `a = 2` it fails, so
/// a member that names an attribute still carries its names; `size('hello') = 4`
/// cancels the transaction with `ConditionalCheckFailed` at the check and
/// `None` at the other member, which is not written.
#[tokio::test]
async fn an_exists_condition_without_an_attribute_path_runs() {
    let dir = tempfile::tempdir().expect("a scratch directory");
    let mut ctx = crate::test_context::catalog_context(&dir).await;
    ctx.item_authorizer = Some(super::test_context::Fixed::allowing());
    let table = json!({
        "TableName": "lit",
        "BillingMode": "PAY_PER_REQUEST",
        "AttributeDefinitions": [
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        "KeySchema": [
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    });
    let _ = crate::dispatch("CreateTable", table, &ctx, "")
        .await
        .expect("table");
    for sk in ["b", "d"] {
        let item = json!({"pk": {"S": "w"}, "sk": {"S": sk}, "a": {"N": "1"}});
        let put = json!({"TableName": "lit", "Item": item});
        let _ = crate::dispatch("PutItem", put, &ctx, "")
            .await
            .expect("put");
    }
    let hello = json!([{ "S": "hello" }]);
    // (sk of the check, condition, parameters, holds)
    let rows = [
        ("b", "size('hello') = 5", None, true),
        ("b", "size(?) = 5", Some(&hello), true),
        ("b", "begins_with('hello', 'h')", None, true),
        ("zz", "size('hello') = 5", None, true),
        ("b", "size('hello') = 4", None, false),
        ("b", "size('hello') = 5 AND a = 1", None, true),
        ("b", "size('hello') = 5 AND a = 2", None, false),
    ];
    for (n, (sk, condition, parameters, holds)) in rows.into_iter().enumerate() {
        let mut check = json!({
            "Statement": format!(
                "EXISTS(SELECT * FROM \"lit\" WHERE pk = 'w' AND sk = '{sk}' AND {condition})"
            ),
        });
        if let Some(parameters) = parameters {
            check["Parameters"] = parameters.clone();
        }
        let update = json!({
            "Statement": format!("UPDATE \"lit\" SET c = {n} WHERE pk = 'w' AND sk = 'd'"),
        });
        let body = json!({ "TransactStatements": [check, update] });
        let answer = crate::dispatch("ExecuteTransaction", body, &ctx, "")
            .await
            .map(|answer| answer.body);
        let get = json!({"TableName": "lit", "Key": {"pk": {"S": "w"}, "sk": {"S": "d"}}});
        let stored = crate::dispatch("GetItem", get, &ctx, "")
            .await
            .expect("get")
            .body["Item"]["c"]["N"]
            .clone();
        if holds {
            assert!(answer.is_ok(), "{condition} on {sk}: {answer:?}");
            assert_eq!(stored, json!(n.to_string()), "{condition} on {sk}");
        } else {
            let Err(DynamoDbError::TransactionCanceledException {
                cancellation_reasons,
                ..
            }) = answer
            else {
                panic!("{condition} on {sk}: {answer:?}");
            };
            let codes: Vec<&str> = cancellation_reasons
                .iter()
                .map(|r| r.code.as_str())
                .collect();
            assert_eq!(codes, ["ConditionalCheckFailed", "None"], "{condition}");
            assert_ne!(stored, json!(n.to_string()), "{condition}");
        }
    }
}
