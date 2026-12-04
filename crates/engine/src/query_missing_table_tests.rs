// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Query of a table that does not exist. Only the size checks and the
//! tokenizer run ahead of the table lookup: `_g`, an empty key condition and
//! a key condition over 4096 bytes get Amazon `DynamoDB`'s answers (measured
//! 2026-11-18 and 2026-11-25), and so do a filter and a projection that the
//! tokenizer refuses, in the service's order: the filter, then the key
//! condition, then the projection (measured 2026-12-03). A filter or a
//! projection over 4096 bytes gets the size error ahead of its syntax error,
//! in the same order (measured 2026-12-04). The service reads `size` as a
//! name, so `size = :v` gets the missing-table answer. The service also
//! refuses a reserved word such as `status` ahead of the lookup (measured
//! 2026-11-19), and the tokenizer does not check for it.

use serde_json::json;

use crate::partiql::test_context::context;

#[tokio::test]
#[allow(clippy::too_many_lines)] // one row per measured request
async fn only_the_size_check_and_the_tokenizer_answer_ahead_of_the_table_lookup() {
    let ctx = context(None).await;
    let refused = |message| ("ValidationException", message);
    let too_big = refused(
        "Invalid KeyConditionExpression: Expression size has exceeded the maximum allowed size;",
    );
    let missing = ("ResourceNotFoundException", "Requested resource not found");
    let v = json!({":v": {"S": "k"}});
    // `parentheses` is 8207 bytes and 8203 tokens long. It gets the size
    // error, not the token limit error.
    let parentheses = format!("{}pk = :v{}", "(".repeat(4100), ")".repeat(4100));
    let spaces = format!("pk = :v{}", " ".repeat(4100));
    let long_name = format!("{} = :v", "a".repeat(4100));
    let key_g = refused("Invalid KeyConditionExpression: Syntax error; token: \"_\", near: \"_g\"");
    let filter_x = refused("Invalid FilterExpression: Syntax error; token: \"_\", near: \"_x\"");
    let filter_too_big =
        refused("Invalid FilterExpression: Expression size has exceeded the maximum allowed size;");
    let projection_too_big = refused(
        "Invalid ProjectionExpression: Expression size has exceeded the maximum allowed size;",
    );
    let padded = |expr: &str| format!("{expr}{}", " ".repeat(4100));
    let rows = [
        (
            json!({"IndexName": "g-keys", "KeyConditionExpression": "_g = :v",
                   "ExpressionAttributeValues": v}),
            key_g,
        ),
        (
            json!({"KeyConditionExpression": ""}),
            refused("Invalid KeyConditionExpression: The expression can not be empty;"),
        ),
        (
            json!({"KeyConditionExpression": parentheses, "ExpressionAttributeValues": v}),
            too_big,
        ),
        (
            json!({"KeyConditionExpression": spaces, "ExpressionAttributeValues": v}),
            too_big,
        ),
        (
            json!({"KeyConditionExpression": long_name, "ExpressionAttributeValues": v}),
            too_big,
        ),
        (
            json!({"KeyConditionExpression": "size = :v", "ExpressionAttributeValues": v}),
            missing,
        ),
        (
            json!({"KeyConditionExpression": "pk = :v", "FilterExpression": "_x = :v",
                   "ExpressionAttributeValues": v}),
            filter_x,
        ),
        (
            json!({"KeyConditionExpression": "pk = :v", "ProjectionExpression": "_x",
                   "ExpressionAttributeValues": v}),
            refused("Invalid ProjectionExpression: Syntax error; token: \"_\", near: \"_x\""),
        ),
        (
            json!({"KeyConditionExpression": "pk = :v", "FilterExpression": "a = @",
                   "ExpressionAttributeValues": v}),
            refused("Invalid FilterExpression: Syntax error; token: \"@\", near: \"= @\""),
        ),
        (
            json!({"KeyConditionExpression": "pk = :v", "FilterExpression": "",
                   "ExpressionAttributeValues": v}),
            refused("Invalid FilterExpression: The expression can not be empty;"),
        ),
        (
            json!({"KeyConditionExpression": "_g = :v", "FilterExpression": "_x = :v",
                   "ExpressionAttributeValues": v}),
            filter_x,
        ),
        (
            json!({"KeyConditionExpression": "_g = :v", "ProjectionExpression": "_x",
                   "ExpressionAttributeValues": v}),
            key_g,
        ),
        (
            json!({"KeyConditionExpression": "pk = :v", "FilterExpression": "_x = :v",
                   "ProjectionExpression": "_y", "ExpressionAttributeValues": v}),
            filter_x,
        ),
        (
            json!({"KeyConditionExpression": format!("pk = :v{}", " ".repeat(4100)),
                   "FilterExpression": "_x = :v", "ExpressionAttributeValues": v}),
            filter_x,
        ),
        (
            json!({"KeyConditionExpression": "pk = :v", "FilterExpression": padded("_x = :v"),
                   "ExpressionAttributeValues": v}),
            filter_too_big,
        ),
        (
            json!({"KeyConditionExpression": "pk = :v", "ProjectionExpression": padded("_x"),
                   "ExpressionAttributeValues": v}),
            projection_too_big,
        ),
        (
            json!({"KeyConditionExpression": "_g = :v", "FilterExpression": padded("a = :v"),
                   "ExpressionAttributeValues": v}),
            filter_too_big,
        ),
        (
            json!({"KeyConditionExpression": "_g = :v", "ProjectionExpression": padded("a"),
                   "ExpressionAttributeValues": v}),
            key_g,
        ),
    ];
    for (mut body, expected) in rows {
        body["TableName"] = json!("t");
        let shown = body.to_string();
        let Err(err) = super::handle_query(body, &ctx).await else {
            panic!("{shown}: served");
        };
        assert_eq!((err.error_type(), err.message()), expected, "{shown}");
    }
}
