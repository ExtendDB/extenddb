// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared query helpers: condition evaluation, key-condition SQL fragments,
//! and dynamic query execution.
//!
//! Sort-key comparisons bind through [`super::sk_bound`], so `N` keys are
//! compared as their order-preserving TEXT encoding (D2): `>`, `<`, `BETWEEN`
//! all remain numerically correct. `begins_with` applies only to `S` and `B`,
//! each read as a range up to the next prefix (see
//! [`string_prefix_upper_bound`] and [`binary_prefix_upper_bound`]); DynamoDB
//! rejects `begins_with` on `N`.

use extenddb_core::expression::{self, CompareOp, Expr, ExpressionMaps, SortKeyCondition};
use extenddb_core::prefix::binary_prefix_upper_bound;
use extenddb_core::types::{
    AttributeValue, Item, KeySchemaElement, ScalarAttributeType, extract_key,
};
use extenddb_storage::error::StorageError;
use extenddb_storage::util::{SortKeyValue, parse_sk, string_prefix_upper_bound};

use super::BoundValue;

/// Evaluate an optional condition expression against an item.
/// Returns `ConditionFailed(None)` when the condition evaluates to false.
pub(super) fn check_condition(
    condition: Option<&Expr>,
    item: &Item,
    maps: &ExpressionMaps,
) -> Result<(), StorageError> {
    if let Some(cond) = condition {
        let passed = expression::evaluate_condition(cond, item, maps)
            .map_err(|e| StorageError::Validation(e.to_string()))?;
        if !passed {
            return Err(StorageError::ConditionFailed(None));
        }
    }
    Ok(())
}

/// Resolve a key-condition placeholder expression to its `AttributeValue`.
pub(super) fn resolve_expr_to_av(
    expr: &Expr,
    maps: &ExpressionMaps,
) -> Result<AttributeValue, StorageError> {
    match expr {
        Expr::Placeholder(name) => maps
            .resolve_value(name)
            .cloned()
            .map_err(|e| StorageError::Validation(e.to_string())),
        _ => Err(StorageError::Internal(
            "expected placeholder in key condition".to_owned(),
        )),
    }
}

/// SQL `WHERE` fragment for a sort-key condition on `sk_col`, together with the
/// values to bind for it.
///
/// The fragment and its bind list are returned from one function on purpose.
/// `begins_with` on a binary key sometimes has no upper bound at all (see
/// [`binary_prefix_upper_bound`]), so the placeholder count is not fixed by the
/// condition kind alone. Building the SQL in one place and the binds in another
/// meant the two could disagree about how many placeholders exist, which is a
/// bind-offset corruption rather than a visible error.
pub(super) fn build_sk_sql_and_binds(
    sk_cond: &SortKeyCondition,
    sk_col: &str,
    sk_type: ScalarAttributeType,
    maps: &ExpressionMaps,
) -> Result<(String, Vec<SortKeyValue>), StorageError> {
    match sk_cond {
        SortKeyCondition::Compare { op, value, .. } => {
            let sql_op = match op {
                CompareOp::Eq => "=",
                CompareOp::Ne => "<>",
                CompareOp::Lt => "<",
                CompareOp::Le => "<=",
                CompareOp::Gt => ">",
                CompareOp::Ge => ">=",
            };
            Ok((
                format!(" AND {sk_col} {sql_op} ?"),
                vec![parse_sk(&resolve_expr_to_av(value, maps)?, sk_type)?],
            ))
        }
        SortKeyCondition::Between { low, high, .. } => Ok((
            format!(" AND {sk_col} BETWEEN ? AND ?"),
            vec![
                parse_sk(&resolve_expr_to_av(low, maps)?, sk_type)?,
                parse_sk(&resolve_expr_to_av(high, maps)?, sk_type)?,
            ],
        )),
        SortKeyCondition::BeginsWith { prefix, .. } => {
            let sk = parse_sk(&resolve_expr_to_av(prefix, maps)?, sk_type)?;
            match sk {
                SortKeyValue::B(b) => match binary_prefix_upper_bound(&b) {
                    Some(upper) => Ok((
                        format!(" AND {sk_col} >= ? AND {sk_col} < ?"),
                        vec![SortKeyValue::B(b), SortKeyValue::B(upper)],
                    )),
                    // Every byte string with this prefix is in range and there is
                    // no finite value above them all, so the only correct upper
                    // bound is none. Emitting one anyway is what silently dropped
                    // rows.
                    None => Ok((format!(" AND {sk_col} >= ?"), vec![SortKeyValue::B(b)])),
                },
                // The exclusive upper bound is the next prefix in code point
                // order; a prefix of only U+10FFFF has none.
                SortKeyValue::S(s) => match string_prefix_upper_bound(&s) {
                    Some(upper) => Ok((
                        format!(" AND {sk_col} >= ? AND {sk_col} < ?"),
                        vec![SortKeyValue::S(s), SortKeyValue::S(upper)],
                    )),
                    None => Ok((format!(" AND {sk_col} >= ?"), vec![SortKeyValue::S(s)])),
                },
                SortKeyValue::N(_) => Err(StorageError::Validation(
                    "begins_with is not supported on numeric sort keys".to_owned(),
                )),
            }
        }
    }
}

/// Build a `LastEvaluatedKey` from an item's key attributes.
pub(super) fn build_key(item: &Item, key_schema: &[KeySchemaElement]) -> Item {
    extract_key(item, key_schema)
}

/// Execute a dynamically-built query, binding `BoundValue`s positionally.
pub(super) async fn execute_dynamic_query(
    sql: &str,
    values: Vec<BoundValue>,
    pool: &sqlx::SqlitePool,
) -> Result<Vec<serde_json::Value>, StorageError> {
    let mut query = sqlx::query_as::<_, (serde_json::Value,)>(sqlx::AssertSqlSafe(sql));
    for v in values {
        query = match v {
            BoundValue::Text(s) => query.bind(s),
            BoundValue::Blob(b) => query.bind(b),
        };
    }
    let rows: Vec<(serde_json::Value,)> = query
        .fetch_all(pool)
        .await
        .map_err(|e| StorageError::Internal(e.to_string()))?;
    Ok(rows.into_iter().map(|(v,)| v).collect())
}
