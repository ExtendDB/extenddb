// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! PartiQL write executor: `INSERT`, `UPDATE`, `DELETE`.
//!
//! Drives the engine's put/update/delete handlers with the PartiQL-specific
//! semantics on top: INSERT is create-only (`DuplicateItemException`), UPDATE
//! carries an implicit existence condition (not an upsert), both require the
//! full key, extra WHERE terms become a condition expression, and `RETURNING`
//! shapes the `Items` payload. Every behaviour is justified by a measurement
//! against the live service, cited where it is implemented.
//!
//! The statement is translated into the classic request shapes
//! (`PutItem`/`UpdateItem`/`DeleteItem` bodies) and handed to the existing
//! handlers, so the measured classic semantics (condition evaluation, capacity,
//! item sizing, error mapping) are reused rather than re-implemented.

use std::collections::{BTreeMap, HashMap};

use serde_json::{Map, Value, json};

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::ExpressionKind;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::partiql::Statement;
use extenddb_core::partiql::ast::{DeleteStatement, Operand, Returning, WhereExpr};
use extenddb_core::partiql::plan::SCALAR_KEY_REFUSAL;
use extenddb_core::types::{AttributeValue, ScalarAttributeType, TableKeyInfo};
use extenddb_core::validation::IndexKeyRef;

use super::authorize::Gate;
use super::{SingleRequest, bind_parameter, common};
use crate::expression_helpers::{
    build_expression_maps, parse_condition_checked, parse_update_expr_checked,
};
use crate::{DispatchResult, OperationContext};

use delete::run_delete;
use expr_builder::ExprBuilder;
use insert::run_insert;
use update::{run_update, update_expression};

pub(super) use delete::{DeleteParts, build_delete_parts};
pub(super) use exists::build_exists_parts;
pub(super) use insert::{PutParts, build_insert_parts, insert_refusal};
pub(super) use update::{
    UpdateParts, build_update_parts, check_overlapping_paths, first_overlap, target_key_refusal,
    update_index_key_refusal, update_refusal, value_key_refusal,
};

mod delete;
mod exists;
mod expr_builder;
mod insert;
mod update;

/// Execute a parsed write statement (`INSERT`/`UPDATE`/`DELETE`), passing
/// `gate` once its checks made before authorization are done and before it
/// writes (see `authorize::gate`).
///
/// # Errors
///
/// Returns the service's error for the failure (duplicate key, failed
/// condition, missing full key, invalid returning clause), as measured, and
/// the statement's refusal.
pub(super) async fn run(
    ctx: &OperationContext,
    stmt: &Statement,
    req: &SingleRequest,
    gate: &mut Gate<'_>,
) -> Result<DispatchResult, DynamoDbError> {
    match stmt {
        Statement::Insert(insert) => run_insert(ctx, insert, req, gate).await,
        Statement::Update(update) => run_update(ctx, update, req, gate).await,
        Statement::Delete(delete) => run_delete(ctx, delete, req, gate).await,
        // SELECT is dispatched to the read executor by the caller, and the
        // parse refuses EXISTS outside a transaction (see
        // `parse_for_execute_statement`); reaching here is a routing bug,
        // not a client error.
        Statement::Select(_) | Statement::Exists(_) => Err(DynamoDbError::InternalServerError(
            "SELECT or EXISTS routed to the write executor".to_owned(),
        )),
    }
}

/// Translate a `DELETE` into the request it runs as, without running it: the
/// checks [`run`] makes before it authorizes the statement.
///
/// # Errors
///
/// The refusal [`run`] answers for a statement that fails one of them.
pub(super) async fn translate_delete(
    ctx: &OperationContext,
    delete: &DeleteStatement,
    params: &[AttributeValue],
) -> Result<DeleteParts, DynamoDbError> {
    if let Some(returning) = delete.returning
        && returning != Returning::AllOld
    {
        return Err(invalid_delete_returning(returning));
    }
    build_delete_parts(ctx, delete, params).await
}

/// Check the condition and the update expression of a write's request as
/// `UpdateItem` and `DeleteItem` check them, the condition first. The names
/// and values are the request's maps in wire form.
///
/// # Errors
///
/// The refusal of the condition or the update expression, with the label
/// that names the expression, or the error of a map that does not read back
/// (see [`from_wire`]).
pub(super) fn check_expressions(
    limits: &LimitsConfig,
    condition: Option<&str>,
    update: Option<&str>,
    names: &Map<String, Value>,
    values: &Map<String, Value>,
) -> Result<(), DynamoDbError> {
    let names: HashMap<String, String> = from_wire(names)?;
    let values: HashMap<String, AttributeValue> = from_wire(values)?;
    let maps = build_expression_maps(Some(&names), Some(&values));
    if let Some(condition) = condition {
        parse_condition_checked(condition, &maps, limits, true, ExpressionKind::Condition)?;
    }
    if let Some(update) = update {
        parse_update_expr_checked(update, &maps, limits, true)?;
    }
    Ok(())
}

/// Check the condition and the update expression of the `ExecuteTransaction`
/// member `stmt` with [`check_expressions`], before any table is read. The
/// condition holds every term of the WHERE. The member runs with each of
/// them but its key equalities, and a key equality has no operand that the
/// check refuses, so the check refuses what a check of that condition
/// refuses. An EXISTS through an index is left to the refusal of its form.
///
/// The service makes these checks for each member in turn, ahead of the
/// checks of a later member, and ahead of the member's own `RETURNING`
/// clause, missing table, key value of the wrong type and update of a key
/// attribute (measured 2026-12-18 and 2027-01-02).
///
/// # Errors
///
/// The refusal of a value the update expression cannot take (see
/// [`update_expression`]), then the refusal of the condition or the update
/// expression, without the label that names the expression.
pub(super) fn check_member_expressions(
    limits: &LimitsConfig,
    stmt: &Statement,
    params: &[AttributeValue],
) -> Result<(), DynamoDbError> {
    let mut builder = ExprBuilder::default();
    let (where_clause, update) = match stmt {
        Statement::Update(update) => (
            update.where_clause.as_ref(),
            Some(update_expression(&mut builder, update, params)?),
        ),
        Statement::Delete(delete) => (Some(&delete.where_clause), None),
        Statement::Exists(select) if select.from.index.is_none() => {
            (select.where_clause.as_ref(), None)
        }
        _ => return Ok(()),
    };
    let mut terms = Vec::new();
    if let Some(where_clause) = where_clause {
        common::flatten_and_lossy(where_clause, &mut terms);
    }
    let condition = build_condition(&mut builder, &terms, params)?;
    check_expressions(
        limits,
        condition.as_deref(),
        update.as_deref(),
        &builder.names,
        &builder.values,
    )
    .map_err(super::bare_expression_error)
}

// --- response shaping -----------------------------------------------------

/// Reshape a classic put/update/delete response into the PartiQL write shape:
/// a `RETURNING` item becomes the single element of `Items`, an absent one
/// leaves `Items` empty, and `ConsumedCapacity` passes through when present.
fn reshape(result: DispatchResult) -> DispatchResult {
    let mut items: Vec<Value> = Vec::new();
    if let Some(attributes) = result.body.get("Attributes") {
        items.push(attributes.clone());
    }
    let mut body = json!({ "Items": items });
    if let Some(cc) = result.body.get("ConsumedCapacity") {
        body["ConsumedCapacity"] = cc.clone();
    }
    DispatchResult {
        body,
        metrics: result.metrics,
    }
}

// --- key / condition translation -----------------------------------------

/// The partition and (optional) sort key attribute names of the target table.
///
/// A multi-part base table key (this engine's preview extension) is refused
/// with the service's multi-attribute message before any write is attempted.
fn key_names(key_info: &TableKeyInfo) -> Result<(&str, Option<&str>), DynamoDbError> {
    super::common::ensure_single_attribute_keys(&key_info.key_schema)?;
    let (partition, sort) = common::key_names(&key_info.key_schema);
    let partition = partition.ok_or_else(|| {
        DynamoDbError::InternalServerError("table has no partition key".to_owned())
    })?;
    Ok((partition, sort))
}

/// Split a write's WHERE into the full primary key (returned in wire form) and
/// the residual condition terms. A key equality may have the value on either
/// side (measured 2026-11-02: `UPDATE ... WHERE 'a' = pk` updates the item).
///
/// # Errors
///
/// The service's refusal of a key attribute with two different values
/// (measured 2026-11-02: `pk = 'a' AND 1 = pk`) and of a path into a key
/// attribute tested against values (see `common::where_key`), and its
/// full-key message when the key is not pinned by equality.
fn split_key_where<'a>(
    where_clause: &'a WhereExpr,
    pk_name: &str,
    sk_name: Option<&str>,
    params: &[AttributeValue],
) -> Result<(Map<String, Value>, Vec<&'a WhereExpr>), DynamoDbError> {
    match split_full_key(where_clause, pk_name, sk_name, params)? {
        FullKey::Pinned(key, residual) => Ok((key, residual)),
        FullKey::Conflict(name) => Err(DynamoDbError::ValidationException(format!(
            "Multiple conditions on same key {name}. Only single item Update/Insert/Delete are \
             supported"
        ))),
        FullKey::IntoKey(name) => Err(DynamoDbError::ValidationException(format!(
            "{SCALAR_KEY_REFUSAL}{name}"
        ))),
        FullKey::Partial => Err(full_key_error()),
    }
}

/// The service's refusal of a write whose WHERE does not pin the whole key.
fn full_key_error() -> DynamoDbError {
    DynamoDbError::ValidationException(
        "Where clause does not contain a mandatory equality on all key attributes".to_owned(),
    )
}

/// How a write's WHERE pins its item (see `common::where_key`), with the key
/// in wire form.
enum FullKey<'a> {
    /// The full primary key, and the residual WHERE terms.
    Pinned(Map<String, Value>, Vec<&'a WhereExpr>),
    /// A key attribute without an equality.
    Partial,
    /// A key attribute with two different values, named.
    Conflict(String),
    /// A path into a key attribute tested against values, named.
    IntoKey(String),
}

/// Read a write's WHERE for its full primary key.
fn split_full_key<'a>(
    where_clause: &'a WhereExpr,
    pk_name: &str,
    sk_name: Option<&str>,
    params: &[AttributeValue],
) -> Result<FullKey<'a>, DynamoDbError> {
    let (partition, sort, residual) =
        match common::where_key(where_clause, pk_name, sk_name, params) {
            common::WhereKey::Pinned {
                partition,
                sort,
                residual,
            } => (partition, sort, residual),
            common::WhereKey::Partial => return Ok(FullKey::Partial),
            common::WhereKey::Conflict { name, .. } => return Ok(FullKey::Conflict(name)),
            common::WhereKey::IntoKey { name } => return Ok(FullKey::IntoKey(name)),
        };
    let key = wire_key(pk_name, sk_name, partition, sort, params)?;
    Ok(FullKey::Pinned(key, residual))
}

/// The wire-form primary key of the given key values.
fn wire_key(
    pk_name: &str,
    sk_name: Option<&str>,
    partition: &Operand,
    sort: Option<&Operand>,
    params: &[AttributeValue],
) -> Result<Map<String, Value>, DynamoDbError> {
    let mut key = Map::new();
    key.insert(
        pk_name.to_owned(),
        to_json_value(&resolve_av(partition, params)?)?,
    );
    if let (Some(sort_name), Some(value)) = (sk_name, sort) {
        key.insert(
            sort_name.to_owned(),
            to_json_value(&resolve_av(value, params)?)?,
        );
    }
    Ok(key)
}

/// The member that the `ClientRequestToken` of an `ExecuteTransaction` write
/// is compared by: `member`, the `TransactWriteItems` member that `stmt` runs
/// as, with the condition the service compares the statement by in place of
/// the one it runs. The service compares the `WHERE` without its key
/// equalities and as written (see `ExprBuilder::compared`): an `UPDATE` as
/// `attribute_exists` of the partition key `AND` that, a `DELETE` and an
/// `EXISTS` as that alone (measured 2026-12-17). An `INSERT` is compared by
/// the member it runs as. The evaluator keeps its own member, whose condition
/// is written for the evaluator (see `expr_bridge::condition_text`).
///
/// # Errors
///
/// The errors the member's own translation gives, which it passed.
pub(super) async fn compared_member(
    ctx: &OperationContext,
    stmt: &Statement,
    params: &[AttributeValue],
    mut member: Value,
) -> Result<Value, DynamoDbError> {
    let (table, where_clause, action) = match stmt {
        Statement::Update(update) => (&update.table, update.where_clause.as_ref(), "Update"),
        Statement::Delete(delete) => (&delete.table, Some(&delete.where_clause), "Delete"),
        Statement::Exists(select) => (
            &select.from.table,
            select.where_clause.as_ref(),
            "ConditionCheck",
        ),
        Statement::Insert(_) | Statement::Select(_) => return Ok(member),
    };
    let (Some(where_clause), Some(Value::Object(op))) = (where_clause, member.get_mut(action))
    else {
        return Ok(member);
    };
    let key_info = ctx
        .table_key_info(table)
        .await
        .map_err(crate::create_table::storage_err_to_dynamo)?;
    let (pk_name, sk_name) = key_names(&key_info)?;
    let residual = match common::where_key(where_clause, pk_name, sk_name, params) {
        common::WhereKey::Pinned { residual, .. } => Some(residual),
        _ => None,
    };
    let map = |op: &Map<String, Value>, key| op.get(key).and_then(Value::as_object).cloned();
    let mut names = map(op, "ExpressionAttributeNames").unwrap_or_default();
    let mut values = map(op, "ExpressionAttributeValues").unwrap_or_default();
    let mut builder = ExprBuilder::following(&names, &values);
    let compared = builder.compared(where_clause, residual.as_deref(), params)?;
    let condition = if action == "Update" {
        let exists = format!("attribute_exists({})", builder.name(pk_name));
        Some(match compared {
            Some(further) => format!("({exists} AND {further})"),
            None => exists,
        })
    } else {
        compared
    };
    match condition {
        Some(condition) => op.insert("ConditionExpression".to_owned(), Value::String(condition)),
        None => op.remove("ConditionExpression"),
    };
    names.extend(builder.names);
    values.extend(builder.values);
    op.insert("ExpressionAttributeNames".to_owned(), Value::Object(names));
    op.insert(
        "ExpressionAttributeValues".to_owned(),
        Value::Object(values),
    );
    Ok(member)
}

/// Build a condition expression from residual WHERE terms, or `None` when there
/// are none. Each term is a self-contained predicate, so multiple terms are
/// ANDed with each wrapped in parentheses.
fn build_condition(
    builder: &mut ExprBuilder,
    residual: &[&WhereExpr],
    params: &[AttributeValue],
) -> Result<Option<String>, DynamoDbError> {
    if residual.is_empty() {
        return Ok(None);
    }
    if residual.len() == 1 {
        return Ok(Some(builder.condition(residual[0], params)?));
    }
    let mut parts = Vec::new();
    for term in residual {
        parts.push(format!("({})", builder.condition(term, params)?));
    }
    Ok(Some(parts.join(" AND ")))
}

// --- helpers --------------------------------------------------------------

/// Resolve an operand that must be a literal or a positional parameter to its
/// AttributeValue (used for INSERT item values and WHERE key equalities).
pub(super) fn resolve_av(
    operand: &Operand,
    params: &[AttributeValue],
) -> Result<AttributeValue, DynamoDbError> {
    match operand {
        Operand::Literal(av) => Ok(av.clone()),
        Operand::Parameter(index) => bind_parameter(params, *index),
        _ => Err(DynamoDbError::ValidationException(
            "Unsupported value expression".to_owned(),
        )),
    }
}

/// Validate that every key attribute is present in an INSERT item and typed to
/// match the table schema, with the PartiQL-specific messages.
fn validate_insert_keys(
    item: &BTreeMap<String, AttributeValue>,
    key_info: &TableKeyInfo,
) -> Result<(), DynamoDbError> {
    for element in &key_info.key_schema {
        let name = &element.attribute_name;
        let Some(value) = item.get(name) else {
            return Err(DynamoDbError::ValidationException(format!(
                "Key attribute should be present in the item: Key {name}"
            )));
        };
        if let Some(definition) = key_info
            .attribute_definitions
            .iter()
            .find(|d| &d.attribute_name == name)
        {
            let matches = match definition.attribute_type {
                ScalarAttributeType::S => matches!(value, AttributeValue::S(_)),
                ScalarAttributeType::N => matches!(value, AttributeValue::N(_)),
                ScalarAttributeType::B => matches!(value, AttributeValue::B(_)),
            };
            if !matches {
                return Err(DynamoDbError::ValidationException(format!(
                    "Key attribute's data type should match its data type in table's schema: Key {name}"
                )));
            }
        }
    }
    Ok(())
}

/// Map a `RETURNING` mode to the classic `ReturnValues` string, or `None` when
/// the statement has no `RETURNING` clause. A `MODIFIED` mode asks for the
/// whole item on its side; `returning::project_modified` then keeps only the
/// statement's paths.
fn returning_to_return_values(returning: Option<Returning>) -> Option<&'static str> {
    returning.map(|mode| match mode {
        Returning::AllOld | Returning::ModifiedOld => "ALL_OLD",
        Returning::AllNew | Returning::ModifiedNew => "ALL_NEW",
    })
}

/// The start of the refusal of a `DELETE` returning clause.
pub(super) const INVALID_RETURNING: &str = "Invalid returning clause: RETURNING ";

/// The refusal of any `DELETE` clause other than `RETURNING ALL OLD *`, with
/// the clause named verbatim. It comes before the statement is authorized
/// (measured 2026-11-03).
pub(super) fn invalid_delete_returning(returning: Returning) -> DynamoDbError {
    DynamoDbError::ValidationException(format!(
        "{INVALID_RETURNING}{}. Only RETURNING ALL OLD * is allowed in DELETE statements.",
        returning_clause_text(returning)
    ))
}

/// The clause text as it appears in the DELETE invalid-returning message.
fn returning_clause_text(returning: Returning) -> &'static str {
    match returning {
        Returning::AllOld => "ALL OLD *",
        Returning::ModifiedOld => "MODIFIED OLD *",
        Returning::AllNew => "ALL NEW *",
        Returning::ModifiedNew => "MODIFIED NEW *",
    }
}

/// The key schema of each secondary index of the table.
fn index_keys(key_info: &TableKeyInfo) -> Vec<IndexKeyRef<'_>> {
    key_info
        .global_secondary_indexes
        .iter()
        .chain(&key_info.local_secondary_indexes)
        .map(|index| IndexKeyRef {
            index_name: &index.index_name,
            key_schema: &index.key_schema,
        })
        .collect()
}

/// Read back a map the translation built in wire form. The map holds values
/// a statement gave, and the statement checks refuse those the attribute
/// value deserializer refuses (see `values`), so this fails only on a value
/// they do not know of. It gets the error a classic request with that value
/// gets (see `crate::deserialize_error`), which is what the statement's
/// item operation would answer.
fn from_wire<T: serde::de::DeserializeOwned>(map: &Map<String, Value>) -> Result<T, DynamoDbError> {
    serde_json::from_value(Value::Object(map.clone())).map_err(|e| {
        tracing::warn!(error = %e, "a translated PartiQL map does not read back");
        crate::deserialize_error(e)
    })
}

fn internal() -> DynamoDbError {
    DynamoDbError::InternalServerError("Internal server error".to_owned())
}

/// Serialize an item map to the DynamoDB JSON wire form.
fn to_json(item: &BTreeMap<String, AttributeValue>) -> Result<Value, DynamoDbError> {
    serde_json::to_value(item).map_err(|e| {
        tracing::error!(internal_error = %e, "failed to serialize PartiQL item");
        DynamoDbError::InternalServerError("Internal server error".to_owned())
    })
}

/// Serialize a single AttributeValue to the DynamoDB JSON wire form.
pub(super) fn to_json_value(av: &AttributeValue) -> Result<Value, DynamoDbError> {
    serde_json::to_value(av).map_err(|e| {
        tracing::error!(internal_error = %e, "failed to serialize PartiQL value");
        DynamoDbError::InternalServerError("Internal server error".to_owned())
    })
}

/// The DynamoDB type label of an attribute value, for the operand-type errors
/// ("operand type: S").
pub(super) fn av_type_label(av: &AttributeValue) -> &'static str {
    match av {
        AttributeValue::S(_) => "S",
        AttributeValue::N(_) => "N",
        AttributeValue::B(_) => "B",
        AttributeValue::SS(_) => "SS",
        AttributeValue::NS(_) => "NS",
        AttributeValue::BS(_) => "BS",
        AttributeValue::Bool(_) => "BOOL",
        AttributeValue::Null => "NULL",
        AttributeValue::L(_) => "L",
        AttributeValue::M(_) => "M",
    }
}

#[cfg(test)]
mod tests;
