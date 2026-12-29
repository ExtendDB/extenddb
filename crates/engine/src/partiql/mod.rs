// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! PartiQL surface: `ExecuteStatement`, `BatchExecuteStatement`,
//! `ExecuteTransaction`.
//!
//! This module is compiled only with the `partiql` feature and is the whole
//! feature on the engine side. It is a pure translation layer: it parses a
//! statement (via `extenddb_core::partiql`), then drives the operations the
//! engine already has (get/query/scan/put/update/delete and their batch and
//! transact forms). It adds no storage concept.
//!
//! Confinement: the [`PartiqlExecutor`] trait is implemented once, for
//! [`OperationContext`], and nothing else implements or requires it. Removing
//! PartiQL is deleting this module and `core::partiql`, dropping the three
//! `#[cfg(feature = "partiql")]` dispatch arms and `is_known_operation`
//! entries, removing the `DuplicateItemException` variant that only this path
//! uses from `core`'s error enum, and dropping the feature. With the feature
//! off the three operations are unknown and answered with
//! `UnknownOperationException`, exactly as before.
//!
//! The server does not authorize these operations before dispatch: each
//! statement is authorized here, through the request's
//! [`ItemAuthorizer`](crate::ItemAuthorizer), which is not specific to
//! PartiQL (see `authorize`).

use std::future::Future;
use std::sync::Arc;

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::limits::LimitsConfig;
use extenddb_core::partiql::operand_types::check_ordering_operands;
use extenddb_core::partiql::params::{
    check_parameter_types, check_parameter_values, modelled_value,
};
use extenddb_core::partiql::parser::{
    MAX_STATEMENT_LENGTH, PARAMETER_COUNT_MISMATCH, parse_for_execute_statement, too_many_operators,
};
use extenddb_core::partiql::values::{check_condition_values_in, check_written_values};
use extenddb_core::partiql::{Statement, statement_refusal, table_name_refusal};
use extenddb_core::types::AttributeValue;

use crate::{DispatchResult, OperationContext};

use authorize::{Gate, Surface};

mod authorize;
mod base_join;
mod batch;
mod common;
#[cfg(test)]
mod exists_tests;
mod expr_bridge;
mod index_read;
mod item_depth;
mod next_token;
pub(crate) mod request_checks;
mod returning;
mod select;
mod snapshot;
#[cfg(test)]
pub(crate) mod test_context;
mod transaction;
mod write;

/// The confined PartiQL surface, implemented once for [`OperationContext`].
pub trait PartiqlExecutor {
    /// `ExecuteStatement`: one statement, response under `Items`.
    ///
    /// `body` is read as the server's `mark_integer_members` leaves it: a
    /// `-0` or an integer past the `u64` or `i64` range is an integer `Number`
    /// there, and a caller that does not mark them gets the decimal text.
    fn execute_statement(
        &self,
        body: Value,
    ) -> impl Future<Output = Result<DispatchResult, DynamoDbError>> + Send;

    /// `BatchExecuteStatement`: all-read or all-write, response under `Responses`.
    fn batch_execute_statement(
        &self,
        body: Value,
    ) -> impl Future<Output = Result<DispatchResult, DynamoDbError>> + Send;

    /// `ExecuteTransaction`: all-or-nothing, response under `Responses`.
    fn execute_transaction(
        &self,
        body: Value,
    ) -> impl Future<Output = Result<DispatchResult, DynamoDbError>> + Send;
}

impl PartiqlExecutor for OperationContext {
    async fn execute_statement(&self, body: Value) -> Result<DispatchResult, DynamoDbError> {
        let ctx = &translation_context(self);
        check_member_types(&body)?;
        request_checks::check_execute_statement(&body)?;
        check_parameters(body.get("Parameters")).map_err(DynamoDbError::ValidationException)?;
        let mut req = SingleRequest::from_body(&body)?;
        // A string the service reads as a boolean is read as that boolean
        // (measured 2026-12-17: 1.0 RCU for `"true"`, `"TRUE"`, `"yes"` and
        // `"1"`, 0.5 for `"false"`, `"0"` and `"no"`). A batch or transaction
        // member keeps `from_body`'s reading, which is not measured.
        if let Some(Value::String(text)) = body.get("ConsistentRead") {
            req.consistent_read = crate::query_key_values::boolean_text(text).unwrap_or(false);
        }
        // The parse refuses an EXISTS statement (see
        // `parse_for_execute_statement`), after a parameter refused for its
        // content (measured 2026-11-18).
        let statement = parse_for_execute_statement(&req.statement, &req.parameters)
            .map_err(|e| DynamoDbError::ValidationException(e.message))?;
        match &statement {
            // A projected call (`COUNT(*)`) is reported once the target is
            // resolved (see `select::run`), so only the table name rule comes
            // ahead of it (measured 2026-11-02).
            Statement::Select(select) if select.projection_error.is_some() => {
                check_table_name(&statement)
            }
            _ => check_statement(&statement, &req.parameters, &req.statement),
        }
        .map_err(DynamoDbError::ValidationException)?;
        // Key info held for a table since deleted and created again under the
        // name misses the index, answers ResourceNotFoundException and drops
        // the cache entry (see `index_helpers::unresolved_index_error`). The
        // statement then runs once more on a new read of the table, so it is
        // authorized and answered for the current table.
        if let Some(answer) = run_statement(ctx, &statement, &req, true).await? {
            return answer;
        }
        let mut snapshot = ctx.authorized_key_info.clone();
        snapshot.remove(common::statement_table(&statement));
        let ctx = snapshot::context_with_key_info(ctx, snapshot);
        run_statement(&ctx, &statement, &req, false)
            .await?
            .expect("a statement run without a second run has an answer")
    }

    async fn batch_execute_statement(&self, body: Value) -> Result<DispatchResult, DynamoDbError> {
        // One contention deadline for the batch's statements: see `request_clock`.
        extenddb_storage::request_clock::scope(
            web_time::Instant::now(),
            batch::run(&translation_context(self), &body),
        )
        .await
    }

    async fn execute_transaction(&self, body: Value) -> Result<DispatchResult, DynamoDbError> {
        transaction::run(&translation_context(self), &body).await
    }
}

/// Run `statement` of an `ExecuteStatement`, authorized against one read of
/// its table at its place among the checks (see `authorize::gate`). `None`,
/// when `may_run_again`, for a read of an index of a table that read found
/// whose index lookup answered ResourceNotFoundException: the statement is
/// then neither authorized nor answered, and runs once more.
async fn run_statement(
    ctx: &OperationContext,
    statement: &Statement,
    req: &SingleRequest,
    may_run_again: bool,
) -> Result<Option<Result<DispatchResult, DynamoDbError>>, DynamoDbError> {
    let (ctx, key_info) = snapshot::pinned_context(ctx, common::statement_table(statement)).await?;
    let mut gate = Gate::new(&ctx, statement, key_info.as_ref(), req, Surface::Statement);
    let result = match statement {
        Statement::Select(s) => select::run(&ctx, s, req, &mut gate).await,
        other => write::run(&ctx, other, req, &mut gate).await,
    };
    let reads_index = matches!(statement, Statement::Select(s) if s.from.index.is_some());
    if may_run_again
        && reads_index
        && key_info.is_some()
        && matches!(result, Err(DynamoDbError::ResourceNotFoundException(_)))
    {
        return Ok(None);
    }
    Ok(Some(gate.settle(result).await?))
}

/// The size, in bytes and in tokens, an expression written for a statement
/// may reach: 16 bytes for each character a statement may hold.
///
/// The text written for a statement is at most 5 bytes for each of its
/// characters, plus a fixed part under 64 bytes. A name or a value becomes a
/// placeholder of at most 6 bytes (`#n` or `:v` and an index of at most 4
/// digits, since a statement of 8192 characters holds fewer than 4096 names
/// or values); each is at least 1 character, and two of them have at least
/// one character between them; an operator or a separator gains at most a
/// space on each side. The densest form, `a=1`, becomes `#nNNNN = :vNNNN`,
/// 15 bytes for 3 characters. The fixed part is what a translation adds to
/// what the statement says, such as `attribute_exists(#n0) AND ` on a
/// write's key.
///
/// The filter of a read of an index by several disjuncts that reaches back
/// to the base table writes each key condition compared with false twice,
/// as the condition and its negation (see `plan::keyed_condition`), so its
/// text is at most twice as long: 10 bytes for each character and twice the
/// fixed part, 82,048 bytes. That is within 16 bytes for each of the 8192
/// characters, 131,072, and since a token is at least one byte, the same
/// number bounds its tokens.
const TRANSLATED_EXPRESSION_LIMIT: usize = 16 * MAX_STATEMENT_LENGTH;

/// The limits the requests a statement is translated into run with: `limits`
/// with the size and token limits of an expression raised to
/// [`TRANSLATED_EXPRESSION_LIMIT`], and no operator cap. The classic limits
/// (4096 bytes, 4096 tokens and 300 operators) apply to the expressions a
/// caller writes. The text written for a statement is longer than the
/// statement wherever a name or a value becomes a placeholder, and the service
/// runs a statement within its own limits (8192 characters, 300 operators in
/// its condition) whose text would be past the classic ones (measured
/// 2026-11-02: a condition of 150 `begins_with` calls ANDed, 4275 bytes as
/// classic text). The PartiQL parser applies the operator cap to the
/// statement. The written text holds more operators wherever a NOT is pushed
/// onto the predicates under it or a key existence condition is added
/// (measured 2026-11-19: a SELECT whose WHERE is NOT over 150 ANDed
/// comparisons, 449 operators as classic text, returns the item).
/// A translated condition also takes a condition function as an operand, as
/// the service runs a statement with one (measured 2026-12-12:
/// `pk = attribute_exists(a)` runs).
///
/// A statement's parameters are not `ExpressionAttributeValues`, and the size
/// limits of those values and of a condition with its values do not apply
/// (measured 2026-12-13: a `SELECT` that compares a parameter of 2,097,153
/// bytes is served, an `UPDATE` that compares one of 1,048,600 bytes fails
/// its condition).
fn translation_limits(limits: &LimitsConfig) -> LimitsConfig {
    LimitsConfig {
        max_expression_length_bytes: TRANSLATED_EXPRESSION_LIMIT,
        max_expression_tokens: TRANSLATED_EXPRESSION_LIMIT,
        max_expression_operators: usize::MAX,
        condition_function_operands: true,
        max_expression_values_bytes: usize::MAX,
        max_resolved_expression_bytes: usize::MAX,
        ..limits.clone()
    }
}

/// The context the requests a statement is translated into run in: `ctx`
/// with the limits of [`translation_limits`].
fn translation_context(ctx: &OperationContext) -> OperationContext {
    OperationContext {
        limits: Arc::new(translation_limits(&ctx.limits)),
        ..snapshot::context_with_key_info(ctx, ctx.authorized_key_info.clone())
    }
}

/// `ctx` with a condition function refused as an operand, as in an
/// expression a caller writes.
fn classic_operands_context(ctx: &OperationContext) -> OperationContext {
    OperationContext {
        limits: Arc::new(LimitsConfig {
            condition_function_operands: false,
            ..LimitsConfig::clone(&ctx.limits)
        }),
        ..snapshot::context_with_key_info(ctx, ctx.authorized_key_info.clone())
    }
}

/// The parsed fields of a single-statement request, shared by the SELECT and
/// write executors.
pub(crate) struct SingleRequest {
    pub statement: String,
    pub parameters: Vec<AttributeValue>,
    /// The text of each parameter that is a number, as the request sends
    /// it. `parameters` hold numbers normalized (`10.0` is `10`), and
    /// `dynamodb:LeadingKeys` keeps the text's scale (see `authorize`).
    pub parameter_numbers: Vec<Option<String>>,
    pub consistent_read: bool,
    pub limit: Option<i64>,
    pub next_token: Option<String>,
    pub return_consumed_capacity: Option<String>,
    pub return_values_on_condition_check_failure: Option<String>,
}

impl SingleRequest {
    /// The request of one statement, its parameters read. Its parameters
    /// pass [`check_request_parameter_types`] and [`check_parameters`]
    /// first, so they read: a failure here is a `Parameters` member that is
    /// not a list, which fails the request.
    pub(super) fn from_body(body: &Value) -> Result<Self, DynamoDbError> {
        let req = Self::without_parameters(body)?;
        Ok(Self {
            parameters: parse_parameters(body.get("Parameters"))?,
            ..req
        })
    }

    /// The request of one statement whose parameters are not read, for a
    /// statement refused before its parameters are.
    pub(super) fn without_parameters(body: &Value) -> Result<Self, DynamoDbError> {
        let statement = body
            .get("Statement")
            .and_then(Value::as_str)
            .ok_or_else(|| DynamoDbError::ValidationException("Statement is required".to_owned()))?
            .to_owned();
        let parameters = Vec::new();
        let parameter_numbers = body
            .get("Parameters")
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .map(|value| value.get("N").and_then(Value::as_str).map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default();
        Ok(Self {
            statement,
            parameters,
            parameter_numbers,
            consistent_read: body
                .get("ConsistentRead")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            limit: crate::int32_member::read(body.get("Limit"))
                // `check_execute_statement` has refused this `Limit` in ExecuteStatement, and the
                // service ignores it in a batch or transaction member (measured 2026-11-20).
                .unwrap_or_default()
                .map(i64::from),
            next_token: body
                .get("NextToken")
                .and_then(Value::as_str)
                .map(str::to_owned),
            return_consumed_capacity: body
                .get("ReturnConsumedCapacity")
                .and_then(Value::as_str)
                .map(str::to_owned),
            return_values_on_condition_check_failure: body
                .get("ReturnValuesOnConditionCheckFailure")
                .and_then(Value::as_str)
                .map(str::to_owned),
        })
    }
}

/// Deserialize a PartiQL `Parameters` array (wire-form AttributeValues), each
/// value as the attribute value model reads it, without the members it
/// ignores (see `params::modelled_value`). [`check_request_parameter_types`]
/// and [`check_parameters`] have already refused the values the service
/// refuses, so a value the attribute value deserializer refuses here gets the
/// error a classic request gets for it (see `crate::deserialize_error`).
pub(crate) fn parse_parameters(
    value: Option<&Value>,
) -> Result<Vec<AttributeValue>, DynamoDbError> {
    let Some(value) = value else {
        return Ok(Vec::new());
    };
    let arr = value.as_array().ok_or_else(|| {
        DynamoDbError::ValidationException("Parameters must be a list".to_owned())
    })?;
    arr.iter()
        .map(|v| {
            serde_json::from_value::<AttributeValue>(modelled_value(v))
                .map_err(crate::deserialize_error)
        })
        .collect()
}

/// Check the JSON types of the parameters of a request, each item of
/// `lists` being one statement's `Parameters` (see
/// `params::check_parameter_types`). The service reads the JSON of the whole
/// request first: a value of the wrong JSON type in any statement fails the
/// request with a `SerializationException`, ahead of the checks of the
/// request and of every statement, and in `BatchExecuteStatement` no
/// statement runs (measured 2026-11-06). So this runs before anything else
/// in the request is checked.
///
/// # Errors
///
/// The `SerializationException`, worded as the attribute value
/// deserializer's refusals are (see `crate::deserialize_error`).
pub(crate) fn check_request_parameter_types<'a>(
    lists: impl IntoIterator<Item = Option<&'a Value>>,
) -> Result<(), DynamoDbError> {
    for list in lists {
        if let Some(Value::Array(parameters)) = list {
            check_parameter_types(parameters).map_err(crate::serialization_exception)?;
        }
    }
    Ok(())
}

/// The JSON types of an `ExecuteStatement`'s members, checked in the order the
/// request writes them: the service reports the first member of the wrong type
/// (measured 2026-11-20 for `Limit` and `Parameters`; 2026-12-14 for every JSON
/// type of `NextToken`, and for `Parameters`). The members checked are
/// `Parameters`, `Limit`, the four String members (see [`is_string_member`])
/// and the Boolean `ConsistentRead`. The request body keeps its members in the
/// client's order (see `extenddb-server`'s `serde_json` features).
///
/// Of the other members, a reviewer measured on 2026-12-17 `Statement` and
/// `ReturnValuesOnConditionCheckFailure` as `5` with a later `NextToken: true`,
/// `Statement: {}`, `ReturnConsumedCapacity: true`, and `ConsistentRead` as
/// `"x"`, `5`, `1.5`, `1e20`, `-0.0`, `1.` and `[]`. Every other cell (a
/// decimal, a boolean, an array or a `-0` for the String members, an object
/// or another integer for `ConsistentRead`) takes the texts measured for
/// `NextToken`, by analogy, and has not been measured.
///
/// A `ConsistentRead` string is refused unless the service reads it as a boolean
/// (see `boolean_text`), a decimal number or an array is refused as the service
/// does (measured 2026-12-17: `1.5`, `1e20`, `-0.0` and `1.` as
/// `DECIMAL_VALUE cannot be converted to Boolean`, `[]` with no message), and
/// `null` is skipped.
///
/// A number is a `DECIMAL_VALUE` when its `Number` is an `f64`. The server
/// writes an integer token that `serde_json` reads as an `f64` (`-0`, one past
/// `u64` or below `i64`) as the integer `0` before this runs (see
/// `extenddb-server`'s `mark_integer_members`). A caller that skips that step
/// gets `DECIMAL_VALUE` for those tokens; [`PartiqlExecutor::execute_statement`]
/// has the same contract.
///
/// # Errors
///
/// The `SerializationException` of the first member of the wrong type.
fn check_member_types(body: &Value) -> Result<(), DynamoDbError> {
    let Some(members) = body.as_object() else {
        return Ok(());
    };
    for (name, value) in members {
        let message = match (name.as_str(), value) {
            ("Parameters", Value::Array(_)) => {
                check_request_parameter_types([Some(value)])?;
                continue;
            }
            ("Parameters", Value::Object(_)) => STRUCTURE_TEXT,
            ("Parameters", Value::String(_) | Value::Number(_) | Value::Bool(_)) => {
                "Unexpected field type"
            }
            ("Limit", _) => {
                let _ = crate::int32_member::read(Some(value))?;
                continue;
            }
            (_, Value::Number(n)) if is_string_member(name) => {
                if n.is_f64() {
                    "DECIMAL_VALUE cannot be converted to String"
                } else {
                    "NUMBER_VALUE cannot be converted to String"
                }
            }
            (_, Value::Bool(true)) if is_string_member(name) => {
                "TRUE_VALUE cannot be converted to String"
            }
            (_, Value::Bool(false)) if is_string_member(name) => {
                "FALSE_VALUE cannot be converted to String"
            }
            (_, Value::Object(_)) if is_string_member(name) => STRUCTURE_TEXT,
            // The service answers an array with no Message, as for a `Limit`.
            (_, Value::Array(_)) if is_string_member(name) => "",
            // A string the service reads as a boolean (see
            // `crate::query_key_values::boolean_text`) is no fault.
            ("ConsistentRead", Value::String(text)) => {
                if crate::query_key_values::reads_as_boolean(text) {
                    continue;
                }
                "Unexpected token received from parser"
            }
            ("ConsistentRead", Value::Object(_)) => STRUCTURE_TEXT,
            ("ConsistentRead", Value::Number(n)) => {
                if n.is_f64() {
                    "DECIMAL_VALUE cannot be converted to Boolean"
                } else {
                    "NUMBER_VALUE cannot be converted to Boolean"
                }
            }
            ("ConsistentRead", Value::Array(_)) => "",
            _ => continue,
        };
        return Err(DynamoDbError::SerializationException(message.to_owned()));
    }
    Ok(())
}

const STRUCTURE_TEXT: &str = "Start of structure or map found where not expected";

/// The members of an `ExecuteStatement` request that are of type String.
fn is_string_member(name: &str) -> bool {
    matches!(
        name,
        "Statement"
            | "NextToken"
            | "ReturnConsumedCapacity"
            | "ReturnValuesOnConditionCheckFailure"
    )
}

/// The `Parameters` of each member of a request's statement list (the
/// `Statements` of a batch or the `TransactStatements` of a transaction).
pub(crate) fn member_parameters(list: Option<&Value>) -> impl Iterator<Item = Option<&Value>> {
    list.and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|member| member.get("Parameters"))
}

/// Check a statement's `Parameters` (as the request carries them): nesting
/// depth, number conversion, and the values the service refuses for their
/// content, such as an empty set (see `params::check_parameter_values`). The
/// JSON types of every parameter of the request are checked first (see
/// [`check_request_parameter_types`]). The service answers this ahead of the
/// target's key checks, and in `ExecuteTransaction` without a
/// statement-position prefix (measured 2026-11-02 and 2026-11-06), so it runs
/// before the statement is parsed.
///
/// The walk follows the parsed body, with parameters and list elements in
/// request order. It visits the members of a map in the order the service
/// checks them, the order a Java `HashMap` of the map yields them (see
/// `extenddb_core::map_order::hash_map_order`; measured 2026-11-12 and
/// 2026-11-19).
///
/// # Errors
///
/// Returns the service's message for the first problem the walk reaches.
pub(crate) fn check_parameters(parameters: Option<&Value>) -> Result<(), String> {
    let Some(Value::Array(items)) = parameters else {
        return Ok(());
    };
    check_parameter_values(items)
}

/// The checks a parsed statement gets before its target is resolved, in
/// this order: the table name rule, a projected call (`COUNT(*)`), the
/// literals of the condition (number literals against the item number
/// rules, empty bags, number sets with two equal members), the operand types
/// of ordering comparisons and the bounds of a BETWEEN, a `set_add` or
/// `set_delete` whose first argument is not its target (see the parser's
/// `walk`), the values an INSERT or an UPDATE writes (the same literal
/// checks, and the calls of a SET value), update paths that overlap or
/// conflict, then the operator count of the SET values, which a `?` with no
/// parameter comes ahead of, then the operand types of the SET values' `+`
/// and `-`, which it also comes ahead of. `source` is the statement's text.
/// The first three come in that order on all three operations (measured
/// 2026-11-02), except that `ExecuteStatement` reports a projected call once
/// the target is resolved; the condition's literals come ahead of the
/// operand types and the written values after them, and the written values
/// ahead of overlapping paths (measured 2026-11-06, see `values`). The
/// operator count comes after all of them (measured 2026-12-13, see the
/// parser's `walk`).
///
/// # Errors
///
/// Returns the service's message for the first failure.
pub(crate) fn check_statement(
    stmt: &Statement,
    params: &[AttributeValue],
    source: &str,
) -> Result<(), String> {
    check_statement_before_operands(stmt, params, source)?;
    check_operand_types(stmt, params)
}

/// The checks of [`check_statement`] that come ahead of the operand types of
/// an UPDATE's SET values. ExecuteTransaction runs these for every member
/// when it parses them and the operand types of each member in member order
/// afterwards (see `transaction::check_operands`).
///
/// # Errors
///
/// Returns the service's message for the first failure.
pub(crate) fn check_statement_before_operands(
    stmt: &Statement,
    params: &[AttributeValue],
    source: &str,
) -> Result<(), String> {
    check_table_name(stmt)?;
    if let Statement::Select(select) = stmt
        && let Some(message) = &select.projection_error
    {
        return Err(message.clone());
    }
    check_condition_values_in(stmt, source)?;
    check_ordering_operands(stmt, params)?;
    if let Statement::Update(update) = stmt
        && let Some(refusal) = &update.set_call_refusal
    {
        return Err(refusal.clone());
    }
    check_written_values(stmt, source)?;
    let Statement::Update(update) = stmt else {
        return Ok(());
    };
    write::check_overlapping_paths(update)?;
    if update.operator_count_refused {
        check_parameter_count(stmt, params.len())?;
        return Err(too_many_operators());
    }
    Ok(())
}

/// The operand types of an UPDATE's SET values' `+` and `-`, the last check
/// of [`check_statement`]. The first SET clause's refusal comes first, and
/// the parameter count comes ahead of the operand type, wherever the `?`
/// sits (measured 2026-12-15). It comes after the operator count, which the
/// parser leaves unrefused when the operand that is not a number comes
/// before the count passes 300.
///
/// # Errors
///
/// Returns the service's message for the first failure.
pub(crate) fn check_operand_types(
    stmt: &Statement,
    params: &[AttributeValue],
) -> Result<(), String> {
    let Statement::Update(update) = stmt else {
        return Ok(());
    };
    if let Some(message) = update
        .sets
        .iter()
        .find_map(|set| write::operand_type_refusal(&set.value, params))
    {
        check_parameter_count(stmt, params.len())?;
        return Err(message);
    }
    Ok(())
}

/// Refuse a statement with more `?` placeholders than the `supplied`
/// parameters. Supplying more parameters than placeholders is not an error.
///
/// # Errors
///
/// Returns the service's count-mismatch message.
pub(crate) fn check_parameter_count(stmt: &Statement, supplied: usize) -> Result<(), String> {
    if supplied < stmt.parameter_count() {
        return Err(PARAMETER_COUNT_MISMATCH.to_owned());
    }
    Ok(())
}

/// The table name rule, the first check a parsed statement gets.
///
/// # Errors
///
/// Returns the service's refusal of the name.
pub(crate) fn check_table_name(stmt: &Statement) -> Result<(), String> {
    match table_name_refusal(stmt) {
        Some(refusal) => Err(refusal.to_owned()),
        None => Ok(()),
    }
}

/// Drop the expression-kind prefix (`Invalid FilterExpression: ` and the like)
/// from an error raised by a classic handler a statement was translated into.
/// The prefix names an expression the caller never wrote. Measured 2026-11-02:
/// the operand-type messages of a read's filter and of a write's condition
/// ("Incorrect operand type for operator or function; ...") come without it.
/// The messages the update evaluation raises ("The document path provided in
/// the update expression is invalid for update", "An operand in the update
/// expression has an incorrect data type") carry no prefix on either side, and
/// no other prefixed message was measured. The `1 validation error detected: `
/// that PutItem, UpdateItem and DeleteItem put in front of their
/// expression-stage messages goes first (see
/// `expression_helpers::single_item_write_prefix`): a statement names no
/// expression, and the dual-target PartiQL suites pin those messages bare.
pub(crate) fn bare_expression_error(err: DynamoDbError) -> DynamoDbError {
    const PREFIXES: [&str; 5] = [
        "Invalid FilterExpression: ",
        "Invalid ConditionExpression: ",
        "Invalid KeyConditionExpression: ",
        "Invalid UpdateExpression: ",
        "Invalid ProjectionExpression: ",
    ];
    match crate::expression_helpers::strip_single_item_write_prefix(err) {
        DynamoDbError::ValidationException(message) => {
            let bare = PREFIXES
                .iter()
                .find_map(|prefix| message.strip_prefix(prefix))
                .unwrap_or(&message);
            DynamoDbError::ValidationException(statement_refusal(bare))
        }
        other => other,
    }
}

/// Bind a positional parameter, returning the service's count-mismatch message
/// when the index is out of range. Supplying more parameters than placeholders
/// is not an error (the extras are ignored); supplying fewer is.
pub(crate) fn bind_parameter(
    params: &[AttributeValue],
    index: usize,
) -> Result<AttributeValue, DynamoDbError> {
    params.get(index).cloned().ok_or_else(|| {
        DynamoDbError::ValidationException(
            "Number of parameters in request and statement don't match.".to_owned(),
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::partiql::parse;

    fn message(err: DynamoDbError) -> String {
        match err {
            DynamoDbError::ValidationException(m) => m,
            other => panic!("expected ValidationException, got {other:?}"),
        }
    }

    #[test]
    fn a_translated_expression_may_reach_sixteen_bytes_a_statement_character() {
        let classic = LimitsConfig::default();
        let translated = translation_limits(&classic);
        assert_eq!(translated.max_expression_length_bytes, 131_072);
        assert_eq!(translated.max_expression_tokens, 131_072);
        assert_eq!(translated.max_expression_values_bytes, usize::MAX);
        assert_eq!(translated.max_resolved_expression_bytes, usize::MAX);
        // The other limits are the caller's.
        assert_eq!(
            translated.max_expression_depth,
            classic.max_expression_depth
        );
        assert_eq!(
            translated.max_attribute_name_bytes,
            classic.max_attribute_name_bytes
        );
        // The PartiQL parser counts the statement's operators instead.
        assert_eq!(classic.max_expression_operators, 300);
        assert_eq!(translated.max_expression_operators, usize::MAX);
    }

    #[test]
    fn only_a_translated_condition_takes_a_condition_function_as_an_operand() {
        let classic = LimitsConfig::default();
        let translated = translation_limits(&classic);
        assert!(!classic.condition_function_operands);
        assert!(translated.condition_function_operands);
    }

    #[test]
    fn the_expression_prefix_is_dropped() {
        let sentence = "Incorrect operand type for operator or function; operator or function: <, \
                        operand type: BOOL";
        for kind in [
            "FilterExpression",
            "ConditionExpression",
            "KeyConditionExpression",
            "UpdateExpression",
            "ProjectionExpression",
        ] {
            let err = DynamoDbError::ValidationException(format!("Invalid {kind}: {sentence}"));
            assert_eq!(message(bare_expression_error(err)), sentence, "{kind}");
        }
    }

    #[test]
    fn the_single_item_write_wrapper_is_dropped_with_the_prefix() {
        let sentence = "Two document paths overlap with each other; must remove or rewrite \
                        one of these paths; path one: [a], path two: [a]";
        let wrapped = crate::expression_helpers::single_item_write_prefix(
            DynamoDbError::ValidationException(format!("Invalid UpdateExpression: {sentence}")),
        );
        assert_eq!(
            message(wrapped.clone()),
            format!("1 validation error detected: Invalid UpdateExpression: {sentence}")
        );
        assert_eq!(message(bare_expression_error(wrapped)), sentence);
        // A message the wrapper did not add keeps its `1 validation error
        // detected: `.
        let enum_refusal = "1 validation error detected: Value 'X' at 'returnValues' failed to \
                            satisfy constraint: Member must satisfy enum value set: [NONE, \
                            ALL_OLD]";
        assert_eq!(
            message(bare_expression_error(DynamoDbError::ValidationException(
                enum_refusal.to_owned()
            ))),
            enum_refusal
        );
    }

    #[test]
    fn the_attribute_type_refusal_lists_the_types_as_a_statement_does() {
        let err = DynamoDbError::ValidationException(
            "Invalid FilterExpression: Invalid attribute type name found; type: X, valid types: \
             {S,SS,N,NS,B,BS,BOOL,NULL,L,M}"
                .to_owned(),
        );
        assert_eq!(
            message(bare_expression_error(err)),
            "Invalid attribute type name found; type: X, valid types: \
             {N,BS,L,B,NULL,M,S,SS,NS,BOOL}"
        );
    }

    #[test]
    fn the_attribute_type_refusal_echoes_the_type_name_as_sent() {
        let err = DynamoDbError::ValidationException(
            "Invalid FilterExpression: Invalid attribute type name found; type: valid types: \
             {S,SS,N,NS,B,BS,BOOL,NULL,L,M}, valid types: {S,SS,N,NS,B,BS,BOOL,NULL,L,M}"
                .to_owned(),
        );
        assert_eq!(
            message(bare_expression_error(err)),
            "Invalid attribute type name found; type: valid types: \
             {S,SS,N,NS,B,BS,BOOL,NULL,L,M}, valid types: {N,BS,L,B,NULL,M,S,SS,NS,BOOL}"
        );
    }

    #[test]
    fn other_errors_pass_through_unchanged() {
        let plain = DynamoDbError::ValidationException(
            "One or more parameter values were invalid: Missing the key pk in the item".to_owned(),
        );
        assert_eq!(
            message(bare_expression_error(plain)),
            "One or more parameter values were invalid: Missing the key pk in the item"
        );
        let other = bare_expression_error(DynamoDbError::ResourceNotFoundException(
            "Requested resource not found".to_owned(),
        ));
        assert!(matches!(other, DynamoDbError::ResourceNotFoundException(_)));
    }

    #[test]
    fn parameters_are_checked_as_the_request_carries_them() {
        assert_eq!(check_parameters(None), Ok(()));
        let body: Value = serde_json::json!({
            "Parameters": [{"S": "a"}, {"L": [{"N": "1"}, {"N": "1e99999999999"}]}]
        });
        assert_eq!(
            check_parameters(body.get("Parameters")),
            Err("The parameter cannot be converted to a numeric value: 1e99999999999".to_owned())
        );
        let body: Value = serde_json::json!({ "Parameters": [{"N": ""}] });
        assert_eq!(
            check_parameters(body.get("Parameters")),
            Err("The parameter cannot be converted to a numeric value".to_owned())
        );
    }

    #[test]
    fn a_parameter_of_the_wrong_json_type_in_any_statement_fails_the_request() {
        // (measured 2026-11-06: a content problem in an earlier statement,
        // or in the same one, does not come first)
        let body = serde_json::json!({ "Statements": [
            { "Statement": "x", "Parameters": [{"SS": []}] },
            { "Statement": "y" },
            { "Statement": "z", "Parameters": [{"S": "a"}, {"SS": [1]}] },
        ]});
        match check_request_parameter_types(member_parameters(body.get("Statements"))) {
            Err(DynamoDbError::SerializationException(message)) => assert_eq!(
                message,
                "Start of structure or map found where not expected: SS member must be a string"
            ),
            other => panic!("expected a SerializationException, got {other:?}"),
        }
        let body = serde_json::json!({ "Parameters": [{"SS": []}, {"X": 1}, {"S": null}] });
        assert!(check_request_parameter_types([body.get("Parameters")]).is_ok());
        assert!(check_request_parameter_types(member_parameters(None)).is_ok());
    }

    #[test]
    fn the_first_member_of_the_wrong_json_type_in_written_order_is_refused() {
        // The first five rows are the issue's, measured 2026-11-20.
        let first = |json: &str| match check_member_types(&serde_json::from_str(json).unwrap()) {
            Err(DynamoDbError::SerializationException(m)) => m,
            other => panic!("expected a SerializationException, got {other:?}"),
        };
        assert_eq!(
            first(r#"{"Limit": "2", "Parameters": [1]}"#),
            "STRING_VALUE cannot be converted to Integer"
        );
        // The `Parameters` text itself is #884's.
        assert_ne!(
            first(r#"{"Parameters": [1], "Limit": "2"}"#),
            "STRING_VALUE cannot be converted to Integer"
        );
        assert_eq!(
            first(r#"{"Limit": true, "Parameters": [{"S": 1}]}"#),
            "TRUE_VALUE cannot be converted to Integer"
        );
        assert_eq!(
            first(r#"{"NextToken": 5, "Limit": "2"}"#),
            "NUMBER_VALUE cannot be converted to String"
        );
        assert_eq!(
            first(r#"{"Limit": "2", "NextToken": 5}"#),
            "STRING_VALUE cannot be converted to Integer"
        );
        assert_eq!(
            first(r#"{"NextToken": 5}"#),
            "NUMBER_VALUE cannot be converted to String"
        );
        for (body, message) in [
            (
                r#"{"NextToken": true, "Limit": "2"}"#,
                "TRUE_VALUE cannot be converted to String",
            ),
            (
                r#"{"NextToken": false}"#,
                "FALSE_VALUE cannot be converted to String",
            ),
            (r#"{"NextToken": {"a": 1}}"#, STRUCTURE_TEXT),
            (r#"{"NextToken": []}"#, ""),
            (r#"{"NextToken": ["a"]}"#, ""),
            (
                r#"{"Parameters": "x", "Limit": "2"}"#,
                "Unexpected field type",
            ),
            (
                r#"{"Parameters": 5, "NextToken": 5}"#,
                "Unexpected field type",
            ),
            (r#"{"Parameters": true}"#, "Unexpected field type"),
            (r#"{"Parameters": {}, "Limit": "2"}"#, STRUCTURE_TEXT),
        ] {
            assert_eq!(first(body), message, "{body}");
        }
        // The other String members are given the texts measured for
        // `NextToken`, the first member written winning over a later one. Of
        // these 18 cells, a reviewer measured on 2026-12-17 `Statement: 5`,
        // `Statement: {}`, `ReturnConsumedCapacity: true` and
        // `ReturnValuesOnConditionCheckFailure: 5`; the others are unmeasured.
        for member in [
            "Statement",
            "ReturnConsumedCapacity",
            "ReturnValuesOnConditionCheckFailure",
        ] {
            for (value, message) in [
                ("5", "NUMBER_VALUE cannot be converted to String"),
                ("5.5", "DECIMAL_VALUE cannot be converted to String"),
                ("true", "TRUE_VALUE cannot be converted to String"),
                ("false", "FALSE_VALUE cannot be converted to String"),
                ("{}", STRUCTURE_TEXT),
                ("[]", ""),
            ] {
                let body = format!(r#"{{"{member}": {value}, "NextToken": true, "Limit": "2"}}"#);
                assert_eq!(first(&body), message, "{body}");
            }
            let body = format!(r#"{{"{member}": "x", "NextToken": true}}"#);
            assert_eq!(first(&body), "TRUE_VALUE cannot be converted to String");
        }
        for (value, message) in [
            ("5", "NUMBER_VALUE cannot be converted to Boolean"),
            ("{}", STRUCTURE_TEXT),
            (r#""x""#, "Unexpected token received from parser"),
            (r#""""#, "Unexpected token received from parser"),
            (r#"" true""#, "Unexpected token received from parser"),
            (r#""null""#, "Unexpected token received from parser"),
            ("1.5", "DECIMAL_VALUE cannot be converted to Boolean"),
            ("1e20", "DECIMAL_VALUE cannot be converted to Boolean"),
            ("-0.0", "DECIMAL_VALUE cannot be converted to Boolean"),
            ("[]", ""),
        ] {
            let body = format!(r#"{{"ConsistentRead": {value}, "NextToken": 5}}"#);
            assert_eq!(first(&body), message, "{body}");
        }
        // A boolean, null and a string the service reads as a boolean (any
        // ASCII case) are no fault, so the later `NextToken` is answered.
        for value in [
            "true",
            "false",
            "null",
            r#""true""#,
            r#""false""#,
            r#""TRUE""#,
            r#""True""#,
            r#""FALSE""#,
            r#""1""#,
            r#""0""#,
            r#""yes""#,
            r#""tRuE""#,
        ] {
            let body = format!(r#"{{"ConsistentRead": {value}, "NextToken": 5}}"#);
            assert_eq!(
                first(&body),
                "NUMBER_VALUE cannot be converted to String",
                "{body}"
            );
        }
        // A literal with a fraction or an exponent parses as an `f64`.
        for literal in [
            "5.0",
            "5.5",
            "-5.5",
            "5e0",
            "1e5",
            "1E2",
            "1e-5",
            "-0.0",
            "-0e0",
            "-1e19",
            "-1.5e19",
            "2e19",
            "18446744073709551616.5",
            "1e20",
        ] {
            assert_eq!(
                first(&format!(r#"{{"NextToken": {literal}}}"#)),
                "DECIMAL_VALUE cannot be converted to String",
                "{literal}"
            );
        }
        // The server writes an integer token that parses as an `f64` (`-0`,
        // `18446744073709551616`, `100000000000000000000`) as `0`.
        for body in [
            serde_json::json!({"NextToken": 5}),
            serde_json::json!({"NextToken": 0}),
            serde_json::json!({"NextToken": -9_223_372_036_854_775_808_i64}),
            serde_json::json!({"NextToken": u64::MAX}),
        ] {
            match check_member_types(&body) {
                Err(DynamoDbError::SerializationException(m)) => {
                    assert_eq!(m, "NUMBER_VALUE cannot be converted to String", "{body}");
                }
                other => panic!("expected a SerializationException, got {other:?}"),
            }
        }
        for body in [
            r#"{"NextToken": null}"#,
            r#"{"NextToken": ""}"#,
            r#"{"Parameters": null}"#,
        ] {
            assert!(check_member_types(&serde_json::from_str(body).unwrap()).is_ok());
        }
        assert!(check_member_types(&serde_json::json!({"NextToken": "t"})).is_ok());
    }

    #[test]
    fn a_parameter_is_read_without_the_members_the_model_ignores() {
        let body = serde_json::json!({
            "Statement": "x",
            "Parameters": [{"S": "a", "X": "1"}, {"N": "10", "B": null}],
        });
        let req = SingleRequest::from_body(&body).unwrap();
        assert_eq!(
            req.parameters,
            vec![
                AttributeValue::S("a".to_owned()),
                AttributeValue::N("10".to_owned())
            ]
        );
        assert_eq!(req.parameter_numbers, vec![None, Some("10".to_owned())]);
    }

    /// The statement checks of `sql` with the parameters `params`.
    fn checked(sql: &str, params: &[AttributeValue]) -> Result<(), String> {
        // The parser's walk refuses an empty bag in the condition itself.
        let stmt = parse(sql).map_err(|e| e.message)?;
        check_statement(&stmt, params, sql)
    }

    #[test]
    fn an_update_operand_that_is_not_a_number_is_refused_by_the_statement_checks() {
        // The service refuses it before it reads the table (measured
        // 2026-12-13), even beside 301 operators.
        let many = (0..301)
            .map(|i| format!("z{i} = 1 + {i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("UPDATE \"tbl\" SET y = a + (b - 'x'), {many} WHERE pk = 'q'");
        assert_eq!(
            checked(&sql, &[]),
            Err(
                "Incorrect operand type for operator or function; operator or function: -, \
                 operand type: S"
                    .to_owned()
            )
        );
        let params = [AttributeValue::Bool(true)];
        assert_eq!(
            checked(
                "UPDATE \"tbl\" SET y = if_not_exists(a, ? + 1) WHERE pk = 'q'",
                &params
            ),
            Err(
                "Incorrect operand type for operator or function; operator or function: +, \
                 operand type: BOOL"
                    .to_owned()
            )
        );
    }

    #[test]
    fn the_innermost_operand_type_and_the_parameter_count_come_first() {
        // Measured 2026-12-15: the nested operators and call arguments are
        // checked before the operator above them, and the parameter count
        // before any operand type.
        let operand = |symbol: &str, ty: &str| {
            Err(format!(
                "Incorrect operand type for operator or function; operator or function: \
                 {symbol}, operand type: {ty}"
            ))
        };
        for (value, symbol, ty) in [
            ("('x' + a) - true", "+", "S"),
            ("'x' - (true + a)", "+", "BOOL"),
            ("if_not_exists(a, 'x' + 1) + true", "+", "S"),
            // Two failing operands or subtrees: the left comes first.
            ("'x' + true", "+", "S"),
            ("true + 'x'", "+", "BOOL"),
            ("('x' + a) - (true + a)", "+", "S"),
            ("(true + a) - ('x' + a)", "+", "BOOL"),
        ] {
            let sql = format!("UPDATE \"tbl\" SET y = {value} WHERE pk = 'q'");
            assert_eq!(checked(&sql, &[]), operand(symbol, ty), "{value}");
        }
        // A `?` bound to a BOOL on the left, a literal string on the right.
        assert_eq!(
            checked(
                "UPDATE \"tbl\" SET y = ? + 'x' WHERE pk = 'q'",
                &[AttributeValue::Bool(true)]
            ),
            operand("+", "BOOL")
        );
        // The first SET clause's refusal comes before a later clause's.
        assert_eq!(
            checked(
                "UPDATE \"tbl\" SET y = 'x' + a, z = true + a WHERE pk = 'q'",
                &[]
            ),
            operand("+", "S")
        );
        assert_eq!(
            checked(
                "UPDATE \"tbl\" SET y = true + a, z = 'x' + a WHERE pk = 'q'",
                &[]
            ),
            operand("+", "BOOL")
        );
        assert_eq!(
            checked("UPDATE \"tbl\" SET z = ?, y = 'x' + a WHERE pk = 'q'", &[]),
            Err(PARAMETER_COUNT_MISMATCH.to_owned())
        );
    }

    const OPERAND_TYPE: &str = "Incorrect operand type for operator or function; operator or function: <, operand type: \
         BOOL";

    #[test]
    fn statement_checks_run_the_table_name_rule_first() {
        // A number in a condition is refused by the parser; one in a SET
        // value is left to these checks.
        for sql in [
            "UPDATE \"t\" SET q = 1e126 WHERE pk = 'a'",
            "UPDATE \"t\" SET q = size(m) WHERE pk = 'a'",
        ] {
            assert_eq!(
                checked(sql, &[]),
                Err(
                    "Table name should be within the length [3, 255] and only contain 'a-z', \
                     'A-Z', '0-9', '-', '_', '.'."
                        .to_owned()
                ),
                "{sql}"
            );
        }
    }

    #[test]
    fn a_projected_call_is_checked_after_the_name_rule_and_before_literals() {
        const PROJECTED_CALL: &str = "Unexpected path component at 1:8:5";
        assert_eq!(
            checked("SELECT COUNT(*) FROM \"t\" WHERE pk = 'a'", &[]),
            Err(
                "Table name should be within the length [3, 255] and only contain 'a-z', \
                 'A-Z', '0-9', '-', '_', '.'."
                    .to_owned()
            )
        );
        for sql in [
            "SELECT COUNT(*) FROM \"tbl\" WHERE pk = 1e126",
            "SELECT COUNT(*) FROM \"tbl\" WHERE pk = 'a' AND v < true",
        ] {
            assert_eq!(checked(sql, &[]), Err(PROJECTED_CALL.to_owned()), "{sql}");
        }
    }

    #[test]
    fn a_set_call_whose_first_argument_is_not_its_target_comes_after_the_condition() {
        const SET_ADD: &str =
            "The first argument to SET_ADD must equal the assignment value at 1:22:7";
        for (sql, expected) in [
            (
                "UPDATE \"tbl\" SET x = set_add(z, 1) WHERE pk = 'a' AND y BETWEEN 1 AND 'b'",
                "The BETWEEN operator requires same data type for lower and upper bounds; lower \
                 bound operand: AttributeValue: {N:1}, upper bound operand: AttributeValue: {S:b}",
            ),
            (
                "UPDATE \"tbl\" SET x = set_add(z, 1) WHERE pk = 'a' AND x > true",
                "Incorrect operand type for operator or function; operator or function: >, \
                 operand type: BOOL",
            ),
            (
                "UPDATE \"tbl\" SET x = set_add(z, 1), y = 1e126 WHERE pk = 'a'",
                SET_ADD,
            ),
            (
                "UPDATE \"tbl\" SET x = set_add(z, 1), y = -0.0 WHERE pk = 'a'",
                SET_ADD,
            ),
        ] {
            assert_eq!(checked(sql, &[]), Err(expected.to_owned()), "{sql}");
        }
    }

    #[test]
    fn statement_checks_run_overlapping_update_paths_last() {
        assert_eq!(
            checked("UPDATE \"tbl\" SET q = 1, q = 2 WHERE pk = 'a'", &[]),
            Err(
                "Two document paths overlap with each other; must remove or rewrite one of \
                 these paths; path one: [q], path two: [q]"
                    .to_owned()
            )
        );
        assert!(
            checked("UPDATE \"tbl\" SET q = 1e126, q = 2 WHERE pk = 'a'", &[])
                .unwrap_err()
                .starts_with("Number overflow.")
        );
        // (measured 2026-11-06, in both orders)
        for sql in [
            "UPDATE \"tbl\" SET a = size(m), a = 1 WHERE pk = 'a'",
            "UPDATE \"tbl\" SET a = 1, a = size(m) WHERE pk = 'a'",
        ] {
            assert_eq!(
                checked(sql, &[]),
                Err(
                    "The function is not allowed in an update expression; function: size"
                        .to_owned()
                ),
                "{sql}"
            );
        }
    }

    #[test]
    fn the_written_values_are_checked_after_the_operand_types() {
        // (measured 2026-11-06, with a literal and with a parameter)
        let params = [AttributeValue::Bool(true)];
        for (sql, params) in [
            (
                "UPDATE \"tbl\" SET q = 1e126 WHERE pk = 'a' AND val < ?",
                &params[..],
            ),
            (
                "UPDATE \"tbl\" SET q = 1e126 WHERE pk = 'a' AND val < true",
                &[],
            ),
            (
                "UPDATE \"tbl\" SET q = size(m) WHERE pk = 'a' AND val < ?",
                &params[..],
            ),
            (
                "UPDATE \"tbl\" SET q = upper(m) WHERE pk = 'a' AND val < true",
                &[],
            ),
            (
                "UPDATE \"tbl\" SET q = <<>> WHERE pk = 'a' AND val < true",
                &[],
            ),
            (
                "SELECT * FROM \"tbl\" WHERE pk = 1 AND val < ?",
                &params[..],
            ),
        ] {
            assert_eq!(checked(sql, params), Err(OPERAND_TYPE.to_owned()), "{sql}");
        }
    }

    /// UPDATE statements whose SET values hold 301 operators, alone or with
    /// one more assignment or condition, the parameters of the request, and
    /// the answer of these checks: the service's answer before it reads the
    /// table, or `Ok(())` for arithmetic on a literal, or on a `?` bound to
    /// a value, that is not a number, which the translation refuses for its
    /// type (measured in us-east-1 on 2026-11-24 and 2026-11-28, each
    /// statement twice, with the assignment beside the 301, on 2026-11-29
    /// with it written first and written last, on 2026-12-12 for the
    /// repeated key, on 2026-12-13, each statement twice, in both places,
    /// on a table that exists and on one that does not, and on 2026-12-14
    /// four times for a sign on the right of the 301st operator). The answer
    /// of a sign, of a call with the wrong number of arguments and of
    /// arithmetic on a value that is not a number depends on where it is
    /// written; the rest do not. tests/test_partiql_limits.py sends the same
    /// statements.
    fn set_operator_counts() -> Vec<(String, Vec<AttributeValue>, Result<(), String>)> {
        let ops = |n: usize| {
            (0..n)
                .map(|i| format!("x{i} = a + 1"))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let flat = ops(301);
        let groups = |n: usize| format!("y = {}'x'{}", "(".repeat(n), " + 1)".repeat(n));
        let calls_and_groups = |n: usize| {
            format!(
                "y = {}'x'+1{}",
                "(if_not_exists(b,".repeat(n),
                ")+1)+1".repeat(n)
            )
        };
        let update = |sets: &str| format!("UPDATE \"tbl\" SET {sets} WHERE pk = 'q'");
        let count = || Err(too_many_operators());
        // The statements that reach the string operator, which the service
        // refuses ahead of the table (measured 2026-12-13).
        let refused = |symbol: &str| {
            Err(format!(
                "Incorrect operand type for operator or function; operator or function: \
                 {symbol}, operand type: S"
            ))
        };
        let plus_s = || refused("+");
        let minus_s = || refused("-");
        let overflow = "Number overflow. Attempting to store a number with magnitude larger than \
                        supported range under root";
        let nesting = |step: &str| {
            format!(
                "Nesting Levels have exceeded supported limits under root{}",
                step.repeat(32)
            )
        };
        let lists = format!("y = {}1{}", "[".repeat(33), "]".repeat(33));
        let maps = format!("y = {}1{}", "{'a': ".repeat(33), "}".repeat(33));
        let operands = |name: &str, count: usize| {
            Err(format!(
                "Incorrect number of operands for operator or function; operator or function: \
                 {name}, number of operands: {count}"
            ))
        };
        let mut rows = vec![
            (update(&ops(300)), Ok(())),
            (update(&flat), count()),
            (format!("{} RETURNING ALL NEW *", update(&flat)), count()),
            (
                format!("UPDATE \"tbl\" SET {flat} WHERE pk = 'q' AND pk = 'r'"),
                count(),
            ),
            (
                update(&format!(
                    "x = {}1{}",
                    "if_not_exists(x, ".repeat(301),
                    ")".repeat(301)
                )),
                count(),
            ),
            (update(&format!("y = -a, {flat}")), operands("-", 1)),
            (update(&format!("{flat}, y = -a")), count()),
            (update(&format!("{}, y = -(a + 1)", ops(300))), count()),
            (
                update(&format!("{}, y = 'x' + -b", ops(300))),
                operands("-", 1),
            ),
            // Not measured: a sign or a string sum in a call that is the
            // 301st operator, or on the right of the 301st (main's answers).
            (
                update(&format!("{}, y = if_not_exists(c, -b)", ops(300))),
                operands("-", 1),
            ),
            (
                update(&format!("{}, y = 'x' + if_not_exists(c, -b)", ops(300))),
                operands("-", 1),
            ),
            (
                update(&format!("{}, y = if_not_exists(c, 'x' + a)", ops(300))),
                plus_s(),
            ),
            (
                update(&format!("{}, y = 1 + ('x' + a)", ops(300))),
                plus_s(),
            ),
            // A SET value that holds more than 301 operators round the
            // string and before it: 299 calls, each on the right of a `1+`,
            // round 300 sums and the string. The count keeps the
            // translation within the stack (see the parser's `walk`).
            (
                update(&format!(
                    "y = {}{}1{} + ('x' + 1){}",
                    "1+if_not_exists(b,".repeat(299),
                    "(".repeat(300),
                    "+1)".repeat(300),
                    ")".repeat(299)
                )),
                count(),
            ),
            (
                update(&format!("y = if_not_exists(a, 1, 2), {flat}")),
                operands("if_not_exists", 3),
            ),
            (
                format!("UPDATE \"tbl\" SET {flat} WHERE pk = 'q' AND x < true"),
                Err(OPERAND_TYPE.to_owned()),
            ),
            (
                format!("UPDATE \"tbl\" SET {flat} WHERE pk = 'q' AND b = <<>>"),
                Err("Empty bags are not supported".to_owned()),
            ),
            // The service names another path second when other paths come
            // before the pair (`[x129]` after the 301, `[x2]` after three).
            (
                update(&format!("q = 1, q = 2, {flat}")),
                Err(
                    "Two document paths overlap with each other; must remove or rewrite one \
                     of these paths; path one: [q], path two: [q]"
                        .to_owned(),
                ),
            ),
            // Arithmetic on a literal that holds no more than the 301st
            // operator, then past it.
            (update(&format!("y = 'x' - a, {flat}")), minus_s()),
            (update(&format!("{}, y = 'x' + a", ops(300))), plus_s()),
            (update(&format!("{}, y = a + 'x'", ops(300))), plus_s()),
            (
                update(&format!("{}, y = 'x' + a, z = a + 1", ops(299))),
                plus_s(),
            ),
            (update(&format!("{}, y = (a + 1) + 'x'", ops(300))), count()),
            (
                update(&format!("y = if_not_exists(b, 'x' + a), {flat}")),
                plus_s(),
            ),
            // The string in 300 groups, each closed by a `+ 1`, then in 301,
            // and in 150 and 151 levels of a call in a group, each closed by a
            // `+1`. The service gives the operand type for 301 groups and 151
            // levels too (measured at 301, 400 and 1000 groups, and at 151 and
            // 300 levels); the count keeps the translation within 300 groups
            // and calls (see the parser's `walk`).
            (update(&groups(300)), plus_s()),
            (update(&groups(301)), count()),
            (update(&calls_and_groups(150)), plus_s()),
            (update(&calls_and_groups(151)), count()),
        ];
        for (literal, code) in [
            ("'x'", "S"),
            ("true", "BOOL"),
            ("null", "NULL"),
            ("[1]", "L"),
            ("{'a': 1}", "M"),
            ("<<1>>", "NS"),
            ("<<'a'>>", "SS"),
        ] {
            for value in [format!("y = {literal} + a"), format!("y = a + {literal}")] {
                // First, the operand type comes ahead of the table (measured
                // 2026-12-13); after 301 operators, the count does.
                let operand = format!(
                    "Incorrect operand type for operator or function; operator or function: +, \
                     operand type: {code}"
                );
                rows.push((update(&format!("{value}, {flat}")), Err(operand)));
                rows.push((update(&format!("{flat}, {value}")), count()));
            }
        }
        for (value, want) in [
            ("y = 1e200", overflow.to_owned()),
            ("y = 1e126", overflow.to_owned()),
            (
                "y = size(a)",
                "The function is not allowed in an update expression; function: size".to_owned(),
            ),
            (lists.as_str(), nesting("[0]")),
            (maps.as_str(), nesting(".a")),
            ("y = ?", PARAMETER_COUNT_MISMATCH.to_owned()),
            (
                "y = <<1, 'a'>>",
                "Unsupported data type in Bag. DynamoDB only supports either numbers or \
                 strings in bags"
                    .to_owned(),
            ),
            (
                "\"\" = 1",
                "Path component cannot be an empty string".to_owned(),
            ),
            ("y = <<>>", "Empty bags are not supported".to_owned()),
            (
                "y = <<1, 1.0>>",
                "One or more parameter values were invalid: Input collection [1, 1.0] contains \
                 duplicates! under root"
                    .to_owned(),
            ),
            (
                "y = <<'a', 'a'>>",
                "One or more parameter values were invalid: Input collection [a, a] contains \
                 duplicates."
                    .to_owned(),
            ),
        ] {
            rows.push((update(&format!("{value}, {flat}")), Err(want.clone())));
            rows.push((update(&format!("{flat}, {value}")), Err(want)));
        }
        // The refusals that name where the call or the number is written.
        for sets in [format!("y = foo(a), {flat}"), format!("{flat}, y = foo(a)")] {
            let sql = update(&sets);
            let column = sql.find("foo(").unwrap() + 1;
            rows.push((
                sql,
                Err(format!("Unrecognized function: foo at 1:{column}:3")),
            ));
        }
        for sets in [format!("y = -0.0, {flat}"), format!("{flat}, y = -0.0")] {
            let sql = update(&sets);
            let column = sql.find("-0.0").unwrap() + 2;
            rows.push((
                sql,
                Err(format!(
                    "Negative zero decimal is not supported under key root at 1:{column}:3"
                )),
            ));
        }
        let mut rows: Vec<_> = rows
            .into_iter()
            .map(|(sql, want)| (sql, Vec::new(), want))
            .collect();
        // A `?` bound to a value is answered as the same literal is.
        let string = AttributeValue::S("x".to_owned());
        for (sets, value, want) in [
            (
                format!("y = ? + a, {flat}"),
                string.clone(),
                Err(
                    "Incorrect operand type for operator or function; operator or function: +, \
                     operand type: S"
                        .to_owned(),
                ),
            ),
            (format!("{flat}, y = ? + a"), string, count()),
            (
                format!("y = ? + a, {flat}"),
                AttributeValue::N("1".to_owned()),
                count(),
            ),
        ] {
            rows.push((update(&sets), vec![value], want));
        }
        rows
    }

    #[test]
    fn too_few_parameters_are_refused_and_more_are_not() {
        let stmt = parse("UPDATE \"t\" SET a = ? WHERE pk = ? AND sk = 's'").unwrap();
        assert_eq!(
            check_parameter_count(&stmt, 1),
            Err(PARAMETER_COUNT_MISMATCH.to_owned())
        );
        assert!(check_parameter_count(&stmt, 2).is_ok());
        assert!(check_parameter_count(&stmt, 3).is_ok());
        let quoted = parse("UPDATE \"t\" SET a = '?' WHERE pk = 'k'").unwrap();
        assert!(check_parameter_count(&quoted, 0).is_ok());
    }

    #[test]
    fn the_operator_count_of_the_set_values_comes_after_the_other_checks() {
        for (sql, params, want) in set_operator_counts() {
            let got = parse_for_execute_statement(&sql, &params)
                .map_err(|e| e.message)
                .and_then(|statement| check_statement(&statement, &params, &sql));
            assert_eq!(got, want, "{} ... {}", &sql[..40], &sql[sql.len() - 60..]);
        }
    }

    #[test]
    fn the_condition_literals_are_checked_before_the_operand_types() {
        // (measured 2026-11-06, in both orders)
        for sql in [
            "UPDATE \"tbl\" SET a = 1 WHERE pk = 'a' AND v = <<>> AND val < true",
            "UPDATE \"tbl\" SET a = 1 WHERE pk = 'a' AND val < true AND v = <<>>",
            "SELECT * FROM \"tbl\" WHERE pk = 'a' AND val < true AND v = <<>>",
            "UPDATE \"tbl\" SET a = size(m) WHERE pk = 'a' AND v = <<>>",
        ] {
            assert_eq!(
                checked(sql, &[]),
                Err("Empty bags are not supported".to_owned()),
                "{sql}"
            );
        }
    }
}
