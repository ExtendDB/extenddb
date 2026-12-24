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
use extenddb_core::partiql::{Statement, table_name_refusal};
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
mod stored_vector_tests;
#[cfg(test)]
pub(crate) mod test_context;
mod transaction;
mod write;

/// The confined PartiQL surface, implemented once for [`OperationContext`].
pub trait PartiqlExecutor {
    /// `ExecuteStatement`: one statement, response under `Items`.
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
        check_request_parameter_types([body.get("Parameters")])?;
        request_checks::check_execute_statement(&body)?;
        check_parameters(body.get("Parameters")).map_err(DynamoDbError::ValidationException)?;
        let req = SingleRequest::from_body(&body)?;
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
    /// The parameters as the request sends them, for a refusal that writes
    /// a number nested in one as it was sent (see `write::update`).
    pub given_parameters: Vec<Value>,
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
            given_parameters: body
                .get("Parameters")
                .and_then(Value::as_array)
                .cloned()
                .unwrap_or_default(),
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
            given_parameters: Vec::new(),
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
/// parameter comes ahead of. `source` is the statement's text.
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
                .map(str::to_owned);
            DynamoDbError::ValidationException(bare.unwrap_or(message))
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
mod tests;
