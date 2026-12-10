// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The checks `handle_query` makes on a request before it reads the table,
//! which the server also makes for a `Query` the policy denies.

use std::collections::{HashMap, HashSet};

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    Expr, ExpressionKind, ExpressionMaps, KeyCondition, PathElement, Projection, Token,
    has_duplicate_key_condition, tokenize_for,
};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::QueryInput;

use crate::expression_helpers::build_expression_maps;
use crate::legacy_filter::{desugar_filter, validate_key_conditions};

/// The service's text for a Query with neither key condition parameter.
pub(super) const NO_KEY_CONDITION: &str = "Either the KeyConditions or KeyConditionExpression parameter must be specified in the request.";

/// A `Query` request read from its body, with its expressions parsed.
pub(super) struct CheckedRequest {
    pub(super) input: QueryInput,
    pub(super) maps: ExpressionMaps,
    /// The `FilterExpression`, or the desugared `QueryFilter` with its maps.
    pub(super) filter: Option<Expr>,
    pub(super) filter_maps: Option<ExpressionMaps>,
    /// The key condition, or the fault of its shape, which `handle_query`
    /// answers after the table checks.
    pub(super) key_condition_expression: Option<Result<KeyCondition, DynamoDbError>>,
    /// The names of a desugared `AttributesToGet`.
    pub(super) extra_proj_names: HashMap<String, String>,
    pub(super) compiled_projection: Option<Projection>,
}

/// Read a `Query` body and refuse its faults that come before the table is
/// read, in the order the service reports them.
pub(super) fn check_request(
    body: Value,
    limits: &LimitsConfig,
) -> Result<CheckedRequest, DynamoDbError> {
    crate::query_key_values::validate_query_request_body(&body)?;
    check_request_after_body_checks(body, limits)
}

/// [`check_request`] after its `validate_query_request_body` step.
fn check_request_after_body_checks(
    mut body: Value,
    limits: &LimitsConfig,
) -> Result<CheckedRequest, DynamoDbError> {
    // The service checks Select after Limit, the request's parameters and the
    // expression checks below (measured 2026-11-11 and 2026-12-08), so an
    // invalid Select is left out of the typed input and its error waits for
    // those checks. A shape fault elsewhere in the body is reported ahead of
    // it (see `validate_query_select`).
    let select_check = crate::query_key_values::validate_query_select(&body);
    if select_check.is_err()
        && let Some(fields) = body.as_object_mut()
    {
        fields.remove("Select");
    }
    // An invalid Select still comes ahead of a body that does not
    // deserialize, as it did when it was checked before deserialization.
    let input: QueryInput = match serde_json::from_value(body) {
        Ok(input) => input,
        Err(err) => {
            select_check?;
            return Err(crate::deserialize_error(err));
        }
    };

    let has_cond_op = input.conditional_operator.is_some();

    // An explicitly empty KeyConditionExpression is rejected up front, before
    // the expression-parameter-usage checks (matching real DynamoDB).
    super::reject_empty_key_condition_expression(input.key_condition_expression.as_deref())?;

    // Build expression maps from request (used for expression-based parameters)
    let maps = build_expression_maps(
        input.expression_attribute_names.as_ref(),
        input.expression_attribute_values.as_ref(),
    );

    // Reject EAN/EAV supplied with no expression that references them. Legacy
    // KeyConditions does not count as an expression. Query emits no values suffix.
    let has_kce = input
        .key_condition_expression
        .as_ref()
        .is_some_and(|s| !s.is_empty());
    let has_filter_expr = input
        .filter_expression
        .as_ref()
        .is_some_and(|s| !s.is_empty());
    let has_proj_expr = input
        .projection_expression
        .as_ref()
        .is_some_and(|s| !s.is_empty());
    extenddb_core::expression::validate_expression_param_usage(
        input.expression_attribute_names.as_ref(),
        has_kce || has_filter_expr || has_proj_expr,
        input.expression_attribute_values.as_ref(),
        has_kce || has_filter_expr,
        &[],
    )?;

    // ConditionalOperator requires a QueryFilter with two or more conditions.
    extenddb_core::validation::validate_conditional_operator_usage(
        has_cond_op,
        input.query_filter.as_ref().map_or(0, HashMap::len),
    )?;

    // Request-stage expression checks, before the table is looked up, in the
    // order the service applies them (measured 2026-10-14): the
    // FilterExpression (syntax, then references, functions, and operand
    // types), the KeyConditionExpression (every fault but its shape, see
    // `parse_key_condition_with_maps`), the ProjectionExpression (syntax, then
    // references and overlap), then unused names and values, then Select. A
    // missing table is reported after all of these.
    // A legacy QueryFilter skips the parser; desugar_filter checks each
    // ComparisonOperator against its value count and types with the service's
    // messages, still before any row is read. Legacy KeyConditions get the
    // same value checks here, ahead of the table lookup, plus the
    // non-indexable operator refusal; the service reported a bad QueryFilter
    // value before a bad KeyConditions value, and both before any key schema
    // error (measured 2026-10-23 and 2026-10-24).
    let (filter, filter_maps) =
        if let Some(qf) = input.query_filter.as_ref().filter(|qf| !qf.is_empty()) {
            let cond_op = input.conditional_operator.unwrap_or_default();
            let (expr, fmaps) = desugar_filter(qf, cond_op)?;
            (Some(expr), Some(fmaps))
        } else {
            match input.filter_expression.as_deref() {
                Some(expr) if !expr.is_empty() => (
                    Some(crate::expression_helpers::parse_condition_checked(
                        expr,
                        &maps,
                        limits,
                        false,
                        ExpressionKind::Filter,
                    )?),
                    None,
                ),
                _ => (None, None),
            }
        };
    if let Some(kc) = input.key_conditions.as_ref() {
        validate_key_conditions(kc)?;
    }

    // The parse refuses a begins_with value that is neither an S nor a B
    // (measured 2026-11-06 and 2026-11-11). The values of legacy KeyConditions
    // were checked above.
    let key_condition_expression = match input.key_condition_expression.as_deref() {
        Some(kce_str) => Some(crate::expression_helpers::parse_key_condition_expr(
            kce_str, &maps, limits,
        )?),
        None => None,
    };

    // Parse ProjectionExpression or desugar legacy AttributesToGet
    let (effective_projection_str, extra_proj_names) = if input.projection_expression.is_some() {
        (input.projection_expression.clone(), HashMap::new())
    } else if let Some(ref attrs) = input.attributes_to_get {
        let mut names_map = HashMap::new();
        let placeholders: Vec<String> = attrs
            .iter()
            .enumerate()
            .map(|(i, attr)| {
                let placeholder = format!("#_ag{i}");
                names_map.insert(placeholder.clone(), attr.clone());
                placeholder
            })
            .collect();
        (Some(placeholders.join(", ")), names_map)
    } else {
        (None, HashMap::new())
    };

    let projection = if let Some(ref proj_str) = effective_projection_str {
        Some(crate::expression_helpers::parse_projection_expr(
            proj_str, limits,
        )?)
    } else {
        None
    };

    // Compile once: resolves #names and rejects overlapping paths. Overlap
    // rejection is scoped to a user-supplied ProjectionExpression.
    let compiled_projection = match projection {
        Some(ref paths) => {
            let mut names = maps.names.clone();
            for (k, v) in &extra_proj_names {
                let stripped = k.strip_prefix('#').unwrap_or(k);
                names.insert(stripped.to_owned(), v.clone());
            }
            let proj_maps = ExpressionMaps::new(names, HashMap::new());
            Some(Projection::compile(
                paths,
                &proj_maps,
                input.projection_expression.is_some(),
            )?)
        }
        None => None,
    };

    // Validate unused expression attributes. The key condition's references
    // are read from its tokens, so a key condition whose shape is a fault
    // uses them too (measured 2026-11-23 and 2026-12-08: `pk > :a` with `:a`
    // defined answers ResourceNotFoundException on a missing table).
    {
        let exprs: Vec<&extenddb_core::expression::Expr> = filter.iter().collect();
        let (mut kc_names, kc_values) =
            key_condition_refs(input.key_condition_expression.as_deref(), limits);
        // Collect #name refs from projection paths
        if let Some(ref proj) = projection {
            for path in proj {
                for el in path {
                    if let PathElement::Attribute(name) = el
                        && let Some(ref_name) = name.strip_prefix('#')
                    {
                        kc_names.insert(ref_name.to_owned());
                    }
                }
            }
        }
        extenddb_core::expression::validate_unused_attributes(
            &maps.names,
            &maps.values,
            &exprs,
            &[],
            &kc_names,
            &kc_values,
        )?;
    }
    // A Query with no key condition, then an invalid Select, then a Select
    // that does not fit the projection or the index, answer after the unused
    // names and values and before the table is read (measured 2026-12-10, on
    // a table, a missing table and a table ARN in another account: an unused
    // name or value, a projection fault and a filter fault are reported ahead
    // of each, and a missing key condition ahead of an invalid Select, a
    // SPECIFIC_ATTRIBUTES Select without a projection and a missing index).
    if input.key_condition_expression.is_none() && input.key_conditions.is_none() {
        return Err(DynamoDbError::ValidationException(
            NO_KEY_CONDITION.to_owned(),
        ));
    }
    select_check?;
    extenddb_core::validation::validate_select_projection(
        input.select,
        input
            .projection_expression
            .as_deref()
            .is_some_and(|s| !s.is_empty()),
        input
            .attributes_to_get
            .as_ref()
            .is_some_and(|a| !a.is_empty()),
        input.index_name.is_some(),
        extenddb_core::validation::IS_QUERY,
    )?;
    Ok(CheckedRequest {
        input,
        maps,
        filter,
        filter_maps,
        key_condition_expression,
        extra_proj_names,
        compiled_projection,
    })
}

/// The `#name` and `:value` references of a `KeyConditionExpression`, read
/// from its tokens, for the unused names and values check.
fn key_condition_refs(
    kce: Option<&str>,
    limits: &LimitsConfig,
) -> (HashSet<String>, HashSet<String>) {
    let mut names = HashSet::new();
    let mut values = HashSet::new();
    let tokens = kce.and_then(|kce| {
        tokenize_for(
            kce,
            limits.max_expression_tokens,
            ExpressionKind::KeyCondition,
        )
        .ok()
    });
    for token in tokens.unwrap_or_default() {
        match token {
            Token::NameRef(name) => {
                names.insert(name);
            }
            Token::Placeholder(value) => {
                values.insert(value);
            }
            _ => {}
        }
    }
    (names, values)
}

/// A `Query` request whose checks that read no table passed, as
/// [`check_query_request`] returns it. The server checks a `Query` this way
/// before the IAM decision and hands the result to
/// [`super::handle_checked_query`], so the checks run once per request and
/// in the same place for every principal.
pub struct CheckedQuery(pub(super) CheckedRequest);

/// Check a `Query` body as far as the checks read no table: [`check_request`].
///
/// The service makes these checks before the policy decision. #1191 records
/// that a principal with no Allow and principals fenced by
/// `dynamodb:LeadingKeys` get the owner's fault for an undefined key
/// condition value, an undefined filter name, a `Limit` of 0 and a name of
/// another JSON type, and #484 the same for two conditions on one key
/// attribute (us-east-1, 2026-11-19). The other checks follow the same rule:
/// each reads only the body, and each was measured on 2026-12-10 with the
/// owner's session against a table ARN in another account, which the service
/// refuses with `AccessDeniedException` for a body without a fault and
/// answers with the fault otherwise. A key condition whose shape is a fault
/// needs the key schema, so `handle_query` reports it after the table checks:
/// for that ARN the service answers `pk > :v` with `AccessDeniedException`.
///
/// # Errors
///
/// The error [`check_request`] returns for the body.
pub fn check_query_request(
    body: Value,
    limits: &LimitsConfig,
) -> Result<CheckedQuery, DynamoDbError> {
    check_request(body, limits).map(CheckedQuery)
}

/// Refuse a `Query` body whose `KeyConditionExpression` has two conditions on
/// one attribute, or whose `Select` is invalid, with the first fault
/// [`check_request`] finds in it. `names` is the body's
/// `ExpressionAttributeNames` without the `#`. Authorization calls this before
/// the IAM decision. The service refuses a duplicate for every principal
/// (measured 2026-11-19, us-east-1). For an invalid `Select`, every principal
/// gets the `Select` text or a fault that `check_request` reports ahead of it.
/// That answer is not measured for a principal the policy denies.
///
/// # Errors
///
/// The error [`check_request`] returns for the body.
pub fn refuse_duplicate_key_condition(
    body: &Value,
    names: &HashMap<String, String>,
    limits: &LimitsConfig,
) -> Result<(), DynamoDbError> {
    if duplicate_or_invalid_select(body, names, limits) {
        check_request(body.clone(), limits)?;
    }
    Ok(())
}

/// Whether `body` has two conditions on one key attribute or an invalid
/// `Select`, the bodies [`refuse_duplicate_key_condition`] checks.
fn duplicate_or_invalid_select(
    body: &Value,
    names: &HashMap<String, String>,
    limits: &LimitsConfig,
) -> bool {
    let duplicate = body
        .get("KeyConditionExpression")
        .and_then(Value::as_str)
        .is_some_and(|kce| {
            tokenize_for(
                kce,
                limits.max_expression_tokens,
                ExpressionKind::KeyCondition,
            )
            .is_ok_and(|tokens| has_duplicate_key_condition(&tokens, names))
        });
    duplicate || crate::query_key_values::validate_query_select(body).is_err()
}

/// [`check_query_request`], with each fault marked `true` when
/// `validate_query_request_body` or [`refuse_duplicate_key_condition`] gives
/// it too: the checks the server made before the IAM decision before
/// [`check_query_request`] ran there. `names` is the body's
/// `ExpressionAttributeNames` without the `#`. The mark reads the key
/// condition and `Select`, and the checks then read them again, as
/// [`refuse_duplicate_key_condition`] and the handler did; each check that
/// can refuse the request runs once.
///
/// # Errors
///
/// The error [`check_query_request`] returns, and its mark.
pub fn check_query_request_marked(
    body: Value,
    names: &HashMap<String, String>,
    limits: &LimitsConfig,
) -> Result<CheckedQuery, (DynamoDbError, bool)> {
    if let Err(fault) = crate::query_key_values::validate_query_request_body(&body) {
        return Err((fault, true));
    }
    let earlier = duplicate_or_invalid_select(&body, names, limits);
    check_request_after_body_checks(body, limits)
        .map(CheckedQuery)
        .map_err(|fault| (fault, earlier))
}

#[cfg(test)]
mod tests {
    use super::check_query_request;
    use extenddb_core::error::DynamoDbError;
    use extenddb_core::limits::LimitsConfig;
    use serde_json::{Value, json};

    fn refuse(kce: &str, extra: Value) -> Result<(), DynamoDbError> {
        let mut body = json!({
            "TableName": "t",
            "KeyConditionExpression": kce,
            "ExpressionAttributeValues": {
                ":own": {"S": "alice"}, ":other": {"S": "bob"}, ":b": {"S": "x"}, ":c": {"S": "y"},
            },
        });
        if let (Some(body), Value::Object(extra)) = (body.as_object_mut(), extra) {
            body.extend(extra);
        }
        check_query_request(body, &LimitsConfig::default()).map(|_| ())
    }

    /// The service gave each answer below to the table's owner and to every
    /// fenced, unallowed and denied principal (us-east-1, 2026-11-19).
    #[test]
    fn a_duplicate_gets_the_answer_of_the_table_owner() {
        let one_per_key = "Invalid KeyConditionExpression: KeyConditionExpressions must only \
                           contain one condition per key";
        let rows = [
            ("pk = :own AND sk = :b AND sk = :c", json!({}), one_per_key),
            (
                "pk = :own AND pk = :other",
                json!({"FilterExpression": "#q = :own"}),
                "Invalid FilterExpression: An expression attribute name used in the document \
                 path is not defined; attribute name: #q",
            ),
            (
                "pk = :other AND pk = :own AND #u = :c",
                json!({}),
                "Invalid KeyConditionExpression: An expression attribute name used in the \
                 document path is not defined; attribute name: #u",
            ),
            (
                "pk = :other AND pk = :own",
                json!({"Limit": 0}),
                "1 validation error detected: Value at 'Limit' failed to satisfy constraint: \
                 Member must have value greater than or equal to 1",
            ),
        ];
        for (kce, extra, want) in rows {
            let label = format!("{kce} {extra}");
            let got = refuse(kce, extra);
            assert!(
                matches!(&got, Err(DynamoDbError::ValidationException(msg)) if msg == want),
                "{label}: {got:?}"
            );
        }
    }

    /// The service authorizes these first: a principal fenced away from
    /// `alice` gets AccessDeniedException for both (us-east-1, 2026-11-19),
    /// and so does the table owner for `pk > :own` on a table ARN in another
    /// account (2026-12-10). The shape of a key condition needs the key
    /// schema, so the check leaves it to `handle_query`.
    #[test]
    fn a_key_condition_without_a_duplicate_goes_on_to_authorization() {
        for (kce, values) in [
            (
                "pk = :own AND sk = :b",
                json!({":own": {"S": "alice"}, ":b": {"S": "x"}}),
            ),
            ("pk > :own", json!({":own": {"S": "alice"}})),
        ] {
            let body = json!({
                "TableName": "t",
                "KeyConditionExpression": kce,
                "ExpressionAttributeValues": values,
            });
            let got = check_query_request(body, &LimitsConfig::default()).map(|_| ());
            assert!(got.is_ok(), "{kce}: {got:?}");
        }
    }

    /// An invalid `Select` is refused before authorization, after the filter
    /// fault the service reports ahead of it (H3).
    #[test]
    fn an_invalid_select_is_refused_before_authorization() {
        let select = "1 validation error detected: Value 'BOGUS' at 'select' failed to satisfy \
                      constraint: Member must satisfy enum value set: [SPECIFIC_ATTRIBUTES, \
                      COUNT, ALL_ATTRIBUTES, ALL_PROJECTED_ATTRIBUTES]";
        // Only `:own` is defined: an unused value answers ahead of `Select`.
        let own = json!({":own": {"S": "alice"}});
        let rows = [
            (
                "pk = :own",
                json!({"Select": "BOGUS", "ExpressionAttributeValues": own}),
                select,
            ),
            (
                "pk > :own",
                json!({"Select": "BOGUS", "ExpressionAttributeValues": own}),
                select,
            ),
            (
                "pk = :own",
                json!({
                    "Select": "BOGUS",
                    "FilterExpression": "#q = :own",
                    "ExpressionAttributeValues": own,
                }),
                "Invalid FilterExpression: An expression attribute name used in the document \
                 path is not defined; attribute name: #q",
            ),
        ];
        for (kce, extra, want) in rows {
            let label = format!("{kce} {extra}");
            let got = refuse(kce, extra);
            assert!(
                matches!(&got, Err(DynamoDbError::ValidationException(msg)) if msg == want),
                "{label}: {got:?}"
            );
        }
    }

    /// A missing key condition and the Select rules read no table. Measured
    /// 2026-12-10 on a table, a missing table and a table ARN in another
    /// account, each twice per run in two runs.
    #[test]
    fn the_key_condition_presence_and_select_rules_read_no_table() {
        let no_kc = "Either the KeyConditions or KeyConditionExpression parameter must be \
                     specified in the request.";
        let specific = "1 validation error detected: Must specify the AttributesToGet or \
                        ProjectionExpression when choosing to get SPECIFIC_ATTRIBUTES";
        let count = "1 validation error detected: Cannot specify the ProjectionExpression when \
                     choosing to get only the Count";
        let projected = "1 validation error detected: ALL_PROJECTED_ATTRIBUTES can be used only \
                         when Querying using an IndexName";
        let unused =
            "Value provided in ExpressionAttributeValues unused in expressions: keys: {:u}";
        let own = json!({":own": {"S": "alice"}});
        let own_u = json!({":own": {"S": "alice"}, ":u": {"S": "x"}});
        let rows = [
            (json!({}), no_kc),
            (json!({"Select": "BOGUS"}), no_kc),
            (json!({"Select": "SPECIFIC_ATTRIBUTES"}), no_kc),
            (json!({"IndexName": "nosuch"}), no_kc),
            (
                json!({"FilterExpression": "a = :v",
                       "ExpressionAttributeValues": {":v": {"S": "x"}, ":u": {"S": "y"}}}),
                unused,
            ),
            (
                json!({"KeyConditionExpression": "pk = :own", "ExpressionAttributeValues": own,
                       "Select": "SPECIFIC_ATTRIBUTES"}),
                specific,
            ),
            (
                json!({"KeyConditionExpression": "pk > :own", "ExpressionAttributeValues": own,
                       "Select": "SPECIFIC_ATTRIBUTES"}),
                specific,
            ),
            (
                json!({"KeyConditionExpression": "pk = :own", "ExpressionAttributeValues": own_u,
                       "Select": "SPECIFIC_ATTRIBUTES"}),
                unused,
            ),
            (
                json!({"KeyConditionExpression": "pk = :own", "ExpressionAttributeValues": own,
                       "Select": "COUNT", "ProjectionExpression": "a"}),
                count,
            ),
            (
                json!({"KeyConditionExpression": "pk > :own", "ExpressionAttributeValues": own,
                       "Select": "ALL_PROJECTED_ATTRIBUTES"}),
                projected,
            ),
        ];
        for (extra, want) in rows {
            let mut body = json!({"TableName": "t"});
            if let (Some(body), Value::Object(extra)) = (body.as_object_mut(), extra.clone()) {
                body.extend(extra);
            }
            let got = check_query_request(body, &LimitsConfig::default()).map(|_| ());
            assert!(
                matches!(&got, Err(DynamoDbError::ValidationException(msg)) if msg == want),
                "{extra}: {got:?}"
            );
        }
    }
}
