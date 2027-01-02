// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The checks `handle_query` makes on a request before it reads the table,
//! and the refusal authorization makes with them for a key condition with two
//! conditions on one key attribute.

use std::collections::{HashMap, HashSet};

use serde_json::Value;

use extenddb_core::error::DynamoDbError;
use extenddb_core::expression::{
    Expr, ExpressionKind, ExpressionMaps, KeyCondition, PathElement, Projection, Token,
    deep_path_roots, has_duplicate_key_condition, tokenize_for,
};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::QueryInput;

use crate::expression_helpers::build_expression_maps;
use crate::legacy_filter::{desugar_filter, validate_key_conditions};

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
    /// The attributes the projection's paths into a map member or a list
    /// element start at (see `deep_path_roots`).
    pub(super) projection_roots: Vec<String>,
}

/// Read a `Query` body and refuse its faults that come before the table is
/// read, in the order the service reports them.
pub(super) fn check_request(
    mut body: Value,
    limits: &LimitsConfig,
) -> Result<CheckedRequest, DynamoDbError> {
    crate::query_key_values::validate_query_request_body(&body)?;
    let validator_limit = crate::query_key_values::input_faults::validator_form(&body);
    crate::query_key_values::input_faults::read_limit_as_int32(&mut body);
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
    let start_key = body.get("ExclusiveStartKey").cloned();
    // The body without its start key, kept only when a start key number is
    // bad, to tell whether a read fault lies outside the start key.
    let rest = crate::query_key_values::input_faults::start_key_numbers(start_key.as_ref())
        .is_err()
        .then(|| {
            let mut rest = body.clone();
            rest.as_object_mut()
                .map(|fields| fields.remove("ExclusiveStartKey"));
            rest
        });
    let input: QueryInput = match crate::read_body(body) {
        Ok(input) => input,
        Err(err) => {
            select_check?;
            // A bad number in the start key is reported ahead of its other
            // value faults, but after a member of the wrong JSON type
            // (measured 2026-12-24) and after a fault outside the start key,
            // such as a `NULL` of false in a value (measured 2026-12-30).
            let fault = crate::deserialize_error(err);
            if !matches!(fault, DynamoDbError::SerializationException(_))
                && rest.is_some_and(|rest| crate::read_body::<QueryInput>(rest).is_ok())
            {
                crate::query_key_values::input_faults::start_key_numbers(start_key.as_ref())?;
            }
            return Err(fault);
        }
    };

    let has_cond_op = input.conditional_operator.is_some();

    // Values over the size limit come first, ahead of an empty
    // FilterExpression or KeyConditionExpression (measured 2026-12-15).
    extenddb_core::expression::check_expression_values_size(
        input.expression_attribute_values.as_ref(),
        limits,
    )?;
    // An empty FilterExpression, then an empty KeyConditionExpression, is
    // rejected next, before the expression-parameter-usage checks and
    // the Select check (matching real DynamoDB; see
    // `expression_helpers::empty`).
    crate::expression_helpers::empty::refuse_empty_expression(
        input.filter_expression.as_deref(),
        ExpressionKind::Filter,
    )?;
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
    let has_filter_expr = input.filter_expression.is_some();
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
            let (expr, fmaps) = desugar_filter(qf, cond_op, "queryFilter")?;
            (Some(expr), Some(fmaps))
        } else {
            match input.filter_expression.as_deref() {
                Some(expr) => {
                    let filter = crate::expression_helpers::parse_condition_checked(
                        expr,
                        &maps,
                        limits,
                        false,
                        ExpressionKind::Filter,
                    )?;
                    // The operator count of a FilterExpression comes after its
                    // references and operand types, and before the unused
                    // placeholder check (measured 2026-10-25 and 2026-11-19).
                    // A legacy QueryFilter of 160 conditions is accepted
                    // (measured 2026-10-25), so it is not counted.
                    extenddb_core::expression::validate_operator_count(
                        &filter,
                        ExpressionKind::Filter,
                        limits.max_expression_operators,
                    )?;
                    // The size of the filter with its names and values
                    // follows the count (measured 2026-12-15).
                    extenddb_core::expression::check_resolved_expression_size(
                        expr,
                        &maps,
                        ExpressionKind::Filter,
                        limits,
                    )?;
                    (Some(filter), None)
                }
                None => (None, None),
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
        Some((ref paths, ref list_index)) => {
            let mut names = maps.names.clone();
            for (k, v) in &extra_proj_names {
                let stripped = k.strip_prefix('#').unwrap_or(k);
                names.insert(stripped.to_owned(), v.clone());
            }
            let proj_maps = ExpressionMaps::new(names, HashMap::new());
            Some(Projection::compile(
                paths,
                list_index.as_deref(),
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
        if let Some((ref proj, _)) = projection {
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
    select_check?;
    // A missing key condition and the Select checks `handle_query` makes after
    // the table is read come ahead of a bad start key number (measured
    // 2026-12-24), unless the request validator reads the `Limit`: then the
    // number comes first (measured 2026-12-30 with `1.5`,
    // `1.99999999999999999999E0` and `3000000000`).
    if let Err(fault) = crate::query_key_values::input_faults::start_key_numbers(start_key.as_ref())
    {
        if !validator_limit {
            super::refuse_absent_key_condition(&input, input.key_condition_expression.is_some())?;
            super::validate_select(&input)?;
        }
        return Err(fault);
    }
    let projection_roots = match projection {
        Some((ref paths, _)) => deep_path_roots(paths.iter().map(Vec::as_slice), &maps)?,
        None => Vec::new(),
    };
    Ok(CheckedRequest {
        input,
        maps,
        filter,
        filter_maps,
        key_condition_expression,
        extra_proj_names,
        compiled_projection,
        projection_roots,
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
    if duplicate || crate::query_key_values::validate_query_select(body).is_err() {
        check_request(body.clone(), limits)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{HashMap, refuse_duplicate_key_condition};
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
        refuse_duplicate_key_condition(&body, &HashMap::new(), &LimitsConfig::default())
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
    /// `alice` gets AccessDeniedException for both (us-east-1, 2026-11-19).
    #[test]
    fn a_key_condition_without_a_duplicate_goes_on_to_authorization() {
        for kce in ["pk = :own AND sk = :b", "pk > :own"] {
            assert!(refuse(kce, json!({})).is_ok(), "{kce}");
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
}

#[cfg(test)]
mod wiring_tests {
    use serde_json::{Value, json};

    use extenddb_core::limits::LimitsConfig;

    use super::check_request;

    fn body(extra: Value) -> Value {
        let mut body = json!({
            "TableName": "t",
            "KeyConditionExpression": "pk = :p",
            "ExpressionAttributeValues": {":p": {"S": "x"}},
        });
        body.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        body
    }

    fn fault(body: Value) -> extenddb_core::error::DynamoDbError {
        check_request(body, &LimitsConfig::default())
            .err()
            .expect("refused")
    }

    #[test]
    fn a_start_key_number_waits_for_the_key_condition_and_select_checks() {
        let key = json!({"pk": {"S": "x"}, "sk": {"N": "bob"}});
        let no_condition = json!({"TableName": "t", "ExclusiveStartKey": key});
        let text = |e| match e {
            extenddb_core::error::DynamoDbError::ValidationException(text) => text,
            other => panic!("{other:?}"),
        };
        assert!(text(fault(no_condition)).starts_with("Either the KeyConditions"));
        for (extra, part) in [
            (
                json!({"Select": "SPECIFIC_ATTRIBUTES"}),
                "SPECIFIC_ATTRIBUTES",
            ),
            (json!({"Select": "ALL_PROJECTED_ATTRIBUTES"}), "IndexName"),
            (
                json!({"Select": "COUNT", "ProjectionExpression": "a"}),
                "only the Count",
            ),
        ] {
            let mut extra = extra;
            extra["ExclusiveStartKey"] = key.clone();
            assert!(text(fault(body(extra))).contains(part), "{part}");
        }
    }

    #[test]
    fn a_start_key_number_comes_first_beside_a_limit_the_validator_reads() {
        let key = json!({"x": {"N": "bob"}});
        let bob = "The parameter cannot be converted to a numeric value: bob";
        // `1.0` is how the handler passes `1.99999999999999999999E0`.
        for limit in [json!(1.5), json!(1.0), json!(3_000_000_000_u64)] {
            let mut no_condition = json!({"TableName": "t", "ExclusiveStartKey": key});
            no_condition["Limit"] = limit.clone();
            let mut bodies = vec![no_condition];
            for extra in [
                json!({"Select": "SPECIFIC_ATTRIBUTES"}),
                json!({"Select": "ALL_PROJECTED_ATTRIBUTES"}),
                json!({"Select": "COUNT", "ProjectionExpression": "a"}),
            ] {
                let mut extra = extra;
                extra["ExclusiveStartKey"] = key.clone();
                extra["Limit"] = limit.clone();
                bodies.push(body(extra));
            }
            for request in bodies {
                assert!(
                    matches!(
                        fault(request.clone()),
                        extenddb_core::error::DynamoDbError::ValidationException(text) if text == bob
                    ),
                    "{request}"
                );
            }
        }
    }

    #[test]
    fn a_json_type_fault_comes_ahead_of_a_start_key_number() {
        let key = json!({"pk": {"S": "x"}, "sk": {"N": "bob"}});
        let typed = json!({"pk": {"S": "x"}, "sk": {"N": "bob"}, "y": {"S": 5}});
        for extra in [
            json!({"ExclusiveStartKey": key, "ConsistentRead": "x"}),
            json!({"ExclusiveStartKey": key, "ScanIndexForward": "x"}),
            json!({"ExclusiveStartKey": typed}),
        ] {
            assert!(
                matches!(
                    fault(body(extra.clone())),
                    extenddb_core::error::DynamoDbError::SerializationException(_)
                ),
                "{extra}"
            );
        }
    }

    #[test]
    fn a_value_fault_comes_ahead_of_a_start_key_number_unless_the_validator_reads_the_limit() {
        let key = json!({"pk": {"S": "x"}, "sk": {"N": "bob"}});
        let bob = "The parameter cannot be converted to a numeric value: bob";
        for (value, text) in [
            (json!({"NULL": false}), "Null attribute value types"),
            (json!({"SS": []}), "An string set  may not be empty"),
        ] {
            let extra = json!({
                "FilterExpression": "a = :x",
                "ExpressionAttributeValues": {":p": {"S": "x"}, ":x": value},
                "ExclusiveStartKey": key,
            });
            assert!(answer(extra.clone()).contains(text), "{extra}");
            let mut limited = extra;
            limited["Limit"] = json!(1.5);
            assert_eq!(answer(limited), bob);
        }
    }

    fn answer(extra: Value) -> String {
        match check_request(body(extra), &LimitsConfig::default()) {
            Err(extenddb_core::error::DynamoDbError::ValidationException(text)) => text,
            Err(other) => panic!("{other:?}"),
            Ok(_) => String::new(),
        }
    }

    #[test]
    fn the_checks_run_from_check_request() {
        let limit: Value = serde_json::from_str("1.5").unwrap();
        let checked = check_request(body(json!({"Limit": limit})), &LimitsConfig::default());
        assert_eq!(checked.ok().and_then(|c| c.input.limit), Some(1));
        assert!(answer(json!({"Limit": 0.5})).contains("at 'limit'"));
        assert!(answer(json!({"AttributesToGet": []})).contains("AttributesToGet"));
        let deep = (0..33).fold(json!({"N": "1"}), |v, _| json!({"L": [v]}));
        let values = json!({":p": {"S": "x"}, ":d": deep});
        assert!(answer(json!({"ExpressionAttributeValues": values})).starts_with("Nesting"));
        let key = json!({"pk": {"S": "x"}, "sk": {"N": "bob"}});
        assert!(answer(json!({"ExclusiveStartKey": key})).contains("numeric value: bob"));
        let two = json!({"pk": {"S": "x"}, "sk": {"N": "bob", "S": "a"}});
        assert!(answer(json!({"ExclusiveStartKey": two})).contains("numeric value: bob"));
    }
}
