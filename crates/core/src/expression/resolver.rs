// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Expression attribute name and value resolution.
//!
//! Resolves `#name` references and `:value` placeholders against the maps
//! provided in `ExpressionAttributeNames` and `ExpressionAttributeValues`.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};

use crate::error::DynamoDbError;
use crate::types::AttributeValue;

use super::ast::{CompareOp, Expr, PathElement};

/// Resolved expression attribute names and values.
///
/// Constructed from the request's `ExpressionAttributeNames` and
/// `ExpressionAttributeValues` maps. Used by the parser and evaluator.
///
/// Numeric placeholder values are pre-parsed into `BigDecimal` at construction
/// time so that filter expressions comparing a placeholder against many items
/// parse the placeholder only once per request.
#[derive(Debug, Clone, Default)]
pub struct ExpressionMaps {
    pub names: HashMap<String, String>,
    pub values: HashMap<String, AttributeValue>,
    /// Set by the engine when the update arrived as legacy `AttributeUpdates`
    /// and was desugared into an update expression. The service sizes that
    /// form against the item limit differently from an expression.
    pub legacy_attribute_updates: bool,
    /// Set by the engine for an update translated from a PartiQL `UPDATE`.
    /// The service sizes that statement by its finished item alone, as it
    /// sizes a transacted Update, and not by the statement as it sizes
    /// `UpdateItem`.
    pub finished_item_sizing: bool,
    /// Pre-parsed `BigDecimal` values for numeric placeholders, `None` for a
    /// placeholder whose `N` is not a number the service can store.
    /// Populated eagerly by `new()` and refreshed by `pre_parse_numerics()`.
    parsed_numerics: HashMap<String, Option<bigdecimal::BigDecimal>>,
}

/// A numeric placeholder as [`ExpressionMaps`] pre-parsed it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ParsedNumber<'a> {
    /// The placeholder's `N` is a number the service can store.
    Number(&'a bigdecimal::BigDecimal),
    /// The placeholder's `N` is not a number the service can store.
    Refused,
}

impl ExpressionMaps {
    /// Create a new `ExpressionMaps` with the given names and values.
    ///
    /// Pre-parses all numeric placeholder values into `BigDecimal`.
    #[must_use]
    pub fn new(names: HashMap<String, String>, values: HashMap<String, AttributeValue>) -> Self {
        let mut maps = Self {
            names,
            values,
            legacy_attribute_updates: false,
            finished_item_sizing: false,
            parsed_numerics: HashMap::new(),
        };
        maps.pre_parse_numerics();
        maps
    }

    /// Resolve a `#name` reference to an attribute name.
    ///
    /// # Errors
    ///
    /// Returns `ValidationException` if the name is not in the map.
    pub fn resolve_name(&self, name_ref: &str) -> Result<&str, DynamoDbError> {
        self.names.get(name_ref).map(String::as_str).ok_or_else(|| {
            DynamoDbError::ValidationException(format!(
                "An expression attribute name used in the document path is not defined; attribute name: #{name_ref}"
            ))
        })
    }

    /// Resolve a `:value` placeholder to an `AttributeValue`.
    ///
    /// # Errors
    ///
    /// Returns `ValidationException` if the placeholder is not in the map.
    pub fn resolve_value(&self, placeholder: &str) -> Result<&AttributeValue, DynamoDbError> {
        self.values.get(placeholder).ok_or_else(|| {
            DynamoDbError::ValidationException(format!(
                "An expression attribute value used in expression is not defined; attribute value: :{placeholder}"
            ))
        })
    }

    /// Like [`resolve_value`](Self::resolve_value) but prefixes the error with the expression type.
    pub fn resolve_value_for(
        &self,
        placeholder: &str,
        expr_type: &str,
    ) -> Result<&AttributeValue, DynamoDbError> {
        self.values.get(placeholder).ok_or_else(|| {
            DynamoDbError::ValidationException(format!(
                "Invalid {expr_type}: An expression attribute value used in expression is not defined; attribute value: :{placeholder}"
            ))
        })
    }

    /// Pre-parse all numeric placeholder values into `BigDecimal`.
    ///
    /// Call once per request before evaluating filter expressions against
    /// multiple items. A value that is not a number the service can store is
    /// recorded as refused (see [`number_value`]), so a filter does not read
    /// it again for each item.
    pub fn pre_parse_numerics(&mut self) {
        for (key, value) in &self.values {
            if let AttributeValue::N(n) = value {
                self.parsed_numerics.insert(key.clone(), number_value(n));
            }
        }
    }

    /// Look up a numeric placeholder as it was pre-parsed, or `None` when the
    /// placeholder is not an `N` in these maps.
    #[must_use]
    pub(crate) fn get_parsed_numeric(&self, placeholder: &str) -> Option<ParsedNumber<'_>> {
        self.parsed_numerics.get(placeholder).map(|parsed| {
            parsed
                .as_ref()
                .map_or(ParsedNumber::Refused, ParsedNumber::Number)
        })
    }
}

/// A number in an expression as a decimal, or `None` when `n` is not a number
/// the service can store.
///
/// The decimal is parsed from the number check's normalized text, which is
/// at most 170 characters for every number the service accepts. Parsing the
/// text as written takes time quadratic in its length: a million digits took
/// about a second (bigdecimal 0.4.10, release build), and a request body can
/// carry 16 MiB. `UpdateItem` and `TransactWriteItems` build their
/// `ExpressionMaps` before they check numbers, `Query` and `Scan` do not check
/// them (#544, #562), and a stored item can hold a number an older release
/// stored without the check (#618).
pub(crate) fn number_value(n: &str) -> Option<bigdecimal::BigDecimal> {
    crate::validation::number::validate_and_normalize_number(n)
        .ok()?
        .parse()
        .ok()
}

/// Resolve a `#name` reference or return the bare name.
///
/// Shared by the condition evaluator and update evaluator for resolving
/// attribute names in document paths.
///
/// # Errors
///
/// Returns `ValidationException` if a `#name` reference is not in the map.
pub fn resolve_name_ref<'a>(
    name: &'a str,
    maps: &'a ExpressionMaps,
) -> Result<Cow<'a, str>, DynamoDbError> {
    if let Some(ref_name) = name.strip_prefix('#') {
        Ok(Cow::Owned(maps.resolve_name(ref_name)?.to_owned()))
    } else {
        Ok(Cow::Borrowed(name))
    }
}

/// Walk a document path to find the target attribute value.
///
/// Resolves `#name` references along the way. Returns `None` for missing paths.
/// Shared by the condition evaluator and update evaluator.
///
/// # Errors
///
/// Returns `ValidationException` for unresolvable `#name` references.
pub fn resolve_path<'a>(
    elements: &[PathElement],
    item: &'a BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
) -> Result<Option<&'a AttributeValue>, DynamoDbError> {
    if elements.is_empty() {
        return Ok(None);
    }

    let first_name = resolve_element_name(&elements[0], maps)?;
    let Some(mut current) = item.get(first_name.as_ref()) else {
        return Ok(None);
    };

    for element in &elements[1..] {
        match element {
            PathElement::Attribute(name) => {
                let resolved = resolve_name_ref(name, maps)?;
                match current {
                    AttributeValue::M(map) => {
                        current = match map.get(resolved.as_ref()) {
                            Some(v) => v,
                            None => return Ok(None),
                        };
                    }
                    _ => return Ok(None),
                }
            }
            PathElement::Index(idx) => match current {
                AttributeValue::L(list) => {
                    current = match list.get(*idx) {
                        Some(v) => v,
                        None => return Ok(None),
                    };
                }
                _ => return Ok(None),
            },
        }
    }

    Ok(Some(current))
}

/// Resolve the attribute name from a path element, handling `#name` references.
///
/// Returns an error if the path starts with an index.
///
/// # Errors
///
/// Returns `ValidationException` for unresolvable references or index-start paths.
pub fn resolve_element_name<'a>(
    element: &'a PathElement,
    maps: &'a ExpressionMaps,
) -> Result<Cow<'a, str>, DynamoDbError> {
    match element {
        PathElement::Attribute(name) => resolve_name_ref(name, maps),
        PathElement::Index(_) => Err(DynamoDbError::ValidationException(
            "Invalid expression: path cannot start with an index".to_owned(),
        )),
    }
}

/// Reject `ExpressionAttributeNames`/`Values` supplied with no expression that
/// can reference them:
///
/// - names: `ExpressionAttributeNames can only be specified when using expressions`
///   (no suffix), for every API.
/// - values: `ExpressionAttributeValues can only be specified when using
///   expressions`, followed by `: <param> is null` or `: <a> and <b> are null`
///   when `value_expr_params` is not empty.
///
/// `name_expr_present` is true when any expression that can carry a `#name` is
/// present (projection, condition, filter, key condition, update).
/// `value_expr_present` is true when any expression that can carry a `:value` is
/// present (condition, filter, key condition, update; not projection).
/// `value_expr_params` lists the expression parameters the values message names
/// as null. Query and Scan pass an empty list, because the service's message for
/// them has no suffix when the request's AttributeValues parse. GetItem and
/// BatchGetItem, which take no values, also pass an empty list.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` when a map is supplied with no
/// referencing expression.
pub fn validate_expression_param_usage(
    names: Option<&HashMap<String, String>>,
    name_expr_present: bool,
    values: Option<&HashMap<String, AttributeValue>>,
    value_expr_present: bool,
    value_expr_params: &[super::ExpressionKind],
) -> Result<(), DynamoDbError> {
    if !name_expr_present && names.is_some_and(|m| !m.is_empty()) {
        return Err(DynamoDbError::ValidationException(
            "ExpressionAttributeNames can only be specified when using expressions".to_owned(),
        ));
    }
    if !value_expr_present && values.is_some_and(|m| !m.is_empty()) {
        let base = "ExpressionAttributeValues can only be specified when using expressions";
        let msg = match value_expr_params {
            [] => base.to_owned(),
            [one] => format!("{base}: {one} is null"),
            many => {
                let joined = many
                    .iter()
                    .map(|k| k.as_str())
                    .collect::<Vec<_>>()
                    .join(" and ");
                format!("{base}: {joined} are null")
            }
        };
        return Err(DynamoDbError::ValidationException(msg));
    }
    Ok(())
}

/// Validate that all provided ExpressionAttributeNames/Values were used.
///
/// Collects `#name` and `:value` references from the given expressions,
/// then checks that every key in `names`/`values` maps was referenced.
pub fn validate_unused_attributes(
    names: &HashMap<String, String>,
    values: &HashMap<String, AttributeValue>,
    exprs: &[&super::ast::Expr],
    update_actions: &[&super::ast::UpdateAction],
    key_condition_names: &std::collections::HashSet<String>,
    key_condition_values: &std::collections::HashSet<String>,
) -> Result<(), DynamoDbError> {
    let mut used_names = key_condition_names.clone();
    let mut used_values = key_condition_values.clone();

    for expr in exprs {
        collect_expr_refs(expr, &mut used_names, &mut used_values);
    }
    for action in update_actions {
        collect_action_refs(action, &mut used_names, &mut used_values);
    }

    for key in names.keys() {
        if !used_names.contains(key.strip_prefix('#').unwrap_or(key)) {
            let display_key = if key.starts_with('#') {
                key.clone()
            } else {
                format!("#{key}")
            };
            return Err(DynamoDbError::ValidationException(format!(
                "Value provided in ExpressionAttributeNames unused in expressions: keys: {{{display_key}}}"
            )));
        }
    }
    for key in values.keys() {
        if !used_values.contains(key.strip_prefix(':').unwrap_or(key)) {
            let display_key = if key.starts_with(':') {
                key.clone()
            } else {
                format!(":{key}")
            };
            return Err(DynamoDbError::ValidationException(format!(
                "Value provided in ExpressionAttributeValues unused in expressions: keys: {{{display_key}}}"
            )));
        }
    }
    Ok(())
}

/// Refuse an `UpdateExpression` whose document paths overlap or conflict, as
/// DynamoDB does before it reads the item (measured 2026-11-25, us-east-1, on
/// `UpdateItem` and `TransactWriteItems`).
///
/// Two paths, compared after `#name` resolution, meet when they share every
/// step until one ends (they overlap) or until a step where one names a map
/// member and the other a list index (they conflict). The paths are taken in
/// expression order across all clauses. Path one is the last path that meets
/// a later one, and path two is the earliest later path it meets.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the `Invalid
/// UpdateExpression:` prefix for two paths that meet. Returns the errors of
/// `resolve_paths` unchanged, without that prefix: an undefined `#name`, and a
/// path that starts with an index. [`validate_update_refs`] refuses an undefined
/// `#name` ahead of this check.
pub fn validate_update_paths(
    actions: &[super::ast::UpdateAction],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    use super::ast::UpdateAction;
    use super::projection::{paths_meet_message, paths_meeting, resolve_paths};
    let paths: Vec<Vec<PathElement>> = actions
        .iter()
        .map(|action| match action {
            UpdateAction::Set { path, .. }
            | UpdateAction::Remove { path }
            | UpdateAction::Add { path, .. }
            | UpdateAction::Delete { path, .. } => path.clone(),
        })
        .collect();
    let resolved = resolve_paths(&paths, maps)?;
    for one in (0..resolved.len()).rev() {
        for two in one + 1..resolved.len() {
            if let Some(meeting) = paths_meeting(&resolved[one], &resolved[two]) {
                return Err(DynamoDbError::ValidationException(format!(
                    "Invalid UpdateExpression: {}",
                    paths_meet_message(meeting, &resolved[one], &resolved[two])
                )));
            }
        }
    }
    Ok(())
}

/// A `#name` or `:value` reference, without its sigil.
enum Ref<'a> {
    Name(&'a str),
    Value(&'a str),
}

/// The references of `expr` in expression order, left to right.
fn refs_in_order<'a>(expr: &'a super::ast::Expr, out: &mut Vec<Ref<'a>>) {
    use super::ast::Expr;
    match expr {
        Expr::Path(elements) => path_refs_in_order(elements, out),
        Expr::Placeholder(name) => out.push(Ref::Value(name)),
        Expr::Compare { left, right, .. } | Expr::Arithmetic { left, right, .. } => {
            refs_in_order(left, out);
            refs_in_order(right, out);
        }
        Expr::And(l, r) | Expr::Or(l, r) => {
            refs_in_order(l, out);
            refs_in_order(r, out);
        }
        Expr::Not(inner) => refs_in_order(inner, out),
        Expr::Function { args, .. } => args.iter().for_each(|a| refs_in_order(a, out)),
        Expr::Between { operand, low, high } => {
            refs_in_order(operand, out);
            refs_in_order(low, out);
            refs_in_order(high, out);
        }
        Expr::In { operand, list } => {
            refs_in_order(operand, out);
            list.iter().for_each(|item| refs_in_order(item, out));
        }
    }
}

fn path_refs_in_order<'a>(elements: &'a [PathElement], out: &mut Vec<Ref<'a>>) {
    for el in elements {
        if let PathElement::Attribute(name) = el
            && let Some(name) = name.strip_prefix('#')
        {
            out.push(Ref::Name(name));
        }
    }
}

/// Refuse the first `#name` or `:value` that the request does not define, as
/// DynamoDB does ahead of the update path check (measured 2026-12-01,
/// us-east-1, on `UpdateItem` and `TransactWriteItems`). The service reads
/// the `ConditionExpression` first, then each update action in order, its
/// path and then its value, and reports the first undefined reference in that
/// order, names and values alike. The handlers check the `#name`s of the
/// update paths earlier, so a name there is refused before this runs, except a
/// name after the first step of a path on `TransactWriteItems`.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the `Invalid
/// ConditionExpression:` or `Invalid UpdateExpression:` prefix.
pub fn validate_update_refs(
    condition: Option<&super::ast::Expr>,
    actions: &[super::ast::UpdateAction],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    use super::ast::UpdateAction;
    let mut refs = Vec::new();
    if let Some(condition) = condition {
        refs_in_order(condition, &mut refs);
    }
    first_undefined(&refs, maps, "ConditionExpression")?;
    refs.clear();
    for action in actions {
        match action {
            UpdateAction::Set { path, value }
            | UpdateAction::Add { path, value }
            | UpdateAction::Delete { path, value } => {
                path_refs_in_order(path, &mut refs);
                refs_in_order(value, &mut refs);
            }
            UpdateAction::Remove { path } => path_refs_in_order(path, &mut refs),
        }
    }
    first_undefined(&refs, maps, "UpdateExpression")
}

fn first_undefined(
    refs: &[Ref<'_>],
    maps: &ExpressionMaps,
    kind: &str,
) -> Result<(), DynamoDbError> {
    for r in refs {
        match r {
            Ref::Name(name) if !maps.names.contains_key(*name) => {
                return Err(DynamoDbError::ValidationException(format!(
                    "Invalid {kind}: An expression attribute name used in the document path is \
                     not defined; attribute name: #{name}"
                )));
            }
            Ref::Value(value) if !maps.values.contains_key(*value) => {
                return Err(DynamoDbError::ValidationException(format!(
                    "Invalid {kind}: An expression attribute value used in expression is not \
                     defined; attribute value: :{value}"
                )));
            }
            _ => {}
        }
    }
    Ok(())
}

fn collect_expr_refs(
    expr: &super::ast::Expr,
    names: &mut std::collections::HashSet<String>,
    values: &mut std::collections::HashSet<String>,
) {
    use super::ast::Expr;
    match expr {
        Expr::Path(elements) => collect_path_refs(elements, names),
        Expr::Placeholder(name) => {
            values.insert(name.clone());
        }
        Expr::Compare { left, right, .. } | Expr::Arithmetic { left, right, .. } => {
            collect_expr_refs(left, names, values);
            collect_expr_refs(right, names, values);
        }
        Expr::And(l, r) | Expr::Or(l, r) => {
            collect_expr_refs(l, names, values);
            collect_expr_refs(r, names, values);
        }
        Expr::Not(inner) => collect_expr_refs(inner, names, values),
        Expr::Function { args, .. } => {
            for arg in args {
                collect_expr_refs(arg, names, values);
            }
        }
        Expr::Between { operand, low, high } => {
            collect_expr_refs(operand, names, values);
            collect_expr_refs(low, names, values);
            collect_expr_refs(high, names, values);
        }
        Expr::In { operand, list } => {
            collect_expr_refs(operand, names, values);
            for item in list {
                collect_expr_refs(item, names, values);
            }
        }
    }
}

/// Walk an `Expr` tree and append every `Expr::Placeholder(name)` reference to `out`.
///
/// Used by `UpdateItem` depth validation: for each `SET` action's right-hand
/// side, collect the EAV placeholders referenced (directly or via
/// `if_not_exists`, `list_append`, arithmetic, etc.). Resolving those names
/// against the `ExpressionMaps` yields the set of attribute values that will
/// be stored, so their nesting depth must be validated.
pub fn collect_value_placeholders(expr: &super::ast::Expr, out: &mut Vec<String>) {
    use super::ast::Expr;
    match expr {
        Expr::Placeholder(name) => out.push(name.clone()),
        Expr::Path(_) => {}
        Expr::Compare { left, right, .. } | Expr::Arithmetic { left, right, .. } => {
            collect_value_placeholders(left, out);
            collect_value_placeholders(right, out);
        }
        Expr::And(l, r) | Expr::Or(l, r) => {
            collect_value_placeholders(l, out);
            collect_value_placeholders(r, out);
        }
        Expr::Not(inner) => collect_value_placeholders(inner, out),
        Expr::Function { args, .. } => {
            for a in args {
                collect_value_placeholders(a, out);
            }
        }
        Expr::Between { operand, low, high } => {
            collect_value_placeholders(operand, out);
            collect_value_placeholders(low, out);
            collect_value_placeholders(high, out);
        }
        Expr::In { operand, list } => {
            collect_value_placeholders(operand, out);
            for i in list {
                collect_value_placeholders(i, out);
            }
        }
    }
}

fn collect_action_refs(
    action: &super::ast::UpdateAction,
    names: &mut std::collections::HashSet<String>,
    values: &mut std::collections::HashSet<String>,
) {
    use super::ast::UpdateAction;
    match action {
        UpdateAction::Set { path, value }
        | UpdateAction::Add { path, value }
        | UpdateAction::Delete { path, value } => {
            collect_path_refs(path, names);
            collect_expr_refs(value, names, values);
        }
        UpdateAction::Remove { path } => collect_path_refs(path, names),
    }
}

fn collect_path_refs(elements: &[PathElement], names: &mut std::collections::HashSet<String>) {
    for el in elements {
        if let PathElement::Attribute(name) = el
            && let Some(ref_name) = name.strip_prefix('#')
        {
            names.insert(ref_name.to_owned());
        }
    }
}

/// Collect `#name` and `:value` references from a `KeyCondition`.
///
/// Returns `(used_names, used_values)` sets suitable for passing to
/// `validate_unused_attributes`.
#[must_use]
pub fn collect_key_condition_refs(
    kc: &super::key_condition::KeyCondition,
) -> (
    std::collections::HashSet<String>,
    std::collections::HashSet<String>,
) {
    let mut names = std::collections::HashSet::new();
    let mut values = std::collections::HashSet::new();

    collect_path_refs(&kc.pk_path, &mut names);
    collect_expr_refs(&kc.pk_value, &mut names, &mut values);

    if let Some(ref sk) = kc.sk_condition {
        match sk {
            super::key_condition::SortKeyCondition::Compare { path, value, .. } => {
                collect_path_refs(path, &mut names);
                collect_expr_refs(value, &mut names, &mut values);
            }
            super::key_condition::SortKeyCondition::Between { path, low, high } => {
                collect_path_refs(path, &mut names);
                collect_expr_refs(low, &mut names, &mut values);
                collect_expr_refs(high, &mut names, &mut values);
            }
            super::key_condition::SortKeyCondition::BeginsWith { path, prefix } => {
                collect_path_refs(path, &mut names);
                collect_expr_refs(prefix, &mut names, &mut values);
            }
        }
    }

    for (path, expr) in &kc.extra_pk_conditions {
        collect_path_refs(path, &mut names);
        collect_expr_refs(expr, &mut names, &mut values);
    }
    for (path, expr) in &kc.extra_sk_conditions {
        collect_path_refs(path, &mut names);
        collect_expr_refs(expr, &mut names, &mut values);
    }

    (names, values)
}

/// Validate `begins_with` operand types in a parsed expression.
///
/// `DynamoDB` rejects `begins_with(path, value)` upfront when `value` is not
/// a string or binary type. This validation runs before evaluation so that
/// empty scans/queries still reject invalid operand types.
///
/// Returns `Ok(())` if all `begins_with` calls have valid operand types,
/// or `Err(ValidationException)` with the appropriate error message.
pub fn validate_begins_with_operands(
    expr: &Expr,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    match expr {
        Expr::Function { name, args } if name == "begins_with" => {
            if args.len() == 2
                && let Expr::Placeholder(ref placeholder) = args[1]
                && let Some(val) = maps.values.get(placeholder)
                && !matches!(val, AttributeValue::S(_) | AttributeValue::B(_))
            {
                let type_code = attribute_type_code(val);
                return Err(DynamoDbError::ValidationException(format!(
                    "Incorrect operand type for operator or function; operator or function: begins_with, operand type: {type_code}"
                )));
            }
            Ok(())
        }
        Expr::And(left, right) | Expr::Or(left, right) => {
            validate_begins_with_operands(left, maps)?;
            validate_begins_with_operands(right, maps)
        }
        Expr::Not(inner) => validate_begins_with_operands(inner, maps),
        _ => Ok(()),
    }
}

/// Return the DynamoDB type code for an AttributeValue (S, N, B, BOOL, NULL,
/// L, M, SS, NS, BS). Used in operand-type validation messages.
pub(crate) fn attribute_type_code(val: &AttributeValue) -> &'static str {
    match val {
        AttributeValue::S(_) => "S",
        AttributeValue::N(_) => "N",
        AttributeValue::B(_) => "B",
        AttributeValue::Bool(_) => "BOOL",
        AttributeValue::Null => "NULL",
        AttributeValue::L(_) => "L",
        AttributeValue::M(_) => "M",
        AttributeValue::SS(_) => "SS",
        AttributeValue::NS(_) => "NS",
        AttributeValue::BS(_) => "BS",
    }
}

/// Reject ordering comparisons (`<`, `<=`, `>`, `>=`) and `BETWEEN` whose
/// literal (expression-attribute-value) operand is a non-orderable type. Only
/// S, N and B are orderable in Amazon DynamoDB. A document path is not checked
/// here: at runtime a path that resolves to a non-orderable type makes the
/// comparison evaluate to false. Runs over the whole tree before evaluation so
/// short-circuited branches and empty scans still reject. Equality (`=`) and
/// inequality (`<>`) accept every type and are left alone.
///
/// The message carries no expression-kind prefix; the caller adds
/// `Invalid ConditionExpression:` / `Invalid FilterExpression:`.
///
/// # Errors
///
/// Returns `ValidationException` when an ordering operand is a non-orderable literal.
pub fn validate_ordering_operand_types(
    expr: &Expr,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    match expr {
        Expr::Compare { left, op, right } => {
            if let Some(symbol) = ordering_op_symbol(*op) {
                reject_non_orderable_literal(left, maps, symbol)?;
                reject_non_orderable_literal(right, maps, symbol)?;
            }
            Ok(())
        }
        Expr::Between { operand, low, high } => {
            reject_non_orderable_literal(operand, maps, "BETWEEN")?;
            reject_non_orderable_literal(low, maps, "BETWEEN")?;
            reject_non_orderable_literal(high, maps, "BETWEEN")
        }
        Expr::And(left, right) | Expr::Or(left, right) => {
            validate_ordering_operand_types(left, maps)?;
            validate_ordering_operand_types(right, maps)
        }
        Expr::Not(inner) => validate_ordering_operand_types(inner, maps),
        _ => Ok(()),
    }
}

/// The DynamoDB symbol for an ordering operator, or `None` for equality and
/// inequality (which accept every operand type).
fn ordering_op_symbol(op: CompareOp) -> Option<&'static str> {
    match op {
        CompareOp::Lt => Some("<"),
        CompareOp::Le => Some("<="),
        CompareOp::Gt => Some(">"),
        CompareOp::Ge => Some(">="),
        CompareOp::Eq | CompareOp::Ne => None,
    }
}

/// Reject a literal (`:value`) operand whose resolved type is not orderable.
/// Non-literal operands (document paths, function results) are left to runtime.
fn reject_non_orderable_literal(
    operand: &Expr,
    maps: &ExpressionMaps,
    op_label: &str,
) -> Result<(), DynamoDbError> {
    if let Expr::Placeholder(placeholder) = operand
        && let Some(val) = maps.values.get(placeholder)
        && !matches!(
            val,
            AttributeValue::S(_) | AttributeValue::N(_) | AttributeValue::B(_)
        )
    {
        let type_code = attribute_type_code(val);
        return Err(DynamoDbError::ValidationException(format!(
            "Incorrect operand type for operator or function; operator or function: {op_label}, operand type: {type_code}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expression::ast::{ArithOp, Expr, PathElement};
    use crate::expression::parser::parse_condition;
    use crate::expression::tokenizer::tokenize;
    use std::collections::BTreeSet;

    fn parse(input: &str) -> Expr {
        let tokens = tokenize(input).unwrap();
        parse_condition(&tokens).unwrap()
    }

    fn maps_with(key: &str, val: AttributeValue) -> ExpressionMaps {
        let mut values = HashMap::new();
        values.insert(key.to_owned(), val);
        ExpressionMaps::new(HashMap::new(), values)
    }

    #[test]
    fn begins_with_rejects_number_upfront() {
        let expr = parse("begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::N("1".into()));
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: N"));
    }

    #[test]
    fn begins_with_rejects_bool_upfront() {
        let expr = parse("begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::Bool(true));
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: BOOL"));
    }

    #[test]
    fn begins_with_rejects_null_upfront() {
        let expr = parse("begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::Null);
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: NULL"));
    }

    #[test]
    fn begins_with_rejects_list_upfront() {
        let expr = parse("begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::L(vec![]));
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: L"));
    }

    #[test]
    fn begins_with_rejects_map_upfront() {
        let expr = parse("begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::M(BTreeMap::new()));
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: M"));
    }

    #[test]
    fn begins_with_rejects_string_set_upfront() {
        let expr = parse("begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::SS(BTreeSet::from(["a".into()])));
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: SS"));
    }

    #[test]
    fn begins_with_rejects_number_set_upfront() {
        let expr = parse("begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::NS(BTreeSet::from(["1".into()])));
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: NS"));
    }

    #[test]
    fn begins_with_rejects_binary_set_upfront() {
        let expr = parse("begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::BS(BTreeSet::from([vec![1u8]])));
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: BS"));
    }

    #[test]
    fn begins_with_accepts_string() {
        let expr = parse("begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::S("hello".into()));
        assert!(validate_begins_with_operands(&expr, &maps).is_ok());
    }

    #[test]
    fn begins_with_accepts_binary() {
        let expr = parse("begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::B(vec![1, 2, 3]));
        assert!(validate_begins_with_operands(&expr, &maps).is_ok());
    }

    #[test]
    fn begins_with_nested_in_and_rejected() {
        let expr = parse("pk = :pk AND begins_with(sk, :n)");
        let mut values = HashMap::new();
        values.insert("pk".to_owned(), AttributeValue::S("x".into()));
        values.insert("n".to_owned(), AttributeValue::N("1".into()));
        let maps = ExpressionMaps::new(HashMap::new(), values);
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: N"));
    }

    #[test]
    fn begins_with_nested_in_or_rejected() {
        let expr = parse("pk = :pk OR begins_with(sk, :n)");
        let mut values = HashMap::new();
        values.insert("pk".to_owned(), AttributeValue::S("x".into()));
        values.insert("n".to_owned(), AttributeValue::N("1".into()));
        let maps = ExpressionMaps::new(HashMap::new(), values);
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: N"));
    }

    #[test]
    fn begins_with_nested_in_not_rejected() {
        let expr = parse("NOT begins_with(pk, :n)");
        let maps = maps_with("n", AttributeValue::N("1".into()));
        let err = validate_begins_with_operands(&expr, &maps).unwrap_err();
        assert!(err.to_string().contains("operand type: N"));
    }

    #[test]
    fn ordering_rejects_non_orderable_literal_with_operator_symbol() {
        for (op, sym) in [("<", "<"), ("<=", "<="), (">", ">"), (">=", ">=")] {
            let expr = parse(&format!("n {op} :v"));
            let maps = maps_with("v", AttributeValue::Bool(true));
            let err = validate_ordering_operand_types(&expr, &maps).unwrap_err();
            let msg = err.to_string();
            assert!(
                msg.contains(&format!("operator or function: {sym}")),
                "{msg}"
            );
            assert!(msg.contains("operand type: BOOL"), "{msg}");
        }
    }

    #[test]
    fn ordering_reports_each_non_orderable_type_code() {
        for (val, code) in [
            (AttributeValue::Null, "NULL"),
            (AttributeValue::L(vec![]), "L"),
            (AttributeValue::M(BTreeMap::new()), "M"),
            (AttributeValue::SS(BTreeSet::from(["a".to_owned()])), "SS"),
        ] {
            let expr = parse("n > :v");
            let maps = maps_with("v", val);
            let err = validate_ordering_operand_types(&expr, &maps).unwrap_err();
            assert!(err.to_string().contains(&format!("operand type: {code}")));
        }
    }

    #[test]
    fn equality_ops_accept_non_orderable_literal() {
        for op in ["=", "<>"] {
            let expr = parse(&format!("n {op} :v"));
            let maps = maps_with("v", AttributeValue::Bool(true));
            assert!(validate_ordering_operand_types(&expr, &maps).is_ok());
        }
    }

    #[test]
    fn between_rejects_non_orderable_literal_bounds() {
        let expr = parse("n BETWEEN :a AND :b");
        let mut values = HashMap::new();
        values.insert("a".to_owned(), AttributeValue::Bool(true));
        values.insert("b".to_owned(), AttributeValue::Bool(false));
        let maps = ExpressionMaps::new(HashMap::new(), values);
        let err = validate_ordering_operand_types(&expr, &maps).unwrap_err();
        let msg = err.to_string();
        assert!(msg.contains("operator or function: BETWEEN"), "{msg}");
        assert!(msg.contains("operand type: BOOL"), "{msg}");
    }

    #[test]
    fn ordering_ignores_non_orderable_document_path() {
        // Both operands are document paths: not validated (evaluates false at runtime).
        let expr = parse("flag > other");
        let maps = ExpressionMaps::new(HashMap::new(), HashMap::new());
        assert!(validate_ordering_operand_types(&expr, &maps).is_ok());
    }

    #[test]
    fn ordering_validated_across_short_circuit_branches() {
        // The bad compare is rejected even behind a short-circuiting AND/OR or NOT.
        for expr_str in [
            "attribute_exists(x) AND n > :v",
            "attribute_not_exists(x) OR n > :v",
            "NOT (n > :v)",
        ] {
            let expr = parse(expr_str);
            let maps = maps_with("v", AttributeValue::Bool(true));
            let err = validate_ordering_operand_types(&expr, &maps).unwrap_err();
            assert!(err.to_string().contains("Incorrect operand type"));
        }
    }

    fn placeholder(s: &str) -> Expr {
        Expr::Placeholder(s.to_owned())
    }

    #[test]
    fn collect_value_placeholders_finds_direct_reference() {
        let mut out = Vec::new();
        collect_value_placeholders(&placeholder(":d"), &mut out);
        assert_eq!(out, vec![":d".to_owned()]);
    }

    #[test]
    fn collect_value_placeholders_walks_function_args() {
        // SET v = if_not_exists(path, :default)
        let expr = Expr::Function {
            name: "if_not_exists".to_owned(),
            args: vec![
                Expr::Path(vec![PathElement::Attribute("path".to_owned())]),
                placeholder(":default"),
            ],
        };
        let mut out = Vec::new();
        collect_value_placeholders(&expr, &mut out);
        assert_eq!(out, vec![":default".to_owned()]);
    }

    #[test]
    fn collect_value_placeholders_walks_arithmetic() {
        // SET v = :a + :b
        let expr = Expr::Arithmetic {
            left: Box::new(placeholder(":a")),
            op: ArithOp::Add,
            right: Box::new(placeholder(":b")),
        };
        let mut out = Vec::new();
        collect_value_placeholders(&expr, &mut out);
        assert_eq!(out, vec![":a".to_owned(), ":b".to_owned()]);
    }

    #[test]
    fn collect_value_placeholders_walks_nested_function() {
        // SET v = list_append(:base, list_append(:extra, :more))
        let expr = Expr::Function {
            name: "list_append".to_owned(),
            args: vec![
                placeholder(":base"),
                Expr::Function {
                    name: "list_append".to_owned(),
                    args: vec![placeholder(":extra"), placeholder(":more")],
                },
            ],
        };
        let mut out = Vec::new();
        collect_value_placeholders(&expr, &mut out);
        assert_eq!(
            out,
            vec![":base".to_owned(), ":extra".to_owned(), ":more".to_owned()]
        );
    }

    #[test]
    fn collect_value_placeholders_path_only_yields_nothing() {
        let expr = Expr::Path(vec![PathElement::Attribute("address".to_owned())]);
        let mut out = Vec::new();
        collect_value_placeholders(&expr, &mut out);
        assert!(out.is_empty());
    }

    /// The refusal of `validate_update_paths` for an expression, with `:b`
    /// and `:z` defined and `#x` and `#y` bound to `a`.
    fn update_paths_err(expr: &str) -> String {
        let names: HashMap<String, String> = [("x", "a"), ("y", "a")]
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .into();
        let values: HashMap<String, AttributeValue> = [("b", "1"), ("z", "2")]
            .map(|(k, v)| (k.to_owned(), AttributeValue::N(v.to_owned())))
            .into();
        let maps = ExpressionMaps::new(names, values);
        let actions = crate::expression::parse_update(&tokenize(expr).unwrap()).unwrap();
        match validate_update_paths(&actions, &maps) {
            Err(DynamoDbError::ValidationException(m)) => m,
            other => panic!("{expr}: expected a refusal, got {other:?}"),
        }
    }

    /// Each expression and the kind and paths DynamoDB names for it
    /// (`UpdateItem`, us-east-1, 2026-11-25, each request sent twice).
    #[test]
    fn update_paths_answer_as_the_service() {
        for (expr, kind, one, two) in [
            ("SET a.b = :b, a[0] = :z", "conflict", "[a, b]", "[a, [0]]"),
            ("SET a[0] = :z, a.b = :b", "conflict", "[a, [0]]", "[a, b]"),
            (
                "SET a.b.c = :b, a.b[0] = :z",
                "conflict",
                "[a, b, c]",
                "[a, b, [0]]",
            ),
            ("SET a.b = :b REMOVE a[0]", "conflict", "[a, b]", "[a, [0]]"),
            (
                "SET #x.b = :b, #y[0] = :z",
                "conflict",
                "[a, b]",
                "[a, [0]]",
            ),
            (
                "SET a[0].b = :b, a[0][1] = :z",
                "conflict",
                "[a, [0], b]",
                "[a, [0], [1]]",
            ),
            ("SET a = :b, a.b = :z", "overlap", "[a]", "[a, b]"),
            (
                "SET a.b = :b, a.c = :b, a[0] = :z",
                "conflict",
                "[a, c]",
                "[a, [0]]",
            ),
            (
                "SET a.b = :b, a[0] = :z, a = :b",
                "overlap",
                "[a, [0]]",
                "[a]",
            ),
            (
                "SET a = :b, a.b = :b, a[0] = :z",
                "conflict",
                "[a, b]",
                "[a, [0]]",
            ),
            (
                "SET a[0] = :b, a[0] = :z",
                "overlap",
                "[a, [0]]",
                "[a, [0]]",
            ),
            ("SET a = :b, a.b = :b, a.c = :z", "overlap", "[a]", "[a, b]"),
            ("SET a.b = :b, a.c = :z, a = :b", "overlap", "[a, c]", "[a]"),
            (
                "SET a.b = :b, a[1] = :z, a[0] = :z",
                "conflict",
                "[a, b]",
                "[a, [1]]",
            ),
            (
                "SET a.b = :b, a[0] = :z, x = :b, x = :z",
                "overlap",
                "[x]",
                "[x]",
            ),
            (
                "SET x = :b, x = :z, a.b = :b, a[0] = :z",
                "conflict",
                "[a, b]",
                "[a, [0]]",
            ),
            (
                "SET a[0] = :z, a.b = :b, a.c = :b",
                "conflict",
                "[a, [0]]",
                "[a, b]",
            ),
        ] {
            assert_eq!(
                update_paths_err(expr),
                format!(
                    "Invalid UpdateExpression: Two document paths {kind} with each other; \
                     must remove or rewrite one of these paths; path one: {one}, path two: {two}"
                ),
                "{expr}"
            );
        }
    }

    #[test]
    fn update_paths_accept_siblings() {
        let values: HashMap<String, AttributeValue> = [("b", "1"), ("z", "2")]
            .map(|(k, v)| (k.to_owned(), AttributeValue::N(v.to_owned())))
            .into();
        let names: HashMap<String, String> = [("d".to_owned(), "a.b".to_owned())].into();
        let maps = ExpressionMaps::new(names, values);
        // The last two the service accepts (us-east-1, 2026-12-01): a name
        // that holds a dot is one attribute, and a path on the right side of
        // SET is not compared.
        for expr in [
            "SET a.b = :b, a.c = :z",
            "SET a[0] = :b, a[1] = :z",
            "SET a = :b, b = :z",
            "SET #d = :b, a.b = :z",
            "SET a = :b, b = a",
        ] {
            let actions = crate::expression::parse_update(&tokenize(expr).unwrap()).unwrap();
            assert!(validate_update_paths(&actions, &maps).is_ok(), "{expr}");
        }
    }

    /// The first undefined reference DynamoDB names (us-east-1, 2026-12-01,
    /// each request sent twice): the condition first, then each action's path
    /// and value in order, names and values alike.
    #[test]
    fn update_refs_name_the_first_undefined_reference() {
        let names: HashMap<String, String> = [("a".to_owned(), "a".to_owned())].into();
        let values: HashMap<String, AttributeValue> =
            [("b".to_owned(), AttributeValue::N("1".to_owned()))].into();
        let maps = ExpressionMaps::new(names, values);
        let name = |kind: &str, n: &str| {
            format!(
                "Invalid {kind}: An expression attribute name used in the document path is not \
                 defined; attribute name: #{n}"
            )
        };
        let value = |kind: &str, v: &str| {
            format!(
                "Invalid {kind}: An expression attribute value used in expression is not \
                 defined; attribute value: :{v}"
            )
        };
        let cond = "ConditionExpression";
        let upd = "UpdateExpression";
        for (update, condition, expected) in [
            ("SET a.b = :q, a[0] = :b", None, value(upd, "q")),
            (
                "SET a.b = :b, a[0] = :b",
                Some("attribute_exists(#q)"),
                name(cond, "q"),
            ),
            ("SET x = :b", Some("#b = :b AND #a = :b"), name(cond, "b")),
            ("SET x = :b", Some(":q = #a"), value(cond, "q")),
            ("SET #u = :q", Some("x = :r"), value(cond, "r")),
            ("SET #u = :b, y = :q", None, name(upd, "u")),
            ("SET #u = #z", None, name(upd, "u")),
            ("SET x = :q + #z", None, value(upd, "q")),
        ] {
            let actions = crate::expression::parse_update(&tokenize(update).unwrap()).unwrap();
            let condition = condition.map(|c| parse_condition(&tokenize(c).unwrap()).unwrap());
            match validate_update_refs(condition.as_ref(), &actions, &maps) {
                Err(DynamoDbError::ValidationException(m)) => {
                    assert_eq!(m, expected, "{update} / {condition:?}");
                }
                other => panic!("{update}: expected a refusal, got {other:?}"),
            }
        }
    }
}
