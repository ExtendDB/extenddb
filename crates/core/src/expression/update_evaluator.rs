// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Update expression evaluator.
//!
//! Applies parsed `UpdateAction`s to an item, modifying it in place.
//! Supports SET (with arithmetic and `if_not_exists`) and REMOVE.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::DynamoDbError;
use crate::types::AttributeValue;
use crate::types::{AttributeDefinition, VectorIndexKeyInfo};

use super::ast::{ArithOp, Expr, PathElement, UpdateAction};
use super::resolver::{ExpressionMaps, resolve_element_name, resolve_path};

/// Apply a list of update actions to an item.
///
/// Modifies `item` in place: SET, then ADD and DELETE, then REMOVE, with the
/// paths resolved against the pre-update item as [`remove`] describes.
///
/// # Errors
///
/// Returns `ValidationException` for unresolvable placeholders or type errors.
pub(crate) fn apply_update(
    actions: &[UpdateAction],
    item: &mut BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    // DynamoDB evaluates all SET RHS values against the pre-update snapshot,
    // then applies the results. This means `SET a = :v, b = a` assigns `b`
    // the *original* value of `a`, not the value just written by the first clause.
    let snapshot = item.clone();
    // With one SET action, the type of each operand of `+`, `-` and
    // `list_append` is checked before the next operand is read, as the service
    // does (measured in us-east-1 on 2026-11-14, 2026-11-16 and 2026-11-19).
    // With more, the service reports one of the failing actions by an order of
    // its own (#2194). Until that order is modelled, both operands of an action
    // are read before their types are checked.
    let each_first = actions
        .iter()
        .filter(|a| matches!(a, UpdateAction::Set { .. }))
        .count()
        == 1;
    // DynamoDB resolves each list index against the list as it was before the
    // update. A SET or ADD at an index past the end of that list appends its
    // value after the other actions, in index order (measured 2026-12-23).
    let mut appends = Vec::new();
    for (position, action) in actions.iter().enumerate() {
        if let UpdateAction::Set { path, .. } | UpdateAction::Add { path, .. } = action
            && let Some(idx) = index_past_the_end(path, &snapshot, maps)?
        {
            appends.push((idx, position));
        }
    }
    // shortcut: an expression without an ADD keeps the written order, which
    // #2106 changes to index order; drop this guard once that lands.
    let has_add = actions
        .iter()
        .any(|a| matches!(a, UpdateAction::Add { .. }));
    // An ADD at a list index is applied, but a DELETE at a list index is not
    // (#812), so the pair is refused at the first ADD at a list index, after
    // the earlier actions, as it was before ADD learned the index.
    let ends_in_index = |path: &[PathElement]| matches!(path.last(), Some(PathElement::Index(_)));
    let refuse = actions
        .iter()
        .any(|a| matches!(a, UpdateAction::Add { path, .. } if ends_in_index(path)))
        && actions
            .iter()
            .any(|a| matches!(a, UpdateAction::Delete { path, .. } if ends_in_index(path)));
    if !has_add || refuse {
        appends.clear();
    }
    appends.sort_by_key(|&(idx, _)| idx);
    let is_append = |position: usize| appends.iter().any(|&(_, p)| p == position);
    for (position, action) in actions.iter().enumerate() {
        if let UpdateAction::Set { .. } = action
            && !is_append(position)
        {
            apply_set(action, &snapshot, item, maps, each_first)?;
        }
    }
    // The service checks the path of every ADD before it reads the operand of
    // a SET past the end, and that operand before the type of an ADD at a list
    // index (measured 2026-12-31).
    let mut element_adds = Vec::new();
    for (position, action) in actions.iter().enumerate() {
        if let UpdateAction::Add { path, .. } = action
            && !is_append(position)
        {
            if !ends_in_index(path) {
                apply_add_action(action, &snapshot, item, maps, each_first)?;
            } else if refuse {
                return Err(add_path_invalid());
            } else {
                remove::refuse_parent_added_by_set(path, &snapshot, item, maps)?;
                navigate_to_existing_parent(item, path, maps)?;
                element_adds.push(action);
            }
        }
    }
    for &(_, position) in &appends {
        if let UpdateAction::Set { value, .. } = &actions[position] {
            evaluate_set_value(value, &snapshot, maps, each_first)?;
        }
    }
    for action in element_adds {
        apply_add_action(action, &snapshot, item, maps, each_first)?;
    }
    for &(_, position) in &appends {
        match &actions[position] {
            action @ UpdateAction::Set { .. } => {
                apply_set(action, &snapshot, item, maps, each_first)?;
            }
            action => apply_add_action(action, &snapshot, item, maps, each_first)?,
        }
    }
    for action in actions {
        if let UpdateAction::Delete { path, value } = action {
            remove::refuse_parent_added_by_set(path, &snapshot, item, maps)?;
            let resolved_value = evaluate_set_value(value, item, maps, each_first)?;
            apply_delete(item, path, &resolved_value, maps)?;
        }
    }
    remove::apply_removals(actions, &snapshot, item, maps)
}

/// The index of a path whose last element is a list index at or past the end
/// of that list in `snapshot`, or `None`.
fn index_past_the_end(
    path: &[PathElement],
    snapshot: &BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
) -> Result<Option<usize>, DynamoDbError> {
    let Some((PathElement::Index(idx), parent)) = path.split_last() else {
        return Ok(None);
    };
    Ok(match resolve_path_to_value(parent, snapshot, maps)? {
        Some(AttributeValue::L(list)) if *idx >= list.len() => Some(*idx),
        _ => None,
    })
}

/// Apply one SET action.
fn apply_set(
    action: &UpdateAction,
    snapshot: &BTreeMap<String, AttributeValue>,
    item: &mut BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
    each_first: bool,
) -> Result<(), DynamoDbError> {
    let UpdateAction::Set { path, value } = action else {
        return Ok(());
    };
    remove::refuse_parent_added_by_set(path, snapshot, item, maps)?;
    let resolved_value = evaluate_set_value(value, snapshot, maps, each_first)?;
    set_path(item, path, resolved_value, maps)
}

/// Apply one ADD action.
fn apply_add_action(
    action: &UpdateAction,
    snapshot: &BTreeMap<String, AttributeValue>,
    item: &mut BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
    each_first: bool,
) -> Result<(), DynamoDbError> {
    let UpdateAction::Add { path, value } = action else {
        return Ok(());
    };
    remove::refuse_parent_added_by_set(path, snapshot, item, maps)?;
    let resolved_value = evaluate_set_value(value, item, maps, each_first)?;
    apply_add(item, path, resolved_value, maps)
}

/// Apply a list of update actions and validate the resulting item image
/// against the table's vector indexes.
///
/// Every write path that mutates an item through an `UpdateExpression` must
/// use this rather than [`apply_update`], because vector validity is a
/// property of the *stored value*, not of the expression that produced it.
/// `SET emb = :v` can be checked from the expression, but
/// `SET emb = list_append(:a, :b)`, `SET emb = other_attr`,
/// `SET emb = if_not_exists(emb, :v)` and any SET syntax added later cannot:
/// the value only exists once the actions have been evaluated against the
/// pre-update image. Validating the image is therefore the only check no
/// expression form can bypass, now or in future.
///
/// Getting this wrong is silent rather than loud, which is why it is enforced
/// here instead of being left to each caller: an unvalidated wrong-dimension
/// list is accepted, then either fails as a 500 when the index propagation
/// delay is 0, or returns 200 and is dropped by the propagation worker when it
/// is greater than 0, leaving the index permanently stale with no error
/// surfaced to anyone.
///
/// # Errors
///
/// Returns `ValidationException` for unresolvable placeholders or type errors
/// while applying the actions, or when the resulting image has a CHANGED
/// vector or search-schema attribute that is invalid for one of
/// `vector_indexes`. Unchanged values are not re-validated: the service does
/// not reject an unrelated update to an item carrying a pre-existing invalid
/// value (measured 2026-08-14), and whole-image validation would make items
/// the backfill deliberately skipped permanently un-updatable.
pub fn apply_update_validated(
    actions: &[UpdateAction],
    item: &mut BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
    vector_indexes: &[VectorIndexKeyInfo],
    attribute_definitions: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    // Snapshot only the vector-relevant attributes (the vector attribute and
    // the search-schema attributes of each index) rather than cloning the
    // whole item, which can be up to 400KB.
    let mut before = BTreeMap::new();
    for index in vector_indexes {
        for name in std::iter::once(index.vector_attribute_name.as_str()).chain(
            index
                .search_schema
                .iter()
                .map(|e| e.attribute_name.as_str()),
        ) {
            if let Some(value) = item.get(name) {
                before
                    .entry(name.to_owned())
                    .or_insert_with(|| value.clone());
            }
        }
    }
    apply_update(actions, item, maps)?;
    crate::validation::validate_vector_write_changed(
        item,
        &before,
        vector_indexes,
        attribute_definitions,
    )
}

/// Evaluate a SET value expression to produce an `AttributeValue`.
///
/// With `each_first`, the type of each operand of `+`, `-` and `list_append`
/// is checked before the next operand is read. Otherwise both operands are
/// read first (see `apply_update`).
fn evaluate_set_value(
    expr: &Expr,
    item: &BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
    each_first: bool,
) -> Result<AttributeValue, DynamoDbError> {
    match expr {
        Expr::Placeholder(name) => Ok(maps.resolve_value_for(name, "UpdateExpression")?.clone()),
        Expr::Path(elements) => {
            resolve_path_to_value(elements, item, maps)?
                .cloned()
                .ok_or_else(|| {
                    DynamoDbError::ValidationException(
                        "The provided expression refers to an attribute that does not exist in the item"
                            .to_owned(),
                    )
                })
        }
        Expr::Arithmetic { left, op, right } => {
            let l = evaluate_set_value(left, item, maps, each_first)?;
            if each_first && !matches!(l, AttributeValue::N(_)) {
                return Err(operand_type_error());
            }
            let r = evaluate_set_value(right, item, maps, each_first)?;
            let (AttributeValue::N(l), AttributeValue::N(r)) = (l, r) else {
                return Err(operand_type_error());
            };
            let (l, r) = (arithmetic_operand(&l)?, arithmetic_operand(&r)?);
            arithmetic_result(&match op {
                ArithOp::Add => l + r,
                ArithOp::Sub => l - r,
            })
        }
        Expr::Function { name, args } => evaluate_set_function(name, args, item, maps, each_first),
        _ => Err(DynamoDbError::ValidationException(
            "Invalid UpdateExpression: unsupported value expression".to_owned(),
        )),
    }
}

/// The error for an operand of `+`, `-` or `list_append` of the wrong type.
fn operand_type_error() -> DynamoDbError {
    DynamoDbError::ValidationException(
        "An operand in the update expression has an incorrect data type".to_owned(),
    )
}

/// An operand of `+`, `-` or a number `ADD`, as a decimal, once it is known
/// to be a number the service can store.
///
/// `bigdecimal` aligns two operands to the larger scale before it adds them,
/// so the cost of a sum grows with the gap between the exponents:
/// `1 + 1E999999999` builds an integer of about 10^9 digits. `UpdateItem` and
/// `TransactWriteItems` check `ExpressionAttributeValues` before an update
/// runs, but an operand can also be read from the stored item, and an item
/// stored by an older release can hold a number that was never checked
/// (#618). A number the service accepts has a magnitude between -129 and 126
/// and at most 38 digits, which keeps a sum to a few hundred digits.
///
/// The decimal is parsed from the normalized text, not from `n`. The number
/// check accepts a zero whose exponent fits in 32 bits without a range check
/// and normalizes it to `0`; parsed as written, `1 + 0E-999999999` would
/// scale `1` by 10^999999999.
///
/// # Errors
///
/// Returns the number check's `ValidationException` when `n` is out of range
/// or has more than 38 digits. A value that is not a number is refused with
/// the service's text for one, without the value: it can come from the
/// stored item, which the caller may not be allowed to read.
fn arithmetic_operand(n: &str) -> Result<bigdecimal::BigDecimal, DynamoDbError> {
    use crate::validation::number::NumberFault;
    let not_a_number =
        || DynamoDbError::ValidationException(NumberFault::Malformed.text().to_owned());
    let normalized = crate::validation::number::normalize_number(n).map_err(|fault| {
        if fault.is_not_a_number() {
            not_a_number()
        } else {
            fault.error(n)
        }
    })?;
    // Normalized text always parses; the error is not reachable.
    normalized.parse().map_err(|_| not_a_number())
}

/// The result of `+`, `-` or a number `ADD`, spelled as the service stores
/// it: `2.25 - 0.25` is `2` and `1.5 - 1.5` is `0` (measured 2026-11-03,
/// us-east-1, `UpdateItem` and `TransactWriteItems`, each twice).
///
/// A result outside the range or with more than 38 digits is a
/// `Number overflow`, a result below the range included: the service answers
/// `Number overflow` for `1.1E-130 - 1E-130` and for `1E125 + 1` (measured
/// the same way).
///
/// # Errors
///
/// Returns `ValidationException` with the overflow message.
fn arithmetic_result(result: &bigdecimal::BigDecimal) -> Result<AttributeValue, DynamoDbError> {
    crate::validation::number::validate_and_normalize_number(&result.to_string())
        .map(AttributeValue::N)
        .map_err(|_| {
            DynamoDbError::ValidationException(
                "Number overflow. Attempting to store a number with magnitude larger than supported range"
                    .to_owned(),
            )
        })
}

/// Evaluate SET functions: `if_not_exists(path, value)`.
fn evaluate_set_function(
    name: &str,
    args: &[Expr],
    item: &BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
    each_first: bool,
) -> Result<AttributeValue, DynamoDbError> {
    match name {
        "if_not_exists" => {
            if args.len() != 2 {
                return Err(DynamoDbError::ValidationException(
                    "Invalid UpdateExpression: if_not_exists requires exactly two arguments"
                        .to_owned(),
                ));
            }
            // If the path exists, return its value; otherwise return the default
            if let Expr::Path(elements) = &args[0]
                && let Some(existing) = resolve_path_to_value(elements, item, maps)?
            {
                return Ok(existing.clone());
            }
            evaluate_set_value(&args[1], item, maps, each_first)
        }
        "list_append" => {
            if args.len() != 2 {
                return Err(DynamoDbError::ValidationException(
                    "Invalid UpdateExpression: list_append requires exactly two arguments"
                        .to_owned(),
                ));
            }
            let a = evaluate_set_value(&args[0], item, maps, each_first)?;
            if each_first && !matches!(a, AttributeValue::L(_)) {
                return Err(operand_type_error());
            }
            let b = evaluate_set_value(&args[1], item, maps, each_first)?;
            let (AttributeValue::L(mut a), AttributeValue::L(b)) = (a, b) else {
                return Err(operand_type_error());
            };
            a.extend(b);
            Ok(AttributeValue::L(a))
        }
        _ => Err(DynamoDbError::ValidationException(format!(
            "Invalid UpdateExpression: unknown function '{name}'"
        ))),
    }
}

/// Apply an ADD action to an item.
///
/// `DynamoDB` ADD semantics:
/// - If the attribute doesn't exist and the value is a number, set it.
/// - If the attribute exists and is a number, add the value to it.
/// - If the value is a set (SS/NS/BS), union it with the existing set (or create it).
///
/// Supports nested paths (e.g. `ADD myMap.counter :inc`).
fn apply_add(
    item: &mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    value: AttributeValue,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    let leaf = path
        .last()
        .ok_or_else(|| DynamoDbError::ValidationException("Empty path in ADD".to_owned()))?;
    match navigate_to_existing_parent(item, path, maps)? {
        AddParent::Map(target) => {
            let attr_name = resolve_attr_name(leaf, maps)?;
            let new_value = add_to_existing(target.get(&attr_name), value)?;
            target.insert(attr_name, new_value);
        }
        AddParent::List(list) => {
            let PathElement::Index(idx) = leaf else {
                return Err(add_path_invalid());
            };
            // An index past the end appends, as a list SET does.
            if let Some(slot) = list.get_mut(*idx) {
                *slot = add_to_existing(Some(slot), value)?;
            } else {
                list.push(add_to_existing(None, value)?);
            }
        }
    }
    Ok(())
}

/// The value an ADD leaves at a leaf that holds `existing` (`None` if absent).
fn add_to_existing(
    existing: Option<&AttributeValue>,
    value: AttributeValue,
) -> Result<AttributeValue, DynamoDbError> {
    let new_value = match (existing, &value) {
        // Number or set: set if missing
        (
            None,
            AttributeValue::N(_)
            | AttributeValue::SS(_)
            | AttributeValue::NS(_)
            | AttributeValue::BS(_),
        ) => value,
        // Number: add to existing
        (Some(AttributeValue::N(existing_n)), AttributeValue::N(add_n)) => {
            arithmetic_result(&(arithmetic_operand(existing_n)? + arithmetic_operand(add_n)?))?
        }
        // Set: union with existing
        (Some(AttributeValue::SS(existing_set)), AttributeValue::SS(add_set)) => {
            let mut merged = existing_set.clone();
            merged.extend(add_set.iter().cloned());
            AttributeValue::SS(merged)
        }
        (Some(AttributeValue::NS(existing_set)), AttributeValue::NS(add_set)) => {
            let mut merged = existing_set.clone();
            merged.extend(add_set.iter().cloned());
            AttributeValue::NS(merged)
        }
        (Some(AttributeValue::BS(existing_set)), AttributeValue::BS(add_set)) => {
            let mut merged = existing_set.clone();
            merged.extend(add_set.iter().cloned());
            AttributeValue::BS(merged)
        }
        _ => {
            return Err(DynamoDbError::ValidationException(
                "An operand in the update expression has an incorrect data type".to_owned(),
            ));
        }
    };
    Ok(new_value)
}

/// Target container for a DELETE action.
enum DeleteTarget<'a> {
    Map {
        map: &'a mut BTreeMap<String, AttributeValue>,
        attr_name: String,
    },
    List {
        list: &'a mut Vec<AttributeValue>,
        index: usize,
    },
}

impl<'a> DeleteTarget<'a> {
    fn get(&self) -> Option<&AttributeValue> {
        match self {
            DeleteTarget::Map { map, attr_name } => map.get(attr_name),
            DeleteTarget::List { list, index } => list.get(*index),
        }
    }

    fn insert(&mut self, new_value: AttributeValue) {
        match self {
            DeleteTarget::Map { map, attr_name } => {
                map.insert(attr_name.clone(), new_value);
            }
            DeleteTarget::List { list, index } => {
                if *index < list.len() {
                    list[*index] = new_value;
                }
            }
        }
    }

    fn remove(&mut self) {
        match self {
            DeleteTarget::Map { map, attr_name } => {
                map.remove(attr_name);
            }
            DeleteTarget::List { .. } => {
                // Note: Issue #812 explicitly marks the case where DELETE removes ALL members
                // from a set inside a list element as "not sent" / unmeasured against DynamoDB.
                // In DynamoDB, attributes holding sets that become empty are removed from maps,
                // but removing or retaining a list index element when its inner set empties
                // is an unmeasured edge case. For now, ExtendDB leaves the list length unchanged;
                // maintainer review / wire measurements are needed for this edge.
            }
        }
    }
}

/// Apply a DELETE action to an item.
///
/// `DynamoDB` DELETE semantics: removes elements from a set.
/// The value must be a set of the same type as the existing attribute.
/// Supports nested paths (e.g. `DELETE myMap.tags :removeTags`, `DELETE l[0] :removeTags`).
fn apply_delete(
    item: &mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    value: &AttributeValue,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    let Some(mut target) = navigate_to_delete_target(item, path, maps)? else {
        return Ok(()); // Parent path doesn't exist — no-op
    };
    let Some(existing) = target.get().cloned() else {
        return Ok(()); // No-op if attribute doesn't exist
    };

    let new_value = match (&existing, value) {
        (AttributeValue::SS(existing_set), AttributeValue::SS(remove_set)) => {
            let remaining: BTreeSet<_> = existing_set.difference(remove_set).cloned().collect();
            if remaining.is_empty() {
                target.remove();
                return Ok(());
            }
            AttributeValue::SS(remaining)
        }
        (AttributeValue::NS(existing_set), AttributeValue::NS(remove_set)) => {
            let remaining: BTreeSet<_> = existing_set.difference(remove_set).cloned().collect();
            if remaining.is_empty() {
                target.remove();
                return Ok(());
            }
            AttributeValue::NS(remaining)
        }
        (AttributeValue::BS(existing_set), AttributeValue::BS(remove_set)) => {
            let remaining: BTreeSet<_> = existing_set.difference(remove_set).cloned().collect();
            if remaining.is_empty() {
                target.remove();
                return Ok(());
            }
            AttributeValue::BS(remaining)
        }
        _ => {
            return Err(DynamoDbError::ValidationException(
                "An operand in the update expression has an incorrect data type".to_owned(),
            ));
        }
    };

    target.insert(new_value);
    Ok(())
}

/// The container an ADD leaf lives in.
enum AddParent<'a> {
    Map(&'a mut BTreeMap<String, AttributeValue>),
    List(&'a mut Vec<AttributeValue>),
}

fn add_path_invalid() -> DynamoDbError {
    DynamoDbError::ValidationException(
        "The document path provided in the update expression is invalid for update".to_owned(),
    )
}

/// Navigate a document path to the parent of the leaf element for ADD.
/// Every element above the leaf must exist with the container type the next
/// element needs: ADD creates no missing map (measured 2026-10-26). The
/// leaf's parent is a map for a name and a list for an index.
///
/// For a single-element path, returns the item itself.
fn navigate_to_existing_parent<'a>(
    item: &'a mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<AddParent<'a>, DynamoDbError> {
    if path.len() <= 1 {
        return Ok(AddParent::Map(item));
    }
    let mut current = item
        .get_mut(&resolve_attr_name(&path[0], maps)?)
        .ok_or_else(add_path_invalid)?;
    for element in &path[1..path.len() - 1] {
        current = match (element, current) {
            (PathElement::Attribute(_), AttributeValue::M(map)) => map
                .get_mut(&resolve_attr_name(element, maps)?)
                .ok_or_else(add_path_invalid)?,
            (PathElement::Index(idx), AttributeValue::L(list)) => {
                list.get_mut(*idx).ok_or_else(add_path_invalid)?
            }
            _ => return Err(add_path_invalid()),
        };
    }
    match (path.last(), current) {
        (Some(PathElement::Attribute(_)), AttributeValue::M(map)) => Ok(AddParent::Map(map)),
        (Some(PathElement::Index(_)), AttributeValue::L(list)) => Ok(AddParent::List(list)),
        _ => Err(add_path_invalid()),
    }
}

/// Navigate a document path to the target container of the leaf element without
/// creating intermediate maps. Returns `None` if the path doesn't exist.
/// Used by DELETE which is a no-op when the path is absent in ExtendDB.
fn navigate_to_delete_target<'a>(
    item: &'a mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<Option<DeleteTarget<'a>>, DynamoDbError> {
    let last = path
        .last()
        .ok_or_else(|| DynamoDbError::ValidationException("Empty path in DELETE".to_owned()))?;

    if path.len() == 1 {
        match last {
            PathElement::Attribute(_) => {
                let attr_name = resolve_attr_name(last, maps)?;
                return Ok(Some(DeleteTarget::Map {
                    map: item,
                    attr_name,
                }));
            }
            PathElement::Index(_) => {
                return Err(DynamoDbError::ValidationException(
                    "Invalid expression: path cannot start with an index".to_owned(),
                ));
            }
        }
    }

    let first_name = resolve_attr_name(&path[0], maps)?;
    let Some(mut current) = item.get_mut(&first_name) else {
        return Ok(None);
    };
    for element in &path[1..path.len() - 1] {
        match element {
            PathElement::Attribute(_) => {
                let name = resolve_attr_name(element, maps)?;
                if let AttributeValue::M(map) = current {
                    let Some(next) = map.get_mut(&name) else {
                        return Ok(None);
                    };
                    current = next;
                } else {
                    return Ok(None);
                }
            }
            PathElement::Index(idx) => {
                if let AttributeValue::L(list) = current {
                    if *idx < list.len() {
                        current = &mut list[*idx];
                    } else {
                        return Ok(None);
                    }
                } else {
                    return Ok(None);
                }
            }
        }
    }

    match (last, current) {
        (PathElement::Attribute(_), AttributeValue::M(map)) => {
            let attr_name = resolve_attr_name(last, maps)?;
            Ok(Some(DeleteTarget::Map { map, attr_name }))
        }
        (PathElement::Index(idx), AttributeValue::L(list)) => {
            if *idx < list.len() {
                Ok(Some(DeleteTarget::List { list, index: *idx }))
            } else {
                Ok(None)
            }
        }
        _ => Ok(None),
    }
}

/// Set a value at a document path, creating intermediate maps as needed.
fn set_path(
    item: &mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    value: AttributeValue,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    if path.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "Invalid UpdateExpression: empty path".to_owned(),
        ));
    }

    let first_name = resolve_attr_name(&path[0], maps)?;

    if path.len() == 1 {
        item.insert(first_name, value);
        return Ok(());
    }

    // DynamoDB rejects SET into a path where the parent doesn't exist
    let Some(current) = item.get_mut(&first_name) else {
        return Err(DynamoDbError::ValidationException(
            "The document path provided in the update expression is invalid for update".to_owned(),
        ));
    };

    set_nested(current, &path[1..], value, maps)
}

fn set_nested(
    current: &mut AttributeValue,
    path: &[PathElement],
    value: AttributeValue,
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    if path.len() == 1 {
        match (&path[0], current) {
            (PathElement::Attribute(_), AttributeValue::M(map)) => {
                let name = resolve_attr_name(&path[0], maps)?;
                map.insert(name, value);
            }
            (PathElement::Index(idx), AttributeValue::L(list)) => {
                if *idx < list.len() {
                    list[*idx] = value;
                } else {
                    list.push(value);
                }
            }
            _ => {
                return Err(DynamoDbError::ValidationException(
                    "The document path provided in the update expression is invalid for update"
                        .to_owned(),
                ));
            }
        }
        return Ok(());
    }

    match (&path[0], current) {
        (PathElement::Attribute(_), AttributeValue::M(map)) => {
            let name = resolve_attr_name(&path[0], maps)?;
            match map.get_mut(&name) {
                Some(entry) => set_nested(entry, &path[1..], value, maps),
                None => Err(DynamoDbError::ValidationException(
                    "The document path provided in the update expression is invalid for update"
                        .to_owned(),
                )),
            }
        }
        // An index past the end is invalid for update (measured 2026-11-20).
        (PathElement::Index(idx), AttributeValue::L(list)) if *idx < list.len() => {
            set_nested(&mut list[*idx], &path[1..], value, maps)
        }
        _ => Err(DynamoDbError::ValidationException(
            "The document path provided in the update expression is invalid for update".to_owned(),
        )),
    }
}

/// Remove a value at a document path.
fn remove_path(
    item: &mut BTreeMap<String, AttributeValue>,
    path: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    if path.is_empty() {
        return Ok(());
    }

    let first_name = resolve_attr_name(&path[0], maps)?;

    if path.len() == 1 {
        item.remove(&first_name);
        return Ok(());
    }

    let Some(current) = item.get_mut(&first_name) else {
        return Ok(()); // Path doesn't exist — REMOVE is a no-op
    };

    remove_nested(current, &path[1..], maps)
}

fn remove_nested(
    current: &mut AttributeValue,
    path: &[PathElement],
    maps: &ExpressionMaps,
) -> Result<(), DynamoDbError> {
    if path.len() == 1 {
        match (&path[0], current) {
            (PathElement::Attribute(_), AttributeValue::M(map)) => {
                let name = resolve_attr_name(&path[0], maps)?;
                map.remove(&name);
            }
            (PathElement::Index(idx), AttributeValue::L(list)) if *idx < list.len() => {
                list.remove(*idx);
            }
            _ => {} // No-op for type mismatch
        }
        return Ok(());
    }

    match (&path[0], current) {
        (PathElement::Attribute(_), AttributeValue::M(map)) => {
            let name = resolve_attr_name(&path[0], maps)?;
            if let Some(next) = map.get_mut(&name) {
                remove_nested(next, &path[1..], maps)?;
            }
        }
        (PathElement::Index(idx), AttributeValue::L(list)) if *idx < list.len() => {
            remove_nested(&mut list[*idx], &path[1..], maps)?;
        }
        _ => {} // No-op
    }
    Ok(())
}

/// Resolve a path element to an attribute name string.
fn resolve_attr_name(
    element: &PathElement,
    maps: &ExpressionMaps,
) -> Result<String, DynamoDbError> {
    Ok(resolve_element_name(element, maps)?.into_owned())
}

/// Resolve a document path to a value reference.
///
/// Delegates to the shared `resolve_path` in `resolver.rs`.
fn resolve_path_to_value<'a>(
    elements: &[PathElement],
    item: &'a BTreeMap<String, AttributeValue>,
    maps: &ExpressionMaps,
) -> Result<Option<&'a AttributeValue>, DynamoDbError> {
    resolve_path(elements, item, maps)
}

#[path = "update_remove.rs"]
mod remove;

#[cfg(test)]
#[path = "update_evaluator_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "update_add_parent_tests.rs"]
mod add_parent_tests;
