// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! An empty secondary-index key written through the legacy `AttributeUpdates`
//! parameter of `UpdateItem`.
//!
//! The engine translates `AttributeUpdates` into an update statement and marks
//! the expression maps with `legacy_attribute_updates`. A `PUT` of an empty
//! string or empty binary to a secondary-index key attribute is refused by the
//! service with the `PutItem` wording, which names the index and the key:
//!
//! ```text
//! One or more parameter values are not valid. A value specified for a
//! secondary index key is not supported. The AttributeValue for a key
//! attribute cannot contain an empty string value. IndexName: gs-index,
//! IndexKey: gs
//! ```
//!
//! The same request written as an `UpdateExpression` gets the update
//! expression wording, which names neither. The service reports the legacy
//! case on the request itself: ahead of an `Expected` condition that fails
//! (by value, by `Exists`, by `NULL` and `NOT_NULL`, and two conditions joined
//! with `OR`), on an item that exists and on one that does not, whatever
//! `ReturnValues` asks for, and ahead of an `ADD` or `DELETE` that cannot be
//! applied to the stored item. A statement over the item size limit is
//! reported first, with `Item size to update has exceeded the maximum allowed
//! size`, with a failing `Expected` or without one. A finished item over the
//! limit is not: it gets the empty key message (measured 2026-12-17). An empty
//! value of the wrong type for the key is a type mismatch, which
//! [`super::validate_index_key_literal_operands`] reports first, so callers
//! run that check before this one.
//!
//! Where it runs: a storage layer that reads the table's indexes afresh for
//! each update (SQLite, PostgreSQL) runs it on that read, so an index created
//! or deleted by another server is judged as it stands. For the others the
//! engine runs it on its cached key info.
//!
//! For an attribute that keys more than one index this names the
//! alphabetically-first index, as `PutItem` does. The service names another
//! index in some schemas (an attribute keying GSIs `zz-dual` and `bb-dual` and
//! LSI `mm-dual` is reported as `mm-dual`), for `PutItem` and for this request
//! alike. That divergence is shared with `PutItem`.

use crate::error::DynamoDbError;
use crate::expression::{Expr, ExpressionMaps, PathElement, UpdateAction};
use crate::types::{AttributeValue, Item};

use super::{
    ITEM_SIZE_TO_UPDATE_EXCEEDED, IndexKeyRef, SecondaryIndexEmptyContext, update_statement_size,
    validate_index_key_not_empty,
};

/// Refuse a legacy `AttributeUpdates` `PUT` that sets a secondary-index key
/// attribute to an empty string or empty binary, with the `PutItem` wording.
/// A statement over `max_item_size_bytes` that holds such a `PUT` gets the
/// update size wording instead.
///
/// Does nothing unless `maps.legacy_attribute_updates` is set. Actions are
/// checked in statement order; for an attribute that keys more than one
/// index, the alphabetically-first index is named.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the update size wording
/// when the statement is over the limit, otherwise naming the index and the
/// key attribute of the first empty index key value.
pub fn validate_legacy_index_key_not_empty(
    actions: &[UpdateAction],
    indexes: &[IndexKeyRef<'_>],
    maps: &ExpressionMaps,
    max_item_size_bytes: usize,
) -> Result<(), DynamoDbError> {
    if !maps.legacy_attribute_updates || indexes.is_empty() {
        return Ok(());
    }
    let Some(empty_key) = first_empty_index_key(actions, indexes, maps)? else {
        return Ok(());
    };
    if update_statement_size(actions, maps)? > max_item_size_bytes {
        return Err(DynamoDbError::ValidationException(
            ITEM_SIZE_TO_UPDATE_EXCEEDED.to_owned(),
        ));
    }
    Err(empty_key)
}

/// The empty-key refusal for the first `SET` of an empty S or B placeholder
/// to a secondary-index key attribute, if there is one.
fn first_empty_index_key(
    actions: &[UpdateAction],
    indexes: &[IndexKeyRef<'_>],
    maps: &ExpressionMaps,
) -> Result<Option<DynamoDbError>, DynamoDbError> {
    for action in actions {
        // A legacy PUT becomes `SET #name = :value` on a top-level attribute.
        let UpdateAction::Set {
            path,
            value: Expr::Placeholder(placeholder),
        } = action
        else {
            continue;
        };
        let [PathElement::Attribute(raw)] = path.as_slice() else {
            continue;
        };
        let attr = match raw.strip_prefix('#') {
            Some(alias) => maps.resolve_name(alias)?,
            None => raw.as_str(),
        };
        let Some(value) = maps.values.get(placeholder) else {
            continue;
        };
        let empty = match value {
            AttributeValue::S(s) => s.is_empty(),
            AttributeValue::B(b) => b.is_empty(),
            _ => false,
        };
        if !empty {
            continue;
        }
        let mut written = Item::new();
        written.insert(attr.to_owned(), value.clone());
        if let Err(e) =
            validate_index_key_not_empty(&written, indexes, SecondaryIndexEmptyContext::Item)
        {
            return Ok(Some(e));
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::super::{IndexKeyRef, validate_index_key_literal_operands};
    use super::validate_legacy_index_key_not_empty;
    use crate::expression::{ExpressionMaps, UpdateAction, parse_update, tokenize};
    use crate::types::{
        AttributeDefinition, AttributeValue, KeySchemaElement, KeyType, ScalarAttributeType,
    };

    const LIMIT: usize = 409_600;

    const ITEM_WORDING: &str = "One or more parameter values are not valid. A value specified for a secondary index key is not supported. \
         The AttributeValue for a key attribute cannot contain an empty {kind} value. IndexName: {index}, IndexKey: {attr}";

    fn wording(kind: &str, index: &str, attr: &str) -> String {
        ITEM_WORDING
            .replace("{kind}", kind)
            .replace("{index}", index)
            .replace("{attr}", attr)
    }

    fn hash(attr: &str) -> Vec<KeySchemaElement> {
        vec![KeySchemaElement {
            attribute_name: attr.to_owned(),
            key_type: KeyType::Hash,
        }]
    }

    fn defs() -> Vec<AttributeDefinition> {
        [
            ("gs", ScalarAttributeType::S),
            ("gb", ScalarAttributeType::B),
            ("gn", ScalarAttributeType::N),
        ]
        .into_iter()
        .map(|(n, t)| AttributeDefinition {
            attribute_name: n.to_owned(),
            attribute_type: t,
        })
        .collect()
    }

    /// The statement the engine builds from `AttributeUpdates`: one
    /// `SET #_anN = :_auN` per PUT.
    fn legacy(puts: &[(&str, AttributeValue)], flag: bool) -> (Vec<UpdateAction>, ExpressionMaps) {
        let clauses: Vec<String> = (0..puts.len())
            .map(|i| format!("#_an{i} = :_au{i}"))
            .collect();
        let expr = format!("SET {}", clauses.join(", "));
        let actions = parse_update(&tokenize(&expr).unwrap()).unwrap();
        let names = puts
            .iter()
            .enumerate()
            .map(|(i, (a, _))| (format!("_an{i}"), (*a).to_owned()))
            .collect();
        let values = puts
            .iter()
            .enumerate()
            .map(|(i, (_, v))| (format!("_au{i}"), v.clone()))
            .collect();
        let mut maps = ExpressionMaps::new(names, values);
        maps.legacy_attribute_updates = flag;
        (actions, maps)
    }

    fn check(puts: &[(&str, AttributeValue)], flag: bool) -> Result<(), String> {
        let owned = [
            ("gs-index", hash("gs")),
            ("gb-index", hash("gb")),
            ("gn-index", hash("gn")),
        ];
        let refs: Vec<IndexKeyRef<'_>> = owned
            .iter()
            .map(|(n, ks)| IndexKeyRef {
                index_name: n,
                key_schema: ks,
            })
            .collect();
        let (actions, maps) = legacy(puts, flag);
        validate_index_key_literal_operands(&actions, &refs, &defs(), &maps)
            .and_then(|()| validate_legacy_index_key_not_empty(&actions, &refs, &maps, LIMIT))
            .map_err(|e| e.to_string())
    }

    #[test]
    fn a_legacy_put_of_an_empty_string_names_the_index_and_key() {
        assert_eq!(
            check(&[("gs", AttributeValue::S(String::new()))], true),
            Err(wording("string", "gs-index", "gs"))
        );
    }

    #[test]
    fn a_legacy_put_of_an_empty_binary_names_the_index_and_key() {
        assert_eq!(
            check(&[("gb", AttributeValue::B(Vec::new()))], true),
            Err(wording("binary", "gb-index", "gb"))
        );
    }

    #[test]
    fn an_empty_value_of_the_wrong_type_is_a_type_mismatch() {
        assert_eq!(
            check(&[("gn", AttributeValue::S(String::new()))], true),
            Err("One or more parameter values were invalid: Type mismatch for Index Key gn Expected: N Actual: S IndexName: gn-index".to_owned())
        );
    }

    #[test]
    fn an_empty_value_on_an_attribute_no_index_keys_passes() {
        assert_eq!(
            check(&[("note", AttributeValue::S(String::new()))], true),
            Ok(())
        );
    }

    #[test]
    fn a_statement_written_as_an_update_expression_is_left_to_the_written_item() {
        assert_eq!(
            check(&[("gs", AttributeValue::S(String::new()))], false),
            Ok(())
        );
    }

    #[test]
    fn a_statement_over_the_size_limit_is_reported_ahead_of_the_empty_key() {
        let big = AttributeValue::S("x".repeat(LIMIT));
        for (attr, empty) in [
            ("gs", AttributeValue::S(String::new())),
            ("gb", AttributeValue::B(Vec::new())),
        ] {
            assert_eq!(
                check(&[(attr, empty), ("big", big.clone())], true),
                Err("Item size to update has exceeded the maximum allowed size".to_owned())
            );
        }
    }

    #[test]
    fn a_statement_at_the_size_limit_gets_the_empty_key() {
        // The statement figure counts the names and values it writes: `gs`
        // (2) and `""` (0), then `big` (3) and the value.
        let value = AttributeValue::S("x".repeat(LIMIT - 5));
        assert_eq!(
            check(
                &[("gs", AttributeValue::S(String::new())), ("big", value)],
                true
            ),
            Err(wording("string", "gs-index", "gs"))
        );
    }

    #[test]
    fn a_statement_over_the_size_limit_with_no_empty_key_is_left_to_the_storage_layer() {
        let big = AttributeValue::S("x".repeat(LIMIT));
        assert_eq!(check(&[("big", big)], true), Ok(()));
    }
}
