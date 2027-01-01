// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The checks of an `ExpressionAttributeNames` map read with a null name,
//! which the service makes later than those of other maps.

use std::collections::HashMap;

use crate::error::DynamoDbError;

thread_local! {
    /// Whether [`super::deserialize_expression_names`] defers the checks of
    /// every names map it reads; see [`read_deferring_names`].
    static DEFER_NAMES: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether [`super::deserialize_expression_names`] defers the checks of
/// every names map it reads; see [`read_deferring_names`].
pub(super) fn defers_names() -> bool {
    DEFER_NAMES.get()
}

/// Run `read`, the deserialization of one request, with the key and name
/// checks of every names map deferred when `defer` is set, as for a map with
/// a null name (see [`refuse_deferred_names`]). `BatchGetItem` and the
/// transaction operations defer them for every map when one map holds a null
/// name (measured 2026-12-29, each body twice: a null name in one table or
/// member and `"b": "x"` or `""` in another's map answer in the order the
/// handler checks the maps, not the first fault written).
pub fn read_deferring_names<T>(defer: bool, read: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            DEFER_NAMES.set(self.0);
        }
    }
    let _restore = Restore(DEFER_NAMES.replace(defer));
    read()
}

/// The members of a names map in the order the service checks them. A map
/// with a null name, which [`super::deserialize_expression_names`] reads as
/// an empty name, is the only map read with an empty name or a malformed key.
fn deferred_members(names: Option<&HashMap<String, String>>) -> Vec<(&String, &String)> {
    // shortcut: keys of one bucket are taken in sorted order, where the
    // service takes them in written order, which the map no longer holds.
    let mut members: Vec<(&String, &String)> = names.into_iter().flatten().collect();
    members.sort_unstable();
    crate::map_order::hash_map_order(members)
}

/// The first key fault of a names map read with a null name. An empty key
/// comes first. A key is then read without the spaces, tabs, line feeds and
/// carriage returns around it (measured 2026-12-29, each body twice: beside
/// a null, `{"": null}` answers the empty key text, and `" #a"`, `"#a\t"`
/// and `"#a\r"` are valid keys, where `"#a\u{b}"` and `" "` are not).
fn deferred_key_fault(members: &[(&String, &String)]) -> Option<String> {
    let field_name = "ExpressionAttributeNames";
    if members.iter().any(|(key, _)| key.is_empty()) {
        return Some(format!(
            "{field_name} contains invalid key: The expression attribute map contains an empty key;"
        ));
    }
    members.iter().find_map(|(key, _)| {
        let trimmed = key.trim_matches([' ', '\t', '\n', '\r']);
        let trimmed = if trimmed.is_empty() {
            key.as_str()
        } else {
            trimmed
        };
        super::validate_placeholder_key(trimmed, '#', field_name)
            .err()
            .and_then(|_| super::validate_placeholder_key(key, '#', field_name).err())
    })
}

/// The key checks that [`super::deserialize_expression_names`] skips for a
/// map with a null name. Beside a null name the service checks, in this
/// order: "can only be specified when using expressions", the keys, the
/// `ExpressionAttributeValues` checks, and then the empty names (see
/// [`refuse_deferred_names`]). Measured 2026-12-29, each body twice: with
/// `{"#a": null, "b": "x"}` and `{":v": {"N": "bob"}}`, UpdateItem with
/// `AttributeUpdates` answers the "only" text, and PutItem, DeleteItem,
/// UpdateItem, Scan and a TransactWriteItems Update with an expression answer
/// the key `b`. A map read without a null passed these checks already, so it
/// passes here.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the deserializer's text.
pub fn refuse_deferred_name_keys(
    names: Option<&HashMap<String, String>>,
    has_expression: bool,
) -> Result<(), DynamoDbError> {
    let members = deferred_members(names);
    let key_fault = deferred_key_fault(&members);
    let deferred = key_fault.is_some() || members.iter().any(|(_, name)| name.is_empty());
    let fault = match (deferred, has_expression) {
        (false, _) => None,
        (true, false) => {
            Some("ExpressionAttributeNames can only be specified when using expressions".to_owned())
        }
        (true, true) => key_fault,
    };
    fault.map_or(Ok(()), |msg| Err(DynamoDbError::ValidationException(msg)))
}

/// The key and name checks that [`super::deserialize_expression_names`]
/// skips for a map with a null name. The service makes them after the JSON
/// types of the whole body, the required members, "can only be specified
/// when using expressions", the parameter mix and the
/// `ExpressionAttributeValues` checks, apart from the keys (see
/// [`refuse_deferred_name_keys`]), and ahead of the table lookup and the
/// expression syntax. It checks every key and then every name, each in the
/// map's order (measured 2026-12-29, each body twice: beside a null, `{"#a":
/// "", "#c": null, "b": "x"}` names the key `b`, and `{"#a": "", "#b": null}`
/// and `{"#a": null, "#b": ""}` name `#a`). A map read without a null passed
/// these checks already, so it passes here.
///
/// # Errors
///
/// Returns `DynamoDbError::ValidationException` with the deserializer's text.
pub fn refuse_deferred_names(names: Option<&HashMap<String, String>>) -> Result<(), DynamoDbError> {
    let members = deferred_members(names);
    let fault = deferred_key_fault(&members).or_else(|| {
        members.iter().find(|(_, name)| name.is_empty()).map(|(key, _)| {
            format!(
                "ExpressionAttributeNames contains invalid value: Empty attribute name for key {key}"
            )
        })
    });
    fault.map_or(Ok(()), |msg| Err(DynamoDbError::ValidationException(msg)))
}
