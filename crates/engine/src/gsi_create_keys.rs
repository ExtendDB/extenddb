// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The key schema of an `UpdateTable` `GlobalSecondaryIndexUpdates` `Create`,
//! checked against the request's `AttributeDefinitions` before any storage
//! read.
//!
//! Measured against Amazon DynamoDB on 2026-12-09, twice per request, on a
//! table that does not exist and on an on-demand table:
//!
//! - A request that carries `AttributeDefinitions`, an empty list included,
//!   and a `Create` whose key schema has more than 8 elements answers "1
//!   validation error detected: Value '[KeySchemaElement(attributeName=a0,
//!   keyType=HASH), ...]' at 'keySchema' failed to satisfy constraint: Member
//!   must have length less than or equal to 8". It does so for 9, 50, 50,000
//!   and 155,338 elements, with a definition for every key or for none, and
//!   before the table is read. A schema of at most four HASH and four RANGE
//!   elements, each defined, reaches the table; five or more HASH (or RANGE)
//!   elements answer their own sentence first.
//! - The member rules of every element answer first: an index name of any
//!   action, a `Create` throughput below 1 and an empty `Create` key schema,
//!   in a later element too. The per-index rule comes next. Then each element
//!   in turn answers its two actions, its missing action, an `Update`'s
//!   WarmThroughput rule, and a `Create`'s length and then its undefined key:
//!   an earlier `Create` keyed on an undefined attribute answers before a
//!   later `Create` of 9 elements, and a 9-element `Create` answers before a
//!   later element's two actions.
//! - The length answers before the request's stream rules (`StreamEnabled`
//!   without a view type, a disable with a view type) and its table
//!   WarmThroughput rule, and after its billing mode and table throughput
//!   rules.
//! - A request without `AttributeDefinitions` answers another sentence before
//!   the length, at 9 and at 50,000 elements, so the length is checked only
//!   when the definitions are present.
//! - `AttributeDefinitions` has no length limit of its own before the table is
//!   read: 1,000 to 300,000 definitions beside a one-element `Create` answer
//!   `ResourceNotFoundException` for a missing table.
//!
//! The definition names are collected into a set once per request, so the
//! check costs one probe per key element however many `Create` actions and
//! definitions the request carries.

use std::collections::HashSet;

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{AttributeDefinition, CreateGsiAction, KeySchemaElement, KeyType};

/// The most elements a created index's key schema may have (four HASH and
/// four RANGE).
pub(crate) const MAX_INDEX_KEY_SCHEMA_ELEMENTS: usize = 8;

/// The request's `AttributeDefinitions`, with their names collected into a
/// set the first time a `Create` needs them.
pub(crate) struct DefinedNames<'a> {
    definitions: Option<&'a [AttributeDefinition]>,
    names: Option<HashSet<&'a str>>,
}

impl<'a> DefinedNames<'a> {
    pub(crate) fn new(definitions: Option<&'a [AttributeDefinition]>) -> Self {
        Self {
            definitions,
            names: None,
        }
    }

    /// The set of names. The first call refuses a name defined twice, so the
    /// request's definitions are checked for it once.
    fn names(&mut self) -> Result<&HashSet<&'a str>, DynamoDbError> {
        let definitions = self.definitions.unwrap_or_default();
        if self.names.is_none() {
            extenddb_core::validation::validate_unique_attribute_definitions(definitions)?;
        }
        Ok(self.names.get_or_insert_with(|| {
            definitions
                .iter()
                .map(|ad| ad.attribute_name.as_str())
                .collect()
        }))
    }
}

/// Refuse a `Create` whose key schema is empty.
///
/// # Errors
///
/// `ValidationException` with ExtendDB's sentence for the rule.
pub(crate) fn refuse_empty_key_schema(create: &CreateGsiAction) -> Result<(), DynamoDbError> {
    if create.key_schema.is_empty() {
        return Err(DynamoDbError::ValidationException(
            "One or more parameter values were invalid: KeySchema must not be empty for \
             GSI creation"
                .to_owned(),
        ));
    }
    Ok(())
}

/// Refuse a `Create` whose key schema is longer than
/// [`MAX_INDEX_KEY_SCHEMA_ELEMENTS`] when the request carries definitions, or
/// keyed on an attribute the request does not define. The undefined key
/// sentence depends on the shape of `AttributeDefinitions` (measured
/// 2026-10-25, 2026-10-26 and 2026-11-25): absent names the index; then come
/// the four rules of core's `key_definitions.rs`, in its order: the
/// definition count, the HASH and RANGE names, a name defined twice, then a
/// key with no definition. The key types come last ([`validate_key_types`]).
///
/// # Errors
///
/// `ValidationException` with the sentence for the first rule that fails.
pub(crate) fn validate_create_key_schema(
    create: &CreateGsiAction,
    defined: &mut DefinedNames<'_>,
) -> Result<(), DynamoDbError> {
    let Some(definitions) = defined.definitions else {
        return Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: AttributeDefinitions is not specified \
             for index: {}",
            create.index_name
        )));
    };
    if create.key_schema.len() > MAX_INDEX_KEY_SCHEMA_ELEMENTS {
        return Err(DynamoDbError::ValidationException(format!(
            "1 validation error detected: Value '{}' at 'keySchema' failed to satisfy \
             constraint: Member must have length less than or equal to \
             {MAX_INDEX_KEY_SCHEMA_ELEMENTS}",
            extenddb_core::validation::format_key_schema_value(&create.key_schema)
        )));
    }
    // A repeated name answers after the definition count and before the
    // check that each key attribute is defined, so a repeat with too few
    // definitions gets the count sentence. The repeat answers before the
    // definitions' names are read. An absent `AttributeDefinitions` answers
    // first. A reviewer measured the count order and the absent member on
    // 2026-12-08, and the order against an undefined key was measured on
    // 2026-11-25 (the rows of #1509). A key schema over the length limit
    // (above) also answers first. #1801 measured that limit with distinct
    // names only. Its order against a repeat was measured on DynamoDB in
    // us-east-1 on 2026-12-10, twice each, on a table name that does not
    // exist: a `Create` of `[g HASH, g HASH]` before a 9-element `Create`
    // answers the repeated-name sentence. With the 9-element `Create` first,
    // and with one 9-element `Create` that names `a0000000` twice, the
    // service answers the length sentence, as this function does.
    extenddb_core::validation::validate_definition_count(&create.key_schema, definitions)?;
    extenddb_core::validation::validate_distinct_key_attributes(&create.key_schema)?;
    extenddb_core::validation::validate_hash_and_range_differ(&create.key_schema)?;
    let names = defined.names()?;
    if !create
        .key_schema
        .iter()
        .all(|ks| names.contains(ks.attribute_name.as_str()))
    {
        return Err(extenddb_core::validation::keys_not_defined(
            &create.key_schema,
            definitions,
        ));
    }
    validate_key_types(&create.key_schema)
}

/// The most HASH, and the most RANGE, elements a created index's key schema
/// may have.
const MAX_KEYS_PER_TYPE: usize = 4;

/// Refuse a key schema whose key types are out of order or over their count,
/// after every rule of [`validate_create_key_schema`] above has passed.
///
/// Measured on DynamoDB in us-east-1 on 2026-12-28, twice per request, on a
/// table name that does not exist: the service walks the elements in order
/// and answers the first fault it meets. A first element that is not HASH
/// answers the first sentence. A HASH after a RANGE answers the precede
/// sentence, a fifth HASH and a fifth RANGE their count sentences. So
/// `[h1 H, r1 R, h2 H, h3 H, h4 H, h5 H]` answers the precede sentence, and
/// `[h1 H, r1..r5 R, h2 H]` the RANGE count sentence.
///
/// # Errors
///
/// `ValidationException` with the sentence for the first fault.
fn validate_key_types(key_schema: &[KeySchemaElement]) -> Result<(), DynamoDbError> {
    const INVALID: &str = "One or more parameter values were invalid: ";
    if key_schema
        .first()
        .is_some_and(|ks| ks.key_type != KeyType::Hash)
    {
        return Err(DynamoDbError::ValidationException(
            "Invalid KeySchema: The first KeySchemaElement is not a HASH key type".to_owned(),
        ));
    }
    let (mut hashes, mut ranges) = (0, 0);
    for ks in key_schema {
        let fault = match ks.key_type {
            KeyType::Hash if ranges > 0 => {
                "All HASH key attributes must precede RANGE key attributes in the KeySchema"
            }
            KeyType::Hash => {
                hashes += 1;
                if hashes <= MAX_KEYS_PER_TYPE {
                    continue;
                }
                "The KeySchema exceeds the maximum allowed number of HASH key attributes"
            }
            KeyType::Range => {
                ranges += 1;
                if ranges <= MAX_KEYS_PER_TYPE {
                    continue;
                }
                "The KeySchema exceeds the maximum allowed number of RANGE key attributes"
            }
        };
        return Err(DynamoDbError::ValidationException(format!(
            "{INVALID}{fault}"
        )));
    }
    Ok(())
}

#[cfg(test)]
#[path = "gsi_create_keys_tests.rs"]
mod tests;
