// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Checks that a key schema's attributes are defined in `AttributeDefinitions`,
//! shared by `CreateTable`, an `UpdateTable` GSI `Create` and a restore.
//!
//! The service's rules, measured on 2026-10-25, 2026-10-26 and 2026-11-25
//! (us-east-1), in the order the service checks them:
//!
//! 1. A key schema with more keys than there are definitions answers
//!    `Invalid KeySchema: Some index key attribute have no definition`.
//! 2. A key schema whose HASH and RANGE elements name one attribute, in
//!    either order, answers `Both the Hash Key and the Range Key element in
//!    the KeySchema have the same name`.
//! 3. A name defined twice answers `Attribute Name is duplicated: <name>`,
//!    naming the name whose second definition comes first in the list.
//! 4. A key with no definition answers `Some index key attributes are not
//!    defined in AttributeDefinitions`, listing every key of the schema and
//!    every definition, each list in the order of [`listed`].
//!
//! An `UpdateTable` GSI `Create` runs the four in that order. `CreateTable`
//! runs the first three on the table's key schema in
//! `validate_create_table_definition`, after the tag key check and the
//! keySchema length and before the key schema shape checks, with rule 2 only
//! outside the multi-part table key preview. After every shape check it runs rule 4 on the
//! table's key schema, then rules 1 and 4 on each LSI's and each GSI's in turn.
//! The service checks each index's definitions before that index's shape
//! (measured 2026-11-25), so a request with both faults in one index gets the
//! shape sentence here. A restore runs `CreateTable`'s checks without rules 1,
//! 2 on an index key schema and 3, which earlier releases did not apply
//! (`validate_recorded_table`).
//!
//! A key schema that names one attribute in two elements, other than a HASH
//! and RANGE pair, gets `The KeySchema contains multiple key attributes with
//! the same name` (`key_attribute_names.rs`, #1509) after rule 1 of a table
//! or GSI key schema and before rule 4. `CreateTable` runs rule 2 on each
//! index key schema too. An LSI's rule answers ahead of the GSI key schema faults. A GSI's rule
//! answers after the faults of the LSIs, the duplicate LSI names, the GSI
//! billing checks of the GSIs up to it, and rule 1. An LSI's rule answers after the table's
//! key definitions, the LSI count and the table's range key check. Each
//! answers after rules 1 and 4 and the projection of the earlier indexes of
//! its list (measured 2026-12-24). On an `UpdateTable` GSI `Create` it also comes before rule
//! 3 (measured 2026-11-25 and 2026-12-13).

use std::collections::HashSet;

use super::{TOO_FEW_DEFINITIONS, validate_index_key_definitions};
use crate::error::DynamoDbError;
use crate::map_order::hash_map_order;
use crate::types::{AttributeDefinition, CreateTableInput, KeySchemaElement};

/// Rule 1: refuse a key schema with more keys than `defs` has entries.
///
/// # Errors
///
/// `ValidationException` `Invalid KeySchema: Some index key attribute have no
/// definition`.
pub fn validate_definition_count(
    key_schema: &[KeySchemaElement],
    defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    if defs.len() < key_schema.len() {
        return Err(DynamoDbError::ValidationException(
            TOO_FEW_DEFINITIONS.to_owned(),
        ));
    }
    Ok(())
}

/// Rule 2: refuse a two-element key schema whose HASH and RANGE elements name
/// one attribute, in either order.
///
/// # Errors
///
/// `ValidationException` `Both the Hash Key and the Range Key element in the
/// KeySchema have the same name`.
pub fn validate_hash_and_range_differ(
    key_schema: &[KeySchemaElement],
) -> Result<(), DynamoDbError> {
    if let [first, second] = key_schema
        && first.key_type != second.key_type
        && first.attribute_name == second.attribute_name
    {
        return Err(DynamoDbError::ValidationException(
            "Both the Hash Key and the Range Key element in the KeySchema have the same name"
                .to_owned(),
        ));
    }
    Ok(())
}

/// Rule 3: refuse a name defined twice in `defs`.
///
/// # Errors
///
/// `ValidationException` `Attribute Name is duplicated: <name>`.
pub fn validate_unique_attribute_definitions(
    defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    let mut seen = HashSet::with_capacity(defs.len());
    for def in defs {
        if !seen.insert(def.attribute_name.as_str()) {
            return Err(DynamoDbError::ValidationException(format!(
                "Attribute Name is duplicated: {}",
                def.attribute_name
            )));
        }
    }
    Ok(())
}

/// Rule 4: refuse a key schema with a key that has no definition in `defs`.
///
/// # Errors
///
/// `ValidationException` `Some index key attributes are not defined in
/// AttributeDefinitions`, with every key and every definition.
pub fn validate_keys_defined(
    key_schema: &[KeySchemaElement],
    defs: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    if key_schema
        .iter()
        .all(|k| defs.iter().any(|d| d.attribute_name == k.attribute_name))
    {
        return Ok(());
    }
    Err(keys_not_defined(key_schema, defs))
}

/// Rule 4's `ValidationException` for `key_schema` and `defs`, for a caller
/// that found the key with no definition itself.
#[must_use]
pub fn keys_not_defined(
    key_schema: &[KeySchemaElement],
    defs: &[AttributeDefinition],
) -> DynamoDbError {
    let keys = listed(key_schema.iter().map(|k| k.attribute_name.as_str()));
    let names = listed(defs.iter().map(|d| d.attribute_name.as_str()));
    DynamoDbError::ValidationException(format!(
        "One or more parameter values were invalid: Some index key attributes are not defined in \
         AttributeDefinitions. Keys: [{}], AttributeDefinitions: [{}]",
        keys.join(", "),
        names.join(", ")
    ))
}

/// The order in which the service lists the names of a key schema or of
/// `AttributeDefinitions`: the iteration order of a `java.util.HashMap` sized
/// for the list up front, into which the names go in request order, as
/// [`hash_map_order`] gives it (measured 2026-11-25, with lists of up to 21
/// names and up to ten names in one bucket). A name is listed each time it
/// appears. No measured answer lists a name twice: the service refuses a key
/// schema that names one attribute twice, and a name defined twice, with
/// their own sentences first (measured 2026-11-25 and 2026-12-13). Here a
/// `CreateTable` index whose HASH and RANGE elements name one undefined
/// attribute still reaches the listing (#1073).
///
/// Not modelled by [`hash_map_order`]: a bucket that holds eight or more
/// names and takes another while the table has 64 or more buckets. `HashMap`
/// turns that bucket into a tree, which it iterates in another order. A list
/// of 13 names with ten in one bucket reaches it. The measured list of 12
/// names with ten in one bucket does not, as the table for 12 names starts
/// with 16 buckets and the one for 13 with 32 (measured 2026-11-25).
fn listed<'a>(names: impl Iterator<Item = &'a str>) -> Vec<&'a str> {
    hash_map_order(names.map(|name| (name, ())))
        .into_iter()
        .map(|(name, ())| name)
        .collect()
}

/// Rules 1 and 4 of `key_definitions.rs`, then a null `ProjectionType`, then
/// the projection, of each index of `list` given in order from its first,
/// such as each index that the service checks before an index whose HASH and
/// RANGE elements name one attribute. A `recorded` table skips rule 1.
pub(super) fn validate_earlier_indexes<'a>(
    input: &CreateTableInput,
    list: super::IndexList,
    null_projections: &[super::NullProjectionType],
    recorded: bool,
    earlier: impl Iterator<Item = (&'a Vec<KeySchemaElement>, &'a crate::types::Projection)>,
) -> Result<(), DynamoDbError> {
    for (position, (key_schema, projection)) in earlier.enumerate() {
        validate_index_key_definitions(key_schema, &input.attribute_definitions, recorded)?;
        super::null_fault(null_projections, list, position)?;
        super::check_projection(projection)?;
    }
    Ok(())
}

/// The duplicate index name among the LSIs, which the service answers ahead
/// of a GSI whose HASH and RANGE elements name one attribute (measured
/// 2026-12-24). A GSI name repeated elsewhere answers after that GSI.
pub(super) fn validate_unique_lsi_names(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    let lsis = input.local_secondary_indexes.as_deref().unwrap_or_default();
    let mut names = std::collections::HashSet::with_capacity(lsis.len());
    match lsis.iter().find(|lsi| !names.insert(&lsi.index_name)) {
        Some(lsi) => Err(DynamoDbError::ValidationException(format!(
            "One or more parameter values were invalid: Duplicate index name: {}",
            lsi.index_name
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{KeyType, ScalarAttributeType};

    fn defs(names: &[&str]) -> Vec<AttributeDefinition> {
        names
            .iter()
            .map(|n| AttributeDefinition {
                attribute_name: (*n).to_owned(),
                attribute_type: ScalarAttributeType::S,
            })
            .collect()
    }

    fn ks(hash: &str, range: Option<&str>) -> Vec<KeySchemaElement> {
        let mut k = vec![KeySchemaElement {
            attribute_name: hash.to_owned(),
            key_type: KeyType::Hash,
        }];
        if let Some(r) = range {
            k.push(KeySchemaElement {
                attribute_name: r.to_owned(),
                key_type: KeyType::Range,
            });
        }
        k
    }

    fn message(r: Result<(), DynamoDbError>) -> String {
        match r {
            Err(DynamoDbError::ValidationException(m)) => m,
            other => panic!("expected a ValidationException, got {other:?}"),
        }
    }

    #[test]
    fn the_first_repeated_name_is_named() {
        for (names, repeated) in [
            (&["b", "a", "b", "a"][..], "b"),
            (&["a", "b", "b", "a"][..], "b"),
            (&["a", "b", "a", "b"][..], "a"),
        ] {
            assert_eq!(
                message(validate_unique_attribute_definitions(&defs(names))),
                format!("Attribute Name is duplicated: {repeated}"),
                "{names:?}"
            );
        }
        assert!(validate_unique_attribute_definitions(&defs(&["a", "b"])).is_ok());
    }

    #[test]
    fn fewer_definitions_than_keys_is_the_key_schema_sentence() {
        for (schema, names) in [(ks("g", Some("r")), &["pk"][..]), (ks("g", None), &[][..])] {
            assert_eq!(
                message(validate_definition_count(&schema, &defs(names))),
                "Invalid KeySchema: Some index key attribute have no definition"
            );
        }
        assert!(validate_definition_count(&ks("g", Some("r")), &defs(&["pk", "x"])).is_ok());
    }

    /// A HASH and a RANGE on one name, in either order (measured 2026-11-25).
    /// Two elements of one key type on one name get another sentence on the
    /// service, which this rule does not give.
    #[test]
    fn a_hash_and_a_range_on_one_name_is_refused() {
        let mut reversed = ks("g", Some("g"));
        reversed.reverse();
        for schema in [ks("g", Some("g")), reversed] {
            assert_eq!(
                message(validate_hash_and_range_differ(&schema)),
                "Both the Hash Key and the Range Key element in the KeySchema have the same name"
            );
        }
        let mut two_hash = ks("g", Some("g"));
        two_hash[1].key_type = KeyType::Hash;
        assert!(validate_hash_and_range_differ(&two_hash).is_ok());
        assert!(validate_hash_and_range_differ(&ks("g", Some("r"))).is_ok());
        assert!(validate_hash_and_range_differ(&ks("g", None)).is_ok());
    }

    /// The lists of measured answers (2026-10-25 and 2026-11-25).
    #[test]
    fn a_missing_key_lists_every_key_and_every_definition_in_the_service_order() {
        for (schema, names, expected) in [
            (
                ks("g", Some("r")),
                &["pk", "g"][..],
                "Keys: [r, g], AttributeDefinitions: [pk, g]",
            ),
            (
                ks("g", Some("r")),
                &["pk", "z"][..],
                "Keys: [r, g], AttributeDefinitions: [z, pk]",
            ),
            (
                ks("pk", Some("sk")),
                &["pk", "x"][..],
                "Keys: [sk, pk], AttributeDefinitions: [x, pk]",
            ),
        ] {
            assert_eq!(
                message(validate_keys_defined(&schema, &defs(names))),
                format!(
                    "One or more parameter values were invalid: Some index key attributes are \
                     not defined in AttributeDefinitions. {expected}"
                )
            );
        }
        assert!(validate_keys_defined(&ks("g", Some("r")), &defs(&["r", "g"])).is_ok());
    }

    /// Request order in, the service's order out (measured 2026-11-25). The
    /// `kaaa` lists put nine and eight names in one bucket of a 16-bucket
    /// table: the ninth makes the table double, the eighth does not. The lists
    /// of 20 and 21 names start at 32 buckets, and the ninth name in one
    /// bucket makes the table double. The list of 12 names starts at 16
    /// buckets, and its ten names in one bucket make it double twice.
    #[test]
    fn lists_follow_the_measured_order() {
        for (request, service) in [
            (
                "alpha beta gamma delta epsilon zeta eta theta",
                "epsilon zeta eta alpha delta theta beta gamma",
            ),
            ("Zed apple Mango kiwi Ünï", "Zed Mango apple kiwi Ünï"),
            ("pk id userId createdAt", "createdAt pk id userId"),
            ("gsiPk gsiSk", "gsiSk gsiPk"),
            ("pk sk g", "sk pk g"),
            ("pk g h", "h pk g"),
            ("pk n b", "n b pk"),
            (
                "kaaa kaaq kabb kabr kacc kacs kadd kadt kaee",
                "kaaa kabb kacc kadd kaee kaaq kabr kacs kadt",
            ),
            (
                "kaaa kaaq kabb kabr kacc kacs kadd kadt",
                "kaaa kaaq kabb kabr kacc kacs kadd kadt",
            ),
            (
                "qaav qacx qaez qala qanc qape qarg qati qavk h00 h01 h02 h03 h04 h05 h06 h07 h09 \
                 h10 h11",
                "h10 h11 h01 h00 h03 h02 h05 h04 h07 h06 h09 qaav qacx qaez qala qanc qape qarg \
                 qati qavk",
            ),
            (
                "qaav qacx qaez qala qanc qape qarg qati qavk h00 h01 h02 h03 h04 h05 h06 h07 h09 \
                 h10 h11 h12",
                "h10 h12 h11 h01 h00 h03 h02 h05 h04 h07 h06 h09 qaav qacx qaez qala qanc qape \
                 qarg qati qavk",
            ),
            (
                "zbaa zbcc zbee zbgg zbii zbkk zbmm zboo zbqq m00 m01 m02 m03 m05 m06 m07 m08 m09 \
                 m10 m11",
                "m11 m10 m00 m02 m01 zbaa zbcc zbee zbgg zbii zbkk zbmm zboo zbqq m03 m06 m05 m08 \
                 m07 m09",
            ),
            (
                "zbaa zbcc zbee zbgg zbii zbkk zbmm zboo zbqq m00 m01 m02 m03 m05 m06 m07 m08 m09 \
                 m10 m11 m12",
                "m11 m10 m12 m00 m02 m01 zbaa zbcc zbee zbgg zbii zbkk zbmm zboo zbqq m03 m06 m05 \
                 m08 m07 m09",
            ),
            (
                "qaav qacx qaez qala qanc qape qarg qati qavk h08 h00 h01",
                "h01 h00 qaav qacx qaez qala qanc qape qarg qati qavk h08",
            ),
        ] {
            let names: Vec<&str> = request.split(' ').collect();
            assert_eq!(listed(names.into_iter()).join(" "), service, "{request}");
        }
    }
}
