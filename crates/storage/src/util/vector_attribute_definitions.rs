// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The attribute definitions a table holds after an `UpdateTable` that changes
//! its secondary or vector indexes.

use std::collections::BTreeSet;

use extenddb_core::types::{AttributeDefinition, KeySchemaElement, SearchSchemaElement};

use super::merge_attribute_definitions;

/// The attribute definitions a table should hold after an `UpdateTable` that
/// carries `GlobalSecondaryIndexUpdates` or `VectorIndexUpdates`.
///
/// The rule [`effective_attribute_definitions`](super::effective_attribute_definitions)
/// describes, with one more kind of reference: an attribute that a surviving
/// vector index names in its `SearchSchema` is in use, so its definition is
/// kept. The stored definitions are merged with the request's and the merged
/// set is pruned to the attributes named by the table key schema, by a
/// surviving secondary index key schema, or by a surviving vector index search
/// schema. For an attribute that no new search schema names, a conflicting
/// type keeps the stored one. When a new search schema names an attribute the
/// table already defines with another type, the service refuses the request
/// with a `ValidationException`; this function does not check that case and
/// keeps the stored type.
///
/// Measured in us-east-1 on 2026-12-16, each request on two tables, against a
/// table with `AttributeDefinitions` `pk` S, `Price` N, `zone` S and `Country`
/// S, a GSI keyed on `zone`, and a vector index whose `SearchSchema` names
/// `Country` and `Price`. An `UpdateTable` creating a second vector index:
///
/// - with definitions `yy` S and `Bb` N, both in the new index's search
///   schema, answers and then describes all six definitions;
/// - with `yy` S and `qq` S, where only `yy` is in the new search schema,
///   keeps `yy` and drops `qq`;
/// - with `qq` S alone and no search schema, changes nothing;
/// - with `Country` S, already stored with that type, changes nothing;
/// - with `pk` N, the table key stored as S, is accepted and `pk` stays S.
///
/// Deleting the second index then drops `yy` and `Bb`, already in the delete
/// answer, and keeps the definitions the first index and the GSI name.
///
/// A GSI create or delete on a table with a vector index keeps the definitions
/// that index's search schema names: after a vector index create stored `yy`,
/// a GSI create on `g2` described `Country`, `Price`, `g2`, `pk`, `yy` and
/// `zone`.
///
/// `surviving_index_key_schemas` and `surviving_search_schemas` must describe
/// the indexes that exist after the update: an index being created is
/// included, an index being deleted is not.
#[must_use]
pub fn effective_attribute_definitions_with_vector_indexes(
    stored: &[AttributeDefinition],
    requested: &[AttributeDefinition],
    table_key_schema: &[KeySchemaElement],
    surviving_index_key_schemas: &[Vec<KeySchemaElement>],
    surviving_search_schemas: &[Vec<SearchSchemaElement>],
) -> Vec<AttributeDefinition> {
    let mut referenced: BTreeSet<&str> = table_key_schema
        .iter()
        .map(|ks| ks.attribute_name.as_str())
        .collect();
    for ks in surviving_index_key_schemas {
        referenced.extend(ks.iter().map(|k| k.attribute_name.as_str()));
    }
    for schema in surviving_search_schemas {
        referenced.extend(schema.iter().map(|e| e.attribute_name.as_str()));
    }
    merge_attribute_definitions(stored, requested)
        .into_iter()
        .filter(|def| referenced.contains(def.attribute_name.as_str()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::types::{KeyType, ScalarAttributeType, SearchSchemaElementType};

    fn ad(name: &str, attribute_type: ScalarAttributeType) -> AttributeDefinition {
        AttributeDefinition {
            attribute_name: name.to_owned(),
            attribute_type,
        }
    }

    fn hash(name: &str) -> Vec<KeySchemaElement> {
        vec![KeySchemaElement {
            attribute_name: name.to_owned(),
            key_type: KeyType::Hash,
        }]
    }

    fn search(names: &[&str]) -> Vec<SearchSchemaElement> {
        names
            .iter()
            .enumerate()
            .map(|(i, name)| SearchSchemaElement {
                attribute_name: (*name).to_owned(),
                element_type: if i == 0 {
                    SearchSchemaElementType::Hash
                } else {
                    SearchSchemaElementType::InlineFilter
                },
            })
            .collect()
    }

    fn names(defs: &[AttributeDefinition]) -> Vec<(&str, ScalarAttributeType)> {
        let mut out: Vec<_> = defs
            .iter()
            .map(|d| (d.attribute_name.as_str(), d.attribute_type))
            .collect();
        out.sort_by(|a, b| a.0.cmp(b.0));
        out
    }

    fn stored() -> Vec<AttributeDefinition> {
        use ScalarAttributeType::{N, S};
        vec![ad("pk", S), ad("Price", N), ad("zone", S), ad("Country", S)]
    }

    #[test]
    fn new_definitions_named_by_the_new_search_schema_are_added() {
        use ScalarAttributeType::{N, S};
        let effective = effective_attribute_definitions_with_vector_indexes(
            &stored(),
            &[ad("yy", S), ad("Bb", N)],
            &hash("pk"),
            &[hash("zone")],
            &[search(&["Country", "Price"]), search(&["yy", "Bb"])],
        );
        assert_eq!(
            names(&effective),
            vec![
                ("Bb", N),
                ("Country", S),
                ("Price", N),
                ("pk", S),
                ("yy", S),
                ("zone", S)
            ]
        );
    }

    #[test]
    fn a_definition_no_index_names_is_dropped() {
        use ScalarAttributeType::S;
        let effective = effective_attribute_definitions_with_vector_indexes(
            &stored(),
            &[ad("yy", S), ad("qq", S)],
            &hash("pk"),
            &[hash("zone")],
            &[search(&["Country", "Price"]), search(&["yy"])],
        );
        let mut expected = stored();
        expected.push(ad("yy", S));
        assert_eq!(effective, expected);
    }

    #[test]
    fn a_redeclared_type_keeps_the_stored_one() {
        use ScalarAttributeType::N;
        let effective = effective_attribute_definitions_with_vector_indexes(
            &stored(),
            &[ad("pk", N), ad("Country", N)],
            &hash("pk"),
            &[hash("zone")],
            &[search(&["Country", "Price"]), Vec::new()],
        );
        assert_eq!(effective, stored());
    }

    #[test]
    fn a_deleted_vector_index_takes_only_its_own_definitions() {
        use ScalarAttributeType::{N, S};
        let mut with_new = stored();
        with_new.push(ad("yy", S));
        with_new.push(ad("Bb", N));
        let effective = effective_attribute_definitions_with_vector_indexes(
            &with_new,
            &[],
            &hash("pk"),
            &[hash("zone")],
            &[search(&["Country", "Price"])],
        );
        assert_eq!(effective, stored());
    }

    #[test]
    fn a_gsi_create_keeps_what_a_vector_index_names() {
        use ScalarAttributeType::S;
        let mut with_yy = stored();
        with_yy.push(ad("yy", S));
        let effective = effective_attribute_definitions_with_vector_indexes(
            &with_yy,
            &[ad("g2", S)],
            &hash("pk"),
            &[hash("zone"), hash("g2")],
            &[search(&["Country", "Price"]), search(&["yy"])],
        );
        let mut expected = with_yy;
        expected.push(ad("g2", S));
        assert_eq!(effective, expected);
    }
}
