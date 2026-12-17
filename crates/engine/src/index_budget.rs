// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The budget of 100 projected attributes on `UpdateTable`: what a table
//! projects once its index updates apply, and the refusals of a vector index
//! `Create` that come ahead of the budget.

use extenddb_core::types::{
    KeyType, Projection, ScalarAttributeType, SearchSchemaElement, TableDescription,
    UpdateTableInput,
};
use extenddb_storage::error::StorageError;

/// The vector indexes the `Create` actions of `input` add, each as its
/// projection, vector attribute and search schema.
pub(crate) fn created_vector_indexes(
    input: &UpdateTableInput,
) -> impl Iterator<Item = (Option<&Projection>, &str, Option<&[SearchSchemaElement]>)> {
    input
        .vector_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.create.as_ref())
        .map(|c| {
            (
                c.projection.as_ref(),
                c.vector_attribute.attribute_name.as_str(),
                c.search_schema.as_deref(),
            )
        })
}

/// The table's projected attributes once the index updates of `input` apply:
/// the `NonKeyAttributes` of its LSIs, of its GSIs that are not deleted and
/// of the GSIs created, and what its vector indexes and the vector indexes
/// created add. A vector index `Delete` beside a `Create` is refused before
/// this, by the one online index limit.
pub(crate) fn projected_after_index_updates(
    existing: &TableDescription,
    input: &UpdateTableInput,
) -> usize {
    let updates = input
        .global_secondary_index_updates
        .as_deref()
        .unwrap_or_default();
    let deleted = |name: &str| {
        updates
            .iter()
            .filter_map(|u| u.delete.as_ref())
            .any(|d| d.index_name == name)
    };
    let table_vector_indexes = existing.vector_indexes.iter().flatten().map(|v| {
        (
            v.projection.as_ref(),
            v.vector_attribute.attribute_name.as_str(),
            v.search_schema.as_deref(),
        )
    });
    extenddb_core::validation::projected_non_key_attribute_count(
        existing
            .global_secondary_indexes
            .iter()
            .flatten()
            .filter(|g| !deleted(&g.index_name))
            .map(|g| &g.projection)
            .chain(
                existing
                    .local_secondary_indexes
                    .iter()
                    .flatten()
                    .map(|l| &l.projection),
            )
            .chain(
                updates
                    .iter()
                    .filter_map(|u| u.create.as_ref())
                    .map(|c| &c.projection),
            ),
    ) + extenddb_core::validation::vector_projected_attribute_count(
        table_vector_indexes.chain(created_vector_indexes(input)),
    )
}

/// The refusal the stores give a vector index `Create` of `input` on
/// `existing`, in their order: a table that is not `PAY_PER_REQUEST`, a sixth
/// vector index, a vector attribute that is a table key or that a vector
/// index uses with other dimensions, and an index name the table has. The
/// service answers each of them ahead of the budget (measured 2026-12-17), so
/// the handler asks for this before it answers the budget. The stores make
/// these checks under their write lock for every other request.
pub(crate) fn vector_create_refusal(
    input: &UpdateTableInput,
    existing: &TableDescription,
) -> Result<(), StorageError> {
    let creates: Vec<_> = input
        .vector_index_updates
        .iter()
        .flatten()
        .filter_map(|u| u.create.as_ref())
        .collect();
    if creates.is_empty() {
        return Ok(());
    }
    if !crate::gsi_updates::pay_per_request_after(input, existing.billing_mode_summary.as_ref()) {
        return Err(StorageError::Validation(
            extenddb_core::types::VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST.to_owned(),
        ));
    }
    let vector_indexes = existing.vector_indexes.as_deref().unwrap_or_default();
    // The one online index limit has refused a Delete beside a Create.
    if vector_indexes.len() + creates.len() > extenddb_core::types::MAX_VECTOR_INDEXES_PER_TABLE {
        return Err(StorageError::LimitExceeded(
            extenddb_core::types::VECTOR_INDEX_COUNT_LIMIT_UPDATE.to_owned(),
        ));
    }
    for create in creates {
        let attribute = create.vector_attribute.attribute_name.as_str();
        if let Some(key) = existing
            .key_schema
            .iter()
            .find(|k| k.attribute_name == attribute)
        {
            let defined = existing
                .attribute_definitions
                .iter()
                .find(|d| d.attribute_name == attribute);
            let attribute_type = match defined.map(|d| d.attribute_type) {
                Some(ScalarAttributeType::N) => "N",
                Some(ScalarAttributeType::B) => "B",
                Some(ScalarAttributeType::S) | None => "S",
            };
            let key_type = match key.key_type {
                KeyType::Hash => "HASH",
                KeyType::Range => "RANGE",
            };
            return Err(StorageError::Validation(
                extenddb_core::types::vector_attribute_redefines_key(
                    attribute,
                    attribute_type,
                    key_type,
                    create.dimensions,
                ),
            ));
        }
        if let Some(other) = vector_indexes.iter().find(|v| {
            v.vector_attribute.attribute_name == attribute && v.dimensions != create.dimensions
        }) {
            return Err(StorageError::Validation(
                extenddb_core::types::vector_attribute_redefines_vector(
                    attribute,
                    other.dimensions,
                    create.dimensions,
                ),
            ));
        }
        let gsis = existing.global_secondary_indexes.iter().flatten();
        let lsis = existing.local_secondary_indexes.iter().flatten();
        let taken = gsis
            .map(|g| g.index_name.as_str())
            .chain(lsis.map(|l| l.index_name.as_str()))
            .chain(vector_indexes.iter().map(|v| v.index_name.as_str()))
            .any(|name| name == create.index_name);
        if taken {
            return Err(StorageError::IndexAlreadyExists(create.index_name.clone()));
        }
    }
    Ok(())
}
