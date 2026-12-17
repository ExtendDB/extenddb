// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The budget of 100 projected attributes on `UpdateTable`: what a table
//! projects once the index updates of a request apply. The engine checks a
//! GSI `Create` against it, and each store that holds vector indexes checks
//! a vector index `Create` against it after its own checks of that `Create`.

use crate::types::{Projection, SearchSchemaElement, TableDescription, UpdateTableInput};

/// The vector indexes the `Create` actions of `input` add, each as its
/// projection, vector attribute and search schema.
pub fn created_vector_indexes(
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
/// created add. A vector index `Delete` is not subtracted. The one online
/// index limit refuses one beside a `Create`, unless the request also sets a
/// table `ProvisionedThroughput` (see [`super::online_index_limit`]).
#[must_use]
pub fn projected_after_index_updates(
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
    super::projected_non_key_attribute_count(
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
    ) + super::vector_projected_attribute_count(
        table_vector_indexes.chain(created_vector_indexes(input)),
    )
}
