// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The UTF-8 byte bound of a `CreateTable` key attribute name.
//!
//! `DynamoDB` refuses a `CreateTable` whose table, local secondary index or
//! global secondary index key schema, or whose vector index `SearchSchema`
//! (`HASH` or `INLINE_FILTER`), names an attribute of more than 255 UTF-8
//! bytes, with `ValidationException` [`KEY_ATTRIBUTE_NAME_TOO_LONG`]. A name
//! of 255 characters or fewer reaches this bound: 128 U+00E9 (256 bytes),
//! 86 U+20AC, 64 U+1F600, and 254 `a` then U+00E9 are refused, and 127
//! U+00E9 then `a` (255 bytes) passes. A name of more than 255 characters
//! gets the length clauses of `validate_key_attribute_name_lengths` instead,
//! which come first. A name in `AttributeDefinitions` that no key schema or
//! search schema names is not held to this bound. The service answers the
//! bound before it finds that a table of the same name exists (measured in
//! us-east-1 on 2026-12-16, each request twice).
//!
//! The checks here run inside `validate_create_table_definition`, which the
//! handler calls before storage, at these points of its order:
//!
//! - First, when any such name is present: the vector index member
//!   constraints, then an attribute defined twice in `AttributeDefinitions`,
//!   which the service answers with `Attribute Name is duplicated: <name>`
//!   after the member constraints on the length of the table and index key
//!   schemas and before the other key schema checks. ExtendDB does not
//!   refuse a repeated definition without such a name.
//! - `validate_table_key_names`, right after the table's key schema
//!   shape and before every index check: a table key with no definition,
//!   then, without an index list or a vector index, more definitions than
//!   key attributes, then the table's names. An empty index key schema, a
//!   member constraint, is left to the index checks.
//! - When the table's names are within the bound, the turn of the first
//!   index that names an attribute over it (`request_at_index_turn`). The
//!   service takes the local secondary indexes, then the global ones, then
//!   the vector indexes, each in request order, and checks each in turn. The
//!   definition checks run on the request cut at that index, then the bound
//!   answers. Before it come the faults of the indexes before that one
//!   (among them a name that an earlier one of them repeats, each in its
//!   turn before its projection), the count of local secondary indexes, an
//!   empty local secondary index list, and the index's own key schema shape,
//!   key definitions and throughput.
//!   After it come the index's own projection, a local secondary index hash
//!   key alone or one that differs from the table's, every fault of a later
//!   index, the count of GSIs, a name that the index or a later one repeats
//!   (a repeated name among the indexes before it comes first), the count of
//!   projected attributes in all indexes, a definition no key uses, the
//!   vector attribute conflict, the stream and the warm throughput.
//! - `validate_search_schema_names`, at a vector index's turn after that
//!   index's own shape: each `SearchSchema` element in turn, an element with
//!   no definition and then its name. The other vector index checks come
//!   after it.
//!
//! Within the indexes before that one, ExtendDB checks each rule across
//! those indexes before the next rule, as it does for every request, so
//! which of two earlier faults answers first is as before this check. The
//! exception is a repeated name and the projections, which
//! [`validate_indexes_before_turn`] checks index by index.
//!
//! Only `CreateTable` runs these checks, so a backup of a table that an
//! earlier release created with such a name still restores, and
//! `ImportTable` is unchanged.

use std::collections::HashSet;

use super::vector_members::validate_vector_index_member_constraints;
use super::{
    check_projection, duplicate_index_name, validate_keys_defined, validate_table_key_definitions,
};
use crate::error::{DynamoDbError, ErrorMessageKey, error_message};
use crate::types::{
    AttributeDefinition, CreateTableInput, KeySchemaElement, KeyType, LsiInput, Projection,
    ProjectionType, VECTOR_SEARCH_SCHEMA_UNDECLARED, VectorIndexSpecification,
};

/// The most UTF-8 bytes a key attribute name may have.
pub const MAX_KEY_ATTRIBUTE_NAME_BYTES: usize = 255;

/// The sentence `DynamoDB` answers for a key attribute name of more than
/// [`MAX_KEY_ATTRIBUTE_NAME_BYTES`] UTF-8 bytes. It carries no `One or more
/// parameter values were invalid:` prefix.
pub const KEY_ATTRIBUTE_NAME_TOO_LONG: &str =
    "Attribute name size has exceeded the maximum size (in utf-8 bytes) of 255";

fn over(name: &str) -> bool {
    name.len() > MAX_KEY_ATTRIBUTE_NAME_BYTES
}

fn over_bound(schema: &[KeySchemaElement]) -> bool {
    schema.iter().any(|key| over(&key.attribute_name))
}

fn search_schema_over_bound(index: &VectorIndexSpecification) -> bool {
    index
        .search_schema
        .iter()
        .flatten()
        .any(|element| over(&element.attribute_name))
}

fn refusal() -> Result<(), DynamoDbError> {
    Err(DynamoDbError::ValidationException(
        KEY_ATTRIBUTE_NAME_TOO_LONG.to_owned(),
    ))
}

fn any_name_over_bound(input: &CreateTableInput) -> bool {
    over_bound(&input.key_schema)
        || input
            .local_secondary_indexes
            .iter()
            .flatten()
            .any(|lsi| over_bound(&lsi.key_schema))
        || input
            .global_secondary_indexes
            .iter()
            .flatten()
            .any(|gsi| over_bound(&gsi.key_schema))
        || input
            .vector_indexes
            .iter()
            .flatten()
            .any(search_schema_over_bound)
}

/// Whether a local or global secondary index has an empty key schema, a
/// member constraint the service answers before the bound and before a
/// repeated definition (measured 2026-12-16 for a GSI). The index key schema
/// checks that follow answer it.
fn an_index_key_schema_is_empty(input: &CreateTableInput) -> bool {
    let lsis = input.local_secondary_indexes.iter().flatten();
    let gsis = input.global_secondary_indexes.iter().flatten();
    lsis.map(|lsi| &lsi.key_schema)
        .chain(gsis.map(|gsi| &gsi.key_schema))
        .any(Vec::is_empty)
}

/// When a key schema or search schema names an attribute over the bound:
/// the vector index member constraints, then, when the table key schema has
/// one or two elements and no index key schema is empty, an attribute defined
/// twice, named at its second definition. A request without such a name
/// passes unchanged.
///
/// # Errors
///
/// `ValidationException` from the vector member constraints, or `Attribute
/// Name is duplicated: <name>`.
pub(super) fn validate_before_definitions(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    if !any_name_over_bound(input) {
        return Ok(());
    }
    validate_vector_index_member_constraints(input)?;
    // The member constraints on the length of the table key schema and of a
    // GSI key schema answer before a repeated definition (measured
    // 2026-12-16); they keep their place in the checks that follow.
    if !(1..=2).contains(&input.key_schema.len()) || an_index_key_schema_is_empty(input) {
        return Ok(());
    }
    let mut seen = HashSet::with_capacity(input.attribute_definitions.len());
    for definition in &input.attribute_definitions {
        if !seen.insert(definition.attribute_name.as_str()) {
            return Err(DynamoDbError::ValidationException(format!(
                "Attribute Name is duplicated: {}",
                definition.attribute_name
            )));
        }
    }
    Ok(())
}

/// Refuse a table key attribute name over the bound, after a table key with
/// no definition and, when the request has no index list (an empty one
/// counts, an empty `VectorIndexes` list too), more attribute definitions
/// than table key attribute names (measured 2026-12-16, and 2026-12-18 for
/// an empty `VectorIndexes` list). A request with an empty index key schema
/// passes, for the index checks to answer. The definitions are distinct here:
/// [`validate_before_definitions`] refused a repeated one.
///
/// # Errors
///
/// `ValidationException` for the first failed check.
pub(super) fn validate_table_key_names(input: &CreateTableInput) -> Result<(), DynamoDbError> {
    if !over_bound(&input.key_schema) || an_index_key_schema_is_empty(input) {
        return Ok(());
    }
    validate_table_key_definitions(input)?;
    if input.local_secondary_indexes.is_none()
        && input.global_secondary_indexes.is_none()
        && input.vector_indexes.is_none()
    {
        let keys: HashSet<&str> = input
            .key_schema
            .iter()
            .map(|key| key.attribute_name.as_str())
            .collect();
        if input.attribute_definitions.len() > keys.len() {
            return Err(DynamoDbError::ValidationException(error_message(
                ErrorMessageKey::AttrDefNotInKey,
                &[&input.table_name],
            )));
        }
    }
    refusal()
}

/// The kind of index whose turn the bound answers in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum IndexTurn {
    Local,
    Global,
    Vector,
}

/// A request cut at the turn of the first index, in the order the service
/// takes them, whose key schema or search schema names an attribute over the
/// bound.
pub(super) struct RequestAtTurn {
    /// The checks of `validate_create_table_definition` run on this request
    /// in [`IndexTurn`] mode, then the bound answers.
    pub(super) input: CreateTableInput,
    pub(super) turn: IndexTurn,
    /// The position of that index among the indexes of its kind.
    pub(super) index: usize,
    /// The key attribute names of a local secondary index as sent, which
    /// [`lsi_keys_at_turn`] may replace in `input`.
    keys: Vec<String>,
}

/// Where the first name over the bound is when the table's own names are
/// within it: the local secondary indexes first, then the global ones, then
/// the vector indexes, each in request order. `None` without such a name, and
/// when a local or global secondary index key schema is empty, a member
/// constraint the index checks answer first.
fn first_index_over_bound(input: &CreateTableInput) -> Option<(IndexTurn, usize)> {
    if an_index_key_schema_is_empty(input) {
        return None;
    }
    let lsis = input.local_secondary_indexes.as_deref().unwrap_or_default();
    let gsis = input
        .global_secondary_indexes
        .as_deref()
        .unwrap_or_default();
    let vis = input.vector_indexes.as_deref().unwrap_or_default();
    lsis.iter()
        .position(|lsi| over_bound(&lsi.key_schema))
        .map(|k| (IndexTurn::Local, k))
        .or_else(|| {
            gsis.iter()
                .position(|gsi| over_bound(&gsi.key_schema))
                .map(|k| (IndexTurn::Global, k))
        })
        .or_else(|| {
            vis.iter()
                .position(search_schema_over_bound)
                .map(|k| (IndexTurn::Vector, k))
        })
}

/// The projection of the index whose turn it is, without the faults the
/// service answers after the bound: `INCLUDE` without `NonKeyAttributes`
/// becomes `ALL`, and `KEYS_ONLY` or `ALL` with them becomes `INCLUDE`, so
/// the count of projected attributes stands.
fn projection_at_turn(projection: &Projection) -> Projection {
    if check_projection(projection).is_ok() {
        return projection.clone();
    }
    match projection.projection_type {
        ProjectionType::Include => Projection {
            projection_type: ProjectionType::All,
            non_key_attributes: None,
        },
        ProjectionType::KeysOnly | ProjectionType::All => Projection {
            projection_type: ProjectionType::Include,
            non_key_attributes: projection.non_key_attributes.clone(),
        },
    }
}

/// The key schema of a local secondary index at its turn, without the faults
/// the service answers after the bound: a hash key alone, or a hash key that
/// differs from the table's, becomes the table's hash key and a range key:
/// the index's own, or the table's when the index has none or its range key
/// is the table's hash key (measured 2026-12-16). A schema of more than two
/// elements, or whose first element is not `HASH`, is kept: the service
/// answers those before the bound.
fn lsi_keys_at_turn(
    table: &[KeySchemaElement],
    keys: &[KeySchemaElement],
) -> Vec<KeySchemaElement> {
    let table_hash = &table[0].attribute_name;
    let table_range = table
        .iter()
        .find(|k| k.key_type == KeyType::Range)
        .map(|k| &k.attribute_name);
    let range = match keys {
        [hash] if hash.key_type == KeyType::Hash => table_range,
        [hash, range]
            if hash.key_type == KeyType::Hash
                && range.key_type == KeyType::Range
                && hash.attribute_name != *table_hash =>
        {
            if range.attribute_name == *table_hash {
                table_range
            } else {
                Some(&range.attribute_name)
            }
        }
        _ => None,
    };
    match range {
        Some(range) if range != table_hash => vec![
            KeySchemaElement {
                attribute_name: table_hash.clone(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: range.clone(),
                key_type: KeyType::Range,
            },
        ],
        _ => keys.to_vec(),
    }
}

/// `input` without its local, global and vector indexes.
fn without_indexes(input: &CreateTableInput) -> CreateTableInput {
    CreateTableInput {
        table_name: input.table_name.clone(),
        key_schema: input.key_schema.clone(),
        attribute_definitions: input.attribute_definitions.clone(),
        billing_mode: input.billing_mode,
        table_throughput_mode: input.table_throughput_mode,
        provisioned_throughput: input.provisioned_throughput.clone(),
        global_secondary_indexes: None,
        local_secondary_indexes: None,
        vector_indexes: None,
        stream_specification: input.stream_specification.clone(),
        sse_specification: input.sse_specification.clone(),
        tags: input.tags.clone(),
        deletion_protection_enabled: input.deletion_protection_enabled,
        table_class: input.table_class.clone(),
        on_demand_throughput: input.on_demand_throughput.clone(),
        warm_throughput: input.warm_throughput,
    }
}

/// The request as far as the turn of the first index that names an attribute
/// over the bound, when the table's names are within it (measured in
/// us-east-1 on 2026-12-16, each request twice). The service takes the local
/// secondary indexes, then the global ones, then the vector indexes, and
/// checks each index in turn. The cut request keeps:
///
/// - the indexes before that one, as sent;
/// - that index, with its projection fault set aside and, for a local
///   secondary index, a hash key alone or one that differs from the table's
///   (`projection_at_turn`, `lsi_keys_at_turn`): the service answers the
///   bound first;
/// - for a local secondary index, each later local secondary index as a copy
///   of that one's key schema with a `KEYS_ONLY` projection, so the count of
///   local secondary indexes, which the service checks before any index,
///   stands.
///
/// It drops the later global and vector indexes. The cost is one copy of the
/// request up to that index.
pub(super) fn request_at_index_turn(input: &CreateTableInput) -> Option<RequestAtTurn> {
    let (turn, k) = first_index_over_bound(input)?;
    let mut at = without_indexes(input);
    let mut keys = Vec::new();
    match turn {
        IndexTurn::Local => {
            let lsis = input.local_secondary_indexes.as_deref().unwrap_or_default();
            let index = &lsis[k];
            keys = index
                .key_schema
                .iter()
                .map(|key| key.attribute_name.clone())
                .collect();
            let key_schema = lsi_keys_at_turn(&input.key_schema, &index.key_schema);
            let mut cut = lsis[..k].to_vec();
            cut.push(LsiInput {
                index_name: index.index_name.clone(),
                key_schema: key_schema.clone(),
                projection: projection_at_turn(&index.projection),
            });
            cut.extend(lsis[k + 1..].iter().map(|later| LsiInput {
                index_name: later.index_name.clone(),
                key_schema: key_schema.clone(),
                projection: Projection {
                    projection_type: ProjectionType::KeysOnly,
                    non_key_attributes: None,
                },
            }));
            at.local_secondary_indexes = Some(cut);
        }
        IndexTurn::Global => {
            let gsis = input
                .global_secondary_indexes
                .as_deref()
                .unwrap_or_default();
            at.local_secondary_indexes = input.local_secondary_indexes.clone();
            let mut cut = gsis[..=k].to_vec();
            cut[k].projection = projection_at_turn(&gsis[k].projection);
            at.global_secondary_indexes = Some(cut);
        }
        IndexTurn::Vector => {
            let vis = input.vector_indexes.as_deref().unwrap_or_default();
            at.local_secondary_indexes = input.local_secondary_indexes.clone();
            at.global_secondary_indexes = input.global_secondary_indexes.clone();
            let mut cut = vis[..=k].to_vec();
            cut[k].projection = vis[k].projection.as_ref().map(projection_at_turn);
            at.vector_indexes = Some(cut);
        }
    }
    Some(RequestAtTurn {
        input: at,
        turn,
        index: k,
        keys,
    })
}

/// The indexes of the cut request whose turn comes before the index at
/// position `k` of kind `turn`, each in its turn: the local secondary indexes,
/// then the global ones, then the vector indexes, in request order, without
/// that index and the copies of it that stand for later local secondary
/// indexes. For each, a name that an earlier one repeats, then its projection.
/// The service answers these before the bound, and a name that the index or
/// a later one repeats after it (measured in us-east-1 on 2026-12-16, each
/// request twice).
///
/// # Errors
///
/// `ValidationException` `Duplicate index name: <name>`, or the projection
/// fault.
pub(super) fn validate_indexes_before_turn(
    input: &CreateTableInput,
    turn: IndexTurn,
    k: usize,
) -> Result<(), DynamoDbError> {
    let lsis = input.local_secondary_indexes.as_deref().unwrap_or_default();
    let gsis = input
        .global_secondary_indexes
        .as_deref()
        .unwrap_or_default();
    let vis = input.vector_indexes.as_deref().unwrap_or_default();
    let (lsis, gsis, vis) = match turn {
        IndexTurn::Local => (&lsis[..k], &[][..], &[][..]),
        IndexTurn::Global => (lsis, &gsis[..k], &[][..]),
        IndexTurn::Vector => (lsis, gsis, &vis[..k]),
    };
    let indexes = lsis
        .iter()
        .map(|i| (i.index_name.as_str(), Some(&i.projection)))
        .chain(
            gsis.iter()
                .map(|i| (i.index_name.as_str(), Some(&i.projection))),
        )
        .chain(
            vis.iter()
                .map(|i| (i.index_name.as_str(), i.projection.as_ref())),
        );
    let mut seen = HashSet::new();
    for (name, projection) in indexes {
        if !seen.insert(name) {
            return Err(duplicate_index_name(name));
        }
        if let Some(projection) = projection {
            check_projection(projection)?;
        }
    }
    Ok(())
}

/// The bound at the turn of [`request_at_index_turn`], once the checks of
/// the cut request pass: for a local secondary index, its key attribute
/// names as sent must have a definition first, as on the service.
///
/// # Errors
///
/// `ValidationException` for a key with no definition, else with
/// [`KEY_ATTRIBUTE_NAME_TOO_LONG`].
pub(super) fn refuse_at_turn(
    at: &RequestAtTurn,
    input: &CreateTableInput,
) -> Result<(), DynamoDbError> {
    validate_keys_defined(
        at.keys.iter().map(String::as_str),
        &input.attribute_definitions,
    )?;
    refusal()
}

/// The `SearchSchema` elements of `index`, each in request order: an element
/// with no definition, then its name over the bound. The service checks one
/// element before the next: an undefined element before a long one answers
/// first, and a long one before an undefined one answers the bound (measured
/// in us-east-1 on 2026-12-18, each request twice).
///
/// # Errors
///
/// `ValidationException` [`VECTOR_SEARCH_SCHEMA_UNDECLARED`], or with
/// [`KEY_ATTRIBUTE_NAME_TOO_LONG`].
pub(super) fn validate_search_schema_names(
    index: &VectorIndexSpecification,
    definitions: &[AttributeDefinition],
) -> Result<(), DynamoDbError> {
    for element in index.search_schema.iter().flatten() {
        if !definitions
            .iter()
            .any(|d| d.attribute_name == element.attribute_name)
        {
            return Err(DynamoDbError::ValidationException(
                VECTOR_SEARCH_SCHEMA_UNDECLARED.to_owned(),
            ));
        }
        if over(&element.attribute_name) {
            return refusal();
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "key_attribute_name_bytes_tests.rs"]
mod tests;
