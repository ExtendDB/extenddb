// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared helpers for secondary index operations in the engine layer.

use extenddb_core::error::DynamoDbError;
use extenddb_core::types::{
    DescribeTableInput, IndexInfo, IndexStatus, Item, KeySchemaElement, ProjectionType,
    TableKeyInfo, VectorIndexDescription,
};
use extenddb_storage::error::StorageError;

use crate::OperationContext;

/// Build the combined key schema for `LastEvaluatedKey` extraction.
///
/// For index queries/scans, the LEK includes both the index key attributes
/// and the base table key attributes (deduplicated), as `DynamoDB` returns it.
/// The index key comes first: a `Query` checks the `ExclusiveStartKey`
/// attributes in this order, and an index `Scan` names the first key of
/// another type in this order, else the first empty key, one of the keys the
/// service names (measured 2026-12-13). The LEK itself is a map, so the order
/// does not change it.
pub fn combined_lek_key_schema(
    base_key_schema: &[KeySchemaElement],
    index_info: Option<&IndexInfo>,
) -> Vec<KeySchemaElement> {
    let Some(idx) = index_info else {
        return base_key_schema.to_vec();
    };
    let mut combined = idx.key_schema.clone();
    for ks in base_key_schema {
        if !combined
            .iter()
            .any(|k| k.attribute_name == ks.attribute_name)
        {
            combined.push(ks.clone());
        }
    }
    combined
}

/// Filter an item to only the attributes projected into a secondary index.
///
/// For `ProjectionType::All`, returns the item unchanged.
/// For `KeysOnly`, retains only the base table and index key attributes.
/// For `Include`, retains keys plus the explicitly included `NonKeyAttributes`.
pub fn apply_index_projection(
    item: &Item,
    index_info: &IndexInfo,
    base_key_schema: &[KeySchemaElement],
) -> Item {
    match index_info.projection.projection_type {
        ProjectionType::All => item.clone(),
        ProjectionType::KeysOnly | ProjectionType::Include => {
            let mut allowed: std::collections::BTreeSet<&str> = std::collections::BTreeSet::new();
            for ks in base_key_schema {
                allowed.insert(&ks.attribute_name);
            }
            for ks in &index_info.key_schema {
                allowed.insert(&ks.attribute_name);
            }
            if let Some(ref non_key) = index_info.projection.non_key_attributes {
                for attr in non_key {
                    allowed.insert(attr);
                }
            }
            item.iter()
                .filter(|(k, _)| allowed.contains(k.as_str()))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        }
    }
}

/// `Select=ALL_ATTRIBUTES` against a GSI whose projection is not `ALL`.
///
/// Query checks this after all of its key condition, Select, empty key
/// value, `QueryFilter` key and start key checks: the service reports each
/// of those first (measured 2026-10-23 for an outside start key, which
/// answers the start key sentence, and 2026-11-12 for the others).
///
/// # Errors
///
/// Returns `ValidationException` when the combination is invalid.
pub fn validate_query_select_index_support(
    select: Option<extenddb_core::types::Select>,
    index_info: Option<&IndexInfo>,
) -> Result<(), DynamoDbError> {
    let Some(idx) = index_info else {
        return Ok(());
    };
    extenddb_core::validation::validate_all_attributes_index_support(
        select,
        idx.index_type == extenddb_core::types::IndexType::Gsi,
        idx.projection.projection_type == ProjectionType::All,
        &idx.index_name,
    )
}

/// How Query and Scan must refuse an index name that is not a row in the
/// `indexes` catalog. A vector index never is one, so both handlers land here
/// for vector indexes and for genuinely absent names alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorIndexReadRefusal {
    /// No vector index carries the name either, or one does but the service
    /// reports it as absent (measured 2026-08-20: CREATING before the
    /// backfill starts is indistinguishable from a nonexistent index).
    NotFound,
    /// A vector index mid-backfill. Scan gets the backfilling wording while
    /// Query keeps the ordinary type refusal (measured 2026-08-20).
    Backfilling,
    /// A vector index past its backfill: the operation-specific type refusal.
    NotSupported,
}

/// Classify a vector index (or its absence) for a Query/Scan refusal, and for
/// the `SearchVectors` refusal of a backfilling index.
///
/// Mirrors the measured lifecycle: ACTIVE and CREATING-while-backfilling are
/// recognized as vector indexes; every other state reads as index-not-found,
/// as `SearchVectors` answers for it too. The backfilling arm requires
/// CREATING so a stale `Backfilling` member on any other status cannot
/// resurrect the backfilling wording.
pub fn classify_vector_index_read(
    vector_index: Option<&VectorIndexDescription>,
) -> VectorIndexReadRefusal {
    match vector_index {
        Some(vi) if vi.index_status.is_active() => VectorIndexReadRefusal::NotSupported,
        Some(vi) if vi.index_status == IndexStatus::Creating && vi.backfilling == Some(true) => {
            VectorIndexReadRefusal::Backfilling
        }
        _ => VectorIndexReadRefusal::NotFound,
    }
}

/// The answer for a GSI or LSI name that storage reported missing (`err`) on
/// the table `key_info` describes.
///
/// The key info can be older than the table: read before a `DeleteTable`
/// that then removed the index rows, or kept by the key-info cache after the
/// control plane removed the table, since that removal does not reach the
/// cache. A `CreateTable` of the same name gives a new table id, so key info
/// read before it names the old id. The catalog is therefore asked for the
/// table again. A table it no longer has, or has under another id, is
/// answered as a read on a missing table (`ResourceNotFoundException`) and its
/// cache entry is dropped; the table it still has keeps `err`. The extra read
/// runs only for an index name that does not resolve.
pub async fn unresolved_index_error(
    ctx: &OperationContext,
    key_info: &TableKeyInfo,
    err: StorageError,
) -> StorageError {
    match ctx
        .storage
        .table_key_info(&ctx.account_id, &key_info.table_name)
        .await
    {
        Ok(current) if current.table_id == key_info.table_id => err,
        Ok(_) | Err(StorageError::TableNotFound(_)) => {
            ctx.auth_cache
                .invalidate_table_key_info(&ctx.account_id, &key_info.table_name)
                .await;
            StorageError::TableNotFound(key_info.table_name.clone())
        }
        // A failed read is a fault, not a reason to refuse the index name.
        Err(
            e @ (StorageError::Internal(_)
            | StorageError::Transient(_)
            | StorageError::Connection(_)),
        ) => e,
        Err(_) => err,
    }
}

/// `result` of a Query or Scan data read, with an `IndexNotFound` (the
/// backend resolved the index again by the table id and missed) answered by
/// [`unresolved_index_error`].
pub async fn index_read_result<T>(
    ctx: &OperationContext,
    key_info: &TableKeyInfo,
    result: Result<T, StorageError>,
) -> Result<T, StorageError> {
    match result {
        Err(err @ StorageError::IndexNotFound(_)) => {
            Err(unresolved_index_error(ctx, key_info, err).await)
        }
        other => other,
    }
}

/// Resolve an index name that `index_info_by_table_id` reported missing
/// against the table's vector index metadata.
///
/// The `key_info` name pre-filter keeps the dominant case (a mistyped GSI
/// name on a table with no vector indexes) free of the extra round trip; the
/// `describe_table` read runs only when the name matches a known vector
/// index, because the key-info cache carries no lifecycle status and backfill
/// transitions never invalidate it.
///
/// # Errors
/// Propagates storage failures from `describe_table`.
pub async fn classify_unresolved_index_read(
    ctx: &OperationContext,
    key_info: &TableKeyInfo,
    index_name: &str,
) -> Result<VectorIndexReadRefusal, DynamoDbError> {
    if !key_info
        .vector_indexes
        .iter()
        .any(|vi| vi.index_name == index_name)
    {
        return Ok(VectorIndexReadRefusal::NotFound);
    }
    let table = ctx
        .storage
        .describe_table(
            &ctx.account_id,
            DescribeTableInput {
                table_name: key_info.table_name.clone(),
            },
        )
        .await
        .map_err(crate::create_table::storage_err_to_dynamo)?;
    // A table created again under the name has another id; the caller then
    // answers for the table the key info named.
    if table.table_id != key_info.table_id {
        return Ok(VectorIndexReadRefusal::NotFound);
    }
    Ok(classify_vector_index_read(
        table
            .vector_indexes
            .as_deref()
            .unwrap_or(&[])
            .iter()
            .find(|vi| vi.index_name == index_name),
    ))
}

/// The vector indexes of `key_info` that allocate resources (`CREATING` with
/// `Backfilling` false), for a write whose answer gives the per-index
/// breakdown, the only answer that carries vector charges. A write charges
/// such an index nothing (measured 2026-12-16 and 2026-12-17).
///
/// An index the key info read `ACTIVE` is charged without a catalog read: an
/// index only moves from `CREATING` to `ACTIVE`, and an `UpdateTable` that adds
/// one drops the cached key info. For any other index the phase is read from
/// the catalog, as in [`classify_unresolved_index_read`], because the key-info
/// cache does not follow the build task's flip. When the read fails, every
/// index is charged.
pub async fn allocating_vector_indexes(
    ctx: &OperationContext,
    key_info: &TableKeyInfo,
    rcc: extenddb_core::types::ReturnConsumedCapacity,
) -> Vec<String> {
    if rcc != extenddb_core::types::ReturnConsumedCapacity::Indexes
        || key_info.vector_indexes.iter().all(|vi| vi.active)
    {
        return Vec::new();
    }
    let input = DescribeTableInput {
        table_name: key_info.table_name.clone(),
    };
    let Ok(table) = ctx.storage.describe_table(&ctx.account_id, input).await else {
        return Vec::new();
    };
    let described = table.vector_indexes.unwrap_or_default();
    key_info
        .vector_indexes
        .iter()
        .filter(|vi| !vi.active)
        .filter(|vi| {
            classify_vector_index_read(described.iter().find(|d| d.index_name == vi.index_name))
                == VectorIndexReadRefusal::NotFound
        })
        .map(|vi| vi.index_name.clone())
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use extenddb_core::types::{
        DistanceFunction, IndexStatus, Projection, VectorAttribute, VectorIndexDescription,
    };

    /// The vector index `vidx` at the given status, as the engine's tests
    /// describe it.
    pub(crate) fn description(
        index_status: IndexStatus,
        backfilling: Option<bool>,
    ) -> VectorIndexDescription {
        VectorIndexDescription {
            index_name: "vidx".to_owned(),
            vector_attribute: VectorAttribute {
                attribute_name: "emb".to_owned(),
            },
            dimensions: 4,
            search_schema: None,
            distance_function: DistanceFunction::Cosine,
            index_status,
            backfilling,
            index_size_bytes: 0,
            item_count: 0,
            index_arn: "arn:aws:dynamodb:us-east-1:123456789012:table/t/index/vidx".to_owned(),
            projection: Some(Projection {
                projection_type: ProjectionType::All,
                non_key_attributes: None,
            }),
        }
    }

    #[test]
    fn absent_index_is_not_found() {
        assert_eq!(
            classify_vector_index_read(None),
            VectorIndexReadRefusal::NotFound
        );
    }

    #[test]
    fn active_index_gets_the_type_refusal() {
        let vi = description(IndexStatus::Active, None);
        assert_eq!(
            classify_vector_index_read(Some(&vi)),
            VectorIndexReadRefusal::NotSupported
        );
    }

    #[test]
    fn creating_before_backfill_reads_as_not_found() {
        // Measured 2026-08-20: CREATING with Backfilling=false answers with
        // the index-not-found message, exactly like a nonexistent index.
        let vi = description(IndexStatus::Creating, Some(false));
        assert_eq!(
            classify_vector_index_read(Some(&vi)),
            VectorIndexReadRefusal::NotFound
        );
        let vi = description(IndexStatus::Creating, None);
        assert_eq!(
            classify_vector_index_read(Some(&vi)),
            VectorIndexReadRefusal::NotFound
        );
    }

    #[test]
    fn creating_while_backfilling_is_backfilling() {
        let vi = description(IndexStatus::Creating, Some(true));
        assert_eq!(
            classify_vector_index_read(Some(&vi)),
            VectorIndexReadRefusal::Backfilling
        );
    }

    #[test]
    fn stale_backfilling_on_a_non_creating_status_stays_not_found() {
        // The backfilling wording is tied to CREATING; a stale Backfilling
        // member on any other status must not resurrect it.
        let vi = description(IndexStatus::Deleting, Some(true));
        assert_eq!(
            classify_vector_index_read(Some(&vi)),
            VectorIndexReadRefusal::NotFound
        );
        let vi = description(IndexStatus::Updating, Some(true));
        assert_eq!(
            classify_vector_index_read(Some(&vi)),
            VectorIndexReadRefusal::NotFound
        );
    }

    #[test]
    fn deleting_reads_as_not_found() {
        let vi = description(IndexStatus::Deleting, None);
        assert_eq!(
            classify_vector_index_read(Some(&vi)),
            VectorIndexReadRefusal::NotFound
        );
    }
}
