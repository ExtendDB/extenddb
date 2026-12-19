// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The phase of each vector index on the key info a request runs against.
//!
//! A write does not check the type of a search-schema attribute against an
//! index in its resource-allocation phase (`CREATING` with `Backfilling` not
//! true), and does from the backfill on (measured in us-east-1 on 2026-12-18;
//! see `extenddb_core::validation::vector_item`). The key info the auth layer
//! or the key-info cache holds is read once and does not follow the build
//! task, so an index it read as allocating may have started its backfill or
//! be ACTIVE by now. The phase only moves on, so only an index the key info
//! read as allocating is read again.

use extenddb_core::types::{DescribeTableInput, IndexStatus, TableKeyInfo};
use extenddb_storage::error::StorageError;

use crate::OperationContext;

/// `key_info` with `allocating` read again from the catalog for each vector
/// index it read as allocating. When the read fails, `key_info` is returned
/// as it was: the request then meets the catalog's failure on its own read
/// or write.
pub(crate) async fn current(
    ctx: &OperationContext,
    key_info: Result<TableKeyInfo, StorageError>,
) -> Result<TableKeyInfo, StorageError> {
    let mut key_info = key_info?;
    if !key_info.vector_indexes.iter().any(|vi| vi.allocating) {
        return Ok(key_info);
    }
    let input = DescribeTableInput {
        table_name: key_info.table_name.clone(),
    };
    let Ok(table) = ctx.storage.describe_table(&ctx.account_id, input).await else {
        return Ok(key_info);
    };
    let described = table.vector_indexes.unwrap_or_default();
    for vi in key_info
        .vector_indexes
        .iter_mut()
        .filter(|vi| vi.allocating)
    {
        if let Some(d) = described.iter().find(|d| d.index_name == vi.index_name) {
            vi.allocating = d.index_status == IndexStatus::Creating && d.backfilling != Some(true);
            vi.active = d.index_status.is_active();
        }
    }
    Ok(key_info)
}

#[cfg(test)]
#[path = "vector_phase_tests.rs"]
mod tests;
