// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Storage trait definitions for extenddb.
//!
//! Defines `TableEngine`, `DataEngine`, `MetadataEngine`, `StreamEngine`,
//! and `WorkerStore` traits using RPITIT for async methods. Account-scoped
//! methods receive `account_id` from the authenticated identity.

pub mod admin_credentials;
pub mod authorization_store;
pub mod backend;
pub mod backup_catalog;
pub mod backup_definition;
pub mod bootstrapper;
mod bulk_operation_flags;
pub mod bulk_operation_store;
#[cfg(feature = "test-util")]
pub mod bulk_operation_store_contract;
pub mod config;
#[doc(hidden)]
#[cfg(feature = "test-util")]
pub mod config_secret_support;
pub mod diagnostics;
pub mod diagnostics_store;
pub mod error;
pub mod hooks;
#[doc(hidden)]
#[cfg(feature = "test-util")]
pub mod iam_leftovers_conformance;
pub mod key_commands;
#[doc(hidden)]
#[cfg(feature = "test-util")]
pub mod key_conformance;
pub mod key_pass;
pub mod key_ring;
#[cfg(test)]
mod key_tests;
pub mod management_store;
pub mod management_store_factory;
#[doc(hidden)]
#[cfg(feature = "test-util")]
pub mod metrics_conformance;
pub mod migrations;
pub mod operations;
pub mod password;
pub mod policy_migration;
pub mod read_rows;
pub mod request_clock;
pub mod restore_engine;
pub mod secret_cipher;
pub mod secret_keys;
pub mod server_components;
#[doc(hidden)]
#[cfg(feature = "test-util")]
pub mod session_data_conformance;
pub mod settings_store;
pub mod snapshot;
#[doc(hidden)]
#[cfg(feature = "test-hooks")]
pub mod snapshot_conformance;
pub mod stream_lineage;
#[doc(hidden)]
#[cfg(feature = "test-hooks")]
pub mod test_pause;
pub mod transact;
#[doc(hidden)]
#[cfg(feature = "test-util")]
pub mod update_window_conformance;
pub mod vector_catalog;
pub mod vector_filter;
pub mod vector_lifecycle;

pub use backend::{Backend, BackendAlreadySet, backend_name, set_backend, try_backend};
pub use backup_catalog::{
    BackupCatalog, JobClaim, JobPermit, LegacyBackupReader, MaintenanceClaim,
};
pub use backup_definition::{
    BackupRestoreSource, RestoreRequest, RestoreSource, RestoreTableOverrides,
};
pub use restore_engine::{BulkLoadFile, Finished, RestoreEngine};
pub use snapshot::{SnapshotEngine, SnapshotInfo, TableSnapshot};

pub use read_rows::{ReadRow, ReadRowsResult};
pub use transact::{IdempotencyKey, TransactGetOp, TransactWriteImages, TransactWriteOp};
pub use vector_filter::VectorItemFilter;

pub use bulk_operation_flags::OperationFlags;
pub use bulk_operation_store::{
    AbandonKind, AbandonedFile, BulkOperationListResult, BulkOperationRecord, BulkOperationStore,
    CANCELLED_FAILURE_CODE, CANCELLED_FAILURE_MESSAGE, CLIENT_TOKEN_WINDOW_MS, CancelOutcome,
    FileAbandon, FinishState, FinishedFile, InputFile, LeaseState, ListCursor, NewBulkOperation,
    Progress, ReportKind, ReportRecord, StartOutcome, Terminal,
};

pub use server_components::{
    BackendError, KeySource, ServerComponents, ServerComponentsFactory, create_server_components,
};

pub use hooks::{CancellationToken, ServerRuntimeHooks, WorkerContext, sleep_or_shutdown};

/// Pluggable lookup for `TableKeyInfo`.
///
/// Allows the engine layer to consult an in-memory cache transparently
/// instead of calling `StorageEngine::table_key_info` directly. The server
/// crate provides a SWR-cached implementation; tests and embedded uses can
/// pass `None` to fall back to direct storage lookups.
///
/// Defined here (rather than in `extenddb-engine`) so the cache wrapper in
/// `extenddb-server` can implement it without creating a circular crate
/// dependency.
pub trait TableKeyInfoLookup: Send + Sync {
    fn lookup<'a>(
        &'a self,
        account_id: &'a str,
        table_name: &'a str,
    ) -> futures::future::BoxFuture<
        'a,
        Result<extenddb_core::types::TableKeyInfo, error::StorageError>,
    >;
}

pub mod util;

use std::sync::Arc;

use futures::future::BoxFuture;

// Re-exported because the storage traits' public signatures return it, so an
// out-of-tree backend must be able to name the type without taking its own
// `futures` dependency and hoping the version matches ours.
pub use futures::future::BoxFuture as BoxedFuture;

use extenddb_core::expression::{Expr, ExpressionMaps, KeyCondition, UpdateAction};
use extenddb_core::types::{
    AttributeValue, CreateTableInput, DeleteTableInput, DescribeStreamInput, DescribeTableInput,
    IndexInfo, Item, ListTablesInput, ListTablesOutput, StreamDescription, StreamRecord,
    StreamSummary, StreamViewType, TableDescription, TableKeyInfo, Tag, TimeToLiveDescription,
    UpdateTableInput, UserIdentity,
};

use error::StorageError;

/// Default fixed width for stream record sequence numbers in characters (left-padded).
pub(crate) const DEFAULT_SEQ_NUMBER_WIDTH: usize = 21;

// Type aliases for complex return types used in trait methods.
/// Result of an update/put/delete that may return old and/or new item images.
pub type ItemPairResult = Result<(Option<Item>, Option<Item>), StorageError>;
/// Result of a query or scan: items plus an optional last-evaluated-key for pagination.
pub type QueryResult = Result<(Vec<Item>, Option<Item>), StorageError>;
/// Result of a vector search: the ranked hits plus the metering the caller needs
/// to populate `ConsumedCapacity`.
pub type VectorSearchResult = Result<VectorSearchOutput, StorageError>;

/// A single vector search result.
#[derive(Debug, Clone)]
pub struct VectorHit {
    /// The projected item, honouring the index projection and any
    /// `projection_expression` on the request.
    pub item: Item,
    /// The raw score as the backend computed it.
    ///
    /// The direction depends on the index's distance function and is **not**
    /// uniform: for `Cosine` and `Euclidean` a lower score is more similar and
    /// 0.0 means identical, while for `DotProduct` a higher score is more
    /// similar. Never normalise these into a single "similarity" number, and
    /// never compare two scores without consulting
    /// [`VectorSearchOutput::distance_function`]; prefer
    /// [`extenddb_core::types::DistanceFunction::ranks_before`].
    pub score: f64,
}

/// Output of a vector search.
#[derive(Debug, Clone)]
pub struct VectorSearchOutput {
    /// Hits ordered most-relevant-first under `distance_function`.
    pub hits: Vec<VectorHit>,
    /// The distance function the index is defined with, so a caller can
    /// interpret [`VectorHit::score`] without re-reading the index definition.
    pub distance_function: extenddb_core::types::DistanceFunction,
}

/// Parameters for a vector similarity search.
///
/// Grouped in a struct so the request surface can evolve without breaking the
/// `DataEngine` trait signature for every backend.
///
/// Note what is deliberately absent: there is no projection expression. The
/// engine compiles and applies any request projection to the items a backend
/// returns, so a backend serves the index projection and never parses an
/// expression. Keep it that way; two projection implementations would diverge.
pub struct VectorSearch<'a> {
    pub key_info: &'a TableKeyInfo,
    pub index_name: &'a str,
    /// The query vector, already validated to match the index dimensionality.
    ///
    /// Narrowed to `f32` from the wire representation, which is a list of `N`
    /// (arbitrary-precision decimal). Embedding models emit single-precision
    /// floats and vector extensions store them that way, so the narrowing is
    /// deliberate, but it is lossy for a caller that supplies more precision
    /// than `f32` can carry.
    pub query_vector: &'a [f32],
    /// Maximum hits to return. Validated upstream against the service ceiling.
    pub top_k: i64,
    /// Equality on the index HASH attribute, scoping the search to a single
    /// partition.
    ///
    /// `None` only when the index declares no HASH element in its search
    /// schema, which is permitted. When the index does declare one this is
    /// always populated, because the service requires the scope to be supplied
    /// on every search against such an index. Backends may therefore treat
    /// `Some` as a mandatory predicate rather than a hint.
    pub hash_key: Option<(&'a str, &'a AttributeValue)>,
    /// Equalities on String and Binary values over the index's inline-filter
    /// attributes, combined with logical AND, which the backend applies in
    /// its own query. Empty means no additional filtering.
    ///
    /// Every other condition of a search condition, a range, `IN`, `OR`,
    /// `NOT`, a function or a Number equality, arrives as `item_filter`.
    pub filters: &'a [(&'a str, &'a AttributeValue)],
    /// A condition each returned item must satisfy, for a search condition
    /// that `filters` cannot express; the `top_k` cut applies to the items
    /// that satisfy it. `None` means no
    /// condition beyond `hash_key` and `filters`. See [`VectorItemFilter`].
    pub item_filter: Option<std::sync::Arc<dyn VectorItemFilter>>,
}
/// TTL table info: `(account_id, table_name, ttl_attribute)`.
pub type TtlTableInfo = (String, String, String);
/// Stream records result: records plus an optional next shard iterator.
pub type StreamRecordsResult = Result<(Vec<StreamRecord>, Option<String>), StorageError>;
/// Stream list result: summaries plus an optional next exclusive start ARN.
pub type StreamListResult = Result<(Vec<StreamSummary>, Option<String>), StorageError>;

/// Parameters for capturing a stream record within a data write transaction.
///
/// When present, the storage backend inserts the stream record in the same
/// transaction as the data write, guaranteeing atomicity.
#[derive(Debug, Clone)]
pub struct StreamCapture {
    /// Which images to include in the stream record.
    pub view_type: StreamViewType,
    /// Optional user identity (set for TTL-originated deletions).
    pub user_identity: Option<UserIdentity>,
    /// AWS region for the stream record.
    pub region: Arc<str>,
}

/// Marker carried by every row of a bulk write batch. The backend inserts
/// the row's outcome into `bulk_row_outcomes` in the same data transaction
/// as the item write, with the size of the item the row replaced (or was
/// evaluated against) and, when `keep_old` is set, that item, so a run
/// resumed after a crash finds the row applied, does not apply it again,
/// and accounts for it as the run that applied it did.
///
/// Carries `account_id` because the ledger key is account-scoped: the catalog
/// primary key permits the same `operation_id` in two accounts, so an
/// unscoped ledger would interleave two operations' rows on an id collision.
#[derive(Debug, Clone)]
pub struct BulkRowMarker {
    pub account_id: String,
    pub operation_id: String,
    pub file_index: i64,
    pub row_index: i64,
    /// The lease owner of the claim writing the row. A batch whose owner is
    /// not the one [`DataEngine::bulk_write_takeover`] last recorded for the
    /// operation writes nothing (see [`DataEngine::put_items_batch`]).
    pub owner: String,
    /// Whether the ledger keeps the replaced item beside its size, for the
    /// index charge. The item a failed condition was evaluated against is
    /// kept whatever this says: the condition-failure record carries it.
    pub keep_old: bool,
    /// The cursor of the operation's last committed checkpoint, as
    /// `(file_index, row_index)`. Ledger rows before it are covered by that
    /// checkpoint and are deleted with the batch.
    pub settled: (i64, i64),
}

/// One row of a bulk operation the ledger records as applied: what the
/// write (or the failed condition) found, read back by a resumed run so it
/// accounts for the row without writing it again.
#[derive(Debug, Clone, PartialEq)]
pub struct RecordedRow {
    pub row_index: i64,
    pub outcome: RowOutcome,
    /// Logical size of the item the row replaced or was evaluated against;
    /// `None` when no item was stored under the key.
    pub old_size: Option<i64>,
    /// That item, when the row's marker asked for it to be kept or the
    /// row's condition failed.
    pub old_image: Option<Item>,
}

/// What became of a marked bulk row: the write committed, or its condition
/// failed and the failure was recorded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOutcome {
    Applied,
    ConditionFailed,
}

impl RowOutcome {
    /// The stored vocabulary for this outcome, shared by every backend so the
    /// column text never diverges.
    #[must_use]
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::ConditionFailed => "condition_failed",
        }
    }
}

/// One row of a batched bulk write (`put_items_batch`). A condition row
/// carries its parsed expression. The bulk runner sends a marker with every
/// row, plain or conditional; `return_old` asks for the replaced image,
/// which the caller needs to charge the write.
#[derive(Debug, Clone)]
pub struct BatchRow {
    pub item: Item,
    pub condition: Option<(Expr, ExpressionMaps)>,
    pub marker: Option<BulkRowMarker>,
    pub return_old: bool,
}

/// What became of one row of a batched bulk write, in input order.
#[derive(Debug, Clone, PartialEq)]
pub enum BatchRowResult {
    Written { old: Option<Item> },
    ConditionFailed { old: Option<Item> },
}

impl RowOutcome {
    /// Parse the stored vocabulary back; `None` for anything else.
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "applied" => Some(Self::Applied),
            "condition_failed" => Some(Self::ConditionFailed),
            _ => None,
        }
    }
}

/// Table lifecycle operations.
///
/// All methods receive `account_id` to scope operations to a single account.
/// This enables multi-account isolation: different accounts can have tables
/// with the same name without conflict.
pub trait TableEngine: Send + Sync {
    fn create_table(
        &self,
        account_id: &str,
        input: CreateTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>>;

    fn delete_table(
        &self,
        account_id: &str,
        input: DeleteTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>>;

    fn describe_table(
        &self,
        account_id: &str,
        input: DescribeTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>>;

    fn list_tables(
        &self,
        account_id: &str,
        input: ListTablesInput,
    ) -> BoxFuture<'_, Result<ListTablesOutput, StorageError>>;

    /// Modify table settings (billing mode, throughput, deletion protection).
    fn update_table(
        &self,
        account_id: &str,
        input: UpdateTableInput,
    ) -> BoxFuture<'_, Result<TableDescription, StorageError>>;

    /// Fetch key schema and attribute definitions for an ACTIVE table.
    ///
    /// Lighter than `describe_table` — returns only the metadata needed
    /// by data operations for validation and key extraction.
    fn table_key_info(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<TableKeyInfo, StorageError>>;

    /// Fetch metadata for a secondary index on an ACTIVE table.
    ///
    /// Returns the index key schema, projection, and type (GSI/LSI).
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::IndexNotFound`] if the index does not exist.
    /// Returns [`StorageError::TableNotFound`] if the table does not exist.
    /// Returns [`StorageError::IndexBackfilling`] if the index is a GSI that
    /// `UpdateTable` added and is still building (PostgreSQL).
    fn index_info(
        &self,
        account_id: &str,
        table_name: &str,
        index_name: &str,
    ) -> BoxFuture<'_, Result<IndexInfo, StorageError>>;

    /// Fetch metadata for a secondary index using a known `table_id`.
    ///
    /// Saves one catalog roundtrip vs `index_info` when the caller already
    /// has `TableKeyInfo` (P118 optimization #4). Backends that don't override
    /// this will fall back to the standard `index_info` path. The errors are
    /// those of `index_info`.
    fn index_info_by_table_id(
        &self,
        table_id: &str,
        index_name: &str,
    ) -> BoxFuture<'_, Result<IndexInfo, StorageError>>;
}

/// Item-level data operations.
///
/// All methods receive a `TableKeyInfo` from the engine layer, which has
/// already validated the table exists and is ACTIVE. Storage backends do
/// not re-fetch catalog metadata for data operations.
///
/// `account_id` is carried inside `TableKeyInfo` for data operations,
/// so these methods do not need a separate `account_id` parameter.
pub trait DataEngine: Send + Sync {
    /// Write an item to a table, replacing any existing item with the same key.
    ///
    /// If `condition` is `Some`, evaluates the condition against the existing item
    /// inside a transaction. Returns `StorageError::ConditionFailed` if the
    /// condition evaluates to false.
    ///
    /// When `stream` is `Some`, the stream record is inserted in the same
    /// transaction as the data write, guaranteeing atomicity.
    ///
    /// Returns the previous item if `return_old` is true and an item existed.
    fn put_item(
        &self,
        key_info: &TableKeyInfo,
        item: Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>>;

    /// Look up the recorded outcome of a marked bulk row, if any. Scoped by
    /// `account_id`, matching the ledger key.
    fn bulk_row_outcome(
        &self,
        account_id: &str,
        operation_id: &str,
        file_index: i64,
        row_index: i64,
    ) -> BoxFuture<'_, Result<Option<RowOutcome>, StorageError>>;

    /// Apply a batch of bulk rows and return one result per row, in order.
    ///
    /// Per-row outcomes are independent: a failed condition on one row is a
    /// `ConditionFailed` result and the other rows still apply. Each marked
    /// row's outcome (`Applied` or `ConditionFailed`) is inserted into the
    /// ledger in the batch's transaction with the replaced item's size and,
    /// when the marker asks, the item. The ledger key is the row's position,
    /// so a row applied twice violates it and the batch fails. Any error
    /// other than a condition failure is returned as `Err`, and the backend
    /// guarantees nothing from the batch is visible in that case.
    ///
    /// A batch whose markers name an owner other than the one
    /// [`Self::bulk_write_takeover`] last recorded for the operation writes
    /// nothing and answers `StorageError::Transient`: the claim that took
    /// the operation over continues it, and the caller stops as after any
    /// transient fault. The batch also deletes the operation's ledger rows
    /// before the markers' `settled` cursor.
    ///
    /// The method is required. The SQL backends apply the whole batch in one
    /// transaction. A backend that does not carry bulk operations refuses
    /// with `StorageError::Validation`, the same answer its
    /// `BulkOperationStore::start_bulk_operation` gives, so a bulk request is
    /// rejected before any row reaches storage.
    fn put_items_batch(
        &self,
        key_info: &TableKeyInfo,
        rows: Vec<BatchRow>,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Vec<BatchRowResult>, StorageError>>;

    /// Record `owner` as the only claim whose bulk write batches for the
    /// operation commit, in one data transaction that waits for a batch in
    /// flight under an earlier owner. Every batch that commits after it
    /// carries `owner`; every batch of an earlier owner either committed
    /// before it, and is in the ledger, or writes nothing.
    ///
    /// `cursor` is the checkpoint cursor the claim restored. Answers how many
    /// claims in a row, this one included, found the checkpoint where the
    /// claim before them found it: 0 for the first claim and for a claim
    /// that finds the checkpoint moved.
    fn bulk_write_takeover(
        &self,
        account_id: &str,
        operation_id: &str,
        owner: &str,
        cursor: (i64, i64),
    ) -> BoxFuture<'_, Result<u32, StorageError>> {
        let _ = (account_id, operation_id, owner, cursor);
        bulk_operation_store::unsupported()
    }

    /// At most `limit` ledger rows of one input file of an operation at
    /// `from_row` or after it, ordered by row: the rows a resumed run finds
    /// applied past its checkpoint, read a page at a time as the run
    /// reaches them, because a row can keep a replaced item of up to the
    /// item size limit.
    fn bulk_rows_recorded(
        &self,
        account_id: &str,
        operation_id: &str,
        file_index: i64,
        from_row: i64,
        limit: i64,
    ) -> BoxFuture<'_, Result<Vec<RecordedRow>, StorageError>> {
        let _ = (account_id, operation_id, file_index, from_row, limit);
        bulk_operation_store::unsupported()
    }

    /// Delete every `bulk_row_outcomes` row for one operation. Returns the
    /// number of rows deleted.
    fn delete_bulk_row_outcomes(
        &self,
        account_id: &str,
        operation_id: &str,
    ) -> BoxFuture<'_, Result<u64, StorageError>>;

    /// Read a single item by primary key.
    ///
    /// Returns `None` if the item does not exist (not an error).
    fn get_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>>;

    /// Delete a single item by primary key.
    ///
    /// If `condition` is `Some`, evaluates the condition against the existing item
    /// inside a transaction. Returns `StorageError::ConditionFailed` if the
    /// condition evaluates to false.
    ///
    /// When `stream` is `Some`, the stream record is inserted in the same
    /// transaction as the data write, guaranteeing atomicity.
    ///
    /// Returns the deleted item if `return_old` is true and an item existed.
    fn delete_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        return_old: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, Result<Option<Item>, StorageError>>;

    /// Update an item by primary key using update actions.
    ///
    /// `UpdateItem` is an upsert: if the item doesn't exist, a new item is created
    /// containing the key attributes plus the SET values. The exception is an
    /// update whose actions all remove data (`REMOVE`, `DELETE`): on a missing
    /// item it writes nothing, emits no stream record, and returns
    /// `(None, None)` whatever `return_old` and `return_new` say
    /// (`extenddb_core::expression::removes_only`).
    ///
    /// If `condition` is `Some`, evaluates the condition against the existing item
    /// (or empty item for new) inside a transaction.
    ///
    /// When `stream` is `Some`, the stream record is inserted in the same
    /// transaction as the data write, guaranteeing atomicity.
    ///
    /// Returns the item (old or new) based on `ReturnValues` semantics.
    /// The caller specifies which snapshots to capture via `return_old` and `return_new`.
    #[allow(clippy::too_many_arguments)]
    fn update_item(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        actions: &[UpdateAction],
        return_old: bool,
        return_new: bool,
        condition: Option<&Expr>,
        maps: &ExpressionMaps,
        stream: Option<&StreamCapture>,
    ) -> BoxFuture<'_, ItemPairResult>;

    /// Query items by partition key with optional sort key condition.
    ///
    /// Returns items matching the key condition, ordered by sort key.
    /// `forward` controls sort order (`true` = ascending, `false` = descending).
    /// `limit` caps the number of items read (before filtering).
    /// `exclusive_start_key` enables pagination.
    /// `index_name` routes the query to a secondary index table.
    ///
    /// Returns `(items, last_evaluated_key)`. If `last_evaluated_key` is `Some`,
    /// there are more items to read.
    #[allow(clippy::too_many_arguments)]
    fn query(
        &self,
        key_info: &TableKeyInfo,
        key_condition: &KeyCondition,
        maps: &ExpressionMaps,
        forward: bool,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        index_name: Option<&str>,
    ) -> BoxFuture<'_, QueryResult>;

    /// Scan all items in a table or index.
    ///
    /// Returns items in storage order. `limit` caps the number of items read
    /// (before filtering). `exclusive_start_key` enables pagination.
    /// `segment` and `total_segments` enable parallel scan.
    /// `index_name` routes the scan to a secondary index table.
    ///
    /// Returns `(items, last_evaluated_key)`.
    #[allow(clippy::too_many_arguments)]
    fn scan(
        &self,
        key_info: &TableKeyInfo,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        segment: Option<i64>,
        total_segments: Option<i64>,
        index_name: Option<&str>,
    ) -> BoxFuture<'_, QueryResult>;

    /// [`query`](Self::query), with the keys a transaction holds that it read
    /// past as [`ReadRow::Held`], each a row of the `limit`, so the engine can
    /// read on after them (see [`read_rows`]). A backend whose reads never
    /// meet such a key keeps this default.
    #[allow(clippy::too_many_arguments)]
    fn query_rows(
        &self,
        key_info: &TableKeyInfo,
        key_condition: &KeyCondition,
        maps: &ExpressionMaps,
        forward: bool,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        index_name: Option<&str>,
    ) -> BoxFuture<'_, ReadRowsResult> {
        let read = self.query(
            key_info,
            key_condition,
            maps,
            forward,
            limit,
            exclusive_start_key,
            index_name,
        );
        Box::pin(async move {
            let (items, last) = read.await?;
            Ok((items.into_iter().map(ReadRow::Item).collect(), last))
        })
    }

    /// [`scan`](Self::scan), with held keys as in
    /// [`query_rows`](Self::query_rows).
    #[allow(clippy::too_many_arguments)]
    fn scan_rows(
        &self,
        key_info: &TableKeyInfo,
        limit: Option<i64>,
        exclusive_start_key: Option<&Item>,
        segment: Option<i64>,
        total_segments: Option<i64>,
        index_name: Option<&str>,
    ) -> BoxFuture<'_, ReadRowsResult> {
        let read = self.scan(
            key_info,
            limit,
            exclusive_start_key,
            segment,
            total_segments,
            index_name,
        );
        Box::pin(async move {
            let (items, last) = read.await?;
            Ok((items.into_iter().map(ReadRow::Item).collect(), last))
        })
    }

    /// Whether `key` belongs to `segment` of a `total_segments`-way parallel
    /// scan, under this backend's own segment-assignment function.
    ///
    /// Segment assignment is backend-private (Postgres hashes the partition
    /// key with `hashtext`, MongoDB and SQLite with CRC32), so only the
    /// backend can answer this. The engine owns the rule and the
    /// error: a `Scan` whose `ExclusiveStartKey` reports `false` here is
    /// refused before storage is asked to scan, because resuming a segment
    /// with another segment's key would otherwise return a silently wrong
    /// (truncated or fabricated) page.
    ///
    /// Required, not defaulted: a new backend must decide its answer
    /// explicitly, since returning a constant `true` silently disables the
    /// engine's cross-segment refusal for that backend.
    fn scan_key_in_segment(
        &self,
        key_info: &TableKeyInfo,
        key: &Item,
        segment: i64,
        total_segments: i64,
        index_name: Option<&str>,
    ) -> BoxFuture<'_, Result<bool, StorageError>>;

    /// The vector-search implementation, if this backend has one.
    ///
    /// Defaults to `None`, so a backend that has never heard of vector search is
    /// correct by omission and needs no vector code at all. Returning `Some` is
    /// not a claim, it is the implementation: the returned value must implement
    /// [`VectorSearchEngine`], so a backend cannot advertise vector search
    /// without providing it. That is the difference between this and a boolean
    /// capability flag, which could be set true by a backend that had
    /// implemented nothing.
    ///
    /// The engine calls this before any vector work. A `CreateTable` carrying
    /// vector indexes, an `UpdateTable` changing them, or a `SearchVectors` is
    /// rejected while this returns `None`, before anything reaches storage.
    ///
    /// Returning `Some` is a promise about two things this accessor cannot
    /// express in the type system: that the backend persists and reports the
    /// vector indexes it is given on the table paths, and that it maintains them
    /// on writes.
    fn as_vector_search(&self) -> Option<&dyn VectorSearchEngine> {
        None
    }

    /// Whether item writes store U+0000 in attribute names and string values
    /// and reads give it back unchanged. Where this is `false`, the bulk put
    /// row parser fails a row that holds the character before it reaches
    /// storage. The default is `false`, so a backend that has not checked
    /// the character fails such a row there instead of in its write.
    /// PostgreSQL keeps the default: its item documents hold the character
    /// through an escape, but its key columns refuse it, and a refused key
    /// fails the whole batched write.
    fn stores_nul_in_strings(&self) -> bool {
        false
    }

    /// Execute multiple get operations in a single consistent snapshot.
    ///
    /// Returns one `Option<Item>` per request, in the same order as `ops`.
    /// All reads see the same database snapshot (serializable isolation).
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::Internal`] on transaction or query failure.
    fn transact_get_items(
        &self,
        ops: &[TransactGetOp<'_>],
    ) -> BoxFuture<'_, Result<Vec<Option<Item>>, StorageError>>;

    /// Execute multiple write operations atomically in a single transaction.
    ///
    /// All operations succeed or all are rolled back. Returns `Ok(())` on
    /// success. On condition check failure, returns
    /// `StorageError::TransactionCanceled` with per-item cancellation reasons.
    ///
    /// When `stream` is `Some`, stream records for each write operation are
    /// inserted in the same transaction as the data writes.
    ///
    /// When `idempotency` is `Some`, the token is checked and stored in the
    /// same transaction as the writes, guaranteeing atomicity. The token is
    /// scoped to its account, so the same token value from different accounts
    /// never collides.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::TransactionCanceled`] if any condition fails, or
    /// with a `TransactionConflict` reason when the database aborts the
    /// transaction to break a lock conflict (a deadlock or a serialization
    /// failure).
    /// Returns [`StorageError::Internal`] on any other transaction or query failure.
    /// Returns [`StorageError::IdempotentReplay`] if the token matches a previous request.
    /// Returns [`StorageError::IdempotentMismatch`] if the token exists with different ops.
    ///
    /// On success returns the `(old, new)` images of each member, in request
    /// order, for the engine to rate index writes from.
    fn transact_write_items(
        &self,
        ops: &[TransactWriteOp<'_>],
        idempotency: Option<IdempotencyKey<'_>>,
    ) -> BoxFuture<'_, Result<TransactWriteImages, StorageError>>;

    /// Delete idempotency tokens older than the given age in seconds.
    fn cleanup_expired_idempotency_tokens(
        &self,
        max_age_seconds: i64,
    ) -> BoxFuture<'_, Result<u64, StorageError>>;
}

/// TTL, tag, and table-size management operations.
///
/// Methods that operate on table-scoped resources receive `account_id`.
/// Tag methods use ARN (which embeds `account_id`) so they don't need it separately.
/// Vector similarity search over a vector index.
///
/// A separate trait rather than defaulted methods on [`DataEngine`], because not
/// every backend can implement every feature and an optional feature should be
/// impossible to half-declare. There are deliberately **no default bodies**: a
/// backend either implements this trait and hands it over via
/// [`DataEngine::as_vector_search`], or it does not and the engine rejects vector
/// requests before they arrive.
pub trait VectorSearchEngine: Send + Sync {
    /// Search a vector index for the nearest vectors to a query vector.
    ///
    /// # Errors
    ///
    /// Returns [`StorageError::IndexNotFound`] if the named vector index does not
    /// exist on the table, and [`StorageError::Internal`] on query failure.
    fn search_vectors(&self, req: VectorSearch<'_>) -> BoxFuture<'_, VectorSearchResult>;
}

pub trait MetadataEngine: Send + Sync {
    /// Return the TTL configuration for a table.
    fn describe_ttl(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<TimeToLiveDescription, StorageError>>;

    /// Enable or disable TTL on a table attribute.
    fn update_ttl(
        &self,
        account_id: &str,
        table_name: &str,
        attribute_name: &str,
        enabled: bool,
    ) -> BoxFuture<'_, Result<(), StorageError>>;

    /// Add or overwrite tags on a resource.
    fn tag_resource(&self, arn: &str, tags: &[Tag]) -> BoxFuture<'_, Result<(), StorageError>>;

    /// Remove tags by key from a resource.
    fn untag_resource(
        &self,
        arn: &str,
        tag_keys: &[String],
    ) -> BoxFuture<'_, Result<(), StorageError>>;

    /// List all tags for a resource.
    fn list_tags(&self, arn: &str) -> BoxFuture<'_, Result<Vec<Tag>, StorageError>>;

    /// List all table names that have TTL enabled, with their TTL attribute.
    fn tables_with_ttl(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>>;

    /// List all tables with TTL enabled across all accounts: `(account_id, table_name, ttl_attribute)`.
    fn all_tables_with_ttl(&self) -> BoxFuture<'_, Result<Vec<TtlTableInfo>, StorageError>>;

    /// List all tables with TTL enabled AND index ready: `(account_id, table_name, ttl_attribute)`.
    fn all_tables_with_ttl_index_ready(
        &self,
    ) -> BoxFuture<'_, Result<Vec<TtlTableInfo>, StorageError>>;

    /// Create the TTL expression index concurrently for a table.
    /// Sets `ttl_index_ready = TRUE` on success.
    fn create_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>>;

    /// Drop the TTL expression index for a table.
    /// Sets `ttl_index_ready = FALSE`.
    fn drop_ttl_index(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>>;

    /// Find expired items using the TTL index (ordered scan with LIMIT).
    fn find_expired_items_indexed(
        &self,
        account_id: &str,
        table_name: &str,
        ttl_attribute: &str,
        limit: usize,
    ) -> BoxFuture<'_, Result<Vec<Item>, StorageError>>;

    /// Recompute and store `table_size_bytes` and `item_count` for a table.
    fn refresh_table_size(
        &self,
        account_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>>;

    /// List all active table names (for background workers).
    fn list_active_table_names(
        &self,
        account_id: &str,
    ) -> BoxFuture<'_, Result<Vec<String>, StorageError>>;

    /// List all active tables across all accounts: `(account_id, table_name)`.
    fn all_active_tables(&self) -> BoxFuture<'_, Result<Vec<(String, String)>, StorageError>>;
}

/// `DynamoDB` Streams record storage and retrieval.
pub trait StreamEngine: Send + Sync {
    /// Write a stream record atomically (called within the data write transaction).
    fn write_stream_record(
        &self,
        account_id: &str,
        record: &StreamRecord,
        shard_id: &str,
        table_name: &str,
    ) -> BoxFuture<'_, Result<(), StorageError>>;

    /// Read stream records from a shard starting after a sequence number.
    ///
    /// `stream_arn` is the stream the shard iterator was issued for, and the resource
    /// the request was authorized against. Implementations MUST resolve the shard
    /// against the table and stream label that ARN names, scoped to `account_id`, as
    /// part of the read (SQLite in the records statement, PostgreSQL, MongoDB and
    /// Cassandra after reading the table), and return `StorageError::TableNotFound`
    /// with the message `Requested resource not found: Stream does not exist` when the
    /// stream does not exist for that account or the shard is not one of that stream's
    /// shards (`util::shard_in_stream`). A shard of another table, another account, or
    /// another stream of the same table therefore yields no records; a closed stream's
    /// shards keep reading under the closed stream's ARN after the table has a newer
    /// stream.
    fn get_stream_records(
        &self,
        account_id: &str,
        stream_arn: &str,
        shard_id: &str,
        after_sequence: Option<&str>,
        limit: i64,
    ) -> BoxFuture<'_, StreamRecordsResult>;

    /// Describe a stream (shard list, status, view type).
    fn describe_stream(
        &self,
        account_id: &str,
        input: &DescribeStreamInput,
    ) -> BoxFuture<'_, Result<StreamDescription, StorageError>>;

    /// List streams, optionally filtered by table name.
    fn list_streams(
        &self,
        account_id: &str,
        table_name: Option<&str>,
        limit: i64,
        exclusive_start_stream_arn: Option<&str>,
    ) -> BoxFuture<'_, StreamListResult>;

    /// Delete stream records older than the retention period.
    fn cleanup_expired_stream_records(
        &self,
        retention_hours: i64,
    ) -> BoxFuture<'_, Result<u64, StorageError>>;

    /// Assign a shard for a given partition key (hash-based).
    fn assign_shard(
        &self,
        account_id: &str,
        table_name: &str,
        partition_key: &str,
    ) -> BoxFuture<'_, Result<String, StorageError>>;

    /// Generate the next sequence number for a shard.
    fn next_sequence_number(&self, shard_id: &str) -> BoxFuture<'_, Result<String, StorageError>>;

    /// Width of sequence numbers stored by this backend, in decimal digits.
    /// Client-supplied sequence numbers (e.g. from `GetShardIterator`) must be
    /// zero-padded to this width before lexicographic comparison against stored
    /// values. Defaults to 21 (PostgreSQL, SQLite, MongoDB).
    fn sequence_number_width(&self) -> usize {
        DEFAULT_SEQ_NUMBER_WIDTH
    }

    /// Validate that a shard exists for the given stream ARN.
    ///
    /// Returns the shard's `EndingSequenceNumber` if the shard exists and
    /// belongs to the stream: `None` while it is open.
    /// Returns `Err(StorageError::TableNotFound)` if the stream or shard does not exist.
    fn validate_shard(
        &self,
        account_id: &str,
        stream_arn: &str,
        shard_id: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>>;

    /// Return the latest sequence number in a shard, or `None` if the shard is empty.
    ///
    /// Used by `GetShardIterator` with `LATEST` to resolve the current position
    /// so that only records written after the iterator was created are returned.
    fn latest_sequence_number(
        &self,
        shard_id: &str,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>>;

    /// Sequence number of the first record in the shard whose creation time
    /// is at or after `at_ms` (milliseconds since the Unix epoch), or `None`
    /// when no stored record qualifies.
    ///
    /// Used by `GetShardIterator` with `AT_TIMESTAMP`. The comparison is
    /// against the stored `created_at`, which every backend takes from the
    /// same clock read as the record's `ApproximateCreationDateTime`.
    fn first_sequence_number_at_or_after(
        &self,
        shard_id: &str,
        at_ms: i64,
    ) -> BoxFuture<'_, Result<Option<String>, StorageError>>;
}

/// Background worker operations that require storage access.
///
/// Covers control-plane transition processing and other periodic maintenance
/// tasks that were previously methods on the concrete `PostgresEngine`.
pub trait WorkerStore: Send + Sync {
    /// Process pending control-plane transitions (CREATING → ACTIVE,
    /// DELETING → deleted). Returns a list of `(table_name, description)`
    /// for each transition that fired.
    fn process_control_plane_transitions(
        &self,
    ) -> BoxFuture<'_, Result<Vec<(String, &'static str)>, StorageError>>;
}

/// Supertrait combining all `DynamoDB` operation traits.
///
/// All storage backends must implement this to provide a complete
/// DynamoDB-compatible API. This trait has NO additional methods beyond
/// the trait bounds — backend-specific concerns belong in `ServerRuntimeHooks`.
pub trait StorageEngine:
    TableEngine
    + DataEngine
    + MetadataEngine
    + StreamEngine
    + BackupCatalog
    + LegacyBackupReader
    + RestoreEngine
    + SnapshotEngine
    + WorkerStore
    + BulkOperationStore
    + Send
    + Sync
{
}

// Blanket implementation: any type implementing all 9 traits is a StorageEngine
impl<T> StorageEngine for T where
    T: TableEngine
        + DataEngine
        + MetadataEngine
        + StreamEngine
        + BackupCatalog
        + LegacyBackupReader
        + RestoreEngine
        + SnapshotEngine
        + WorkerStore
        + BulkOperationStore
        + Send
        + Sync
{
}

/// Supertrait combining all catalog/management operation traits.
///
/// All storage backends must implement this to provide management API
/// functionality (accounts, users, groups, roles, policies, settings, metrics).
pub trait CatalogStore:
    management_store::ManagementStore
    + management_store::AdminStore
    + management_store::PasswordHashStore
    + management_store::SettingsStore
    + management_store::MetricsStore
    + management_store::RateLimitStore
    + authorization_store::AuthorizationStore
    + Send
    + Sync
{
    /// The key holder that this store and its credential store share, or
    /// `None` for a store built with no key. AssumeRole encrypts the session
    /// secret with it before [`management_store::ManagementStore::store_session`].
    ///
    /// The default is `None`; every backend that serves returns its key
    /// holder.
    fn secret_keys(&self) -> Option<&secret_keys::SecretKeys> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Verify that `CatalogStore` is dyn-compatible (object-safe).
    ///
    /// This test ensures all catalog traits use `BoxFuture` instead of RPITIT,
    /// allowing us to use `Arc<dyn CatalogStore>` in the factory pattern.
    #[test]
    fn catalog_store_is_dyn_compatible() {
        // This function just needs to compile - it's never called
        fn _assert_dyn(_: Arc<dyn CatalogStore>) {}
    }
}

/// Compile-time and behaviour guard for a backend that does not implement vector
/// search.
///
/// `MinimalDataEngine` implements only the methods [`DataEngine`] requires. If a
/// vector method loses its default, or a new required method appears, this stops
/// compiling, which is the same breakage an out-of-tree backend crate would hit.
/// That is the property the contract is supposed to have: a backend that has
/// never heard of vector search needs no vector code at all.
///
/// It also pins the runtime half. The default capability must be `false`, so the
/// engine gates vector requests away before they arrive, and the defaulted
/// `search_vectors` must fail rather than return an empty result set, because a
/// silent empty answer to a search is indistinguishable from a table with no
/// matches.
#[cfg(test)]
mod vector_opt_out_tests {
    use super::*;

    struct MinimalDataEngine;

    impl DataEngine for MinimalDataEngine {
        fn scan_key_in_segment(
            &self,
            _key_info: &TableKeyInfo,
            _key: &Item,
            _segment: i64,
            _total_segments: i64,
            _index_name: Option<&str>,
        ) -> BoxFuture<'_, Result<bool, StorageError>> {
            Box::pin(async { Ok(true) })
        }

        fn put_item(
            &self,
            _key_info: &TableKeyInfo,
            _item: Item,
            _return_old: bool,
            _condition: Option<&Expr>,
            _maps: &ExpressionMaps,
            _stream: Option<&StreamCapture>,
        ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
            Box::pin(async { Ok(None) })
        }
        fn put_items_batch(
            &self,
            _key_info: &TableKeyInfo,
            rows: Vec<BatchRow>,
            _stream: Option<&StreamCapture>,
        ) -> BoxFuture<'_, Result<Vec<BatchRowResult>, StorageError>> {
            Box::pin(async move {
                Ok(rows
                    .into_iter()
                    .map(|_| BatchRowResult::Written { old: None })
                    .collect())
            })
        }
        fn bulk_row_outcome(
            &self,
            _account_id: &str,
            _operation_id: &str,
            _file_index: i64,
            _row_index: i64,
        ) -> BoxFuture<'_, Result<Option<RowOutcome>, StorageError>> {
            Box::pin(async { Ok(None) })
        }
        fn delete_bulk_row_outcomes(
            &self,
            _account_id: &str,
            _operation_id: &str,
        ) -> BoxFuture<'_, Result<u64, StorageError>> {
            Box::pin(async { Ok(0) })
        }
        fn get_item(
            &self,
            _key_info: &TableKeyInfo,
            _key: &Item,
        ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
            Box::pin(async { Ok(None) })
        }
        fn delete_item(
            &self,
            _key_info: &TableKeyInfo,
            _key: &Item,
            _return_old: bool,
            _condition: Option<&Expr>,
            _maps: &ExpressionMaps,
            _stream: Option<&StreamCapture>,
        ) -> BoxFuture<'_, Result<Option<Item>, StorageError>> {
            Box::pin(async { Ok(None) })
        }
        fn update_item(
            &self,
            _key_info: &TableKeyInfo,
            _key: &Item,
            _actions: &[UpdateAction],
            _return_old: bool,
            _return_new: bool,
            _condition: Option<&Expr>,
            _maps: &ExpressionMaps,
            _stream: Option<&StreamCapture>,
        ) -> BoxFuture<'_, ItemPairResult> {
            Box::pin(async { Ok((None, None)) })
        }
        fn query(
            &self,
            _key_info: &TableKeyInfo,
            _key_condition: &KeyCondition,
            _maps: &ExpressionMaps,
            _forward: bool,
            _limit: Option<i64>,
            _exclusive_start_key: Option<&Item>,
            _index_name: Option<&str>,
        ) -> BoxFuture<'_, QueryResult> {
            Box::pin(async { Ok((Vec::new(), None)) })
        }
        fn scan(
            &self,
            _key_info: &TableKeyInfo,
            _limit: Option<i64>,
            _exclusive_start_key: Option<&Item>,
            _segment: Option<i64>,
            _total_segments: Option<i64>,
            _index_name: Option<&str>,
        ) -> BoxFuture<'_, QueryResult> {
            Box::pin(async { Ok((Vec::new(), None)) })
        }
        fn transact_get_items(
            &self,
            _ops: &[TransactGetOp<'_>],
        ) -> BoxFuture<'_, Result<Vec<Option<Item>>, StorageError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn transact_write_items(
            &self,
            _ops: &[TransactWriteOp<'_>],
            _idempotency: Option<IdempotencyKey<'_>>,
        ) -> BoxFuture<'_, Result<TransactWriteImages, StorageError>> {
            Box::pin(async { Ok(Vec::new()) })
        }
        fn cleanup_expired_idempotency_tokens(
            &self,
            _max_age_seconds: i64,
        ) -> BoxFuture<'_, Result<u64, StorageError>> {
            Box::pin(async { Ok(0) })
        }
    }

    /// A backend that writes no vector code hands over nothing, so the engine
    /// gates every vector request away before it reaches storage.
    #[test]
    fn a_backend_that_ignores_vector_search_hands_over_nothing() {
        let engine: Box<dyn DataEngine> = Box::new(MinimalDataEngine);
        assert!(engine.as_vector_search().is_none());
    }

    /// A participating backend, proving the other half of the pattern. The point
    /// is enforced at this fixture's definition rather than by an assertion:
    /// `Some(self)` only compiles because `VectorCapableEngine` implements
    /// `VectorSearchEngine`, so a backend cannot advertise vector search without
    /// providing it. That is what the previous boolean capability could not do.
    struct VectorCapableEngine;

    impl VectorSearchEngine for VectorCapableEngine {
        fn search_vectors(&self, _req: VectorSearch<'_>) -> BoxFuture<'_, VectorSearchResult> {
            Box::pin(async {
                Ok(VectorSearchOutput {
                    hits: Vec::new(),
                    distance_function: extenddb_core::types::DistanceFunction::Cosine,
                })
            })
        }
    }

    #[tokio::test]
    async fn a_participating_backend_hands_over_a_working_implementation() {
        let engine = VectorCapableEngine;
        let key_info = TableKeyInfo::default();
        let out = engine
            .search_vectors(VectorSearch {
                key_info: &key_info,
                index_name: "vidx",
                query_vector: &[0.5, 0.5],
                top_k: 10,
                hash_key: None,
                filters: &[],
                item_filter: None,
            })
            .await
            .expect("a participating backend answers a search");
        assert!(out.hits.is_empty());
    }
}
