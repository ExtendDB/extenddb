// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! TTL backfill recovery and expiration worker.
//!
//! - Completes any interrupted `ENABLING` table backfills whose per-table
//!   `lock:ttl_backfill:<table_id>` lease is free.
//! - Sweeps `__extenddb_ttl_index__` shards `0..16` one after the other. Each
//!   shard is read in pages of 100 due entries until no due entry is left, so
//!   one pass handles every due entry; there is no per-pass limit.
//! - Reads each table's TTL status from the catalog once per pass (again only
//!   when a pass spends more than a second on the table) and decides per
//!   entry:
//!   - `ENABLED`: verifies the candidate against the live base item's TTL
//!     attribute (resolving `COMMITTED` 2PC intents) and deletes the item when
//!     its current TTL epoch is in `(0, now_epoch_s]`.
//!   - `ENABLING`: keeps the entry. The backfill and the writes of that window
//!     are filling the index, and the entries are due once the table is
//!     `ENABLED`.
//!   - `DISABLED`: deletes the entry. A later enable does not need it: its
//!     backfill indexes every item that has a TTL value.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use extenddb_core::expression::{CompareOp, Expr, ExpressionMaps, PathElement};
use extenddb_core::metrics::MetricsCollector;
use extenddb_core::types::{AttributeValue, StreamViewType, TimeToLiveStatus, UserIdentity};
use extenddb_storage::error::StorageError;
use extenddb_storage::{CancellationToken, DataEngine, StreamCapture};
use googleapis_tonic_google_bigtable_v2::google::bigtable::v2::{
    MutateRowRequest, Mutation, ReadRowsRequest, RowFilter, RowRange, RowSet, TimestampRange,
    mutation,
    mutation::DeleteFromColumn,
    row_filter::Filter,
    row_range::{EndKey, StartKey},
};

use crate::BigtableEngine;
use crate::data::client::BigtableClient;
pub use crate::data::encoding::ttl_key::TTL_INDEX_TABLE;
use crate::data::item_ops::{
    next_millis_exclusive, parse_ttl_epoch_secs, version_to_timestamp_micros,
};
use crate::engine::{METADATA_CACHE_TTL, SCHEMA_STALENESS_BUDGET, TtlWorkerTable};
use crate::runtime_hooks::run_leased_worker;

const TTL_PRINCIPAL_ID: &str = "dynamodb.amazonaws.com";
const TTL_PRINCIPAL_TYPE: &str = "Service";

pub async fn run(engine: Arc<BigtableEngine>, cadence: Duration, shutdown: CancellationToken) {
    run_with_metrics(engine, cadence, None, shutdown).await;
}

pub async fn run_with_metrics(
    engine: Arc<BigtableEngine>,
    cadence: Duration,
    metrics: Option<Arc<MetricsCollector>>,
    shutdown: CancellationToken,
) {
    tracing::info!("bigtable TTL worker started; cadence={cadence:?}");
    let catalog_client = engine.catalog_client_arc();
    let owner = engine.node_id().to_owned();
    let lease_duration = (cadence * 3).max(Duration::from_secs(30));

    run_leased_worker(
        catalog_client,
        "ttl_worker",
        owner,
        cadence,
        lease_duration,
        shutdown,
        |pass_token| {
            let engine = engine.clone();
            let metrics = metrics.clone();
            async move {
                if let Err(e) =
                    sweep_once_with_token(&engine, metrics.as_deref(), &pass_token).await
                {
                    tracing::warn!("TTL worker sweep error: {e}");
                }
            }
        },
    )
    .await;
    tracing::info!("bigtable TTL worker stopped");
}

/// Run one TTL sweep pass across all 16 shards without metrics collection.
///
/// # Errors
///
/// Returns an error description if reading system clock fails.
pub async fn sweep_once(engine: &BigtableEngine) -> Result<(), String> {
    sweep_once_with_metrics(engine, None).await
}

/// Run one TTL sweep pass across all 16 shards with optional metrics collection.
///
/// # Errors
///
/// Returns an error description if reading system clock fails.
pub async fn sweep_once_with_metrics(
    engine: &BigtableEngine,
    metrics: Option<&MetricsCollector>,
) -> Result<(), String> {
    let token = CancellationToken::new();
    sweep_once_with_token(engine, metrics, &token).await
}

async fn sweep_once_with_token(
    engine: &BigtableEngine,
    metrics: Option<&MetricsCollector>,
    shutdown: &CancellationToken,
) -> Result<(), String> {
    if let Err(e) = engine.resume_enabling_ttl_tables(shutdown).await {
        tracing::warn!("TTL worker backfill recovery error: {e}");
    }
    if shutdown.is_cancelled() {
        return Ok(());
    }

    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(|e| e.to_string())?
            .as_secs(),
    )
    .unwrap_or(i64::MAX);

    let mut tables = PassTables::new();
    for shard in 0..crate::data::encoding::ttl_key::NUM_SHARDS {
        if shutdown.is_cancelled() {
            return Ok(());
        }
        if let Err(e) = sweep_shard(engine, shard, now, metrics, shutdown, &mut tables).await {
            tracing::warn!("TTL worker sweep failed for shard {shard}: {e}");
        }
    }
    Ok(())
}

/// Cached per-pass catalog state for one `(account_id, table_name)`.
struct PassTableEntry {
    table: Option<TtlWorkerTable>,
    read_started_at: std::time::Instant,
    /// `entry_table_id` values already confirmed absent or superseded by a
    /// catalog read started after an entry carrying that id was observed.
    /// Because `table_id` is a unique UUID, a confirmed orphan id never refers
    /// to a table created later, while an unseen `entry_table_id` (or `None`
    /// when the table was cached as absent) forces a fresh catalog read so a
    /// table recreated within [`METADATA_CACHE_TTL`] is observed immediately.
    known_orphan_ids: HashSet<String>,
}

/// The tables that the due entries of one pass belong to, each with the TTL
/// status that the pass read for it (`None`: the table does not exist), the
/// instant its catalog read started, and confirmed orphan `table_id`s.
type PassTables = HashMap<(String, String), PassTableEntry>;

enum PassTableLookup<'a> {
    Present(&'a TtlWorkerTable),
    Absent { read_started_at: std::time::Instant },
}

/// The pass's snapshot of a table, read from the catalog on first use.
///
/// One read serves every entry of the table (and already-confirmed orphan
/// `table_id`s) in the pass. The status is read again when the snapshot is
/// older than [`METADATA_CACHE_TTL`], or immediately when an entry carries an
/// unseen `entry_table_id` that does not match the cached snapshot (or has no
/// `entry_table_id` while the table is cached as absent), preventing a stale
/// absent or old-generation cache entry from deleting entries of a table
/// recreated under the same name.
async fn pass_table<'a>(
    engine: &BigtableEngine,
    tables: &'a mut PassTables,
    account_id: &str,
    table_name: &str,
    entry_table_id: Option<&str>,
    force_refresh: bool,
) -> Result<PassTableLookup<'a>, StorageError> {
    let key = (account_id.to_owned(), table_name.to_owned());
    let fresh_enough = !force_refresh
        && tables.get(&key).is_some_and(|cached| {
            if cached.read_started_at.elapsed() >= METADATA_CACHE_TTL {
                return false;
            }
            match (&cached.table, entry_table_id) {
                (Some(t), Some(tid)) => {
                    tid == t.key_info.table_id || cached.known_orphan_ids.contains(tid)
                }
                (Some(_), None) => true,
                (None, Some(tid)) => cached.known_orphan_ids.contains(tid),
                (None, None) => false,
            }
        });
    if !fresh_enough {
        let read_started_at = std::time::Instant::now();
        let snapshot = engine.ttl_worker_table(account_id, table_name).await?;
        let recorded_at = snapshot
            .as_ref()
            .map_or(read_started_at, |t| t.read_started_at);
        let cached = tables.entry(key.clone()).or_insert_with(|| PassTableEntry {
            table: None,
            read_started_at: recorded_at,
            known_orphan_ids: HashSet::new(),
        });
        if let Some(tid) = entry_table_id
            && snapshot.as_ref().is_none_or(|t| t.key_info.table_id != tid)
        {
            cached.known_orphan_ids.insert(tid.to_owned());
        }
        cached.table = snapshot;
        cached.read_started_at = recorded_at;
    }
    let cached = tables
        .get(&key)
        .ok_or_else(|| StorageError::Internal("pass_table entry missing after insert".into()))?;
    Ok(match cached.table.as_ref() {
        Some(table) => PassTableLookup::Present(table),
        None => PassTableLookup::Absent {
            read_started_at: cached.read_started_at,
        },
    })
}

/// One due row of `__extenddb_ttl_index__`.
struct DueEntry<'a> {
    raw_key: &'a [u8],
    /// Newest cell timestamp of the row as this pass read it.
    idx_ts_micros: i64,
    base_row_key: &'a [u8],
    table_id: Option<&'a str>,
    /// `true` when `raw_key` embeds `table_id`, isolating it physically from
    /// any recreated table with the same name.
    key_scoped_to_table_id: bool,
}

/// Delete a due index entry of a table whose TTL is `DISABLED`, that no longer
/// exists, or whose `table_id` was superseded.
///
/// The delete must not remove an entry that the backfill of a later enable (or
/// a legacy unscoped entry of a table recreated with TTL enabled) wrote: for an
/// unchanged item the backfill writes the very cell that was there before. An
/// enable publishes `ENABLING` and starts its backfill only after the schema
/// visibility fence, so a delete that finishes within [`SCHEMA_STALENESS_BUDGET`]
/// of the status read lands before any backfill write. A delete that took
/// longer—whether it answered `Ok` or failed slowly after Bigtable may have
/// applied it—is followed by a fresh status read, and when the matching table
/// is now `ENABLING` or `ENABLED` the entry of the live item is written again
/// (retrying transient errors and scheduling a recovery record if writes keep
/// failing).
// Justification: disabled/orphan TTL entry retirement handles slow-delete repair retries and schedules durable fallback recovery records on transient failures.
#[allow(clippy::too_many_lines)]
async fn delete_entry_of_disabled_table(
    engine: &BigtableEngine,
    tables: &mut PassTables,
    account_id: &str,
    table_name: &str,
    status_read_at: std::time::Instant,
    entry: &DueEntry<'_>,
) {
    let base_row_key = entry.base_row_key;
    if let Err(e) = delete_ttl_index_entry_up_to(engine, entry.raw_key, entry.idx_ts_micros).await {
        tracing::warn!("TTL delete of stale index entry for {account_id}/{table_name} failed: {e}");
    }
    if status_read_at.elapsed() < SCHEMA_STALENESS_BUDGET {
        return;
    }

    let mut fresh_table: Option<TtlWorkerTable> = None;
    for attempt in 0..3u8 {
        match pass_table(engine, tables, account_id, table_name, entry.table_id, true).await {
            Ok(PassTableLookup::Present(t)) => {
                fresh_table = Some(TtlWorkerTable {
                    key_info: t.key_info.clone(),
                    status: t.status,
                    attribute: t.attribute.clone(),
                    read_started_at: t.read_started_at,
                });
                break;
            }
            Ok(PassTableLookup::Absent { .. }) => return,
            Err(e) => {
                tracing::warn!(
                    table = %table_name,
                    attempt,
                    error = %e,
                    "slow TTL disabled-entry repair could not refresh table status"
                );
                if attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(25 * u64::from(attempt + 1))).await;
                }
            }
        }
    }
    let Some(fresh) = fresh_table else {
        return;
    };
    if entry.key_scoped_to_table_id
        && entry
            .table_id
            .is_some_and(|tid| tid != fresh.key_info.table_id)
    {
        return;
    }
    let (TimeToLiveStatus::Enabling | TimeToLiveStatus::Enabled, Some(ttl_attr)) =
        (fresh.status, fresh.attribute.as_deref())
    else {
        return;
    };
    let base_key = match crate::data::encoding::row_key::decode_key(
        base_row_key,
        &fresh.key_info.key_schema,
    ) {
        Ok(k) => k,
        Err(e) => {
            tracing::warn!(
                table = %table_name,
                error = %e,
                "slow TTL disabled-entry repair could not decode base row key"
            );
            return;
        }
    };

    let mut live_item_ver = None;
    for attempt in 0..3u8 {
        match engine
            .get_item_with_version(&fresh.key_info, &base_key)
            .await
        {
            Ok(pair) => {
                live_item_ver = Some(pair);
                break;
            }
            Err(StorageError::TableNotFound(_)) => return,
            Err(e) => {
                tracing::warn!(
                    table = %table_name,
                    attempt,
                    error = %e,
                    "slow TTL disabled-entry repair base read failed"
                );
                if attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(25 * u64::from(attempt + 1))).await;
                }
            }
        }
    }
    let Some((Some(item), Some(version))) = live_item_ver else {
        return;
    };
    let Some(AttributeValue::N(n)) = item.get(ttl_attr) else {
        return;
    };
    let Some(expiry) = parse_ttl_epoch_secs(n) else {
        return;
    };

    for attempt in 0..3u8 {
        match engine
            .ensure_ttl_index_entry(&fresh.key_info, base_row_key, expiry, version)
            .await
        {
            Ok(()) => return,
            Err(e) => {
                tracing::warn!(
                    table = %table_name,
                    attempt,
                    error = %e,
                    "slow TTL disabled-entry repair failed to restore index entry"
                );
                if attempt < 2 {
                    tokio::time::sleep(Duration::from_millis(25 * u64::from(attempt + 1))).await;
                }
            }
        }
    }
    engine
        .schedule_ttl_index_repair(&fresh.key_info, base_row_key, expiry, version)
        .await;
}

// Justification: per-shard TTL sweep pages chronological index entries, verifies table_id and live item state, emits service stream records, and retires stale entries.
#[allow(clippy::too_many_lines)]
async fn sweep_shard(
    engine: &BigtableEngine,
    shard_id: u8,
    now_epoch_s: i64,
    metrics: Option<&MetricsCollector>,
    shutdown: &CancellationToken,
    tables: &mut PassTables,
) -> Result<(), String> {
    let client = engine.client_ref();
    let mut data = client.data();
    let full_index_table = client.full_table_name(TTL_INDEX_TABLE);

    let end_key = {
        let mut k = Vec::with_capacity(9);
        k.push(shard_id);
        k.extend_from_slice(&now_epoch_s.saturating_add(1).to_be_bytes());
        k
    };

    let limit = 100;
    let mut start_key = {
        let mut k = Vec::with_capacity(9);
        k.push(shard_id);
        k.extend_from_slice(&0i64.to_be_bytes());
        k
    };
    let mut exclude_start = false;

    loop {
        if shutdown.is_cancelled() {
            return Ok(());
        }
        let range = RowRange {
            start_key: Some(if exclude_start {
                StartKey::StartKeyOpen(start_key.clone())
            } else {
                StartKey::StartKeyClosed(start_key.clone())
            }),
            end_key: Some(EndKey::EndKeyOpen(end_key.clone())),
        };

        let req = ReadRowsRequest {
            table_name: full_index_table.clone(),
            app_profile_id: client.app_profile_id.clone().unwrap_or_default(),
            rows_limit: limit,
            rows: Some(RowSet {
                row_keys: vec![],
                row_ranges: vec![range],
            }),
            filter: Some(RowFilter {
                filter: Some(Filter::CellsPerColumnLimitFilter(1)),
            }),
            ..ReadRowsRequest::default()
        };

        let resp = data
            .read_rows(req)
            .await
            .map_err(|e| format!("ReadRows from TTL index: {e}"))?;

        if resp.is_empty() {
            break;
        }
        let batch_len = resp.len();

        let mut last_key = None;

        for (raw_key, cells) in resp {
            if shutdown.is_cancelled() {
                return Ok(());
            }
            last_key = Some(raw_key.clone());
            let idx_ts_micros = cells.iter().map(|c| c.timestamp_micros).max().unwrap_or(0);
            let cell_val = cells
                .iter()
                .find(|c| c.family_name == "d" && c.qualifier.is_empty())
                .map_or(&[][..], |c| c.value.as_slice());

            let key_scoped_to_table_id =
                crate::data::encoding::ttl_key::ttl_key_has_table_id(&raw_key);
            let (_, expiry, account_id, table_name, entry_table_id, base_row_key) =
                match crate::data::encoding::ttl_key::decode_ttl_entry(&raw_key, cell_val) {
                    Ok(decoded) => decoded,
                    Err(e) => {
                        tracing::warn!("failed to decode TTL index key: {e}");
                        continue;
                    }
                };

            if expiry <= 0 || expiry > now_epoch_s {
                continue;
            }

            let table = match pass_table(
                engine,
                tables,
                account_id,
                table_name,
                entry_table_id,
                false,
            )
            .await
            {
                Ok(PassTableLookup::Present(table)) => table,
                // The table is gone: its entries are orphans. A `table_id`-scoped
                // row key is physically disjoint from any recreated table, so it
                // can be retired directly; a legacy unscoped row key falls back
                // to the slow-delete guard in case the name was recreated.
                Ok(PassTableLookup::Absent { read_started_at }) => {
                    if key_scoped_to_table_id {
                        if let Err(e) =
                            delete_ttl_index_entry_up_to(engine, &raw_key, idx_ts_micros).await
                        {
                            tracing::warn!(
                                "TTL delete of orphaned scoped index entry for {account_id}/{table_name} failed: {e}"
                            );
                        }
                    } else {
                        delete_entry_of_disabled_table(
                            engine,
                            tables,
                            account_id,
                            table_name,
                            read_started_at,
                            &DueEntry {
                                raw_key: &raw_key,
                                idx_ts_micros,
                                base_row_key,
                                table_id: entry_table_id,
                                key_scoped_to_table_id,
                            },
                        )
                        .await;
                    }
                    continue;
                }
                Err(e) => {
                    tracing::warn!(
                        "could not read TTL status of table {account_id}/{table_name}: {e}"
                    );
                    continue;
                }
            };

            if entry_table_id.is_some_and(|tid| tid != table.key_info.table_id) {
                if key_scoped_to_table_id {
                    if let Err(e) =
                        delete_ttl_index_entry_up_to(engine, &raw_key, idx_ts_micros).await
                    {
                        tracing::warn!(
                            "TTL delete of superseded scoped index entry for {account_id}/{table_name} failed: {e}"
                        );
                    }
                } else {
                    let status_read_at = table.read_started_at;
                    delete_entry_of_disabled_table(
                        engine,
                        tables,
                        account_id,
                        table_name,
                        status_read_at,
                        &DueEntry {
                            raw_key: &raw_key,
                            idx_ts_micros,
                            base_row_key,
                            table_id: entry_table_id,
                            key_scoped_to_table_id,
                        },
                    )
                    .await;
                }
                continue;
            }

            let key_info = table.key_info.clone();
            let ttl_attr = match (table.status, table.attribute.clone()) {
                (TimeToLiveStatus::Enabled, Some(attr)) => attr,
                // An enable is in progress: its backfill and the writes of
                // this window are filling the index. Keep the entry; it is due
                // again in the pass after the table turns `ENABLED`.
                (TimeToLiveStatus::Enabling, _) | (TimeToLiveStatus::Enabled, None) => continue,
                // TTL is off. A later enable indexes every item with a TTL
                // value again, so the entry is not needed and would only be
                // read again by every pass.
                (TimeToLiveStatus::Disabled | TimeToLiveStatus::Disabling, _) => {
                    let status_read_at = table.read_started_at;
                    delete_entry_of_disabled_table(
                        engine,
                        tables,
                        account_id,
                        table_name,
                        status_read_at,
                        &DueEntry {
                            raw_key: &raw_key,
                            idx_ts_micros,
                            base_row_key,
                            table_id: entry_table_id,
                            key_scoped_to_table_id,
                        },
                    )
                    .await;
                    continue;
                }
            };

            let base_key = match crate::data::encoding::row_key::decode_key(
                base_row_key,
                &key_info.key_schema,
            ) {
                Ok(k) => k,
                Err(e) => {
                    tracing::warn!(
                        "failed to decode base row key for table {account_id}/{table_name}: {e}"
                    );
                    let _ = delete_ttl_index_entry_up_to(engine, &raw_key, idx_ts_micros).await;
                    continue;
                }
            };

            let (live_item, live_ver) =
                match engine.get_item_with_version(&key_info, &base_key).await {
                    Ok((Some(it), ver)) => (it, ver),
                    Ok((None, ver)) => {
                        let bound_ts =
                            idx_ts_micros.max(ver.map_or(0, version_to_timestamp_micros));
                        let _ = delete_ttl_index_entry_up_to(engine, &raw_key, bound_ts).await;
                        continue;
                    }
                    Err(e) => {
                        tracing::warn!("TTL get_item failed in {account_id}/{table_name}: {e}");
                        continue;
                    }
                };

            let bound_ts = idx_ts_micros.max(live_ver.map_or(0, version_to_timestamp_micros));

            let live_ttl_parsed = live_item.get(&ttl_attr).and_then(|v| match v {
                AttributeValue::N(n) => parse_ttl_epoch_secs(n).map(|secs| (secs, n.clone())),
                _ => None,
            });

            let Some((live_secs, live_exp_str)) = live_ttl_parsed else {
                let _ = delete_ttl_index_entry_up_to(engine, &raw_key, bound_ts).await;
                continue;
            };

            if live_secs > now_epoch_s {
                if let Some(lv) = live_ver {
                    let _ = engine
                        .ensure_ttl_index_entry(&key_info, base_row_key, live_secs, lv)
                        .await;
                }
                let _ = delete_ttl_index_entry_up_to(engine, &raw_key, bound_ts).await;
                continue;
            }

            let cond = Expr::Compare {
                left: Box::new(Expr::Path(vec![PathElement::Attribute("#ttl".to_string())])),
                op: CompareOp::Eq,
                right: Box::new(Expr::Placeholder("ttl_exp".to_string())),
            };
            let mut names = HashMap::with_capacity(1);
            names.insert("ttl".to_string(), ttl_attr);
            let mut values = HashMap::with_capacity(1);
            values.insert("ttl_exp".to_string(), AttributeValue::N(live_exp_str));
            let maps = ExpressionMaps::new(names, values);

            let stream_capture = key_info
                .stream_specification
                .as_ref()
                .filter(|s| s.stream_enabled)
                .map(|s| StreamCapture {
                    view_type: s
                        .stream_view_type
                        .unwrap_or(StreamViewType::NewAndOldImages),
                    user_identity: Some(UserIdentity {
                        principal_id: TTL_PRINCIPAL_ID.to_owned(),
                        identity_type: TTL_PRINCIPAL_TYPE.to_owned(),
                    }),
                    region: Arc::from(engine.region()),
                });

            match DataEngine::delete_item(
                engine,
                &key_info,
                &base_key,
                stream_capture.is_some(),
                Some(&cond),
                &maps,
                stream_capture.as_ref(),
            )
            .await
            {
                Ok(_) => {
                    if let Some(m) = metrics {
                        m.record_ttl_deletion(account_id, table_name);
                        let staleness = now_epoch_s.saturating_sub(live_secs).max(0);
                        // Justification: TTL staleness in seconds fits comfortably within f64's 53-bit mantissa for metric histograms.
                        #[allow(clippy::cast_precision_loss)]
                        m.record_ttl_staleness(account_id, table_name, staleness as f64);
                    }
                    let _ = delete_ttl_index_entry_up_to(engine, &raw_key, bound_ts).await;
                }
                Err(StorageError::ConditionFailed(_)) => {
                    let _ = delete_ttl_index_entry_up_to(engine, &raw_key, bound_ts).await;
                }
                Err(e) => {
                    tracing::warn!(
                        "TTL delete of expired item in {account_id}/{table_name} failed: {e}"
                    );
                }
            }
        }

        if i64::try_from(batch_len).unwrap_or(i64::MAX) < limit {
            break;
        }
        if let Some(key) = last_key {
            start_key = key;
            exclude_start = true;
        } else {
            break;
        }
    }
    Ok(())
}

/// Delete cells on `raw_key` in `__extenddb_ttl_index__` stamped at or before
/// `max_inclusive_ts_micros` using a millisecond-aligned `[0, next_millis_exclusive)`
/// `DeleteFromColumn` (never `DeleteFromRow`).
pub(crate) async fn delete_ttl_index_entry_up_to(
    engine: &BigtableEngine,
    raw_key: &[u8],
    max_inclusive_ts_micros: i64,
) -> Result<(), String> {
    let client = engine.client_ref();
    let mut data = client.data();
    let full_index_table = client.full_table_name(TTL_INDEX_TABLE);

    let mutation = Mutation {
        mutation: Some(mutation::Mutation::DeleteFromColumn(DeleteFromColumn {
            family_name: "d".to_string(),
            column_qualifier: vec![],
            time_range: Some(TimestampRange {
                start_timestamp_micros: 0,
                end_timestamp_micros: next_millis_exclusive(max_inclusive_ts_micros),
            }),
        })),
    };

    let req = MutateRowRequest {
        table_name: full_index_table,
        app_profile_id: client.app_profile_id.clone().unwrap_or_default(),
        row_key: raw_key.to_vec(),
        mutations: vec![mutation],
        ..MutateRowRequest::default()
    };
    data.mutate_row(req)
        .await
        .map_err(|e| format!("delete TTL index up_to: {e}"))?;
    Ok(())
}

/// Ensure the `__extenddb_ttl_index__` system table exists on the Bigtable
/// data instance (called from Migration 1 `M0001DataBaseline`).
///
/// # Errors
///
/// Returns [`crate::data::admin::AdminError`] if connecting or creating the table fails.
pub async fn ensure_ttl_index_table(
    client: &BigtableClient,
) -> Result<(), crate::data::admin::AdminError> {
    let mut admin = crate::data::admin::AdminClient::connect(client).await?;
    admin
        .create_table(
            TTL_INDEX_TABLE,
            &[("d", Some(crate::data::admin::gc_max_versions(1)))],
        )
        .await
}
