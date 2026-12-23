// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The TTL sweeper.
//!
//! ExtendDB puts TTL expiry in the *backend*, not the engine, and this file is
//! why worker-based TTL was chosen over Couchbase's native document expiry:
//! DynamoDB's contract says a TTL deletion is an ordinary delete — it appears
//! in the table's stream as a `REMOVE` record with a `Service` user identity.
//! Native expiry would vanish the document without a record. The sweeper
//! instead routes each expiry through [`DataEngine::delete_item`] with a
//! stream capture, so on a stream-enabled table the deletion and its record
//! commit in one bridge transaction like any other delete.
//!
//! The conditional delete re-checks expiry at delete time
//! (`attribute_exists(#ttl) AND #ttl <= :now`), so an item whose TTL was
//! extended between the index scan and the delete survives.
//!
//! Expiry is judged against the cluster's clock, not the API host's: each
//! cycle measures the offset with `NOW_MILLIS()`, and an instance whose clock
//! is more than a minute off does no destructive work. A cycle spends at most
//! [`CYCLE_BUDGET`] sweeping, renews the leader lease as it goes, and starts
//! from a different table each time, so one table with a backlog can neither
//! outlive the lease nor starve the others.

use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use extenddb_core::expression::{CompareOp, Expr, ExpressionMaps, PathElement};
use extenddb_core::metrics::{MetricsCollector, QuerySource};
use extenddb_core::types::{AttributeValue, Item, StreamViewType, TableKeyInfo, UserIdentity};
use extenddb_storage::error::StorageError;
use extenddb_storage::hooks::{CancellationToken, sleep_or_shutdown};
use extenddb_storage::management_store::MetricsStore;
use extenddb_storage::{DataEngine, MetadataEngine, StreamCapture, StreamEngine, TableEngine};
use serde_json::Value;

use crate::catalog::CouchbaseCatalogStore;
use crate::engine::CouchbaseEngine;
use crate::item::{LiftDoc, number_attr_pred, user_attr_expr};
use crate::leader::LeaderLease;

/// 30 seconds keeps expiry latency ≈ one demo beat. DynamoDB itself promises
/// only "typically within 48 hours".
const SCAN_INTERVAL: Duration = Duration::from_secs(30);
/// After a cycle that ran out of budget with expired items left, the next one
/// starts this soon instead of a full interval later.
const BACKLOG_INTERVAL: Duration = Duration::from_secs(1);
const BATCH_SIZE: usize = 100;

/// Sweep time per cycle, below the 90 s leader lease.
const CYCLE_BUDGET: Duration = Duration::from_secs(60);
/// Renew the lease mid-cycle once it is this old, well inside its 90 s TTL.
const LEASE_RENEW_EVERY: Duration = Duration::from_secs(20);
/// An instance whose clock is further than this from the cluster's sweeps
/// nothing and releases the lease to a healthy peer.
const MAX_CLOCK_SKEW_MS: i64 = 60_000;

/// Local metrics retention, in seconds, from `EXTENDDB_METRICS_RETENTION_SECS`.
///
/// Default **24 h** so the console's largest window (`24 hours` / `/metrics?window=
/// LastDay`) is actually served — upstream's own flush worker also keeps 24 h (#184).
/// Metrics are stored as fixed time buckets (a document per metric per one-minute
/// bucket), so 24 h is bounded; the prune is index-bounded. A long-lived demo stack
/// that wants to keep `catalog.metrics` tiny sets this to `3600` (the old value) —
/// see demo/docker-compose.yml. Clamped to [60 s, 7 d].
fn metrics_retention() -> Duration {
    use std::sync::OnceLock;
    static SECS: OnceLock<u64> = OnceLock::new();
    Duration::from_secs(*SECS.get_or_init(|| {
        retention_secs_from(
            std::env::var("EXTENDDB_METRICS_RETENTION_SECS")
                .ok()
                .as_deref(),
        )
    }))
}

/// Pure parse+clamp for [`metrics_retention`]: default 24 h, clamped to [60 s, 7 d],
/// a malformed value falling back to the default.
fn retention_secs_from(var: Option<&str>) -> u64 {
    var.and_then(|v| v.trim().parse::<u64>().ok())
        .map(|s| s.clamp(60, 7 * 24 * 3600))
        .unwrap_or(24 * 3600)
}

/// DynamoDB Streams retain records for 24 hours; match that. Records on a
/// live table are otherwise never pruned (only table deletion stamps a TTL),
/// so `data.stream_records` would grow without bound.
const STREAM_RETENTION_HOURS: i64 = 24;

/// A table with TTL enabled, as the catalog lists it.
pub(crate) struct TtlTarget {
    pub account_id: String,
    pub table_name: String,
    pub table_id: String,
    pub attr: String,
    pub index_ready: bool,
    /// A strong scan found no round 1 deep-wrapped item for `attr` (CB-14).
    pub legacy_body_lifted: bool,
}

/// W1: whether a catalog table document is still the table `table_id` with TTL enabled
/// on `attr`. A table dropped and created again under the same name has another
/// `TableId`; a TTL disable, or a change of attribute, fails the other two checks.
pub(crate) fn ttl_target_matches(doc: &Value, table_id: &str, attr: &str) -> bool {
    let ttl = doc.get("XTtl");
    doc.get("TableId").and_then(Value::as_str) == Some(table_id)
        && ttl.and_then(|t| t.get("enabled")).and_then(Value::as_bool) == Some(true)
        && ttl.and_then(|t| t.get("attr")).and_then(Value::as_str) == Some(attr)
}

/// The `XTtl` member that records [`TtlTarget::legacy_body_lifted`].
pub(crate) const LEGACY_BODY_DONE: &str = "legacy_body_lifted";
/// Documents rewritten per batch by the CB-14 lift.
const LIFT_BATCH: usize = 100;

pub(crate) async fn ttl_cleanup_worker(
    engine: Arc<CouchbaseEngine>,
    metrics: Arc<MetricsCollector>,
    region: Arc<str>,
    shutdown: CancellationToken,
) {
    // Elect one instance to run the sweep at a time. Every operation below is
    // idempotent or CAS-conditional, so this lease is an efficiency measure
    // (avoid N× catalog scans and delete probes across a fleet), not a
    // correctness requirement — a brief double-leader window stays correct.
    let lease = LeaderLease::new(engine.conn.clone(), "ttl-sweeper");
    lease.ensure_collection().await;
    tracing::info!(node = %lease.node_id(), "TTL worker: contending for the sweeper lease");

    let mut pause = SCAN_INTERVAL;
    let mut next_start = 0usize;
    let mut lift = LiftState::default();
    while sleep_or_shutdown(&shutdown, pause).await {
        pause = SCAN_INTERVAL;
        let clock = match ClusterClock::measure(&engine).await {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(
                    "TTL worker: cannot read the cluster clock; skipping this cycle: {e}"
                );
                continue;
            }
        };
        if !clock.skew_ok() {
            tracing::error!(
                "TTL worker: this host's clock is {} ms off the cluster's; \
                 not sweeping from this instance until it is fixed",
                clock.offset_ms
            );
            lease.release().await;
            continue;
        }
        if !lease.try_acquire_at(clock.now_ms()).await {
            tracing::debug!("TTL worker: not the leader this cycle; skipping sweep");
            continue;
        }
        let mut cycle = Cycle {
            lease: &lease,
            clock,
            shutdown: &shutdown,
            budget: CycleBudget::new(mono_ms()),
        };
        match run_cycle(
            &engine,
            &metrics,
            &region,
            &mut cycle,
            &mut next_start,
            &mut lift,
        )
        .await
        {
            Ok(true) => pause = BACKLOG_INTERVAL,
            Ok(false) => {}
            Err(Halt::LeaseLost) => {
                tracing::warn!("TTL worker: lost the sweeper lease mid-cycle; stopping this cycle")
            }
            Err(Halt::Shutdown) => break,
        }
    }
    // Shutting down: hand the lease off so a surviving instance picks up the
    // sweep on its next cycle instead of waiting out the lease TTL.
    lease.release().await;
}

/// One leader cycle: index upkeep, the sweep, then the janitors. `Ok(true)`
/// when the sweep ran out of budget with work left.
async fn run_cycle(
    engine: &CouchbaseEngine,
    metrics: &MetricsCollector,
    region: &Arc<str>,
    cycle: &mut Cycle<'_>,
    next_start: &mut usize,
    lift: &mut LiftState,
) -> Result<bool, Halt> {
    let mut backlog = false;
    let started = Instant::now();
    match engine.ttl_targets().await {
        Ok(targets) => {
            reconcile_ttl_indexes(engine, &targets, cycle).await?;
            // Deletion of expired items goes first; the conversion of round 1 items
            // (CB-14) takes what is left, and at most a third of the cycle.
            backlog =
                sweep_expired_items(engine, metrics, region, &targets, cycle, next_start).await?;
            lift_legacy_items(engine, &targets, cycle, lift).await?;
            metrics.record_worker_success(QuerySource::TtlSweeper, micros(started));
        }
        Err(e) => {
            tracing::warn!("TTL worker: failed to list tables: {e}");
            metrics.record_worker_error(QuerySource::TtlSweeper);
        }
    }
    // Transaction idempotency tokens outlive their 10-minute window as
    // garbage; this sweeper is the natural janitor for them too.
    cycle.keep_lease().await?;
    let started = Instant::now();
    match DataEngine::cleanup_expired_idempotency_tokens(engine, 600).await {
        Ok(_) => metrics.record_worker_success(QuerySource::IdempotencyCleanup, micros(started)),
        Err(e) => {
            tracing::warn!("TTL worker: idempotency-token cleanup failed: {e}");
            metrics.record_worker_error(QuerySource::IdempotencyCleanup);
        }
    }
    // Prune stream records past the retention window so a long-lived
    // streamed table does not grow `data.stream_records` unbounded.
    cycle.keep_lease().await?;
    let started = Instant::now();
    match StreamEngine::cleanup_expired_stream_records(engine, STREAM_RETENTION_HOURS).await {
        Ok(_) => metrics.record_worker_success(QuerySource::StreamCleanup, micros(started)),
        Err(e) => {
            tracing::warn!("TTL worker: stream-record cleanup failed: {e}");
            metrics.record_worker_error(QuerySource::StreamCleanup);
        }
    }
    // Trim the metrics collection to a short window so it does not grow
    // without bound. Same conn as the engine; the store is a thin wrapper.
    cycle.keep_lease().await?;
    let catalog = CouchbaseCatalogStore::new(engine.conn.clone());
    if let Err(e) = catalog.prune_metrics(metrics_retention()).await {
        tracing::warn!("TTL worker: metrics prune failed: {e:?}");
    }
    Ok(backlog)
}

/// Keep every TTL-enabled table's index present and current: build it when
/// the enable-time build failed, re-create it when it was dropped out of band
/// (BW-14), and rebuild one an older release built over TONUMBER of every
/// type (DX-36). Only tables the catalog lists with TTL enabled are touched,
/// and `create_ttl_index` re-checks the catalog around the build, so a
/// deleted or TTL-disabled table never gets an index back.
async fn reconcile_ttl_indexes(
    engine: &CouchbaseEngine,
    targets: &[TtlTarget],
    cycle: &mut Cycle<'_>,
) -> Result<(), Halt> {
    let defs = match engine.ttl_index_defs(None).await {
        Ok(d) => d,
        Err(e) => {
            tracing::warn!("TTL worker: cannot list TTL indexes: {e}");
            return Ok(());
        }
    };
    for t in targets {
        let current = defs
            .get(&t.table_id)
            .is_some_and(|(key, cond)| ttl_index_is_current(key, cond, &t.attr));
        if t.index_ready && current {
            continue;
        }
        if !cycle.keep_going().await? {
            return Ok(());
        }
        if t.index_ready {
            tracing::info!(
                "TTL worker: index for {} is missing or out of date; rebuilding it",
                t.table_name
            );
        }
        if let Err(e) =
            MetadataEngine::create_ttl_index(engine, &t.account_id, &t.table_name, &t.attr).await
        {
            tracing::warn!(
                "TTL worker: index creation deferred for {}: {e}",
                t.table_name
            );
        }
    }
    Ok(())
}

/// `EXTENDDB_LIFT_LEGACY_ITEMS`: whether the sweeper converts round 1 items (CB-14).
/// On by default; `0`/`false`/`no`/`off` holds the conversion, for an operator who
/// wants to keep the option of rolling back to the round 1 build (a converted item
/// reads wrongly there).
pub(crate) const LIFT_LEGACY_ITEMS: &str = "EXTENDDB_LIFT_LEGACY_ITEMS";

/// Strict parse of [`LIFT_LEGACY_ITEMS`]: unset or empty is on.
pub(crate) fn lift_enabled_from(raw: Option<&str>) -> Result<bool, String> {
    match raw.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        None | Some("") | Some("1") | Some("true") | Some("yes") | Some("on") => Ok(true),
        Some("0") | Some("false") | Some("no") | Some("off") => Ok(false),
        Some(_) => Err(format!(
            "{LIFT_LEGACY_ITEMS}='{}' is not a boolean (1/true/yes/on or 0/false/no/off)",
            raw.unwrap_or_default()
        )),
    }
}

fn lift_enabled() -> bool {
    static ON: OnceLock<bool> = OnceLock::new();
    *ON.get_or_init(|| {
        lift_enabled_from(std::env::var(LIFT_LEGACY_ITEMS).ok().as_deref()).unwrap_or(true)
    })
}

/// The lift's share of one cycle: a third of the budget, so converting can never
/// starve the sweep of the cycles after it (the sweep also runs first).
const LIFT_SHARE: Duration = Duration::from_secs(20);
/// Longest a table is left alone after failing: 60 cycles (30 min at 30 s).
const LIFT_MAX_SKIP_CYCLES: u64 = 60;
/// Poison documents named in the log, at most.
const LIFT_POISON_LOG_MAX: usize = 1000;

/// Cycles to skip a table after its `fails`-th failure in a row: 2, 4, 8 ... capped.
pub(crate) fn lift_backoff_cycles(fails: u32) -> u64 {
    (1u64 << fails.clamp(1, 6)).min(LIFT_MAX_SKIP_CYCLES)
}

/// In-memory progress of the CB-14 lift, per table id: where the keyset scan is,
/// whether this pass met a document it could not take, and the failure backoff.
/// Lost on restart, which only costs one repeated scan.
#[derive(Default)]
pub(crate) struct LiftState {
    cycle: u64,
    tables: HashMap<String, LiftTable>,
    poison_logged: std::collections::HashSet<String>,
}

#[derive(Default)]
struct LiftTable {
    after: String,
    unclean: bool,
    fails: u32,
    skip_until: u64,
}

impl LiftState {
    fn begin_cycle(&mut self, live_tables: &[&str]) {
        self.cycle += 1;
        self.tables
            .retain(|tid, _| live_tables.contains(&tid.as_str()));
    }

    /// Whether the table is off its backoff this cycle.
    fn due(&self, tid: &str) -> bool {
        self.tables
            .get(tid)
            .is_none_or(|t| self.cycle >= t.skip_until)
    }

    fn after(&self, tid: &str) -> String {
        self.tables
            .get(tid)
            .map(|t| t.after.clone())
            .unwrap_or_default()
    }

    fn advance(&mut self, tid: &str, last_id: &str) {
        self.tables.entry(tid.to_string()).or_default().after = last_id.to_string();
    }

    /// A document the pass could not take (busy, or an error): the pass is not clean.
    fn mark_unclean(&mut self, tid: &str) {
        self.tables.entry(tid.to_string()).or_default().unclean = true;
    }

    /// A scan error or timeout, or a pass that ended unclean: skip the table for
    /// exponentially more cycles and start its next pass from the beginning.
    fn fail(&mut self, tid: &str) {
        let cycle = self.cycle;
        let t = self.tables.entry(tid.to_string()).or_default();
        t.fails = t.fails.saturating_add(1);
        t.skip_until = cycle + lift_backoff_cycles(t.fails);
        t.after.clear();
        t.unclean = false;
    }

    /// The keyset scan ran dry. `true`: nothing convertible is left, mark the table
    /// (poison documents do not count). `false`: the pass met a busy document, so it
    /// backs off and starts over.
    fn pass_done(&mut self, tid: &str) -> bool {
        if self.tables.get(tid).is_some_and(|t| t.unclean) {
            self.fail(tid);
            false
        } else {
            self.tables.remove(tid);
            true
        }
    }

    /// `true` the first time a poison document is seen (bounded, so a table full of
    /// them cannot grow the set or the log without limit).
    fn first_poison(&mut self, doc_id: &str) -> bool {
        self.poison_logged.len() < LIFT_POISON_LOG_MAX
            && self.poison_logged.insert(doc_id.to_string())
    }
}

/// CB-14: bring the round 1 deep-wrapped items of each TTL table into the current
/// shape, so the TTL index and sweep see their TTL attribute. Runs after the sweep
/// and for at most [`LIFT_SHARE`] of a cycle, checking the budget and renewing the
/// lease before every document. Each pass is a keyset scan (documents in id order,
/// 100 at a time, resuming from `LiftState`), so a document that cannot be converted
/// is skipped (logged once) instead of hiding the ones behind it. Each document is
/// rewritten under its item lease with a CAS replace; the data is the progress, so a
/// crash leaves every document old or new and both are found or read correctly.
/// When a pass runs dry with nothing busy, the table is marked on `XTtl` and never
/// scanned again until TTL is re-enabled; a scan error or timeout, or a pass that met
/// a busy document, backs the table off for exponentially more cycles. Off with
/// `EXTENDDB_LIFT_LEGACY_ITEMS=off`.
async fn lift_legacy_items(
    engine: &CouchbaseEngine,
    targets: &[TtlTarget],
    cycle: &mut Cycle<'_>,
    state: &mut LiftState,
) -> Result<(), Halt> {
    let live: Vec<&str> = targets.iter().map(|t| t.table_id.as_str()).collect();
    state.begin_cycle(&live);
    if !lift_enabled() {
        return Ok(());
    }
    let started = mono_ms();
    let over = |now: u64| now.saturating_sub(started) >= LIFT_SHARE.as_millis() as u64;
    for t in targets
        .iter()
        .filter(|t| t.index_ready && !t.legacy_body_lifted)
    {
        let tid = t.table_id.as_str();
        if !state.due(tid) {
            continue;
        }
        let target = match engine
            .legacy_lift_target(&t.account_id, &t.table_name)
            .await
        {
            Ok(x) => x,
            Err(e) => {
                tracing::warn!("TTL worker: legacy-item lift of {}: {e}", t.table_name);
                state.fail(tid);
                continue;
            }
        };
        // The table of this name may have been dropped and created again since the
        // targets were read: its items are not this target's to convert.
        if target.table_id != tid {
            continue;
        }
        match engine.ensure_legacy_index(&target).await {
            Ok(true) => {}
            // Being built: not a failure, no backoff; ask again next cycle.
            Ok(false) => continue,
            Err(e) => {
                tracing::warn!("TTL worker: legacy-item index of {}: {e}", t.table_name);
                state.fail(tid);
                continue;
            }
        }
        loop {
            if over(mono_ms()) || !cycle.keep_going().await? {
                return Ok(());
            }
            match engine
                .ttl_target_current(&t.account_id, &t.table_name, tid, &t.attr)
                .await
            {
                Ok(true) => {}
                // Dropped, replaced or TTL turned off: leave it to the next cycle.
                Ok(false) => break,
                // A failed re-check read is not a failure of the table: same as the
                // sweep, leave it to the next cycle without backoff.
                Err(e) => {
                    tracing::warn!("TTL worker: cannot re-check {}: {e}", t.table_name);
                    break;
                }
            }
            let after = state.after(tid);
            let ids = match engine.scan_legacy_ids(&target, &after, LIFT_BATCH).await {
                Ok(ids) => ids,
                Err(e) => {
                    tracing::warn!("TTL worker: legacy-item scan of {}: {e}", t.table_name);
                    state.fail(tid);
                    break;
                }
            };
            if ids.is_empty() {
                if state.pass_done(tid)
                    && let Err(e) = engine
                        .mark_legacy_body_lifted(&t.account_id, tid, &t.table_name, &t.attr)
                        .await
                {
                    tracing::warn!(
                        "TTL worker: cannot record the legacy-item lift for {}: {e}",
                        t.table_name
                    );
                }
                break;
            }
            let mut converted = 0usize;
            for id in &ids {
                if over(mono_ms()) || !cycle.keep_going().await? {
                    if converted > 0 {
                        tracing::info!(
                            "TTL worker: {converted} round 1 item(s) of {} brought to the \
                             current layout",
                            t.table_name
                        );
                    }
                    return Ok(());
                }
                match engine.lift_legacy_doc(&target, id).await {
                    Ok(LiftDoc::Converted) => converted += 1,
                    Ok(LiftDoc::Settled) => {}
                    Ok(LiftDoc::Poison) => {
                        if state.first_poison(id) {
                            tracing::warn!(
                                "TTL worker: item document {id} of {} is in the round 1 \
                                 layout but cannot be converted; skipping it",
                                t.table_name
                            );
                        }
                    }
                    Ok(LiftDoc::Busy) => state.mark_unclean(tid),
                    Err(e) => {
                        tracing::warn!("TTL worker: legacy-item lift of {id}: {e}");
                        state.mark_unclean(tid);
                    }
                }
                state.advance(tid, id);
            }
            if converted > 0 {
                tracing::info!(
                    "TTL worker: {converted} round 1 item(s) of {} brought to the current layout",
                    t.table_name
                );
            }
        }
    }
    Ok(())
}

/// Delete expired items per table in batches of [`BATCH_SIZE`], reading further
/// batches of a table while they keep deleting items, starting at a different table
/// each cycle. `Ok(true)` when the budget ran out first.
async fn sweep_expired_items(
    engine: &CouchbaseEngine,
    metrics: &MetricsCollector,
    region: &Arc<str>,
    targets: &[TtlTarget],
    cycle: &mut Cycle<'_>,
    next_start: &mut usize,
) -> Result<bool, Halt> {
    // DynamoDB stamps TTL deletions with this identity in stream records.
    let ttl_identity = UserIdentity {
        identity_type: "Service".to_owned(),
        principal_id: "dynamodb.amazonaws.com".to_owned(),
    };

    let mut tables: Vec<&TtlTarget> = targets.iter().filter(|t| t.index_ready).collect();
    if tables.is_empty() {
        return Ok(false);
    }
    tables.sort_by(|a, b| (&a.account_id, &a.table_name).cmp(&(&b.account_id, &b.table_name)));
    let n = tables.len();
    let start = *next_start % n;
    *next_start = start + 1;

    for i in 0..n {
        let pos = (start + i) % n;
        let t = tables[pos];
        // A batch that deleted something means more may be waiting: read the next
        // one (CB-15, CB-64). The table is done once a batch comes back empty, or
        // deletes nothing (items that keep failing their re-check must not spin the
        // loop), and the cycle budget and the lease renewal below still bound the
        // whole cycle.
        let mut first = true;
        loop {
            if !cycle.keep_going().await? {
                // Out of budget before this table was reached, or after it had its
                // turn (then the tables behind it go first next cycle).
                *next_start = if first { pos } else { pos + 1 };
                return Ok(true);
            }
            first = false;
            let table_name = &t.table_name;
            // W1: the targets are a minute old at worst. Before each batch, make sure
            // the name still means this table with TTL on this attribute.
            match engine
                .ttl_target_current(&t.account_id, table_name, &t.table_id, &t.attr)
                .await
            {
                Ok(true) => {}
                Ok(false) => break,
                Err(e) => {
                    tracing::warn!("TTL worker: cannot re-check {table_name}: {e}");
                    metrics.record_worker_error(QuerySource::TtlSweeper);
                    break;
                }
            }
            // One `now` per table, from the cluster clock, for both the index
            // scan and the delete-time re-check.
            let now_epoch = cycle.clock.now_ms() / 1000;
            let items = match engine
                .find_expired_items_at(
                    &t.account_id,
                    table_name,
                    &t.attr,
                    BATCH_SIZE,
                    now_epoch,
                    Some(&t.table_id),
                )
                .await
            {
                Ok(items) => items,
                Err(e) => {
                    tracing::warn!("TTL worker: find expired failed for {table_name}: {e}");
                    metrics.record_worker_error(QuerySource::TtlSweeper);
                    break;
                }
            };
            if items.is_empty() {
                break;
            }

            let key_info =
                match TableEngine::table_key_info(engine, &t.account_id, table_name).await {
                    Ok(ki) => ki,
                    Err(e) => {
                        tracing::warn!("TTL worker: key info failed for {table_name}: {e}");
                        break;
                    }
                };

            // The table was replaced between the re-check and here: nothing found
            // above belongs to it.
            if key_info.table_id != t.table_id {
                break;
            }
            let view_type = stream_view_type(&key_info);
            let (condition_expr, maps) = build_ttl_condition(&t.attr, now_epoch);

            let mut deleted = 0usize;
            let mut stop = None;
            for item in &items {
                match cycle.keep_going().await {
                    Ok(true) => {}
                    Ok(false) => {
                        stop = Some(Ok(true));
                        break;
                    }
                    Err(h) => {
                        stop = Some(Err(h));
                        break;
                    }
                }
                let key: Item = key_info
                    .key_schema
                    .iter()
                    .filter_map(|ks| {
                        item.get(&ks.attribute_name)
                            .map(|v| (ks.attribute_name.clone(), v.clone()))
                    })
                    .collect();

                let stream = view_type.map(|vt| StreamCapture {
                    view_type: vt,
                    user_identity: Some(ttl_identity.clone()),
                    region: region.clone(),
                });

                match DataEngine::delete_item(
                    engine,
                    &key_info,
                    &key,
                    false,
                    Some(&condition_expr),
                    &maps,
                    stream.as_ref(),
                )
                .await
                {
                    // The item's TTL moved or it was deleted — nothing to do.
                    Err(StorageError::ConditionFailed(_)) => {}
                    Err(e) => {
                        tracing::warn!("TTL worker: delete failed for {table_name}: {e}");
                    }
                    Ok(_) => {
                        deleted += 1;
                        metrics.record_ttl_deletion(&t.account_id, table_name);
                        if let Some(s) = staleness_secs(item, &t.attr, now_epoch) {
                            metrics.record_ttl_staleness(&t.account_id, table_name, s);
                        }
                    }
                }
            }
            if deleted > 0 {
                tracing::info!("TTL worker: deleted {deleted} expired item(s) from {table_name}");
            }
            if let Some(stop) = stop {
                // The rest of this table waits for the next cycle, after the
                // tables behind it have had their turn.
                *next_start = pos + 1;
                return stop;
            }
            if !read_next_batch(items.len(), deleted) {
                break;
            }
        }
    }
    Ok(false)
}

/// Whether a table's next batch is worth reading: the batch returned rows and it
/// made progress (items that keep failing their re-check must not spin the loop;
/// they wait for the next cycle). A SHORT batch is not proof the table is
/// drained: the batch query runs without a scan consistency, so its index scan can
/// come back a row or more short while expired items are still waiting (a batch of
/// 99 seven times in two runs of 3,000 expired items, CB-64). Only an empty batch,
/// or one that deleted nothing, ends the table's sweep.
fn read_next_batch(batch_len: usize, deleted: usize) -> bool {
    batch_len > 0 && deleted > 0
}

/// Why a cycle stopped before its end.
#[derive(Debug, PartialEq, Eq)]
enum Halt {
    /// The lease could not be renewed: another instance may be sweeping now.
    LeaseLost,
    Shutdown,
}

/// The running cycle: its budget, the lease it renews, and the clock it uses.
struct Cycle<'a> {
    lease: &'a LeaderLease,
    clock: ClusterClock,
    shutdown: &'a CancellationToken,
    budget: CycleBudget,
}

impl Cycle<'_> {
    /// Checkpoint before a unit of sweep work: `Ok(true)` to go on,
    /// `Ok(false)` once the budget is spent, `Err` to stop the cycle now.
    async fn keep_going(&mut self) -> Result<bool, Halt> {
        if self.budget.exhausted(mono_ms()) {
            return Ok(false);
        }
        self.keep_lease().await?;
        Ok(true)
    }

    /// Renew the lease if it is due; `Err` if it was lost or the server is
    /// shutting down (so the worker releases the lease on its way out).
    async fn keep_lease(&mut self) -> Result<(), Halt> {
        if self.shutdown.is_cancelled() {
            return Err(Halt::Shutdown);
        }
        let now = mono_ms();
        if self.budget.renew_due(now) {
            if !self.lease.try_acquire_at(self.clock.now_ms()).await {
                return Err(Halt::LeaseLost);
            }
            self.budget.renewed(now);
        }
        Ok(())
    }
}

/// A cycle's time budget and lease-renewal schedule, on a monotonic
/// millisecond clock passed in by the caller.
#[derive(Debug, Clone, Copy)]
struct CycleBudget {
    start_ms: u64,
    renewed_ms: u64,
}

impl CycleBudget {
    /// A cycle that starts at `now_ms`, right after acquiring the lease.
    fn new(now_ms: u64) -> Self {
        Self {
            start_ms: now_ms,
            renewed_ms: now_ms,
        }
    }

    fn exhausted(&self, now_ms: u64) -> bool {
        now_ms.saturating_sub(self.start_ms) >= CYCLE_BUDGET.as_millis() as u64
    }

    fn renew_due(&self, now_ms: u64) -> bool {
        now_ms.saturating_sub(self.renewed_ms) >= LEASE_RENEW_EVERY.as_millis() as u64
    }

    fn renewed(&mut self, now_ms: u64) {
        self.renewed_ms = now_ms;
    }
}

/// The cluster's clock as seen from this host: host time plus the offset
/// measured against the query service at the start of the cycle.
#[derive(Debug, Clone, Copy)]
struct ClusterClock {
    offset_ms: i64,
}

impl ClusterClock {
    async fn measure(engine: &CouchbaseEngine) -> Result<Self, StorageError> {
        let before = host_now_ms();
        let rows = engine.conn.rows("SELECT RAW NOW_MILLIS()").await?;
        let after = host_now_ms();
        let cluster = rows
            .first()
            .and_then(Value::as_f64)
            .ok_or_else(|| StorageError::Internal("NOW_MILLIS() returned no number".into()))?;
        Ok(Self::from_sample(before, cluster as i64, after))
    }

    /// The offset of a cluster reading taken between two host readings,
    /// assuming the reading was taken halfway.
    fn from_sample(host_before_ms: u64, cluster_ms: i64, host_after_ms: u64) -> Self {
        let mid = (host_before_ms / 2 + host_after_ms / 2) as i64;
        Self {
            offset_ms: cluster_ms - mid,
        }
    }

    fn now_ms(&self) -> u64 {
        (host_now_ms() as i64 + self.offset_ms).max(0) as u64
    }

    fn skew_ok(&self) -> bool {
        self.offset_ms.abs() <= MAX_CLOCK_SKEW_MS
    }
}

use crate::clock::unix_ms_u64 as host_now_ms;

/// Milliseconds on a monotonic clock (since the first call).
fn mono_ms() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_millis() as u64
}

fn micros(since: Instant) -> f64 {
    since.elapsed().as_micros() as f64
}

/// How long past its expiry an item was deleted, for `TtlDeletionStaleness`.
fn staleness_secs(item: &Item, ttl_attribute: &str, now_epoch: u64) -> Option<f64> {
    match item.get(ttl_attribute) {
        Some(AttributeValue::N(n)) => n
            .parse::<f64>()
            .ok()
            .map(|ttl| (now_epoch as f64 - ttl).max(0.0)),
        _ => None,
    }
}

fn stream_view_type(key_info: &TableKeyInfo) -> Option<StreamViewType> {
    key_info.stream_specification.as_ref().and_then(|spec| {
        if spec.stream_enabled {
            spec.stream_view_type
        } else {
            None
        }
    })
}

/// DynamoDB TTL ignores an expiry timestamp more than five years in the past
/// (a value in milliseconds or a mistaken constant must not wipe a table); such
/// items are never deleted.
pub(crate) const TTL_MAX_AGE_SECS: u64 = 5 * 365 * 24 * 60 * 60;

/// The oldest expiry timestamp TTL still acts on at `now_epoch`.
pub(crate) fn ttl_floor(now_epoch: u64) -> u64 {
    now_epoch.saturating_sub(TTL_MAX_AGE_SECS)
}

/// The TTL value as the index keys it: numeric, whether stored as a JSON
/// number or as the exact string of a number too wide for a double.
fn ttl_value_expr(alias: &str, attr: &str) -> String {
    format!("TONUMBER({})", user_attr_expr(alias, attr))
}

/// "The TTL attribute holds a DynamoDB Number" (TTL ignores every other
/// type, DX-36). Compared to TRUE so the planner matches it against the
/// index condition as one term and still pushes LIMIT into the index scan.
fn ttl_number_pred(alias: &str, attr: &str) -> String {
    format!("({} = TRUE)", number_attr_pred(alias, attr))
}

/// DDL for a table's TTL index: partial on the table and on Number values,
/// keyed on the numeric TTL value. Shares its expressions with
/// [`ttl_sweep_statement`] so the optimizer serves the sweep from it.
/// Carries the configured GSI replica count (none at the default 0).
pub(crate) fn ttl_index_ddl(keyspace: &str, table_id: &str, attr: &str) -> String {
    format!(
        "CREATE INDEX `idx_ttl_{table_id}` ON {keyspace}({key}) \
         WHERE `_xdb`.`tid` = '{tid}' AND {num}{replicas}",
        key = ttl_value_expr("", attr),
        tid = crate::conn::escape(table_id),
        num = ttl_number_pred("", attr),
        replicas = crate::conn::index_replica_with(),
    )
}

/// The sweep query: expired Number TTL values in `[floor, now]`, at most
/// `limit` rows. Each row is the document id plus a document holding only the
/// key attributes, the TTL attribute and the type sidecar — enough for
/// `document_to_item` to rebuild the key — instead of the whole item.
pub(crate) fn ttl_sweep_statement(
    keyspace: &str,
    table_id: &str,
    attr: &str,
    key_attrs: &[&str],
    now_epoch: u64,
    limit: usize,
) -> String {
    let floor = ttl_floor(now_epoch);
    let mut names: Vec<&str> = key_attrs.to_vec();
    if !names.contains(&attr) {
        names.push(attr);
    }
    // An attribute named `_xdb` is carried by the shadow below.
    let fields: String = names
        .iter()
        .filter(|n| **n != crate::item::F_XDB)
        .map(|n| format!("'{}': {}, ", crate::conn::escape(n), user_attr_expr("t", n)))
        .collect();
    let v = ttl_value_expr("t", attr);
    format!(
        "SELECT META(t).id AS id, {{{fields}'_xdb': {{'ddb': t.`_xdb`.`ddb`, \
         'shadow': t.`_xdb`.`shadow`, 'shadow_ddb': t.`_xdb`.`shadow_ddb`}}}} AS doc \
         FROM {keyspace} t WHERE t.`_xdb`.`tid` = '{tid}' AND {num} \
         AND {v} <= {now_epoch} AND {v} >= {floor} LIMIT {limit}",
        tid = crate::conn::escape(table_id),
        num = ttl_number_pred("t", attr),
    )
}

/// Decode sweep rows one by one. A row that does not decode is returned as
/// `(document id, error)` instead of failing the batch (FM-27).
pub(crate) fn decode_expired_rows(rows: &[Value]) -> (Vec<Item>, Vec<(String, String)>) {
    let mut items = Vec::new();
    let mut bad = Vec::new();
    for r in rows {
        let id = r
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("?")
            .to_string();
        match r.get("doc") {
            Some(doc) => match crate::item::document_to_item(doc) {
                Ok(item) => items.push(item),
                Err(e) => bad.push((id, e.to_string())),
            },
            None => bad.push((id, "row has no document".into())),
        }
    }
    (items, bad)
}

/// Whether an existing `idx_ttl_<tid>` (its index key and condition as
/// `system:indexes` renders them) is the one [`ttl_index_ddl`] builds for
/// `attr`. The comparison ignores case, quoting, parentheses and spacing.
pub(crate) fn ttl_index_is_current(index_key: &str, condition: &str, attr: &str) -> bool {
    fn norm(s: &str) -> String {
        s.to_lowercase()
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '.' || *c == '/')
            .collect()
    }
    norm(index_key) == norm(&ttl_value_expr("", attr))
        && norm(condition).contains(&norm(&ttl_number_pred("", attr)))
}

/// `attribute_exists(#ttl) AND #ttl <= :now AND #ttl >= :floor` — the delete
/// re-verifies expiry against the live document, exactly as DynamoDB's sweeper
/// does, including its five-year floor ([`TTL_MAX_AGE_SECS`]).
fn build_ttl_condition(ttl_attribute: &str, now_epoch: u64) -> (Expr, ExpressionMaps) {
    let ttl_path = vec![PathElement::Attribute("#ttl".to_owned())];
    let condition_expr = Expr::And(
        Box::new(Expr::And(
            Box::new(Expr::Function {
                name: "attribute_exists".to_owned(),
                args: vec![Expr::Path(ttl_path.clone())],
            }),
            Box::new(Expr::Compare {
                left: Box::new(Expr::Path(ttl_path.clone())),
                op: CompareOp::Le,
                right: Box::new(Expr::Placeholder("now".to_owned())),
            }),
        )),
        Box::new(Expr::Compare {
            left: Box::new(Expr::Path(ttl_path)),
            op: CompareOp::Ge,
            right: Box::new(Expr::Placeholder("floor".to_owned())),
        }),
    );

    let mut names = HashMap::new();
    names.insert("ttl".to_owned(), ttl_attribute.to_owned());
    let mut values = HashMap::new();
    values.insert("now".to_owned(), AttributeValue::N(now_epoch.to_string()));
    values.insert(
        "floor".to_owned(),
        AttributeValue::N(ttl_floor(now_epoch).to_string()),
    );

    (condition_expr, ExpressionMaps::new(names, values))
}

#[cfg(test)]
mod lift_tests {
    use super::*;

    fn state() -> LiftState {
        let mut s = LiftState::default();
        s.begin_cycle(&["t1", "t2"]);
        s
    }

    #[test]
    fn backoff_doubles_from_two_cycles_and_stops_at_thirty_minutes() {
        let got: Vec<u64> = (1..=9).map(lift_backoff_cycles).collect();
        assert_eq!(got, vec![2, 4, 8, 16, 32, 60, 60, 60, 60]);
        assert_eq!(lift_backoff_cycles(0), 2);
        assert_eq!(lift_backoff_cycles(u32::MAX), 60);
    }

    #[test]
    fn a_failed_table_is_skipped_for_the_backoff_and_others_are_not() {
        let mut s = state();
        s.advance("t1", "doc9");
        s.fail("t1");
        assert!(!s.due("t1"));
        assert!(s.due("t2"));
        assert_eq!(s.after("t1"), "", "a failure restarts the pass");
        s.begin_cycle(&["t1", "t2"]);
        assert!(!s.due("t1"), "2 cycles: the next one is still skipped");
        s.begin_cycle(&["t1", "t2"]);
        assert!(s.due("t1"));
        // A second failure in a row waits longer.
        s.fail("t1");
        for _ in 0..3 {
            s.begin_cycle(&["t1"]);
            assert!(!s.due("t1"));
        }
        s.begin_cycle(&["t1"]);
        assert!(s.due("t1"));
        // A table that is no longer a target is forgotten.
        s.begin_cycle(&["t2"]);
        assert!(s.due("t1") && s.after("t1").is_empty());
    }

    #[test]
    fn a_clean_pass_marks_the_table_and_a_busy_one_backs_off() {
        let mut s = state();
        s.advance("t1", "a");
        assert!(s.pass_done("t1"), "poison documents do not block the mark");
        let mut s = state();
        s.advance("t1", "a");
        s.mark_unclean("t1");
        assert!(!s.pass_done("t1"));
        assert!(!s.due("t1"));
        assert_eq!(s.after("t1"), "");
    }

    #[test]
    fn the_scan_resumes_after_the_last_document_it_handled() {
        let mut s = state();
        assert_eq!(s.after("t1"), "");
        s.advance("t1", "k1");
        s.advance("t1", "k2");
        assert_eq!(s.after("t1"), "k2");
        assert_eq!(s.after("t2"), "");
    }

    #[test]
    fn a_poison_document_is_logged_once_and_the_set_is_bounded() {
        let mut s = state();
        assert!(s.first_poison("d1"));
        assert!(!s.first_poison("d1"));
        for i in 0..LIFT_POISON_LOG_MAX {
            s.first_poison(&format!("x{i}"));
        }
        assert!(!s.first_poison("one-too-many"));
        assert!(s.poison_logged.len() <= LIFT_POISON_LOG_MAX);
    }

    #[test]
    fn a_replaced_or_retargeted_table_is_not_the_sweep_target() {
        use serde_json::json;
        let doc = json!({"TableId": "t1", "XTtl": {"enabled": true, "attr": "exp"}});
        assert!(ttl_target_matches(&doc, "t1", "exp"));
        // Dropped and created again under the same name: another table id.
        assert!(!ttl_target_matches(&doc, "t2", "exp"));
        // TTL disabled, or moved to another attribute, or never enabled.
        let off = json!({"TableId": "t1", "XTtl": {"enabled": false, "attr": "exp"}});
        assert!(!ttl_target_matches(&off, "t1", "exp"));
        assert!(!ttl_target_matches(&doc, "t1", "other"));
        assert!(!ttl_target_matches(&json!({"TableId": "t1"}), "t1", "exp"));
    }

    #[test]
    fn the_lift_knob_is_on_by_default_and_parsed_strictly() {
        for on in [None, Some(""), Some("1"), Some("TRUE"), Some(" on ")] {
            assert_eq!(lift_enabled_from(on), Ok(true), "{on:?}");
        }
        for off in [Some("0"), Some("false"), Some("No"), Some("off")] {
            assert_eq!(lift_enabled_from(off), Ok(false), "{off:?}");
        }
        let e = lift_enabled_from(Some("maybe")).unwrap_err();
        assert!(e.contains("EXTENDDB_LIFT_LEGACY_ITEMS"));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::expression::evaluate_condition;
    use extenddb_core::types::{KeySchemaElement, KeyType, ScalarAttributeType};
    use serde_json::json;

    #[test]
    fn metrics_retention_defaults_to_24h_and_clamps() {
        assert_eq!(retention_secs_from(None), 24 * 3600); // deployment default
        assert_eq!(retention_secs_from(Some("3600")), 3600); // the demo's 1 h
        assert_eq!(retention_secs_from(Some("not-a-number")), 24 * 3600); // malformed → default
        assert_eq!(retention_secs_from(Some("5")), 60); // clamped up to the 60 s floor
        assert_eq!(retention_secs_from(Some("99999999")), 7 * 24 * 3600); // clamped to the 7 d ceiling
    }

    #[test]
    fn a_batch_that_made_progress_reads_the_next_batch() {
        // CB-15: 100 deletions per table per cycle was the old ceiling.
        assert!(read_next_batch(BATCH_SIZE, 1));
        assert!(read_next_batch(BATCH_SIZE, BATCH_SIZE));
        // CB-64: a batch one row short (the index scan is not bounded) is not the end.
        assert!(read_next_batch(BATCH_SIZE - 1, BATCH_SIZE - 1));
        assert!(read_next_batch(1, 1));
        assert!(!read_next_batch(0, 0), "empty batch: drained");
        assert!(!read_next_batch(BATCH_SIZE, 0), "no progress: next cycle");
        assert!(!read_next_batch(5, 0), "no progress: next cycle");
    }

    fn expires_at(ts: i64) -> Item {
        let mut item = Item::new();
        item.insert("pk".into(), AttributeValue::S("k".into()));
        item.insert("exp".into(), AttributeValue::N(ts.to_string()));
        item
    }

    #[test]
    fn delete_condition_honours_the_five_year_floor() {
        let now: u64 = 1_791_000_000;
        let (cond, maps) = build_ttl_condition("exp", now);
        let eligible = |ts: i64| evaluate_condition(&cond, &expires_at(ts), &maps).unwrap();
        let n = now as i64;
        assert!(eligible(n - 3600), "expired an hour ago");
        assert!(eligible(n), "expires right now");
        assert!(!eligible(n + 60), "not yet expired");
        assert!(eligible(ttl_floor(now) as i64), "exactly five years old");
        assert!(
            !eligible(n - 6 * 365 * 24 * 3600),
            "older than five years: ignored"
        );
        assert!(!eligible(1000), "1970 timestamp: ignored");
        let mut no_ttl = expires_at(0);
        no_ttl.remove("exp");
        assert!(!evaluate_condition(&cond, &no_ttl, &maps).unwrap());
    }

    #[test]
    fn delete_condition_rejects_non_number_ttl_values() {
        // TTL only acts on Numbers: a numeric-looking string, a boolean or a
        // number set must never pass the delete-time re-check (DX-36).
        let now: u64 = 1_791_000_000;
        let (cond, maps) = build_ttl_condition("exp", now);
        for v in [
            AttributeValue::S((now - 3600).to_string()),
            AttributeValue::S("123".into()),
            AttributeValue::Bool(true),
            AttributeValue::NS([(now - 3600).to_string()].into_iter().collect()),
        ] {
            let mut item = expires_at(0);
            item.insert("exp".into(), v.clone());
            assert!(
                !evaluate_condition(&cond, &item, &maps).unwrap(),
                "{v:?} passed the re-check"
            );
        }
    }

    #[test]
    fn sweep_selects_only_number_ttl_values_with_the_index_expressions() {
        let ks = "`b`.`data`.`items`";
        let ddl = ttl_index_ddl(ks, "t1", "exp");
        let sql = ttl_sweep_statement(ks, "t1", "exp", &["pk"], 1_791_000_000, 100);
        let num = "((IS_NUMBER(`exp`) OR ARRAY_CONTAINS(`_xdb`.`ddb`.`n`, '/exp') OR (`_xdb`.`ddb`).`/exp` = 'n') = TRUE)";
        assert_eq!(
            ddl,
            format!(
                "CREATE INDEX `idx_ttl_t1` ON {ks}(TONUMBER(`exp`)) WHERE `_xdb`.`tid` = 't1' AND {num}"
            )
        );
        // The sweep restates the index condition and ranges over the index key.
        let tnum = num
            .replace("`exp`", "t.`exp`")
            .replace("`_xdb`.`ddb`", "t.`_xdb`.`ddb`");
        assert!(
            sql.contains(&format!("t.`_xdb`.`tid` = 't1' AND {tnum}")),
            "{sql}"
        );
        assert!(
            sql.contains("TONUMBER(t.`exp`) <= 1791000000 AND TONUMBER(t.`exp`) >= 1633320000"),
            "{sql}"
        );
        assert!(sql.ends_with("LIMIT 100"), "{sql}");
        // No bare TONUMBER range without the Number predicate (the DX-36 shape).
        assert_eq!(sql.matches("IS_NUMBER(").count(), 1, "{sql}");
        // Only key fields, the TTL value and the sidecar are fetched.
        assert!(
            sql.contains("{'pk': t.`pk`, 'exp': t.`exp`, '_xdb': {'ddb': t.`_xdb`.`ddb`"),
            "{sql}"
        );
        assert!(!sql.contains("RAW t"), "{sql}");
    }

    #[test]
    fn ttl_attribute_named_xdb_uses_the_shadow_path() {
        // DX-37: an attribute named `_xdb` is stored at `_xdb.shadow._xdb`,
        // with its own sidecar at `_xdb.shadow_ddb._xdb`.
        assert_eq!(user_attr_expr("", "exp"), "`exp`");
        assert_eq!(user_attr_expr("t", "_xdb"), "t.`_xdb`.`shadow`.`_xdb`");
        let ddl = ttl_index_ddl("ks", "t1", "_xdb");
        assert!(
            ddl.contains("ON ks(TONUMBER(`_xdb`.`shadow`.`_xdb`))"),
            "{ddl}"
        );
        assert!(
            ddl.contains("ARRAY_CONTAINS(`_xdb`.`shadow_ddb`.`_xdb`.`n`, '')"),
            "{ddl}"
        );
        let sql = ttl_sweep_statement("ks", "t1", "_xdb", &["pk"], 1_791_000_000, 100);
        assert!(
            sql.contains("TONUMBER(t.`_xdb`.`shadow`.`_xdb`) <= 1791000000"),
            "{sql}"
        );
        // Not projected at the top level, where it would collide with the machinery.
        assert!(!sql.contains("'_xdb': t."), "{sql}");
    }

    #[test]
    fn hostile_ttl_attribute_names_stay_one_identifier() {
        // SC-05: Couchbase honours `\` escapes inside back-quotes, so a name
        // ending in `\` must not re-quote the rest of the statement.
        for attr in ["a\\", "a\\` OR TRUE OR `x", "x`) ; DROP INDEX y ; --"] {
            let ddl = ttl_index_ddl("ks", "t1", attr);
            let sql = ttl_sweep_statement("ks", "t1", attr, &["pk"], 1_791_000_000, 100);
            let q = crate::conn::quote_ident(attr);
            assert!(ddl.contains(&format!("TONUMBER({q})")), "{ddl}");
            assert!(sql.contains(&format!("TONUMBER(t.{q}) <= ")), "{sql}");
            // Outside the quoted identifiers and string literals the statement
            // is the fixed shape.
            let lit = crate::conn::escape(attr);
            // The v3.2 map arm accesses the sidecar by the attribute's pointer as a
            // quoted identifier (`sidecar`.`/attr`); mask it too. These attrs have no
            // `/`/`~`, so the pointer is `/` + the name.
            let ptr_id = crate::conn::quote_ident(&format!("/{attr}"));
            let skeleton = |s: &str| {
                s.replace(&ptr_id, "<id>")
                    .replace(&q, "<id>")
                    .replace(&format!("'/{lit}'"), "<lit>")
                    .replace(&format!("'{lit}'"), "<lit>")
            };
            assert!(
                !skeleton(&ddl).contains("OR TRUE") && !skeleton(&ddl).contains("DROP"),
                "{ddl}"
            );
            assert!(
                !skeleton(&sql).contains("OR TRUE") && !skeleton(&sql).contains("DROP"),
                "{sql}"
            );
        }
    }

    fn schema() -> (Vec<KeySchemaElement>, Vec<(String, ScalarAttributeType)>) {
        (
            vec![KeySchemaElement {
                attribute_name: "pk".into(),
                key_type: KeyType::Hash,
            }],
            vec![("pk".into(), ScalarAttributeType::S)],
        )
    }

    /// What the sweep query's `doc` projection yields for a stored item.
    fn project(doc: &Value, names: &[&str]) -> Value {
        let xdb = doc.get("_xdb").unwrap();
        let mut out = serde_json::Map::new();
        for n in names {
            if let Some(v) = doc.get(*n).filter(|_| *n != "_xdb") {
                out.insert((*n).to_string(), v.clone());
            }
        }
        let mut side = serde_json::Map::new();
        for k in ["ddb", "shadow", "shadow_ddb"] {
            if let Some(v) = xdb.get(k) {
                side.insert(k.to_string(), v.clone());
            }
        }
        out.insert("_xdb".into(), Value::Object(side));
        Value::Object(out)
    }

    #[test]
    fn projected_rows_decode_keys_and_wide_ttl_values() {
        // The projection's field names must match the item encoder: a wide
        // Number TTL (kept as a flagged string) and an `_xdb` TTL attribute
        // both come back as Numbers, with the key.
        let (ks, types) = schema();
        let wide = "1791000000.000000000000000000000000001";
        for attr in ["exp", "_xdb"] {
            let mut item = Item::new();
            item.insert("pk".into(), AttributeValue::S("k1".into()));
            item.insert(attr.into(), AttributeValue::N(wide.into()));
            item.insert("big".into(), AttributeValue::S("x".repeat(1000)));
            let (_, doc) = crate::item::item_to_document(&item, &ks, &types).unwrap();
            let rows = vec![json!({"id": "k1", "doc": project(&doc, &["pk", attr])})];
            let (got, bad) = decode_expired_rows(&rows);
            assert!(bad.is_empty(), "{bad:?}");
            assert_eq!(got[0].get("pk"), Some(&AttributeValue::S("k1".into())));
            assert_eq!(
                got[0].get(attr),
                Some(&AttributeValue::N(wide.into())),
                "{attr}"
            );
            assert!(
                !got[0].contains_key("big"),
                "only key and TTL fields are fetched"
            );
            // The flag the Number predicate looks for is where the encoder put it:
            // the v3.2 sidecar maps the attribute's pointer → its type tag ("n").
            let sidecar = if attr == "_xdb" {
                &doc["_xdb"]["shadow_ddb"]["_xdb"]
            } else {
                &doc["_xdb"]["ddb"]
            };
            let ptr = if attr == "_xdb" { "" } else { "/exp" };
            assert_eq!(sidecar.get(ptr), Some(&json!("n")), "{doc}");
        }
    }

    #[test]
    fn one_undecodable_row_is_skipped_not_fatal() {
        // FM-27: [good, bad, good] yields the two good keys and one warning.
        let good = |pk: &str| json!({"id": pk, "doc": {"pk": pk, "exp": 1, "_xdb": {}}});
        let bad = json!({"id": "bad", "doc": {"pk": "x", "_xdb": {"ddb": {"b": ["/pk"]}}}});
        let (items, warnings) = decode_expired_rows(&[good("e1"), bad, good("e2")]);
        assert_eq!(items.len(), 2);
        assert_eq!(items[1].get("pk"), Some(&AttributeValue::S("e2".into())));
        assert_eq!(warnings.len(), 1);
        assert_eq!(warnings[0].0, "bad");
    }

    #[test]
    fn index_definitions_are_recognised_as_current_or_stale() {
        // Renderings as system:indexes reports them on CB 8.5. The v3.2 predicate adds
        // the map arm `((`_xdb`.`ddb`).`/exp`) = "n"` after the legacy ARRAY_CONTAINS arm.
        let old_key = "to_number(`exp`)";
        let old_cond = "((`_xdb`.`tid`) = \"t1\")";
        // A pre-v3.2 TTL index: array arm only, no map arm.
        let v31_cond = "(((`_xdb`.`tid`) = \"t1\") and ((is_number(`exp`) or \
                        array_contains(((`_xdb`.`ddb`).`n`), \"/exp\")) = true))";
        let new_cond = "(((`_xdb`.`tid`) = \"t1\") and ((is_number(`exp`) or \
                        array_contains(((`_xdb`.`ddb`).`n`), \"/exp\") or \
                        (((`_xdb`.`ddb`).`/exp`) = \"n\")) = true))";
        assert!(ttl_index_is_current(old_key, new_cond, "exp"));
        assert!(
            !ttl_index_is_current(old_key, old_cond, "exp"),
            "pre-fix TONUMBER index must be rebuilt"
        );
        // A v3.1 (array-only) index is stale under v3.2 — it must be rebuilt to add the
        // map arm, or a v3.2-written wide-number TTL attribute would never be indexed.
        assert!(
            !ttl_index_is_current(old_key, v31_cond, "exp"),
            "v3.1 array-only TTL index must be rebuilt for v3.2"
        );
        assert!(
            !ttl_index_is_current(old_key, new_cond, "exp2"),
            "index on another attribute"
        );
        assert!(!ttl_index_is_current(
            "to_number(`exp2`)",
            &new_cond.replace("exp", "exp2"),
            "exp"
        ));
        assert!(ttl_index_is_current(
            "to_number(`ttl.at`)",
            "(((`_xdb`.`tid`) = \"t1\") and ((is_number(`ttl.at`) or \
             array_contains(((`_xdb`.`ddb`).`n`), \"/ttl.at\") or \
             (((`_xdb`.`ddb`).`/ttl.at`) = \"n\")) = true))",
            "ttl.at"
        ));
        assert!(ttl_index_is_current(
            "to_number(((`_xdb`.`shadow`).`_xdb`))",
            "(((`_xdb`.`tid`) = \"t1\") and ((is_number(((`_xdb`.`shadow`).`_xdb`)) or \
             array_contains((((`_xdb`.`shadow_ddb`).`_xdb`).`n`), \"\") or \
             ((((`_xdb`.`shadow_ddb`).`_xdb`).['']) = \"n\")) = true))",
            "_xdb"
        ));
    }

    #[test]
    fn cycle_budget_and_lease_renewal_on_a_fake_clock() {
        let mut b = CycleBudget::new(1_000);
        assert!(!b.exhausted(1_000) && !b.renew_due(1_000));
        assert!(!b.renew_due(20_999), "renewed less than 20 s ago");
        assert!(b.renew_due(21_000));
        b.renewed(21_000);
        assert!(!b.renew_due(40_999) && b.renew_due(41_000));
        assert!(!b.exhausted(60_999), "59.999 s into the cycle");
        assert!(b.exhausted(61_000), "the 60 s budget is spent");
        // Renewals every 20 s keep the 90 s lease alive through any step
        // shorter than 70 s.
        assert!(LEASE_RENEW_EVERY.as_secs() + 70 <= crate::leader::LEASE_TTL_SECS);
        assert!(CYCLE_BUDGET.as_secs() < crate::leader::LEASE_TTL_SECS);
    }

    #[test]
    fn clock_skew_guard() {
        // The cluster read lands halfway between the two host reads.
        let c = ClusterClock::from_sample(1_000_000, 1_000_150, 1_000_200);
        assert_eq!(c.offset_ms, 50);
        assert!(c.skew_ok());
        assert!(ClusterClock::from_sample(0, 60_000, 0).skew_ok());
        assert!(
            !ClusterClock::from_sample(600_000, 0, 600_000).skew_ok(),
            "host 10 min ahead"
        );
        assert!(
            !ClusterClock::from_sample(0, 60_001, 0).skew_ok(),
            "host a minute behind"
        );
        // A host 10 min ahead, corrected, sees the cluster's time.
        let ahead = ClusterClock {
            offset_ms: -600_000,
        };
        let drift = host_now_ms() as i64 - 600_000 - ahead.now_ms() as i64;
        assert!(drift.abs() < 1_000, "{drift}");
    }

    #[test]
    fn staleness_is_seconds_past_expiry() {
        let item = expires_at(1_791_000_000 - 90);
        assert_eq!(staleness_secs(&item, "exp", 1_791_000_000), Some(90.0));
        assert_eq!(staleness_secs(&item, "other", 1_791_000_000), None);
    }
}
