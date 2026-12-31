// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Shared Couchbase connection.
//!
//! One cluster handle, shared by the storage engine, the catalog store and the
//! credential store. Upstream forbids in-process caching of database state, so
//! this caches nothing — it is a connection and the keyspace names derived from
//! configuration.

use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crate::resilience::{
    CallKind, Decision, Resilience, Watchdog, deadline_error, next_probe_wait,
};
use couchbase::authenticator::PasswordAuthenticator;
use couchbase::cluster::Cluster;
use couchbase::collection::Collection;
use couchbase::durability_level::DurabilityLevel;
use couchbase::error::ErrorKind;
use couchbase::options::cluster_options::{ClusterOptions, TlsOptions};
use couchbase::options::diagnostic_options::PingOptions;
use couchbase::options::kv_options::{InsertOptions, RemoveOptions, ReplaceOptions, UpsertOptions};
use couchbase::options::query_options::{QueryOptions, ScanConsistency};
use couchbase::results::diagnostics::PingState;
use couchbase::service_type::ServiceType;
use extenddb_storage::error::StorageError;
use futures::StreamExt;
use serde_json::Value;

pub const CATALOG_SCOPE: &str = "catalog";
pub const DATA_SCOPE: &str = "data";

/// KV and query calls that missed their deadline, since the process started.
static DEADLINE_HITS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// SDK connections the watchdog has replaced, since the process started.
static CLUSTER_REBUILDS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// A KV call missed its deadline: wakes the watchdog loop early
/// ([`resilience::next_probe_wait`]). `notify_one` keeps at most one permit, so
/// a burst of overruns is one early probe.
static PROBE_NOW: tokio::sync::Notify = tokio::sync::Notify::const_new();

tokio::task_local! {
    /// Set by a KV mutation of the running task whose outcome is unknown
    /// (a deadline overrun, or an SDK error that does not prove the write was
    /// refused). Scoped by [`with_kv_outcome`].
    static KV_WRITE_UNKNOWN: std::sync::atomic::AtomicBool;
}

/// Run `fut` and report whether any KV mutation it made (in this task, not in
/// a task it spawned) ended with an unknown outcome: it may still be applied
/// by the server though the caller saw an error. A plain write holds its item's
/// lease across this and must not release it as "not committed" then.
pub(crate) async fn with_kv_outcome<T>(fut: impl std::future::Future<Output = T>) -> (T, bool) {
    KV_WRITE_UNKNOWN
        .scope(std::sync::atomic::AtomicBool::new(false), async {
            let out = fut.await;
            let unknown = KV_WRITE_UNKNOWN.with(|f| f.load(Ordering::Acquire));
            (out, unknown)
        })
        .await
}

fn note_kv_write_unknown() {
    // Outside a `with_kv_outcome` scope there is nobody to tell.
    let _ = KV_WRITE_UNKNOWN.try_with(|f| f.store(true, Ordering::Release));
}

/// Note on the running task's [`with_kv_outcome`] scope that a KV mutation may
/// still apply: it missed its deadline (`Err`), or its answer does not prove it
/// was refused ([`KvAnswer::write_unknown`]). Reads change nothing.
pub(crate) fn record_kv_outcome<T: KvAnswer>(kind: CallKind, out: &Result<T, StorageError>) {
    if kind == CallKind::Write && out.as_ref().map_or(true, KvAnswer::write_unknown) {
        note_kv_write_unknown();
    }
}

/// What a KV call's answer says about a mutation that got one.
pub(crate) trait KvAnswer {
    /// An error that does not prove the write was refused.
    fn write_unknown(&self) -> bool;
}

impl<R> KvAnswer for Result<R, couchbase::error::Error> {
    fn write_unknown(&self) -> bool {
        match self {
            Ok(_) => false,
            Err(e) => {
                crate::resilience::write_outcome(e.kind())
                    == crate::resilience::WriteOutcome::Unknown
            }
        }
    }
}

/// How many calls missed a storage deadline since the process started.
pub fn storage_deadline_hits() -> u64 {
    DEADLINE_HITS.load(Ordering::Relaxed)
}

pub use crate::cluster_clock::{Status as ClockStatus, status as clock_status};

/// How many times the watchdog replaced the SDK connection since the process started.
pub fn storage_cluster_rebuilds() -> u64 {
    CLUSTER_REBUILDS.load(Ordering::Relaxed)
}

/// Keys of the last KV probe round that did not answer, and the round's size
/// (L1). `(0, N)` is healthy, `(N, N)` is down, anything between is the degraded
/// state (a data node unreachable). The gauge an operator reads, since a
/// degraded pod stays "healthy" to Kubernetes by design.
static KV_PROBE_FAILED_KEYS: std::sync::atomic::AtomicUsize =
    std::sync::atomic::AtomicUsize::new(0);

/// True while the last probe round was degraded. Calls that overrun on the
/// dead node's keys then do not ask for an early probe: the watchdog already
/// knows, and each early probe would otherwise cost a full probe deadline.
static KV_DEGRADED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// `(failed, total)` KV probe keys of the watchdog's last round; `(0, 16)` until
/// the first round has run.
pub fn storage_kv_probe_failed_keys() -> (usize, usize) {
    (KV_PROBE_FAILED_KEYS.load(Ordering::Relaxed), KV_PROBE_KEYS)
}

/// Set by the watchdog while its KV probe fails and cleared when one answers
/// (a failing query probe does not set it): KV calls then use the shorter
/// [`Resilience::effective_kv_deadline`].
static STORAGE_SUSPECT: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// What the real KV traffic says about the connection (see
/// [`crate::resilience::KvLiveness`]): fed by every KV call, read by the watchdog.
static KV_LIVENESS: std::sync::Mutex<crate::resilience::KvLiveness> =
    std::sync::Mutex::new(crate::resilience::KvLiveness::new_const());

fn kv_liveness_note(answered: bool) {
    if let Ok(mut l) = KV_LIVENESS.lock() {
        let now = std::time::Instant::now();
        if answered {
            l.answered(now);
        } else {
            l.missed(now);
        }
    }
}

fn kv_liveness_wedged() -> bool {
    KV_LIVENESS
        .lock()
        .is_ok_and(|l| l.wedged(std::time::Instant::now()))
}

fn kv_liveness_reset() {
    if let Ok(mut l) = KV_LIVENESS.lock() {
        l.reset();
    }
}

/// What a rebuild of the SDK connection needs; never logged or printed.
struct ConnectParams {
    endpoint: String,
    username: String,
    password: String,
    tls: TlsTrust,
    limit: std::time::Duration,
}

/// The SDK cluster handle, replaceable at run time (CB-02). The hot path takes
/// the read lock only to clone the `Arc` (no await while it is held); the
/// watchdog takes the write lock only to swap. A call that started on the old
/// cluster finishes or fails by its deadline on it.
pub(crate) struct ClusterCell {
    cur: RwLock<Arc<Cluster>>,
    params: ConnectParams,
}

impl ClusterCell {
    fn new(cluster: Cluster, params: ConnectParams) -> Self {
        ClusterCell {
            cur: RwLock::new(Arc::new(cluster)),
            params,
        }
    }

    pub(crate) fn get(&self) -> Arc<Cluster> {
        // A poisoned lock still holds a valid Arc: nothing panics while writing it.
        self.cur.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    fn swap(&self, new: Arc<Cluster>) -> Arc<Cluster> {
        std::mem::replace(
            &mut *self.cur.write().unwrap_or_else(|p| p.into_inner()),
            new,
        )
    }
}

/// A KV collection that keeps its cluster alive. The SDK's `Collection` holds
/// only a weak reference to the connection, so a handle taken from a temporary
/// `Arc<Cluster>` stops working (`ClusterDropped`) the moment the watchdog swaps
/// the cell and drops the last strong reference, even for a call that has not
/// yet started. This handle owns the `Arc` for as long as the handle (and so the
/// call made through it) lives; the old cluster is dropped when the last call
/// on it ends.
pub struct KvHandle {
    collection: Collection,
    _cluster: Arc<Cluster>,
}

impl std::ops::Deref for KvHandle {
    type Target = Collection;
    fn deref(&self) -> &Collection {
        &self.collection
    }
}

/// How often a standing degraded state is logged again.
const DEGRADED_REWARN: std::time::Duration = std::time::Duration::from_secs(600);

/// Exit status of the opt-in `EXTENDDB_STORAGE_EXIT_AFTER` exit (EX_TEMPFAIL).
const STORAGE_EXIT_CODE: i32 = 75;

/// Which half of a probe failed. Only a KV failure makes the KV deadline shorter
/// ([`kv_probe_failed`]): a slow or unavailable query service says nothing about
/// whether a durable KV write that takes 8 s will still succeed, and cutting its
/// deadline would report an "outcome unknown" for a write that was about to land.
#[derive(Debug, PartialEq, Eq)]
enum ProbeFailure {
    Kv(String),
    /// The query half failed; the KV half's verdict is kept, because a
    /// rebuild compares against it.
    Query(String, KvVerdict),
}

impl ProbeFailure {
    fn message(self) -> String {
        match self {
            ProbeFailure::Kv(m) | ProbeFailure::Query(m, _) => m,
        }
    }
}

/// Whether a probe's outcome is a KV failure: what [`STORAGE_SUSPECT`] follows.
fn kv_probe_failed(probe: &Result<KvVerdict, ProbeFailure>) -> bool {
    matches!(probe, Err(ProbeFailure::Kv(_)))
}

/// The KV verdict of a probe outcome (a failed query half still has one).
fn verdict_of(probe: &Result<KvVerdict, ProbeFailure>) -> KvVerdict {
    match probe {
        Ok(v) | Err(ProbeFailure::Query(_, v)) => *v,
        Err(ProbeFailure::Kv(_)) => KvVerdict::Down,
    }
}

/// How the watchdog's state machine sees one probe round, as
/// `(ok, kv_ok)` for [`Watchdog::probe_split`].
/// * Up: `(true, true)`.
/// * Degraded: `(false, true)`. It counts as a failed round, so after
///   `EXTENDDB_WATCHDOG_FAILURES` of them in a row the connection is rebuilt (some
///   keys answering and some not is also what a wedged connection to one node
///   looks like, and a rebuild repairs that), with the usual backoff; an Up round
///   in between resets the count. `kv_ok` is true, so the exit clock never runs:
///   a restart cannot bring a data node back.
/// * Down: `(false, false)`: rebuild and the exit clock.
/// * Query failure over a non-Down KV: `(false, true)`, as before.
fn round_inputs(probe: &Result<KvVerdict, ProbeFailure>) -> (bool, bool) {
    match probe {
        Ok(KvVerdict::Up) => (true, true),
        Ok(KvVerdict::Degraded { .. }) | Err(ProbeFailure::Query(..)) => (false, true),
        Ok(KvVerdict::Down) | Err(ProbeFailure::Kv(_)) => (false, false),
    }
}

/// How many probe keys answered under `v`.
fn keys_answering(v: KvVerdict) -> usize {
    match v {
        KvVerdict::Up => KV_PROBE_KEYS,
        KvVerdict::Down => 0,
        KvVerdict::Degraded { failed, total } => total.saturating_sub(failed),
    }
}

/// Whether a fresh connection that probed as `fresh` should replace the current
/// one that probed as `old`: it must be fully up, or answer more keys. A
/// rebuild never swaps in a connection that is no better, so a dead node (which
/// every new connection sees too) causes no churn and no downgrade.
fn rebuild_improves(old: KvVerdict, fresh: KvVerdict) -> bool {
    fresh == KvVerdict::Up || keys_answering(fresh) > keys_answering(old)
}

/// How many different keys one KV probe reads (L1). The keys hash to different
/// vBuckets and so, on a multi-node cluster, to different data nodes. With two
/// data nodes the chance that all of them sit on one node is 2^-15.
const KV_PROBE_KEYS: usize = 16;

/// The key the `i`-th KV probe reads. None of them exists.
fn probe_key(i: usize) -> String {
    format!("__watchdog_probe_{i}__")
}

/// What one round of KV probes says about the key-value service (L1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum KvVerdict {
    /// Every key answered.
    Up,
    /// Some keys answered and some did not: the cluster serves part of its
    /// keyspace (typically one data node is down and not failed over). A
    /// restart of this process cannot repair that, and the keys that answer are
    /// served normally, so it is not an outage: neither the rebuild nor the exit
    /// clock follows it. It is logged.
    Degraded { failed: usize, total: usize },
    /// No key answered: the connection (or the whole cluster) is gone. This is
    /// what a wedged SDK connection looks like, and the only KV state the
    /// rebuild and the exit follow.
    Down,
}

/// Decide from the per-key outcomes of one probe round (`true` = the key's
/// read answered, even with "not found"). Pure, so tests can walk every case.
pub(crate) fn kv_verdict(answered: &[bool]) -> KvVerdict {
    let total = answered.len();
    let failed = answered.iter().filter(|a| !**a).count();
    if failed == 0 {
        KvVerdict::Up
    } else if failed == total {
        KvVerdict::Down
    } else {
        KvVerdict::Degraded { failed, total }
    }
}

/// One probe of a cluster: KV reads of [`KV_PROBE_KEYS`] keys that do not exist
/// (a missing document, scope or collection still proves the KV path answers),
/// all at once, and `SELECT RAW 1` on the query service, each under `deadline`.
/// KV is a failure only when [`kv_verdict`] says `Down`; a partial answer is
/// returned as `Ok(Degraded)`.
async fn probe_cluster(
    cluster: &Cluster,
    bucket: &str,
    deadline: std::time::Duration,
) -> Result<KvVerdict, ProbeFailure> {
    let coll = cluster
        .bucket(bucket)
        .scope(CATALOG_SCOPE)
        .collection("accounts");
    let reads = (0..KV_PROBE_KEYS).map(|i| {
        let coll = &coll;
        async move {
            let key = probe_key(i);
            match tokio::time::timeout(deadline, coll.get(key, None)).await {
                Err(_) => Err(format!("no answer within {}ms", deadline.as_millis())),
                Ok(Ok(_)) => Ok(()),
                Ok(Err(e))
                    if matches!(
                        e.kind(),
                        ErrorKind::DocumentNotFound
                            | ErrorKind::ScopeNotFound
                            | ErrorKind::CollectionNotFound
                    ) =>
                {
                    Ok(())
                }
                Ok(Err(e)) => Err(e.to_string()),
            }
        }
    });
    let outcomes = futures::future::join_all(reads).await;
    let answered: Vec<bool> = outcomes.iter().map(Result::is_ok).collect();
    let verdict = kv_verdict(&answered);
    if verdict == KvVerdict::Down {
        let first = outcomes
            .into_iter()
            .find_map(Result::err)
            .unwrap_or_default();
        return Err(ProbeFailure::Kv(format!(
            "KV probe: all {KV_PROBE_KEYS} keys failed, first: {first}"
        )));
    }
    let query = async {
        let mut result = cluster
            .query(
                "SELECT RAW 1".to_string(),
                Some(QueryOptions::new().server_timeout(deadline)),
            )
            .await
            .map_err(|e| e.to_string())?;
        let mut rows = Box::pin(result.rows::<Value>());
        while let Some(r) = rows.next().await {
            r.map_err(|e| e.to_string())?;
        }
        Ok::<(), String>(())
    };
    match tokio::time::timeout(deadline, query).await {
        Err(_) => Err(ProbeFailure::Query(
            format!("query probe: no answer within {}ms", deadline.as_millis()),
            verdict,
        )),
        Ok(r) => r
            .map(|()| verdict)
            .map_err(|e| ProbeFailure::Query(format!("query probe: {e}"), verdict)),
    }
}

#[derive(Clone)]
pub struct CouchbaseConn {
    /// The SDK cluster, swappable: the watchdog replaces it when the SDK's KV
    /// client stops reconnecting (CB-02). Shared by every clone.
    cluster: Arc<ClusterCell>,
    /// Deadlines and watchdog settings (CB-02).
    limits: Resilience,
    bucket: String,
    /// Synchronous-replication durability required of every KV mutation, or
    /// `None` for in-memory-on-active-only. GA default is `majority`; the demo
    /// runs a single-node 0-replica bucket where any level > none is
    /// impossible, so it sets `EXTENDDB_DURABILITY=none`.
    durability: Option<DurabilityLevel>,
    /// Drives query-service ACID transactions over the REST query API, pinned to
    /// one query node per transaction (the high-level SDK's `QueryOptions` cannot
    /// pin, and a query transaction must stay on the node that ran `BEGIN WORK`).
    /// This is what lets the native transaction backend run correctly on a
    /// multi-node cluster — replacing the Java sidecar entirely.
    query_txn: Arc<QueryTxn>,
}

/// A transaction handle: the query node that owns the transaction, and its txid.
/// Serialized as `node_url\u{1}txid` into the opaque "txid" string the engine
/// threads through `conn`'s txn methods, so the engine needs no change to pin.
const TXN_SEP: char = '\u{1}';

/// REST client for query-service transactions, with query-node discovery so each
/// transaction can be pinned to a single node.
struct QueryTxn {
    http: reqwest::Client,
    scheme: &'static str, // "http" or "https"
    user: String,
    pass: String,
    seed_host: String, // host from the connection string (no port)
    /// Every seed host of the connection string (IPv6 bracketed, no port), for
    /// the REST fallbacks when the first seed is down.
    seeds: Vec<String>,
    /// `network=external` was requested: use nodes' alternate addresses.
    external: bool,
    /// The SDK cluster, whose topology (SRV, IPv6, alternate addresses, TLS
    /// ports) is the primary source of query-node endpoints.
    cluster: Arc<ClusterCell>,
    /// Discovered query-node base URLs (`<scheme>://<host>:<port>`); lazily filled
    /// by `discover`, falling back to the seed hosts.
    nodes: RwLock<Vec<String>>,
    rr: AtomicUsize, // round-robin cursor across nodes
    /// `durability_level` request param for `BEGIN WORK` (`none` when KV
    /// durability is off — omitting it would mean the query default, majority).
    durability: Option<&'static str>,
    /// `txtimeout` for `BEGIN WORK` (`EXTENDDB_TXN_TIMEOUT`).
    txtimeout: std::time::Duration,
    /// `atrcollection` for `BEGIN WORK`: the ExtendDB-owned collection that holds
    /// the transaction records, instead of `_default._default`. Cleared if the
    /// collection cannot be created (the query default then applies).
    atr_collection: RwLock<Option<String>>,
}

/// Collection (in the data scope) that holds query-transaction ATRs and the
/// client record.
pub const TXN_ATR_COLLECTION: &str = "txn_atr";

/// The HTTP client's timeout sits this far above `txtimeout`, so a statement or
/// COMMIT the query service is still allowed to finish is never cut off by the
/// client first (which would make a COMMIT's outcome unknown).
pub const TXN_HTTP_SLACK: std::time::Duration = std::time::Duration::from_secs(15);

/// How long a waiter lets a fence `ROLLBACK WORK` (CB-16) run before it gives
/// up and keeps waiting for `commit_by`.
const FENCE_ROLLBACK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// The answer to a fence `ROLLBACK WORK` ([`CouchbaseConn::rollback_txn_fenced`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FenceRollback {
    /// The query service rolled the transaction back: it can never commit.
    RolledBack,
    /// 17004: the node does not hold the transaction. It ended or never
    /// existed there; a commit that already passed its commit point looks the
    /// same, so this proves nothing.
    NotPresent,
    /// Node unknown or unreachable, timeout, or any other error.
    Unavailable,
}

/// How a query-transaction request failed, which decides what the caller may
/// safely do next. Read from the query service's error `code` and the
/// transaction `cause {raise, retry}` (CB 8.x).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnFailure {
    /// Lost to a concurrent writer: a CAS mismatch at COMMIT (`cause.retry`), a
    /// concurrent creator (`Duplicate Key` at COMMIT) or a write-write conflict.
    /// Nothing committed; re-read and retry.
    Conflict,
    /// The transaction outlived its `txtimeout` (17010, or `cause.raise =
    /// expired`). Nothing committed.
    Expired,
    /// The query node no longer holds the transaction (17004 `transaction ...
    /// is not present`): it expired, or the node restarted. At a statement
    /// nothing committed (same as `Expired`); at COMMIT the node may have
    /// restarted after the commit point, so the outcome is unknown and the
    /// caller must treat it as ambiguous.
    NotPresent,
    /// The outcome is unknown (`cause.raise = commit_ambiguous`, or the request
    /// was sent and no answer came back). A COMMIT in this state may have
    /// applied, so it must never be re-applied blindly.
    Ambiguous,
    /// Committed; only the unstaging of some documents is left to the query
    /// service's cleanup (`cause.raise = failed_post_commit`).
    PostCommit,
    /// A document is nested deeper than the transaction can stage it (the KV
    /// sub-document `value too deep`, status 204). Retrying cannot help.
    TooDeep,
    /// A statement other than COMMIT was sent and got no readable answer (a
    /// timeout, a reset, a bad body). The COMMIT was never sent, so nothing
    /// committed and the client may retry (503). The same loss at COMMIT is
    /// `Ambiguous`.
    Unanswered,
    /// A definite failure: nothing committed (`cause.raise = failed`, a refused
    /// connection, a local error), and retrying will not help.
    Fatal,
    /// The query service refused or aborted for lack of a resource (request or
    /// transaction memory quota, node resource limits). At a statement nothing
    /// committed and the client may retry later (503); at COMMIT the outcome
    /// is unknown (`Ambiguous`).
    ResourceLimit,
    /// An error this classifier does not recognise. At a statement it is a hard
    /// failure like `Fatal`; at COMMIT the outcome is unknown, because an
    /// unrecognised error may follow the commit point (a node dying mid-COMMIT
    /// answers with whatever it can), so COMMIT treats it as `Ambiguous`.
    Unrecognised,
}

/// A failed query-transaction request, classified.
#[derive(Debug, Clone)]
pub struct TxnError {
    pub failure: TxnFailure,
    /// Diagnostic text (code and cause included); for logs, not for clients.
    pub message: String,
}

impl From<TxnError> for StorageError {
    /// For callers that only propagate: each class maps to the error a client
    /// should see if nothing handles it, and the engine matches these variants
    /// to tell a lost race (`TransactionConflict`) and an expired transaction
    /// (`Transient`) from a hard failure.
    fn from(e: TxnError) -> Self {
        match e.failure {
            TxnFailure::Conflict => {
                StorageError::TransactionConflict("Transaction is ongoing for the item".to_string())
            }
            TxnFailure::Expired
            | TxnFailure::NotPresent
            | TxnFailure::ResourceLimit
            | TxnFailure::Unanswered => StorageError::Transient(e.message),
            TxnFailure::TooDeep => StorageError::Validation(
                "Item is nested too deeply to be written in a transaction \
                 (Couchbase sub-document depth limit)"
                    .to_string(),
            ),
            TxnFailure::Ambiguous
            | TxnFailure::PostCommit
            | TxnFailure::Fatal
            | TxnFailure::Unrecognised => StorageError::Internal(e.message),
        }
    }
}

/// Query-service resource exhaustion (memory quota and the like).
///
/// Captured live (query `memory-quota`
/// set to 1 MB, a ~4 MB TransactWriteItems): code 17016, msg
/// `Transaction memory (1074960) exceeded quota (1048576)`. Matched on the
/// code 17016 AND, independently, on the text `exceeded quota`, so a code or
/// wording change alone still classifies. Still unconfirmed: whether
/// `cause.raise` is set on this error and whether it arrives at a statement
/// or at COMMIT (the capture only saw the client's 500, not which statement
/// raised it). The older guesses (the other WORDS, and 5500 with a quota
/// word) stay as a fallback for other resource limits. Code 5500 alone is NOT
/// enough (it is a generic internal-error code).
fn is_resource_limit(code: u64, lmsg: &str, ldetail: &str) -> bool {
    const WORDS: [&str; 7] = [
        "exceeded quota",
        "memory quota",
        "quota exceeded",
        "exceeded memory",
        "out of memory",
        "resource limit",
        "memory limit",
    ];
    let text_hit = WORDS
        .iter()
        .any(|w| lmsg.contains(w) || ldetail.contains(w));
    code == 17016
        || text_hit
        || (code == 5500 && (lmsg.contains("quota") || ldetail.contains("quota")))
}

/// Classify the `errors` array of a failed query-service response.
fn classify_txn_errors(errors: &[Value]) -> TxnError {
    let first = errors.first();
    let code = first
        .and_then(|e| e.get("code"))
        .and_then(Value::as_u64)
        .unwrap_or(0);
    let msg = first
        .and_then(|e| e.get("msg"))
        .and_then(Value::as_str)
        .unwrap_or("query error");
    let cause = first.and_then(|e| e.get("cause"));
    let raise = cause
        .and_then(|c| c.get("raise"))
        .and_then(Value::as_str)
        .unwrap_or("");
    let retry = cause
        .and_then(|c| c.get("retry"))
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let detail = cause.map(Value::to_string).unwrap_or_default();
    let lmsg = msg.to_ascii_lowercase();
    let failure = match raise {
        "failed_post_commit" => TxnFailure::PostCommit,
        "commit_ambiguous" => TxnFailure::Ambiguous,
        "expired" => TxnFailure::Expired,
        _ if code == 17010 || lmsg.contains("transaction timeout") => TxnFailure::Expired,
        // The query node no longer holds the transaction (dropped after it
        // expired, or the node restarted). Nothing more of it can run, but at
        // COMMIT it may already be committed (see `TxnFailure::NotPresent`).
        _ if code == 17004 && lmsg.contains("not present") => TxnFailure::NotPresent,
        _ if is_resource_limit(code, &lmsg, &detail.to_ascii_lowercase()) => {
            TxnFailure::ResourceLimit
        }
        _ if detail.to_ascii_lowercase().contains("value too deep") => TxnFailure::TooDeep,
        _ if retry => TxnFailure::Conflict,
        _ if lmsg.contains("duplicate key") || lmsg.contains("conflict") => TxnFailure::Conflict,
        // The query service says plainly that nothing committed.
        "failed" => TxnFailure::Fatal,
        _ => TxnFailure::Unrecognised,
    };
    let message = if detail.is_empty() {
        format!("query-txn: {msg} (code {code})")
    } else {
        format!("query-txn: {msg} (code {code}, cause {detail})")
    };
    TxnError { failure, message }
}

/// `BEGIN WORK` refused because the `atrcollection` does not exist (17006
/// `Keyspace not found … data.txn_atr`).
fn is_missing_atr_collection(e: &TxnError) -> bool {
    e.message
        .to_ascii_lowercase()
        .contains("keyspace not found")
        && e.message.contains(TXN_ATR_COLLECTION)
}

/// The `BEGIN WORK` request parameters beyond the statement.
fn begin_params(
    durability: Option<&str>,
    txtimeout: std::time::Duration,
    atr_collection: Option<&str>,
) -> Vec<(&'static str, String)> {
    let mut p = vec![("txtimeout", format!("{}ms", txtimeout.as_millis()))];
    if let Some(d) = durability {
        p.push(("durability_level", d.to_string()));
    }
    if let Some(a) = atr_collection {
        p.push(("atrcollection", a.to_string()));
    }
    p
}

/// Parse a duration env value — a number of seconds, or a number with an
/// `ms`/`s`/`m` suffix — clamped to 1 s – 10 min, with `default` on empty/invalid.
fn parse_timeout(
    raw: Option<&str>,
    default: std::time::Duration,
    name: &str,
) -> std::time::Duration {
    let Some(v) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return default;
    };
    let (num, unit_ms) = if let Some(n) = v.strip_suffix("ms") {
        (n, 1)
    } else if let Some(n) = v.strip_suffix('s') {
        (n, 1_000)
    } else if let Some(n) = v.strip_suffix('m') {
        (n, 60_000)
    } else {
        (v, 1_000)
    };
    match num.trim().parse::<u64>() {
        Ok(n) if n > 0 => std::time::Duration::from_millis(n.saturating_mul(unit_ms)).clamp(
            std::time::Duration::from_secs(1),
            std::time::Duration::from_secs(600),
        ),
        _ => {
            tracing::warn!("invalid {name} '{v}'; using {}s", default.as_secs());
            default
        }
    }
}

/// Query-transaction timeout from `EXTENDDB_TXN_TIMEOUT`: a number of seconds,
/// or a number with an `ms`/`s`/`m` suffix. Default 30 s (the query default is
/// 15 s), bounded to 1 s – 10 min.
pub(crate) fn txn_timeout(raw: Option<&str>) -> std::time::Duration {
    parse_timeout(
        raw,
        std::time::Duration::from_secs(30),
        "EXTENDDB_TXN_TIMEOUT",
    )
}

/// Server-side timeout for ordinary (non-transactional) query-service statements —
/// Query/Scan and the backend's own catalog/machinery queries — from
/// `EXTENDDB_QUERY_TIMEOUT` (seconds, or an `ms`/`s`/`m` suffix). Default 75 s (the
/// SDK's own default), bounded to 1 s – 10 min. Operators raise it for heavy scans
/// at WAN latency or lower it to fail slow queries fast. Read once per process.
pub(crate) fn query_timeout() -> std::time::Duration {
    static QT: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();
    *QT.get_or_init(|| {
        parse_timeout(
            std::env::var("EXTENDDB_QUERY_TIMEOUT").ok().as_deref(),
            std::time::Duration::from_secs(75),
            "EXTENDDB_QUERY_TIMEOUT",
        )
    })
}

/// Never retry (the SDK's own fail-fast strategy is not exported).
#[derive(Debug)]
struct FailFastOnce;

impl couchbase::retry::RetryStrategy for FailFastOnce {
    fn retry_after(
        &self,
        _request: &couchbase::retry::RetryRequest,
        _reason: &couchbase::retry::RetryReason,
    ) -> Option<couchbase::retry::RetryAction> {
        None
    }
}

/// Base `QueryOptions` for every non-transactional statement: the configured
/// server-side query timeout ([`query_timeout`]). Callers add scan consistency etc.
fn base_query_opts() -> QueryOptions {
    QueryOptions::new().server_timeout(query_timeout())
}

/// Options of a statement that must see every prior write (`request_plus`):
/// [`CouchbaseConn::rows_consistent`] and, through it, `rows_scan`. A function of
/// its own so a unit test pins the consistency (CB-18).
fn consistent_query_opts() -> QueryOptions {
    base_query_opts().scan_consistency(ScanConsistency::RequestPlus)
}

/// Options of a DML statement that deletes a key or an account: `request_plus`
/// like [`consistent_query_opts`], plus the configured durability. KV writes
/// carry it; the statement states its level explicitly rather than rely on the query
/// service's default for a DML outside a transaction, so a deleted credential does not
/// depend on that default after a failover (D-SQL).
fn durable_dml_opts_for(level: &'static str) -> QueryOptions {
    consistent_query_opts()
        .add_raw("durability_level", level)
        .unwrap_or_else(|_| consistent_query_opts())
}

fn durable_dml_opts() -> QueryOptions {
    durable_dml_opts_for(query_durability().unwrap_or("none"))
}

/// Options of a data-plane `Query`/`Scan` statement with positional `params`
/// ([`CouchbaseConn::rows_scan_prepared`]): `request_plus`, so a ConsistentRead read
/// sees the caller's own write (CB-18).
fn scan_prepared_opts(params: &[Value], ad_hoc: bool) -> Result<QueryOptions, StorageError> {
    let mut opts = base_query_opts()
        .ad_hoc(ad_hoc)
        .scan_consistency(ScanConsistency::RequestPlus);
    for p in params {
        opts = opts
            .add_positional_parameter(p)
            .map_err(|e| StorageError::Internal(e.to_string()))?;
    }
    Ok(opts)
}

/// Whether to PREPARE the parameterized data-plane queries (`ad_hoc(false)`), from
/// `EXTENDDB_PREPARED_QUERIES`. **Default OFF.**
///
/// Preparing caches one query plan per statement shape and reuses it — a real win —
/// but the couchbase-rs 1.0.2 query core has a bug: after the query service restarts
/// (rebalance, failover, node restart, online upgrade) it keeps retrying a now-stale
/// prepared-statement name forever, so every Query/Scan hangs until the process is
/// restarted, while KV (GetItem) stays healthy and masks it on a KV-only health check.
/// Until that is fixed upstream, parameterized statements run **ad-hoc** by default
/// (still parameterized — bound values, stable text, smaller injection surface — just
/// not cached). Set `EXTENDDB_PREPARED_QUERIES=1` only in an environment where the
/// query service will not restart under load (e.g. a controlled perf run).
pub(crate) fn prepared_queries_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| {
        matches!(
            std::env::var("EXTENDDB_PREPARED_QUERIES").ok().as_deref(),
            Some("1") | Some("true") | Some("on") | Some("yes")
        )
    })
}

impl QueryTxn {
    fn mgmt_port(&self) -> u16 {
        if self.scheme == "https" { 18091 } else { 8091 }
    }
    fn query_port(&self) -> u16 {
        if self.scheme == "https" { 18093 } else { 8093 }
    }

    /// Query-node base URLs, discovering them on first use. Falls back to the seed
    /// hosts so a single-node cluster (and the demo) works with no discovery.
    async fn node_urls(&self) -> Vec<String> {
        {
            let n = self.nodes.read().unwrap();
            if !n.is_empty() {
                return n.clone();
            }
        }
        let discovered = self.discover().await.unwrap_or_default();
        let urls = if discovered.is_empty() {
            let seeds = if self.seeds.is_empty() {
                std::slice::from_ref(&self.seed_host)
            } else {
                &self.seeds[..]
            };
            seeds
                .iter()
                .map(|h| format!("{}://{}:{}", self.scheme, h, self.query_port()))
                .collect()
        } else {
            discovered
        };
        *self.nodes.write().unwrap() = urls.clone();
        urls
    }

    /// Drop the cached node list so the next `node_urls` re-discovers from the
    /// cluster (used when every cached node has failed — topology likely changed).
    fn clear_nodes(&self) {
        self.nodes.write().unwrap().clear();
    }

    /// Ask the cluster which nodes run the query service. First the SDK's own
    /// topology, which has already resolved SRV records, IPv6 hosts, alternate
    /// (external) addresses and the TLS ports; then `/pools/default/nodeServices`
    /// from each seed in turn, so a dead first seed does not leave transactions
    /// pinned to it while KV and N1QL work through the others.
    async fn discover(&self) -> Option<Vec<String>> {
        let ping = PingOptions::new()
            .service_types(vec![ServiceType::QUERY])
            .query_timeout(DISCOVERY_TIMEOUT);
        // Bounded: the SDK's ping can wait on a wedged connection (CB-02).
        let pinged = tokio::time::timeout(
            DISCOVERY_TIMEOUT + std::time::Duration::from_secs(5),
            self.cluster.get().ping(ping),
        )
        .await;
        if let Ok(Ok(report)) = pinged {
            let live = live_query_endpoints(
                report
                    .services
                    .get(&ServiceType::QUERY)
                    .into_iter()
                    .flatten()
                    .map(|r| (r.remote.as_str(), r.state == PingState::Ok)),
            );
            if !live.is_empty() {
                return Some(live);
            }
        }
        for seed in &self.seeds {
            let url = format!(
                "{}://{}:{}/pools/default/nodeServices",
                self.scheme,
                seed,
                self.mgmt_port()
            );
            let Ok(resp) = self
                .http
                .get(&url)
                .basic_auth(&self.user, Some(&self.pass))
                .timeout(DISCOVERY_TIMEOUT)
                .send()
                .await
            else {
                continue;
            };
            let Ok(body) = resp.json::<Value>().await else {
                continue;
            };
            let out = node_services_query_urls(&body, self.scheme, seed, self.external);
            if !out.is_empty() {
                return Some(out);
            }
        }
        None
    }

    /// `SELECT RAW 1` over the REST path transactions use, on the first query
    /// node that answers. The SDK has its own connections, so a green SDK says
    /// nothing about this client's discovery, TLS trust or credentials.
    async fn ping(&self) -> Result<(String, usize), String> {
        let nodes = self.node_urls().await;
        let mut last = "no query nodes".to_string();
        for node in &nodes {
            match self
                .http
                .post(format!("{node}/query/service"))
                .basic_auth(&self.user, Some(&self.pass))
                .form(&[("statement", "SELECT RAW 1")])
                .timeout(DISCOVERY_TIMEOUT)
                .send()
                .await
            {
                Ok(r) if r.status().is_success() => return Ok((node.clone(), nodes.len())),
                Ok(r) => last = format!("{node}: HTTP {}", r.status()),
                Err(e) => last = format!("{node}: {e}"),
            }
        }
        self.clear_nodes();
        Err(last)
    }

    /// GET a cluster-manager REST path from whichever seed answers first (all
    /// are asked at once, so a dead seed costs nothing). `Ok((status, body))`
    /// for any HTTP answer; `Err` only when no seed answered at all.
    async fn mgmt_get(&self, path: &str) -> Result<(u16, Value), String> {
        let asks = self.seeds.iter().map(|seed| {
            let url = format!("{}://{}:{}{path}", self.scheme, seed, self.mgmt_port());
            Box::pin(async move {
                let resp = self
                    .http
                    .get(&url)
                    .basic_auth(&self.user, Some(&self.pass))
                    .timeout(DISCOVERY_TIMEOUT)
                    .send()
                    .await
                    .map_err(|e| format!("{url}: {e}"))?;
                let status = resp.status().as_u16();
                Ok::<_, String>((status, resp.json::<Value>().await.unwrap_or(Value::Null)))
            })
        });
        let asks: Vec<_> = asks.collect();
        if asks.is_empty() {
            return Err("no seed hosts in the connection string".into());
        }
        futures::future::select_ok(asks).await.map(|(r, _)| r)
    }

    /// POST a statement to a specific query node. `txid`/`begin` thread the txn.
    async fn post(
        &self,
        node_url: &str,
        statement: &str,
        txid: Option<&str>,
        begin: bool,
    ) -> Result<Vec<Value>, TxnError> {
        let (_, body) = self.post_body(node_url, statement, txid, begin).await?;
        Ok(body
            .get("results")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default())
    }

    /// [`Self::post`] that also returns the HTTP status and the whole body, for a
    /// caller that must see that the query service itself said `success` (the
    /// fence's ROLLBACK). A body with a non-empty `errors` array is an `Err`, as
    /// for `post`.
    async fn post_body(
        &self,
        node_url: &str,
        statement: &str,
        txid: Option<&str>,
        begin: bool,
    ) -> Result<(u16, Value), TxnError> {
        let mut form: Vec<(&str, String)> = vec![("statement", statement.to_string())];
        if let Some(t) = txid {
            form.push(("txid", t.to_string()));
        }
        if begin {
            let atr = self.atr_collection.read().unwrap().clone();
            form.extend(begin_params(
                self.durability,
                self.txtimeout,
                atr.as_deref(),
            ));
        }
        // A request that never reached the node changed nothing; one that was
        // sent but got no (readable) answer has an unknown outcome.
        let lost = |what: &str, e: reqwest::Error| TxnError {
            failure: lost_request_failure(statement, e.is_connect()),
            message: format!("query-txn {what}: {e}"),
        };
        let resp = self
            .http
            .post(format!("{node_url}/query/service"))
            .basic_auth(&self.user, Some(&self.pass))
            .form(&form)
            .send()
            .await
            .map_err(|e| lost("POST failed", e))?;
        let http_status = resp.status().as_u16();
        let body: Value = resp.json().await.map_err(|e| lost("bad response", e))?;
        if let Some(errs) = body
            .get("errors")
            .and_then(Value::as_array)
            .filter(|a| !a.is_empty())
        {
            return Err(classify_txn_errors(errs));
        }
        Ok((http_status, body))
    }
}

/// What a request that got no readable answer means for `statement`. A request
/// that never reached the node changed nothing. A COMMIT that was sent and not
/// answered has an unknown outcome. Any other statement lost before COMMIT was
/// sent changed nothing that is committed, so the client may retry.
fn lost_request_failure(statement: &str, connect_failed: bool) -> TxnFailure {
    if connect_failed {
        TxnFailure::Fatal
    } else if statement
        .trim_start()
        .to_ascii_uppercase()
        .starts_with("COMMIT")
    {
        TxnFailure::Ambiguous
    } else {
        TxnFailure::Unanswered
    }
}

/// Map the configured KV durability to the query-service `durability_level` token.
fn query_durability() -> Option<&'static str> {
    match parse_durability() {
        // Sent explicitly: an omitted durability_level means the query
        // default (majority), which fails where KV durability is off for a
        // reason (a bucket that cannot satisfy majority).
        None => Some("none"),
        Some(DurabilityLevel::MAJORITY) => Some("majority"),
        Some(DurabilityLevel::MAJORITY_AND_PERSIST_ACTIVE) => Some("majorityAndPersistActive"),
        Some(DurabilityLevel::PERSIST_TO_MAJORITY) => Some("persistToMajority"),
        Some(_) => Some("majority"),
    }
}

/// Read the configured durability level from `EXTENDDB_DURABILITY`. The value
/// was checked by [`validate_knobs`] before anything connected, so the
/// fallback is never reached with a bad value.
fn parse_durability() -> Option<DurabilityLevel> {
    durability_from(std::env::var("EXTENDDB_DURABILITY").ok().as_deref())
        .unwrap_or(Some(DurabilityLevel::MAJORITY))
}

/// `EXTENDDB_DURABILITY`. Unset defaults to `majority` (the GA-correct default);
/// `none`/`off`/`0`/empty turns it off — required on a 0-replica bucket, where
/// durability cannot be satisfied. Case, `_` and `-` are ignored, so Couchbase's
/// own spellings (`persistToMajority`, `majorityAndPersistActive`) work. Anything
/// else is an error: an unknown value used to run silently at `majority`.
fn durability_from(raw: Option<&str>) -> Result<Option<DurabilityLevel>, String> {
    let Some(raw) = raw else {
        return Ok(Some(DurabilityLevel::MAJORITY));
    };
    let norm: String = raw
        .trim()
        .chars()
        .filter(|c| !matches!(c, '_' | '-'))
        .collect::<String>()
        .to_ascii_lowercase();
    match norm.as_str() {
        "" | "none" | "off" | "0" => Ok(None),
        "majority" => Ok(Some(DurabilityLevel::MAJORITY)),
        "majorityandpersist"
        | "majorityandpersistactive"
        | "majorityandpersisttoactive"
        | "persisttoactive" => Ok(Some(DurabilityLevel::MAJORITY_AND_PERSIST_ACTIVE)),
        "persisttomajority" | "persist" => Ok(Some(DurabilityLevel::PERSIST_TO_MAJORITY)),
        _ => Err(format!(
            "EXTENDDB_DURABILITY='{raw}' is not a durability level \
             (none, majority, majority_and_persist_active, persist_to_majority)"
        )),
    }
}

/// `EXTENDDB_SCAN_CONSISTENCY` was a tuning knob that dropped data-plane
/// `Query`/`Scan` to `not_bounded`. It is removed: every data-plane `Query`/`Scan`
/// runs at `request_plus`, so a ConsistentRead read sees the client's own write.
/// A deployment that still sets it gets one warning at start; the value is ignored.
fn removed_scan_consistency_warning(raw: Option<&str>) -> Option<String> {
    let v = raw?.trim();
    if v.is_empty() {
        return None;
    }
    Some(format!(
        "EXTENDDB_SCAN_CONSISTENCY='{v}' is ignored: the setting was removed and every \
         Query/Scan runs at request_plus (strong). Remove it from the deployment."
    ))
}

/// A boolean `EXTENDDB_*` knob: `1`/`true`/`yes`/`on` or `0`/`false`/`no`/`off`/
/// empty (case-insensitive). Anything else is an error naming the knob.
pub(crate) fn env_flag_from(name: &str, raw: Option<&str>) -> Result<bool, String> {
    match raw.map(|s| s.trim().to_ascii_lowercase()).as_deref() {
        None | Some("") | Some("0") | Some("false") | Some("no") | Some("off") => Ok(false),
        Some("1") | Some("true") | Some("yes") | Some("on") => Ok(true),
        Some(_) => Err(format!(
            "{name}='{}' is not a boolean (1/true/yes/on or 0/false/no/off)",
            raw.unwrap_or_default()
        )),
    }
}

/// The value of a boolean knob for the code paths that read it after startup.
/// [`validate_knobs`] has already refused a value that does not parse.
pub(crate) fn env_flag(name: &str) -> bool {
    env_flag_from(name, std::env::var(name).ok().as_deref()).unwrap_or(false)
}

/// `EXTENDDB_AUTH_REPLICA_READ` (default off): the authentication path's KV point
/// reads of credentials may be retried once from a replica after the active node
/// missed its deadline or answered temporary-failure. The replica copy can be stale.
pub(crate) const AUTH_REPLICA_READ: &str = "EXTENDDB_AUTH_REPLICA_READ";

static AUTH_REPLICA_WARNED: AtomicBool = AtomicBool::new(false);

/// Whether a failed active-node KV read is retried from a replica: a missed
/// deadline, or the SDK's temporary-failure / server-timeout kinds. Not-found,
/// auth and decode errors are answers, not an unreachable node.
pub(crate) fn replica_retry_wanted(deadline_missed: bool, kind: Option<&ErrorKind>) -> bool {
    deadline_missed
        || matches!(
            kind,
            Some(ErrorKind::TemporaryFailure | ErrorKind::ServerTimeout)
        )
}

/// The CAS a read may hand to a writer: a replica read has none usable.
pub(crate) fn auth_read_cas(from_replica: bool, cas: u64) -> Option<u64> {
    (!from_replica).then_some(cas)
}

/// `true` exactly once per `flag`: the first replica-served credential logs.
fn first_replica_use(flag: &AtomicBool) -> bool {
    !flag.swap(true, Ordering::Relaxed)
}

/// `EXTENDDB_PLAIN_LEASE_RELEASE_ASYNC=1`: a plain KV write answers once its item
/// write is durable and ends its lease in the background. Off by default.
pub(crate) const PLAIN_LEASE_RELEASE_ASYNC: &str = "EXTENDDB_PLAIN_LEASE_RELEASE_ASYNC";

/// The boolean knobs this backend reads.
const FLAG_KNOBS: &[&str] = &[
    "EXTENDDB_QUERY_TLS_INSECURE",
    "EXTENDDB_PROVISION_ACCOUNT_RBAC",
    "EXTENDDB_ALLOW_INSECURE_RBAC_URL",
    "EXTENDDB_RATE_LIMIT_FAIL_OPEN",
    PLAIN_LEASE_RELEASE_ASYNC,
    "EXTENDDB_ALLOW_INSECURE_ENCRYPTION_KEY",
    REENCRYPT_ON_USE,
    ALLOW_LEGACY_ACCESS_KEYS,
    AUTH_REPLICA_READ,
    DEMO_MODE,
];

/// `EXTENDDB_TABLE_ISOLATION`, matched exactly as `CreateTable` reads it: unset,
/// empty or `shared`, `collection`, `scope`. Anything else (a capitalised or
/// unknown tier) used to fall back to `shared` without a word.
fn isolation_from(raw: Option<&str>) -> Result<&'static str, String> {
    match raw {
        None | Some("") | Some("shared") => Ok("shared"),
        Some("collection") => Ok("collection"),
        Some("scope") => Ok("scope"),
        Some(other) => Err(format!(
            "EXTENDDB_TABLE_ISOLATION='{other}' is not one of shared, collection, scope (lowercase)"
        )),
    }
}

/// The `EXTENDDB_*` knobs, validated together.
#[derive(Debug, Clone)]
pub(crate) struct Knobs {
    pub durability: Option<DurabilityLevel>,
    pub isolation: &'static str,
    pub tls_insecure: bool,
    pub connect_timeout: std::time::Duration,
    /// Storage-call deadlines and the watchdog (CB-02).
    pub resilience: Resilience,
}

/// Validate every `EXTENDDB_*` knob this backend reads, including the ones only
/// read later (`CreateTable`, the first transaction, account RBAC), so a typo
/// stops `serve`, `verify` and `init` at startup, naming the knob, instead of
/// silently running at a default. All problems are reported at once.
pub(crate) fn validate_knobs() -> Result<Knobs, String> {
    knobs_from(|name| std::env::var(name).ok())
}

fn knobs_from(get: impl Fn(&str) -> Option<String>) -> Result<Knobs, String> {
    let mut errs = Vec::new();
    let mut check = |r: Result<(), String>| {
        if let Err(e) = r {
            errs.push(e);
        }
    };
    let durability = durability_from(get("EXTENDDB_DURABILITY").as_deref());
    if let Some(w) = removed_scan_consistency_warning(get("EXTENDDB_SCAN_CONSISTENCY").as_deref()) {
        tracing::warn!("{w}");
    }
    let isolation = isolation_from(get("EXTENDDB_TABLE_ISOLATION").as_deref());
    check(
        crate::ttl_worker::lift_enabled_from(get(crate::ttl_worker::LIFT_LEGACY_ITEMS).as_deref())
            .map(|_| ()),
    );
    check(durability.as_ref().map(|_| ()).map_err(Clone::clone));
    check(isolation.as_ref().map(|_| ()).map_err(Clone::clone));
    let mut flags = std::collections::HashMap::new();
    for name in FLAG_KNOBS {
        match env_flag_from(name, get(name).as_deref()) {
            Ok(v) => {
                flags.insert(*name, v);
            }
            Err(e) => check(Err(e)),
        }
    }
    if flags.get("EXTENDDB_PROVISION_ACCOUNT_RBAC") == Some(&true) {
        // Without these the grant is skipped at every CreateTable with only a
        // warning; with the feature asked for, that is a configuration error.
        let admin = get("EXTENDDB_RBAC_ADMIN").unwrap_or_default();
        if !matches!(admin.split_once(':'), Some((u, _)) if !u.is_empty()) {
            check(Err(
                "EXTENDDB_PROVISION_ACCOUNT_RBAC is on but EXTENDDB_RBAC_ADMIN is not `user:pass`"
                    .into(),
            ));
        }
        let url = get("EXTENDDB_RBAC_MGMT_URL").unwrap_or_default();
        if !(url.starts_with("http://") || url.starts_with("https://")) {
            check(Err("EXTENDDB_PROVISION_ACCOUNT_RBAC is on but EXTENDDB_RBAC_MGMT_URL is not an http(s):// URL".into()));
        }
    }
    let timeout_raw = get("EXTENDDB_CONNECT_TIMEOUT_SECS");
    if let Some(t) = timeout_raw
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        && !t.parse::<u64>().is_ok_and(|s| s > 0)
    {
        check(Err(format!(
            "EXTENDDB_CONNECT_TIMEOUT_SECS='{t}' is not a positive number of seconds"
        )));
    }
    // Parsed as `resolve_and_set_index_replicas` reads it (a count, clamped there
    // to the index nodes); a typo used to mean 0 replicas without a word.
    if let Some(r) = get("EXTENDDB_INDEX_NUM_REPLICAS")
        .as_deref()
        .map(str::trim)
        .filter(|r| !r.is_empty())
        && r.parse::<usize>().is_err()
    {
        check(Err(format!(
            "EXTENDDB_INDEX_NUM_REPLICAS='{r}' is not a non-negative integer"
        )));
    }
    // The DescribeTable count knobs (#246) are read when the engine is built and
    // fall back to their defaults on a value they cannot use; refuse such a
    // value here instead, like every other knob.
    for (name, max_steps) in crate::item_count::COUNT_KNOBS {
        check(crate::item_count::check_env_steps(
            name,
            get(name).as_deref(),
            max_steps,
        ));
    }
    if let Err(e) = previous_encryption_key() {
        check(Err(e));
    }
    let (resilience, bad) = Resilience::from_getter(&get);
    errs.extend(bad);
    if !errs.is_empty() {
        return Err(format!("invalid configuration: {}", errs.join("; ")));
    }
    Ok(Knobs {
        durability: durability.unwrap_or(None),
        isolation: isolation.unwrap_or("shared"),
        tls_insecure: flags.get("EXTENDDB_QUERY_TLS_INSECURE") == Some(&true),
        connect_timeout: connect_timeout(timeout_raw.as_deref()),
        resilience,
    })
}

/// How long the REST discovery and probes wait for one node.
const DISCOVERY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// TLS trust for the Couchbase connection, applied to both the SDK and the REST
/// query-transaction client so the two never disagree about a certificate (an
/// insecure REST client next to a strict SDK made a half-working deployment).
#[derive(Clone, Default)]
pub(crate) struct TlsTrust {
    /// `couchbases://`.
    tls: bool,
    /// DER CA certificates to trust instead of the built-in roots.
    ca: Vec<Vec<u8>>,
    /// Where `ca` came from, for the startup log.
    source: Option<String>,
    /// `EXTENDDB_QUERY_TLS_INSECURE`: accept any certificate (dev only).
    insecure: bool,
}

impl TlsTrust {
    /// `EXTENDDB_COUCHBASE_CA_FILE` (PEM; a private or self-signed cluster CA,
    /// e.g. from `/pools/default/trustedCAs`), else `SSL_CERT_FILE`, else the
    /// built-in roots. A configured CA file that cannot be used is an error.
    pub(crate) fn from_env(connection_string: &str, insecure: bool) -> Result<Self, String> {
        let tls = connection_string.starts_with("couchbases://");
        let mut t = TlsTrust {
            tls,
            insecure,
            ..Default::default()
        };
        let named = |v: &str| {
            std::env::var(v)
                .ok()
                .map(|p| p.trim().to_string())
                .filter(|p| !p.is_empty())
        };
        if let Some(path) = named("EXTENDDB_COUCHBASE_CA_FILE") {
            let pem = std::fs::read_to_string(&path)
                .map_err(|e| format!("EXTENDDB_COUCHBASE_CA_FILE `{path}`: {e}"))?;
            t.ca = load_ca_pem(&pem)
                .map_err(|e| format!("EXTENDDB_COUCHBASE_CA_FILE `{path}`: {e}"))?;
            t.source = Some(format!("EXTENDDB_COUCHBASE_CA_FILE ({path})"));
            if !tls {
                tracing::warn!(
                    "EXTENDDB_COUCHBASE_CA_FILE is set but the connection string is couchbase:// (no TLS); it is not used"
                );
            }
        } else if let Some(path) = named("SSL_CERT_FILE").filter(|_| tls) {
            match std::fs::read_to_string(&path)
                .map_err(|e| e.to_string())
                .and_then(|p| load_ca_pem(&p))
            {
                Ok(ca) => {
                    t.ca = ca;
                    t.source = Some(format!("SSL_CERT_FILE ({path})"));
                }
                Err(e) => tracing::warn!(
                    "SSL_CERT_FILE `{path}` not used for the Couchbase connection: {e}"
                ),
            }
        }
        if insecure && !tls {
            tracing::warn!(
                "EXTENDDB_QUERY_TLS_INSECURE is set but the connection string is couchbase:// (no TLS)"
            );
        } else if insecure {
            tracing::warn!(
                "EXTENDDB_QUERY_TLS_INSECURE: Couchbase TLS certificates are NOT verified (KV, N1QL and \
                 transactions) — dev only; set EXTENDDB_COUCHBASE_CA_FILE to trust a private CA instead"
            );
        }
        Ok(t)
    }

    /// The SDK's TLS options, or `None` for its defaults. Only for
    /// `couchbases://`: the SDK refuses TLS options on a plain connection.
    fn sdk_options(&self) -> Option<TlsOptions> {
        if !self.tls || (!self.insecure && self.ca.is_empty()) {
            return None;
        }
        let mut o = TlsOptions::new();
        if self.insecure {
            o = o.danger_accept_invalid_certs(true);
        }
        for der in &self.ca {
            o = o.add_ca_certificate(der.clone().into());
        }
        Some(o)
    }

    /// The same trust on the REST client.
    fn http(&self, mut cb: reqwest::ClientBuilder) -> Result<reqwest::ClientBuilder, String> {
        if self.insecure {
            cb = cb.tls_danger_accept_invalid_certs(true);
        }
        if self.tls && !self.ca.is_empty() {
            // Only the configured CAs are trusted, not the built-in roots.
            let mut certs = Vec::with_capacity(self.ca.len());
            for der in &self.ca {
                certs.push(
                    reqwest::Certificate::from_der(der)
                        .map_err(|e| format!("CA certificate: {e}"))?,
                );
            }
            cb = cb.tls_certs_only(certs);
        }
        Ok(cb)
    }

    fn describe(&self) -> String {
        match (self.tls, self.insecure, &self.source) {
            (false, _, _) => "off (couchbase://)".into(),
            (true, true, _) => {
                "certificate verification DISABLED (EXTENDDB_QUERY_TLS_INSECURE)".into()
            }
            (true, false, Some(s)) => format!("{} CA certificate(s) from {s}", self.ca.len()),
            (true, false, None) => {
                "built-in public roots (set EXTENDDB_COUCHBASE_CA_FILE for a private CA)".into()
            }
        }
    }
}

/// What to do with `EXTENDDB_RBAC_MGMT_URL` (S1-04): the user-admin credential
/// is sent as HTTP Basic, so a non-https URL is refused unless the operator set
/// `EXTENDDB_ALLOW_INSECURE_RBAC_URL=1`, in which case it is used with a warning.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum RbacUrlPolicy {
    Allow,
    AllowWithWarning,
    Refuse,
}

pub(crate) fn rbac_url_policy(url: &str, allow_insecure: bool) -> RbacUrlPolicy {
    let scheme = url
        .trim()
        .split_once("://")
        .map(|(s, _)| s.to_ascii_lowercase());
    match scheme.as_deref() {
        Some("https") => RbacUrlPolicy::Allow,
        _ if allow_insecure => RbacUrlPolicy::AllowWithWarning,
        _ => RbacUrlPolicy::Refuse,
    }
}

/// REST client for the RBAC management calls, with the deployment's CA trust
/// (`EXTENDDB_COUCHBASE_CA_FILE`, `EXTENDDB_QUERY_TLS_INSECURE`) like the data
/// path, instead of the platform default.
pub(crate) fn rbac_http_client() -> Result<reqwest::Client, String> {
    let tls = TlsTrust::from_env("couchbases://", env_flag("EXTENDDB_QUERY_TLS_INSECURE"))?;
    tls.http(reqwest::Client::builder().timeout(std::time::Duration::from_secs(30)))?
        .build()
        .map_err(|e| e.to_string())
}

/// Drop the local Couchbase user `user` through the RBAC management API
/// (`EXTENDDB_RBAC_ADMIN` / `EXTENDDB_RBAC_MGMT_URL`). An already-absent user
/// (404) is success, so a retry after a partial failure completes.
pub(crate) async fn rbac_drop_user(user: &str) -> Result<(), String> {
    let (Ok(admin), Ok(mgmt)) = (
        std::env::var("EXTENDDB_RBAC_ADMIN"),
        std::env::var("EXTENDDB_RBAC_MGMT_URL"),
    ) else {
        return Err("EXTENDDB_RBAC_ADMIN and EXTENDDB_RBAC_MGMT_URL are not set".to_string());
    };
    let (au, ap) = admin
        .split_once(':')
        .ok_or("EXTENDDB_RBAC_ADMIN must be user:pass")?;
    if rbac_url_policy(&mgmt, env_flag("EXTENDDB_ALLOW_INSECURE_RBAC_URL")) == RbacUrlPolicy::Refuse
    {
        return Err("EXTENDDB_RBAC_MGMT_URL must be https".to_string());
    }
    let url = format!(
        "{}/settings/rbac/users/local/{user}",
        mgmt.trim_end_matches('/')
    );
    let r = rbac_http_client()?
        .delete(&url)
        .basic_auth(au, Some(ap))
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if r.status().is_success() || r.status().as_u16() == 404 {
        Ok(())
    } else {
        Err(format!("HTTP {}", r.status()))
    }
}

/// The DER bodies of the `CERTIFICATE` blocks in a PEM file.
pub(crate) fn load_ca_pem(pem: &str) -> Result<Vec<Vec<u8>>, String> {
    use base64::Engine as _;
    let mut out = Vec::new();
    let mut body: Option<String> = None;
    for line in pem.lines().map(str::trim) {
        if line == "-----BEGIN CERTIFICATE-----" {
            body = Some(String::new());
        } else if line == "-----END CERTIFICATE-----" {
            let b = body.take().ok_or("END CERTIFICATE without BEGIN")?;
            let der = base64::engine::general_purpose::STANDARD
                .decode(b.as_bytes())
                .map_err(|e| format!("certificate {} is not valid base64: {e}", out.len() + 1))?;
            out.push(der);
        } else if let Some(b) = body.as_mut() {
            b.push_str(line);
        }
    }
    if body.is_some() {
        return Err("unterminated BEGIN CERTIFICATE block".into());
    }
    if out.is_empty() {
        return Err("no PEM CERTIFICATE blocks found".into());
    }
    Ok(out)
}

/// Open the SDK cluster connection every command uses (serve, verify, settings,
/// and init/destroy/migrate through the bootstrapper): the TLS trust above and a
/// bounded wait, because the SDK retries an unreachable or refusing seed — or a
/// certificate it does not trust — forever.
async fn connect_cluster(
    endpoint: &str,
    username: &str,
    password: &str,
    tls: &TlsTrust,
    limit: std::time::Duration,
) -> Result<Cluster, StorageError> {
    let mut opts = ClusterOptions::new(PasswordAuthenticator::new(username, password).into());
    if let Some(t) = tls.sdk_options() {
        opts = opts.tls_options(t);
    }
    match tokio::time::timeout(limit, Cluster::connect(endpoint, opts)).await {
        Ok(connected) => {
            connected.map_err(|e| StorageError::Internal(format!("cannot reach Couchbase: {e}")))
        }
        Err(_) => {
            // The SDK retries a rejected login like an unreachable seed, so a wrong
            // password also ends here, with only the SDK's own WARN lines to say why.
            // One bounded REST call tells the two apart.
            let auth = auth_rejected(endpoint, username, password, tls).await;
            let hint = if !auth && tls.tls && !tls.insecure && tls.ca.is_empty() {
                " — with couchbases:// this is also how an untrusted cluster certificate \
                 shows (UnknownIssuer in the SDK log); set EXTENDDB_COUCHBASE_CA_FILE to the \
                 cluster's CA (PEM)"
            } else {
                ""
            };
            Err(StorageError::Internal(connect_timeout_message(
                limit.as_secs(),
                auth,
                hint,
            )))
        }
    }
}

/// The connect error for a connection that did not complete in time.
/// `auth_rejected` is true when the cluster answered the credentials with 401.
fn connect_timeout_message(secs: u64, auth_rejected: bool, hint: &str) -> String {
    if auth_rejected {
        format!(
            "cannot connect to Couchbase: authentication failed. The cluster rejected the \
             username or password in the connection string (the SDK retries a rejected login \
             until EXTENDDB_CONNECT_TIMEOUT_SECS, {secs}s)"
        )
    } else {
        format!(
            "cannot reach Couchbase: no connection within {secs}s \
             (EXTENDDB_CONNECT_TIMEOUT_SECS){hint}"
        )
    }
}

/// Whether a Couchbase management endpoint answers these credentials with 401
/// (`/whoami` accepts any valid user). `false` when no seed answers at all, so an
/// unreachable cluster is still reported as unreachable.
async fn auth_rejected(connection_string: &str, user: &str, pass: &str, tls: &TlsTrust) -> bool {
    let (scheme, port) = if connection_string.starts_with("couchbases://") {
        ("https", 18091)
    } else {
        ("http", 8091)
    };
    let cb = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(3))
        .timeout(std::time::Duration::from_secs(5));
    let Some(http) = tls.http(cb).ok().and_then(|b| b.build().ok()) else {
        return false;
    };
    for seed in seed_hosts(connection_string) {
        let url = format!("{scheme}://{seed}:{port}/whoami");
        if let Ok(resp) = http.get(&url).basic_auth(user, Some(pass)).send().await {
            return resp.status() == reqwest::StatusCode::UNAUTHORIZED;
        }
    }
    false
}

/// Connection-string options the Rust SDK acts on; it ignores any other name
/// without a word.
const SDK_CONN_OPTIONS: &[&str] = &[
    "kv_connect_timeout",
    "enable_tls",
    "enable_mutation_tokens",
    "enable_server_durations",
    "tcp_keep_alive_time",
    "config_poll_interval",
    "num_kv_connections",
    "max_idle_http_connections_per_host",
    "idle_http_connection_timeout",
    "network",
];

/// The `?name=value` options of a connection string, in order.
fn conn_options(endpoint: &str) -> Vec<(&str, &str)> {
    endpoint
        .split_once('?')
        .map(|(_, q)| q)
        .unwrap_or("")
        .split('&')
        .filter(|kv| !kv.is_empty())
        .map(|kv| kv.split_once('=').unwrap_or((kv, "")))
        .collect()
}

/// Every seed host of a connection string, without its port, IPv6 bracketed:
/// `couchbase://[fd00::1]:11210,h2=http/b` → `["[fd00::1]", "h2"]`.
pub(crate) fn seed_hosts(endpoint: &str) -> Vec<String> {
    let after = endpoint
        .split_once("://")
        .map(|(_, r)| r)
        .unwrap_or(endpoint);
    let after = after.rsplit_once('@').map(|(_, h)| h).unwrap_or(after);
    let hosts = after.split(['/', '?']).next().unwrap_or("");
    hosts
        .split(',')
        .filter_map(|h| {
            let h = h.trim();
            let h = h.split_once('=').map(|(h, _)| h).unwrap_or(h); // `host:port=http`
            let host = if let Some(rest) = h.strip_prefix('[') {
                format!("[{}]", rest.split(']').next().unwrap_or(rest))
            } else if h.matches(':').count() > 1 {
                format!("[{h}]") // bare IPv6, no port
            } else {
                h.split(':').next().unwrap_or(h).to_string()
            };
            (!host.is_empty() && host != "[]").then_some(host)
        })
        .collect()
}

/// `host` as it goes in a URL: an IPv6 literal in brackets.
fn url_host(host: &str) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]")
    } else {
        host.to_string()
    }
}

/// Query-node URLs from a `/pools/default/nodeServices` body: the node's
/// hostname (an empty one means the node that answered, `source`) and its
/// advertised query port, or with `external` its `alternateAddresses.external`
/// hostname and port.
fn node_services_query_urls(
    body: &Value,
    scheme: &str,
    source: &str,
    external: bool,
) -> Vec<String> {
    let key = if scheme == "https" { "n1qlSSL" } else { "n1ql" };
    let mut out = Vec::new();
    for node in body
        .get("nodesExt")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let Some(internal_port) = node
            .get("services")
            .and_then(|s| s.get(key))
            .and_then(Value::as_u64)
        else {
            continue;
        };
        let alt = node
            .get("alternateAddresses")
            .and_then(|a| a.get("external"))
            .filter(|_| external);
        let host = alt
            .and_then(|a| a.get("hostname"))
            .or_else(|| node.get("hostname"))
            .and_then(Value::as_str)
            .filter(|h| !h.is_empty())
            .map(url_host)
            .unwrap_or_else(|| source.to_string());
        let port = alt
            .and_then(|a| a.get("ports"))
            .and_then(|p| p.get(key))
            .and_then(Value::as_u64)
            .unwrap_or(internal_port);
        out.push(format!("{scheme}://{host}:{port}"));
    }
    out
}

/// The query endpoints the SDK's ping reached, as `(url, ok)` pairs: the live ones.
fn live_query_endpoints<'a>(eps: impl Iterator<Item = (&'a str, bool)>) -> Vec<String> {
    eps.filter(|(_, ok)| *ok)
        .map(|(url, _)| url.trim_end_matches('/').to_string())
        .collect()
}

// ─── GSI index replicas ──────────────────────────────────────────────────────
// Every `CREATE INDEX` we emit can carry `num_replica`, giving GSIs/LSIs/primary
// indexes redundancy so a single index-node failure doesn't take the query path
// offline (data already survives via KV replicas + majority durability). Driven by
// `EXTENDDB_INDEX_NUM_REPLICAS` (default 0 — unchanged on the single-node demo),
// clamped at startup to what the cluster's index-service node count can satisfy
// (a replica needs its own index node: max = index_nodes - 1), so a too-large
// value degrades gracefully instead of failing every `CREATE INDEX`.
static INDEX_NUM_REPLICAS: std::sync::OnceLock<usize> = std::sync::OnceLock::new();

/// The effective, clamped GSI replica count (0 until resolved at connect time).
pub fn index_num_replicas() -> usize {
    if REPLICAS_REFUSED.load(std::sync::atomic::Ordering::Relaxed) {
        return 0;
    }
    *INDEX_NUM_REPLICAS.get().unwrap_or(&0)
}

/// Set once the cluster has refused replicas as Enterprise-only (the edition could
/// not be read at start-up): later statements are built without them.
static REPLICAS_REFUSED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// `, "num_replica": N` to splice into an existing `WITH {…}` clause (vector,
/// deferred GSI); empty when 0 so the demo's DDL is byte-identical.
pub fn index_replica_frag() -> String {
    replica_frag(index_num_replicas())
}

/// ` WITH {"num_replica": N}` for an index that has no other `WITH` options
/// (base/GSI/TTL/PRIMARY); empty when 0.
pub fn index_replica_with() -> String {
    replica_with(index_num_replicas())
}

// Pure formatters (unit-testable without touching the process-global count).
fn replica_frag(n: usize) -> String {
    if n == 0 {
        String::new()
    } else {
        format!(", \"num_replica\": {n}")
    }
}
fn replica_with(n: usize) -> String {
    if n == 0 {
        String::new()
    } else {
        format!(" WITH {{\"num_replica\": {n}}}")
    }
}

/// Resolve `EXTENDDB_INDEX_NUM_REPLICAS`, clamp it to the cluster's index-node
/// capacity, and publish it process-wide (idempotent). Called once per process from
/// each entry point that opens a cluster (`connect`, and the bootstrapper, which
/// uses its own cluster). Safe to call more than once — the first value wins.
pub(crate) async fn resolve_and_set_index_replicas(
    connection_string: &str,
    user: &str,
    pass: &str,
    tls: &TlsTrust,
) {
    if INDEX_NUM_REPLICAS.get().is_some() {
        return;
    }
    // The edition first: Community Edition refuses index replicas outright.
    let caps = resolve_capabilities(connection_string, user, pass, tls).await;
    let desired = std::env::var("EXTENDDB_INDEX_NUM_REPLICAS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    // Only a real request needs the topology.
    let nodes = if desired > 0 && caps.enterprise {
        count_index_nodes(connection_string, user, pass, tls).await
    } else {
        None
    };
    let (n, warning) = crate::capabilities::effective_index_replicas(desired, nodes, caps);
    if let Some(w) = warning {
        tracing::warn!("{w}");
    }
    if desired > 0 && n > 0 {
        tracing::info!("GSI index replicas: {n}");
    }
    let _ = INDEX_NUM_REPLICAS.set(n);
}

/// Read the cluster's edition (`GET /pools`, `isEnterprise`) and publish it
/// ([`crate::capabilities`]). Unreadable means Enterprise, what the backend always
/// assumed; a failed read is logged, never fatal. Idempotent.
pub(crate) async fn resolve_capabilities(
    connection_string: &str,
    user: &str,
    pass: &str,
    tls: &TlsTrust,
) -> crate::capabilities::CbCapabilities {
    use crate::capabilities::{CbCapabilities, capabilities, set_capabilities};
    if let Some(known) = crate::capabilities::resolved() {
        return known;
    }
    let found = match mgmt_json(connection_string, user, pass, tls, "/pools").await {
        Some(pools) => CbCapabilities::from_pools(&pools),
        None => None,
    };
    match found {
        Some(c) => {
            tracing::info!("Couchbase edition: {}", c.edition());
            if !c.enterprise {
                tracing::warn!(
                    "Couchbase Community Edition: no index replicas, no vector indexes, no \
                     magma buckets, and no fine-grained roles (the serving user needs `admin` \
                     or `bucket_full_access`)"
                );
            }
            set_capabilities(c);
            c
        }
        None => {
            tracing::warn!("could not read the Couchbase edition from /pools; assuming Enterprise");
            capabilities()
        }
    }
}

/// GET a cluster-manager path as JSON, asking each seed in turn with the SDK's TLS
/// trust (a private CA, or `EXTENDDB_QUERY_TLS_INSECURE` in any accepted spelling).
/// `None` when no seed answered with JSON.
async fn mgmt_json(
    connection_string: &str,
    user: &str,
    pass: &str,
    tls: &TlsTrust,
    path: &str,
) -> Option<Value> {
    let scheme = if connection_string.starts_with("couchbases://") {
        "https"
    } else {
        "http"
    };
    let mgmt_port = if scheme == "https" { 18091 } else { 8091 };
    let cb = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(10))
        .timeout(std::time::Duration::from_secs(15));
    let http = tls.http(cb).ok()?.build().ok()?;
    for seed in seed_hosts(connection_string) {
        let url = format!("{scheme}://{seed}:{mgmt_port}{path}");
        let Ok(resp) = http.get(&url).basic_auth(user, Some(pass)).send().await else {
            continue;
        };
        if let Ok(b) = resp.json::<Value>().await {
            return Some(b);
        }
    }
    None
}

/// Count index-service nodes via the management REST `/pools/default/nodeServices`
/// (readable by the least-privilege app user — unlike `system:nodes`, which needs
/// an admin role). `None` when the topology can't be read.
async fn count_index_nodes(
    connection_string: &str,
    user: &str,
    pass: &str,
    tls: &TlsTrust,
) -> Option<usize> {
    let body = mgmt_json(
        connection_string,
        user,
        pass,
        tls,
        "/pools/default/nodeServices",
    )
    .await?;
    // A node runs the index service iff its `services` map has an `index*` key
    // (indexAdmin / indexScan / indexHttp[s] / …).
    let mut count = 0usize;
    for node in body.get("nodesExt")?.as_array()? {
        if let Some(svcs) = node.get("services").and_then(Value::as_object)
            && svcs.keys().any(|k| k.starts_with("index"))
        {
            count += 1;
        }
    }
    Some(count)
}

impl std::fmt::Debug for CouchbaseConn {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CouchbaseConn")
            .field("bucket", &self.bucket)
            .finish()
    }
}

/// Parsed form of `couchbase[s]://user:pass@hosts[/bucket][?options]`.
///
/// Couchbase connection strings do not normally carry credentials, but every
/// shared ExtendDB factory is handed only a connection string — `SettingsStore`
/// and `DiagnosticsStore` receive nothing else. PostgreSQL URLs carry user,
/// password and database, so the factories assume a self-contained URL. Rather
/// than inventing a side channel, this backend follows the same convention.
pub struct ConnUrl {
    pub endpoint: String,
    pub username: String,
    pub password: String,
    pub bucket: String,
}

pub fn parse_url(url: &str) -> Result<ConnUrl, StorageError> {
    let (scheme, rest) = url.split_once("://").ok_or_else(|| {
        StorageError::Internal(
            "connection string must start with couchbase:// or couchbases://".into(),
        )
    })?;
    if scheme != "couchbase" && scheme != "couchbases" {
        return Err(StorageError::Internal(format!(
            "unsupported scheme `{scheme}`: connection string must start with couchbase:// or couchbases://"
        )));
    }

    let (creds, hostpart) = match rest.rsplit_once('@') {
        Some((c, h)) => (Some(c), h),
        None => (None, rest),
    };
    let (username, password) = match creds {
        Some(c) => {
            let (u, p) = c.split_once(':').unwrap_or((c, ""));
            // RFC 3986 userinfo: a password holding `@`, `:` or `/` is written
            // percent-encoded, and the SDK must get it decoded.
            let (u, p) = (percent_decode(u), percent_decode(p));
            if u.is_empty() {
                return Err(StorageError::Internal(
                    "connection string has an empty username; configure a least-privilege \
                     Couchbase user (couchbase://user:pass@host/bucket)"
                        .into(),
                ));
            }
            (u, p)
        }
        // Fail closed: a connection string with no credentials must NOT silently
        // connect as the cluster Administrator with the default password. Require
        // the operator to supply the least-privilege Couchbase user explicitly.
        None => {
            return Err(StorageError::Internal(
                "connection string has no credentials (expected couchbase://user:pass@host/bucket); \
                 refusing to fall back to Administrator/password — configure the least-privilege \
                 Couchbase user described in docs/couchbase-setup.md".into(),
            ));
        }
    };

    // `hosts[/bucket][?options]`: the options are the SDK's (`network=external`,
    // `kv_connect_timeout`, …) whether they follow the hosts or the bucket, so
    // they stay on the endpoint instead of being dropped with the path.
    let (path, options) = match hostpart.split_once('?') {
        Some((p, o)) => (p, Some(o).filter(|o| !o.is_empty())),
        None => (hostpart, None),
    };
    let (host, bucket) = match path.split_once('/') {
        Some((h, b)) if !b.is_empty() => (h, b),
        Some((h, _)) => (h, "extenddb"),
        None => (path, "extenddb"),
    };

    Ok(ConnUrl {
        endpoint: match options {
            Some(o) => format!("{scheme}://{host}?{o}"),
            None => format!("{scheme}://{host}"),
        },
        username,
        password,
        bucket: bucket.to_string(),
    })
}

/// Decode `%XX` escapes; a `%` not followed by two hex digits stays literal, so
/// a password that merely contains `%` keeps working.
fn percent_decode(s: &str) -> String {
    let hex = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let (Some(h), Some(l)) = (hex(b[i + 1]), hex(b[i + 2]))
        {
            out.push(h << 4 | l);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| s.to_string())
}

impl CouchbaseConn {
    /// Connect from a single self-contained connection string, to a bucket that
    /// holds a deployment. The SDK connection itself only reaches the cluster,
    /// so without [`Self::check_deployment`] a missing bucket "connected", and
    /// `verify` printed OK lines while `serve` came up healthy and 500'd.
    pub async fn from_url(url: &str) -> Result<Self, StorageError> {
        let u = parse_url(url)?;
        let conn = Self::connect(&u.endpoint, &u.username, &u.password, &u.bucket).await?;
        conn.check_deployment().await?;
        Ok(conn)
    }

    /// [`Self::from_url`] for `serve`, which must also not take traffic with a
    /// credential-encryption key that does not open the deployment's secrets
    /// (every SigV4 request would 500). Unsafe bucket settings are logged here;
    /// `init` and `verify` refuse them.
    pub async fn for_server(url: &str) -> Result<Self, StorageError> {
        if let Some(m) = demo_key_refusal(&external_encryption_key(), env_flag(DEMO_MODE)) {
            return Err(StorageError::Internal(m));
        }
        let conn = Self::from_url(url).await?;
        // First, so a catalog that a newer build owns is named as that, not as
        // a key that does not open its secrets (CB-61, CB-52).
        crate::storage_format::check(&conn)
            .await
            .map_err(StorageError::Internal)?;
        match check_encryption_key(&conn).await {
            Ok(KeyStatus::Previous(evidence)) => tracing::warn!(
                "the deployment's secrets are still under EXTENDDB_ENCRYPTION_KEY_PREVIOUS ({evidence}); \
                 run `migrate --yes` to re-encrypt them under the current key, then drop the previous key"
            ),
            Ok(_) => {}
            Err(KeyError::Mismatch(m)) => return Err(StorageError::Internal(m)),
            Err(KeyError::Unavailable(m)) => tracing::warn!("credential-encryption key: {m}"),
        }
        // How many access keys still hold a legacy (not account/principal
        // bound) secret: an operator cannot otherwise tell why they are refused.
        match tokio::time::timeout(
            std::time::Duration::from_secs(20),
            count_legacy_access_keys(&conn),
        )
        .await
        {
            Ok(Ok(c)) => {
                let (warn, msg) = legacy_key_report(&c, env_flag(ALLOW_LEGACY_ACCESS_KEYS));
                if warn {
                    tracing::warn!("{msg}")
                } else {
                    tracing::info!("{msg}")
                }
            }
            Ok(Err(e)) => tracing::warn!("access-key secret forms not counted: {e}"),
            Err(_) => tracing::warn!("access-key secret forms not counted: timed out"),
        }
        match conn.bucket_problems().await {
            Ok(p) if !p.is_empty() => tracing::error!(
                "bucket `{}` has settings that break ExtendDB's guarantees: {}",
                conn.bucket,
                p.join("; ")
            ),
            Ok(_) => {}
            Err(e) => tracing::warn!("bucket settings not checked: {e}"),
        }
        Ok(conn)
    }

    /// Fail unless the bucket exists, is visible to this user and has been
    /// initialised (its `catalog` and `data` scopes exist).
    pub async fn check_deployment(&self) -> Result<(), StorageError> {
        let scopes = self
            .rows(&format!(
                "SELECT RAW s.name FROM system:scopes s WHERE s.`bucket` = '{}'",
                escape(&self.bucket)
            ))
            .await?;
        let names: Vec<&str> = scopes.iter().filter_map(Value::as_str).collect();
        deployment_problem(&self.bucket, &self.query_txn.user, &names)
            .map(|m| {
                crate::capabilities::with_edition_hint(&m, crate::capabilities::capabilities())
            })
            .map_or(Ok(()), |m| Err(StorageError::Internal(m)))
    }

    /// The SDK cluster handle, for the bootstrapper's DDL.
    pub(crate) fn cluster_handle(&self) -> Arc<Cluster> {
        self.cluster.get()
    }

    /// Exercise the REST client query transactions use; `(node, query nodes)`.
    pub(crate) async fn query_txn_ping(&self) -> Result<(String, usize), String> {
        self.query_txn.ping().await
    }

    /// Bucket, collection and index-service settings that silently break the
    /// DynamoDB contract (see [`bucket_problems`]). `Err` when they cannot be
    /// read — no permission, or no seed answers on the management port.
    pub(crate) async fn bucket_problems(&self) -> Result<Vec<String>, String> {
        let path = format!("/pools/default/buckets/{}", self.bucket.replace('%', "%25"));
        let scopes_path = format!("{path}/scopes");
        let (bucket, scopes, indexes) = futures::join!(
            self.query_txn.mgmt_get(&path),
            self.query_txn.mgmt_get(&scopes_path),
            self.query_txn.mgmt_get("/settings/indexes"),
        );
        let ok = |r: Result<(u16, Value), String>| match r {
            Ok((200, v)) => Some(v),
            _ => None,
        };
        let bucket = match bucket? {
            (200, v) => v,
            (403, _) => {
                return Err(format!(
                    "user `{}` may not read the bucket settings",
                    self.query_txn.user
                ));
            }
            (s, _) => return Err(format!("GET {path}: HTTP {s}")),
        };
        let durability = self.durability.as_ref().map(|d| d.to_string());
        Ok(bucket_problems(
            &bucket,
            ok(scopes).as_ref(),
            ok(indexes).as_ref(),
            durability.as_deref(),
        ))
    }

    pub async fn connect(
        connection_string: &str,
        username: &str,
        password: &str,
        bucket: &str,
    ) -> Result<Self, StorageError> {
        // A configured but malformed credential-encryption key used to let `serve`
        // start and then fail every authenticated request; refuse up front instead.
        startup_key_check(external_encryption_key())?;
        // Likewise every other knob, including those read only later.
        let knobs = validate_knobs().map_err(StorageError::Internal)?;
        let tls = TlsTrust::from_env(connection_string, knobs.tls_insecure)
            .map_err(StorageError::Internal)?;
        for (name, _) in conn_options(connection_string) {
            if !SDK_CONN_OPTIONS.contains(&name) {
                tracing::warn!(
                    "connection-string option `{name}` is not one the Couchbase Rust SDK knows; it is ignored"
                );
            }
        }
        // The SDK retries an unreachable/refusing seed forever, so without a bound
        // `verify` (a readiness probe) and `serve` hang instead of reporting it.
        let cluster = Arc::new(ClusterCell::new(
            connect_cluster(
                connection_string,
                username,
                password,
                &tls,
                knobs.connect_timeout,
            )
            .await?,
            ConnectParams {
                endpoint: connection_string.to_string(),
                username: username.to_string(),
                password: password.to_string(),
                tls: tls.clone(),
                limit: knobs.connect_timeout,
            },
        ));
        let durability = knobs.durability.clone();
        tracing::info!(
            "KV write durability: {} (EXTENDDB_DURABILITY={})",
            match &durability {
                None => "none (in-memory on active)".to_string(),
                Some(d) => format!("{d:?}"),
            },
            std::env::var("EXTENDDB_DURABILITY").unwrap_or_else(|_| "unset".into())
        );
        tracing::info!("scan/query consistency: request_plus (strong)");
        tracing::info!(
            "table isolation: {}; Couchbase TLS: {}",
            knobs.isolation,
            tls.describe()
        );
        // Size GSI replicas against the live cluster (clamped to index-node count).
        resolve_and_set_index_replicas(connection_string, username, password, &tls).await;
        // The reindex reconciler is fed by Eventing; say now if there is none.
        {
            let caps = crate::capabilities::capabilities();
            let eventing = if caps.enterprise {
                mgmt_json(
                    connection_string,
                    username,
                    password,
                    &tls,
                    "/pools/default/nodeServices",
                )
                .await
                .as_ref()
                .and_then(crate::capabilities::has_eventing_service)
            } else {
                None
            };
            if let Some(w) = crate::capabilities::eventing_warning(caps, eventing) {
                tracing::warn!("{w}");
            }
            if let Some(w) = crate::capabilities::account_rbac_warning(
                knobs.isolation,
                env_flag("EXTENDDB_PROVISION_ACCOUNT_RBAC"),
                caps,
            ) {
                tracing::warn!("{w}");
            }
        }
        // Community Edition: collection or scope isolation needs the `admin` role; say so now
        // rather than at the first CreateTable.
        let caps = crate::capabilities::capabilities();
        if !caps.enterprise && knobs.isolation != "shared" {
            let who = mgmt_json(connection_string, username, password, &tls, "/whoami").await;
            let admin = who.as_ref().and_then(crate::capabilities::has_admin_role);
            if let Some(w) =
                crate::capabilities::isolation_role_warning(knobs.isolation, caps, admin)
            {
                tracing::warn!("{w}");
            }
        }

        // Build the REST query-transaction client. The scheme/host come from the
        // connection string; `couchbases://` ⇒ TLS. EXTENDDB_QUERY_TLS_INSECURE=1
        // accepts a self-signed cluster cert (dev); default validates.
        let scheme = if connection_string.starts_with("couchbases://") {
            "https"
        } else {
            "http"
        };
        // First host from the connection string: drop the scheme, then take up to
        // the first of `/ ? ,`, then strip any `:port`.
        let after_scheme = connection_string
            .split("://")
            .nth(1)
            .unwrap_or(connection_string);
        let first_host = after_scheme.split(['/', '?', ',']).next().unwrap_or("");
        let seed_host = first_host
            .rsplit_once(':')
            .map(|(h, _)| h)
            .unwrap_or(first_host)
            .to_string();
        let txtimeout = txn_timeout(std::env::var("EXTENDDB_TXN_TIMEOUT").ok().as_deref());
        tracing::info!("query-transaction timeout: {}ms", txtimeout.as_millis());
        let mut cb = reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(10))
            .timeout(txtimeout + TXN_HTTP_SLACK);
        if std::env::var("EXTENDDB_QUERY_TLS_INSECURE").as_deref() == Ok("1") {
            cb = cb.danger_accept_invalid_certs(true);
        }
        // The SDK's trust: the CA file, and EXTENDDB_QUERY_TLS_INSECURE in any accepted spelling.
        let cb = tls.http(cb).map_err(StorageError::Internal)?;
        let http = cb
            .build()
            .map_err(|e| StorageError::Internal(e.to_string()))?;
        let query_txn = Arc::new(QueryTxn {
            http,
            scheme,
            user: username.to_string(),
            pass: password.to_string(),
            seed_host,
            seeds: seed_hosts(connection_string),
            external: conn_options(connection_string).contains(&("network", "external")),
            cluster: cluster.clone(),
            nodes: RwLock::new(Vec::new()),
            rr: AtomicUsize::new(0),
            durability: query_durability(),
            txtimeout,
            atr_collection: RwLock::new(Some(format!(
                "`{bucket}`.`{DATA_SCOPE}`.`{TXN_ATR_COLLECTION}`"
            ))),
        });

        tracing::info!(
            "storage deadlines: KV {}ms, query = server timeout + {}ms; watchdog: {}",
            knobs.resilience.kv_deadline.as_millis(),
            knobs.resilience.query_margin.as_millis(),
            if knobs.resilience.watchdog_enabled {
                "on"
            } else {
                "off"
            }
        );
        let this = Self {
            cluster,
            limits: knobs.resilience,
            bucket: bucket.to_string(),
            durability,
            query_txn,
        };
        // Before anything is served: stream times taken from here on are
        // already on the cluster's clock, whatever the watchdog does later.
        this.measure_clock_at_startup().await;
        Ok(this)
    }

    /// One clock sample: `SELECT RAW NOW_MILLIS()` between two host readings,
    /// as an offset (cluster minus host, ms). `Err` for a failed query or a
    /// round trip too long to trust.
    async fn sample_clock(&self, deadline: std::time::Duration) -> Result<i64, String> {
        let cluster = self.cluster.get();
        let query = async {
            let before = crate::clock::unix_ms();
            let mut result = cluster
                .query(
                    "SELECT RAW NOW_MILLIS()".to_string(),
                    Some(QueryOptions::new().server_timeout(deadline)),
                )
                .await
                .map_err(|e| e.to_string())?;
            let mut rows = Box::pin(result.rows::<Value>());
            let mut cluster_ms = None;
            while let Some(r) = rows.next().await {
                cluster_ms = r.map_err(|e| e.to_string())?.as_f64().or(cluster_ms);
            }
            let after = crate::clock::unix_ms();
            let c = cluster_ms.ok_or("NOW_MILLIS() returned no number")?;
            crate::cluster_clock::offset_from_sample(before, c as i64, after).ok_or_else(|| {
                format!(
                    "round trip of {}ms is over the {}ms limit",
                    after - before,
                    crate::cluster_clock::MAX_RTT_MS
                )
            })
        };
        tokio::time::timeout(deadline, query)
            .await
            .map_err(|_| format!("no answer within {}ms", deadline.as_millis()))?
    }

    /// Take the connect-time clock measurement (bounded by
    /// [`crate::cluster_clock::STARTUP_BUDGET`]); on failure carry on with this host's
    /// clock and say so.
    async fn measure_clock_at_startup(&self) {
        use crate::cluster_clock::{STARTUP_BUDGET, Startup, measure_at_startup};
        let deadline = self.limits.probe_deadline.min(STARTUP_BUDGET);
        match measure_at_startup(|| self.sample_clock(deadline), STARTUP_BUDGET).await {
            Startup::Measured {
                accepted,
                offset_ms,
            } => tracing::info!(
                "cluster clock: this host is {}ms {} the cluster's (median of {accepted} samples)",
                offset_ms.abs(),
                if offset_ms >= 0 { "behind" } else { "ahead of" }
            ),
            Startup::Unmeasured { last_error } => tracing::warn!(
                "cluster clock: not measured at startup ({last_error}); using this host's clock \
                 until a sample succeeds, so API hosts' clocks must agree within the gap margin"
            ),
        }
    }

    /// Keep the cluster-clock offset current: one sample every
    /// [`crate::cluster_clock::SAMPLE_INTERVAL`], independent of the watchdog (which
    /// may be disabled). A failed sample changes nothing; a long run of them
    /// is logged. Runs until `shutdown`.
    pub async fn run_clock_sync(&self, shutdown: extenddb_storage::hooks::CancellationToken) {
        use crate::cluster_clock as clock;
        let deadline = self.limits.probe_deadline;
        loop {
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(clock::SAMPLE_INTERVAL) => {}
            }
            let r = tokio::select! {
                () = shutdown.cancelled() => return,
                r = self.sample_clock(deadline) => r,
            };
            match r {
                Ok(off) => {
                    let before = clock::status();
                    clock::record_sample(off);
                    if before.stale() || !before.measured {
                        tracing::info!(
                            "cluster clock: measured again after {} failed attempts",
                            before.failed_since_ok
                        );
                    }
                }
                Err(e) => {
                    clock::record_failure();
                    let st = clock::status();
                    // First failure, then about once an interval-hour; stale ones always.
                    if st.failed_since_ok == 1
                        || (st.stale() && st.failed_since_ok.checked_rem(20) == Some(0))
                    {
                        tracing::warn!(
                            "cluster clock: sample failed ({e}); keeping offset {}ms{}",
                            st.offset_ms,
                            if st.measured { "" } else { " (never measured)" }
                        );
                    }
                }
            }
        }
    }

    /// Probe the current connection once (see [`probe_cluster`]).
    async fn probe_current(&self) -> Result<KvVerdict, ProbeFailure> {
        probe_cluster(
            &self.cluster.get(),
            &self.bucket,
            self.limits.probe_deadline,
        )
        .await
    }

    /// Build a new SDK connection, prove it answers, and swap it in. The old one
    /// stays in use if the new one does not answer (so a rebuild during a real
    /// outage changes nothing), and is dropped once its in-flight calls end.
    async fn rebuild_cluster(&self, current: KvVerdict) -> Result<(), String> {
        let p = &self.cluster.params;
        let fresh = connect_cluster(&p.endpoint, &p.username, &p.password, &p.tls, p.limit)
            .await
            .map_err(|e| e.to_string())?;
        // A new connection can itself start in the same stuck state while the
        // node is still coming up, so it must answer before it is used.
        let fresh_verdict = probe_cluster(&fresh, &self.bucket, self.limits.probe_deadline * 2)
            .await
            .map_err(ProbeFailure::message)?;
        // Never trade a connection for one that is no better (L1): with a data
        // node down, a fresh connection sees the same keys fail, and the old
        // one may even have reached more nodes.
        if !rebuild_improves(current, fresh_verdict) {
            return Err(format!(
                "the new connection answers {} of {KV_PROBE_KEYS} probe keys, no better than the \
                 current one ({}); kept the current connection",
                keys_answering(fresh_verdict),
                keys_answering(current)
            ));
        }
        drop(self.cluster.swap(Arc::new(fresh)));
        CLUSTER_REBUILDS.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// The storage watchdog (CB-02): probe KV and the query service every
    /// `EXTENDDB_WATCHDOG_INTERVAL`; after `EXTENDDB_WATCHDOG_FAILURES` failures
    /// in a row, rebuild the SDK connection, with exponential backoff while that
    /// fails. With `EXTENDDB_STORAGE_EXIT_AFTER` set, exit the process once
    /// KV has stayed unreachable that long (a query-only outage never exits). Runs until `shutdown`.
    pub async fn run_watchdog(&self, shutdown: extenddb_storage::hooks::CancellationToken) {
        let cfg = self.limits;
        if !cfg.watchdog_enabled {
            tracing::warn!("storage watchdog disabled (EXTENDDB_WATCHDOG_DISABLED)");
            return;
        }
        tracing::info!(
            "storage watchdog: probe every {}ms (deadline {}ms), rebuild after {} failures, exit after {}",
            cfg.probe_interval.as_millis(),
            cfg.probe_deadline.as_millis(),
            cfg.fail_threshold,
            cfg.exit_after
                .map_or_else(|| "never".to_string(), |t| format!("{}s", t.as_secs()))
        );
        let started = std::time::Instant::now();
        let mut wd = Watchdog::new(cfg);
        let mut down_log_at: Option<std::time::Instant> = None;
        let mut last_probe_end = std::time::Instant::now();
        let mut degraded_since: Option<std::time::Instant> = None;
        let mut degraded_warn_at = std::time::Instant::now();
        loop {
            // The next probe comes at the end of the interval, or early after a
            // KV deadline overrun (never closer than NUDGE_MIN_SPACING).
            let since = last_probe_end.elapsed();
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(next_probe_wait(since, cfg.probe_interval, false)) => {}
                () = PROBE_NOW.notified() => {
                    let wait = next_probe_wait(last_probe_end.elapsed(), cfg.probe_interval, true);
                    tokio::select! {
                        () = shutdown.cancelled() => return,
                        () = tokio::time::sleep(wait) => {}
                    }
                }
            }
            let probe = tokio::select! {
                () = shutdown.cancelled() => return,
                r = self.probe_current() => r,
            };
            // KV deadlines and the exit follow the KV probe alone; the rebuild
            // follows the whole probe (KV and query).
            let kv_failed = kv_probe_failed(&probe);
            STORAGE_SUSPECT.store(kv_failed, Ordering::Relaxed);
            let verdict = verdict_of(&probe);
            let (mut round_ok, round_kv_ok) = round_inputs(&probe);
            // Probes answer but every real KV call has been missing its deadline for a
            // while: the connection is wedged. Count the round as failed so it is rebuilt
            // (a rebuild that probes fully up replaces it), and never start the exit clock
            // for it: the probes say KV is reachable.
            if verdict_of(&probe) == KvVerdict::Up && kv_liveness_wedged() {
                tracing::warn!(
                    "storage probes answer, but every real KV call has missed its deadline for \
                     {}s or more: treating the connection as wedged and rebuilding it",
                    crate::resilience::WEDGE_MIN_SILENCE.as_secs()
                );
                round_ok = false;
            }
            let failed_keys = match verdict {
                KvVerdict::Up => 0,
                KvVerdict::Degraded { failed, .. } => failed,
                KvVerdict::Down => KV_PROBE_KEYS,
            };
            KV_PROBE_FAILED_KEYS.store(failed_keys, Ordering::Relaxed);
            KV_DEGRADED.store(
                matches!(verdict, KvVerdict::Degraded { .. }),
                Ordering::Relaxed,
            );
            // A partly answering keyspace (one node down, no failover): logged
            // when it starts and ends, again every 10 min (an error from 30 min
            // on), and exported as a gauge. It rebuilds the connection like any
            // failing round but never starts the exit clock (L1).
            match (verdict, degraded_since) {
                (KvVerdict::Degraded { failed, total }, None) => {
                    degraded_since = Some(std::time::Instant::now());
                    degraded_warn_at = std::time::Instant::now();
                    tracing::warn!(
                        "storage degraded: {failed} of {total} KV probe keys do not answer \
                         (a data node is probably down and not failed over, or the connection \
                         to it is stuck); the rest of the keyspace is served. The connection is \
                         rebuilt after {} such rounds in a row; the process never exits for this",
                        cfg.fail_threshold
                    );
                }
                (KvVerdict::Degraded { failed, total }, Some(since))
                    if degraded_warn_at.elapsed() >= DEGRADED_REWARN =>
                {
                    degraded_warn_at = std::time::Instant::now();
                    let mins = since.elapsed().as_secs() / 60;
                    if mins >= 30 {
                        tracing::error!(
                            "storage still degraded after {mins} min: {failed} of {total} KV probe \
                             keys do not answer; requests whose key lives on that node fail"
                        );
                    } else {
                        tracing::warn!(
                            "storage still degraded after {mins} min: {failed} of {total} KV probe \
                             keys do not answer"
                        );
                    }
                }
                (KvVerdict::Degraded { .. }, Some(_)) => {}
                (_, Some(since)) => {
                    degraded_since = None;
                    tracing::info!(
                        "storage degraded state over after {}s ({})",
                        since.elapsed().as_secs(),
                        if verdict == KvVerdict::Up {
                            "every KV probe key answers"
                        } else {
                            "now fully down"
                        }
                    );
                }
                (_, None) => {}
            }
            let probe: Result<(), String> = match (&probe, verdict) {
                (Ok(_), KvVerdict::Degraded { failed, total }) => {
                    Err(format!("KV probe: {failed} of {total} keys do not answer"))
                }
                _ => probe.map(|_| ()).map_err(ProbeFailure::message),
            };
            match wd.probe_split(started.elapsed(), round_ok, round_kv_ok) {
                Decision::Healthy => {
                    if let Some(t) = down_log_at.take() {
                        tracing::info!("storage reachable again after {}s", t.elapsed().as_secs());
                    }
                }
                Decision::Failing(n) => {
                    down_log_at.get_or_insert_with(std::time::Instant::now);
                    tracing::warn!(
                        "storage probe failed ({n} in a row): {}",
                        probe.err().unwrap_or_default()
                    );
                }
                Decision::Backoff { at } => {
                    tracing::debug!("storage still down; next rebuild at +{}s", at.as_secs());
                }
                Decision::Rebuild => {
                    down_log_at.get_or_insert_with(std::time::Instant::now);
                    tracing::warn!(
                        "storage unreachable ({}); rebuilding the Couchbase connection (attempt {})",
                        probe.err().unwrap_or_default(),
                        wd.rebuild_failures() + 1
                    );
                    let r = tokio::select! {
                        () = shutdown.cancelled() => return,
                        r = self.rebuild_cluster(verdict) => r,
                    };
                    wd.rebuilt(started.elapsed(), r.is_ok());
                    match r {
                        Ok(()) => {
                            tracing::info!(
                                "Couchbase connection rebuilt and answering (rebuild {} since start)",
                                storage_cluster_rebuilds()
                            );
                            down_log_at = None;
                            STORAGE_SUSPECT.store(false, Ordering::Relaxed);
                            kv_liveness_reset();
                        }
                        Err(e) => tracing::warn!(
                            "Couchbase connection rebuild failed: {e}; retrying in {}s",
                            cfg.backoff(wd.rebuild_failures()).as_secs()
                        ),
                    }
                }
                Decision::Exit => {
                    tracing::error!(
                        "storage has been unreachable for {}s and rebuilds have not restored it; \
                         exiting so the orchestrator restarts the process \
                         (EXTENDDB_STORAGE_EXIT_AFTER)",
                        cfg.exit_after.map_or(0, |t| t.as_secs())
                    );
                    std::process::exit(STORAGE_EXIT_CODE);
                }
            }
            last_probe_end = std::time::Instant::now();
        }
    }

    /// `bucket`.`catalog`.`collection`, backtick-quoted.
    pub fn catalog(&self, collection: &str) -> String {
        format!("`{}`.`{CATALOG_SCOPE}`.`{collection}`", self.bucket)
    }

    /// Handle for KV access — needed for CAS, which the query service does not
    /// expose. Cheap: the SDK manages connections in background tasks.
    pub fn kv(&self, scope: &str, collection: &str) -> KvHandle {
        let cluster = self.cluster.get();
        let collection = cluster
            .bucket(self.bucket.as_str())
            .scope(scope)
            .collection(collection);
        KvHandle {
            collection,
            _cluster: cluster,
        }
    }

    /// The configured KV write durability, if any. `None` = active-memory only.
    pub fn durability(&self) -> Option<DurabilityLevel> {
        self.durability.clone()
    }

    /// Run a KV call under `EXTENDDB_KV_DEADLINE`. The SDK's own timeouts answer
    /// first when it works; this bound exists for the state where it does not
    /// (CB-02: no connected KV endpoint and a wait with no deadline). The outer
    /// `Result` is the deadline, the inner one the SDK's.
    async fn kv_within<T: KvAnswer>(
        &self,
        kind: CallKind,
        what: &'static str,
        fut: impl std::future::Future<Output = T>,
    ) -> Result<T, StorageError> {
        let limit = self
            .limits
            .effective_kv_deadline(STORAGE_SUSPECT.load(Ordering::Relaxed));
        // Test only (`fault-hooks`): the call really runs, then its ANSWER is held
        // at `kv_answer_stall_<what>` (e.g. `kv_answer_stall_upsert`), so a
        // write lands on the server after its caller's deadline passed.
        #[cfg(feature = "fault-hooks")]
        let fut = async move {
            let answer = fut.await;
            if kind == CallKind::Write {
                crate::fault::point(&format!("kv_answer_stall_{what}")).await;
            }
            answer
        };
        let out = self.within(kind, what, limit, fut).await;
        record_kv_outcome(kind, &out);
        // `within` answers `Err` only for a deadline miss; any answer, even an error
        // one such as "not found", shows the connection carries traffic.
        kv_liveness_note(out.is_ok());
        out
    }

    /// The configured KV deadline (`EXTENDDB_KV_DEADLINE`): the longest any one
    /// KV call may take. The engine sizes a plain write's lease from it.
    pub fn kv_deadline(&self) -> std::time::Duration {
        self.limits.kv_deadline
    }

    /// Run any storage call under `limit`; on expiry, the error class is
    /// [`deadline_error`]'s. The first few expiries and then every 100th are
    /// logged (an outage would otherwise log once per request).
    async fn within<T>(
        &self,
        kind: CallKind,
        what: &'static str,
        limit: std::time::Duration,
        fut: impl std::future::Future<Output = T>,
    ) -> Result<T, StorageError> {
        match tokio::time::timeout(limit, Box::pin(fut)).await {
            Ok(v) => Ok(v),
            Err(_) => {
                let n = DEADLINE_HITS.fetch_add(1, Ordering::Relaxed) + 1;
                if n <= 3 || n.is_multiple_of(100) {
                    tracing::warn!(
                        "storage {what} ({kind:?}) missed its {}ms deadline (call {n} since start)",
                        limit.as_millis()
                    );
                }
                // Ask the watchdog to probe now instead of at its next tick. The
                // overrun itself is not a probe failure: the probe decides.
                // While the keyspace is known to be degraded the overrun is
                // expected, so it does not nudge an early probe (that would
                // make every probe wait out its deadline more often).
                if !KV_DEGRADED.load(Ordering::Relaxed) {
                    PROBE_NOW.notify_one();
                }
                Err(deadline_error(kind, what, limit))
            }
        }
    }

    /// Atomically increment a counter document, creating it at `initial` if
    /// absent. This is the monotonic sequence source stream shards need;
    /// PostgreSQL uses `nextval` for the same job.
    pub async fn kv_increment(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
        initial: u64,
    ) -> Result<u64, StorageError> {
        guard_key(key)?;
        let mut opts = couchbase::options::kv_binary_options::IncrementOptions::new()
            .delta(1)
            .initial(initial);
        if let Some(d) = self.durability() {
            opts = opts.durability_level(d);
        }
        let res = self
            .kv_within(
                CallKind::Write,
                "increment",
                self.kv(scope, collection).binary().increment(key, opts),
            )
            .await?
            .map_err(|e| kv_failure(&e))?;
        Ok(res.content())
    }

    /// Fetch a document with its CAS token.
    pub async fn kv_get_cas(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
    ) -> Result<Option<(Value, u64)>, StorageError> {
        guard_key(key)?;
        match self
            .kv_within(
                CallKind::Read,
                "get",
                self.kv(scope, collection).get(key, None),
            )
            .await?
        {
            Ok(res) => {
                let cas = res.cas();
                let v: Value = res
                    .content_as()
                    .map_err(|e| StorageError::Internal(format!("decode failed: {e}")))?;
                Ok(Some((v, cas)))
            }
            // A document in a scope/collection that no longer exists is, for every
            // caller, simply absent — map it to `None` rather than a hard error (a
            // dropped-table collection must not wedge the reindex reconciler).
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::DocumentNotFound
                        | ErrorKind::ScopeNotFound
                        | ErrorKind::CollectionNotFound
                ) =>
            {
                Ok(None)
            }
            Err(e) => Err(kv_failure(&e)),
        }
    }

    /// A document read on the authentication path, with the CAS a writer may use
    /// (`None` when a replica served it). With [`AUTH_REPLICA_READ`] on, an
    /// active-node read that missed its deadline or answered temporary-failure
    /// is retried once from the first replica; otherwise this is [`Self::kv_get_cas`].
    /// Never use for a read that feeds a write.
    pub(crate) async fn kv_get_auth_doc(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
    ) -> Result<Option<(Value, Option<u64>)>, StorageError> {
        if !env_flag(AUTH_REPLICA_READ) {
            return Ok(self
                .kv_get_cas(scope, collection, key)
                .await?
                .map(|(v, c)| (v, Some(c))));
        }
        guard_key(key)?;
        let (deadline, kind, original) = match self
            .kv_within(
                CallKind::Read,
                "get",
                self.kv(scope, collection).get(key, None),
            )
            .await
        {
            Err(deadline) => (true, None, deadline),
            Ok(Ok(res)) => {
                let cas = res.cas();
                return res
                    .content_as()
                    .map(|v: Value| Some((v, auth_read_cas(false, cas))))
                    .map_err(|e| StorageError::Internal(format!("decode failed: {e}")));
            }
            Ok(Err(e))
                if matches!(
                    e.kind(),
                    ErrorKind::DocumentNotFound
                        | ErrorKind::ScopeNotFound
                        | ErrorKind::CollectionNotFound
                ) =>
            {
                return Ok(None);
            }
            Ok(Err(e)) => (false, Some(e.kind().clone()), kv_failure(&e)),
        };
        if !replica_retry_wanted(deadline, kind.as_ref()) {
            return Err(original);
        }
        let strategy = couchbase::get_replica_strategy::GetReplicaStrategy::from_index(
            couchbase::get_replica_strategy::ReplicaIndex::First,
            None,
        );
        let replica = match self
            .kv_within(
                CallKind::Read,
                "get_replica",
                self.kv(scope, collection).get_replica(key, strategy, None),
            )
            .await
        {
            Ok(Ok(res)) => res,
            // No answer from a replica either (no replica, not there yet, node
            // down): the active node's error is the one to report.
            _ => return Err(original),
        };
        let doc: Value = replica
            .content_as()
            .map_err(|e| StorageError::Internal(format!("decode failed: {e}")))?;
        if first_replica_use(&AUTH_REPLICA_WARNED) {
            tracing::warn!(
                "auth: credential {}*** served from a replica because its active node did not \
                 answer; the data may be stale ({AUTH_REPLICA_READ}=on; logged once per process)",
                crate::credentials::key_prefix(key)
            );
        }
        Ok(Some((
            doc,
            auth_read_cas(replica.is_replica(), replica.cas()),
        )))
    }

    /// [`Self::kv_get_auth_doc`] without the CAS, for reads that feed no write.
    pub(crate) async fn kv_get_auth(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
    ) -> Result<Option<Value>, StorageError> {
        Ok(self
            .kv_get_auth_doc(scope, collection, key)
            .await?
            .map(|(v, _)| v))
    }

    /// Like [`Self::kv_get_cas`] but tolerant of a document that exists yet can't
    /// be decoded as JSON — a foreign document sharing the collection, such as a
    /// Couchbase Sync Gateway `_sync:*` metadata / old-revision doc. Such a doc
    /// comes back as `Ok(Some((None, cas)))` instead of a hard error, so the
    /// caller can DROP it rather than retry a doomed decode forever. `Ok(None)`
    /// still means the document is absent; `Err` is reserved for real I/O faults.
    pub async fn kv_get_cas_opt(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
    ) -> Result<Option<(Option<Value>, u64)>, StorageError> {
        guard_key(key)?;
        match self
            .kv_within(
                CallKind::Read,
                "get",
                self.kv(scope, collection).get(key, None),
            )
            .await?
        {
            Ok(res) => {
                let cas = res.cas();
                match res.content_as::<Value>() {
                    Ok(v) => Ok(Some((Some(v), cas))),
                    Err(_) => Ok(Some((None, cas))),
                }
            }
            // A dropped scope/collection reads as absent, not an error — otherwise a
            // queue entry for a since-dropped table would wedge the reconciler.
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::DocumentNotFound
                        | ErrorKind::ScopeNotFound
                        | ErrorKind::CollectionNotFound
                ) =>
            {
                Ok(None)
            }
            Err(e) => Err(kv_failure(&e)),
        }
    }

    /// Replace a document only if it still carries `cas`.
    ///
    /// `Ok(false)` means someone else wrote first — the caller should re-read
    /// and retry. This is the primitive DynamoDB conditional writes and
    /// `UpdateItem` are built on.
    pub async fn kv_replace_cas(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
        value: &Value,
        cas: u64,
    ) -> Result<bool, StorageError> {
        guard_key(key)?;
        guard_doc_size(value)?;
        let mut opts = ReplaceOptions::new().cas(cas);
        if let Some(d) = self.durability() {
            opts = opts.durability_level(d);
        }
        match self
            .kv_within(
                CallKind::Write,
                "replace",
                self.kv(scope, collection).replace(key, value, opts),
            )
            .await?
        {
            Ok(_) => Ok(true),
            Err(e) if matches!(e.kind(), ErrorKind::CasMismatch) => Ok(false),
            Err(e) if matches!(e.kind(), ErrorKind::DocumentNotFound) => Ok(false),
            Err(e) if matches!(e.kind(), ErrorKind::ValueTooLarge) => Err(value_too_large(&e)),
            Err(e) => Err(kv_failure(&e)),
        }
    }

    /// Durable KV upsert. Used for item writes (unconditional put) instead of a
    /// N1QL UPSERT, so the write carries the configured durability level — the
    /// query service has no per-statement durability in this SDK.
    pub async fn kv_upsert(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
        value: &Value,
    ) -> Result<(), StorageError> {
        guard_key(key)?;
        guard_doc_size(value)?;
        let mut opts = UpsertOptions::new();
        if let Some(d) = self.durability() {
            opts = opts.durability_level(d);
        }
        self.kv_within(
            CallKind::Write,
            "upsert",
            self.kv(scope, collection).upsert(key, value, opts),
        )
        .await?
        .map(|_| ())
        .map_err(|e| match e.kind() {
            ErrorKind::ValueTooLarge => value_too_large(&e),
            _ => kv_failure(&e),
        })
    }

    /// Durable KV insert. `Ok(false)` if the key already exists — the same
    /// contract as [`Self::insert_new`], so a conditional/new-item create can
    /// tell "someone got there first" from a real error.
    pub async fn kv_insert(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
        value: &Value,
    ) -> Result<bool, StorageError> {
        guard_key(key)?;
        guard_doc_size(value)?;
        let mut opts = InsertOptions::new();
        if let Some(d) = self.durability() {
            opts = opts.durability_level(d);
        }
        match self
            .kv_within(
                CallKind::Write,
                "insert",
                self.kv(scope, collection).insert(key, value, opts),
            )
            .await?
        {
            Ok(_) => Ok(true),
            Err(e) if matches!(e.kind(), ErrorKind::DocumentExists) => Ok(false),
            Err(e) if matches!(e.kind(), ErrorKind::ValueTooLarge) => Err(value_too_large(&e)),
            Err(e) => Err(kv_failure(&e)),
        }
    }

    /// Insert a short-lived document that Couchbase expires on its own after
    /// `ttl` (`Ok(false)` if the key exists). Used for the transaction lease; it
    /// carries the backend's durability level (below), because a lease lost in a
    /// failover would let a plain write into a transaction's commit.
    pub async fn kv_insert_expiring(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
        value: &Value,
        ttl: std::time::Duration,
    ) -> Result<bool, StorageError> {
        Ok(self
            .kv_insert_expiring_cas(scope, collection, key, value, ttl)
            .await?
            .is_some())
    }

    /// [`Self::kv_insert_expiring`] that also returns the CAS the insert
    /// produced: `Some(cas)` = written, `None` = the key exists. A lease holder
    /// that keeps the CAS can remove its own lease with one CAS-guarded remove
    /// and no read first.
    pub async fn kv_insert_expiring_cas(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
        value: &Value,
        ttl: std::time::Duration,
    ) -> Result<Option<u64>, StorageError> {
        guard_key(key)?;
        match self
            .kv_within(
                CallKind::Write,
                "insert",
                self.kv(scope, collection).insert(key, value, {
                    // Leases carry the backend's durability: a lease lost in a
                    // failover would let a plain write into a transaction's commit.
                    let mut opts = InsertOptions::new().expiry(ttl);
                    if let Some(d) = self.durability() {
                        opts = opts.durability_level(d);
                    }
                    opts
                }),
            )
            .await?
        {
            Ok(r) => Ok(Some(r.cas())),
            Err(e) if matches!(e.kind(), ErrorKind::DocumentExists) => Ok(None),
            Err(e) => Err(kv_failure(&e)),
        }
    }

    /// Replace a document only if it still carries `cas`, with a fresh native
    /// expiry (a plain replace would clear it). `Ok(false)` = changed or gone.
    pub async fn kv_replace_cas_expiring(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
        value: &Value,
        cas: u64,
        ttl: std::time::Duration,
    ) -> Result<bool, StorageError> {
        guard_key(key)?;
        match self
            .kv_within(
                CallKind::Write,
                "replace",
                self.kv(scope, collection).replace(key, value, {
                    let mut opts = ReplaceOptions::new().cas(cas).expiry(ttl);
                    if let Some(d) = self.durability() {
                        opts = opts.durability_level(d);
                    }
                    opts
                }),
            )
            .await?
        {
            Ok(_) => Ok(true),
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::CasMismatch | ErrorKind::DocumentNotFound
                ) =>
            {
                Ok(false)
            }
            Err(e) => Err(kv_failure(&e)),
        }
    }

    /// Durable KV remove. Absent key is a no-op (`Ok`), matching the N1QL
    /// DELETE it replaces.
    pub async fn kv_remove(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
    ) -> Result<(), StorageError> {
        guard_key(key)?;
        let mut opts = RemoveOptions::new();
        if let Some(d) = self.durability() {
            opts = opts.durability_level(d);
        }
        match self
            .kv_within(
                CallKind::Write,
                "remove",
                self.kv(scope, collection).remove(key, opts),
            )
            .await?
        {
            Ok(_) => Ok(()),
            Err(e) if matches!(e.kind(), ErrorKind::DocumentNotFound) => Ok(()),
            Err(e) => Err(kv_failure(&e)),
        }
    }

    /// Remove a document only if it still carries `cas`. `Ok(false)` means it
    /// was rewritten first (e.g. a newer mutation re-enqueued it) — the caller
    /// should leave it in place. Used by the reindex reconciler to dequeue a
    /// work item without dropping an edit that arrived mid-reindex.
    pub async fn kv_remove_cas(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
        cas: u64,
    ) -> Result<bool, StorageError> {
        guard_key(key)?;
        let mut opts = RemoveOptions::new().cas(cas);
        if let Some(d) = self.durability() {
            opts = opts.durability_level(d);
        }
        match self
            .kv_within(
                CallKind::Write,
                "remove",
                self.kv(scope, collection).remove(key, opts),
            )
            .await?
        {
            Ok(_) => Ok(true),
            Err(e) if matches!(e.kind(), ErrorKind::CasMismatch) => Ok(false),
            Err(e) if matches!(e.kind(), ErrorKind::DocumentNotFound) => Ok(true),
            Err(e) => Err(kv_failure(&e)),
        }
    }

    /// Like [`Self::kv_remove_cas`] but **strict about a vanished document**: a
    /// `DocumentNotFound` is reported as `Ok(false)` (a lost CAS race) rather than
    /// `Ok(true)` (idempotent success). A caller running a read-check-remove loop
    /// needs this: if the document it read is already gone, the removal it intended
    /// did not happen as specified, and it must re-read and re-decide (e.g. a
    /// conditional delete must then fail its condition against the now-absent item,
    /// not report a spurious success). The lenient `kv_remove_cas` stays for
    /// idempotent cleanup paths (lease release, queue drain) where already-gone is
    /// the desired outcome.
    pub async fn kv_remove_cas_strict(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
        cas: u64,
    ) -> Result<bool, StorageError> {
        guard_key(key)?;
        let mut opts = RemoveOptions::new().cas(cas);
        if let Some(d) = self.durability() {
            opts = opts.durability_level(d);
        }
        match self
            .kv_within(
                CallKind::Write,
                "remove",
                self.kv(scope, collection).remove(key, opts),
            )
            .await?
        {
            Ok(_) => Ok(true),
            Err(e)
                if matches!(
                    e.kind(),
                    ErrorKind::CasMismatch | ErrorKind::DocumentNotFound
                ) =>
            {
                Ok(false)
            }
            Err(e) => Err(kv_failure(&e)),
        }
    }

    /// `bucket`.`data`.`collection`, backtick-quoted.
    pub fn data(&self, collection: &str) -> String {
        format!("`{}`.`{DATA_SCOPE}`.`{collection}`", self.bucket)
    }

    /// Fully-quoted keyspace for an arbitrary scope + collection in this bucket.
    /// The per-table isolation ladder (GA-checklist P2.5) places a table's item
    /// documents in a scope/collection other than the shared `data.items`, so
    /// the data paths address them through this rather than the fixed `data()`.
    pub fn keyspace(&self, scope: &str, collection: &str) -> String {
        format!("`{}`.`{scope}`.`{collection}`", self.bucket)
    }

    /// The configured bucket name, unquoted (for system:indexes filters).
    pub fn bucket_name(&self) -> &str {
        &self.bucket
    }

    /// Run one statement through the SDK and collect its rows, under a deadline
    /// of the statement's server-side timeout plus `EXTENDDB_QUERY_DEADLINE_MARGIN`
    /// (the query service cancels the statement at its server timeout, so a valid
    /// long statement is not cut before that). `kind` decides the error class of
    /// a missed deadline: only the Query/Scan read paths may say `Read`.
    async fn run_query(
        &self,
        statement: &str,
        opts: QueryOptions,
        server_timeout: std::time::Duration,
        kind: CallKind,
    ) -> Result<Vec<Value>, StorageError> {
        let cluster = self.cluster.get();
        let fut = async move {
            let mut result = cluster
                .query(statement.to_string(), Some(opts))
                .await
                .map_err(|e| query_error(&e))?;
            let mut out = Vec::new();
            let mut rows = Box::pin(result.rows::<Value>());
            while let Some(r) = rows.next().await {
                out.push(r.map_err(|e| query_error(&e))?);
            }
            Ok(out)
        };
        self.within(
            kind,
            "query",
            server_timeout + self.limits.query_margin,
            fut,
        )
        .await?
    }

    pub async fn rows(&self, statement: &str) -> Result<Vec<Value>, StorageError> {
        self.run_query(
            statement,
            base_query_opts(),
            query_timeout(),
            CallKind::Write,
        )
        .await
    }

    /// One attempt of a heavy, abandonable statement (DescribeTable's ItemCount
    /// scan): a fail-fast retry strategy (the SDK never re-sends it) and an explicit
    /// server-side `timeout`, so the query service itself cancels the scan if
    /// nobody is waiting any more.
    pub async fn rows_once(
        &self,
        statement: &str,
        timeout: std::time::Duration,
    ) -> Result<Vec<Value>, StorageError> {
        let opts = QueryOptions::new()
            .server_timeout(timeout)
            .retry_strategy(std::sync::Arc::new(FailFastOnce));
        self.run_query(statement, opts, timeout, CallKind::Read)
            .await
    }

    pub async fn exec(&self, statement: &str) -> Result<(), StorageError> {
        match self.rows(statement).await {
            Ok(_) => Ok(()),
            Err(e) => {
                // The edition could not be read at start-up (assumed Enterprise) and the
                // cluster is Community: replicas are refused (3230). Retry once without
                // them; only if that works is the edition recorded as Community.
                let Some(retry) = crate::capabilities::replica_fallback(
                    statement,
                    &e.to_string(),
                    index_num_replicas(),
                ) else {
                    return Err(e);
                };
                self.rows(&retry).await.map(|_| ())?;
                if !REPLICAS_REFUSED.swap(true, std::sync::atomic::Ordering::Relaxed) {
                    crate::capabilities::set_capabilities(crate::capabilities::CbCapabilities {
                        enterprise: false,
                    });
                    tracing::warn!(
                        "CREATE INDEX with num_replica was refused as Enterprise-only (3230) and \
                         succeeded without it: treating the cluster as Community Edition and \
                         using 0 index replicas from now on"
                    );
                }
                Ok(())
            }
        }
    }

    /// Create `scope`.`name` in the bucket unless it is already there. The query
    /// service refuses `CREATE COLLECTION ... IF NOT EXISTS` to a user without
    /// `scope_admin` (code 13014) even when the collection exists, so a serving
    /// user without that role must look first and issue the statement only for a
    /// collection that is missing. `init` and `migrate` create the fixed ones.
    pub(crate) async fn ensure_collection(
        &self,
        scope: &str,
        name: &str,
    ) -> Result<(), StorageError> {
        let exists = !self
            .rows_consistent(&format!(
                "SELECT RAW 1 FROM system:keyspaces WHERE `bucket` = '{}' \
                 AND `scope` = '{}' AND `name` = '{}'",
                escape(&self.bucket),
                escape(scope),
                escape(name),
            ))
            .await?
            .is_empty();
        if exists {
            return Ok(());
        }
        self.exec(&format!(
            "CREATE COLLECTION `{}`.`{scope}`.`{name}` IF NOT EXISTS",
            self.bucket
        ))
        .await
    }

    /// Run a statement at request_plus consistency. Used where the statement
    /// must observe every prior write: table teardown, and item reads —
    /// DynamoDB reads are read-your-writes in practice, and not_bounded reads
    /// return partial results while the index catches up with recent puts.
    pub async fn rows_consistent(&self, statement: &str) -> Result<Vec<Value>, StorageError> {
        self.rows_consistent_as(statement, CallKind::Write).await
    }

    async fn rows_consistent_as(
        &self,
        statement: &str,
        kind: CallKind,
    ) -> Result<Vec<Value>, StorageError> {
        self.run_query(statement, consistent_query_opts(), query_timeout(), kind)
            .await
    }

    /// A DML statement that deletes a credential or an account: `request_plus` and
    /// the configured durability (D-SQL). Not for DDL or reads.
    pub async fn exec_durable(&self, statement: &str) -> Result<(), StorageError> {
        self.run_query(
            statement,
            durable_dml_opts(),
            query_timeout(),
            CallKind::Write,
        )
        .await
        .map(|_| ())
    }

    /// [`Self::rows_consistent`], discarding the rows.
    pub async fn exec_consistent(&self, statement: &str) -> Result<(), StorageError> {
        self.rows_consistent(statement).await.map(|_| ())
    }

    /// Run a data-plane `Query`/`Scan` statement at `request_plus`
    /// (read-your-writes; DynamoDB serves a ConsistentRead Query/Scan strongly).
    pub async fn rows_scan(&self, statement: &str) -> Result<Vec<Value>, StorageError> {
        // A Query/Scan reads only: a missed deadline is a 503, not an unknown outcome.
        self.rows_consistent_as(statement, CallKind::Read).await
    }

    /// Like [`Self::rows_scan`], but for a PARAMETERIZED statement: the `$1,$2,…`
    /// positional parameters are bound from `params`. The data-plane `Query`/`Scan`
    /// builders emit a stable text with the per-call key VALUES as parameters (vs
    /// inlined literals that fork the text per value), which also shrinks the
    /// injection surface. The plan is PREPARED+cached (`ad_hoc(false)`) only when
    /// [`prepared_queries_enabled`] is set; by default it runs ad-hoc, because the
    /// SDK's prepared path hangs after a query-service restart. One-off statements
    /// (catalog reads, DDL, migration scans) keep using [`Self::rows`]/
    /// [`Self::rows_scan`].
    pub async fn rows_scan_prepared(
        &self,
        statement: &str,
        params: &[Value],
    ) -> Result<Vec<Value>, StorageError> {
        // ad_hoc(false) = prepare+cache the plan; only when opted in, because the SDK
        // mishandles a stale prepared name after a query-service restart (see
        // `prepared_queries_enabled`). Off by default → ad-hoc, still parameterized.
        let opts = scan_prepared_opts(params, !prepared_queries_enabled())?;
        self.run_query(statement, opts, query_timeout(), CallKind::Read)
            .await
    }

    // ---- Query-service transactions (native path, no Java sidecar) ----------
    // The Couchbase Rust SDK 1.0 ships no distributed KV transactions, but the
    // query service exposes ACID transactions (`BEGIN WORK` / `COMMIT` /
    // `ROLLBACK`). A query transaction must run every statement on the one query
    // node that ran `BEGIN WORK`, and the high-level SDK's `QueryOptions` cannot
    // pin to a node — so we drive transactions over the REST query API
    // (`POST /query/service`) against a node chosen at `begin_txn` and reused for
    // every statement and the commit. This is what makes the native transaction
    // backend correct on a MULTI-node cluster, replacing the Java sidecar.
    //
    // The pin travels inside the opaque "txid" string the engine threads through
    // these methods (`<node_url>\u{1}<txid>`), so the engine itself is unchanged.

    pub fn split_handle(handle: &str) -> Result<(&str, &str), StorageError> {
        handle
            .split_once(TXN_SEP)
            .ok_or_else(|| StorageError::Internal("malformed txn handle".into()))
    }

    /// Begin a query transaction, pinned to a chosen query node. Returns an opaque
    /// handle (`<node_url>\u{1}<txid>`) the other txn methods decode.
    ///
    /// Round-robins across query nodes to spread transactions and, on a POST
    /// failure, tries the next (a node may be down / failing over). If **every**
    /// cached node fails, the cached list is assumed stale (topology changed —
    /// e.g. a node died and was failed over), so it is refreshed from the cluster
    /// and the freshly discovered nodes are tried once more.
    pub async fn begin_txn(&self) -> Result<String, StorageError> {
        let mut res = self.begin_on_any_node().await;
        if res.as_ref().is_err_and(is_missing_atr_collection) {
            // A deployment initialised before `data.txn_atr` existed: create it,
            // then give the query service a moment to see the new collection.
            // Without the right to create it, keep the query default instead of
            // failing every transaction.
            let ks = self.data(TXN_ATR_COLLECTION);
            if let Err(e) = self
                .exec(&format!("CREATE COLLECTION {ks} IF NOT EXISTS"))
                .await
            {
                tracing::warn!(
                    "cannot create {ks} ({e}); query-transaction records stay in _default._default"
                );
                *self.query_txn.atr_collection.write().unwrap() = None;
            }
            for _ in 0..20 {
                res = self.begin_on_any_node().await;
                if !res.as_ref().is_err_and(is_missing_atr_collection) {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
            if res.as_ref().is_err_and(is_missing_atr_collection) {
                tracing::warn!(
                    "{ks} is still not visible to the query service; query-transaction records stay in _default._default"
                );
                *self.query_txn.atr_collection.write().unwrap() = None;
                res = self.begin_on_any_node().await;
            }
        }
        res.map_err(StorageError::from)
    }

    async fn begin_on_any_node(&self) -> Result<String, TxnError> {
        let qt = &self.query_txn;
        let mut last_err = None;
        for attempt in 0..2 {
            if attempt == 1 {
                qt.clear_nodes(); // all nodes failed — re-discover live ones
            }
            let nodes = qt.node_urls().await;
            if nodes.is_empty() {
                continue;
            }
            let start = qt.rr.fetch_add(1, Ordering::Relaxed);
            for i in 0..nodes.len() {
                let node = &nodes[(start + i) % nodes.len()];
                match qt.post(node, "BEGIN WORK", None, true).await {
                    Ok(rows) => {
                        let txid = rows
                            .first()
                            .and_then(|v| v.get("txid"))
                            .and_then(Value::as_str)
                            .ok_or_else(|| TxnError {
                                failure: TxnFailure::Fatal,
                                message: "BEGIN WORK returned no txid".into(),
                            })?;
                        return Ok(format!("{node}{TXN_SEP}{txid}"));
                    }
                    Err(e) => last_err = Some(e),
                }
            }
        }
        Err(last_err.unwrap_or_else(|| TxnError {
            failure: TxnFailure::Fatal,
            message: "no query nodes available".into(),
        }))
    }

    /// Run a statement inside a transaction, returning rows. A lost race comes
    /// back as `StorageError::TransactionConflict` and an expired transaction
    /// as `StorageError::Transient` (see `From<TxnError>`).
    pub async fn rows_txn(&self, stmt: &str, handle: &str) -> Result<Vec<Value>, StorageError> {
        let (node, txid) = Self::split_handle(handle)?;
        Ok(self.query_txn.post(node, stmt, Some(txid), false).await?)
    }

    /// Run a statement inside a transaction, discarding rows.
    pub async fn exec_txn(&self, stmt: &str, handle: &str) -> Result<(), StorageError> {
        self.rows_txn(stmt, handle).await.map(|_| ())
    }

    /// Commit, keeping the classified failure: COMMIT is the one statement whose
    /// failure can leave the outcome unknown, so the caller must see why.
    pub async fn commit_txn(&self, handle: &str) -> Result<(), TxnError> {
        let (node, txid) = Self::split_handle(handle).map_err(|e| TxnError {
            failure: TxnFailure::Fatal,
            message: e.to_string(),
        })?;
        let sent = self
            .query_txn
            .post(node, "COMMIT WORK", Some(txid), false)
            .await
            .map(|_| ());
        // Test hook: the COMMIT was sent (and applied); its answer is lost.
        #[cfg(feature = "fault-hooks")]
        if sent.is_ok() && crate::fault::take_ambiguous_commit() {
            return Err(TxnError {
                failure: TxnFailure::Ambiguous,
                message: "fault-hooks: injected ambiguous COMMIT (the COMMIT was sent)".to_string(),
            });
        }
        #[cfg(feature = "fault-hooks")]
        if sent.is_ok() && crate::fault::take_post_commit() {
            return Err(TxnError {
                failure: TxnFailure::PostCommit,
                message: "fault-hooks: injected failed_post_commit (the COMMIT was sent)"
                    .to_string(),
            });
        }
        sent
    }

    pub async fn rollback_txn(&self, handle: &str) -> Result<(), StorageError> {
        let (node, txid) = Self::split_handle(handle)?;
        Ok(self
            .query_txn
            .post(node, "ROLLBACK WORK", Some(txid), false)
            .await
            .map(|_| ())?)
    }

    /// CB-16: roll back another process's query transaction by its recorded
    /// node and txid (the fence of a stalled `committing` lease). The node must
    /// be one of this cluster's query nodes: a lease document is data, and the
    /// request carries the cluster credentials. `RolledBack` is the only answer
    /// that proves the transaction can never commit; 17004 (not present: it
    /// ended, or its outcome is unknown) and every other failure prove nothing.
    pub async fn rollback_txn_fenced(&self, node: &str, txid: &str) -> FenceRollback {
        let qt = &self.query_txn;
        if !qt.node_urls().await.iter().any(|n| n == node) {
            return FenceRollback::Unavailable;
        }
        let sent = tokio::time::timeout(
            FENCE_ROLLBACK_TIMEOUT,
            qt.post_body(node, "ROLLBACK WORK", Some(txid), false),
        )
        .await;
        match sent {
            // Proof only when the query service itself said so: a 2xx with
            // `"status": "success"`. Any other reply that parsed (a proxy's JSON,
            // an error page's) proves nothing about the transaction.
            Ok(Ok((http, body))) if rollback_reply_is_success(http, &body) => {
                FenceRollback::RolledBack
            }
            Ok(Ok(_)) => FenceRollback::Unavailable,
            Ok(Err(e)) if e.failure == TxnFailure::NotPresent => FenceRollback::NotPresent,
            Ok(Err(_)) | Err(_) => FenceRollback::Unavailable,
        }
    }

    /// The configured query-transaction timeout (`txtimeout`).
    pub fn txn_timeout(&self) -> std::time::Duration {
        self.query_txn.txtimeout
    }

    /// Fetch one document by key, or `None`, via a N1QL `USE KEYS` point fetch.
    /// Used for lower-frequency catalog/metadata reads. Hot point reads (GetItem)
    /// should use [`kv_get`], which skips the query service entirely.
    pub async fn get(&self, keyspace: &str, key: &str) -> Result<Option<Value>, StorageError> {
        guard_key(key)?;
        let rows = self
            .rows(&format!(
                "SELECT RAW d FROM {keyspace} d USE KEYS '{}'",
                escape(key)
            ))
            .await?;
        Ok(rows.into_iter().next())
    }

    /// Fetch one document by key over the **KV binary protocol** (`Collection::get`),
    /// or `None` if absent. This is the canonical point read: no query-service
    /// parse/plan hop, sub-millisecond, always the live document for that key —
    /// exactly what DynamoDB `GetItem` wants.
    pub async fn kv_get(
        &self,
        scope: &str,
        collection: &str,
        key: &str,
    ) -> Result<Option<Value>, StorageError> {
        Ok(self
            .kv_get_cas(scope, collection, key)
            .await?
            .map(|(v, _cas)| v))
    }

    pub async fn upsert(&self, keyspace: &str, key: &str, doc: &Value) -> Result<(), StorageError> {
        guard_key(key)?;
        self.exec(&format!(
            "UPSERT INTO {keyspace} (KEY, VALUE) VALUES ('{}', {doc})",
            escape(key)
        ))
        .await
    }

    /// Insert, failing if the key already exists. Used where DynamoDB requires
    /// `ResourceInUseException` rather than a silent overwrite.
    ///
    /// A bare N1QL 12009 ("DML Error, possible causes include concurrent
    /// modification") is retried a few times, with a short back-off: the live
    /// pass saw it on every catalog INSERT of one server while the host clock was
    /// being skewed, and it healed when the clock did (CB-04, O-B). When it
    /// persists the answer is `Transient` (a retryable 5xx), not an internal
    /// error. A retry that meets "duplicate" after a 12009 is checked against the
    /// document: an earlier attempt that landed but reported an error is a success.
    pub async fn insert_new(
        &self,
        keyspace: &str,
        key: &str,
        doc: &Value,
    ) -> Result<bool, StorageError> {
        guard_key(key)?;
        let stmt = format!(
            "INSERT INTO {keyspace} (KEY, VALUE) VALUES ('{}', {doc})",
            escape(key)
        );
        let mut saw_dml_error = false;
        for attempt in 0..=INSERT_DML_RETRIES {
            match self.exec(&stmt).await {
                Ok(()) => return Ok(true),
                Err(e) => {
                    let msg = e.to_string();
                    if is_duplicate_key(&e) {
                        if !saw_dml_error {
                            return Ok(false);
                        }
                        let rows = self
                            .rows(&format!(
                                "SELECT RAW d FROM {keyspace} d USE KEYS '{}'",
                                escape(key)
                            ))
                            .await?;
                        return Ok(earlier_attempt_landed(&rows, doc));
                    }
                    if is_dml_error_12009(&e) {
                        saw_dml_error = true;
                        if attempt < INSERT_DML_RETRIES {
                            tokio::time::sleep(std::time::Duration::from_millis(200 << attempt))
                                .await;
                            continue;
                        }
                        return Err(StorageError::Transient(format!(
                            "catalog insert kept failing with DML error 12009 \
                             (often a host clock far off the cluster's): {msg}"
                        )));
                    }
                    return Err(e);
                }
            }
        }
        unreachable!("the loop returns on its last attempt")
    }

    pub async fn delete(&self, keyspace: &str, key: &str) -> Result<(), StorageError> {
        guard_key(key)?;
        self.exec_durable(&format!(
            "DELETE FROM {keyspace} USE KEYS '{}'",
            escape(key)
        ))
        .await
    }
}

/// Whether a KV failure kind means "try again" with nothing applied: the server's
/// temporary failure, a durable write that cannot be placed right now or is still
/// in progress, a locked document. These are retryable (503) for the client; an
/// answer (CAS mismatch, not found) or an unknown outcome is not made one (E5).
pub(crate) fn kv_kind_is_retryable(kind: &ErrorKind) -> bool {
    matches!(
        kind,
        ErrorKind::TemporaryFailure
            | ErrorKind::DurabilityImpossible
            | ErrorKind::DurabilityWriteInProgress
            | ErrorKind::DurableWriteRecommitInProgress
            | ErrorKind::DocumentLocked
    )
}

/// The storage error for a failed KV call: retryable kinds are `Transient`,
/// everything else `Internal` as before.
pub(crate) fn kv_failure(e: &couchbase::error::Error) -> StorageError {
    if kv_kind_is_retryable(e.kind()) {
        StorageError::Transient(e.to_string())
    } else {
        StorageError::Internal(e.to_string())
    }
}

/// Whether a "duplicate key" that follows a 12009 means the earlier attempt of
/// this same insert landed: the stored document is the one being inserted. Then
/// the insert succeeded (`true`); a different document means someone else owns
/// the key (`false`, the caller's "already exists").
fn earlier_attempt_landed(stored: &[Value], doc: &Value) -> bool {
    stored.first() == Some(doc)
}

/// Whether the reply to a fence's ROLLBACK shows the query service rolled the
/// transaction back: an HTTP 2xx and `"status": "success"` in the body (a
/// reply with a non-empty `errors` array never gets here).
fn rollback_reply_is_success(http: u16, body: &Value) -> bool {
    (200..300).contains(&http) && body.get("status").and_then(Value::as_str) == Some("success")
}

/// How often [`CouchbaseConn::insert_new`] retries a 12009 (200, 400, 800 ms).
const INSERT_DML_RETRIES: u32 = 3;

/// The query service's 12009 "DML Error", by its numeric code.
fn is_dml_error_12009(e: &StorageError) -> bool {
    has_query_code(e, 12009)
}

/// The query service's "Duplicate Key" (17012, alone or as the reason under a
/// 12009), by its numeric code.
fn is_duplicate_key(e: &StorageError) -> bool {
    has_query_code(e, 17012)
}

/// Marks a query-service failure whose numeric codes were read from the SDK's
/// structured error. The query error TEXT echoes the statement, including
/// names, keys and documents a caller chose, so a code that appears in it
/// proves nothing; only this prefix, written by [`query_error`] at the start of
/// the message, does. Every classifier below looks at the start of the message
/// and nowhere else.
const QUERY_ERR_TAG: &str = "cb-query-error[codes=";

/// A query failure as a `StorageError`: the SDK's message behind a prefix that
/// carries the numeric codes of the error (see [`QUERY_ERR_TAG`]).
fn query_error(e: &couchbase::error::Error) -> StorageError {
    StorageError::Internal(tag_query_error(e.kind(), &e.to_string()))
}

pub(crate) fn tag_query_error(kind: &ErrorKind, display: &str) -> String {
    let mut codes = codes_in_display(display);
    // The SDK maps these two codes to a kind; keep them even when the context
    // could not be parsed.
    let from_kind = match kind {
        ErrorKind::CollectionNotFound => Some(12003),
        ErrorKind::DocumentExists => Some(17012),
        _ => None,
    };
    codes.extend(from_kind);
    codes.sort_unstable();
    codes.dedup();
    let list: Vec<String> = codes.iter().map(u32::to_string).collect();
    match crate::capabilities::missing_role_hint(&codes, display) {
        Some(hint) => format!("{QUERY_ERR_TAG}{}] {display} ({hint})", list.join(",")),
        None => format!("{QUERY_ERR_TAG}{}] {display}", list.join(",")),
    }
}

/// The numeric codes in the SDK error's JSON context: the error's own code,
/// each sub-error's code and the code under its `reason`. Read as JSON
/// fields, never searched for in text.
fn codes_in_display(display: &str) -> Vec<u32> {
    let Some(start) = display.find('{') else {
        return Vec::new();
    };
    let Some(Ok(ctx)) = serde_json::Deserializer::from_str(&display[start..])
        .into_iter::<Value>()
        .next()
    else {
        return Vec::new();
    };
    let ext = ctx.get("extended_context").unwrap_or(&ctx);
    let num = |v: Option<&Value>| {
        v.and_then(Value::as_u64)
            .and_then(|n| u32::try_from(n).ok())
    };
    let mut out: Vec<u32> = num(ext.get("code")).into_iter().collect();
    // A 12009 whose reason is empty (the SDK then maps it to DMLFailure) can
    // still say "Duplicate Key" in the server's message. Only the server's own
    // sentence counts, never echoed text (see `message_says_duplicate_key`).
    if ext
        .get("message")
        .and_then(Value::as_str)
        .is_some_and(message_says_duplicate_key)
    {
        out.push(17012);
    }
    for d in ext
        .get("descs")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        out.extend(num(d.get("code")));
        out.extend(num(d.get("reason").and_then(|r| r.get("code"))));
    }
    out
}

/// Whether the query service's message for a failed INSERT is its own
/// duplicate-key sentence. Couchbase 8.0.2 writes, for an existing key `K`:
///
/// `DML Error, possible causes include concurrent modification. Failed to
/// perform INSERT on key K - cause: Duplicate Key: K`
///
/// The key is echoed on both sides of ` - cause: Duplicate Key: `. A key (or
/// document) is client-controlled text, so the phrase alone proves nothing:
/// a failure with another cause for a key that contains the phrase reads
/// `... on key x - cause: Duplicate Key: x - cause: <other cause>`. Accept
/// only a message that starts with the server's wording and whose two echoed
/// keys are the same text; anything else stays unclassified (a 500, never a
/// wrong "already exists"). The shorter form `Duplicate Key: K` is the whole
/// message when the server sends it alone.
fn message_says_duplicate_key(m: &str) -> bool {
    let m = m.trim_start();
    if m.to_ascii_lowercase().starts_with("duplicate key") {
        return true;
    }
    const PREFIX: &str = "DML Error";
    const ON_KEY: &str = "Failed to perform INSERT on key ";
    const CAUSE: &str = " - cause: Duplicate Key: ";
    if !m.starts_with(PREFIX) {
        return false;
    }
    let Some((_, rest)) = m.split_once(ON_KEY) else {
        return false;
    };
    rest.split_once(CAUSE).is_some_and(|(k1, k2)| k1 == k2)
}

/// The SDK's own message without the prefix [`query_error`] adds, for the
/// classifiers that read the leading SDK kind ("quota limited failure: ...",
/// "index not found: ..."). Any other message is returned unchanged.
pub(crate) fn untag(m: &str) -> &str {
    match m.strip_prefix(QUERY_ERR_TAG) {
        Some(rest) => rest.split_once("] ").map_or(rest, |(_, r)| r),
        None => m,
    }
}

/// `e` rendered without the code prefix, for text that leaves the process
/// (a management or console answer, RFC-0003 9.2).
pub(crate) fn untagged(e: &impl std::fmt::Display) -> String {
    let s = e.to_string();
    // `StorageError::Internal` displays as "Internal error: <message>".
    const INTERNAL: &str = "Internal error: ";
    match s.strip_prefix(INTERNAL) {
        Some(rest) if rest.starts_with(QUERY_ERR_TAG) => format!("{INTERNAL}{}", untag(rest)),
        _ => untag(&s).to_string(),
    }
}

/// The numeric codes a [`query_error`] carries; empty for any other error,
/// including one whose text merely contains such a prefix further in.
pub(crate) fn query_codes(e: &StorageError) -> Vec<u32> {
    let StorageError::Internal(m) = e else {
        return Vec::new();
    };
    let Some(rest) = m.strip_prefix(QUERY_ERR_TAG) else {
        return Vec::new();
    };
    let Some((list, _)) = rest.split_once(']') else {
        return Vec::new();
    };
    list.split(',').filter_map(|c| c.parse().ok()).collect()
}

pub(crate) fn has_query_code(e: &StorageError, code: u32) -> bool {
    query_codes(e).contains(&code)
}

/// Escape a single-quoted SQL++ literal.
pub fn escape(s: &str) -> String {
    // N1QL string literals treat backslash as an escape character, so a literal
    // backslash must be doubled BEFORE quotes are handled — otherwise a `\` in a
    // key/attribute value corrupts the statement (e.g. `\'` would smuggle a
    // quote). Single quotes are doubled per SQL.
    s.replace('\\', "\\\\").replace('\'', "''")
}

/// Validate a value before it is interpolated as a back-quoted SQL++ identifier
/// (e.g. `` t.`item`.`{name}` ``). A backtick would close the quoting and let a
/// caller-supplied name inject SQL++, and so would a backslash: Couchbase
/// honours `\` escapes inside back-quotes, so a name ending in `\` escapes the
/// closing backtick. Both are refused up front. Every site that interpolates a
/// DynamoDB attribute (or other caller-influenced) name between backticks must
/// either route through here or build the identifier with [`quote_ident`],
/// which escapes instead of refusing. A single quote is inert inside an
/// identifier and stays legal. `kind` names the identifier for the error
/// message (e.g. `"attribute"`).
pub fn guard_ident(name: &str, kind: &str) -> Result<(), StorageError> {
    if name.contains('`') {
        return Err(StorageError::Validation(format!(
            "{kind} names may not contain backticks"
        )));
    }
    if name.contains('\\') {
        return Err(StorageError::Validation(format!(
            "{kind} names may not contain backslashes"
        )));
    }
    Ok(())
}

/// `name` as a back-quoted SQL++ identifier that denotes exactly `name`, for
/// any string. Inside back-quotes Couchbase (checked on 8.5) reads `\` as an
/// escape and a doubled backtick as one backtick, so the backslash is doubled
/// first and then each backtick is doubled.
pub fn quote_ident(name: &str) -> String {
    format!("`{}`", name.replace('\\', "\\\\").replace('`', "``"))
}

/// Couchbase KV keys fail at 247 bytes. Through the query service an over-limit
/// key surfaces as a *retryable* DML error (12009), which the SDK then retries
/// to its query timeout — a ~75s hang rather than a clean failure. Reject the
/// key up front so the caller gets an instant, explicit error instead.
///
/// Every real document key is hashed well under this (`engine::table_key` and
/// `full_doc_key`), so this never fires in normal operation; it is a safety net
/// so a future path that forgets to hash fails fast and loudly instead of
/// hanging. A genuine CAS conflict is a valid short key and is unaffected — its
/// retry is exactly the behaviour conditional writes depend on.
const KV_MAX_KEY_LEN: usize = 246;

fn guard_key(key: &str) -> Result<(), StorageError> {
    if key.len() > KV_MAX_KEY_LEN {
        return Err(StorageError::Internal(format!(
            "document key is {} bytes, over Couchbase's {KV_MAX_KEY_LEN}-byte KV limit; \
             it must be hashed before use (see table_key / full_doc_key)",
            key.len()
        )));
    }
    Ok(())
}

/// Couchbase's hard per-value KV limit (20 MiB). A DynamoDB item is capped at 400 KB
/// upstream, but the stored document also carries the `_xdb` type sidecar, which can
/// amplify a small item with many non-inferable leaves. Catch an over-limit STORED
/// document before the write so it fails as a `ValidationException`, not a 500 (#103).
const KV_MAX_DOC_BYTES: usize = 20 * 1024 * 1024;

/// Map the SDK's `ValueTooLarge` (server TooBig) to a `ValidationException` — a
/// safety net behind [`guard_doc_size`] so an over-limit write never surfaces as a
/// 500 (#103).
fn value_too_large(e: &couchbase::error::Error) -> StorageError {
    StorageError::Validation(format!(
        "Item size has exceeded the maximum allowed size (Couchbase rejected the write \
         as over its {KV_MAX_DOC_BYTES}-byte value limit): {e}"
    ))
}

fn guard_doc_size(value: &Value) -> Result<(), StorageError> {
    // serde_json's serializer is what the SDK uses too; measuring here mirrors the
    // bytes that would be sent.
    if let Ok(n) = serde_json::to_vec(value).map(|v| v.len())
        && n > KV_MAX_DOC_BYTES
    {
        return Err(StorageError::Validation(format!(
            "Item size has exceeded the maximum allowed size: the stored document is \
                 {n} bytes, over Couchbase's {KV_MAX_DOC_BYTES}-byte limit (the type sidecar \
                 for this item's attributes amplified it past the limit)"
        )));
    }
    Ok(())
}

/// The credential-encryption key as the base64 the AES layer expects.
///
/// The skeleton bootstrap generated a 64-char hex key; upstream's crypto wants
/// base64 of 32 raw bytes. Accept both: valid base64-of-32-bytes passes
/// through, legacy hex is decoded and re-encoded — so deployments initialised
/// before the format was pinned keep working without touching their key.
pub(crate) fn normalize_encryption_key(raw: &str) -> Option<String> {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::STANDARD;
    if let Ok(bytes) = b64.decode(raw)
        && bytes.len() == 32
    {
        return Some(raw.to_string());
    }
    if raw.len() == 64 && raw.chars().all(|c| c.is_ascii_hexdigit()) {
        let bytes: Vec<u8> = (0..raw.len())
            .step_by(2)
            .filter_map(|i| u8::from_str_radix(&raw[i..i + 2], 16).ok())
            .collect();
        if bytes.len() == 32 {
            return Some(b64.encode(bytes));
        }
    }
    None
}

/// A credential-encryption key supplied from OUTSIDE Couchbase — the GA-correct
/// source. `EXTENDDB_ENCRYPTION_KEY` holds the key directly (base64 of 32 bytes
/// or 64 hex chars); `EXTENDDB_ENCRYPTION_KEY_FILE` names a file holding the
/// same (a Kubernetes Secret mount, a Vault/KMS-injected file). Returns the key
/// normalized to base64-of-32-bytes, `None` if neither is set, `Err` if one is
/// set but malformed, or both are set to different keys (fail closed rather
/// than silently pick one).
pub(crate) fn external_encryption_key() -> Result<Option<String>, String> {
    key_from_env("EXTENDDB_ENCRYPTION_KEY", "EXTENDDB_ENCRYPTION_KEY_FILE")
}

/// The key the deployment's secrets were encrypted with before a rotation:
/// `EXTENDDB_ENCRYPTION_KEY_PREVIOUS` or `EXTENDDB_ENCRYPTION_KEY_PREVIOUS_FILE`.
/// Secrets that only it opens still decrypt, and `migrate` re-encrypts them under
/// the current key (access keys also as they are used, with [`REENCRYPT_ON_USE`]
/// on; see "Rotating the encryption key" in docs/couchbase-setup.md). Only meaningful next to a current
/// external key.
pub(crate) fn previous_encryption_key() -> Result<Option<String>, String> {
    let previous = key_from_env(
        "EXTENDDB_ENCRYPTION_KEY_PREVIOUS",
        "EXTENDDB_ENCRYPTION_KEY_PREVIOUS_FILE",
    )?;
    if previous.is_some() && !matches!(external_encryption_key(), Ok(Some(_))) {
        return Err(
            "EXTENDDB_ENCRYPTION_KEY_PREVIOUS is set without a current EXTENDDB_ENCRYPTION_KEY \
                    (or EXTENDDB_ENCRYPTION_KEY_FILE)"
                .to_string(),
        );
    }
    Ok(previous)
}

fn key_from_env(env_name: &str, file_name: &str) -> Result<Option<String>, String> {
    let set = |name: &str| {
        std::env::var(name)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    key_from_sources(env_name, set(env_name), file_name, set(file_name), |p| {
        std::fs::read_to_string(p)
    })
}

/// One key from its two sources: the variable itself and a file it names. Both
/// set is allowed only when they hold the same key — two different keys used
/// to resolve silently to the variable's, and every secret written under the
/// file's became undecryptable.
fn key_from_sources(
    env_name: &str,
    env: Option<String>,
    file_name: &str,
    file: Option<String>,
    read: impl Fn(&str) -> std::io::Result<String>,
) -> Result<Option<String>, String> {
    let direct = env
        .map(|raw| {
            normalize_encryption_key(&raw)
                .ok_or_else(|| format!("{env_name} must be base64 of 32 bytes or 64 hex chars"))
        })
        .transpose()?;
    let from_file = file
        .map(|path| {
            let raw = read(&path).map_err(|e| format!("read {file_name} `{path}`: {e}"))?;
            normalize_encryption_key(raw.trim())
                .ok_or_else(|| format!("{file_name} must hold base64 of 32 bytes or 64 hex chars"))
        })
        .transpose()?;
    match (direct, from_file) {
        (Some(a), Some(b)) if a != b => Err(format!(
            "{env_name} and {file_name} are both set and hold different keys; set only one \
             (to rotate keys, put the old one in EXTENDDB_ENCRYPTION_KEY_PREVIOUS)"
        )),
        (Some(k), _) | (None, Some(k)) => Ok(Some(k)),
        (None, None) => Ok(None),
    }
}

/// How long `connect` waits for the first cluster connection: `EXTENDDB_CONNECT_TIMEOUT_SECS`
/// (a positive integer), default 30 s.
pub(crate) fn connect_timeout(raw: Option<&str>) -> std::time::Duration {
    let secs = raw
        .and_then(|v| v.trim().parse::<u64>().ok())
        .filter(|s| *s > 0)
        .unwrap_or(30);
    std::time::Duration::from_secs(secs)
}

/// Every command connects through `CouchbaseConn::connect`; a configured key that
/// does not parse stops it there, with the reason, rather than surfacing later as
/// failures of each authenticated request.
pub(crate) fn startup_key_check(
    external: Result<Option<String>, String>,
) -> Result<(), StorageError> {
    external
        .map(|_| ())
        .map_err(|e| StorageError::Internal(format!("encryption key config: {e}")))
}

/// SHA-256 (hex) of the credential-encryption key committed in
/// the Couchbase demo stack, which is public. Compared by hash so the key is never repeated in
/// code or logs.
const DEMO_ENCRYPTION_KEY_SHA256: &str =
    "963a2a37c5c87d39f3481d064eef22c3ac0ea5da0b93bf102fcd46ec813fc21d";

/// `EXTENDDB_DEMO_MODE` (default off): the demo stack sets it, which allows its
/// publicly committed encryption key.
pub(crate) const DEMO_MODE: &str = "EXTENDDB_DEMO_MODE";

/// Why start-up must refuse: the configured credential-encryption key is the
/// one committed in the demo compose file (public) and this is not demo mode.
/// Compared by hash; the message never contains the key.
pub(crate) fn demo_key_refusal(
    external: &Result<Option<String>, String>,
    demo_mode: bool,
) -> Option<String> {
    use sha2::{Digest, Sha256};
    if demo_mode {
        return None;
    }
    let Ok(Some(key)) = external else { return None };
    let norm = normalize_encryption_key(key).unwrap_or_else(|| key.clone());
    let hex: String = Sha256::digest(norm.as_bytes())
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    (hex == DEMO_ENCRYPTION_KEY_SHA256).then(|| {
        format!(
            "the credential-encryption key in use is the demo key published with the Couchbase demo stack: it protects \
             nothing. Supply your own EXTENDDB_ENCRYPTION_KEY \
             (or set {DEMO_MODE}=1 for the demo stack)"
        )
    })
}

/// Whether the operator has explicitly allowed the insecure in-cluster
/// encryption-key fallback — for local dev, or a legacy deployment still
/// migrating to an external key. **Off by default**: without an external key
/// and without this opt-in, the secret paths fail closed rather than encrypt
/// credentials with a key that lives in the same cluster as the secrets it
/// protects (no real at-rest protection).
pub(crate) fn allow_insecure_encryption_key() -> bool {
    std::env::var("EXTENDDB_ALLOW_INSECURE_ENCRYPTION_KEY")
        .map(|v| {
            matches!(
                v.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

/// Fetch the deployment's credential-encryption key, normalized to the
/// base64-of-32-bytes the AES layer expects. One reader for every secret path —
/// the session lookup, access-key encryption and decryption.
///
/// Prefers an externally-supplied key (env/file); only falls back to the copy in
/// `catalog.settings` for dev and backward compatibility. A key stored in the
/// same cluster as the secrets it protects is not real at-rest protection, so
/// the fallback warns once.
pub(crate) async fn fetch_encryption_key(conn: &CouchbaseConn) -> Result<String, String> {
    fetch_encryption_key_with(conn, false).await
}

async fn fetch_encryption_key_with(
    conn: &CouchbaseConn,
    replica_ok: bool,
) -> Result<String, String> {
    if let Some(k) = external_encryption_key()? {
        return Ok(k);
    }
    // No external key. Fail closed by default: a key stored in the same cluster as
    // the secrets it protects is not real at-rest protection, so refuse to fall
    // back to it unless the operator has explicitly opted in (dev, or a legacy
    // deployment mid-migration).
    if !allow_insecure_encryption_key() {
        return Err(
            "no external credential-encryption key configured. Set EXTENDDB_ENCRYPTION_KEY \
             (base64 of 32 bytes or 64 hex chars) or EXTENDDB_ENCRYPTION_KEY_FILE (a KMS / Vault / \
             k8s-Secret mount). The in-cluster fallback stores the key next to the secrets it \
             protects — no real at-rest protection — so it is refused by default; set \
             EXTENDDB_ALLOW_INSECURE_ENCRYPTION_KEY=1 to use it for dev or a not-yet-migrated \
             deployment."
                .to_string(),
        );
    }
    // By key over KV: this runs on the authentication path of every request.
    let doc = if replica_ok {
        conn.kv_get_auth(CATALOG_SCOPE, "settings", "encryption_key")
            .await
    } else {
        conn.kv_get(CATALOG_SCOPE, "settings", "encryption_key")
            .await
    }
    .map_err(|e| format!("encryption key fetch: {e}"))?;
    let key = doc
        .as_ref()
        .and_then(|d| d.get("key").or_else(|| d.get("value")))
        .and_then(|v| v.as_str())
        .and_then(normalize_encryption_key)
        .ok_or_else(|| "encryption key missing or malformed".to_string())?;
    static WARNED: std::sync::Once = std::sync::Once::new();
    WARNED.call_once(|| {
        tracing::warn!(
            "using the in-cluster credential-encryption key (settings.encryption_key) because \
             EXTENDDB_ALLOW_INSECURE_ENCRYPTION_KEY is set — this is NOT real at-rest protection; \
             set EXTENDDB_ENCRYPTION_KEY or EXTENDDB_ENCRYPTION_KEY_FILE to hold it outside the \
             cluster (KMS / Vault / k8s Secret) and remove the opt-in"
        );
    });
    Ok(key)
}

/// Why a credential-encryption key could not become a cipher.
enum SecretKeyError {
    /// Not valid base64: the decoder's message.
    Decode(String),
    /// Valid base64, but not 32 bytes.
    Length,
}

impl std::fmt::Display for SecretKeyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SecretKeyError::Decode(e) => write!(f, "decode encryption key: {e}"),
            SecretKeyError::Length => f.write_str("encryption key must be 32 bytes"),
        }
    }
}

/// The AES-256-GCM cipher for a base64 credential-encryption key: the one place
/// the key is decoded and checked, shared by [`encrypt_secret`],
/// [`decrypt_secret_bound`] and [`decrypt_secret`]. (Upstream `main` keeps this
/// in `crates/storage/src/secret_cipher.rs`; the in-tree port calls that.)
fn secret_cipher(key_b64: &str) -> Result<aes_gcm::Aes256Gcm, SecretKeyError> {
    use aes_gcm::{Aes256Gcm, Key, KeyInit};
    use base64::Engine as _;

    let key_bytes = base64::engine::general_purpose::STANDARD
        .decode(key_b64)
        .map_err(|e| SecretKeyError::Decode(e.to_string()))?;
    if key_bytes.len() != 32 {
        return Err(SecretKeyError::Length);
    }
    Ok(Aes256Gcm::new(Key::<Aes256Gcm>::from_slice(&key_bytes)))
}

/// Encrypt a secret as `nonce(12) || ciphertext` with AES-256-GCM under a
/// fresh random nonce — the mirror of [`decrypt_secret`], and the same scheme
/// upstream's server uses for session secrets. `aad` binds the ciphertext to
/// its owner (the access key id), so a ciphertext copied onto another key
/// document fails to decrypt.
pub(crate) fn encrypt_secret(plaintext: &str, key_b64: &str, aad: &str) -> Result<Vec<u8>, String> {
    use aes_gcm::Aes256Gcm;
    use aes_gcm::aead::{Aead, AeadCore, OsRng, Payload};

    let cipher = secret_cipher(key_b64).map_err(|e| e.to_string())?;
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let ciphertext = cipher
        .encrypt(
            &nonce,
            Payload {
                msg: plaintext.as_bytes(),
                aad: aad.as_bytes(),
            },
        )
        .map_err(|e| format!("encrypt: {e}"))?;
    let mut out = nonce.to_vec();
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

/// Decrypt a `nonce(12) || ciphertext` secret with AES-256-GCM, bound to `aad`
/// and nothing else: no fallback to an unbound ciphertext.
pub(crate) fn decrypt_secret_bound(
    encrypted: &[u8],
    key_b64: &str,
    aad: &str,
) -> Result<String, String> {
    use aes_gcm::Nonce;
    use aes_gcm::aead::{Aead, Payload};

    if encrypted.len() < 28 {
        return Err("ciphertext too short (need 12-byte nonce + 16-byte tag)".to_string());
    }
    let cipher = secret_cipher(key_b64).map_err(|e| e.to_string())?;
    let plaintext = cipher
        .decrypt(
            Nonce::from_slice(&encrypted[..12]),
            Payload {
                msg: &encrypted[12..],
                aad: aad.as_bytes(),
            },
        )
        .map_err(|e| format!("decrypt: {e}"))?;
    String::from_utf8(plaintext).map_err(|e| format!("secret not UTF-8: {e}"))
}

/// Decrypt a `nonce(12) || ciphertext` secret with AES-256-GCM — the exact
/// scheme upstream's server and reference backends use, including the
/// no-AAD fallback for ciphertexts written before AAD binding. Access-key
/// secrets do not use this on the request path (see [`open_access_key_secret`]).
pub(crate) fn decrypt_secret(encrypted: &[u8], key_b64: &str, aad: &str) -> Result<String, String> {
    use aes_gcm::Nonce;
    use aes_gcm::aead::Aead;

    if let Ok(p) = decrypt_secret_bound(encrypted, key_b64, aad) {
        return Ok(p);
    }
    // The unbound (no-AAD) legacy form.
    let cipher = secret_cipher(key_b64).map_err(|e| match e {
        SecretKeyError::Decode(_) => e.to_string(),
        SecretKeyError::Length => "decrypt: invalid key or ciphertext".to_string(),
    })?;
    if encrypted.len() < 28 {
        return Err("decrypt: invalid key or ciphertext".to_string());
    }
    let plaintext = cipher
        .decrypt(Nonce::from_slice(&encrypted[..12]), &encrypted[12..])
        .map_err(|e| format!("decrypt: {e}"))?;
    String::from_utf8(plaintext).map_err(|e| format!("secret not UTF-8: {e}"))
}

/// `EXTENDDB_ALLOW_LEGACY_ACCESS_KEY_SECRETS` (default off): accept access-key
/// secrets stored before the account and principal were bound into the
/// ciphertext (id-only or unbound AAD) and plaintext `secret_key` documents. A
/// deployment turns it on to migrate; each legacy secret is rewritten bound on
/// first use, after which the flag can go off again.
pub(crate) const ALLOW_LEGACY_ACCESS_KEYS: &str = "EXTENDDB_ALLOW_LEGACY_ACCESS_KEY_SECRETS";

/// The AAD of an access-key secret: the key id plus the account and principal
/// that own it, so a ciphertext copied onto another key document (another
/// account or user) fails to decrypt.
pub(crate) fn access_key_aad(
    access_key_id: &str,
    account_id: &str,
    principal_name: &str,
) -> String {
    format!("extenddb-access-key|{access_key_id}|{account_id}|{principal_name}")
}

/// How an access-key secret was opened.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct OpenedAccessKey {
    pub secret: String,
    /// Only the previous key opened it (rotation).
    pub by_previous: bool,
    /// Only the legacy (not account/principal bound) form opened it.
    pub legacy: bool,
}

/// Open an access-key secret: the bound AAD under the current key, else the
/// previous one; the legacy forms only when `allow_legacy` is set.
pub(crate) fn open_access_key_secret(
    encrypted: &[u8],
    current: &str,
    previous: Option<&str>,
    access_key_id: &str,
    account_id: &str,
    principal_name: &str,
    allow_legacy: bool,
) -> Result<OpenedAccessKey, String> {
    let aad = access_key_aad(access_key_id, account_id, principal_name);
    let bound = |k: &str| decrypt_secret_bound(encrypted, k, &aad);
    if let Ok(secret) = bound(current) {
        return Ok(OpenedAccessKey {
            secret,
            by_previous: false,
            legacy: false,
        });
    }
    if let Some(secret) = previous.and_then(|k| bound(k).ok()) {
        return Ok(OpenedAccessKey {
            secret,
            by_previous: true,
            legacy: false,
        });
    }
    if !allow_legacy {
        return Err(
            "decrypt: the secret is not bound to this account and principal (legacy forms are off)"
                .to_string(),
        );
    }
    let (secret, by_previous) = open_with_keys(encrypted, access_key_id, current, previous)?;
    Ok(OpenedAccessKey {
        secret,
        by_previous,
        legacy: true,
    })
}

/// How an access-key document stores its secret, as far as the S1-01 binding
/// is concerned. Never carries the secret itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AccessKeySecretForm {
    /// `secret_enc` opens under the bound AAD (key id, account, principal).
    Bound,
    /// `secret_enc` opens only under the id-only or no-AAD form.
    LegacyEncrypted,
    /// No `secret_enc`; a non-empty plaintext `secret_key`.
    LegacyPlaintext,
    /// `secret_enc` opens in no form under the configured keys (wrong key,
    /// corrupt, or bound to another account/principal): never converted.
    Unreadable,
    /// No secret at all.
    Empty,
}

/// Classify an access-key document (or a row carrying `secret_enc`,
/// `secret_key`, `account_id`, `principal_name`) without exposing the secret.
pub(crate) fn classify_access_key_secret(
    doc: &serde_json::Value,
    access_key_id: &str,
    current: &str,
    previous: Option<&str>,
) -> AccessKeySecretForm {
    use base64::Engine as _;
    let text = |name: &str| doc.get(name).and_then(|v| v.as_str()).unwrap_or_default();
    if let Some(enc_b64) = doc.get("secret_enc").and_then(|v| v.as_str()) {
        let Ok(encrypted) = base64::engine::general_purpose::STANDARD.decode(enc_b64) else {
            return AccessKeySecretForm::Unreadable;
        };
        let (acct, who) = (text("account_id"), text("principal_name"));
        return match open_access_key_secret(
            &encrypted,
            current,
            previous,
            access_key_id,
            acct,
            who,
            true,
        ) {
            Ok(o) if o.legacy => AccessKeySecretForm::LegacyEncrypted,
            Ok(_) => AccessKeySecretForm::Bound,
            Err(_) => AccessKeySecretForm::Unreadable,
        };
    }
    if text("secret_key").is_empty() {
        AccessKeySecretForm::Empty
    } else {
        AccessKeySecretForm::LegacyPlaintext
    }
}

/// Counts of access keys by secret form (no key ids, no secrets).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LegacyKeyCounts {
    pub bound: usize,
    pub legacy_encrypted: usize,
    pub legacy_plaintext: usize,
    pub unreadable: usize,
    pub empty: usize,
}

impl LegacyKeyCounts {
    pub(crate) fn legacy(&self) -> usize {
        self.legacy_encrypted + self.legacy_plaintext
    }
    pub(crate) fn add(&mut self, f: AccessKeySecretForm) {
        match f {
            AccessKeySecretForm::Bound => self.bound += 1,
            AccessKeySecretForm::LegacyEncrypted => self.legacy_encrypted += 1,
            AccessKeySecretForm::LegacyPlaintext => self.legacy_plaintext += 1,
            AccessKeySecretForm::Unreadable => self.unreadable += 1,
            AccessKeySecretForm::Empty => self.empty += 1,
        }
    }
}

/// Count the deployment's access keys by secret form. Reads `access_keys`
/// through the query service; secrets stay in memory and are never logged.
pub(crate) async fn count_legacy_access_keys(
    conn: &CouchbaseConn,
) -> Result<LegacyKeyCounts, String> {
    let (current, previous) = fetch_encryption_keys(conn).await?;
    let rows = conn
        .rows(&format!(
            "SELECT META(d).id AS id, d.secret_enc, d.secret_key, d.account_id, d.principal_name FROM {} d",
            conn.catalog("access_keys")
        ))
        .await
        .map_err(|e| e.to_string())?;
    let mut counts = LegacyKeyCounts::default();
    for r in rows {
        let Some(id) = r.get("id").and_then(|v| v.as_str()) else {
            continue;
        };
        counts.add(classify_access_key_secret(
            &r,
            id,
            &current,
            previous.as_deref(),
        ));
    }
    Ok(counts)
}

/// The startup report for [`LegacyKeyCounts`]: `(is_warning, message)`.
pub(crate) fn legacy_key_report(c: &LegacyKeyCounts, flag_on: bool) -> (bool, String) {
    if c.legacy() == 0 && c.unreadable == 0 {
        return (false, format!("access keys: {} bound, 0 legacy", c.bound));
    }
    let mut m = format!(
        "access keys: {} legacy secret(s) not bound to account and principal ({} encrypted id-only, {} plaintext),          {} unreadable, {} bound.",
        c.legacy(),
        c.legacy_encrypted,
        c.legacy_plaintext,
        c.unreadable,
        c.bound
    );
    if c.legacy() > 0 {
        if flag_on {
            m.push_str(&format!(
                " {ALLOW_LEGACY_ACCESS_KEYS} is on, so they still authenticate; run `migrate --yes` to convert                  them, then remove the flag."
            ));
        } else {
            m.push_str(&format!(
                " They are REFUSED (400 UnrecognizedClientException) until converted: run `migrate --yes`                  (or set {ALLOW_LEGACY_ACCESS_KEYS}=1 temporarily)."
            ));
        }
    }
    if c.unreadable > 0 {
        m.push_str(" Unreadable keys open under no configured key or belong to another account/principal; reissue them.");
    }
    (true, m)
}

/// How many one-second waits a key row write gives a collection that KV does not
/// resolve yet.
pub(crate) const KV_COLLECTION_WAITS: usize = 10;

/// What a failed KV write of the key row means.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum KeyWriteError {
    /// The collection exists for the query service but KV does not resolve it yet.
    CollectionNotReady,
    /// The bucket cannot meet `EXTENDDB_DURABILITY` (a single node with replicas).
    DurabilityUnavailable,
    Other,
}

impl KeyWriteError {
    pub(crate) fn message(&self, raw: &str) -> String {
        match self {
            KeyWriteError::DurabilityUnavailable => format!(
                "{raw}. The write asks for durability {} and the bucket cannot provide it (a \
                 single node with replicas). Set EXTENDDB_DURABILITY=none for a single-node \
                 development bucket, or use a bucket with no replicas",
                "majority (EXTENDDB_DURABILITY)"
            ),
            _ => raw.to_owned(),
        }
    }
}

pub(crate) fn classify_key_write_error(msg: &str) -> KeyWriteError {
    let m = msg.to_lowercase();
    if m.contains("collection not found") || m.contains("scope not found") {
        KeyWriteError::CollectionNotReady
    } else if m.contains("durability impossible") || m.contains("durability level not available") {
        KeyWriteError::DurabilityUnavailable
    } else {
        KeyWriteError::Other
    }
}

/// Run a KV write of the catalog key row, waiting up to [`KV_COLLECTION_WAITS`]
/// seconds while KV does not resolve a collection the query service already
/// shows (just created), and explaining a durability the bucket cannot meet.
pub(crate) async fn write_key_row_retrying<F, Fut>(what: &str, mut f: F) -> Result<bool, String>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<bool, StorageError>>,
{
    let mut waited = 0;
    loop {
        match f().await {
            Ok(done) => return Ok(done),
            Err(e) => {
                let raw = e.to_string();
                match classify_key_write_error(&raw) {
                    KeyWriteError::CollectionNotReady if waited < KV_COLLECTION_WAITS => {
                        waited += 1;
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    }
                    other => return Err(format!("{what}: {}", other.message(&raw))),
                }
            }
        }
    }
}

/// The current key and, during a rotation, the previous one.
pub(crate) async fn fetch_encryption_keys(
    conn: &CouchbaseConn,
) -> Result<(String, Option<String>), String> {
    let current = fetch_encryption_key(conn).await?;
    Ok((current, previous_encryption_key()?))
}

/// [`decrypt_secret`] with the current key, else the previous one. The flag is
/// `true` when only the previous key opened it (`migrate` and the key check).
pub(crate) fn open_with_keys(
    encrypted: &[u8],
    aad: &str,
    current: &str,
    previous: Option<&str>,
) -> Result<(String, bool), String> {
    match decrypt_secret(encrypted, current, aad) {
        Ok(p) => Ok((p, false)),
        Err(e) => match previous.and_then(|k| decrypt_secret(encrypted, k, aad).ok()) {
            Some(p) => Ok((p, true)),
            None => Err(e),
        },
    }
}

/// `EXTENDDB_REENCRYPT_ON_USE` (default off): re-encrypt an access key's secret
/// under the current key when it authenticates with the previous one. Off, the
/// previous key still decrypts and nothing is rewritten on the request path, so
/// instances that hold only the old key keep working during a rolling rotation
/// and an unverified request writes nothing; `migrate` re-encrypts instead.
pub(crate) const REENCRYPT_ON_USE: &str = "EXTENDDB_REENCRYPT_ON_USE";

/// `catalog.settings` document holding a fixed text encrypted under the
/// deployment key (`init` and `migrate` write it), so `verify` and `serve` can
/// tell a wrong key before it fails every authenticated request.
pub(crate) const KEY_CHECK_DOC: &str = "encryption_key_check";
const KEY_CHECK_AAD: &str = "extenddb:encryption_key_check";

/// Which configured key opens the deployment's secrets.
#[derive(Debug, PartialEq)]
pub(crate) enum KeyStatus {
    /// The current key; the evidence it was checked against.
    Current(String),
    /// Only `EXTENDDB_ENCRYPTION_KEY_PREVIOUS`: a rotation `migrate` has not finished.
    Previous(String),
    /// Nothing is encrypted yet, so no key can be wrong.
    Unverified,
}

impl KeyStatus {}

#[derive(Debug, PartialEq)]
pub(crate) enum KeyError {
    /// No usable key is configured, or the check could not read the catalog.
    Unavailable(String),
    /// A configured key, but not the one the secrets were encrypted with.
    Mismatch(String),
}

impl std::fmt::Display for KeyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KeyError::Unavailable(m) | KeyError::Mismatch(m) => f.write_str(m),
        }
    }
}

/// Which of the configured keys opens `encrypted`.
fn key_status(
    encrypted: &[u8],
    aad: &str,
    current: &str,
    previous: Option<&str>,
    evidence: &str,
) -> Result<KeyStatus, KeyError> {
    match open_with_keys(encrypted, aad, current, previous) {
        Ok((_, false)) => Ok(KeyStatus::Current(evidence.to_string())),
        Ok((_, true)) => Ok(KeyStatus::Previous(evidence.to_string())),
        Err(_) => Err(KeyError::Mismatch(format!(
            "the configured credential-encryption key does not open {evidence}: it is not the key \
             this deployment's secrets were encrypted with. To rotate keys, keep the old key in \
             EXTENDDB_ENCRYPTION_KEY_PREVIOUS (docs/couchbase-setup.md, \"Rotating the encryption key\")"
        ))),
    }
}

/// How many stored secrets (per kind) a deployment without a key check is
/// checked against. One that opens is enough: a stale secret left by an old
/// key must not fail a deployment whose key is right, and a wrong key opens none.
const KEY_SAMPLE: usize = 20;

/// Check the configured key(s) against the deployment: the key-check document
/// when `init`/`migrate` wrote one, else a sample of stored access-key and
/// AssumeRole-session secrets (each AAD-bound to its id, the document key).
pub(crate) async fn check_encryption_key(conn: &CouchbaseConn) -> Result<KeyStatus, KeyError> {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::STANDARD;
    let (current, previous) = fetch_encryption_keys(conn)
        .await
        .map_err(KeyError::Unavailable)?;
    let doc = conn
        .get(&conn.catalog("settings"), KEY_CHECK_DOC)
        .await
        .map_err(|e| KeyError::Unavailable(format!("cannot read the key check: {e}")))?;
    if let Some(ct) = doc
        .as_ref()
        .and_then(|d| d.get("ciphertext"))
        .and_then(Value::as_str)
    {
        let ct = b64.decode(ct).map_err(|e| {
            KeyError::Unavailable(format!("malformed settings.{KEY_CHECK_DOC}: {e}"))
        })?;
        let evidence = format!("the key check (settings.{KEY_CHECK_DOC})");
        return key_status(&ct, KEY_CHECK_AAD, &current, previous.as_deref(), &evidence);
    }
    let sample = |collection: &str, field: &str| {
        format!(
            "SELECT META(d).id AS id, d.`{field}` AS enc FROM {} d WHERE ISSTRING(d.`{field}`) LIMIT {KEY_SAMPLE}",
            conn.catalog(collection)
        )
    };
    let keys_stmt = format!(
        "SELECT META(d).id AS id, d.`secret_enc` AS enc, d.account_id AS acct, d.principal_name AS who \
         FROM {} d WHERE ISSTRING(d.`secret_enc`) LIMIT {KEY_SAMPLE}",
        conn.catalog("access_keys")
    );
    let sessions_stmt = sample("sessions", "secret_b64");
    let (keys, sessions) = futures::join!(conn.rows(&keys_stmt), conn.rows(&sessions_stmt));
    let unreadable =
        |e: StorageError| KeyError::Unavailable(format!("cannot read the stored secrets: {e}"));
    let rows = [keys.map_err(unreadable)?, sessions.map_err(unreadable)?].concat();
    // Each secret is tried under its id-only AAD (sessions, legacy access keys)
    // and, for an access key, its account/principal-bound AAD: the key check
    // asks only whether the key opens something, whatever the binding.
    let samples: Vec<(String, String, Vec<u8>)> = rows
        .iter()
        .flat_map(|r| {
            let parsed = (|| {
                let id = r.get("id")?.as_str()?.to_string();
                let ct = b64.decode(r.get("enc")?.as_str()?).ok()?;
                Some((id, ct))
            })();
            let Some((id, ct)) = parsed else {
                return Vec::new();
            };
            let mut v = vec![(id.clone(), id.clone(), ct.clone())];
            if let (Some(a), Some(w)) = (
                r.get("acct").and_then(Value::as_str),
                r.get("who").and_then(Value::as_str),
            ) {
                v.push((id.clone(), access_key_aad(&id, a, w), ct));
            }
            v
        })
        .collect();
    sampled_key_status(&samples, &current, previous.as_deref())
}

/// [`key_status`] over a sample of `(access key id, AAD, ciphertext)`: the best
/// outcome any of them gives.
fn sampled_key_status(
    samples: &[(String, String, Vec<u8>)],
    current: &str,
    previous: Option<&str>,
) -> Result<KeyStatus, KeyError> {
    let mut best: Option<Result<KeyStatus, KeyError>> = None;
    for (id, aad, ct) in samples {
        let r = key_status(
            ct,
            aad,
            current,
            previous,
            &format!("the stored secret of {id}"),
        );
        match r {
            Ok(KeyStatus::Current(_)) => return r,
            Ok(_) => best = Some(r),
            Err(_) if best.is_none() => best = Some(r),
            Err(_) => {}
        }
    }
    let n = samples.len();
    match best {
        None => Ok(KeyStatus::Unverified),
        Some(Err(KeyError::Mismatch(_))) => Err(KeyError::Mismatch(format!(
            "the configured credential-encryption key opens none of {n} stored credential secret(s): \
             it is not the key this deployment's secrets were encrypted with. To rotate keys, keep the \
             old key in EXTENDDB_ENCRYPTION_KEY_PREVIOUS (docs/couchbase-setup.md, \"Rotating the encryption key\")"
        ))),
        Some(other) => other,
    }
}

/// Why `check_deployment` refuses `bucket`, given the names of its scopes.
fn deployment_problem(bucket: &str, user: &str, scopes: &[&str]) -> Option<String> {
    if scopes.is_empty() {
        return Some(format!(
            "bucket `{bucket}` does not exist, or user `{user}` has no role on it"
        ));
    }
    let missing: Vec<&str> = [CATALOG_SCOPE, DATA_SCOPE]
        .into_iter()
        .filter(|s| !scopes.contains(s))
        .collect();
    (!missing.is_empty()).then(|| {
        format!(
            "bucket `{bucket}` holds no ExtendDB deployment (scope(s) {} missing); run `init`",
            missing
                .iter()
                .map(|s| format!("`{s}`"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    })
}

/// Bucket, collection and index-service settings under which Couchbase breaks
/// what ExtendDB promises (no implicit expiry, no eviction, durable writes,
/// built indexes), from the `/pools/default/buckets/<b>`, `…/scopes` and
/// `/settings/indexes` payloads. `kv_durability` is `EXTENDDB_DURABILITY` in
/// Couchbase's spelling (`majority`, …), `None` when off.
pub(crate) fn bucket_problems(
    bucket: &Value,
    scopes: Option<&Value>,
    index_settings: Option<&Value>,
    kv_durability: Option<&str>,
) -> Vec<String> {
    let mut out = Vec::new();
    let num = |k: &str| bucket.get(k).and_then(Value::as_i64).unwrap_or(0);
    let text = |k: &str| bucket.get(k).and_then(Value::as_str).unwrap_or("");
    if num("maxTTL") > 0 {
        out.push(format!(
            "bucket maxTTL={}s: Couchbase would expire every document ExtendDB writes (items with no \
             TTL attribute and no stream REMOVE, catalog, counters); set maxTTL to 0",
            num("maxTTL")
        ));
    }
    let ephemeral = text("bucketType") == "ephemeral";
    if ephemeral && text("evictionPolicy") != "noEviction" {
        out.push(format!(
            "ephemeral bucket with evictionPolicy={}: acknowledged items are evicted under memory \
             pressure; use noEviction or a Couchbase bucket",
            text("evictionPolicy")
        ));
    }
    let fallback = text("durabilityImpossibleFallback");
    if !fallback.is_empty() && fallback != "disabled" {
        out.push(format!(
            "durabilityImpossibleFallback={fallback}: majority writes are acknowledged by the active \
             alone when replicas are missing; set it to disabled"
        ));
    }
    // KV-engine refuses a durable write when fewer nodes than a majority of the
    // replication chain (replicas + 1) can hold the document.
    let replicas = num("replicaNumber").max(0);
    // Couchbase supports durable writes for up to two replicas: a bucket with
    // three cannot take a `majority` (or any durable) write at all.
    if replicas > 2 {
        out.push(format!(
            "replicaNumber={replicas}: Couchbase supports durable writes for up to two replicas; \
             set the bucket to 2 or fewer"
        ));
    }
    let kv_nodes = bucket
        .get("nodes")
        .and_then(Value::as_array)
        .map_or(0, Vec::len) as i64;
    let majority = (replicas + 1) / 2 + 1;
    let impossible = kv_nodes > 0 && (replicas + 1).min(kv_nodes) < majority;
    let floor = text("durabilityMinLevel");
    if impossible && !floor.is_empty() && floor != "none" {
        out.push(format!(
            "bucket durabilityMinLevel={floor} cannot be met: {majority} of {} copies are needed and \
             there are {kv_nodes} data node(s) — every write would fail",
            replicas + 1
        ));
    }
    if let Some(level) = kv_durability {
        if impossible {
            out.push(format!(
                "EXTENDDB_DURABILITY={level} cannot be met: {majority} of {} copies are needed and \
                 there are {kv_nodes} data node(s); set EXTENDDB_DURABILITY=none or add data nodes",
                replicas + 1
            ));
        }
        if ephemeral && level.to_ascii_lowercase().contains("persist") {
            out.push(format!("EXTENDDB_DURABILITY={level} needs persistence, which an ephemeral bucket does not have"));
        }
    }
    for scope in scopes
        .and_then(|s| s.get("scopes"))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        let sname = scope.get("name").and_then(Value::as_str).unwrap_or("");
        if sname == "_system" {
            continue;
        }
        for c in scope
            .get("collections")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            let ttl = c.get("maxTTL").and_then(Value::as_i64).unwrap_or(0);
            if ttl > 0 {
                out.push(format!(
                    "collection `{sname}`.`{}` maxTTL={ttl}s expires items natively (no stream REMOVE)",
                    c.get("name").and_then(Value::as_str).unwrap_or("?")
                ));
            }
        }
    }
    if index_settings
        .and_then(|i| i.get("deferBuild"))
        .and_then(Value::as_bool)
        == Some(true)
    {
        out.push(
            "index setting deferBuild=true: indexes created without an explicit defer_build=false \
             are never built"
                .to_string(),
        );
    }
    out
}

#[cfg(test)]
mod tests {
    /// A lost answer before COMMIT is retryable (503); a lost COMMIT is an
    /// unknown outcome; a refused connection changed nothing.
    #[test]
    fn a_lost_answer_is_retryable_before_commit_and_unknown_at_commit() {
        use super::{StorageError, TxnError, TxnFailure, lost_request_failure};
        for stmt in [
            "BEGIN WORK",
            "SELECT 1",
            "INSERT INTO x VALUES (1)",
            "ROLLBACK WORK",
        ] {
            assert_eq!(
                lost_request_failure(stmt, false),
                TxnFailure::Unanswered,
                "{stmt}"
            );
        }
        assert_eq!(
            lost_request_failure("COMMIT WORK", false),
            TxnFailure::Ambiguous
        );
        assert_eq!(
            lost_request_failure(" commit work", false),
            TxnFailure::Ambiguous
        );
        assert_eq!(lost_request_failure("BEGIN WORK", true), TxnFailure::Fatal);
        assert_eq!(lost_request_failure("COMMIT WORK", true), TxnFailure::Fatal);
        let e = TxnError {
            failure: TxnFailure::Unanswered,
            message: "m".into(),
        };
        assert!(matches!(StorageError::from(e), StorageError::Transient(_)));
    }

    /// CB-18: a data-plane Query/Scan runs at `request_plus` so a ConsistentRead
    /// read sees the caller's own write. `not_bounded` (the default when no
    /// consistency is set) passes every other test, so pin the option itself.
    /// D-SQL: a DML statement that deletes a key or an account carries the
    /// configured durability, as every KV write does; without it the query
    /// service writes at no durability and a deleted key can return after a
    /// failover.
    #[test]
    fn a_durable_dml_statement_carries_the_configured_durability_level() {
        for want in [
            "none",
            "majority",
            "majorityAndPersistActive",
            "persistToMajority",
        ] {
            let raw = super::durable_dml_opts_for(want).raw.expect("raw params");
            assert_eq!(raw.get("durability_level"), Some(&serde_json::json!(want)));
        }
        let opts = super::durable_dml_opts_for("majority");
        assert_eq!(
            opts.scan_consistency,
            super::consistent_query_opts().scan_consistency,
            "still request_plus"
        );
    }

    #[test]
    fn the_scan_options_are_request_plus() {
        use couchbase::options::query_options::ScanConsistency;
        let want = Some(ScanConsistency::RequestPlus);
        assert_eq!(super::consistent_query_opts().scan_consistency, want);
        let params = [serde_json::json!("tid"), serde_json::json!(1)];
        for ad_hoc in [true, false] {
            let o = super::scan_prepared_opts(&params, ad_hoc).unwrap();
            assert_eq!(o.scan_consistency, want, "ad_hoc={ad_hoc}");
        }
        assert_eq!(
            super::scan_prepared_opts(&[], true)
                .unwrap()
                .scan_consistency,
            want
        );
        // The plain `rows` option set (used for DDL, catalog and vector ANN
        // reads) is the one that must NOT be taken for a data-plane read.
        assert_eq!(super::base_query_opts().scan_consistency, None);
    }

    /// CB-18: the data-plane entry points reach those options: `rows_scan` goes
    /// through `rows_consistent_as`, `rows_scan_prepared` through
    /// `scan_prepared_opts`, `rows_consistent_as` through `consistent_query_opts`.
    #[test]
    fn the_data_plane_entry_points_use_the_request_plus_options() {
        let src = include_str!("conn.rs");
        let body = |sig: &str| -> String {
            let at = src.find(sig).unwrap_or_else(|| panic!("{sig} not found"));
            let rest = &src[at + sig.len()..];
            let end = rest.find("\n    pub async fn ").unwrap_or(rest.len());
            rest[..end].split_whitespace().collect()
        };
        assert!(
            body("pub async fn rows_scan(")
                .contains("rows_consistent_as(statement,CallKind::Read)")
        );
        assert!(body("pub async fn rows_scan_prepared(").contains("scan_prepared_opts(params,"));
        let at = src.find("async fn rows_consistent_as(").unwrap();
        let rest: String = src[at..at + 600].split_whitespace().collect();
        assert!(rest.contains("consistent_query_opts()"));
    }

    /// A handle taken just before a watchdog swap must still work: the SDK's
    /// `Collection` holds only a weak reference to the connection, so the handle
    /// has to own the `Arc<Cluster>` it came from (a live check does the swap;
    /// a `Cluster` cannot be built without a server). Pins the shape: `kv()`
    /// returns a [`KvHandle`] that keeps the cluster, not a bare `Collection`.
    #[test]
    fn a_kv_handle_keeps_its_cluster_alive_for_the_call() {
        let src = include_str!("conn.rs");
        let squeezed = |from: &str, to: &str| -> String {
            let at = src.find(from).unwrap_or_else(|| panic!("{from} not found"));
            let rest = &src[at..];
            let end = rest.find(to).unwrap_or_else(|| panic!("{to} not found"));
            rest[..end].split_whitespace().collect()
        };
        let handle = squeezed("pub struct KvHandle {", "\n}\n");
        assert!(handle.contains("collection:Collection,"), "{handle}");
        assert!(handle.contains("_cluster:Arc<Cluster>,"), "{handle}");
        let kv = squeezed("    pub fn kv(&self", "\n    }\n");
        assert!(kv.contains("->KvHandle{"), "{kv}");
        assert!(kv.contains("letcluster=self.cluster.get();"), "{kv}");
        assert!(kv.contains("_cluster:cluster"), "{kv}");
    }

    /// Source pin (#367 review): `kv_within` records every KV answer's outcome on
    /// the task-local flag, so a plain write's lease sees an unknown outcome.
    #[test]
    fn kv_within_records_the_outcome_of_every_kv_call() {
        let src = include_str!("conn.rs");
        let at = src.find("    async fn kv_within<").expect("kv_within");
        let rest = &src[at..];
        let end = rest.find("\n    }\n").expect("end");
        let body: String = rest[..end].split_whitespace().collect();
        assert!(body.contains("record_kv_outcome(kind,&out)"), "{body}");
        assert!(body.contains("self.within(kind,what,limit,fut)"), "{body}");
    }

    /// The in-cluster credential-encryption key is needed to authenticate every
    /// access-key request, so it is read by key over KV, never through the
    /// query service (`USE KEYS`). Pins the source: there is no live cluster here.
    #[test]
    fn the_in_cluster_encryption_key_is_read_over_kv() {
        let src = include_str!("conn.rs");
        let at = src
            .find("async fn fetch_encryption_key_with(")
            .expect("fetch_encryption_key_with");
        let rest = &src[at..];
        let end = rest.find("\n}\n").expect("end");
        let body: String = rest[..end].split_whitespace().collect();
        assert!(
            body.contains("kv_get(CATALOG_SCOPE,\"settings\",\"encryption_key\")")
                && body.contains("kv_get_auth(CATALOG_SCOPE,\"settings\",\"encryption_key\")"),
            "{body}"
        );
        assert!(!body.contains("conn.get("), "{body}");
    }

    #[test]
    fn a_replica_read_is_tried_only_after_a_deadline_miss_or_temporary_failure() {
        assert!(replica_retry_wanted(true, None));
        assert!(replica_retry_wanted(
            false,
            Some(&ErrorKind::TemporaryFailure)
        ));
        assert!(replica_retry_wanted(false, Some(&ErrorKind::ServerTimeout)));
        assert!(!replica_retry_wanted(
            false,
            Some(&ErrorKind::DocumentNotFound)
        ));
        assert!(!replica_retry_wanted(
            false,
            Some(&ErrorKind::CollectionNotFound)
        ));
        assert!(!replica_retry_wanted(false, Some(&ErrorKind::CasMismatch)));
        assert!(!replica_retry_wanted(false, None));
    }

    #[test]
    fn a_replica_read_carries_no_cas() {
        assert_eq!(auth_read_cas(true, 42), None);
        assert_eq!(auth_read_cas(false, 42), Some(42));
    }

    #[test]
    fn the_replica_warning_fires_once() {
        let flag = std::sync::atomic::AtomicBool::new(false);
        assert!(first_replica_use(&flag));
        assert!(!first_replica_use(&flag));
        assert!(!first_replica_use(&flag));
    }

    #[test]
    fn the_replica_read_knob_is_off_unless_set_true() {
        assert_eq!(env_flag_from(AUTH_REPLICA_READ, None), Ok(false));
        assert_eq!(env_flag_from(AUTH_REPLICA_READ, Some("1")), Ok(true));
        assert_eq!(env_flag_from(AUTH_REPLICA_READ, Some("true")), Ok(true));
        assert!(FLAG_KNOBS.contains(&AUTH_REPLICA_READ));
    }

    #[test]
    fn a_duplicate_after_a_12009_is_ours_only_when_the_stored_document_is_ours() {
        let ours = serde_json::json!({"a": 1, "b": [2, 3]});
        // The earlier attempt landed: the stored document is ours, so the insert succeeded.
        assert!(super::earlier_attempt_landed(
            std::slice::from_ref(&ours),
            &ours
        ));
        // The same document with its keys in another order is still ours.
        assert!(super::earlier_attempt_landed(
            &[serde_json::json!({"b": [2, 3], "a": 1})],
            &ours
        ));
        // Someone else's document under the key: not ours.
        assert!(!super::earlier_attempt_landed(
            &[serde_json::json!({"a": 2})],
            &ours
        ));
        // The row vanished between the duplicate error and the read: not ours.
        assert!(!super::earlier_attempt_landed(&[], &ours));
    }

    #[test]
    fn only_a_2xx_success_reply_proves_a_fence_rollback() {
        let ok = serde_json::json!({"requestID": "r", "status": "success"});
        assert!(super::rollback_reply_is_success(200, &ok));
        // A reply that parsed as JSON but is not the query service saying success.
        assert!(!super::rollback_reply_is_success(
            200,
            &serde_json::json!({})
        ));
        assert!(!super::rollback_reply_is_success(
            200,
            &serde_json::json!({"status": "errors"})
        ));
        assert!(!super::rollback_reply_is_success(
            200,
            &serde_json::json!({"status": "stopped"})
        ));
        assert!(!super::rollback_reply_is_success(
            200,
            &serde_json::json!("success")
        ));
        // The right body behind a non-2xx status (a proxy in front, a retry page).
        assert!(!super::rollback_reply_is_success(503, &ok));
        assert!(!super::rollback_reply_is_success(302, &ok));
        assert!(!super::rollback_reply_is_success(404, &ok));
    }

    #[test]
    fn only_a_kv_probe_failure_shortens_the_kv_deadline() {
        let kv_failure = super::ProbeFailure::Kv("KV probe: no answer".into());
        let query_failure =
            super::ProbeFailure::Query("query probe: no answer".into(), super::KvVerdict::Up);
        assert!(super::kv_probe_failed(&Err(super::ProbeFailure::Kv(
            "x".into()
        ))));
        // A slow or down query service does not make KV calls suspect.
        assert!(!super::kv_probe_failed(&Err(super::ProbeFailure::Query(
            "x".into(),
            super::KvVerdict::Up
        ))));
        assert!(!super::kv_probe_failed(&Ok(super::KvVerdict::Up)));
        // A partly answering keyspace is not a KV failure either (L1).
        assert!(!super::kv_probe_failed(&Ok(super::KvVerdict::Degraded {
            failed: 8,
            total: 16
        })));
        // The message the watchdog logs is the same either way.
        assert_eq!(kv_failure.message(), "KV probe: no answer");
        assert_eq!(query_failure.message(), "query probe: no answer");
    }

    fn qerr(kind: ErrorKind, display: &str) -> StorageError {
        StorageError::Internal(super::tag_query_error(&kind, display))
    }

    #[test]
    fn untag_strips_only_a_leading_tag() {
        let t = super::tag_query_error(&ErrorKind::PlanningFailure, "planning failure: {}");
        assert_eq!(super::untag(&t), "planning failure: {}");
        assert_eq!(
            super::untagged(&StorageError::Internal(t)),
            "Internal error: planning failure: {}"
        );
        let plain = "x cb-query-error[codes=1] y";
        assert_eq!(super::untag(plain), plain);
    }

    #[test]
    fn kv_verdict_is_down_only_when_every_key_fails() {
        use super::{KV_PROBE_KEYS, KvVerdict, kv_verdict};
        assert_eq!(kv_verdict(&[true; KV_PROBE_KEYS]), KvVerdict::Up);
        assert_eq!(kv_verdict(&[false; KV_PROBE_KEYS]), KvVerdict::Down);
        // One data node of two down: about half the keys fail. Not an outage (L1).
        let mut half = [true; KV_PROBE_KEYS];
        for a in half.iter_mut().take(KV_PROBE_KEYS / 2) {
            *a = false;
        }
        assert_eq!(
            kv_verdict(&half),
            KvVerdict::Degraded {
                failed: KV_PROBE_KEYS / 2,
                total: KV_PROBE_KEYS
            }
        );
        // Even 15 of 16 failing is partial: the one key that answers proves the
        // connection works and some node serves.
        let mut one = [false; KV_PROBE_KEYS];
        one[3] = true;
        assert_eq!(
            kv_verdict(&one),
            KvVerdict::Degraded {
                failed: KV_PROBE_KEYS - 1,
                total: KV_PROBE_KEYS
            }
        );
    }

    #[test]
    fn probe_keys_are_distinct() {
        let keys: std::collections::HashSet<String> =
            (0..super::KV_PROBE_KEYS).map(super::probe_key).collect();
        assert_eq!(keys.len(), super::KV_PROBE_KEYS);
    }

    /// Drive the real round-to-state-machine mapping (`round_inputs`) with a
    /// list of probe outcomes at 5 s spacing; returns every decision.
    fn drive(
        rounds: &[Result<super::KvVerdict, super::ProbeFailure>],
        exit_after: Option<u64>,
    ) -> Vec<crate::resilience::Decision> {
        let cfg = crate::resilience::Resilience {
            exit_after: exit_after.map(std::time::Duration::from_secs),
            ..crate::resilience::Resilience::default()
        };
        let mut w = crate::resilience::Watchdog::new(cfg);
        rounds
            .iter()
            .enumerate()
            .map(|(i, r)| {
                let (ok, kv_ok) = super::round_inputs(r);
                let now = std::time::Duration::from_secs(i as u64 * 5);
                let d = w.probe_split(now, ok, kv_ok);
                if d == crate::resilience::Decision::Rebuild {
                    // A rebuild that changes nothing (a dead node).
                    w.rebuilt(now, false);
                }
                d
            })
            .collect()
    }

    fn degraded() -> Result<super::KvVerdict, super::ProbeFailure> {
        Ok(super::KvVerdict::Degraded {
            failed: 8,
            total: 16,
        })
    }

    #[test]
    fn degraded_rounds_rebuild_after_the_threshold_and_never_exit() {
        use crate::resilience::Decision as D;
        let threshold = crate::resilience::Resilience::default().fail_threshold as usize;
        let rounds: Vec<_> = (0..threshold).map(|_| degraded()).collect();
        let ds = drive(&rounds, Some(10));
        // The first threshold-1 rounds are only counted; the threshold-th rebuilds.
        for d in &ds[..threshold - 1] {
            assert!(matches!(d, D::Failing(_)), "{d:?}");
        }
        assert_eq!(ds[threshold - 1], D::Rebuild);
        // A node that stays down for an hour (rebuilds change nothing, so they
        // back off): never an exit, even with exit_after at its minimum.
        let hour: Vec<_> = (0..720).map(|_| degraded()).collect();
        let ds = drive(&hour, Some(10));
        assert!(!ds.contains(&D::Exit), "degraded must never exit");
        assert!(ds.contains(&D::Rebuild));
    }

    #[test]
    fn an_up_round_between_degraded_rounds_resets_the_count() {
        use crate::resilience::Decision as D;
        let threshold = crate::resilience::Resilience::default().fail_threshold as usize;
        // threshold-1 degraded, one Up, threshold-1 degraded: never a rebuild.
        let mut rounds: Vec<_> = (0..threshold - 1).map(|_| degraded()).collect();
        rounds.push(Ok(super::KvVerdict::Up));
        rounds.extend((0..threshold - 1).map(|_| degraded()));
        let ds = drive(&rounds, None);
        assert!(!ds.contains(&D::Rebuild), "{ds:?}");
        assert_eq!(ds[threshold - 1], D::Healthy);
    }

    #[test]
    fn a_fully_down_keyspace_still_exits_after_a_degraded_spell() {
        use crate::resilience::Decision as D;
        // Degraded long enough to rebuild, then every key fails: the exit
        // clock starts at the first Down round and the exit still comes.
        let mut rounds: Vec<_> = (0..10).map(|_| degraded()).collect();
        rounds.extend((0..30).map(|_| Err(super::ProbeFailure::Kv("all keys failed".into()))));
        let ds = drive(&rounds, Some(10));
        assert!(ds.contains(&D::Exit), "{ds:?}");
        assert_eq!(
            super::round_inputs(&Err(super::ProbeFailure::Kv("x".into()))),
            (false, false)
        );
    }

    #[test]
    fn round_inputs_per_outcome() {
        use super::{KvVerdict as V, ProbeFailure as P, round_inputs};
        assert_eq!(round_inputs(&Ok(V::Up)), (true, true));
        assert_eq!(round_inputs(&degraded()), (false, true));
        assert_eq!(
            round_inputs(&Err(P::Query("q".into(), V::Up))),
            (false, true)
        );
        assert_eq!(
            round_inputs(&Err(P::Query(
                "q".into(),
                V::Degraded {
                    failed: 1,
                    total: 16
                }
            ))),
            (false, true)
        );
    }

    #[test]
    fn a_rebuild_only_replaces_a_connection_with_a_better_one() {
        use super::{KvVerdict as V, rebuild_improves};
        let d = |failed| V::Degraded { failed, total: 16 };
        // Down -> anything answering is better.
        assert!(rebuild_improves(V::Down, d(15)));
        assert!(rebuild_improves(V::Down, V::Up));
        // Degraded -> Up, or more keys answering.
        assert!(rebuild_improves(d(8), V::Up));
        assert!(rebuild_improves(d(8), d(4)));
        // Equal or worse is kept out: a dead node looks the same to a new connection.
        assert!(!rebuild_improves(d(8), d(8)));
        assert!(!rebuild_improves(d(4), d(8)));
        assert!(!rebuild_improves(d(8), V::Down));
        // Up -> Up (the query half was what failed): the fresh connection is taken.
        assert!(rebuild_improves(V::Up, V::Up));
        assert!(!rebuild_improves(V::Up, d(1)));
    }

    #[test]
    fn a_12009_is_recognised_by_its_code() {
        let dml = qerr(
            ErrorKind::DMLFailure,
            r#"DML failure: {"extended_context":{"statement":"INSERT ...","code":12009,"message":"DML Error, possible causes include concurrent modification","descs":[]}}"#,
        );
        assert!(super::is_dml_error_12009(&dml));
        assert!(!super::is_duplicate_key(&dml));
        let other = qerr(
            ErrorKind::IndexFailure,
            r#"index failure: {"extended_context":{"code":12019,"descs":[]}}"#,
        );
        assert!(!super::is_dml_error_12009(&other));
        assert!(!super::is_dml_error_12009(&StorageError::Internal(
            "N1QL code 12009: DML Error".into()
        )));
    }

    #[test]
    fn a_duplicate_key_is_recognised_by_its_code() {
        // Plain 17012, and 12009 with 17012 as its reason (SDK kind DocumentExists).
        let plain = qerr(
            ErrorKind::OtherFailure("unknown".into()),
            r#"unknown: {"extended_context":{"code":17012,"message":"Duplicate Key: k","descs":[]}}"#,
        );
        assert!(super::is_duplicate_key(&plain));
        let reason = qerr(
            ErrorKind::DocumentExists,
            r#"document exists: {"extended_context":{"code":12009,"descs":[{"code":12009,"message":"DML Error","retry":false,"reason":{"code":17012}}]}}"#,
        );
        assert!(super::is_duplicate_key(&reason));
        assert!(super::is_dml_error_12009(&reason));
    }

    /// The real single-error shape: `descs` is empty, so a 12009 with reason
    /// 17012 is known only by the SDK kind; and a 12009 without a reason that
    /// says "Duplicate Key" at the start of the server's message.
    #[test]
    fn a_duplicate_key_in_the_single_error_shape() {
        let by_kind = qerr(
            ErrorKind::DocumentExists,
            r#"document exists: {"extended_context":{"statement":"INSERT ...","code":12009,"message":"DML Error","descs":[]}}"#,
        );
        assert!(super::is_duplicate_key(&by_kind));
        let by_message = qerr(
            ErrorKind::DMLFailure,
            r#"DML failure: {"extended_context":{"statement":"INSERT ...","code":12009,"message":"Duplicate Key: k","descs":[]}}"#,
        );
        assert!(super::is_duplicate_key(&by_message));
        // The words after the server's own wording are echo, not a verdict.
        let echoed = qerr(
            ErrorKind::DMLFailure,
            r#"DML failure: {"extended_context":{"statement":"INSERT ... 'Duplicate Key'","code":12009,"message":"DML Error ... on key Duplicate Key: x","descs":[]}}"#,
        );
        assert!(!super::is_duplicate_key(&echoed));
        assert!(super::is_dml_error_12009(&echoed));
    }

    /// D1: the server's real wording, captured from Couchbase 8.0.2 (`INSERT`
    /// of an existing key). The top-level message STARTS with "DML Error", so a
    /// 12009 that carries no structured reason can only be told apart by the
    /// "Failed to perform INSERT on key K - cause: Duplicate Key: K" sentence,
    /// where both echoed keys must be the same text.
    #[test]
    fn the_real_dml_message_for_a_duplicate_key_is_recognised() {
        let real = "DML Error, possible causes include concurrent modification. \
                    Failed to perform INSERT on key t1 - cause: Duplicate Key: t1";
        let ctx = serde_json::json!({"extended_context": {
            "statement": "INSERT ...", "code": 12009, "message": real, "descs": []}})
        .to_string();
        let e = qerr(ErrorKind::DMLFailure, &format!("DML failure: {ctx}"));
        assert!(super::is_duplicate_key(&e));
        assert!(super::is_dml_error_12009(&e));
        // A key that carries the phrase must not turn another failure into a
        // duplicate: the two echoed keys differ when the real cause follows.
        let spoof = "DML Error, possible causes include concurrent modification. \
                     Failed to perform INSERT on key x - cause: Duplicate Key: x \
                     - cause: some other failure";
        let ctx = serde_json::json!({"extended_context": {
            "statement": "INSERT ...", "code": 12009, "message": spoof, "descs": []}})
        .to_string();
        let e = qerr(ErrorKind::DMLFailure, &format!("DML failure: {ctx}"));
        assert!(!super::is_duplicate_key(&e));
        assert!(super::is_dml_error_12009(&e));
    }

    /// Security: the statement and the document are echoed in the error text.
    /// A key, name or attribute value containing "12009", "12003" or the word
    /// "duplicate" must not classify (a "duplicate" read as such makes
    /// `insert_new` answer "already exists" for a failed insert).
    #[test]
    fn codes_and_words_in_the_echoed_statement_do_not_classify() {
        let display = serde_json::json!({"extended_context": {
            "statement": "INSERT INTO ks (KEY, VALUE) VALUES ('k-12009-12003', {\"note\": \"Duplicate Key 12009 12003 17012\"})",
            "code": 5000,
            "message": "Internal Error: Duplicate Key 12009 12003",
            "descs": [],
        }})
        .to_string();
        let e = qerr(
            ErrorKind::InternalServerFailure,
            &format!("internal server failure: {display}"),
        );
        assert!(!super::is_duplicate_key(&e));
        assert!(!super::is_dml_error_12009(&e));
        assert!(!super::has_query_code(&e, 12003));
        // A forged prefix inside the text is not at the start.
        let forged = StorageError::Internal("x cb-query-error[codes=12009,17012] y".into());
        assert!(super::query_codes(&forged).is_empty());
    }

    #[test]
    fn rbac_admin_url_must_be_https_unless_explicitly_allowed() {
        assert_eq!(
            rbac_url_policy("https://cb:18091", false),
            RbacUrlPolicy::Allow
        );
        assert_eq!(
            rbac_url_policy("HTTPS://cb:18091", false),
            RbacUrlPolicy::Allow
        );
        assert_eq!(
            rbac_url_policy("http://cb:8091", false),
            RbacUrlPolicy::Refuse
        );
        assert_eq!(rbac_url_policy("cb:8091", false), RbacUrlPolicy::Refuse);
        assert_eq!(
            rbac_url_policy("http://cb:8091", true),
            RbacUrlPolicy::AllowWithWarning
        );
        assert_eq!(
            rbac_url_policy("https://cb:18091", true),
            RbacUrlPolicy::Allow
        );
    }

    use super::*;

    #[test]
    fn parse_url_fails_closed_without_credentials() {
        // A connection string with no credentials must NOT silently become the
        // cluster Administrator — it must fail closed.
        assert!(parse_url("couchbase://localhost/extenddb").is_err());
        assert!(parse_url("couchbase://host:8091/bucket").is_err());
        assert!(
            parse_url("couchbases://:@host/bucket").is_err(),
            "empty username rejected"
        );
        // Explicit credentials parse through.
        let ok = parse_url("couchbase://appuser:secret@host/demo").expect("creds parse");
        assert_eq!(ok.username, "appuser");
        assert_eq!(ok.password, "secret");
        assert_eq!(ok.bucket, "demo");
        // A username with an empty password is the operator's explicit choice.
        assert_eq!(parse_url("couchbase://u@host/b").unwrap().password, "");
    }

    #[test]
    fn the_connect_error_names_an_authentication_failure() {
        let m = connect_timeout_message(8, true, " — hint");
        assert!(
            m.contains("authentication failed") && m.contains("password"),
            "{m}"
        );
        assert!(
            !m.contains("no connection within") && !m.contains("hint"),
            "{m}"
        );
        let m = connect_timeout_message(8, false, " — hint");
        assert!(
            m.contains("no connection within 8s") && m.ends_with("— hint"),
            "{m}"
        );
    }

    #[test]
    fn guard_key_fails_fast_over_kv_limit() {
        // At/under Couchbase's KV key limit is accepted; over it returns an
        // immediate error instead of being sent to the cluster, where an
        // over-limit key surfaces as a retryable DML error (12009) the SDK
        // retries to its timeout — a hang.
        assert!(guard_key(&"k".repeat(KV_MAX_KEY_LEN)).is_ok());
        assert!(guard_key(&"k".repeat(KV_MAX_KEY_LEN + 1)).is_err());
    }

    #[test]
    fn guard_doc_size_rejects_oversized_stored_doc() {
        // A normal doc passes. A stored document over Couchbase's 20 MiB value limit
        // (e.g. a small item whose type sidecar amplified it) is a ValidationException,
        // not a 500 (#103).
        assert!(guard_doc_size(&serde_json::json!({"k": "small"})).is_ok());
        let big = serde_json::json!({"blob": "x".repeat(KV_MAX_DOC_BYTES + 16)});
        match guard_doc_size(&big) {
            Err(StorageError::Validation(m)) => assert!(m.contains("maximum allowed size")),
            other => panic!("expected ValidationException, got {other:?}"),
        }
    }

    #[test]
    fn guard_ident_refuses_backticks_and_backslashes() {
        // A back-quoted identifier (`` t.`item`.`{name}` ``) is terminated by a
        // backtick, so a caller-supplied attribute name carrying one could break
        // out and inject SQL++; a trailing `\` escapes the closing backtick the
        // same way (SC-05). Those two characters are refused: DynamoDB attribute
        // names are otherwise unrestricted, and a single quote is inert inside an
        // identifier, so it must stay legal.
        for bad in ["a\\", "\\", "a\\u0060b"] {
            match guard_ident(bad, "attribute") {
                Err(StorageError::Validation(msg)) => {
                    assert_eq!(msg, "attribute names may not contain backslashes");
                }
                other => panic!("{bad:?}: expected a Validation error, got {other:?}"),
            }
        }
        assert!(guard_ident("normal_attr", "attribute").is_ok());
        assert!(guard_ident("with'quote", "attribute").is_ok());
        assert!(guard_ident("dotted.name and spaces", "attribute").is_ok());
        assert!(guard_ident("", "attribute").is_ok());

        // A backtick anywhere is rejected, and the `kind` label flows into the
        // message so each call site keeps its own wording.
        match guard_ident("ev`il", "attribute") {
            Err(StorageError::Validation(msg)) => {
                assert_eq!(msg, "attribute names may not contain backticks");
            }
            other => panic!("expected a Validation error, got {other:?}"),
        }
        match guard_ident("a`b", "TTL attribute") {
            Err(StorageError::Validation(msg)) => {
                assert_eq!(msg, "TTL attribute names may not contain backticks");
            }
            other => panic!("expected a Validation error, got {other:?}"),
        }
    }

    /// Read a back-quoted identifier the way Couchbase does (`\x` is an
    /// escape, a doubled backtick is one backtick, a lone backtick ends it)
    /// and return the name plus whatever follows the closing backtick.
    fn parse_quoted(s: &str) -> (String, String) {
        let c: Vec<char> = s
            .strip_prefix('`')
            .expect("starts with a backtick")
            .chars()
            .collect();
        let mut name = String::new();
        let mut i = 0;
        while i < c.len() {
            match c[i] {
                '\\' => {
                    name.push(*c.get(i + 1).expect("escape at end"));
                    i += 2;
                }
                '`' if c.get(i + 1) == Some(&'`') => {
                    name.push('`');
                    i += 2;
                }
                '`' => return (name, c[i + 1..].iter().collect()),
                ch => {
                    name.push(ch);
                    i += 1;
                }
            }
        }
        panic!("unterminated identifier: {s}")
    }

    #[test]
    fn quote_ident_denotes_exactly_the_name() {
        // SC-05: a hostile name must stay one identifier — nothing may follow
        // the closing backtick — and must name exactly itself.
        for name in [
            "exp",
            "ttl.at",
            "a\\",
            "\\",
            "a`b",
            "a\\` OR TRUE OR `x",
            "``) ; DROP INDEX x ; --",
            "a\\\\`",
            "with'quote and \"dq\"",
            "",
        ] {
            let q = quote_ident(name);
            let (parsed, rest) = parse_quoted(&q);
            assert_eq!(parsed, name, "quote_ident({name:?}) = {q}");
            assert!(
                rest.is_empty(),
                "quote_ident({name:?}) = {q} leaks {rest:?}"
            );
        }
        assert_eq!(quote_ident("exp"), "`exp`");
        assert_eq!(quote_ident("a\\"), "`a\\\\`");
        assert_eq!(quote_ident("a`b"), "`a``b`");
    }

    #[test]
    fn txn_handle_round_trips_node_and_txid() {
        // A query transaction MUST run every statement on the node that ran
        // BEGIN WORK, so begin_txn pins the node by packing it into the opaque
        // handle as `<node_url>\u{1}<txid>` and split_handle unpacks it. If this
        // contract breaks, statements round-robin to a node that never saw the
        // BEGIN and the transaction fails — so lock the format here (the live
        // behaviour is otherwise only exercised by the multi-node harness).
        let node = "https://10.0.0.7:18093";
        let txid = "aa11-bb22-cc33";
        let handle = format!("{node}{TXN_SEP}{txid}");
        let (got_node, got_txid) = CouchbaseConn::split_handle(&handle).unwrap();
        assert_eq!(got_node, node);
        assert_eq!(got_txid, txid);

        // The node URL carries a scheme + ':' + port and never the separator, so
        // split_once on the first separator keeps the whole URL intact.
        assert!(!node.contains(TXN_SEP));

        // Splitting on the FIRST separator means a txid that itself contained the
        // separator would still resolve the correct (pinned) node.
        let multi = format!("{node}{TXN_SEP}x{TXN_SEP}y");
        let (n2, t2) = CouchbaseConn::split_handle(&multi).unwrap();
        assert_eq!(n2, node);
        assert_eq!(t2, format!("x{TXN_SEP}y"));

        // A handle with no separator is malformed, not silently treated as a node
        // with an empty txid (which would post BEGIN-less statements nowhere).
        assert!(matches!(
            CouchbaseConn::split_handle("no-separator-here"),
            Err(StorageError::Internal(_))
        ));
    }

    /// Error bodies as CB 8.5.0 returns them (captured on the QE cluster).
    fn errs(body: &str) -> Vec<Value> {
        serde_json::from_str::<Value>(body).unwrap()["errors"]
            .as_array()
            .unwrap()
            .clone()
    }

    #[test]
    fn query_txn_errors_are_classified_by_code_and_cause() {
        let class = |body: &str| classify_txn_errors(&errs(body)).failure;
        // A plain write landed between the pinned statement and COMMIT.
        let cas_mismatch = r#"{"errors":[{"cause":{"cause":{"error_description":"key already exists, or CAS mismatch","msg":"cas mismatch","status_code":2},"raise":"failed","retry":true,"rollback":false},"code":17007,"msg":"Commit Transaction statement error"},{"code":17008,"msg":"Rollback Transaction statement error: transaction is not started"}]}"#;
        assert_eq!(class(cas_mismatch), TxnFailure::Conflict);
        // A concurrent creator committed the key first.
        let dup = r#"{"errors":[{"code":17007,"msg":"Commit Transaction statement error: Duplicate Key for 'default:b.data.items': k"}]}"#;
        assert_eq!(class(dup), TxnFailure::Conflict);
        // txtimeout reached, at a statement or at COMMIT.
        assert_eq!(
            class(r#"{"errors":[{"code":17010,"msg":"Transaction timeout"}]}"#),
            TxnFailure::Expired
        );
        let gone = r#"{"errors":[{"code":17004,"msg":"Transaction context error: transaction (9087e29d) is not present"}]}"#;
        assert_eq!(class(gone), TxnFailure::NotPresent);
        let raise = |r: &str| {
            format!(
                r#"{{"errors":[{{"cause":{{"cause":"x","raise":"{r}","retry":false,"rollback":true}},"code":17007,"msg":"Commit Transaction statement error"}}]}}"#
            )
        };
        assert_eq!(class(&raise("expired")), TxnFailure::Expired);
        assert_eq!(class(&raise("commit_ambiguous")), TxnFailure::Ambiguous);
        assert_eq!(class(&raise("failed_post_commit")), TxnFailure::PostCommit);
        assert_eq!(class(&raise("failed")), TxnFailure::Fatal);
        // `raise` is checked before the code (classify_txn_errors): a 17010 that
        // carries an explicit raise keeps that class, so 17010 at COMMIT stays
        // retryable only when nothing says the outcome is known or unknown.
        let with17010 = |r: &str| {
            format!(
                r#"{{"errors":[{{"cause":{{"raise":"{r}"}},"code":17010,"msg":"Transaction timeout"}}]}}"#
            )
        };
        assert_eq!(class(&with17010("commit_ambiguous")), TxnFailure::Ambiguous);
        assert_eq!(
            class(&with17010("failed_post_commit")),
            TxnFailure::PostCommit
        );
        // Staging a document nested too deeply for the sub-document API.
        let deep = r#"{"errors":[{"cause":{"cause":"sub-document error at index 0: value too deep | {\"status_code\":204,\"last_dispatched_to\":\"10.0.0.1:11210\"}","raise":"failed","retry":false,"rollback":false},"code":17007,"msg":"Commit Transaction statement error"}]}"#;
        assert_eq!(class(deep), TxnFailure::TooDeep);
        // Pre-classifier wording of a write-write conflict stays retryable.
        assert_eq!(
            class(r#"{"errors":[{"code":17012,"msg":"WriteWriteConflict"}]}"#),
            TxnFailure::Conflict
        );
        assert_eq!(
            class(r#"{"errors":[{"code":12003,"msg":"Keyspace not found in CB datastore"}]}"#),
            TxnFailure::Unrecognised
        );
        assert_eq!(class(r#"{"errors":[{}]}"#), TxnFailure::Unrecognised);

        // Resource exhaustion (code unconfirmed, see `is_resource_limit`): by
        // message text with any code, and by 5500 with a quota word.
        let quota = r#"{"errors":[{"code":5500,"msg":"Request memory quota exceeded"}]}"#;
        assert_eq!(class(quota), TxnFailure::ResourceLimit);
        let quota_cause = r#"{"errors":[{"code":17007,"msg":"Statement error","cause":{"cause":"node memory quota reached","raise":"failed","retry":false}}]}"#;
        assert_eq!(class(quota_cause), TxnFailure::ResourceLimit);
        assert_eq!(
            class(r#"{"errors":[{"code":5500,"msg":"quota"}]}"#),
            TxnFailure::ResourceLimit
        );
        assert_eq!(
            class(r#"{"errors":[{"code":5500,"msg":"internal error"}]}"#),
            TxnFailure::Unrecognised
        );

        // The EXACT shape captured live from Couchbase (query memory-quota 1 MB),
        // which the guessed wording missed and the client saw as a 500.
        let captured = r#"{"errors":[{"code":17016,"msg":"Transaction memory (1074960) exceeded quota (1048576)"}]}"#;
        let e = classify_txn_errors(&errs(captured));
        assert_eq!(e.failure, TxnFailure::ResourceLimit);
        // Code alone and text alone each suffice.
        assert_eq!(
            class(r#"{"errors":[{"code":17016,"msg":"x"}]}"#),
            TxnFailure::ResourceLimit
        );
        assert_eq!(
            class(r#"{"errors":[{"code":1,"msg":"Transaction memory (9) exceeded quota (8)"}]}"#),
            TxnFailure::ResourceLimit
        );
        // At a statement: StorageError::Transient -> storage_err_to_dynamo
        // (upstream/crates/engine/src/create_table.rs:168) -> ServiceUnavailable
        // -> HTTP 503 (upstream/crates/core/src/error/mod.rs:197).
        assert!(matches!(
            StorageError::from(e.clone()),
            StorageError::Transient(_)
        ));
        // At COMMIT: Ambiguous (engine.rs commit_outcome), never re-applied.

        // The text keeps the code and cause for the log.
        let e = classify_txn_errors(&errs(cas_mismatch));
        assert!(
            e.message.contains("17007") && e.message.contains("cas mismatch"),
            "{}",
            e.message
        );
    }

    #[test]
    fn unhandled_txn_failures_map_to_client_safe_errors() {
        let e = |failure| TxnError {
            failure,
            message: "query-txn: x (code 1, cause 10.0.0.1:11210)".into(),
        };
        assert!(matches!(
            StorageError::from(e(TxnFailure::Conflict)),
            StorageError::TransactionConflict(_)
        ));
        assert!(matches!(
            StorageError::from(e(TxnFailure::Expired)),
            StorageError::Transient(_)
        ));
        assert!(matches!(
            StorageError::from(e(TxnFailure::NotPresent)),
            StorageError::Transient(_)
        ));
        // Resource exhaustion at a statement is a 503, not a 500.
        assert!(matches!(
            StorageError::from(e(TxnFailure::ResourceLimit)),
            StorageError::Transient(_)
        ));
        assert!(matches!(
            StorageError::from(e(TxnFailure::Ambiguous)),
            StorageError::Internal(_)
        ));
        assert!(matches!(
            StorageError::from(e(TxnFailure::Fatal)),
            StorageError::Internal(_)
        ));
        // Messages that reach the client never carry cluster internals.
        for f in [TxnFailure::Conflict, TxnFailure::TooDeep] {
            let msg = match StorageError::from(e(f)) {
                StorageError::TransactionConflict(m) | StorageError::Validation(m) => m,
                other => panic!("{other:?}"),
            };
            assert!(!msg.contains("10.0.0.1") && !msg.contains("code"), "{msg}");
        }
    }

    #[test]
    fn begin_work_sends_timeout_durability_and_atr_collection() {
        let p = begin_params(
            Some("none"),
            std::time::Duration::from_secs(30),
            Some("`b`.`data`.`txn_atr`"),
        );
        assert!(p.contains(&("txtimeout", "30000ms".to_string())));
        assert!(
            p.contains(&("durability_level", "none".to_string())),
            "durability off is sent, not omitted"
        );
        assert!(p.contains(&("atrcollection", "`b`.`data`.`txn_atr`".to_string())));
        let p = begin_params(
            Some("majority"),
            std::time::Duration::from_millis(1500),
            None,
        );
        assert_eq!(
            p,
            vec![
                ("txtimeout", "1500ms".to_string()),
                ("durability_level", "majority".to_string())
            ]
        );

        let missing = TxnError {
            failure: TxnFailure::Fatal,
            message:
                "query-txn: Start Transaction statement error: Keyspace not found in CB datastore: \
                      default:b.data.txn_atr (code 17006)"
                    .into(),
        };
        assert!(is_missing_atr_collection(&missing));
        let other = TxnError {
            message: missing.message.replace("txn_atr", "items"),
            ..missing
        };
        assert!(!is_missing_atr_collection(&other));
    }

    #[test]
    fn txn_timeout_defaults_and_overrides() {
        let s = std::time::Duration::from_secs;
        assert_eq!(txn_timeout(None), s(30));
        assert_eq!(txn_timeout(Some("")), s(30));
        assert_eq!(txn_timeout(Some("45")), s(45));
        assert_eq!(txn_timeout(Some(" 45s ")), s(45));
        assert_eq!(txn_timeout(Some("2m")), s(120));
        assert_eq!(
            txn_timeout(Some("1500ms")),
            std::time::Duration::from_millis(1500)
        );
        assert_eq!(txn_timeout(Some("10ms")), s(1), "floored at 1 s");
        assert_eq!(
            txn_timeout(Some("1h")),
            s(30),
            "unknown unit falls back to the default"
        );
        assert_eq!(txn_timeout(Some("99m")), s(600), "capped at 10 min");
        assert_eq!(txn_timeout(Some("0")), s(30));
        assert_eq!(txn_timeout(Some("soon")), s(30));
    }

    #[test]
    fn query_timeout_parse_defaults_and_overrides() {
        let s = std::time::Duration::from_secs;
        let d = s(75); // query_timeout()'s default
        // parse_timeout backs both EXTENDDB_QUERY_TIMEOUT and EXTENDDB_TXN_TIMEOUT.
        assert_eq!(parse_timeout(None, d, "EXTENDDB_QUERY_TIMEOUT"), s(75));
        assert_eq!(parse_timeout(Some(""), d, "EXTENDDB_QUERY_TIMEOUT"), s(75));
        assert_eq!(
            parse_timeout(Some("120"), d, "EXTENDDB_QUERY_TIMEOUT"),
            s(120)
        );
        assert_eq!(
            parse_timeout(Some("2m"), d, "EXTENDDB_QUERY_TIMEOUT"),
            s(120)
        );
        assert_eq!(
            parse_timeout(Some("1500ms"), d, "EXTENDDB_QUERY_TIMEOUT"),
            std::time::Duration::from_millis(1500)
        );
        assert_eq!(
            parse_timeout(Some("500ms"), d, "EXTENDDB_QUERY_TIMEOUT"),
            s(1),
            "floored at 1 s"
        );
        assert_eq!(
            parse_timeout(Some("1h"), d, "EXTENDDB_QUERY_TIMEOUT"),
            s(75),
            "unknown unit → default"
        );
        assert_eq!(
            parse_timeout(Some("99m"), d, "EXTENDDB_QUERY_TIMEOUT"),
            s(600),
            "capped at 10 min"
        );
        assert_eq!(parse_timeout(Some("0"), d, "EXTENDDB_QUERY_TIMEOUT"), s(75));
    }

    #[test]
    fn normalize_encryption_key_validates_format() {
        use base64::Engine as _;
        let b64 = base64::engine::general_purpose::STANDARD;
        // 32 bytes as base64 -> accepted, returned as-is.
        let key32 = b64.encode([7u8; 32]);
        assert_eq!(normalize_encryption_key(&key32), Some(key32.clone()));
        // 32 bytes as 64 hex chars -> accepted, normalized to base64.
        let hex = "ab".repeat(32);
        assert_eq!(
            normalize_encryption_key(&hex),
            Some(b64.encode([0xabu8; 32]))
        );
        // Wrong lengths and garbage -> rejected (a short/oversized key must not
        // silently become a weak cipher key).
        assert_eq!(normalize_encryption_key(&b64.encode([0u8; 16])), None);
        assert_eq!(normalize_encryption_key(&b64.encode([0u8; 64])), None);
        assert_eq!(normalize_encryption_key("not-a-key"), None);
        assert_eq!(normalize_encryption_key(""), None);
    }

    #[test]
    fn connect_timeout_defaults_and_overrides() {
        assert_eq!(connect_timeout(None).as_secs(), 30);
        assert_eq!(connect_timeout(Some("5")).as_secs(), 5);
        assert_eq!(connect_timeout(Some(" 90 ")).as_secs(), 90);
        assert_eq!(connect_timeout(Some("0")).as_secs(), 30);
        assert_eq!(connect_timeout(Some("soon")).as_secs(), 30);
    }

    #[test]
    fn malformed_key_stops_startup() {
        assert!(
            startup_key_check(Ok(None)).is_ok(),
            "no key: allowed to start (init/opt-in decide)"
        );
        assert!(startup_key_check(Ok(Some("k".into()))).is_ok());
        let err = startup_key_check(Err(
            "EXTENDDB_ENCRYPTION_KEY must be base64 of 32 bytes or 64 hex chars".into(),
        ))
        .unwrap_err();
        assert!(format!("{err:?}").contains("encryption key config"));
    }

    #[test]
    fn index_replica_clauses_render_by_count() {
        // 0 replicas (the default / single-node demo): no clause at all, so the DDL
        // is byte-identical to before this feature.
        assert_eq!(replica_frag(0), "");
        assert_eq!(replica_with(0), "");
        // N>0: the frag splices into an existing WITH {…}; the with-clause stands alone.
        assert_eq!(replica_frag(2), ", \"num_replica\": 2");
        assert_eq!(replica_with(2), " WITH {\"num_replica\": 2}");
        // A deferred GSI's WITH composes cleanly with the frag.
        assert_eq!(
            format!("WITH {{\"defer_build\": true{}}}", replica_frag(1)),
            "WITH {\"defer_build\": true, \"num_replica\": 1}"
        );
    }

    #[test]
    fn durability_spellings_map_exactly_or_refuse() {
        let m = |v: &str| durability_from(Some(v));
        assert_eq!(durability_from(None), Ok(Some(DurabilityLevel::MAJORITY)));
        for none in ["", "none", "OFF", "0", " none "] {
            assert_eq!(m(none), Ok(None), "{none:?}");
        }
        assert_eq!(m("majority"), Ok(Some(DurabilityLevel::MAJORITY)));
        // Couchbase's own spellings and the documented tokens.
        for v in [
            "persistToMajority",
            "persist_to_majority",
            "PERSIST-TO-MAJORITY",
            "persist",
        ] {
            assert_eq!(m(v), Ok(Some(DurabilityLevel::PERSIST_TO_MAJORITY)), "{v}");
        }
        for v in [
            "majorityAndPersistActive",
            "majority_and_persist_active",
            "majority_and_persist",
        ] {
            assert_eq!(
                m(v),
                Ok(Some(DurabilityLevel::MAJORITY_AND_PERSIST_ACTIVE)),
                "{v}"
            );
        }
        // A typo is refused, naming the knob — it used to run at majority.
        let err = m("majorty").unwrap_err();
        assert!(
            err.contains("EXTENDDB_DURABILITY") && err.contains("majorty"),
            "{err}"
        );
    }

    #[test]
    fn scan_consistency_and_flags_refuse_unknown_values() {
        // The removed setting is never an error: a value only produces a warning.
        assert_eq!(removed_scan_consistency_warning(None), None);
        assert_eq!(removed_scan_consistency_warning(Some("  ")), None);
        for v in ["eventual", "strong", "sometimes"] {
            let w = removed_scan_consistency_warning(Some(v)).unwrap();
            assert!(
                w.contains("EXTENDDB_SCAN_CONSISTENCY") && w.contains("ignored"),
                "{w}"
            );
        }
        let env = std::collections::HashMap::from([("EXTENDDB_SCAN_CONSISTENCY", "eventual")]);
        assert!(knobs_from(|n| env.get(n).map(|v| v.to_string())).is_ok());
        for (v, want) in [
            ("1", true),
            ("true", true),
            ("YES", true),
            ("on", true),
            ("0", false),
            ("", false),
            ("off", false),
        ] {
            assert_eq!(env_flag_from("K", Some(v)), Ok(want), "{v}");
        }
        assert_eq!(env_flag_from("K", None), Ok(false));
        assert!(
            env_flag_from("EXTENDDB_QUERY_TLS_INSECURE", Some("2"))
                .unwrap_err()
                .contains("EXTENDDB_QUERY_TLS_INSECURE")
        );
        // Isolation is matched exactly as CreateTable reads it.
        assert_eq!(isolation_from(None), Ok("shared"));
        assert_eq!(isolation_from(Some("collection")), Ok("collection"));
        assert_eq!(isolation_from(Some("scope")), Ok("scope"));
        for bad in ["Collection", "per-table", " scope"] {
            assert!(
                isolation_from(Some(bad))
                    .unwrap_err()
                    .contains("EXTENDDB_TABLE_ISOLATION"),
                "{bad:?}"
            );
        }
    }

    #[test]
    fn knobs_are_validated_together() {
        use std::collections::HashMap;
        let knobs = |pairs: &[(&str, &str)]| {
            let env: HashMap<String, String> = pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            knobs_from(move |n| env.get(n).cloned())
        };
        let k = knobs(&[]).unwrap();
        assert_eq!(
            (k.durability, k.isolation, k.tls_insecure),
            (Some(DurabilityLevel::MAJORITY), "shared", false)
        );
        assert_eq!(k.connect_timeout.as_secs(), 30);
        let k = knobs(&[
            ("EXTENDDB_DURABILITY", "none"),
            ("EXTENDDB_QUERY_TLS_INSECURE", "true"),
            ("EXTENDDB_CONNECT_TIMEOUT_SECS", "7"),
            ("EXTENDDB_INDEX_NUM_REPLICAS", "2"),
        ])
        .unwrap();
        assert_eq!(
            (k.durability, k.tls_insecure, k.connect_timeout.as_secs()),
            (None, true, 7)
        );
        // Every bad knob is named in one error.
        let err = knobs(&[
            ("EXTENDDB_DURABILITY", "majorty"),
            ("EXTENDDB_TABLE_ISOLATION", "Collection"),
            ("EXTENDDB_RATE_LIMIT_FAIL_OPEN", "maybe"),
            ("EXTENDDB_CONNECT_TIMEOUT_SECS", "soon"),
            ("EXTENDDB_INDEX_NUM_REPLICAS", "-1"),
            ("EXTENDDB_KV_DEADLINE", "soon"),
            ("EXTENDDB_STORAGE_EXIT_AFTER", "1"),
        ])
        .unwrap_err();
        for name in [
            "EXTENDDB_DURABILITY",
            "EXTENDDB_TABLE_ISOLATION",
            "EXTENDDB_RATE_LIMIT_FAIL_OPEN",
            "EXTENDDB_CONNECT_TIMEOUT_SECS",
            "EXTENDDB_INDEX_NUM_REPLICAS",
            "EXTENDDB_KV_DEADLINE",
            "EXTENDDB_STORAGE_EXIT_AFTER",
        ] {
            assert!(err.contains(name), "{name} missing from {err}");
        }
        // The plain-lease release switch is a registered boolean knob.
        assert!(knobs(&[(PLAIN_LEASE_RELEASE_ASYNC, "1")]).is_ok());
        let err = knobs(&[(PLAIN_LEASE_RELEASE_ASYNC, "maybe")]).unwrap_err();
        assert!(err.contains(PLAIN_LEASE_RELEASE_ASYNC), "{err}");
        // Account RBAC asked for without what it needs is an error, not a skip.
        let err = knobs(&[("EXTENDDB_PROVISION_ACCOUNT_RBAC", "true")]).unwrap_err();
        assert!(
            err.contains("EXTENDDB_RBAC_ADMIN") && err.contains("EXTENDDB_RBAC_MGMT_URL"),
            "{err}"
        );
        assert!(
            knobs(&[
                ("EXTENDDB_PROVISION_ACCOUNT_RBAC", "1"),
                ("EXTENDDB_RBAC_ADMIN", "adm:pw"),
                ("EXTENDDB_RBAC_MGMT_URL", "https://cb:18091")
            ])
            .is_ok()
        );
        // The index-replica count: 0 and empty (unset) are fine, words are not.
        assert!(knobs(&[("EXTENDDB_INDEX_NUM_REPLICAS", "0")]).is_ok());
        assert!(knobs(&[("EXTENDDB_INDEX_NUM_REPLICAS", " ")]).is_ok());
        assert!(
            knobs(&[("EXTENDDB_INDEX_NUM_REPLICAS", "two")])
                .unwrap_err()
                .contains("EXTENDDB_INDEX_NUM_REPLICAS")
        );
        // The DescribeTable count knobs (#246): in-range integers and unset are
        // fine; words, negatives and out-of-range values are refused by name.
        assert!(
            knobs(&[
                ("EXTENDDB_DESCRIBE_COUNT_BUDGET_MS", "0"),
                ("EXTENDDB_DESCRIBE_COUNT_TTL_SECS", "604800"),
                ("EXTENDDB_DESCRIBE_COUNT_QUERY_TIMEOUT_SECS", "600")
            ])
            .is_ok()
        );
        let err = knobs(&[
            ("EXTENDDB_DESCRIBE_COUNT_BUDGET_MS", "99999999"),
            ("EXTENDDB_DESCRIBE_COUNT_TTL_SECS", "-5"),
            ("EXTENDDB_DESCRIBE_COUNT_QUERY_TIMEOUT_SECS", "ten"),
        ])
        .unwrap_err();
        for name in [
            "EXTENDDB_DESCRIBE_COUNT_BUDGET_MS",
            "EXTENDDB_DESCRIBE_COUNT_TTL_SECS",
            "EXTENDDB_DESCRIBE_COUNT_QUERY_TIMEOUT_SECS",
        ] {
            assert!(err.contains(name), "{name} missing from {err}");
        }
        assert!(
            knobs(&[("EXTENDDB_DESCRIBE_COUNT_BUDGET_MS", "abc")])
                .unwrap_err()
                .contains("EXTENDDB_DESCRIBE_COUNT_BUDGET_MS")
        );
    }

    #[test]
    fn parse_url_keeps_options_and_decodes_credentials() {
        let u = parse_url("couchbase://app:pw@h1,h2/b1?network=external&kv_connect_timeout=5000")
            .unwrap();
        assert_eq!(
            u.endpoint,
            "couchbase://h1,h2?network=external&kv_connect_timeout=5000"
        );
        assert_eq!(u.bucket, "b1");
        let u = parse_url("couchbases://app:pw@h1?network=external").unwrap();
        assert_eq!(
            (u.endpoint.as_str(), u.bucket.as_str()),
            ("couchbases://h1?network=external", "extenddb")
        );
        assert_eq!(
            parse_url("couchbase://app:pw@h/b?").unwrap().endpoint,
            "couchbase://h"
        );
        // RFC 3986 escapes in the userinfo are decoded; a bare `%` stays literal.
        let u = parse_url("couchbase://a%40pp:p%40ss%3Aw%2F@h/b").unwrap();
        assert_eq!(
            (u.username.as_str(), u.password.as_str()),
            ("a@pp", "p@ss:w/")
        );
        assert_eq!(
            parse_url("couchbase://app:100%@h/b").unwrap().password,
            "100%"
        );
        // An unencoded `@` in the password: the credentials run to the last `@`.
        assert_eq!(
            parse_url("couchbase://app:p@ss@h/b").unwrap().password,
            "p@ss"
        );
        let err = parse_url("http://a:b@h/x").err().unwrap();
        assert!(format!("{err}").contains("couchbase://"), "{err}");
    }

    #[test]
    fn seed_hosts_cover_every_host_and_ipv6() {
        assert_eq!(
            seed_hosts("couchbase://h1,h2:11210,h3=http/b?x=1"),
            ["h1", "h2", "h3"]
        );
        assert_eq!(
            seed_hosts("couchbases://[fd00::1]:11207,[fd00::2]"),
            ["[fd00::1]", "[fd00::2]"]
        );
        assert_eq!(seed_hosts("couchbase://fd00::1"), ["[fd00::1]"]);
        assert_eq!(
            seed_hosts("couchbase://192.0.2.1,10.0.0.5?network=external"),
            ["192.0.2.1", "10.0.0.5"]
        );
        assert!(seed_hosts("couchbase://").is_empty());
    }

    #[test]
    fn node_services_honour_ports_alternate_addresses_and_ipv6() {
        let body = serde_json::json!({"nodesExt": [
            {"hostname": "10.0.0.1", "services": {"mgmt": 8091, "n1ql": 8093, "n1qlSSL": 18093},
             "alternateAddresses": {"external": {"hostname": "ext1.example", "ports": {"n1ql": 30093}}}},
            {"hostname": "fd00::2", "services": {"n1ql": 9093, "n1qlSSL": 19093}},
            {"services": {"n1ql": 8093}},
            {"hostname": "10.0.0.4", "services": {"kv": 11210}}
        ]});
        assert_eq!(
            node_services_query_urls(&body, "http", "seed", false),
            [
                "http://10.0.0.1:8093",
                "http://[fd00::2]:9093",
                "http://seed:8093"
            ]
        );
        assert_eq!(
            node_services_query_urls(&body, "http", "seed", true),
            [
                "http://ext1.example:30093",
                "http://[fd00::2]:9093",
                "http://seed:8093"
            ]
        );
        // TLS port; an external address without a remapped port keeps the node's.
        assert_eq!(
            node_services_query_urls(&body, "https", "s", true)[0],
            "https://ext1.example:18093"
        );
        assert!(node_services_query_urls(&serde_json::json!({}), "http", "s", false).is_empty());
        assert_eq!(
            live_query_endpoints([("http://a:8093/", true), ("http://b:8093", false)].into_iter()),
            ["http://a:8093"]
        );
    }

    #[test]
    fn the_rest_client_builds_over_tls_in_both_trust_modes() {
        // Building a TLS client picks the crypto provider; a build that cannot
        // (two providers in the process, none) panics or errors here, not at
        // the first transaction against a couchbases:// cluster.
        for insecure in [true, false] {
            let t = TlsTrust::from_env("couchbases://", insecure).unwrap();
            t.http(reqwest::Client::builder())
                .unwrap()
                .build()
                .unwrap_or_else(|e| panic!("insecure={insecure}: {e}"));
        }
    }

    #[test]
    fn ca_pem_loads_every_certificate_block() {
        use base64::Engine as _;
        let b64 = base64::engine::general_purpose::STANDARD;
        let pem = format!(
            "junk\n-----BEGIN CERTIFICATE-----\n{}\n{}\n-----END CERTIFICATE-----\n\
             -----BEGIN CERTIFICATE-----\n{}\n-----END CERTIFICATE-----\n",
            &b64.encode([1u8; 48])[..32],
            &b64.encode([1u8; 48])[32..],
            b64.encode([2u8; 3])
        );
        assert_eq!(
            load_ca_pem(&pem).unwrap(),
            vec![vec![1u8; 48], vec![2u8; 3]]
        );
        assert!(load_ca_pem("no pem here").unwrap_err().contains("no PEM"));
        assert!(load_ca_pem("-----BEGIN CERTIFICATE-----\n!!\n-----END CERTIFICATE-----").is_err());
        assert!(
            load_ca_pem("-----BEGIN CERTIFICATE-----\nAAAA\n")
                .unwrap_err()
                .contains("unterminated")
        );
        // TLS options reach the SDK only for couchbases:// (it refuses them otherwise).
        let t = TlsTrust {
            tls: false,
            insecure: true,
            ..Default::default()
        };
        assert!(t.sdk_options().is_none());
        let t = TlsTrust {
            tls: true,
            ..Default::default()
        };
        assert!(
            t.sdk_options().is_none(),
            "no CA, not insecure: the SDK defaults"
        );
        let t = TlsTrust {
            tls: true,
            ca: vec![vec![1, 2, 3]],
            ..Default::default()
        };
        assert!(t.sdk_options().is_some());
    }

    #[test]
    fn access_key_secrets_are_bound_to_account_and_principal() {
        use base64::Engine as _;
        let b64 = base64::engine::general_purpose::STANDARD;
        let (k, old) = (b64.encode([1u8; 32]), b64.encode([2u8; 32]));
        let aad = access_key_aad("AKIA1", "111", "alice");
        let ct = encrypt_secret("s3cret", &k, &aad).unwrap();
        let open = |ct: &[u8], acct: &str, who: &str, legacy: bool| {
            open_access_key_secret(ct, &k, None, "AKIA1", acct, who, legacy)
        };
        let ok = open(&ct, "111", "alice", false).unwrap();
        assert_eq!(
            (ok.secret.as_str(), ok.by_previous, ok.legacy),
            ("s3cret", false, false)
        );
        // Another account or principal (a ciphertext copied across documents) fails,
        // even with the legacy flag on.
        assert!(open(&ct, "222", "alice", false).is_err());
        assert!(open(&ct, "111", "bob", false).is_err());
        assert!(open(&ct, "222", "alice", true).is_err());
        // Legacy forms (id-only AAD, no AAD) open only with the flag.
        let id_only = encrypt_secret("s3cret", &k, "AKIA1").unwrap();
        assert!(open(&id_only, "111", "alice", false).is_err());
        let l = open(&id_only, "111", "alice", true).unwrap();
        assert_eq!((l.secret.as_str(), l.legacy), ("s3cret", true));
        // Rotation still works for the bound form.
        let under_old = encrypt_secret("s3cret", &old, &aad).unwrap();
        let r = open_access_key_secret(&under_old, &k, Some(&old), "AKIA1", "111", "alice", false)
            .unwrap();
        assert!(r.by_previous && !r.legacy);
        assert!(!std::hint::black_box(ALLOW_LEGACY_ACCESS_KEYS).is_empty());
        assert_eq!(env_flag_from(ALLOW_LEGACY_ACCESS_KEYS, None), Ok(false));
    }

    fn legacy_doc(form: &str, k: &str) -> serde_json::Value {
        use base64::Engine as _;
        let enc = |aad: &str| {
            base64::engine::general_purpose::STANDARD
                .encode(encrypt_secret("s3cret", k, aad).unwrap())
        };
        let base =
            serde_json::json!({"account_id": "111", "principal_name": "alice", "is_active": true});
        let mut d = base;
        match form {
            "bound" => d["secret_enc"] = enc(&access_key_aad("AKIA1", "111", "alice")).into(),
            "idonly" => d["secret_enc"] = enc("AKIA1").into(),
            "plain" => d["secret_key"] = "s3cret".into(),
            "other_account" => {
                d["secret_enc"] = enc(&access_key_aad("AKIA1", "222", "alice")).into()
            }
            _ => {}
        }
        d
    }

    #[test]
    fn access_key_secret_forms_are_classified() {
        use base64::Engine as _;
        let k = base64::engine::general_purpose::STANDARD.encode([1u8; 32]);
        use AccessKeySecretForm::*;
        let c = |f: &str| classify_access_key_secret(&legacy_doc(f, &k), "AKIA1", &k, None);
        assert_eq!(c("bound"), Bound);
        assert_eq!(c("idonly"), LegacyEncrypted);
        assert_eq!(c("plain"), LegacyPlaintext);
        // Bound to another account: opens in no mode, so it is never legacy.
        assert_eq!(c("other_account"), Unreadable);
        assert_eq!(c("none"), Empty);
    }

    #[test]
    fn startup_report_counts_legacy_keys_and_names_the_fix_without_ids() {
        let c = LegacyKeyCounts {
            bound: 3,
            legacy_encrypted: 2,
            legacy_plaintext: 1,
            unreadable: 0,
            empty: 0,
        };
        let (warn, m) = legacy_key_report(&c, false);
        assert!(warn);
        assert!(
            m.contains("3 legacy")
                && m.contains("2 encrypted id-only")
                && m.contains("1 plaintext"),
            "{m}"
        );
        assert!(
            m.contains("REFUSED")
                && m.contains("migrate --yes")
                && m.contains(ALLOW_LEGACY_ACCESS_KEYS),
            "{m}"
        );
        let (_, on) = legacy_key_report(&c, true);
        assert!(
            on.contains("still authenticate") && on.contains("remove the flag"),
            "{on}"
        );
        let (warn, clean) = legacy_key_report(
            &LegacyKeyCounts {
                bound: 5,
                ..Default::default()
            },
            false,
        );
        assert!(!warn && clean.contains("0 legacy"), "{clean}");
        let (warn, bad) = legacy_key_report(
            &LegacyKeyCounts {
                unreadable: 1,
                ..Default::default()
            },
            false,
        );
        assert!(warn && bad.contains("unreadable"), "{bad}");
    }

    #[test]
    fn sampled_key_check_tolerates_a_stale_secret_but_not_a_wrong_key() {
        use base64::Engine as _;
        let b64 = base64::engine::general_purpose::STANDARD;
        let (a, b, c) = (
            b64.encode([1u8; 32]),
            b64.encode([2u8; 32]),
            b64.encode([3u8; 32]),
        );
        let under = |k: &str, id: &str| {
            (
                id.to_string(),
                id.to_string(),
                encrypt_secret("s", k, id).unwrap(),
            )
        };
        let mixed = vec![under(&c, "AKIASTALE"), under(&a, "AKIAGOOD")];
        assert!(
            matches!(sampled_key_status(&mixed, &a, None), Ok(KeyStatus::Current(e)) if e.contains("AKIAGOOD"))
        );
        assert!(matches!(
            sampled_key_status(&mixed, &b, Some(&a)),
            Ok(KeyStatus::Previous(_))
        ));
        match sampled_key_status(&mixed, &b, None) {
            Err(KeyError::Mismatch(m)) => assert!(m.contains("none of 2"), "{m}"),
            other => panic!("{other:?}"),
        }
        assert_eq!(sampled_key_status(&[], &a, None), Ok(KeyStatus::Unverified));
    }

    #[test]
    fn deployment_check_names_the_bucket() {
        let m = deployment_problem("qe_absent", "app", &[]).unwrap();
        assert!(m.contains("bucket `qe_absent` does not exist"), "{m}");
        let m = deployment_problem("b", "app", &["_default", "_system"]).unwrap();
        assert!(
            m.contains("`catalog`") && m.contains("`data`") && m.contains("init"),
            "{m}"
        );
        assert_eq!(
            deployment_problem("b", "app", &["_default", "catalog", "data"]),
            None
        );
    }

    #[test]
    fn bucket_preflight_flags_unsafe_settings() {
        use serde_json::json;
        let nodes = |n: usize| json!(vec![json!({"services": ["kv"]}); n]);
        // The QE rig: magma, 1 replica, 3 data nodes, majority — clean.
        let rig = json!({"bucketType": "membase", "replicaNumber": 1, "maxTTL": 0,
                         "evictionPolicy": "fullEviction", "durabilityMinLevel": "none", "nodes": nodes(3)});
        let scopes = json!({"scopes": [{"name": "data", "collections": [{"name": "items", "maxTTL": 0}]},
                                       {"name": "_system", "collections": [{"name": "_mobile", "maxTTL": 60}]}]});
        assert!(
            bucket_problems(
                &rig,
                Some(&scopes),
                Some(&json!({"deferBuild": false})),
                Some("majority")
            )
            .is_empty()
        );

        let p =
            |b: serde_json::Value, d: Option<&str>| bucket_problems(&b, None, None, d).join(" | ");
        assert!(p(json!({"maxTTL": 40, "nodes": nodes(1)}), None).contains("maxTTL=40"));
        assert!(
            p(
                json!({"bucketType": "ephemeral", "evictionPolicy": "nruEviction"}),
                None
            )
            .contains("evict")
        );
        assert!(
            p(
                json!({"bucketType": "ephemeral", "evictionPolicy": "noEviction"}),
                None
            )
            .is_empty()
        );
        assert!(
            p(
                json!({"bucketType": "ephemeral", "evictionPolicy": "noEviction"}),
                Some("persistToMajority")
            )
            .contains("ephemeral")
        );
        assert!(
            p(
                json!({"durabilityImpossibleFallback": "fallbackToActiveAck"}),
                None
            )
            .contains("fallbackToActiveAck")
        );
        assert!(p(json!({"durabilityImpossibleFallback": "disabled"}), None).is_empty());
        // One replica on one data node: majority (2 of 2) is impossible.
        let one = json!({"replicaNumber": 1, "durabilityMinLevel": "majority", "nodes": nodes(1)});
        let out = p(one.clone(), None);
        assert!(
            out.contains("durabilityMinLevel=majority cannot be met"),
            "{out}"
        );
        assert!(p(one, Some("majority")).contains("EXTENDDB_DURABILITY=majority cannot be met"));
        assert!(
            p(json!({"replicaNumber": 1, "nodes": nodes(1)}), None).is_empty(),
            "durability off: fine"
        );
        assert!(
            p(
                json!({"replicaNumber": 0, "nodes": nodes(1)}),
                Some("majority")
            )
            .is_empty()
        );
        assert!(
            p(
                json!({"replicaNumber": 2, "nodes": nodes(2)}),
                Some("majority")
            )
            .is_empty()
        );
        // Three replicas: no durable write is possible, whatever the node count.
        assert!(
            p(
                json!({"replicaNumber": 3, "nodes": nodes(4)}),
                Some("majority")
            )
            .contains("up to two replicas")
        );
        assert!(
            p(json!({"replicaNumber": 3, "nodes": nodes(4)}), None).contains("up to two replicas")
        );
        // Collection maxTTL anywhere outside _system; cluster-wide deferred builds.
        let ttl =
            json!({"scopes": [{"name": "data", "collections": [{"name": "items", "maxTTL": 15}]}]});
        assert!(
            bucket_problems(&rig, Some(&ttl), None, None)
                .join("")
                .contains("`data`.`items` maxTTL=15")
        );
        assert!(
            bucket_problems(&rig, None, Some(&json!({"deferBuild": true})), None)
                .join("")
                .contains("deferBuild")
        );
    }
}

#[cfg(test)]
mod kv_failure_class_tests {
    use super::kv_kind_is_retryable;
    use couchbase::error::ErrorKind as K;

    /// E5: a KV failure that says "try again" (server temporary failure, a
    /// durable write that cannot be placed or is still in progress) is a retryable
    /// 503 for the client, not a 500 InternalServerError.
    #[test]
    fn temporary_and_durability_failures_are_retryable() {
        for k in [
            K::TemporaryFailure,
            K::DurabilityImpossible,
            K::DurabilityWriteInProgress,
            K::DurableWriteRecommitInProgress,
            K::DocumentLocked,
        ] {
            assert!(kv_kind_is_retryable(&k), "{k:?}");
        }
    }

    #[test]
    fn answers_and_unknown_outcomes_are_not_made_retryable() {
        for k in [
            K::CasMismatch,
            K::DocumentNotFound,
            K::DocumentExists,
            K::AuthenticationFailure,
            K::DurabilityAmbiguous,
            K::ServerTimeout,
        ] {
            assert!(!kv_kind_is_retryable(&k), "{k:?}");
        }
    }
}

#[cfg(test)]
mod review_v3_conn_pins {
    /// The body of the first `fn` whose signature contains `sig`, up to the next `\n    pub async fn `.
    fn body<'a>(src: &'a str, sig: &str) -> &'a str {
        let i = src.find(sig).unwrap_or_else(|| panic!("{sig} not found"));
        let rest = &src[i + sig.len()..];
        let end = rest
            .find("\n    pub async fn ")
            .or_else(|| rest.find("\n    async fn "))
            .unwrap_or(rest.len());
        &src[i..i + sig.len() + end]
    }

    /// E5 (independent review v3): every KV write that can answer "try again" maps it
    /// to a retryable error, including the plain upsert and the counter.
    #[test]
    fn kv_upsert_and_kv_increment_map_failures_with_kv_failure() {
        let src = include_str!("conn.rs");
        let prod = &src[..src.find("#[cfg(test)]\nmod review_v3_conn_pins").unwrap()];
        let up = body(prod, "pub async fn kv_upsert(");
        assert!(up.contains("_ => kv_failure(&e)"), "{up}");
        let inc = body(prod, "pub async fn kv_increment(");
        assert!(inc.contains("kv_failure(&e)"), "{inc}");
        assert!(
            !inc.contains("StorageError::Internal(e.to_string())"),
            "{inc}"
        );
    }

    /// D-SQL (review v3): a single-key catalog delete (access keys, groups, roles,
    /// settings, tombstones) carries the configured durability.
    #[test]
    fn a_single_key_delete_is_durable() {
        let src = include_str!("conn.rs");
        let prod = &src[..src.find("#[cfg(test)]\nmod review_v3_conn_pins").unwrap()];
        let d = body(prod, "pub async fn delete(&self");
        assert!(d.contains("self.exec_durable("), "{d}");
        assert!(!d.contains("self.exec("), "{d}");
    }
}

#[cfg(test)]
mod wedge_wiring_tests {
    /// The pieces of the wedge detection are connected: every KV call feeds the
    /// liveness record, the watchdog treats a wedge as a failed round only when the
    /// probes say Up, and a successful rebuild clears the record.
    #[test]
    fn the_wedge_detection_is_wired_into_kv_calls_and_the_watchdog() {
        let src = include_str!("conn.rs");
        let prod = &src[..src.find("#[cfg(test)]\nmod wedge_wiring_tests").unwrap()];
        let squeeze = |from: &str, to: &str| -> String {
            let a = prod.find(from).unwrap_or_else(|| panic!("{from}"));
            let b = prod[a..].find(to).unwrap_or_else(|| panic!("{to}")) + a;
            prod[a..b].split_whitespace().collect()
        };
        let kv = squeeze(
            "    async fn kv_within<",
            "\n    /// The configured KV deadline",
        );
        assert!(kv.contains("kv_liveness_note(out.is_ok())"), "{kv}");
        let wd = squeeze(
            "    pub async fn run_watchdog(",
            "    /// `bucket`.`catalog`.`collection`",
        );
        assert!(
            wd.contains("verdict_of(&probe)==KvVerdict::Up&&kv_liveness_wedged()"),
            "{wd}"
        );
        assert!(wd.contains("round_ok=false"), "{wd}");
        assert!(wd.contains("kv_liveness_reset()"), "{wd}");
    }
}
