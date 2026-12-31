// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The reindex reconciler — keeps the engine-maintained `_xdb` derived index
//! columns consistent after an **out-of-band** write, across every table
//! placement (shared `data.items`, collection-per-table `data.t_<tid>`, and
//! scope-per-account `acct_<id>.t_<tid>`).
//!
//! ExtendDB owns the derived index fields (`_xdb.pk/sk`, the GSI keys
//! `_xdb._g<slot>pk/sk`, the vector arrays `_xdb._v<i>`) and recomputes them on
//! every write it performs. A write that bypasses the DynamoDB API — a Couchbase
//! Mobile / Sync Gateway edit, a sub-document mutation, another SDK's KV upsert —
//! reaches Couchbase in one of two shapes, and the reconciler repairs both:
//!
//! * an **edit** to an existing item (`_xdb.tid` still present) changes the
//!   top-level attributes but not the derived fields, so the GSIs silently
//!   diverge and `Query` returns stale rows — rebuild them; and
//! * a **net-new** foreign document (no `_xdb` at all) that lands in a table's own
//!   collection, whose name (`t_<tid>`) identifies the table — **adopt** it by
//!   inferring the item from its native JSON and attaching the full `_xdb`
//!   machinery, so the DynamoDB API can see it. (A net-new doc in the *shared*
//!   collection has no per-table signal, so it cannot be adopted.)
//!
//! The fix keeps a single source of truth for the key encoding (the Rust
//! [`crate::item`] encoder) and drives it from a Couchbase-native trigger:
//!
//! ```text
//!   out-of-band edit ─▶ Couchbase Eventing (OnUpdate on the items collection)
//!                          │ writes the doc key into
//!                          ▼
//!                   data.reindex_queue   (dedup: one entry per doc key)
//!                          │ drained by
//!                          ▼
//!            this reconciler (leader-elected background worker)
//!                          │ recompute _xdb.* exactly as the write path does
//!                          ▼
//!                   CAS write-back ─▶ GSIs correct again
//! ```
//!
//! Recomputing reuses [`crate::item::item_to_document`] + [`CouchbaseEngine::attach_derived`]
//! — the identical sequence the write path runs — so there is no second encoder
//! to keep in step (in particular no re-implementation of the order-preserving
//! number encoding, which is why an Eventing function that rebuilt the fields in
//! JavaScript was rejected). The reconcile is asynchronous, which matches the
//! contract: DynamoDB GSIs are themselves eventually consistent.
//!
//! **Why a queue collection and not a callback endpoint:** the backend exposes
//! only the DynamoDB API (no side channel for Couchbase to call back into), so a
//! queue the existing leader-lease worker drains avoids adding a server dependency
//! and reuses the [`crate::ttl_worker`] pattern for the same event-driven latency.
//! The queue entry's value records the source `scope`/`collection` so the worker
//! reads each changed doc from the collection it actually lives in.

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::time::Duration;

use extenddb_core::types::TableKeyInfo;
use extenddb_storage::TableEngine; // brings `table_key_info` into scope
use extenddb_storage::error::StorageError;
use extenddb_storage::hooks::{CancellationToken, sleep_or_shutdown};
use serde_json::Value;

use crate::conn::DATA_SCOPE;
use crate::engine::{CouchbaseEngine, SHARED_ITEMS};
use crate::item as cbitem;
use crate::leader::LeaderLease;

/// The collection Eventing writes doc keys into and this worker drains.
pub(crate) const REINDEX_QUEUE: &str = "reindex_queue";

/// How often the reconciler drains the queue when it holds the lease. Two
/// seconds keeps post-edit staleness to a few seconds end-to-end (Eventing fire
/// + one drain), well inside DynamoDB's own GSI-propagation expectations.
const INTERVAL: Duration = Duration::from_secs(2);

/// Doc keys drained per query page. A drain keeps paging until the queue is
/// empty, so this only bounds one round-trip's work.
const BATCH: usize = 200;

/// Hard deadline on the single KV read that fetches a queued document. The
/// Couchbase SDK retries an unknown scope/collection by refreshing its config —
/// which, for a *dropped* collection, never resolves, so the read would otherwise
/// retry without a deadline and wedge the whole drain (and freeze the lease). A
/// read that blows this deadline means the entry is unroutable and is dropped.
const REINDEX_READ_TIMEOUT: Duration = Duration::from_secs(5);

/// Resolve the placement carried by a queue entry, defaulting an empty or missing
/// scope/collection to the shared `data.items`. The Eventing trigger can emit an
/// empty keyspace (`scope:""`) when it processes a mutation after its collection
/// is gone; routing such an entry to the shared collection means the read below
/// simply finds nothing and the entry is dequeued, instead of a KV op against an
/// empty scope that the SDK cannot route.
fn resolve_placement<'a>(scope: &'a str, collection: &'a str) -> (&'a str, &'a str) {
    let scope = if scope.is_empty() { DATA_SCOPE } else { scope };
    let collection = if collection.is_empty() {
        SHARED_ITEMS
    } else {
        collection
    };
    (scope, collection)
}

/// What happened to one queued document.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    /// An existing item's derived fields were stale; rebuilt and written back.
    Repaired,
    /// A foreign, net-new document (no `_xdb`) in a table's own collection was
    /// given the full `_xdb` machinery so the DynamoDB API can now see it.
    Adopted,
    /// Already consistent (an ExtendDB write, or an already-reconciled edit).
    Consistent,
    /// The document is gone, not ours, or its table was dropped — nothing to do.
    Nothing,
    /// A key attribute was edited out of band, so the document now belongs at a
    /// different Couchbase key. An in-place replace can't fix identity; skipped.
    KeyDrift,
    /// A foreign doc eligible for adoption is not at the ExtendDB canonical key,
    /// so adopting it in place would be GetItem-inconsistent (and moving it would
    /// break Mobile sync). Left in place and logged.
    ForeignKeyMismatch,
    /// Lost a CAS race with a concurrent writer — leave it queued for retry.
    CasLost,
    /// The entry points at a scope/collection that can't be read (it timed out —
    /// a since-dropped collection the SDK retries forever). Dropped from the queue
    /// so it can't wedge the drain; a real future edit re-enqueues it.
    Unroutable,
}

/// Rebuild the canonical stored document for `item` under `key_info`, exactly as
/// the write path does, and report whether it differs from `current`.
///
/// Returns `(recomputed_key_suffix, canonical_doc, changed)`. Rebuilding from
/// the recovered item (rather than patching `_xdb` in place) is what makes this
/// correct when a GSI key attribute was **removed** out of band: the fresh
/// document simply has no derived field for the missing attribute, so the stale
/// one disappears.
fn recompute(
    current: &Value,
    item: &extenddb_core::types::Item,
    key_info: &TableKeyInfo,
) -> Result<(String, Value, bool), StorageError> {
    let (k, mut doc) = cbitem::item_to_document(
        item,
        &key_info.key_schema,
        &CouchbaseEngine::attr_types(key_info),
    )
    .map_err(|e| StorageError::Internal(e.to_string()))?;
    CouchbaseEngine::attach_derived(&mut doc, key_info, item);
    let changed = &doc != current;
    Ok((k, doc, changed))
}

/// True for documents that are not ExtendDB items and must never be reconciled:
/// Couchbase Sync Gateway keeps its metadata and old revisions in the same
/// collection under keys like `_sync:rev:…` / `_sync:…`, and each edit creates
/// more of them. Our own item keys are always `<hex-tid>#…` (see `doc_key`), so
/// they never begin with `_`; a leading `_` is a reliable "not ours" signal.
/// These get dropped from the queue rather than read (their bodies often aren't
/// JSON, which would otherwise fail to decode and loop forever).
fn is_internal_key(key: &str) -> bool {
    key.starts_with('_')
}

/// Table ids are stable hex identifiers; reject anything else before it reaches
/// a N1QL literal.
fn valid_tid(tid: &str) -> bool {
    !tid.is_empty() && tid.len() <= 64 && tid.bytes().all(|b| b.is_ascii_alphanumeric())
}

/// A table's own collection is named `t_<tid>` (Tier 2/3 isolation), so the
/// suffix names the table a foreign document in that collection belongs to. The
/// shared `items` collection (and anything else) carries no per-table signal, so
/// a net-new doc there cannot be adopted — that is the shared-mode degrade.
fn adopt_tid_from_collection(collection: &str) -> Option<&str> {
    collection.strip_prefix("t_").filter(|tid| valid_tid(tid))
}

/// `arn:aws:dynamodb:<region>:<account>:table/<name>` → `<account>`.
fn account_from_arn(arn: &str) -> Option<&str> {
    arn.split(':').nth(4).filter(|a| !a.is_empty())
}

/// Resolve a document's `_xdb.tid` back to its table's `(account, name)`. The
/// mapping never changes for a table id, so a drain may cache it; the key
/// metadata itself (GSI set) must be re-read per document.
async fn table_for_tid(
    engine: &CouchbaseEngine,
    tid: &str,
) -> Result<Option<(String, String)>, StorageError> {
    if !valid_tid(tid) {
        return Ok(None);
    }
    let stmt = format!(
        "SELECT RAW {{\"name\": t.TableName, \"arn\": t.TableArn}} \
         FROM {} t WHERE t.TableId = \"{}\" LIMIT 1",
        engine.conn.catalog("tables"),
        tid
    );
    let rows = engine.conn.rows_consistent(&stmt).await?;
    let Some(row) = rows.first() else {
        return Ok(None);
    };
    let (Some(name), Some(arn)) = (
        row.get("name").and_then(Value::as_str),
        row.get("arn").and_then(Value::as_str),
    ) else {
        return Ok(None);
    };
    let Some(account) = account_from_arn(arn) else {
        return Ok(None);
    };
    Ok(Some((account.to_string(), name.to_string())))
}

/// Reconcile one document by its Couchbase key, in the `scope`.`collection` it
/// lives in (recorded by the collection-aware Eventing function; legacy entries
/// default to the shared `data.items`). Two repair modes:
///
/// * **Edit** — the doc is an ExtendDB item (`_xdb.tid` present) whose top-level
///   attributes were changed out of band, so its derived `_xdb.*` fields are
///   stale. Rebuild them with the real encoder and write back.
/// * **Adopt** — the doc is a foreign, net-new write (no `_xdb`) that landed in a
///   table's own collection (`t_<tid>`), so the collection names the table. Infer
///   the item from its native JSON, attach the full `_xdb` machinery, and write it
///   back so the DynamoDB API can see it.
///
/// Either way, the repair happens in place only when the doc already sits at the
/// ExtendDB canonical key (`<tid>#<k>`): moving a row to a different key would
/// break a Mobile replicator that tracks it by id, and leaving it at a foreign
/// key would make GetItem (which computes the canonical key) disagree with
/// Query/Scan — so a mismatch is logged and left, never half-applied. A no-`_xdb`
/// doc in the shared `items` collection carries no table signal and is skipped
/// (the graceful degrade for shared mode).
async fn reindex_one(
    engine: &CouchbaseEngine,
    doc_key: &str,
    scope: &str,
    collection: &str,
    cache: &mut HashMap<String, Option<(String, String)>>,
) -> Result<Outcome, StorageError> {
    if is_internal_key(doc_key) {
        return Ok(Outcome::Nothing); // Sync Gateway / other internal doc, not ours
    }
    // A decode-tolerant read, under a hard deadline: a document that exists but
    // isn't our JSON (a foreign doc that slipped into the queue) comes back as
    // `Some((None, _))` so we DROP it here. A dropped scope/collection reads as
    // absent (mapped in `kv_get_cas_opt`); but the SDK can also retry an unknown
    // collection *without returning* while it refreshes config, so the timeout is
    // the backstop — on it, the entry is unroutable and is dropped, never retried.
    let read = tokio::time::timeout(
        REINDEX_READ_TIMEOUT,
        engine.conn.kv_get_cas_opt(scope, collection, doc_key),
    )
    .await;
    let Some((maybe_doc, cas)) = (match read {
        Ok(r) => r?,
        Err(_elapsed) => {
            tracing::warn!(
                doc_key,
                scope,
                collection,
                "reindex: read exceeded {}s (dropped/unknown collection?); dropping entry",
                REINDEX_READ_TIMEOUT.as_secs()
            );
            return Ok(Outcome::Unroutable);
        }
    }) else {
        return Ok(Outcome::Nothing); // deleted / collection gone before we got to it
    };
    let Some(doc) = maybe_doc else {
        return Ok(Outcome::Nothing); // exists but undecodable → not an item, drop
    };

    // `_xdb.tid` present ⇒ an ExtendDB item (reconcile an edit); absent ⇒ a
    // foreign doc (a candidate for adoption, if the collection names a table).
    let existing_tid = doc
        .get(cbitem::F_XDB)
        .and_then(|x| x.get(cbitem::XK_TID))
        .and_then(Value::as_str);

    let (tid, item, adopting) = match existing_tid {
        Some(tid) => {
            // Tolerant decode (#102): a body that contradicts its sidecar is
            // re-inferred to its JSON shape rather than dropped; only a truly
            // unreadable body (which a retry won't fix) is dropped.
            let item = match cbitem::document_to_item_lenient(&doc) {
                Ok(i) => i,
                Err(e) => {
                    tracing::warn!(
                        doc_key,
                        "reindex: undecodable item body, dropping from queue: {e}"
                    );
                    return Ok(Outcome::Nothing);
                }
            };
            (tid.to_string(), item, false)
        }
        None => {
            let Some(tid) = adopt_tid_from_collection(collection) else {
                return Ok(Outcome::Nothing); // no table signal (shared mode) → cannot adopt
            };
            // Infer the item from the foreign doc's native JSON: give the format-3
            // reader an empty `_xdb` so it reads every top-level field as an
            // attribute, inferring each type (a foreign writer carries no type
            // sidecar; sets/binary degrade to their JSON form, which is all a
            // native writer could express anyway).
            let mut inferred = doc.clone();
            if let Some(o) = inferred.as_object_mut() {
                o.insert(cbitem::F_XDB.to_string(), Value::Object(Default::default()));
            }
            let item = match cbitem::document_to_item_lenient(&inferred) {
                Ok(i) => i,
                Err(e) => {
                    tracing::warn!(
                        doc_key,
                        collection,
                        "reindex(adopt): foreign doc is not a usable item, skipping: {e}"
                    );
                    return Ok(Outcome::Nothing);
                }
            };
            (tid.to_string(), item, true)
        }
    };

    // Count this rewrite as in flight BEFORE the key info is read, so the GSI
    // backfill fence waits for a rewrite built from a pre-publish key info. The
    // key info is read fresh for every document (a strong KV get of the catalog
    // row): a drain-long cache would drop a new index's columns.
    let _inflight = engine.inflight_guard(&tid);
    let named = match cache.entry(tid.clone()) {
        Entry::Occupied(e) => e.get().clone(),
        Entry::Vacant(e) => e.insert(table_for_tid(engine, &tid).await?).clone(),
    };
    let Some((account, name)) = named else {
        return Ok(Outcome::Nothing); // table dropped / unknown tid
    };
    let key_info = match engine.table_key_info(&account, &name).await {
        Ok(k) if k.table_id == tid => k,
        Ok(_) | Err(StorageError::TableNotFound(_)) => return Ok(Outcome::Nothing), // dropped or re-created
        Err(e) => return Err(e),
    };

    // Rebuild the canonical stored document exactly as the write path does. For an
    // adoption a missing key attribute surfaces here (the foreign doc can't be
    // keyed into this table) — skip rather than loop.
    let (k, canonical, changed) = match recompute(&doc, &item, &key_info) {
        Ok(x) => x,
        Err(e) => {
            let what = if adopting { "adopt" } else { "rebuild" };
            tracing::warn!(
                doc_key,
                "reindex({what}): cannot build canonical document, skipping: {e}"
            );
            return Ok(Outcome::Nothing);
        }
    };

    // Use the same key derivation reads use — including the SHA-256 hashing past
    // the raw-length limit — so a long (241–246B) key is compared and written at
    // the hashed key, not a raw one that reads would never find.
    let canonical_key = CouchbaseEngine::full_doc_key(&key_info.table_id, &k);
    if canonical_key != doc_key {
        // Not at the key ExtendDB would use. For an edit: a key attribute changed
        // out of band (identity moved). For an adoption: the foreign writer chose
        // its own id. An in-place replace can't make GetItem consistent, and moving
        // the row would break Mobile sync — so flag it rather than half-repair.
        tracing::warn!(
            doc_key,
            canonical_key,
            adopting,
            "reindex: document is not at its ExtendDB canonical key; left unreconciled"
        );
        return Ok(if adopting {
            Outcome::ForeignKeyMismatch
        } else {
            Outcome::KeyDrift
        });
    }
    if !changed {
        return Ok(Outcome::Consistent);
    }
    // A reconciler rewrite is a plain write: it takes the item's lease so it
    // never meets a transaction at the document, and counts as in flight for
    // the GSI backfill fence. A `committing` lease is taken over and the item
    // rewritten in a transaction. An item it cannot lease (a `transact_write`,
    // or a `plain`/`transact_get` lease that outlasts the wait) is skipped and logged: it stays queued, like a lost CAS.
    fault_point!("before_reconciler_write");
    let placement = crate::engine::Placement {
        scope: scope.to_string(),
        collection: collection.to_string(),
    };
    let Some(lease) = engine
        .take_plain_lease_for_rewrite(&placement, doc_key)
        .await?
    else {
        return Ok(Outcome::CasLost);
    };
    let wrote = engine
        .under_plain_lease(
            &lease,
            engine.replace_at_cas(&lease, &placement, doc_key, &canonical, cas),
        )
        .await;
    engine.release_plain_lease(&lease).await;
    if wrote? {
        Ok(if adopting {
            Outcome::Adopted
        } else {
            Outcome::Repaired
        })
    } else {
        Ok(Outcome::CasLost)
    }
}

/// Drain the whole queue once (paging in `BATCH`-sized rounds). The `lease` is
/// renewed between pages so a large backlog can't let the lease expire mid-drain
/// (which would otherwise let a peer start a second drain); if the lease is lost,
/// the drain stops and the new leader takes over.
async fn drain_once(engine: &CouchbaseEngine, lease: &LeaderLease) -> Result<u64, StorageError> {
    let mut cache: HashMap<String, Option<(String, String)>> = HashMap::new();
    // Collections found unroutable (dropped) during this drain. The first entry for
    // a dropped collection pays the read timeout; the rest of its entries — a whole
    // DeleteTable's worth can land in the queue around the drop — skip the futile,
    // timeout-bound read entirely. Bounds the cost to ~one timeout PER dropped
    // collection instead of per entry (the 36.6s-for-7-entries case → ~one timeout).
    let mut dead: std::collections::HashSet<(String, String)> = std::collections::HashSet::new();
    let mut repaired = 0u64;
    loop {
        let stmt = format!(
            "SELECT RAW META(q).id FROM {} q LIMIT {BATCH}",
            engine.conn.data(REINDEX_QUEUE)
        );
        let ids = engine.conn.rows(&stmt).await?;
        if ids.is_empty() {
            break;
        }
        let n = ids.len();
        for id in &ids {
            let Some(key) = id.as_str() else { continue };
            // Capture the queue entry's value + CAS: the value records where the
            // changed doc lives (scope/collection), set by the collection-aware
            // Eventing function; the CAS stops us dequeuing an edit that was
            // re-enqueued while we were reindexing.
            let Some((qval, qcas)) = engine
                .conn
                .kv_get_cas(DATA_SCOPE, REINDEX_QUEUE, key)
                .await?
            else {
                continue; // already drained by someone else
            };
            // Where the changed doc lives. A missing key defaults to the shared
            // `data.items` (legacy entries); an *empty* one (the trigger's fallback
            // when the keyspace is gone) is normalised the same way.
            let (scope, collection) = resolve_placement(
                qval.get("scope")
                    .and_then(Value::as_str)
                    .unwrap_or(DATA_SCOPE),
                qval.get("collection")
                    .and_then(Value::as_str)
                    .unwrap_or(SHARED_ITEMS),
            );
            let place = (scope.to_string(), collection.to_string());
            // Skip the read for a collection already seen unroutable this drain —
            // its entries are all dead; dequeue them at memory speed, not 5s each.
            let outcome = if dead.contains(&place) {
                Ok(Outcome::Unroutable)
            } else {
                reindex_one(engine, key, scope, collection, &mut cache).await
            };
            match outcome {
                Ok(outcome) => {
                    if matches!(outcome, Outcome::Repaired | Outcome::Adopted) {
                        repaired += 1;
                    }
                    if outcome == Outcome::CasLost {
                        // Leave it queued; the concurrent writer's own Eventing
                        // fire will also have re-enqueued it.
                        continue;
                    }
                    if outcome == Outcome::Unroutable {
                        // Remember the dropped collection so its remaining entries
                        // don't each re-incur the read timeout.
                        dead.insert(place);
                    }
                    // Dequeue only if nothing re-enqueued it since we read it.
                    let _ = engine
                        .conn
                        .kv_remove_cas(DATA_SCOPE, REINDEX_QUEUE, key, qcas)
                        .await;
                }
                Err(e) => {
                    tracing::warn!(doc_key = key, "reindex: {e}; leaving queued");
                }
            }
        }
        if n < BATCH {
            break;
        }
        // More pages to go: renew the lease so a big backlog can't let it lapse
        // mid-drain. If it was taken over, stop and let the new leader continue.
        if !lease.try_acquire().await {
            tracing::info!("reindex reconciler: lease lost mid-drain; yielding");
            break;
        }
    }
    Ok(repaired)
}

/// Best-effort ensure the queue collection and its primary index exist. A fresh
/// init already lists `reindex_queue` in `DATA_COLLECTIONS`; deployments created
/// before this feature predate it, and `pending_data_migrations` reports nothing,
/// so the worker self-provisions (mirroring [`LeaderLease::ensure_collection`]).
/// Errors, "already exists" included, are ignored — the drain retries anyway.
async fn ensure_queue_collection(engine: &CouchbaseEngine) {
    let bucket = engine.conn.bucket_name();
    let _ = engine
        .conn
        .exec(&format!(
            "CREATE COLLECTION `{bucket}`.`{DATA_SCOPE}`.`{REINDEX_QUEUE}`"
        ))
        .await;
    let _ = engine
        .conn
        .exec(&format!(
            "CREATE PRIMARY INDEX ON `{bucket}`.`{DATA_SCOPE}`.`{REINDEX_QUEUE}`{}",
            crate::conn::index_replica_with()
        ))
        .await;
}

/// The reconciler loop. One instance of a fleet holds the lease at a time; the
/// CAS write-backs are idempotent, so a brief double-leader window stays correct.
pub(crate) async fn reindex_worker(engine: Arc<CouchbaseEngine>, shutdown: CancellationToken) {
    ensure_queue_collection(&engine).await;
    let lease = LeaderLease::new(engine.conn.clone(), "reindex-reconciler");
    lease.ensure_collection().await;
    tracing::info!(node = %lease.node_id(), "reindex reconciler: contending for the lease");

    while sleep_or_shutdown(&shutdown, INTERVAL).await {
        if !lease.try_acquire().await {
            continue;
        }
        match drain_once(&engine, &lease).await {
            Ok(n) if n > 0 => {
                tracing::info!(repaired = n, "reindex reconciler: repaired stale indexes")
            }
            Ok(_) => {}
            Err(e) => tracing::warn!("reindex reconciler: drain failed: {e}"),
        }
    }
    // Graceful shutdown: release the lease so a surviving instance picks up the
    // reconciler on its next cycle instead of waiting out LEASE_TTL_SECS (mirrors
    // the TTL sweeper). Harmless if we never held it — release is a no-op then.
    lease.release().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn account_parsed_from_table_arn() {
        assert_eq!(
            account_from_arn("arn:aws:dynamodb:us-east-1:123456789012:table/Orders"),
            Some("123456789012")
        );
        assert_eq!(account_from_arn("not-an-arn"), None);
    }

    #[test]
    fn tid_guard_rejects_injection() {
        assert!(valid_tid("b4ef8ecbaa46a4cd"));
        assert!(!valid_tid("x\" OR \"1\"=\"1"));
        assert!(!valid_tid(""));
    }

    #[test]
    fn resolve_placement_defaults_empty_to_shared() {
        // A fully-specified placement is passed through unchanged.
        assert_eq!(resolve_placement("data", "t_abc"), ("data", "t_abc"));
        assert_eq!(resolve_placement("acct_1", "t_abc"), ("acct_1", "t_abc"));
        // An EMPTY scope/collection (the trigger's fallback when the keyspace is
        // gone) normalises to the shared data.items, so the read finds nothing and
        // the entry is dequeued instead of hitting a KV op against scope "".
        assert_eq!(resolve_placement("", "items"), (DATA_SCOPE, "items"));
        assert_eq!(resolve_placement("", ""), (DATA_SCOPE, SHARED_ITEMS));
        assert_eq!(resolve_placement("data", ""), ("data", SHARED_ITEMS));
    }

    #[test]
    fn adopt_tid_only_from_table_collections() {
        // A table's own collection names the table a foreign doc belongs to.
        assert_eq!(
            adopt_tid_from_collection("t_b4ef8ecbaa46a4cd"),
            Some("b4ef8ecbaa46a4cd")
        );
        // The shared collection carries no per-table signal — no adoption there.
        assert_eq!(adopt_tid_from_collection(SHARED_ITEMS), None);
        assert_eq!(adopt_tid_from_collection("items"), None);
        // Reject anything that isn't a clean `t_<hex>` (no injection through the tid).
        assert_eq!(adopt_tid_from_collection("t_"), None);
        assert_eq!(adopt_tid_from_collection("t_bad-id!"), None);
        assert_eq!(adopt_tid_from_collection("reindex_queue"), None);
    }

    #[test]
    fn internal_keys_are_recognized() {
        // ExtendDB item keys are `<hex-tid>#...`; Sync Gateway internal docs start with `_`.
        assert!(is_internal_key("_sync:rev:doc1:2-abc"));
        assert!(is_internal_key("_sync:seq"));
        assert!(!is_internal_key("b4ef8ecbaa46a4cd#S#o-4"));
        assert!(!is_internal_key("b4ef8ecbaa46a4cd#S#a|S#b"));
    }
}
