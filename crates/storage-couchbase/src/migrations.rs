// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The catalog migrations of this backend on ExtendDB's shared runner.
//!
//! ExtendDB main numbers every catalog migration once, for all backends
//! (`extenddb_storage::migrations::MigrationId`), and keeps a ledger of what
//! each store has applied. This module gives the runner what it needs from
//! Couchbase, and nothing more:
//!
//! - **The ledger** is the `catalog.migrations` collection, one document per
//!   applied id (`ledger#<id>`). A catalog with the `catalog_version`
//!   document of a release before the ledger and no ledger rows reads as
//!   `Behind` with every migration pending, so `migrate` brings it forward.
//! - **The lock** is the document `migration_lock` in the same collection,
//!   taken with an insert, held with an expiry, and released by deleting it.
//!   A crashed holder is taken over once the expiry has passed.
//! - **The table**: every id has an entry. Migration 1 (`Baseline`) is one
//!   convergent code body that creates what `init` created before (the
//!   scopes' collections and indexes, via the relocated bootstrapper bodies)
//!   and brings a catalog of an earlier release to this layout, including
//!   re-encrypting its credential secrets under ExtendDB's secret format
//!   ([`crate::secrets`]). Migration 2 is ExtendDB's own body. The rest are
//!   `NotApplicable`, each with its reason.
//!
//! Only the catalog store has a ledger: the data scope lives in the same
//! bucket and its collections are created by the Baseline body.

use std::time::{Duration, Instant};

use async_trait::async_trait;
use extenddb_storage::error::StorageError;
use extenddb_storage::management_store::{ManagementStore, SettingsStore};
use extenddb_storage::migrations::m0002_resource_tag_condition_keys::{
    self, ResourceTagConditionKeys,
};
use extenddb_storage::migrations::{
    CatalogMigrations, CatalogStatus, CatalogTraces, CodeBody, Done, HasManagementStore, HeldLock,
    Kind, LedgerRow, Listed, LockedStores, Migration, MigrationBackend, MigrationError,
    MigrationId, Outcome, Released, RunKind, RunReport, Runner, Step, StoreBody, StoreKind,
    StoreRef, Target,
};
use serde_json::{Value, json};

use crate::bootstrap::CouchbaseBootstrapper;
use crate::catalog::CouchbaseCatalogStore;
use crate::conn::{CATALOG_SCOPE, CouchbaseConn};

/// The collection that holds the ledger and the lock.
pub const LEDGER_COLLECTION: &str = "migrations";
const LOCK_KEY: &str = "migration_lock";
const LOCK_TTL_SECS: f64 = 90.0;
/// How often the holder renews its lease while it runs.
const LOCK_RENEW_EVERY: Duration = Duration::from_secs(15);
/// Set to `1` to run `encryption-key switch|rotate|reset` although other
/// servers are alive.
const KEY_CHANGE_OVERRIDE_ENV: &str = "EXTENDDB_KEY_CHANGE_ALLOW_LIVE_SERVERS";
const LOCK_POLL: Duration = Duration::from_millis(500);

/// Whether the lock document read is past its expiry at `now`.
///
/// A document without a usable `expires_at` cannot be told from a live one by
/// its age; it counts as expired so it cannot wedge the catalog for ever (only
/// `lock` and its renewals write it).
fn lock_expired(doc: &Value, now: f64) -> bool {
    doc.get("expires_at")
        .and_then(Value::as_f64)
        .is_none_or(|t| t < now)
}

/// What a holder's renewal tick finds.
#[derive(Debug, PartialEq, Eq)]
enum Renewal {
    Renew,
    Lost(String),
}

/// The decision of a renewal tick on the lock document as read.
fn renewal(current: Option<&Value>, holder: &str) -> Renewal {
    match current {
        None => Renewal::Lost("the lock document is gone".into()),
        Some(d) => match d.get("holder").and_then(Value::as_str) {
            Some(h) if h == holder => Renewal::Renew,
            other => Renewal::Lost(format!(
                "the lock is now held by {}",
                other.unwrap_or("an unknown holder")
            )),
        },
    }
}

/// Whether a holder that last wrote its lease to expire at `lease_end` must
/// assume another runner may have taken the lock at `now`.
fn lease_lapsed(lease_end: f64, now: f64) -> bool {
    now >= lease_end
}

/// The refusal of an encryption-key command while other servers are alive.
fn key_change_refusal(others: &[String], allowed: bool) -> Option<String> {
    if allowed || others.is_empty() {
        return None;
    }
    Some(format!(
        "{} server(s) are alive ({}); the encryption-key commands need every server \
         stopped, or secrets they write meanwhile under the old key can be lost. Stop them \
         and retry once their heartbeats have expired (about 40 s), or set \
         {KEY_CHANGE_OVERRIDE_ENV}=1 to run the command anyway.",
        others.len(),
        others.join(", ")
    ))
}

/// The node heartbeats a key command read, or why it must not go on.
///
/// Only a missing heartbeat collection (Couchbase 12003, by the numeric code)
/// means no server has ever run here. Any other failure, including a message that
/// merely contains "not found", says nothing about whether servers are alive, so
/// the command is refused rather than treated as "none" (KM1).
fn heartbeats_from_read(
    read: Result<Vec<Value>, StorageError>,
) -> Result<Vec<crate::node_heartbeat::Heartbeat>, MigrationError> {
    match read {
        Ok(rows) => Ok(rows
            .iter()
            .filter_map(crate::node_heartbeat::Heartbeat::from_row)
            .collect()),
        Err(e) if crate::catalog::is_keyspace_not_found(&e) => Ok(Vec::new()),
        Err(e) => Err(store_err("read the node heartbeats", e)),
    }
}

/// One renewal of the lock document: read it with its CAS, decide, and replace
/// it conditionally with a new expiry. Returns the new expiry, or why the lock
/// is lost. A lost CAS race re-reads (a few times).
async fn renew_lock(
    conn: &crate::conn::CouchbaseConn,
    holder: &str,
) -> Result<Result<f64, String>, StorageError> {
    for _ in 0..3 {
        let read = conn
            .kv_get_cas(CATALOG_SCOPE, LEDGER_COLLECTION, LOCK_KEY)
            .await?;
        if let Renewal::Lost(why) = renewal(read.as_ref().map(|(d, _)| d), holder) {
            return Ok(Err(why));
        }
        let Some((_, cas)) = read else { continue };
        let expires_at = crate::cluster_clock::cluster_now() + LOCK_TTL_SECS;
        let doc = json!({"holder": holder, "expires_at": expires_at});
        if conn
            .kv_replace_cas(CATALOG_SCOPE, LEDGER_COLLECTION, LOCK_KEY, &doc, cas)
            .await?
        {
            return Ok(Ok(expires_at));
        }
    }
    Err(StorageError::Transient(
        "the migration lock kept changing under the renewal".into(),
    ))
}

/// Calls `on_lost` with the reason once the lock is lost, and returns without
/// calling it if the lock is released first (the renewer is aborted and its sender
/// dropped). A key command hands its stores to code that never looks at the lock, so
/// this watcher is what stops it (see [`locked_stores`]).
async fn watch_lost(
    mut lost: tokio::sync::watch::Receiver<Option<String>>,
    on_lost: impl FnOnce(String),
) {
    if let Ok(why) = lost.wait_for(Option::is_some).await
        && let Some(why) = why.clone()
    {
        on_lost(why);
    }
}

/// Renew the lock every [`LOCK_RENEW_EVERY`] until aborted; on a lost lock, or
/// a lease that lapsed for want of a successful renewal, say why on `lost` and
/// stop.
async fn keep_lock(
    conn: crate::conn::CouchbaseConn,
    holder: String,
    mut lease_end: f64,
    lost: tokio::sync::watch::Sender<Option<String>>,
) {
    loop {
        tokio::time::sleep(LOCK_RENEW_EVERY).await;
        match renew_lock(&conn, &holder).await {
            Ok(Ok(end)) => lease_end = end,
            Ok(Err(why)) => {
                let _ = lost.send(Some(why));
                return;
            }
            Err(e) => {
                tracing::warn!("migration lock: renewal failed: {e}");
                if lease_lapsed(lease_end, crate::cluster_clock::cluster_now()) {
                    let _ = lost.send(Some(format!(
                        "the lease lapsed before it could be renewed ({e})"
                    )));
                    return;
                }
            }
        }
    }
}

fn store_err(what: &str, e: impl std::fmt::Display) -> MigrationError {
    MigrationError::Store(format!("{what}: {e}"))
}

fn rfc3339_now() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

fn not_found(msg: &str) -> bool {
    let m = msg.to_lowercase();
    m.contains("keyspace not found")
        || m.contains("12003")
        || m.contains("scope not found")
        || m.contains("collection not found")
        || m.contains("unknown_collection")
        || m.contains("unknown_scope")
        || m.contains("not found")
}

/// Connect to the deployment `location` names, without requiring that it
/// already holds a catalog (`init` migrates an empty one).
pub(crate) async fn open(location: &str) -> Result<CouchbaseConn, MigrationError> {
    let url = crate::conn::parse_url(location).map_err(|e| store_err("connection string", e))?;
    CouchbaseConn::connect(&url.endpoint, &url.username, &url.password, &url.bucket)
        .await
        .map_err(|e| store_err("connect to Couchbase", e))
}

/// What the runner and the bodies reach.
pub struct CbStores {
    pub(crate) conn: CouchbaseConn,
    pub(crate) location: String,
    store: CouchbaseCatalogStore,
}

impl CbStores {
    fn new(conn: CouchbaseConn, location: &str) -> Self {
        Self {
            store: CouchbaseCatalogStore::new(conn.clone()),
            conn,
            location: location.to_owned(),
        }
    }
}

impl HasManagementStore for CbStores {
    fn management_store(&self) -> &dyn ManagementStore {
        &self.store
    }
}

/// Migration 1: the layout `init` created before the ledger, and the move of an
/// earlier catalog to it.
pub struct Baseline;

pub const BASELINE_FINGERPRINT: &str = "0001_baseline/couchbase/1";
const BASELINE_SOURCE: &str = "backend/src/migrations.rs";

#[async_trait]
impl CodeBody<CbStores> for Baseline {
    fn fingerprint(&self) -> &'static str {
        BASELINE_FINGERPRINT
    }

    async fn detect(&self, _stores: &CbStores) -> Result<Vec<String>, MigrationError> {
        Ok(Vec::new())
    }

    async fn run(&self, stores: &CbStores) -> Result<Done, MigrationError> {
        let boot = CouchbaseBootstrapper::over(stores.conn.clone(), &stores.location);
        boot.run_catalog_migrations()
            .await
            .map_err(|e| store_err("create the catalog collections", e.message()))?;
        boot.wait_catalog_visible()
            .await
            .map_err(|e| store_err("wait for the catalog collections", e.message()))?;
        let mut notes = Vec::new();
        notes.extend(
            crate::secrets::bring_secrets_to_main_format(&stores.conn)
                .await
                .map_err(|e| store_err("re-encrypt the credential secrets", e))?,
        );
        // A release before the ledger marked its own resource-tag rewrite with this
        // settings row, and the runner takes the row for a write by an older
        // release once migration 1 is recorded. Migration 2 runs the rewrite
        // again under the ledger, so the marker has served its purpose.
        stores
            .conn
            .delete(&stores.conn.catalog("settings"), "resource_tag_migration")
            .await
            .map_err(|e| store_err("remove the pre-ledger resource-tag marker", e))?;
        // The key commands bind a key ring to the catalog id, which migration 6 writes
        // on the other backends and is `NotApplicable` here.
        if crate::secrets::ensure_catalog_id(&stores.conn)
            .await
            .map_err(|e| store_err("write the catalog id", e))?
        {
            notes.push("wrote settings.catalog_id".to_owned());
        }
        boot.run_data_migrations()
            .await
            .map_err(|e| store_err("create the data collections", e.message()))?;
        Ok(Done { notes })
    }
}

/// This backend's entry for `id`.
#[must_use]
pub fn migration(id: MigrationId) -> Migration<CbStores> {
    match id {
        MigrationId::Baseline => Migration::Applies {
            kind: Kind::Breaking,
            convergent: true,
            bodies: vec![StoreBody::code(
                StoreKind::Catalog,
                &Baseline,
                BASELINE_SOURCE,
            )],
        },
        MigrationId::ResourceTagConditionKeys => Migration::Applies {
            kind: Kind::Breaking,
            convergent: false,
            bodies: vec![StoreBody::code(
                StoreKind::Catalog,
                &ResourceTagConditionKeys,
                m0002_resource_tag_condition_keys::SOURCE,
            )],
        },
        MigrationId::SortKeyDefinitions => Migration::NotApplicable(
            "UpdateTable here keeps every attribute definition a key schema uses, so no catalog \
             document lost a sort key definition",
        ),
        MigrationId::IndexTableBaseKey => Migration::NotApplicable(
            "secondary indexes are Couchbase GSIs over the base items, not tables with a base key",
        ),
        MigrationId::PrincipalCreationSeconds => Migration::NotApplicable(
            "this backend stores no Cassandra users or roles, and keeps a principal's creation \
             time as the catalog document has it",
        ),
        MigrationId::TableClassUpdates => Migration::NotApplicable(
            "a table here is a JSON catalog document, so `table_class_updates` needs no column; \
             the UpdateTable limit that uses it is not wired into this backend yet",
        ),
        MigrationId::DropContinuousBackups => {
            Migration::NotApplicable("this backend never had a continuous_backups table")
        }
        MigrationId::BackupCatalogIndex => Migration::NotApplicable(
            "this backend keeps no backup catalog (its in-catalog backups are served by the \
             legacy reader)",
        ),
        MigrationId::StreamPending => Migration::NotApplicable(
            "a record takes its sequence number from the shard's atomic counter inside the \
             writing transaction, and the reader skips numbers whose transaction never \
             committed, so no pending table is needed",
        ),
        MigrationId::RestoreProgress => Migration::NotApplicable(
            "restore progress is PostgreSQL's data database's, and this backend restores from \
             its in-catalog backup documents",
        ),
        MigrationId::WarmThroughput => Migration::NotApplicable(
            "a table document is the serialized description and a collection has no schema, so \
             a warm_throughput member needs no change (this backend does not serve warm \
             throughput yet)",
        ),
        MigrationId::AccountMetrics => Migration::NotApplicable(
            "a metrics document gains an optional account_id on its next flush; a row without \
             one reads as a metric of the whole deployment",
        ),
        MigrationId::AttributeNameEscape => Migration::NotApplicable(
            "item attributes are stored as native JSON members, which hold any name, and every \
             name reads back as it was written",
        ),
        MigrationId::UniqueAccessKeyIds => Migration::NotApplicable(
            "an access key is a document keyed by its id, so two keys cannot share one",
        ),
        MigrationId::EscapeControlChars => Migration::NotApplicable(
            "strings are stored as JSON, which holds U+0000 escaped, and read back as written",
        ),
    }
}

/// Nothing is frozen yet: this backend's migrations have not been released on
/// the shared list, so no checksum is pinned.
pub(crate) const RELEASED: &[Released] = &[];

/// The runner's view of one Couchbase deployment.
pub struct CbMigrations {
    stores: CbStores,
}

impl CbMigrations {
    pub(crate) fn new(conn: CouchbaseConn, location: &str) -> Self {
        Self {
            stores: CbStores::new(conn, location),
        }
    }

    fn ledger_ks(&self) -> String {
        self.stores.conn.catalog(LEDGER_COLLECTION)
    }

    /// The ledger collection and its primary index. A collection the query
    /// service has not seen yet answers "keyspace not found" for a few seconds
    /// after `CREATE COLLECTION`, so the index statement is retried for that.
    async fn ensure_ledger(&self) -> Result<(), MigrationError> {
        let started = Instant::now();
        loop {
            match self
                .stores
                .store
                .ensure_catalog_collection_pub(LEDGER_COLLECTION)
                .await
            {
                Ok(()) => return Ok(()),
                Err(e) if not_found(e.message()) && started.elapsed() < Duration::from_secs(60) => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(e) => return Err(store_err("create the migration ledger", e.message())),
            }
        }
    }

    /// A settings document's text. A query, not a key-value read: on a
    /// catalog that has no `settings` collection yet, a key-value read waits
    /// out the SDK's timeout, and the query service answers "not found".
    async fn setting_text(&self, key: &str) -> Result<Option<String>, MigrationError> {
        match self
            .stores
            .conn
            .rows_consistent(&format!(
                "SELECT RAW d FROM {} d USE KEYS '{}'",
                self.stores.conn.catalog("settings"),
                crate::conn::escape(key)
            ))
            .await
        {
            Ok(rows) => Ok(rows.into_iter().next().and_then(|d| {
                d.get("value")
                    .or_else(|| d.get("version"))
                    .and_then(Value::as_str)
                    .map(str::to_owned)
            })),
            Err(e) if not_found(&e.to_string()) => Ok(None),
            Err(e) => Err(store_err("read a settings document", e)),
        }
    }
}

#[async_trait]
impl MigrationBackend for CbMigrations {
    type Stores = CbStores;

    fn backend_name(&self) -> &'static str {
        "couchbase"
    }

    fn migration(&self, id: MigrationId) -> Migration<CbStores> {
        migration(id)
    }

    fn released(&self) -> &'static [Released] {
        RELEASED
    }

    fn stores(&self) -> &CbStores {
        &self.stores
    }

    async fn store_names(&self, kind: StoreKind) -> Result<Vec<String>, MigrationError> {
        Ok(match kind {
            StoreKind::Catalog => vec![format!(
                "{}/{CATALOG_SCOPE}",
                self.stores.conn.bucket_name()
            )],
            _ => Vec::new(),
        })
    }

    async fn read_ledger(&self, _store: &StoreRef) -> Result<Vec<LedgerRow>, MigrationError> {
        let rows = match self
            .stores
            .conn
            .rows_consistent(&format!(
                "SELECT RAW l FROM {} l WHERE META(l).id LIKE 'ledger#%'",
                self.ledger_ks()
            ))
            .await
        {
            Ok(rows) => rows,
            Err(e) if not_found(&e.to_string()) => return Ok(Vec::new()),
            Err(e) => return Err(store_err("read the migration ledger", e)),
        };
        rows.iter()
            .map(|d| {
                let text = |k: &str| {
                    d.get(k)
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned()
                };
                LedgerRow::from_columns(
                    Some("catalog"),
                    (
                        d.get("id").and_then(Value::as_i64).unwrap_or(-1),
                        text("name"),
                        text("kind"),
                        text("checksum"),
                        text("outcome"),
                        text("notes"),
                        text("applied_at"),
                        text("applied_by"),
                    ),
                )
            })
            .collect()
    }

    async fn read_traces(&self) -> Result<CatalogTraces, MigrationError> {
        let mut rows = Vec::new();
        if let Some(v) = self.setting_text("catalog_version").await? {
            rows.push(("catalog_version".to_owned(), v));
        }
        if self.setting_text("resource_tag_migration").await?.is_some() {
            rows.push(("resource_tag_migration".to_owned(), String::new()));
        }
        Ok(CatalogTraces::from_settings(&rows))
    }

    /// Without the ledger collection, which the lock creates before anything else.
    async fn catalog_is_empty(&self) -> Result<bool, MigrationError> {
        match self
            .stores
            .conn
            .rows_consistent(&format!(
                "SELECT RAW name FROM system:keyspaces WHERE `bucket` = '{}' AND `scope` = '{CATALOG_SCOPE}' \
                 AND `name` != '{LEDGER_COLLECTION}' LIMIT 1",
                crate::conn::escape(self.stores.conn.bucket_name())
            ))
            .await
        {
            Ok(rows) => Ok(rows.is_empty()),
            Err(e) => Err(store_err("list the catalog collections", e)),
        }
    }

    async fn before_first_write(
        &self,
        _from: Option<u32>,
        _to: u32,
    ) -> Result<Vec<String>, MigrationError> {
        self.ensure_ledger().await?;
        Ok(Vec::new())
    }

    async fn apply(
        &self,
        _store: &StoreRef,
        id: MigrationId,
        step: Step<'_, CbStores>,
        row: Option<LedgerRow>,
        catalog_version: Option<u32>,
    ) -> Result<Done, MigrationError> {
        let mut done = match step {
            Step::Code(body) => body.run(&self.stores).await?,
            Step::Record => Done::default(),
            Step::File { name, .. } => {
                return Err(MigrationError::Store(format!(
                    "migration {id}: this backend has no file bodies ({name})"
                )));
            }
        };
        self.ensure_ledger().await?;
        if let Some(mut row) = row {
            row.notes = done.notes.join("\n");
            row.applied_at = rfc3339_now();
            let outcome = match row.outcome {
                Outcome::Applied => "applied",
                Outcome::NotApplicable => "not_applicable",
            };
            self.stores
                .conn
                .upsert(
                    &self.ledger_ks(),
                    &format!("ledger#{:04}", row.id),
                    &json!({
                        "id": row.id,
                        "name": row.name,
                        "kind": row.kind.as_str(),
                        "checksum": row.checksum,
                        "outcome": outcome,
                        "notes": row.notes,
                        "applied_at": row.applied_at,
                        "applied_by": row.applied_by,
                    }),
                )
                .await
                .map_err(|e| store_err("record the migration", e))?;
        }
        if let Some(v) = catalog_version {
            self.write_catalog_version(v).await?;
        }
        done.notes.shrink_to_fit();
        Ok(done)
    }

    async fn write_catalog_version(&self, version: u32) -> Result<(), MigrationError> {
        // `value` is what the settings store reads; `version` is what a release
        // before the ledger read.
        self.stores
            .conn
            .upsert(
                &self.stores.conn.catalog("settings"),
                "catalog_version",
                &json!({"value": version.to_string(), "version": version.to_string()}),
            )
            .await
            .map_err(|e| store_err("write catalog_version", e))
    }

    async fn delete_ledger_row(&self, _store: &StoreRef, id: u32) -> Result<(), MigrationError> {
        self.stores
            .conn
            .delete(&self.ledger_ks(), &format!("ledger#{id:04}"))
            .await
            .map_err(|e| store_err("delete a ledger row", e))
    }
}

/// The catalog stores a command opens while it holds the migration lock.
struct Locked(CouchbaseCatalogStore);

impl LockedStores for Locked {
    fn management(&self) -> &dyn ManagementStore {
        &self.0
    }
    fn settings(&self) -> &dyn SettingsStore {
        &self.0
    }
}

/// The lock and what a run needs from the deployment it is held on.
struct Held {
    migrations: CbMigrations,
    holder: String,
    /// Says why once the lock is lost (renewal found another holder, or the
    /// lease lapsed).
    lost: tokio::sync::watch::Receiver<Option<String>>,
    /// The task that renews the lease; stopped on release or drop.
    renewer: tokio::task::JoinHandle<()>,
}

impl Drop for Held {
    fn drop(&mut self) {
        self.renewer.abort();
    }
}

impl Held {
    /// The error of a lost lock, if it is lost.
    fn lost_error(&self) -> Option<MigrationError> {
        self.lost.borrow().as_ref().map(|why| {
            MigrationError::Locked(format!(
                "the migration lock was lost ({why}); the command stopped, and what it did so \
                 far is not rolled back. Re-run it once no other runner is active."
            ))
        })
    }
}

fn held(lock: &HeldLock) -> Result<&Held, MigrationError> {
    lock.get::<Held>().ok_or_else(|| {
        MigrationError::Refused("the migration lock was not taken by the Couchbase backend".into())
    })
}

/// Delete the migration lock document only if it still has the `holder` and
/// `expires_at` of `seen` (a field `seen` lacks must still be missing). A plain
/// delete could remove the lock of a runner that took it in between.
async fn delete_lock_if_unchanged(
    conn: &crate::conn::CouchbaseConn,
    ks: &str,
    seen: &Value,
) -> Result<(), StorageError> {
    let holder = match seen.get("holder").and_then(Value::as_str) {
        Some(h) => format!("d.`holder` = '{}'", crate::conn::escape(h)),
        None => "d.`holder` IS MISSING".to_owned(),
    };
    let expires = match seen.get("expires_at").and_then(Value::as_f64) {
        Some(t) => format!("d.`expires_at` = {t}"),
        // `seen` is the holder-only document `release` builds.
        None if seen.get("holder").is_some() && seen.get("expires_at").is_none() => {
            "true".to_owned()
        }
        None => "NOT ISNUMBER(d.`expires_at`)".to_owned(),
    };
    conn.exec(&format!(
        "DELETE FROM {ks} d USE KEYS '{LOCK_KEY}' WHERE {holder} AND {expires}"
    ))
    .await
}

/// The refusal of a catalog this build must not migrate: the storage format
/// document names a format newer than [`crate::storage_format::STORAGE_FORMAT`].
/// A pure function of what was read, so a test can drive it without a cluster.
fn format_refusal(found: &crate::storage_format::Found) -> Result<(), MigrationError> {
    crate::storage_format::verdict(
        &crate::storage_format::Known::this_build(),
        found,
        env!("CARGO_PKG_VERSION"),
    )
    .map_err(MigrationError::Refused)
}

/// Read the catalog's storage format and refuse a newer one. Reads only.
async fn refuse_newer_format(conn: &crate::conn::CouchbaseConn) -> Result<(), MigrationError> {
    let found = crate::storage_format::read_found(conn, false)
        .await
        .map_err(|e| store_err("read the storage format", e))?;
    format_refusal(&found)
}

/// This backend's [`CatalogMigrations`].
#[derive(Debug, Default)]
pub struct CouchbaseCatalogMigrations;

impl CouchbaseCatalogMigrations {
    async fn migrations(&self, location: &str) -> Result<CbMigrations, MigrationError> {
        Ok(CbMigrations::new(open(location).await?, location))
    }
}

#[async_trait]
impl CatalogMigrations for CouchbaseCatalogMigrations {
    fn listed(&self, id: MigrationId) -> Listed {
        Listed::of(&migration(id))
    }

    fn backup_advice(&self, _target: &Target) -> String {
        "back up the bucket (the catalog and data scopes live in one bucket), for example with \
         cbbackupmgr"
            .to_owned()
    }

    async fn status(&self, target: &Target) -> Result<CatalogStatus, MigrationError> {
        let m = self.migrations(&target.location).await?;
        Runner::new(&m, "status").status().await
    }

    async fn catalog_ledger(&self, target: &Target) -> Result<Vec<LedgerRow>, MigrationError> {
        let m = self.migrations(&target.location).await?;
        Runner::new(&m, "ledger").catalog_ledger().await
    }

    async fn lock(&self, target: &Target, timeout: Duration) -> Result<HeldLock, MigrationError> {
        let m = self.migrations(&target.location).await?;
        // Before the first write (`ensure_ledger` and the lock both write): a
        // catalog in a storage format newer than this build knows is refused,
        // as `serve` and the default build's `migrate` refuse it (CB-61).
        refuse_newer_format(&m.stores.conn).await?;
        m.ensure_ledger().await?;
        let holder = crate::bootstrap::random_hex(8);
        let ks = m.ledger_ks();
        let started = Instant::now();
        loop {
            let expires_at = crate::cluster_clock::cluster_now() + LOCK_TTL_SECS;
            let doc = json!({"holder": holder, "expires_at": expires_at});
            let taken = m
                .stores
                .conn
                .insert_new(&ks, LOCK_KEY, &doc)
                .await
                .map_err(|e| store_err("take the migration lock", e))?;
            if taken {
                let (tx, lost) = tokio::sync::watch::channel(None);
                let renewer = tokio::spawn(keep_lock(
                    m.stores.conn.clone(),
                    holder.clone(),
                    expires_at,
                    tx,
                ));
                return Ok(HeldLock::new(
                    target.location.clone(),
                    Held {
                        migrations: m,
                        holder,
                        lost,
                        renewer,
                    },
                ));
            }
            // A holder that died leaves its document: take it over once expired.
            let current = m
                .stores
                .conn
                .get(&ks, LOCK_KEY)
                .await
                .map_err(|e| store_err("read the migration lock", e))?;
            // Expiry is judged on the cluster's clock, as it is written.
            let expired = current
                .as_ref()
                .is_some_and(|d| lock_expired(d, crate::cluster_clock::cluster_now()));
            if let (true, Some(seen)) = (expired, current.as_ref()) {
                // Only the document that was read: a runner that took the lock
                // since then keeps it.
                let _ = delete_lock_if_unchanged(&m.stores.conn, &ks, seen).await;
                continue;
            }
            if started.elapsed() >= timeout {
                return Err(MigrationError::Locked(format!(
                    "another migration holds the lock ({}); it expires at most {} s after it was \
                     taken",
                    current
                        .and_then(|d| d.get("holder").and_then(Value::as_str).map(str::to_owned))
                        .unwrap_or_default(),
                    LOCK_TTL_SECS
                )));
            }
            tokio::time::sleep(LOCK_POLL).await;
        }
    }

    async fn run(
        &self,
        lock: &HeldLock,
        release: &str,
        kind: RunKind,
    ) -> Result<RunReport, MigrationError> {
        let h = held(lock)?;
        if let Some(e) = h.lost_error() {
            return Err(e);
        }
        let work = async {
            let runner = Runner::new(&h.migrations, release);
            let report = match kind {
                RunKind::Create | RunKind::Migrate => runner.migrate().await,
                RunKind::Reconverge => runner.reconverge().await,
            }?;
            // The storage format is recorded once every migration has finished
            // (also on a catalog that was already current, which migration 1 never
            // visits again), so a crash before it leaves the catalog as legacy.
            crate::storage_format::record(&h.migrations.stores.conn)
                .await
                .map_err(|e| store_err("record the storage format", e))?;
            Ok(report)
        };
        // A lost lock stops the run at its next await point.
        let mut lost = h.lost.clone();
        tokio::select! {
            r = work => r,
            _ = lost.wait_for(Option::is_some) => {
                Err(h.lost_error().unwrap_or_else(|| {
                    MigrationError::Locked("the migration lock was lost".into())
                }))
            }
        }
    }

    async fn forget(&self, lock: &HeldLock, id: u32) -> Result<(), MigrationError> {
        Runner::new(&held(lock)?.migrations, "forget")
            .forget(id)
            .await
    }

    async fn release(&self, lock: HeldLock) {
        if let Ok(h) = held(&lock) {
            // Stop renewing first, so a renewal cannot rewrite what is deleted.
            h.renewer.abort();
            let ks = h.migrations.ledger_ks();
            let mine = h
                .migrations
                .stores
                .conn
                .get(&ks, LOCK_KEY)
                .await
                .ok()
                .flatten()
                .and_then(|d| d.get("holder").and_then(Value::as_str).map(str::to_owned))
                .is_some_and(|holder| holder == h.holder);
            if mine {
                let seen = json!({"holder": h.holder});
                let _ = delete_lock_if_unchanged(&h.migrations.stores.conn, &ks, &seen).await;
            }
        }
    }

    async fn locked_stores(
        &self,
        lock: &HeldLock,
        _data_connection: Option<&str>,
    ) -> Result<Box<dyn LockedStores>, MigrationError> {
        let h = held(lock)?;
        if let Some(e) = h.lost_error() {
            return Err(e);
        }
        // The stores below go to a key command whose steps this backend cannot
        // interrupt, so a lost lock stops the process (exit 6, "the catalog stayed
        // locked"): the key-ring steps resume after a crash, and two runners must not
        // both rewrite the ring. A release drops the watcher's sender and ends it.
        tokio::spawn(watch_lost(h.lost.clone(), |why| {
            eprintln!(
                "Error: the migration lock was lost ({why}); the command was stopped and what \
                 it did so far is not rolled back. Re-run it once no other runner is active."
            );
            std::process::exit(6);
        }));
        // The key commands run while every server is stopped. This backend has
        // no serving registrar to keep servers out, so the node heartbeats
        // stand in: refuse while another node is alive.
        let beats = heartbeats_from_read(
            h.migrations
                .stores
                .conn
                .rows_consistent(&crate::node_heartbeat::heartbeats_statement(
                    &h.migrations
                        .stores
                        .conn
                        .catalog(crate::leader::LEASES_COLLECTION),
                ))
                .await,
        )?;
        let others = crate::node_heartbeat::other_live_nodes(
            crate::node_heartbeat::this_node(),
            &beats,
            crate::node_heartbeat::heartbeat_now(),
        );
        let allowed = std::env::var(KEY_CHANGE_OVERRIDE_ENV).is_ok_and(|v| v.trim() == "1");
        if let Some(msg) = key_change_refusal(&others, allowed) {
            return Err(MigrationError::Refused(msg));
        }
        // A catalog migrated before the id was written has none, and a key
        // ring needs it: write it under the lock, before a command reads it.
        crate::secrets::ensure_catalog_id(&h.migrations.stores.conn)
            .await
            .map_err(|e| store_err("write the catalog id", e))?;
        Ok(Box::new(Locked(CouchbaseCatalogStore::new(
            h.migrations.stores.conn.clone(),
        ))))
    }
}

pub(crate) static MIGRATIONS: CouchbaseCatalogMigrations = CouchbaseCatalogMigrations;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_heartbeat_collection_means_no_server_has_run() {
        use couchbase::error::ErrorKind;
        let missing = StorageError::Internal(crate::conn::tag_query_error(
            &ErrorKind::CollectionNotFound,
            r#"collection not found: {"extended_context":{"statement":"SELECT 1","code":12003,"message":"Keyspace not found in CB datastore: default:b.catalog.leases","descs":[]}}"#,
        ));
        assert!(heartbeats_from_read(Err(missing)).unwrap().is_empty());
    }

    #[test]
    fn any_other_read_failure_refuses_the_key_command_instead_of_reading_as_no_servers() {
        use couchbase::error::ErrorKind;
        // "not found" in the text, but not the keyspace code: a node, an index, a
        // bucket. It says nothing about live servers (KM1 failed open here).
        let other = [
            StorageError::Internal("index node not found".into()),
            StorageError::Internal("bucket not found".into()),
            StorageError::Internal(crate::conn::tag_query_error(
                &ErrorKind::PlanningFailure,
                r#"planning failure: {"extended_context":{"code":4000,"message":"No index available on keyspace default:b.catalog.leases"}}"#,
            )),
            StorageError::Internal("timeout".into()),
        ];
        for e in other {
            let msg = e.to_string();
            let r = heartbeats_from_read(Err(e));
            assert!(
                matches!(&r, Err(MigrationError::Store(m)) if m.contains("node heartbeats")),
                "{msg}: {r:?}"
            );
        }
    }

    #[test]
    fn migrate_refuses_a_catalog_in_a_newer_storage_format_before_writing() {
        use crate::storage_format::{Found, STORAGE_FORMAT};
        let newer = Found {
            storage_format: Some(STORAGE_FORMAT + 1),
            ..Found::default()
        };
        let err = format_refusal(&newer).expect_err("a newer format must be refused");
        let MigrationError::Refused(msg) = &err else {
            panic!("want Refused (exit 1), got {err:?}");
        };
        assert!(
            msg.contains(&format!("storage format {}", STORAGE_FORMAT + 1)),
            "{msg}"
        );
        assert!(
            msg.contains(&format!("knows up to {STORAGE_FORMAT}")),
            "{msg}"
        );
        // A document that does not parse counts as newer.
        let garbled = Found {
            storage_format: Some(u32::MAX),
            ..Found::default()
        };
        assert!(format_refusal(&garbled).is_err());
    }

    #[test]
    fn migrate_still_stamps_an_absent_or_older_storage_format() {
        use crate::storage_format::{Found, STORAGE_FORMAT};
        for storage_format in [None, Some(STORAGE_FORMAT), Some(STORAGE_FORMAT - 1)] {
            let found = Found {
                storage_format,
                ..Found::default()
            };
            assert!(format_refusal(&found).is_ok(), "{storage_format:?}");
        }
    }

    #[test]
    fn every_id_has_an_entry_and_only_the_first_two_run_code() {
        for id in MigrationId::ALL {
            let applies = matches!(migration(id), Migration::Applies { .. });
            assert_eq!(
                applies,
                matches!(
                    id,
                    MigrationId::Baseline | MigrationId::ResourceTagConditionKeys
                ),
                "{id}"
            );
            if let Migration::NotApplicable(reason) = migration(id) {
                assert!(reason.len() > 20, "{id} needs a reason");
            }
        }
    }

    #[test]
    fn every_body_is_in_the_catalog_store_and_breaking() {
        // Nothing here has run against the previous release in CI, so an
        // entry that changes data declares itself breaking, as ExtendDB's own
        // check (`refuse_additive`) requires of a backend without that job.
        for id in MigrationId::ALL {
            let m = migration(id);
            if matches!(m, Migration::Applies { .. }) {
                assert_eq!(m.kind(), Kind::Breaking, "{id}");
                assert_eq!(m.store_kinds(), vec![StoreKind::Catalog], "{id}");
            }
        }
        assert!(migration(MigrationId::Baseline).convergent());
        assert!(!migration(MigrationId::ResourceTagConditionKeys).convergent());
    }

    #[test]
    fn the_list_shows_what_each_entry_does() {
        assert!(matches!(
            Listed::of(&migration(MigrationId::Baseline)),
            Listed::Applies {
                convergent: true,
                ..
            }
        ));
        assert!(matches!(
            Listed::of(&migration(MigrationId::EscapeControlChars)),
            Listed::NotApplicable(_)
        ));
    }

    #[test]
    fn a_missing_keyspace_reads_as_no_ledger() {
        assert!(not_found(
            "keyspace not found in CB datastore: default:b.catalog.migrations"
        ));
        assert!(not_found("Scope not found in CB datastore"));
        assert!(!not_found("authentication failure"));
    }

    #[test]
    fn the_lock_expires_on_the_cluster_clock_and_not_before() {
        let doc = json!({"holder": "a", "expires_at": 100.0});
        assert!(!lock_expired(&doc, 99.0));
        assert!(lock_expired(&doc, 100.5));
    }

    #[test]
    fn a_lock_without_a_usable_expiry_counts_as_expired() {
        assert!(lock_expired(&json!({"holder": "a"}), 1.0));
        assert!(lock_expired(
            &json!({"holder": "a", "expires_at": "x"}),
            1.0
        ));
    }

    #[test]
    fn a_holder_renews_only_its_own_lock() {
        let mine = json!({"holder": "a", "expires_at": 5.0});
        assert_eq!(renewal(Some(&mine), "a"), Renewal::Renew);
        let other = json!({"holder": "b", "expires_at": 5.0});
        assert!(matches!(renewal(Some(&other), "a"), Renewal::Lost(m) if m.contains('b')));
        assert!(matches!(renewal(None, "a"), Renewal::Lost(_)));
    }

    #[test]
    fn a_holder_that_could_not_renew_in_time_treats_the_lock_as_lost() {
        assert!(!lease_lapsed(100.0, 99.0));
        assert!(lease_lapsed(100.0, 100.0));
    }

    #[test]
    fn the_renewal_interval_leaves_room_for_missed_ticks() {
        assert!(LOCK_RENEW_EVERY.as_secs_f64() * 3.0 <= LOCK_TTL_SECS);
    }

    #[test]
    fn key_commands_are_refused_while_other_servers_are_alive() {
        let msg = key_change_refusal(&["n1".to_owned(), "n2".to_owned()], false).unwrap();
        assert!(msg.contains("n1") && msg.contains("n2"));
        assert!(
            msg.contains(KEY_CHANGE_OVERRIDE_ENV),
            "the error names the override"
        );
        assert!(key_change_refusal(&[], false).is_none());
        assert!(key_change_refusal(&["n1".to_owned()], true).is_none());
    }

    /// A key command (`switch`, `rotate`, `reset`) has no await point of ours to race
    /// against the lock, so a lost lock must stop the process: otherwise a second
    /// runner that took the lock and this one both rewrite the key ring.
    #[tokio::test]
    async fn a_lost_lock_calls_the_stop_hook_once_with_the_reason() {
        let (tx, rx) = tokio::sync::watch::channel(None);
        let (said, heard) = tokio::sync::oneshot::channel();
        let h = tokio::spawn(watch_lost(rx, move |why| {
            let _ = said.send(why);
        }));
        tx.send(Some("another holder".into())).unwrap();
        assert_eq!(heard.await.unwrap(), "another holder");
        h.await.unwrap();
    }

    #[tokio::test]
    async fn a_released_lock_never_calls_the_stop_hook() {
        let (tx, rx) = tokio::sync::watch::channel::<Option<String>>(None);
        let called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let c = called.clone();
        let h = tokio::spawn(watch_lost(rx, move |_| {
            c.store(true, std::sync::atomic::Ordering::SeqCst);
        }));
        drop(tx); // release: the renewer is aborted and its sender dropped
        h.await.unwrap();
        assert!(!called.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn a_lock_already_lost_when_the_watch_starts_is_still_reported() {
        let (tx, rx) = tokio::sync::watch::channel(Some("lapsed".to_string()));
        let called = std::sync::Arc::new(std::sync::Mutex::new(None));
        let c = called.clone();
        tokio::spawn(watch_lost(rx, move |why| *c.lock().unwrap() = Some(why)))
            .await
            .unwrap();
        drop(tx);
        assert_eq!(called.lock().unwrap().as_deref(), Some("lapsed"));
    }
}
