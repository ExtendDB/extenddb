// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Deployment lifecycle: `init`, `destroy`, `migrate`, `verify`.
//!
//! # Topology
//!
//! ExtendDB's PostgreSQL backend uses two databases; upstream notes a backend
//! "might use a single database with keyspace separation, or a different
//! topology entirely". Couchbase uses one bucket with two scopes:
//!
//! ```text
//!   <bucket>/catalog/{settings, accounts, users, admins, tables}
//!   <bucket>/data/{items}
//! ```
//!
//! Scopes give the isolation the two-database split provides on PostgreSQL
//! while keeping one connection, one set of credentials, and one thing to back
//! up.
//!
//! # PostgreSQL-isms that become no-ops
//!
//! `ensure_app_user` and `grant_app_role_to_admin` exist because PostgreSQL
//! needs a role to own the database, and `CREATE DATABASE ... OWNER` fails on
//! RDS without it. Couchbase authenticates with the credentials in the
//! connection string and has no per-database role to create, so both succeed
//! without doing anything.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use couchbase::cluster::Cluster;
use couchbase::options::query_options::QueryOptions;
use extenddb_storage::bootstrapper::*;
use extenddb_storage::diagnostics::*;
use extenddb_storage::error::StorageError;
use extenddb_storage::management_store::OpError;
use extenddb_storage::operations::*;
use futures::StreamExt;
use serde_json::Value;

use crate::conn::CouchbaseConn;

const CATALOG_SCOPE: &str = "catalog";
const DATA_SCOPE: &str = "data";
const CATALOG_COLLECTIONS: &[&str] = &[
    "settings",
    "accounts",
    "users",
    "admins",
    "tables",
    "access_keys",
    "policies",
    "metrics",
    "backups",
    "groups",
    "roles",
    "sessions",
    "login_attempts",
    "leases",
    // The DeleteTable tombstones. The table janitor scans it by `purged` /
    // `deleted_at`, so it needs its primary index from the start (CB-27); older
    // deployments get both from `migrate` and, failing that, from the janitor.
    TOMBSTONES_COLLECTION,
];
/// The tombstone collection's name; the same one the engine's `TOMBSTONES` uses.
const TOMBSTONES_COLLECTION: &str = "deleted_tables";
/// `txn_atr` holds the query-transaction records (BEGIN WORK `atrcollection`),
/// so they stay out of `_default._default`.
/// Polls (2 s apart) `wait_items_index_online` makes before it gives up.
const ITEMS_INDEX_WAIT_ATTEMPTS: u32 = 90;

/// One step of the index-online wait.
#[derive(Debug, PartialEq, Eq)]
enum IndexWaitStep {
    Online,
    Retry,
    TimedOut,
}

/// Pure decision of the wait: `attempt` is 0-based, `max` the number of polls.
/// Running out of polls is `TimedOut`, never success.
fn index_wait_step(online: bool, attempt: u32, max: u32) -> IndexWaitStep {
    if online {
        IndexWaitStep::Online
    } else if attempt + 1 >= max {
        IndexWaitStep::TimedOut
    } else {
        IndexWaitStep::Retry
    }
}

const DATA_COLLECTIONS: &[&str] = &[
    "items",
    "stream_records",
    "stream_seq",
    "idempotency",
    "reindex_queue",
    "txn_atr",
];
/// Collections the engine creates in `data` on first use rather than at `init`
/// (`txn_leases`, see `Engine::txn_leases_ready`). `destroy` must treat them as
/// the backend's own, exactly like [`DATA_COLLECTIONS`].
pub(crate) const LAZY_DATA_COLLECTIONS: &[&str] = &[TXN_LEASES_COLLECTION];
pub(crate) const TXN_LEASES_COLLECTION: &str = "txn_leases";

/// True when `c` is one of the backend's own fixed `data` collections (created
/// by `init` or lazily by the engine). The one list `destroy_decision` and
/// `init` share.
pub(crate) fn is_backend_data_collection(c: &str) -> bool {
    DATA_COLLECTIONS.contains(&c) || LAZY_DATA_COLLECTIONS.contains(&c)
}
/// Bumped when the catalog layout changes; `migrate` compares against this.
/// "2": v3.1 moved the base-table keys from top-level `_tid`/`_pk`/`_sk` into the
/// `_xdb` object, so a pre-3.1 deployment (version "1") needs its base `items`
/// index rebuilt — see `is_legacy_items_index` / the base-index migration in
/// `run_data_migrations` (#101).
/// "3": v3.2 changed the `_xdb.ddb` type sidecar from arrays-of-pointers-by-tag to a
/// map of pointer→tag (so one sub-document op can clear one attribute's flag). Reads
/// accept BOTH forms (`item::MetaSets::from_ddb`), so existing data is read correctly
/// without a hard cutover. Existing array-form docs are left as they are and
/// become map form when an ordinary write replaces them (there is no background
/// conversion pass). TTL indexes self-heal (`number_attr_pred` matches both forms and the
/// TTL reconciler rebuilds an out-of-date index). FORWARD-ONLY: a pre-v3.2 build has no
/// dual reader and silently mis-reads the map form (set→list, binary→base64); this marker
/// is advanced only by `init`/`migrate`, not a serve-only upgrade, so rollback is not
/// auto-detectable — see "Upgrades" in docs/couchbase-setup.md.
const CATALOG_VERSION: &str = "3";
/// [`CATALOG_VERSION`] as a number, for `storage_format::verdict`.
#[cfg(test)]
pub(crate) const CATALOG_VERSION_NUM: u32 = 3;
const VERSION_DOC: &str = "catalog_version";
/// The settings docs `run_catalog_migrations` writes, in order.
///
/// On a fresh catalog (no `catalog_version` doc yet) this seeds the upstream
/// `resource_tag_migration` marker (`extenddb_core::settings_keys::RESOURCE_TAG_MIGRATION`),
/// as upstream's sqlite schema, postgres `001_schema.sql` and mongodb bootstrapper do: a
/// new catalog holds no `dynamodb:ResourceTag/*` policies, so there is nothing for
/// `migrate` to rewrite, and without the marker `serve` refuses to start (#228). The doc
/// shape `{"value": ...}` is what `CatalogStore::set_setting` writes and `get_setting`
/// reads.
///
/// An existing catalog (version doc present) never gets the marker here: `migrate --yes`
/// calls this on a catalog-version upgrade *before* the policy rewrite, and must keep
/// withholding the marker until that rewrite completes cleanly (upstream cmd_migrate).
///
/// The marker is written before `catalog_version`, the doc that makes
/// `is_catalog_initialized` true, so a fresh catalog never reads as initialised without
/// the marker: a crash between the two writes leaves it uninitialised. This ordering does
/// not make a partial `init` resumable: a re-run stops at `create_catalog_db`, which
/// refuses the existing `catalog` scope, so its scopes must still be removed by hand.
///
/// On the `upstream-main` build the marker does not exist: ExtendDB main folded the
/// resource-tag migration into the migration ledger (`extenddb_core::settings_keys` no
/// longer has `RESOURCE_TAG_MIGRATION`), so only the version doc is written.
fn catalog_settings_docs(version_doc_present: bool) -> Vec<(&'static str, Value)> {
    let mut docs = Vec::with_capacity(2);
    let _ = version_doc_present;
    docs.push((
        VERSION_DOC,
        serde_json::json!({ "version": CATALOG_VERSION }),
    ));
    docs
}

/// The base-table index Query/Scan ride, over the v3.1 `_xdb` key fields.
const BASE_ITEMS_INDEX: &str = "idx_items_tid_pk_sk";

/// A pre-3.1 base index on the `items` collection: its keys reference the old
/// top-level `_tid`/`_pk`/`_sk` fields and NOT the v3.1 `_xdb` object. `index_key`
/// is the `system:indexes` array, whose elements look like ``"(`_xdb`.`tid`)"`` or,
/// for a legacy index, ``"(`_tid`)"``. (Scoped to `items`: `stream_records` still
/// legitimately indexes a top-level `_tid`, so this is only ever applied to `items`.)
fn is_legacy_items_index(index_key: &[String]) -> bool {
    let joined = index_key.join(",");
    !joined.contains("`_xdb`")
        && (joined.contains("`_tid`") || joined.contains("`_pk`") || joined.contains("`_sk`"))
}

fn op(e: impl std::fmt::Display) -> OpError {
    OpError::Internal(crate::conn::untagged(&e))
}

/// Flags of upstream `init` / `destroy` / `migrate` that only the PostgreSQL or
/// SQLite backend honours. This backend takes its bucket, user and password from
/// `[storage.couchbase] connection_string` only, so none of them can apply (#263).
const FOREIGN_FLAGS: &[&str] = &[
    "--data-db",
    "--catalog-db",
    "--sqlite-path",
    "--pg-host",
    "--pg-port",
    "--pg-user",
    "--pg-pass",
    "--extenddb-user",
    "--extenddb-pass",
];

/// The `FOREIGN_FLAGS` present in `argv` (as `--flag value` or `--flag=value`),
/// in the order given, each once. `argv[0]` and anything after `--` are skipped.
///
/// No table of option arities is needed to skip values: upstream parses this argv
/// with clap before the bootstrapper runs, and none of these commands' options
/// takes a separate value that starts with `-` (no `allow_hyphen_values`), so
/// `init --pg-pass --pg-user` is a clap error and never gets here. In an accepted
/// argv every separate argument equal to a listed name is that flag; a value
/// spelled like one can only arrive as `--opt=--flag`, which is read as `--opt`.
pub(crate) fn foreign_flags(argv: &[String]) -> Vec<&'static str> {
    let mut found = Vec::new();
    for arg in argv.iter().skip(1) {
        if arg == "--" {
            break;
        }
        let name = arg.split_once('=').map_or(arg.as_str(), |(n, _)| n);
        if let Some(flag) = FOREIGN_FLAGS.iter().copied().find(|f| *f == name)
            && !found.contains(&flag)
        {
            found.push(flag);
        }
    }
    found
}

/// Strict startup for the bootstrap commands: a flag this backend cannot honour
/// stops the command, naming the flag, instead of being ignored while the
/// command acts on the configured bucket (#263).
pub(crate) fn refuse_foreign_flags(argv: &[String]) -> Result<(), StorageError> {
    let found = foreign_flags(argv);
    if found.is_empty() {
        return Ok(());
    }
    Err(StorageError::Internal(format!(
        "{} {} not supported by the couchbase backend: it takes the bucket, user and password only \
         from [storage.couchbase] connection_string. Remove {}.",
        found.join(", "),
        if found.len() == 1 { "is" } else { "are" },
        if found.len() == 1 { "it" } else { "them" },
    )))
}

/// Strip any `user:pass@` that made it into a connection string. A password
/// may itself contain `@`, so the credentials run to the LAST `@` — the split
/// `conn::parse_url` makes; cutting at the first one printed the password's tail.
pub(crate) fn redact(conn: &str) -> String {
    let (prefix, rest) = conn.split_once("://").map_or(("", conn), |(s, r)| (s, r));
    match rest.rsplit_once('@') {
        Some((_, hosts)) if prefix.is_empty() => format!("***@{hosts}"),
        Some((_, hosts)) => format!("{prefix}://***@{hosts}"),
        None => conn.to_string(),
    }
}

/// Cryptographically random hex for the initial encryption key, generated
/// passwords, access-key secrets, and backup-id suffixes. Drawn from the OS
/// CSPRNG — these become credentials, so a hash-table seed is not enough.
pub(crate) fn random_hex(bytes: usize) -> String {
    let mut buf = vec![0u8; bytes];
    getrandom::getrandom(&mut buf).expect("OS randomness unavailable");
    buf.iter().map(|b| format!("{b:02x}")).collect()
}

pub struct CouchbaseBootstrapper {
    cluster: Arc<Cluster>,
    /// The connection the cluster handle came from, for the checks that need
    /// more than DDL (bucket settings, the credential-encryption key).
    conn: CouchbaseConn,
    connection_string: String,
    bucket: String,
}

impl std::fmt::Debug for CouchbaseBootstrapper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CouchbaseBootstrapper")
            .field("connection_string", &redact(&self.connection_string))
            .field("bucket", &self.bucket)
            .finish()
    }
}

impl CouchbaseBootstrapper {
    /// Build from the configuration `serve` and `verify` load: the config file
    /// with the `EXTENDDB__*` environment overrides applied (a deployment can pass the
    /// password-bearing connection string only as
    /// `EXTENDDB__STORAGE__COUCHBASE__CONNECTION_STRING`) and the
    /// `[storage.couchbase]` checks. Reading the raw file instead made
    /// `init`/`destroy`/`migrate` act on the file's bucket, or on a silent
    /// `couchbase://localhost/extenddb` default.
    ///
    /// A PostgreSQL/SQLite-only flag on the command line is refused first, by name
    /// (`refuse_foreign_flags`), before any database work. The real argv is read
    /// rather than `_cli_args`, because upstream appends `--pg-pass` /
    /// `--extenddb-pass` to that copy from `EXTENDDB_PG_PASSWORD` /
    /// `EXTENDDB_APP_PASSWORD`, which an environment may set for every backend.
    pub async fn from_config(
        config_path: &str,
        _cli_args: &[String],
    ) -> Result<Self, StorageError> {
        refuse_foreign_flags(&std::env::args().collect::<Vec<_>>())?;
        let app = extenddb_config::load(config_path).map_err(|e| {
            StorageError::Internal(format!("cannot load config '{config_path}': {e:#}"))
        })?;
        let connection_string = app.storage.connection_config().to_string();
        let parsed = crate::conn::parse_url(&connection_string)?;
        let (bucket, username, password) = (parsed.bucket, parsed.username, parsed.password);

        // The connect every other command makes: knobs validated, the cluster's
        // CA trusted, and bounded by EXTENDDB_CONNECT_TIMEOUT_SECS (an
        // unreachable cluster used to hang init/destroy/migrate forever).
        // (That connect also sizes the GSI replicas for the init-time indexes.)
        let conn = CouchbaseConn::connect(&parsed.endpoint, &username, &password, &bucket).await?;

        Ok(Self {
            cluster: conn.cluster_handle(),
            conn,
            connection_string,
            bucket,
        })
    }

    /// Wait until the query service sees every catalog collection, which it
    /// does a few seconds after `CREATE COLLECTION`. A later migration that reads
    /// them (migration 2 lists the accounts) would otherwise find "keyspace not
    /// found".
    pub(crate) async fn wait_catalog_visible(&self) -> Result<(), OpError> {
        let started = std::time::Instant::now();
        for c in CATALOG_COLLECTIONS {
            loop {
                match self
                    .conn
                    .rows_consistent(&format!("SELECT RAW 1 FROM {} d LIMIT 1", self.catalog(c)))
                    .await
                {
                    Ok(_) => break,
                    Err(e)
                        if crate::catalog::is_keyspace_not_found(&e)
                            && started.elapsed() < std::time::Duration::from_secs(90) =>
                    {
                        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                    }
                    Err(e) => {
                        return Err(OpError::Internal(format!(
                            "{c}: {}",
                            crate::conn::untagged(&e)
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// A bootstrapper over an open connection, for the migration bodies: they
    /// run on the deployment the runner's target names, not on a config file.
    pub(crate) fn over(conn: CouchbaseConn, connection_string: &str) -> Self {
        Self {
            cluster: conn.cluster_handle(),
            bucket: conn.bucket_name().to_owned(),
            connection_string: connection_string.to_owned(),
            conn,
        }
    }

    /// Give every IAM user doc without one its `groups` list, which
    /// authorization reads by key instead of scanning `catalog.groups`, and
    /// complete a list missing a group that lists the user
    /// (`CouchbaseCatalogStore::backfill_group_lists`). A failure is reported
    /// and left to the next `migrate`, never fatal to this one. A user with no
    /// list, or a malformed one, is still authorized correctly from the scan.
    /// A user with a well-formed but SHORT list is not: authorization trusts
    /// the list, so the report says so (see the upgrade runbook, #271).
    async fn backfill_user_group_lists(&self) {
        match crate::catalog::CouchbaseCatalogStore::new(self.conn.clone())
            .backfill_group_lists()
            .await
        {
            Ok(done) => {
                tracing::info!(
                    "IAM user group lists: {} recorded, {} completed; {} skipped (malformed doc or key, \
                     still read by scan); {} still without a list after concurrent edits (still read by \
                     scan; re-run migrate)",
                    done.recorded,
                    done.completed,
                    done.skipped,
                    done.lost_race
                );
                if done.short_left > 0 {
                    tracing::warn!(
                        "{} IAM user(s) keep an incomplete group list after concurrent edits: \
                         authorization reads such a list without a scan, so those users miss the \
                         groups it lacks, Deny statements included — re-run migrate",
                        done.short_left
                    );
                }
            }
            Err(e) => tracing::warn!(
                "IAM user group lists not recorded or completed: {e:?}. A user with no list, or a \
                 malformed one, is still authorized from the scan (it needs the query and index \
                 services). A user whose list is well formed but missing a group is authorized \
                 from that list and misses that group's policies, Deny statements included, until \
                 migrate completes it — re-run migrate"
            ),
        }
    }

    async fn exec(&self, statement: &str) -> Result<(), OpError> {
        let mut result = self
            .cluster
            .query(statement.to_string(), None::<QueryOptions>)
            .await
            .map_err(op)?;
        let mut rows = Box::pin(result.rows::<Value>());
        while let Some(r) = rows.next().await {
            r.map_err(op)?;
        }
        Ok(())
    }

    /// Tolerate "already exists" so migrations are re-runnable. `init` still
    /// refuses to reuse a deployment — that check is in `create_catalog_db`.
    async fn exec_idempotent(&self, statement: &str) -> Result<(), OpError> {
        let mut last = None;
        for attempt in 0..20u64 {
            match self.exec(statement).await {
                Ok(()) => return Ok(()),
                Err(e) => {
                    let m = format!("{e:?}").to_lowercase();
                    if m.contains("already exists") || m.contains("duplicate") {
                        return Ok(());
                    }
                    // On a multi-node cluster a scope or collection created
                    // through one query node is not in another node's manifest
                    // for a moment: a CREATE COLLECTION or CREATE INDEX that
                    // lands there answers "not found" until it propagates.
                    if m.contains("not found in cb datastore")
                        || m.contains("scope not found")
                        || m.contains("keyspace not found")
                    {
                        last = Some(e);
                        tokio::time::sleep(std::time::Duration::from_millis(
                            500 * (attempt + 1).min(4),
                        ))
                        .await;
                        continue;
                    }
                    return Err(e);
                }
            }
        }
        Err(last.unwrap_or_else(|| OpError::Internal(format!("{statement}: did not converge"))))
    }

    /// `catalog.deleted_tables` and its primary index, for a deployment
    /// initialised before `init` created them (CB-27).
    async fn ensure_tombstones(&self) -> Result<(), OpError> {
        let ks = self.catalog(TOMBSTONES_COLLECTION);
        self.exec_idempotent(&format!("CREATE COLLECTION {ks}"))
            .await?;
        // A new collection takes a moment to become visible to the query service.
        tokio::time::sleep(std::time::Duration::from_secs(4)).await;
        self.exec_idempotent(&format!(
            "CREATE PRIMARY INDEX ON {ks}{}",
            crate::conn::index_replica_with()
        ))
        .await
    }

    /// Whether `catalog.deleted_tables` exists and carries a primary index.
    async fn tombstones_ready(&self) -> Result<bool, OpError> {
        let rows = self
            .rows(&format!(
                "SELECT RAW i.name FROM system:indexes i WHERE i.bucket_id = '{}' \
                 AND i.scope_id = '{CATALOG_SCOPE}' AND i.keyspace_id = '{TOMBSTONES_COLLECTION}' \
                 AND i.is_primary = TRUE",
                self.bucket
            ))
            .await?;
        Ok(!rows.is_empty())
    }

    async fn rows(&self, statement: &str) -> Result<Vec<Value>, OpError> {
        let mut result = self
            .cluster
            .query(statement.to_string(), None::<QueryOptions>)
            .await
            .map_err(op)?;
        let mut out = Vec::new();
        let mut rows = Box::pin(result.rows::<Value>());
        while let Some(r) = rows.next().await {
            out.push(r.map_err(op)?);
        }
        Ok(out)
    }

    fn catalog(&self, collection: &str) -> String {
        format!("`{}`.`{CATALOG_SCOPE}`.`{collection}`", self.bucket)
    }

    /// The `(scope, collection)` pairs the catalog's table documents record.
    /// A table with no `XScope`/`XCollection` lives in the shared `items`
    /// collection and is not listed here.
    async fn recorded_placements(&self) -> Result<Vec<(String, String)>, OpError> {
        let rows = self
            .rows(&format!(
                "SELECT t.XScope AS s, t.XCollection AS c FROM {} t \
                 WHERE t.XScope IS NOT MISSING AND t.XCollection IS NOT MISSING",
                self.catalog("tables")
            ))
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|v| {
                Some((
                    v.get("s")?.as_str()?.to_string(),
                    v.get("c")?.as_str()?.to_string(),
                ))
            })
            .collect())
    }

    /// Drop the per-account Couchbase users this backend created (R1B-08):
    /// exactly those named by a recorded `account_rbac_password#<id>` settings
    /// document (see [`our_rbac_users`]). Best effort: with no RBAC admin
    /// configured, or on a failed call, it says which users remain.
    async fn drop_account_rbac_users(&self) {
        let keys = self
            .rows(&format!(
                "SELECT RAW META(s).id FROM {} s WHERE META(s).id LIKE '{RBAC_PASSWORD_KEY_PREFIX}%' ESCAPE '\\\\'",
                self.catalog("settings")
            ))
            .await
            .unwrap_or_default()
            .into_iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect::<Vec<_>>();
        let users = our_rbac_users(&keys);
        if users.is_empty() {
            return;
        }
        let (Ok(admin), Ok(mgmt)) = (
            std::env::var("EXTENDDB_RBAC_ADMIN"),
            std::env::var("EXTENDDB_RBAC_MGMT_URL"),
        ) else {
            tracing::warn!(
                "destroy: Couchbase users {users:?} were created by this backend; set EXTENDDB_RBAC_ADMIN and \
                 EXTENDDB_RBAC_MGMT_URL to drop them, or drop them by hand"
            );
            return;
        };
        let Some((au, ap)) = admin.split_once(':') else {
            tracing::warn!(
                "destroy: EXTENDDB_RBAC_ADMIN must be user:pass; users {users:?} not dropped"
            );
            return;
        };
        if crate::conn::rbac_url_policy(
            &mgmt,
            crate::conn::env_flag("EXTENDDB_ALLOW_INSECURE_RBAC_URL"),
        ) == crate::conn::RbacUrlPolicy::Refuse
        {
            tracing::warn!(
                "destroy: EXTENDDB_RBAC_MGMT_URL is not https; users {users:?} not dropped"
            );
            return;
        }
        let http = match crate::conn::rbac_http_client() {
            Ok(c) => c,
            Err(e) => {
                tracing::warn!(
                    "destroy: cannot build the RBAC HTTP client ({e}); users {users:?} not dropped"
                );
                return;
            }
        };
        for user in users {
            let url = format!(
                "{}/settings/rbac/users/local/{user}",
                mgmt.trim_end_matches('/')
            );
            match http.delete(&url).basic_auth(au, Some(ap)).send().await {
                Ok(r) if r.status().is_success() || r.status().as_u16() == 404 => {
                    tracing::info!("destroy: dropped Couchbase user `{user}`");
                }
                Ok(r) => tracing::warn!(
                    "destroy: dropping Couchbase user `{user}` returned HTTP {}",
                    r.status()
                ),
                Err(e) => tracing::warn!("destroy: dropping Couchbase user `{user}` failed: {e}"),
            }
        }
    }

    /// The collections that exist in `scope` of this bucket.
    async fn collections_in_scope(&self, scope: &str) -> Result<Vec<String>, OpError> {
        let rows = self
            .rows(&format!(
                "SELECT RAW k.name FROM system:keyspaces k \
                 WHERE k.`bucket` = '{}' AND k.`scope` = '{scope}'",
                self.bucket
            ))
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect())
    }

    async fn scope_exists(&self, scope: &str) -> Result<bool, OpError> {
        let rows = self
            .rows(&format!(
                "SELECT RAW s.name FROM system:scopes s \
                 WHERE s.`bucket` = '{}' AND s.name = '{scope}'",
                self.bucket
            ))
            .await?;
        Ok(!rows.is_empty())
    }

    async fn put_doc(&self, collection: &str, key: &str, doc: Value) -> Result<(), OpError> {
        self.exec(&format!(
            "UPSERT INTO {} (KEY, VALUE) VALUES ('{}', {})",
            self.catalog(collection),
            key.replace('\'', "''"),
            doc
        ))
        .await
    }

    async fn get_doc(&self, collection: &str, key: &str) -> Result<Option<Value>, OpError> {
        let rows = self
            .rows(&format!(
                "SELECT RAW d FROM {} d USE KEYS '{}'",
                self.catalog(collection),
                key.replace('\'', "''")
            ))
            .await?;
        Ok(rows.into_iter().next())
    }

    fn items_data_ks(&self) -> String {
        format!("`{}`.`{DATA_SCOPE}`.`items`", self.bucket)
    }

    /// Create the v3.1 base `items` index (over the `_xdb` key fields) under `name`.
    /// Idempotent via [`Self::exec_idempotent`].
    async fn create_items_base_index(&self, name: &str) -> Result<(), OpError> {
        self.exec_idempotent(&format!(
            "CREATE INDEX `{name}` ON {} (`_xdb`.`tid`, `_xdb`.`pk`, `_xdb`.`sk`){}",
            self.items_data_ks(),
            crate::conn::index_replica_with()
        ))
        .await?;
        // The descending twin: the same keys with the sort column `DESC`, which
        // a ScanIndexForward=false Query is served from (Couchbase does not scan
        // an index in reverse). Created with its sibling, under `<name>_desc`.
        self.exec_idempotent(&format!(
            "CREATE INDEX `{}` ON {} (`_xdb`.`tid`, `_xdb`.`pk`, `_xdb`.`sk` DESC){}",
            crate::engine::desc_twin(name),
            self.items_data_ks(),
            crate::conn::index_replica_with()
        ))
        .await
    }

    /// Every index on the `items` collection, as `(name, index_key segments)`.
    async fn items_indexes(&self) -> Result<Vec<(String, Vec<String>)>, OpError> {
        let rows = self
            .rows(&format!(
                "SELECT name, index_key FROM system:indexes \
                 WHERE bucket_id = '{}' AND scope_id = '{DATA_SCOPE}' AND keyspace_id = 'items'",
                self.bucket
            ))
            .await?;
        Ok(rows
            .into_iter()
            .filter_map(|r| {
                let name = r.get("name")?.as_str()?.to_string();
                // Only this backend's own generated names: a foreign index on
                // `data.items` is never a migration candidate.
                if !is_our_index(&name, DATA_SCOPE, "items", &[]) {
                    return None;
                }
                let keys = r
                    .get("index_key")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|k| k.as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                Some((name, keys))
            })
            .collect())
    }

    /// The names of pre-3.1 base indexes on `items` (old `_tid`/`_pk`/`_sk` layout).
    async fn legacy_items_indexes(&self) -> Result<Vec<String>, OpError> {
        Ok(self
            .items_indexes()
            .await?
            .into_iter()
            .filter(|(_, keys)| is_legacy_items_index(keys))
            .map(|(name, _)| name)
            .collect())
    }

    /// Wait (bounded) for an `items` index to reach `online`, so the base-index
    /// migration drops the old index only once the new one serves. Fails CLOSED:
    /// a timeout is an error, and so is a failed `system:indexes` read, so the
    /// migration neither drops anything nor records itself done (R1B-11).
    async fn wait_items_index_online(&self, name: &str) -> Result<(), OpError> {
        for attempt in 0..ITEMS_INDEX_WAIT_ATTEMPTS {
            let rows = self
                .rows(&format!(
                    "SELECT RAW state FROM system:indexes WHERE bucket_id = '{}' \
                     AND scope_id = '{DATA_SCOPE}' AND keyspace_id = 'items' AND name = '{name}'",
                    self.bucket
                ))
                .await?;
            let online = rows.iter().any(|s| s.as_str() == Some("online"));
            match index_wait_step(online, attempt, ITEMS_INDEX_WAIT_ATTEMPTS) {
                IndexWaitStep::Online => return Ok(()),
                IndexWaitStep::TimedOut => break,
                IndexWaitStep::Retry => {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
            }
        }
        Err(OpError::Internal(format!(
            "items index `{name}` did not come online within {} s; nothing was dropped, re-run `migrate` once it is online",
            ITEMS_INDEX_WAIT_ATTEMPTS * 2
        )))
    }

    /// Bring the base `items` index to the v3.1 `_xdb` layout, build-new-then-drop-old
    /// so a serving query path always has a correct base index (#101). Idempotent: a
    /// fresh or already-migrated deployment has no legacy index and this just ensures
    /// the canonical index exists.
    async fn migrate_base_items_index(&self) -> Result<(), OpError> {
        let legacy = self.legacy_items_indexes().await?;
        if legacy.iter().any(|n| n == BASE_ITEMS_INDEX) {
            // The canonical name holds a pre-3.1 index — N1QL can't CREATE over it.
            // Stage the v3.1 definition under a temp name, drop the stale canonical,
            // recreate the canonical, then drop the temp.
            let tmp = format!("{BASE_ITEMS_INDEX}_v31");
            self.create_items_base_index(&tmp).await?;
            self.wait_items_index_online(&tmp).await?;
            self.exec_idempotent(&format!(
                "DROP INDEX `{BASE_ITEMS_INDEX}` ON {}",
                self.items_data_ks()
            ))
            .await?;
            self.create_items_base_index(BASE_ITEMS_INDEX).await?;
            self.wait_items_index_online(BASE_ITEMS_INDEX).await?;
            for n in [tmp.clone(), crate::engine::desc_twin(&tmp)] {
                self.exec_idempotent(&format!("DROP INDEX `{n}` ON {}", self.items_data_ks()))
                    .await?;
            }
        } else {
            self.create_items_base_index(BASE_ITEMS_INDEX).await?;
        }
        // Drop any OTHER (differently-named) legacy base indexes once the v3.1 one serves.
        if legacy.iter().any(|n| n != BASE_ITEMS_INDEX) {
            self.wait_items_index_online(BASE_ITEMS_INDEX).await?;
            for name in legacy.iter().filter(|n| *n != BASE_ITEMS_INDEX) {
                self.exec_idempotent(&format!("DROP INDEX `{name}` ON {}", self.items_data_ks()))
                    .await?;
            }
        }
        Ok(())
    }
}

impl CouchbaseBootstrapper {
    // The runner-less lifecycle of the pinned `Bootstrapper`. ExtendDB main moved
    // migrations to the shared runner (`extenddb_storage::migrations`), so these
    // are no longer trait members; they stay callable here for the migration port.
    pub async fn run_catalog_migrations(&self) -> Result<(), OpError> {
        for c in CATALOG_COLLECTIONS {
            self.exec_idempotent(&format!(
                "CREATE COLLECTION `{}`.`{CATALOG_SCOPE}`.`{c}`",
                self.bucket
            ))
            .await?;
        }
        // The tombstone collection is created by the engine on first use too; it
        // is created here as well so a serving user without scope_admin never
        // has to (the query service refuses CREATE COLLECTION to such a user).
        self.exec_idempotent(&format!(
            "CREATE COLLECTION `{}`.`{CATALOG_SCOPE}`.`{}`",
            self.bucket,
            crate::engine::TOMBSTONES
        ))
        .await?;
        // Collections take a moment to become queryable before indexing.
        tokio::time::sleep(std::time::Duration::from_secs(4)).await;
        for c in CATALOG_COLLECTIONS {
            self.exec_idempotent(&format!(
                "CREATE PRIMARY INDEX ON `{}`.`{CATALOG_SCOPE}`.`{c}`{}",
                self.bucket,
                crate::conn::index_replica_with()
            ))
            .await?;
        }
        // Read before writing anything: a catalog with no `catalog_version` doc has
        // never completed a catalog migration (`init` on a fresh catalog), so it holds
        // no resource-tag policies to rewrite. An existing catalog being upgraded
        // by `migrate` already has the doc and gets no resource-tag marker here.
        let version_doc_present = self.get_doc("settings", VERSION_DOC).await?.is_some();
        for (key, doc) in catalog_settings_docs(version_doc_present) {
            self.put_doc("settings", key, doc).await?;
        }
        Ok(())
    }

    pub async fn run_data_migrations(&self) -> Result<(), OpError> {
        // Never migrate (or re-stamp) a catalog a newer build owns (CB-61, CB-52).
        crate::storage_format::check(&self.conn)
            .await
            .map_err(OpError::Internal)?;
        // Under ExtendDB main the secrets are brought to its format by
        // migration 1 (`secrets::bring_secrets_to_main_format`).
        self.backfill_user_group_lists().await;
        self.ensure_tombstones().await?;
        for c in DATA_COLLECTIONS {
            self.exec_idempotent(&format!(
                "CREATE COLLECTION `{}`.`{DATA_SCOPE}`.`{c}`",
                self.bucket
            ))
            .await?;
        }
        // The lazily created ones too (see `LAZY_DATA_COLLECTIONS`), for the same
        // reason: the serving user may not hold scope_admin.
        for c in LAZY_DATA_COLLECTIONS {
            self.exec_idempotent(&format!(
                "CREATE COLLECTION `{}`.`{DATA_SCOPE}`.`{c}`",
                self.bucket
            ))
            .await?;
        }
        tokio::time::sleep(std::time::Duration::from_secs(4)).await;
        for c in DATA_COLLECTIONS {
            // `items` is served entirely by `idx_items_tid_pk_sk` (base-table
            // Scan/Query, all `_xdb.tid`-scoped) and the per-GSI indexes, so a
            // primary index on it is redundant — it would only add write
            // maintenance on the largest collection and let an ad-hoc query
            // that forgets the `_xdb.tid` filter silently O(collection)-scan
            // every table at once. The other data collections keep their
            // primary: the stream-record and idempotency janitors sweep by
            // `ts` / `created_at` with no `_tid` predicate, and rely on it.
            // `txn_atr` is only ever read by key, by the query service.
            if *c == "items" || *c == "txn_atr" {
                continue;
            }
            self.exec_idempotent(&format!(
                "CREATE PRIMARY INDEX ON `{}`.`{DATA_SCOPE}`.`{c}`{}",
                self.bucket,
                crate::conn::index_replica_with()
            ))
            .await?;
        }

        // The index Query and Scan actually ride. Without it a sort-key
        // range condition degrades to a primary scan of every item in the
        // bucket, filtered in memory — correct, and O(collection) instead of
        // O(range). Measured at ~19x the cost of a point read before this
        // index existed. On a pre-3.1 deployment this also rebuilds the base
        // index from the old top-level `_tid`/`_pk`/`_sk` layout to `_xdb`
        // (build-new-then-drop-old) — see `migrate_base_items_index` (#101).
        self.migrate_base_items_index().await?;

        // The partial index CreateBackup's adopt pass rides to find the
        // `_xdb.tid`-less documents (phone/native edits, pre-3.1 documents) the
        // pass above cannot see, without a primary index or the sequential-scan
        // privilege. Steady state it holds nothing. (Older deployments get it
        // lazily from the first backup — see `ensure_untid_index`.)
        self.exec_idempotent(&crate::engine::untid_index_ddl(&self.items_data_ks()))
            .await?;

        // Stream reads are always shard-scoped and ordered by sequence.
        self.exec_idempotent(&format!(
            "CREATE INDEX `idx_stream_shard_seq` ON `{}`.`{DATA_SCOPE}`.`stream_records` \
                 (`_tid`, `shard_id`, `seq`){}",
            self.bucket,
            crate::conn::index_replica_with()
        ))
        .await?;

        // The retention janitor sweeps every shard by age; without this it
        // primary-scans all stream records each cycle. (Older deployments
        // get it lazily from the janitor.)
        self.exec_idempotent(&format!(
            "CREATE INDEX `idx_stream_ts` ON `{}`.`{DATA_SCOPE}`.`stream_records` (`ts`){}",
            self.bucket,
            crate::conn::index_replica_with()
        ))
        .await?;

        // Record the layout version now migrated to, so a later start does not
        // re-run migrations (init also writes it via run_catalog_migrations). This
        // is the data-side migration's final step, so it lands only after the
        // base-index rebuild above succeeded.
        self.put_doc(
            "settings",
            VERSION_DOC,
            serde_json::json!({ "version": CATALOG_VERSION }),
        )
        .await?;
        // The storage format goes last of all: a crash before it leaves the
        // catalog without the document (legacy, served by every build) and the
        // next `migrate` records it (`pending_data_migrations` reports it).
        crate::storage_format::record(&self.conn)
            .await
            .map_err(OpError::Internal)?;

        Ok(())
    }

    pub async fn pending_data_migrations(&self) -> Result<Vec<String>, OpError> {
        // `migrate` calls this before it writes anything, so a catalog that a
        // newer build owns stops it here, with the reason, rather than being
        // "migrated" back to this build's version (CB-61).
        crate::storage_format::check(&self.conn)
            .await
            .map_err(OpError::Internal)?;
        let mut pending = Vec::new();
        if crate::storage_format::needs_recording(&self.conn)
            .await
            .map_err(OpError::Internal)?
        {
            pending.push(format!(
                "record storage format {} in the catalog (a build that does not know it then \
                 refuses to start)",
                crate::storage_format::STORAGE_FORMAT
            ));
        }
        // A key rotation in progress: `migrate --yes` re-encrypts stored secrets
        // under the current key (run_data_migrations).
        if crate::conn::previous_encryption_key()
            .ok()
            .flatten()
            .is_some()
        {
            pending.push(
                "re-encrypt stored secrets under the current credential-encryption key \
                 (EXTENDDB_ENCRYPTION_KEY_PREVIOUS is set)"
                    .to_string(),
            );
        }
        // Access keys whose secret is not bound to account and principal (S1-01).
        match crate::conn::count_legacy_access_keys(&self.conn).await {
            Ok(c) if c.legacy() > 0 => pending.push(format!(
                "bind {} legacy access-key secret(s) to their account and principal \
                 ({} id-only ciphertext, {} plaintext)",
                c.legacy(),
                c.legacy_encrypted,
                c.legacy_plaintext
            )),
            Ok(_) => {}
            Err(e) => tracing::warn!("legacy access keys not counted: {e}"),
        }
        // A deployment initialised before `init` created `catalog.deleted_tables`
        // and its primary index (CB-27): the table janitor cannot sweep without it.
        if !self.tombstones_ready().await? {
            pending.push(
                "create `catalog.deleted_tables` and its primary index \
                 (the table janitor's scan of DeleteTable cleanups)"
                    .to_string(),
            );
        }
        // IAM users whose group memberships predate the `groups` list on the
        // user doc (authorization reads their groups by scan until it is
        // recorded), or whose list misses a group that lists them (an add
        // served by an older release during a rolling upgrade): run_data_migrations.
        match crate::catalog::CouchbaseCatalogStore::new(self.conn.clone())
            .count_users_needing_group_list()
            .await
        {
            Ok(n) if n > 0 => pending.push(format!(
                "record or complete the group memberships of {n} IAM user(s) on their user docs, so \
                 authorization reads them by key instead of scanning catalog.groups"
            )),
            Ok(_) => {}
            Err(e) => tracing::warn!("IAM users without a group list not counted: {e:?}"),
        }
        // A pre-3.1 base `items` index over the old `_tid`/`_pk`/`_sk` layout: rebuild
        // it for the v3.1 `_xdb` fields (build-new-then-drop-old) — see #101.
        if !self.legacy_items_indexes().await?.is_empty() {
            pending.push(
                "rebuild the base `items` index for the v3.1 `_xdb` key layout \
                 (drop the pre-3.1 `_tid`/`_pk`/`_sk` base index)"
                    .to_string(),
            );
        }
        Ok(pending)
    }

    pub async fn is_catalog_initialized(&self) -> Result<bool, OpError> {
        if !self.scope_exists(CATALOG_SCOPE).await? {
            return Ok(false);
        }
        Ok(self
            .get_doc("settings", VERSION_DOC)
            .await
            .unwrap_or(None)
            .is_some())
    }

    pub async fn read_catalog_version(&self) -> Result<Option<String>, OpError> {
        Ok(self.get_doc("settings", VERSION_DOC).await?.and_then(|d| {
            d.get("version")
                .and_then(|v| v.as_str())
                .map(str::to_string)
        }))
    }

    pub fn expected_catalog_version(&self) -> String {
        CATALOG_VERSION.to_string()
    }
}

#[async_trait::async_trait]
impl Bootstrapper for CouchbaseBootstrapper {
    async fn ensure_app_user(&self) -> Result<(), OpError> {
        // `init` calls this before any DDL, while `bootstrap_encryption_key` only
        // runs after every scope and collection exists. Check the key here too, so
        // a missing or malformed key fails init with nothing created — otherwise
        // the half-built scopes make every later `init` refuse the bucket as
        // "already initialised". An existing deployment is left to
        // `create_catalog_db`, which reports that accurately.
        if self.scope_exists(CATALOG_SCOPE).await? {
            return Ok(());
        }
        // ExtendDB main generates the catalog key at init, like every backend, and
        // `extenddb encryption-key switch --key-file` moves it out of the cluster
        // afterwards, so no key has to exist before init.
        // Bucket settings under which Couchbase silently breaks the DynamoDB
        // contract (native expiry, eviction, unsatisfiable durability, deferred
        // index builds) are refused here, before anything is created.
        match self.conn.bucket_problems().await {
            Ok(p) if p.is_empty() => Ok(()),
            Ok(p) => Err(OpError::Internal(format!(
                "bucket `{}` is not safe for ExtendDB (nothing was created): {}",
                self.bucket,
                p.join("; ")
            ))),
            Err(e) => {
                tracing::warn!("bucket settings preflight skipped: {e}");
                Ok(())
            }
        }
    }

    async fn grant_app_role_to_admin(&self) -> Result<(), OpError> {
        Ok(())
    }

    async fn create_catalog_db(&self) -> Result<(), OpError> {
        // Mirrors PostgreSQL's "CREATE DATABASE fails if present", which
        // `init` relies on to stop a second concurrent run. A `catalog` scope
        // that carries this backend's version document is an existing
        // deployment (`migrate --yes` brings it forward); one without it holds
        // someone else's data under a name this backend uses, and is refused
        // by name rather than adopted. One bucket holds one deployment.
        if self.scope_exists(CATALOG_SCOPE).await? {
            return Err(OpError::AlreadyExists(
                if self.is_catalog_initialized().await? {
                    format!(
                        "scope `{CATALOG_SCOPE}` in bucket `{}` already holds an ExtendDB catalog; \
                     this deployment is already initialised (run `migrate --yes` to bring it forward)",
                        self.bucket
                    )
                } else {
                    format!(
                        "scope `{CATALOG_SCOPE}` already exists in bucket `{}` and holds no ExtendDB \
                     catalog version document: it is not this backend's, so nothing is created or \
                     touched; use an empty bucket",
                        self.bucket
                    )
                },
            ));
        }
        self.exec(&format!("CREATE SCOPE `{}`.`{CATALOG_SCOPE}`", self.bucket))
            .await
    }

    async fn create_data_db(&self) -> Result<(), OpError> {
        // `create_catalog_db` runs first, so a `data` scope found here is a
        // foreign one (this backend creates the two together): refused, not
        // adopted.
        if self.scope_exists(DATA_SCOPE).await? {
            return Err(OpError::AlreadyExists(format!(
                "scope `{DATA_SCOPE}` already exists in bucket `{}` without this backend's catalog: \
                 it is not this backend's, so nothing is created or touched; use an empty bucket",
                self.bucket
            )));
        }
        self.exec(&format!("CREATE SCOPE `{}`.`{DATA_SCOPE}`", self.bucket))
            .await
    }

    async fn record_data_connection(&self) -> Result<(), OpError> {
        self.put_doc(
            "settings",
            "data_connection",
            serde_json::json!({
                "bucket": self.bucket,
                "scope": DATA_SCOPE,
                "endpoint": redact(&self.connection_string),
            }),
        )
        .await
    }

    async fn bootstrap_encryption_key(&self) -> Result<(), OpError> {
        // The catalog key: the `value` of the `encryption_key` setting, which
        // `load_secret_keys` reads. A catalog migration 1 already brought forward
        // has it; init writes one only when there is none. A catalog that
        // `encryption-key switch` finished keeps its key in a ring and has no row on
        // purpose. Both are `settle_key_row`'s `Keep`: it reads over KV and writes
        // with an insert, so neither a false miss nor a second runner overwrites a
        // key, and the key never enters SQL++ text (a query error echoes it).
        if crate::conn::external_encryption_key()
            .ok()
            .flatten()
            .is_some()
        {
            tracing::warn!(
                "EXTENDDB_ENCRYPTION_KEY is no longer read: ExtendDB keeps the catalog key in the \
                 catalog, and `extenddb encryption-key switch --key-file` moves it out"
            );
        }
        let wrote = crate::secrets::settle_key_row(&self.conn, None, || {
            extenddb_storage::bootstrapper::helpers::generate_encryption_key()
        })
        .await
        .map_err(OpError::Internal)?;
        if matches!(wrote, Some((_, crate::secrets::KeyRowPlan::Generate))) {
            tracing::warn!(
                "generated the credential-encryption key and stored it in the catalog \
                 (catalog.settings.encryption_key), in the same bucket as the access-key secrets \
                 it protects; anyone who can read the catalog scope can read those secrets. Run \
                 `extenddb encryption-key switch --key-file <file>` to move it out"
            );
        }
        Ok(())
    }

    async fn bootstrap_default_account(&self) -> Result<(), OpError> {
        if self.get_doc("accounts", "default").await?.is_some() {
            return Ok(());
        }
        self.put_doc(
            "accounts",
            "default",
            serde_json::json!({ "account_id": "123456789012", "name": "default" }),
        )
        .await
    }

    async fn bootstrap_admin_user(
        &self,
        user: Option<&str>,
        pass: Option<&str>,
    ) -> Result<AdminBootstrapResult, OpError> {
        let username = user.unwrap_or("admin").to_string();
        let from_env = user.is_some() || pass.is_some();

        if self.get_doc("admins", &username).await?.is_some() {
            return Ok(AdminBootstrapResult {
                username,
                generated_password: None,
                already_existed: true,
                from_env,
            });
        }

        let (password, generated) = match pass {
            Some(p) => (p.to_string(), None),
            None => {
                let p = random_hex(12);
                (p.clone(), Some(p))
            }
        };

        // Stored bcrypt-hashed, the same format the AdminStore verifies
        // and change_admin_password writes. (Documents from before the
        // bcrypt move are upgraded on first verify.)
        let hash = bcrypt::hash(&password, bcrypt::DEFAULT_COST)
            .map_err(|e| OpError::Internal(format!("bcrypt: {}", crate::conn::untagged(&e))))?;
        self.put_doc(
            "admins",
            &username,
            serde_json::json!({ "username": username, "password_hash": hash }),
        )
        .await?;

        Ok(AdminBootstrapResult {
            username,
            generated_password: generated,
            already_existed: false,
            from_env,
        })
    }

    async fn list_table_names(&self) -> Result<Vec<String>, OpError> {
        let rows = self
            .rows(&format!(
                "SELECT RAW t.name FROM {} t",
                self.catalog("tables")
            ))
            .await
            .unwrap_or_default();
        Ok(rows
            .into_iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect())
    }

    async fn get_data_db_name(&self) -> Result<Option<String>, OpError> {
        Ok(Some(format!("{}/{DATA_SCOPE}", self.bucket)))
    }

    async fn drop_databases(&self, _data_db: &str) -> Result<(), OpError> {
        // `destroy` drops only what this backend recorded creating: the
        // `items` collection, each table's recorded `XScope`/`XCollection`,
        // and the `catalog` scope; the `data` scope goes only if nothing else
        // is left in it. It refuses (no `--force`) unless a catalog version
        // document proves the catalog is this backend's. See
        // [`destroy_decision`].
        let catalog_present = self.scope_exists(CATALOG_SCOPE).await?;
        let version_present = catalog_present
            && self
                .get_doc("settings", VERSION_DOC)
                .await
                .unwrap_or(None)
                .is_some();
        let (recorded, data_collections) = if version_present {
            (
                self.recorded_placements().await?,
                if self.scope_exists(DATA_SCOPE).await? {
                    self.collections_in_scope(DATA_SCOPE).await?
                } else {
                    Vec::new()
                },
            )
        } else {
            (Vec::new(), Vec::new())
        };
        let plan = match destroy_decision(
            catalog_present,
            version_present,
            &data_collections,
            &recorded,
        ) {
            DestroyDecision::Refuse(why) => {
                return Err(OpError::Internal(format!(
                    "{why} (bucket `{}`): nothing was dropped",
                    self.bucket
                )));
            }
            DestroyDecision::Drop(plan) => plan,
        };
        // The per-account Couchbase users this backend created go first: the
        // catalog document recording each one is dropped with the catalog.
        self.drop_account_rbac_users().await;
        for scope in &plan.account_scopes {
            if !self.scope_exists(scope).await? {
                continue;
            }
            let present = self.collections_in_scope(scope).await?;
            if account_scope_is_ours(scope, &present, &recorded) {
                self.exec_idempotent(&format!("DROP SCOPE `{}`.`{scope}`", self.bucket))
                    .await?;
            } else {
                // Something in the scope is not a recorded table collection:
                // drop only what this backend recorded.
                for coll in present
                    .iter()
                    .filter(|c| recorded.iter().any(|(s, rc)| s == scope && rc == *c))
                {
                    self.exec_idempotent(&format!(
                        "DROP COLLECTION `{}`.`{scope}`.`{coll}`",
                        self.bucket
                    ))
                    .await?;
                }
            }
        }
        if plan.drop_data_scope {
            if self.scope_exists(DATA_SCOPE).await? {
                self.exec_idempotent(&format!("DROP SCOPE `{}`.`{DATA_SCOPE}`", self.bucket))
                    .await?;
            }
        } else {
            for coll in &plan.data_collections {
                self.exec_idempotent(&format!(
                    "DROP COLLECTION `{}`.`{DATA_SCOPE}`.`{coll}`",
                    self.bucket
                ))
                .await?;
            }
        }
        // The catalog goes last: it is the record a retry needs.
        self.exec_idempotent(&format!("DROP SCOPE `{}`.`{CATALOG_SCOPE}`", self.bucket))
            .await?;
        Ok(())
    }

    fn catalog_database_name(&self) -> String {
        format!("{}/{CATALOG_SCOPE}", self.bucket)
    }

    fn endpoint_info(&self) -> String {
        redact(&self.connection_string)
    }

    fn catalog_connection_url(&self) -> String {
        redact(&self.connection_string)
    }

    /// The runner connects with the target's location, so it carries the
    /// connection string with its credentials (`Target`'s `Debug` hides it).
    fn init_target(&self) -> extenddb_storage::migrations::Target {
        extenddb_storage::migrations::Target::at(self.connection_string.clone())
    }

    fn generate_backend_config_section(&self) -> String {
        let from_env = std::env::var(CONN_ENV).is_ok_and(|v| v == self.connection_string);
        render_config_section(&self.connection_string, from_env)
    }
}

/// The environment override that carries the whole connection string.
const CONN_ENV: &str = "EXTENDDB__STORAGE__COUCHBASE__CONNECTION_STRING";

/// `user:pass@hosts` -> `user@hosts`; a string without a password is unchanged.
fn strip_password(conn: &str) -> String {
    let Some((scheme, rest)) = conn.split_once("://") else {
        return conn.to_string();
    };
    match rest.rsplit_once('@') {
        Some((creds, hosts)) => {
            let user = creds.split_once(':').map_or(creds, |(u, _)| u);
            format!("{scheme}://{user}@{hosts}")
        }
        None => conn.to_string(),
    }
}

/// The `[storage.couchbase]` text `init` writes (S1-09). The value is
/// TOML-escaped (a `"` or `\` in the password no longer corrupts the file or
/// injects keys). When the connection string came from the environment, the
/// password is left out of the file: the same variable supplies it at serve
/// time, and the loader still reads a literal one when the operator wrote it.
pub(crate) fn render_config_section(conn: &str, from_env: bool) -> String {
    let (value, note) = if from_env {
        (
            strip_password(conn),
            format!(
                "# The password is not stored here: set {CONN_ENV} (the full connection string) when serving.\n"
            ),
        )
    } else {
        (conn.to_string(), String::new())
    };
    format!(
        "[storage.couchbase]\n{note}connection_string = {}\n",
        toml::Value::String(value)
    )
}

/// `catalog.settings` key prefix of the document recorded (before the user is
/// created) for each per-account Couchbase user this backend provisions.
pub(crate) const RBAC_PASSWORD_KEY_PREFIX: &str = "account_rbac_password#";

/// The Couchbase users `destroy` may drop: for each recorded settings key
/// `account_rbac_password#<12 digits>`, the user `xdb_acct_<12 digits>` the
/// backend names. A key or user that does not match that shape is never
/// returned, so a foreign user (even one named `xdb_acct_x`) is left alone.
pub(crate) fn our_rbac_users(setting_keys: &[String]) -> Vec<String> {
    let mut users: Vec<String> = setting_keys
        .iter()
        .filter_map(|k| k.strip_prefix(RBAC_PASSWORD_KEY_PREFIX))
        .filter(|id| id.len() == 12 && id.bytes().all(|b| b.is_ascii_digit()))
        .map(|id| format!("xdb_acct_{id}"))
        .collect();
    users.sort();
    users.dedup();
    users
}

/// The user DeleteAccount must drop for `account_id`: `Some` only when the id
/// has the backend's 12-digit shape and a password document is recorded (so
/// this backend created the user). Anything else is left alone.
pub(crate) fn account_rbac_user_to_drop(
    account_id: &str,
    has_password_doc: bool,
) -> Option<String> {
    if !has_password_doc {
        return None;
    }
    our_rbac_users(&[format!("{RBAC_PASSWORD_KEY_PREFIX}{account_id}")])
        .into_iter()
        .next()
}

/// A table id as the backend generates it: 32 lowercase hex characters.
fn is_tid(s: &str) -> bool {
    s.len() == 32
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// An index name the backend generates from a table id: a GSI/LSI/vector index
/// `idx_<tid>_<rest>` or the TTL index `idx_ttl_<tid>`.
fn is_tid_index_name(name: &str) -> bool {
    if let Some(t) = name.strip_prefix("idx_ttl_") {
        return is_tid(t);
    }
    name.strip_prefix("idx_")
        .and_then(|r| r.split_once('_'))
        .is_some_and(|(t, rest)| is_tid(t) && !rest.is_empty())
}

/// THE predicate deciding whether an index belongs to this backend (Ola, Ola-2,
/// S1-07). `scope`/`coll` is the indexed keyspace, `recorded` the
/// `(scope, collection)` placements in the catalog. An index is ours only when
/// BOTH the keyspace and the name are ours:
///
/// * `data.items`: `idx_items_*` (base index, its `_v31` stage, adopt index) or
///   a table-id index (`idx_<32-hex>_*`, `idx_ttl_<32-hex>`);
/// * `data.stream_records`: `idx_stream_shard_seq`, `idx_stream_ts`;
/// * a recorded table collection: `idx_<collection>_pk_sk`/`_untid` or a
///   table-id index;
/// * nothing else: not `_default`, not another application's collection, not an
///   unrecorded `t_<hex>` collection of another instance.
///
/// A `_desc` twin follows its sibling.
pub(crate) fn is_our_index(
    name: &str,
    scope: &str,
    coll: &str,
    recorded: &[(String, String)],
) -> bool {
    let base = name.strip_suffix("_desc").unwrap_or(name);
    if scope == DATA_SCOPE && coll == "items" {
        return base.starts_with("idx_items_") || is_tid_index_name(base);
    }
    if scope == DATA_SCOPE && coll == "stream_records" {
        return matches!(name, "idx_stream_shard_seq" | "idx_stream_ts");
    }
    if recorded.iter().any(|(s, c)| s == scope && c == coll) {
        return base == format!("idx_{coll}_pk_sk")
            || base == format!("idx_{coll}_untid")
            || base == format!("idx_{coll}_legacy")
            || is_tid_index_name(base);
    }
    false
}

/// True when every collection of account scope `scope` is a recorded table
/// collection, so `destroy` may drop the scope whole; otherwise only the
/// recorded collections go and the scope stays (S1-07).
pub(crate) fn account_scope_is_ours(
    scope: &str,
    collections: &[String],
    recorded: &[(String, String)],
) -> bool {
    collections
        .iter()
        .all(|c| recorded.iter().any(|(s, rc)| s == scope && rc == c))
}

/// What `destroy` will do.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum DestroyDecision {
    /// Touch nothing; the message says what was found and why.
    Refuse(String),
    Drop(DestroyPlan),
}

#[derive(Debug, PartialEq, Eq, Default)]
pub(crate) struct DestroyPlan {
    /// Recorded per-account scopes (tier 3), dropped whole.
    pub account_scopes: Vec<String>,
    /// Collections in `data` this backend recorded creating (`items` and the
    /// recorded per-table collections), and that exist.
    pub data_collections: Vec<String>,
    /// True only when `data` holds nothing but those collections.
    pub drop_data_scope: bool,
}

/// Decide what `destroy` may drop. Pure, so it is unit-tested.
///
/// A `catalog` scope, even with a `settings` collection, is not proof of
/// ownership; only a catalog version document is. `recorded` is the
/// `(scope, collection)` pairs from the catalog's table documents;
/// `data_collections` is what exists in the `data` scope now. Anything in
/// `data` that is not one of the backend's own fixed collections
/// ([`is_backend_data_collection`]) or recorded is foreign: it is left alone and the
/// `data` scope survives.
pub(crate) fn destroy_decision(
    catalog_present: bool,
    version_doc_present: bool,
    data_collections: &[String],
    recorded: &[(String, String)],
) -> DestroyDecision {
    if !catalog_present {
        return DestroyDecision::Refuse(format!(
            "no `{CATALOG_SCOPE}` scope exists, so there is no record of what this backend created; \
             the `{DATA_SCOPE}` scope may belong to another application and is not touched"
        ));
    }
    if !version_doc_present {
        return DestroyDecision::Refuse(format!(
            "scope `{CATALOG_SCOPE}` holds no ExtendDB catalog version document, so it is not proven to be \
             this backend's (an interrupted `init` is also refused: remove its scopes by hand)"
        ));
    }
    let mut account_scopes: Vec<String> = recorded
        .iter()
        .filter(|(s, _)| s != DATA_SCOPE)
        .map(|(s, _)| s.clone())
        .collect();
    account_scopes.sort();
    account_scopes.dedup();
    let ours = |c: &str| {
        is_backend_data_collection(c) || recorded.iter().any(|(s, rc)| s == DATA_SCOPE && rc == c)
    };
    let data_collections_ours: Vec<String> = data_collections
        .iter()
        .filter(|c| ours(c))
        .cloned()
        .collect();
    let drop_data_scope = data_collections.iter().all(|c| ours(c));
    DestroyDecision::Drop(DestroyPlan {
        account_scopes,
        data_collections: data_collections_ours,
        drop_data_scope,
    })
}

/// One Couchbase bucket / scope / collection name.
fn is_couchbase_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 251
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '%' | '-'))
}

/// A plain identifier, or `bucket/scope` (how this backend names the data database).
fn valid_qualified_identifier(name: &str) -> bool {
    match name.split_once('/') {
        Some((bucket, scope)) => is_couchbase_identifier(bucket) && is_couchbase_identifier(scope),
        None => is_couchbase_identifier(name),
    }
}

#[derive(Debug, Default)]
pub struct CouchbaseOperations;

impl OperationsEngine for CouchbaseOperations {
    fn parse_connection_string(&self, conn: &str) -> Result<ConnectionParts, StorageError> {
        let rest = conn
            .strip_prefix("couchbases://")
            .or_else(|| conn.strip_prefix("couchbase://"))
            .ok_or_else(|| {
                StorageError::Internal(
                    "connection string must start with couchbase:// or couchbases://".into(),
                )
            })?;
        let host = rest.split(['/', '?']).next().unwrap_or(rest);
        // The bucket is the connection string's "database" component: the part
        // after the host's `/`, before any `?params`. Reporting it is what gives
        // `verify`'s "Catalog database:" line a value instead of a blank (#179).
        let bucket = rest
            .split('?')
            .next()
            .unwrap_or(rest)
            .split_once('/')
            .map_or("", |(_, b)| b);
        // Couchbase resolves service ports from cluster topology, so the
        // per-service port is not part of the connection string.
        Ok(ConnectionParts {
            host: host.to_string(),
            port: 0,
            user: String::new(),
            password: String::new(),
            database: bucket.to_string(),
        })
    }

    fn redact_connection_string(&self, conn: &str) -> String {
        redact(conn)
    }

    // Argument order is the trait's `(name, label)`; `destroy` passes the data
    // database exactly as `get_data_db_name` reports it, `<bucket>/<scope>`.
    fn validate_identifier(&self, name: &str, label: &str) -> Result<(), StorageError> {
        if valid_qualified_identifier(name) {
            Ok(())
        } else {
            Err(StorageError::Internal(format!(
                "invalid {label} `{name}`: Couchbase identifiers allow alphanumerics, \
                 '_', '%' and '-', up to 251 characters (as `name` or `bucket/scope`)"
            )))
        }
    }

    /// The engine reads no runtime setting from the catalog, so no key has a
    /// default to show.
    fn setting_default(&self, _key: &str) -> Option<String> {
        None
    }

    fn is_sensitive_key(&self, key: &str) -> bool {
        let k = key.to_lowercase();
        ["password", "secret", "key", "token", "credential"]
            .iter()
            .any(|s| k.contains(s))
    }
}

pub struct CouchbaseDiagnostics {
    conn: CouchbaseConn,
}

impl CouchbaseDiagnostics {
    pub fn new(conn: CouchbaseConn) -> Self {
        Self { conn }
    }
}

impl DiagnosticsStore for CouchbaseDiagnostics {
    fn count_tables(&self) -> Pin<Box<dyn Future<Output = Result<i64, DiagError>> + Send>> {
        let conn = self.conn.clone();
        Box::pin(async move {
            conn.rows_consistent(&format!(
                "SELECT RAW COUNT(*) FROM {}",
                conn.catalog("tables")
            ))
            .await
            .map_err(|e| DiagError::QueryFailed(e.to_string()))
            .map(|r| r.first().and_then(|v| v.as_i64()).unwrap_or(0))
        })
    }

    fn count_indexes(&self) -> Pin<Box<dyn Future<Output = Result<i64, DiagError>> + Send>> {
        let conn = self.conn.clone();
        Box::pin(async move {
            conn.rows_consistent(&count_indexes_stmt(conn.bucket_name()))
                .await
                .map_err(|e| DiagError::QueryFailed(e.to_string()))
                .map(|r| r.first().and_then(|v| v.as_i64()).unwrap_or(0))
        })
    }

    fn test_data_database_connection(
        &self,
        // The key the command read: the catalog key, or the key file that opens
        // the ring. (Only PostgreSQL also opens a connection-string row with it.)
        key_source: &extenddb_storage::server_components::KeySource,
    ) -> Pin<Box<dyn Future<Output = Result<String, DiagError>> + Send>> {
        let conn = self.conn.clone();
        let key_source = key_source.clone();
        Box::pin(async move {
            // A health check that cannot fail is worse than none. The connection
            // already proved the bucket holds a deployment (`from_url`); this
            // checks what `serve` needs beyond the SDK: the REST client that
            // carries query transactions, a credential-encryption key that opens
            // the stored secrets, and bucket settings that keep ExtendDB's
            // guarantees. The three run concurrently to stay inside the
            // readiness-probe budget.
            // The same load `serve` makes: the catalog key, or the ring the key
            // file opens, and a refusal that names the next step when neither does.
            let key_check = async {
                let store = crate::catalog::CouchbaseCatalogStore::new(conn.clone());
                if let Some(note) = ring_without_kek_note(&store, &key_source).await {
                    return Ok(note);
                }
                extenddb_storage::server_components::load_secret_keys(&store, key_source)
                    .await
                    .map(|keys| match keys.as_deref().and_then(|k| k.dek_id()) {
                        Some(id) => format!("encryption key ring opens (data key {id})"),
                        None => "encryption key: the catalog key".to_owned(),
                    })
                    .map_err(|e| e.to_string())
            };
            let (txn, key, posture) =
                futures::join!(conn.query_txn_ping(), key_check, conn.bucket_problems(),);
            let mut fails = Vec::new();
            let mut notes = Vec::new();
            match txn {
                Ok((node, n)) => notes.push(format!("query transactions via {node} of {n} query node(s)")),
                Err(e) => fails.push(format!(
                    "query-transaction REST client (discovery through the connection string's seeds) \
                     cannot reach a query node: {e}"
                )),
            }
            match key {
                Ok(text) => notes.push(text),
                Err(e) => fails.push(format!("credential-encryption key: {e}")),
            }
            match posture {
                Ok(problems) => fails.extend(problems),
                Err(e) => tracing::warn!("bucket settings not checked: {e}"),
            }
            if !fails.is_empty() {
                return Err(DiagError::ConnectionFailed(fails.join("; ")));
            }
            Ok(format!("{} ({})", conn.bucket_name(), notes.join("; ")))
        })
    }
}

/// `verify` is handed `KeySource::CatalogKey` on every backend but PostgreSQL (upstream's
/// `status_key_source`), so it never holds the KEK of a catalog that `encryption-key
/// switch` finished, and `load_secret_keys` would refuse that healthy catalog with "set
/// key_file". For a finished ring and no KEK to open it, the check says what it could
/// see (the ring and its KEK id) and where the ring is opened (`encryption-key status`
/// with the configured key file), instead of failing. An unfinished switch, or a ring
/// that does not parse, still goes to the loader and its refusal.
async fn ring_without_kek_note(
    store: &crate::catalog::CouchbaseCatalogStore,
    key_source: &extenddb_storage::server_components::KeySource,
) -> Option<String> {
    use extenddb_storage::key_ring::KEY_RING_SETTING;
    use extenddb_storage::management_store::SettingsStore as _;
    if !matches!(
        key_source,
        extenddb_storage::server_components::KeySource::CatalogKey
    ) {
        return None;
    }
    let text = store.get_setting(KEY_RING_SETTING).await.ok().flatten()?;
    ring_note(&text)
}

fn ring_note(ring_text: &str) -> Option<String> {
    let ring = extenddb_storage::key_ring::KeyRing::parse(ring_text).ok()?;
    if ring.switch_from_catalog_key {
        return None;
    }
    Some(format!(
        "encryption key ring present (KEK id {}); `verify` does not open it on this backend, \
         run `extenddb encryption-key status` to check it with the configured key file",
        ring.kek.id
    ))
}

/// Secondary indexes of `bucket`. `is_primary` is MISSING (not `false`) on a
/// secondary index, and `MISSING != true` is MISSING, not true — so the old
/// `is_primary != true` filter matched nothing and `verify` reported 0.
fn count_indexes_stmt(bucket: &str) -> String {
    format!(
        "SELECT RAW COUNT(*) FROM system:indexes \
         WHERE bucket_id = '{}' AND IFMISSING(is_primary, false) = false",
        crate::conn::escape(bucket)
    )
}

#[cfg(test)]
mod ring_note_tests {
    use super::ring_note;

    fn ring(switch_from_catalog_key: bool, retiring: &str) -> String {
        format!(
            r#"{{"version":1,"kek":{{"source":"file","id":"6af4d334ab981576"}},"keys":[{{"id":1,"wrapped":"AAAA"}}],"switch_from_catalog_key":{switch_from_catalog_key},"retiring_catalog_key_id":{retiring}}}"#
        )
    }

    #[test]
    fn a_finished_ring_is_noted_not_refused() {
        let note = ring_note(&ring(false, "null")).expect("a note");
        assert!(note.contains("KEK id 6af4d334ab981576"), "{note}");
        assert!(note.contains("encryption-key status"), "{note}");
    }

    #[test]
    fn an_unfinished_switch_or_a_damaged_ring_goes_to_the_loader() {
        assert!(ring_note(&ring(true, r#""0123456789abcdef""#)).is_none());
        assert!(ring_note("not a ring").is_none());
        assert!(ring_note("").is_none());
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn delete_account_drops_only_users_this_backend_named() {
        assert_eq!(
            super::account_rbac_user_to_drop("123456789012", true).as_deref(),
            Some("xdb_acct_123456789012")
        );
        // No recorded password document: not ours, never dropped.
        assert_eq!(
            super::account_rbac_user_to_drop("123456789012", false),
            None
        );
        // Wrong shape: never dropped, even with a document.
        for bad in [
            "",
            "x",
            "12345678901",
            "1234567890123",
            "12345678901a",
            "../etc",
        ] {
            assert_eq!(super::account_rbac_user_to_drop(bad, true), None, "{bad}");
        }
    }

    /// CB-27: `init` creates the tombstone collection and its primary index
    /// (every catalog collection gets one), under the name the engine uses.
    #[test]
    fn init_creates_the_tombstone_collection() {
        assert!(super::CATALOG_COLLECTIONS.contains(&"deleted_tables"));
        assert_eq!(super::TOMBSTONES_COLLECTION, crate::engine::TOMBSTONES);
    }

    #[test]
    fn destroy_drops_only_rbac_users_the_backend_recorded() {
        let keys: Vec<String> = [
            "account_rbac_password#123456789012",
            "account_rbac_password#000000000001",
            "account_rbac_password#12345",        // not an account id
            "account_rbac_password#12345678901x", // foreign shape
            "account_rbac_password#../../admin",  // path tricks
            "account_rbac_password#",
            "xdb_acct_999999999999", // a user name, not a record
            "other_setting#123456789012",
            "version",
        ]
        .map(String::from)
        .to_vec();
        assert_eq!(
            our_rbac_users(&keys),
            vec!["xdb_acct_000000000001", "xdb_acct_123456789012"]
        );
        assert!(our_rbac_users(&[]).is_empty());
    }

    #[test]
    fn config_section_never_writes_an_env_sourced_password() {
        let conn = "couchbases://app:s3\"cr\\et@h1,h2/b1";
        let out = render_config_section(conn, true);
        assert!(!out.contains("s3") && !out.contains("cr"), "{out}");
        assert!(
            out.contains("couchbases://app@h1,h2/b1") && out.contains(CONN_ENV),
            "{out}"
        );
        // A literal password is TOML-escaped and round-trips through the loader.
        let out = render_config_section(conn, false);
        let t: toml::Table = out.parse().expect("valid toml");
        let sec = t["storage"]["couchbase"].as_table().unwrap();
        assert_eq!(sec["connection_string"].as_str(), Some(conn));
        assert_eq!(sec.len(), 1, "no injected keys: {out}");
        assert_eq!(strip_password("couchbase://u@h/b"), "couchbase://u@h/b");
    }

    use super::*;

    fn argv(a: &[&str]) -> Vec<String> {
        a.iter().map(|s| (*s).to_string()).collect()
    }

    #[test]
    fn postgres_and_sqlite_only_flags_are_refused_by_name() {
        // #263: these used to be ignored while init acted on the configured bucket.
        let a = argv(&[
            "extenddb-couchbase",
            "init",
            "--overwrite",
            "--data-db",
            "other",
            "--pg-host=db",
            "--sqlite-path",
            "/x",
            "--data-db=again",
        ]);
        assert_eq!(
            foreign_flags(&a),
            vec!["--data-db", "--pg-host", "--sqlite-path"]
        );
        let e = refuse_foreign_flags(&a).unwrap_err().to_string();
        assert!(
            e.contains(
                "--data-db, --pg-host, --sqlite-path are not supported by the couchbase backend"
            ),
            "{e}"
        );
        let one = refuse_foreign_flags(&argv(&["x", "destroy", "--pg-user", "u", "--yes"]))
            .unwrap_err()
            .to_string();
        assert!(
            one.contains("--pg-user is not supported") && one.contains("Remove it."),
            "{one}"
        );
        for f in FOREIGN_FLAGS {
            assert_eq!(foreign_flags(&argv(&["x", "init", f, "v"])), vec![*f]);
        }
    }

    #[test]
    fn couchbase_flags_values_and_argv0_are_not_foreign() {
        let ok = argv(&[
            "--data-db",
            "init",
            "--config",
            "/c/extenddb.toml",
            "--overwrite",
            "--tls-san",
            "db.example.com",
            "--bind-addr",
            "0.0.0.0",
            "--backend",
            "couchbase",
            "--data-dbx",
            "--",
            "--pg-host",
        ]);
        assert!(foreign_flags(&ok).is_empty());
        assert!(refuse_foreign_flags(&ok).is_ok());
        assert!(refuse_foreign_flags(&argv(&["x", "migrate", "--yes"])).is_ok());
        // A value spelled like a foreign flag gets past clap only as `--opt=--flag`
        // (`--pg-pass --pg-user` is a clap error): the value is never reported.
        assert_eq!(
            foreign_flags(&argv(&["x", "init", "--pg-pass=--pg-user"])),
            vec!["--pg-pass"]
        );
        assert!(
            foreign_flags(&argv(&[
                "x",
                "init",
                "--tls-san=--data-db",
                "--config=--pg-host"
            ]))
            .is_empty()
        );
    }

    #[test]
    fn validate_identifier_uses_trait_argument_order() {
        // Upstream `destroy` calls validate_identifier(name, label) with the value
        // `get_data_db_name` returned; it used to land in (kind, name) and fail on
        // the label's spaces ("invalid extenddb/data name `data database name`").
        let ops = CouchbaseOperations;
        assert!(
            ops.validate_identifier(&format!("extenddb/{DATA_SCOPE}"), "data database name")
                .is_ok()
        );
        assert!(
            ops.validate_identifier("extenddb", "data database name")
                .is_ok()
        );
        let err = ops
            .validate_identifier("bad name", "data database name")
            .unwrap_err();
        assert!(format!("{err:?}").contains("invalid data database name `bad name`"));
    }

    #[test]
    fn qualified_identifier_rules() {
        assert!(valid_qualified_identifier("b-1_x%"));
        assert!(valid_qualified_identifier("bucket/data"));
        assert!(!valid_qualified_identifier(""));
        assert!(!valid_qualified_identifier("/data"));
        assert!(!valid_qualified_identifier("bucket/"));
        assert!(!valid_qualified_identifier("a/b/c"));
        assert!(!valid_qualified_identifier("bucket/da ta"));
        assert!(!valid_qualified_identifier("x`; DROP"));
        assert!(!valid_qualified_identifier(&"a".repeat(252)));
    }

    #[test]
    fn redact_hides_a_password_containing_at() {
        assert_eq!(
            redact("couchbase://app:p@ss-TAIL@h1,h2/b?network=external"),
            "couchbase://***@h1,h2/b?network=external"
        );
        assert_eq!(
            redact("couchbases://app:secret@host/b"),
            "couchbases://***@host/b"
        );
        assert_eq!(redact("couchbase://host/b"), "couchbase://host/b");
        assert_eq!(
            redact("app:p@ss@host/b"),
            "***@host/b",
            "no scheme: still masked"
        );
        // The operations hook (the serve banner) uses the same rule.
        let banner = CouchbaseOperations.redact_connection_string("couchbase://u:a@b@c@h/x");
        assert!(
            !banner.contains("a@b") && banner.ends_with("@h/x"),
            "{banner}"
        );
    }

    #[test]
    fn serve_banner_data_store_is_host_and_bucket_without_credentials() {
        // backend_info()/the data_db banner uses this redacted string (#179): it
        // names the hosts and bucket, never the password.
        let ds = redact("couchbase://app:s3cr3t@h1,h2/demo?network=external");
        assert_eq!(ds, "couchbase://***@h1,h2/demo?network=external");
        assert!(ds.contains("/demo"), "bucket kept: {ds}");
        assert!(!ds.contains("s3cr3t"), "password stripped: {ds}");
    }

    #[test]
    fn parse_connection_string_reports_the_bucket_as_the_database() {
        // The empty "Catalog database:" line in `verify` came from a blank
        // database field; it is now the bucket from the connection string (#179).
        let parts = CouchbaseOperations
            .parse_connection_string("couchbase://app:p@ss@h1,h2/demo?network=external")
            .unwrap();
        assert_eq!(parts.database, "demo");
        assert!(!parts.database.contains("p@ss"));
        // No bucket in the string → empty, as before (no panic).
        let bare = CouchbaseOperations
            .parse_connection_string("couchbase://h1")
            .unwrap();
        assert_eq!(bare.database, "");
    }

    #[test]
    fn index_count_treats_missing_is_primary_as_secondary() {
        let stmt = count_indexes_stmt("extenddb3");
        assert!(stmt.contains("bucket_id = 'extenddb3'"), "{stmt}");
        assert!(
            stmt.contains("IFMISSING(is_primary, false) = false"),
            "{stmt}"
        );
        assert!(!stmt.contains("!= true"), "{stmt}");
        assert!(count_indexes_stmt("o'b").contains("'o''b'"));
    }

    fn keys(ss: &[&str]) -> Vec<String> {
        ss.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn legacy_items_index_detects_pre_31_layout() {
        // Pre-3.1 base index: top-level _tid/_pk/_sk, no _xdb → legacy.
        assert!(super::is_legacy_items_index(&keys(&[
            "(`_tid`)", "(`_pk`)", "(`_sk`)"
        ])));
        // A legacy index that only names _pk/_sk is still legacy.
        assert!(super::is_legacy_items_index(&keys(&["(`_pk`)", "(`_sk`)"])));
    }

    #[test]
    fn v31_and_other_items_indexes_are_not_legacy() {
        // The v3.1 base index (what system:indexes reports today) → NOT legacy.
        assert!(!super::is_legacy_items_index(&keys(&[
            "(`_xdb`.`tid`)",
            "(`_xdb`.`pk`)",
            "(`_xdb`.`sk`)"
        ])));
        // A v3.1 GSI / vector index (derived keys under _xdb) → NOT legacy.
        assert!(!super::is_legacy_items_index(&keys(&[
            "(`_xdb`.`tid`)",
            "(`_xdb`.`_v0`) VECTOR"
        ])));
        assert!(!super::is_legacy_items_index(&keys(&[
            "(`_xdb`.`tid`)",
            "(`_xdb`.`_g0pk`)"
        ])));
        // An empty key list (shouldn't happen) → not legacy.
        assert!(!super::is_legacy_items_index(&[]));
    }

    #[test]
    fn catalog_version_is_v32() {
        // "3" marks the v3.2 map-keyed `_ddb` sidecar era (reads are dual, no forced
        // data migration). "2" was v3.1's `_xdb` key layout; "1" was pre-3.1.
        assert_eq!(super::CATALOG_VERSION, "3");
        assert_eq!(
            super::CATALOG_VERSION_NUM.to_string(),
            super::CATALOG_VERSION
        );
    }

    fn names(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn destroy_refuses_without_catalog() {
        let d = destroy_decision(false, false, &names(&["other_app"]), &[]);
        assert!(matches!(d, DestroyDecision::Refuse(m) if m.contains("no `catalog` scope")));
    }

    #[test]
    fn destroy_refuses_catalog_without_version_doc() {
        // Even a non-empty settings collection is not proof; only the version doc is.
        let d = destroy_decision(true, false, &names(&["items"]), &[]);
        assert!(matches!(d, DestroyDecision::Refuse(m) if m.contains("version document")));
    }

    #[test]
    fn destroy_drops_everything_when_data_is_only_ours() {
        let rec = vec![
            ("data".to_string(), "t_a".to_string()),
            ("acct_1".to_string(), "t_b".to_string()),
        ];
        let d = destroy_decision(true, true, &names(&["items", "t_a"]), &rec);
        assert_eq!(
            d,
            DestroyDecision::Drop(DestroyPlan {
                account_scopes: names(&["acct_1"]),
                data_collections: names(&["items", "t_a"]),
                drop_data_scope: true,
            })
        );
    }

    #[test]
    fn destroy_drops_data_when_it_holds_exactly_what_init_creates() {
        // R1B-02: the EXACT list init creates (plus the lazily created lease
        // collection and a recorded table) must plan to drop `data`.
        let mut present: Vec<String> = super::DATA_COLLECTIONS
            .iter()
            .map(|s| s.to_string())
            .collect();
        present.extend(super::LAZY_DATA_COLLECTIONS.iter().map(|s| s.to_string()));
        present.push("t_a".to_string());
        let rec = vec![("data".to_string(), "t_a".to_string())];
        match destroy_decision(true, true, &present, &rec) {
            DestroyDecision::Drop(plan) => {
                assert!(plan.drop_data_scope, "data must be dropped: {plan:?}");
                assert_eq!(plan.data_collections.len(), present.len());
            }
            other => panic!("expected a drop plan, got {other:?}"),
        }
    }

    #[test]
    fn destroy_keeps_data_scope_with_foreign_collection_beside_init_set() {
        let mut present: Vec<String> = super::DATA_COLLECTIONS
            .iter()
            .map(|s| s.to_string())
            .collect();
        present.push("txn_leases".to_string());
        present.push("other_app".to_string());
        match destroy_decision(true, true, &present, &[]) {
            DestroyDecision::Drop(plan) => {
                assert!(!plan.drop_data_scope);
                assert!(!plan.data_collections.contains(&"other_app".to_string()));
                assert!(plan.data_collections.contains(&"txn_leases".to_string()));
            }
            other => panic!("expected a drop plan, got {other:?}"),
        }
    }

    #[test]
    fn index_wait_fails_closed_on_timeout() {
        use super::{IndexWaitStep as W, index_wait_step as step};
        assert_eq!(step(true, 0, 90), W::Online);
        assert_eq!(step(false, 0, 90), W::Retry);
        assert_eq!(step(false, 88, 90), W::Retry);
        // R1B-11: the last poll without `online` is a timeout, not success.
        assert_eq!(step(false, 89, 90), W::TimedOut);
        assert_eq!(step(true, 89, 90), W::Online);
    }

    const TID: &str = "0123456789abcdef0123456789abcdef";

    fn rec(s: &str, c: &str) -> Vec<(String, String)> {
        vec![(s.to_string(), c.to_string())]
    }

    #[test]
    fn is_our_index_accepts_generated_names() {
        use super::is_our_index as ours;
        assert!(ours("idx_items_tid_pk_sk", "data", "items", &[]));
        assert!(ours("idx_items_tid_pk_sk_desc", "data", "items", &[]));
        assert!(ours("idx_items_tid_pk_sk_v31", "data", "items", &[]));
        assert!(ours("idx_items_untid", "data", "items", &[]));
        assert!(ours("idx_items_legacy", "data", "items", &[]));
        assert!(ours(&format!("idx_{TID}_g1abc"), "data", "items", &[]));
        assert!(ours(&format!("idx_{TID}_g1abc_desc"), "data", "items", &[]));
        assert!(ours(&format!("idx_ttl_{TID}"), "data", "items", &[]));
        assert!(ours("idx_stream_ts", "data", "stream_records", &[]));
        let coll = format!("t_{TID}");
        let r = rec("acct_123456789012", &coll);
        assert!(ours(
            &format!("idx_{coll}_pk_sk"),
            "acct_123456789012",
            &coll,
            &r
        ));
        assert!(ours(
            &format!("idx_{coll}_pk_sk_desc"),
            "acct_123456789012",
            &coll,
            &r
        ));
        assert!(ours(
            &format!("idx_{TID}_g1"),
            "acct_123456789012",
            &coll,
            &r
        ));
    }

    #[test]
    fn is_our_index_rejects_foreign_indexes() {
        use super::is_our_index as ours;
        // An application index in _default, even with a tid-looking name.
        assert!(!ours("idx_app_x", "_default", "_default", &[]));
        assert!(!ours(&format!("idx_{TID}_g1"), "_default", "_default", &[]));
        // A manual index on data.items that is not generated by us.
        assert!(!ours("idx_app_x", "data", "items", &[]));
        assert!(!ours("my_items_idx", "data", "items", &[]));
        // A hostile TTL name (not a 32-hex tid), and an uppercase-hex one.
        assert!(!ours("idx_ttl_x", "data", "items", &[]));
        assert!(!ours(
            &format!("idx_ttl_{}", TID.to_uppercase()),
            "data",
            "items",
            &[]
        ));
        assert!(!ours("idx_ttl_", "data", "items", &[]));
        // Another instance's collection: generated-looking, but not recorded.
        let coll = format!("t_{TID}");
        assert!(!ours(
            &format!("idx_{coll}_pk_sk"),
            "acct_999999999999",
            &coll,
            &[]
        ));
        // A recorded collection does not make a foreign name ours.
        let r = rec("acct_1", &coll);
        assert!(!ours("idx_app_x", "acct_1", &coll, &r));
        // Another application's collection in data.
        assert!(!ours("idx_items_tid_pk_sk", "data", "other_app", &[]));
        assert!(!ours("idx_stream_other", "data", "stream_records", &[]));
    }

    #[test]
    fn account_scope_dropped_whole_only_when_all_recorded() {
        let r = vec![
            ("acct_1".to_string(), "t_a".to_string()),
            ("acct_1".to_string(), "t_b".to_string()),
        ];
        assert!(super::account_scope_is_ours(
            "acct_1",
            &names(&["t_a", "t_b"]),
            &r
        ));
        assert!(super::account_scope_is_ours("acct_1", &[], &r));
        assert!(!super::account_scope_is_ours(
            "acct_1",
            &names(&["t_a", "customer_data"]),
            &r
        ));
        // recorded under another scope does not count
        assert!(!super::account_scope_is_ours(
            "acct_2",
            &names(&["t_a"]),
            &r
        ));
    }

    #[test]
    fn destroy_keeps_data_scope_with_foreign_collection() {
        let rec = vec![("data".to_string(), "t_a".to_string())];
        let d = destroy_decision(true, true, &names(&["items", "t_a", "other_app"]), &rec);
        assert_eq!(
            d,
            DestroyDecision::Drop(DestroyPlan {
                account_scopes: vec![],
                data_collections: names(&["items", "t_a"]),
                drop_data_scope: false,
            })
        );
    }
}
