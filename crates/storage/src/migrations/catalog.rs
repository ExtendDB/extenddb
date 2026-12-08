// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The installed backend's catalog migrations, as `init`, `migrate`,
//! `verify` and `serve` use them.
//!
//! The app crate does not name a backend crate, so every backend installs
//! its [`CatalogMigrations`] in its [`Backend`](crate::Backend).

use std::any::Any;
use std::time::Duration;

use async_trait::async_trait;

use super::ledger::LedgerRow;
use super::registry::MigrationId;
use super::status::{CatalogStatus, MigrationError, RunReport};
use super::table::{Kind, Migration, StoreKind};
use crate::management_store::{ManagementStore, SettingsStore};
use crate::server_components::KeySource;

/// One migration of a backend's table, as `migrate --list` prints it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Listed {
    /// The migration has bodies on this backend.
    Applies {
        kind: Kind,
        convergent: bool,
        stores: Vec<StoreKind>,
    },
    /// The migration changes nothing on this backend, for this reason.
    NotApplicable(&'static str),
}

impl Listed {
    /// The listing of one entry of a backend's table.
    #[must_use]
    pub fn of<H>(migration: &Migration<H>) -> Self {
        match migration {
            Migration::NotApplicable(reason) => Self::NotApplicable(reason),
            Migration::Applies { .. } => Self::Applies {
                kind: migration.kind(),
                convergent: migration.convergent(),
                stores: migration.store_kinds(),
            },
        }
    }
}

/// What a locked run does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunKind {
    /// Create the catalog (`init`): apply every migration to a store whose
    /// status is `Uninitialized`.
    Create,
    /// Apply every pending migration ([`Runner::migrate`](super::Runner::migrate)).
    Migrate,
    /// Run every convergent migration again
    /// ([`Runner::reconverge`](super::Runner::reconverge)).
    Reconverge,
}

/// The migration lock of one deployment, held until it is dropped. What it
/// holds is the backend's own: the backend that took it reads it back with
/// [`HeldLock::get`].
pub struct HeldLock {
    location: String,
    held: Box<dyn Any + Send + Sync>,
}

impl HeldLock {
    /// A lock on the deployment at `location`.
    pub fn new(location: impl Into<String>, held: impl Any + Send + Sync) -> Self {
        Self {
            location: location.into(),
            held: Box::new(held),
        }
    }

    /// The location the lock was taken for.
    #[must_use]
    pub fn location(&self) -> &str {
        &self.location
    }

    /// The backend's lock value, if it has type `T`.
    #[must_use]
    pub fn get<T: Any>(&self) -> Option<&T> {
        self.held.downcast_ref()
    }
}

impl std::fmt::Debug for HeldLock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HeldLock")
            .field("location", &self.location)
            .finish_non_exhaustive()
    }
}

/// The deployment a command works on, with the values the command's flags
/// gave (parsed by the command, or resolved by `init`'s bootstrapper). A
/// backend reads these fields and never the command line. `Debug` prints
/// neither connection string: `location` and `data_connection` can carry a
/// password.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Target {
    /// The deployment's storage location as the config file gives it
    /// (`[storage.<backend>]`): on SQLite the database file, on PostgreSQL
    /// the catalog database's connection string.
    pub location: String,
    /// The data store the command names (`--data-db` on PostgreSQL); `None`
    /// lets the backend read it from the catalog.
    pub data_store: Option<String>,
    /// The admin role for the backend's admin connection: on PostgreSQL the
    /// role of the pgvector attempt (`--pg-user` and `--pg-pass`, or the
    /// role `init` created the databases with).
    pub admin: Option<AdminRole>,
    /// The data store's connection string, which `init` records with
    /// migration 1. Only `init` sets it.
    pub data_connection: Option<String>,
    /// The key the command read (`[auth.encryption] key_file`, or the
    /// catalog key). On PostgreSQL the backend opens the data connection
    /// string row of a catalog with a key ring with it (RFC-0000 section 12).
    /// Default [`KeySource::CatalogKey`]. Its `Debug` prints no key bytes.
    pub key_source: KeySource,
    /// `encryption-key switch` only: the backend accepts a plaintext
    /// `data_database_connection_string` row while the ring's
    /// `switch_from_catalog_key` is true. Every other caller leaves it false.
    pub plaintext_data_connection: bool,
}

impl Target {
    /// A target at `location` with no other values.
    #[must_use]
    pub fn at(location: impl Into<String>) -> Self {
        Self {
            location: location.into(),
            ..Self::default()
        }
    }
}

impl std::fmt::Debug for Target {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Target")
            .field("location", &"<connection string>")
            .field("data_store", &self.data_store)
            .field("admin", &self.admin)
            .field(
                "data_connection",
                &self.data_connection.as_ref().map(|_| "<connection string>"),
            )
            .field("key_source", &self.key_source)
            .field("plaintext_data_connection", &self.plaintext_data_connection)
            .finish()
    }
}

/// An admin role and its password. `Debug` prints no password.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct AdminRole {
    pub user: String,
    pub password: Option<String>,
}

impl std::fmt::Debug for AdminRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdminRole")
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// The catalog's stores under a held migration lock
/// ([`CatalogMigrations::locked_stores`]), for `switch`, `rotate` and
/// `reset` (RFC-0000 section 8, common rules).
pub trait LockedStores: Send + Sync {
    /// The rows of `access_keys` and `iam_sessions`.
    fn management(&self) -> &dyn ManagementStore;
    /// The settings rows.
    fn settings(&self) -> &dyn SettingsStore;
}

/// A backend's catalog migrations, for the deployment a [`Target`] names.
#[async_trait]
pub trait CatalogMigrations: Send + Sync {
    /// This backend's entry for `id`. Opens nothing.
    fn listed(&self, id: MigrationId) -> Listed;

    /// What an operator backs up before migrating the deployment, as one
    /// clause: "back up ...". Opens nothing.
    fn backup_advice(&self, target: &Target) -> String;

    /// The name of the data store `target` resolves to, which the commands
    /// put in the target they give [`backup_advice`](Self::backup_advice):
    /// the one the target names, else the one the catalog records, or
    /// `None` when it cannot be read. Read-only. The target's by default.
    async fn data_store_name(&self, target: &Target) -> Option<String> {
        target.data_store.clone()
    }

    /// The environment assignment that names this deployment's store by its
    /// absolute location, such as
    /// `EXTENDDB__STORAGE__SQLITE__PATH=<absolute path>`, with the value
    /// quoted for a POSIX shell, for an advised command that must reach the
    /// store from any directory: one run without a config file, or with a
    /// config file that names the store by a relative location. `None` (the
    /// default) when the backend's location cannot be given that way
    /// without a secret in it.
    fn location_assignment(&self, target: &Target) -> Option<String> {
        let _ = target;
        None
    }

    /// Whether this process's environment names the store, in the variable
    /// [`location_assignment`](Self::location_assignment) sets, which
    /// overrides a config file's location. The advised command then carries
    /// that assignment beside the config file, so it acts on the store the
    /// command or server used. `false` (the default) when the backend has no
    /// such variable.
    fn location_from_environment(&self) -> bool {
        false
    }

    /// Whether the store at `target` exists only inside the server process
    /// that opens it, as an in-memory SQLite database does: that server
    /// creates the catalog when it starts, and no other process can read
    /// its status, so `serve` reads none before it starts. Opens nothing;
    /// `false` (the default) for every store another process can open.
    fn in_process(&self, target: &Target) -> bool {
        let _ = target;
        false
    }

    /// Whether a dev build's server creates its catalog in the store at
    /// `target`, whose status is `Uninitialized`. `true` (the default) when
    /// the backend's server factory creates the catalog in any such store.
    /// A backend whose factory refuses an uninitialized store that holds
    /// another program's data, as `Uninitialized`, returns `false` for one
    /// (SQLite: a database file with tables), so `serve` refuses it before
    /// it forks with the refusal the factory gives after. Read-only.
    async fn server_creates_catalog(&self, target: &Target) -> Result<bool, MigrationError> {
        let _ = target;
        Ok(true)
    }

    /// The catalog status. Takes no lock and writes nothing, so it runs
    /// beside a server.
    async fn status(&self, target: &Target) -> Result<CatalogStatus, MigrationError>;

    /// The catalog status, read under a lock this backend took, which
    /// [`run_locked`] and [`forget_locked`] read before they act. The
    /// status as [`CatalogMigrations::status`] reads it by default; a
    /// backend whose lock ends when its holder stops making progress reads
    /// it as the holder, so a long status read keeps the lock.
    async fn status_under_lock(
        &self,
        _lock: &HeldLock,
        target: &Target,
    ) -> Result<CatalogStatus, MigrationError> {
        self.status(target).await
    }

    /// The catalog status for a command that runs beside a server and reads
    /// and writes rows of the catalog store only (`encryption-key rewrap` and
    /// `set-data-connection`). Takes no lock and writes nothing. The status
    /// as [`CatalogMigrations::status`] reads it by default; PostgreSQL reads
    /// the catalog database alone, so the data connection string row, which
    /// a catalog with a key ring keeps encrypted, is not read.
    async fn catalog_store_status(&self, target: &Target) -> Result<CatalogStatus, MigrationError> {
        self.status(target).await
    }

    /// The catalog store's ledger rows, in id order, for `verify` to print
    /// their notes. Read-only; empty for a store with no ledger.
    async fn catalog_ledger(&self, target: &Target) -> Result<Vec<LedgerRow>, MigrationError>;

    /// Take the migration lock, retrying for up to `timeout` while another
    /// process holds it ([`MigrationError::Locked`] after, exit 6). The lock
    /// carries what [`CatalogMigrations::run`] needs of `target`.
    async fn lock(&self, target: &Target, timeout: Duration) -> Result<HeldLock, MigrationError>;

    /// [`lock`](Self::lock) for a server that starts under `catalog_upgrade
    /// = "apply"` ([`WhenCurrent::Release`]), which serves a catalog that
    /// another process migrated while it waited: `Ok(None)`, with no lock
    /// held, when a status read finds the catalog `Current` or
    /// `AheadCompatible` ([`nothing_to_apply`]). PostgreSQL, Cassandra and
    /// MongoDB read the status once they hold the lock, before they wait for
    /// running servers; PostgreSQL and SQLite also read it between their
    /// attempts to take the lock ([`migrated`]). The default takes the lock
    /// as [`lock`](Self::lock) does.
    async fn lock_unless_migrated(
        &self,
        target: &Target,
        timeout: Duration,
    ) -> Result<Option<HeldLock>, MigrationError> {
        self.lock(target, timeout).await.map(Some)
    }

    /// Run the migrations under a lock this backend took.
    async fn run(
        &self,
        lock: &HeldLock,
        release: &str,
        kind: RunKind,
    ) -> Result<RunReport, MigrationError>;

    /// Delete the ledger rows of an unreleased id under a lock this backend
    /// took ([`Runner::forget`](super::Runner::forget)).
    async fn forget(&self, lock: &HeldLock, id: u32) -> Result<(), MigrationError>;

    /// Release a lock this backend took. The default drops it, which frees
    /// a lock its connection or file holds; a backend whose lock is a row
    /// (Cassandra) deletes the row here, so the next migration or server
    /// need not wait for its TTL.
    async fn release(&self, lock: HeldLock) {
        drop(lock);
    }

    /// Open the catalog's stores under `lock`, holding no key, for the
    /// encryption-key commands that run while every server is stopped
    /// (RFC-0000 section 8, common rules). On Cassandra and MongoDB the
    /// stores check the lease before each request, as the stores of a
    /// migration do. `data_connection` is the PostgreSQL connection string
    /// that `reset` read from standard input, which takes the place of the
    /// row (section 8.6). The default refuses, so every backend compiles
    /// until it overrides it.
    async fn locked_stores(
        &self,
        lock: &HeldLock,
        data_connection: Option<&str>,
    ) -> Result<Box<dyn LockedStores>, MigrationError> {
        let _ = (lock, data_connection);
        Err(MigrationError::Refused(
            "this storage backend does not open its stores under the migration lock".to_owned(),
        ))
    }

    /// Notes about the deployment that its status does not show, for the
    /// preview and `verify` to print, and for `migrate --yes` and a server
    /// under `catalog_upgrade = "apply"` to check before they take the lock
    /// ([`before_lock`]). On PostgreSQL: tables and sequences the
    /// application role does not own. Read-only, like the status. None by
    /// default.
    async fn status_notes(&self, target: &Target) -> Result<Vec<StatusNote>, MigrationError> {
        let _ = target;
        Ok(Vec::new())
    }

    /// Lines saying what the pending migrations of a `Behind` `status`
    /// change, for the preview and `verify` to print: while migration 2 is
    /// pending in the catalog store, the stored policies it rewrites
    /// ([`pending_rewrite_lines`](crate::policy_migration::pending_rewrite_lines)).
    /// Read-only. Empty for any other status. The default reads the
    /// policies through the installed backend's management store; a backend
    /// whose management store writes when it opens reads them another way.
    async fn pending_changes(
        &self,
        target: &Target,
        status: &CatalogStatus,
    ) -> Result<Vec<String>, MigrationError> {
        if !policy_rewrite_pending(status) {
            return Ok(Vec::new());
        }
        let store = crate::management_store_factory::create_management_store(&target.location)
            .await
            .map_err(|e| {
                MigrationError::store(
                    "open the catalog to list the policies migration 2 rewrites",
                    e,
                )
            })?;
        policy_rewrite_lines(store.as_ref()).await
    }
}

/// Whether migration 2 is pending in the catalog store of a `Behind`
/// `status`: when [`CatalogMigrations::pending_changes`] lists the policies
/// it rewrites.
#[must_use]
pub fn policy_rewrite_pending(status: &CatalogStatus) -> bool {
    let CatalogStatus::Behind { pending, .. } = status else {
        return false;
    };
    let rewrite = MigrationId::ResourceTagConditionKeys.number();
    pending
        .iter()
        .any(|p| p.id == rewrite && p.store == StoreKind::Catalog)
}

/// [`CatalogMigrations::pending_changes`]'s lines for a pending migration
/// 2, from a pass over the policies stored in `store` that writes nothing.
///
/// # Errors
///
/// A stored policy could not be read.
pub async fn policy_rewrite_lines(
    store: &dyn crate::management_store::ManagementStore,
) -> Result<Vec<String>, MigrationError> {
    let report = crate::policy_migration::migrate_resource_tag_condition_keys(store, false).await;
    if report.errors > 0 {
        return Err(MigrationError::Store(
            crate::policy_migration::failure_message(&report),
        ));
    }
    Ok(crate::policy_migration::pending_rewrite_lines(&report))
}

/// A note from [`CatalogMigrations::status_notes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StatusNote {
    /// The line the preview and `verify` print.
    pub text: String,
    /// Whether `migrate --yes`, and a server under `catalog_upgrade =
    /// "apply"`, refuse before they take the lock while the note holds and
    /// the run would apply something.
    pub refuses_runs: bool,
}

/// What `migrate --yes`, and a server under `catalog_upgrade = "apply"`,
/// check before they take the lock: the backend's status notes, returned
/// for the operator to read, or a refusal (exit 1) when a note refuses runs
/// and the run would apply something, which is every `--reconverge` and a
/// `migrate` whose status is not `Current` or `AheadCompatible`. The
/// refusal names `command`, the command that checks (`migrate --yes`).
/// `init` creates its objects and checks nothing.
///
/// # Errors
///
/// A note refuses the run, or as [`CatalogMigrations::status_notes`] and
/// [`CatalogMigrations::status`].
pub async fn before_lock(
    migrations: &dyn CatalogMigrations,
    target: &Target,
    kind: RunKind,
    command: &str,
) -> Result<Vec<StatusNote>, MigrationError> {
    if kind == RunKind::Create {
        return Ok(Vec::new());
    }
    let notes = migrations.status_notes(target).await?;
    let refusing: Vec<&str> = notes
        .iter()
        .filter(|n| n.refuses_runs)
        .map(|n| n.text.as_str())
        .collect();
    if refusing.is_empty() {
        return Ok(notes);
    }
    if kind == RunKind::Migrate && nothing_to_apply(&migrations.status(target).await?) {
        return Ok(notes);
    }
    // One note per line, as the preview prints them, so the statements
    // each note ends with can be copied on their own.
    Err(MigrationError::Refused(format!(
        "{command} refuses to apply migrations while these notes hold:\n{}\nNothing was \
         changed and no lock was taken.",
        refusing
            .iter()
            .map(|n| format!("Note: {n}"))
            .collect::<Vec<_>>()
            .join("\n")
    )))
}

/// Run `kind` under `lock`, which `migrations` took for `target`. The
/// status is read under the lock first, and a status the run would refuse
/// stops it before the backend opens anything to write: `migrate --yes`
/// refuses a store that is not a catalog (`Uninitialized`, exit 1, naming
/// `extenddb init`), and `init` refuses a store that is one.
///
/// # Errors
///
/// The status refuses the run, or as [`CatalogMigrations::run`].
pub async fn run_locked(
    migrations: &dyn CatalogMigrations,
    target: &Target,
    lock: &HeldLock,
    release: &str,
    kind: RunKind,
) -> Result<RunReport, MigrationError> {
    locked_run(migrations, target, lock, release, kind, WhenCurrent::Run).await
}

/// What [`run_with_lock`] does with a `migrate` run when the status it
/// reads under the lock is `Current` or `AheadCompatible`, so the run has
/// nothing to apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WhenCurrent {
    /// Call the backend's run, which records nothing and makes the steps
    /// the backend takes beside the ledger on every run (PostgreSQL's
    /// pgvector attempt): `migrate --yes`.
    Run,
    /// Release the lock without calling the backend's run, and return a
    /// report with no step: a server starting under `catalog_upgrade =
    /// "apply"`, which serves the catalog as it is. The lock is taken with
    /// [`CatalogMigrations::lock_unless_migrated`].
    Release,
}

/// Whether `status` leaves a `migrate` run nothing to apply: `Current`, or
/// `AheadCompatible`, which this binary serves.
#[must_use]
pub fn nothing_to_apply(status: &CatalogStatus) -> bool {
    matches!(
        status,
        CatalogStatus::Current { .. } | CatalogStatus::AheadCompatible { .. }
    )
}

/// The read of [`CatalogMigrations::lock_unless_migrated`]: whether the
/// status of the catalog at `target`, read with no lock, leaves a `migrate`
/// run nothing to apply ([`nothing_to_apply`]). A read that fails answers
/// `false`, so the wait goes on.
pub async fn migrated(migrations: &dyn CatalogMigrations, target: &Target) -> bool {
    migrations
        .status(target)
        .await
        .is_ok_and(|status| nothing_to_apply(&status))
}

/// [`run_locked`], returning a report with no step instead of calling the
/// backend's run when `when_current` says so and the status under the lock
/// leaves a `migrate` run nothing to apply.
async fn locked_run(
    migrations: &dyn CatalogMigrations,
    target: &Target,
    lock: &HeldLock,
    release: &str,
    kind: RunKind,
    when_current: WhenCurrent,
) -> Result<RunReport, MigrationError> {
    let status = migrations.status_under_lock(lock, target).await?;
    if when_current == WhenCurrent::Release
        && kind == RunKind::Migrate
        && let CatalogStatus::Current { version } | CatalogStatus::AheadCompatible { version, .. } =
            &status
    {
        return Ok(RunReport {
            from: Some(*version),
            to: Some(*version),
            ..RunReport::default()
        });
    }
    run_with_status(migrations, &status, lock, release, kind).await
}

/// [`run_locked`] for a caller that has read the status under `lock`
/// itself, as `status`: `init`, which reads it first to decide whether it
/// finishes a catalog an earlier `init` stopped in, and so reads it once.
///
/// # Errors
///
/// As [`run_locked`].
pub async fn run_with_status(
    migrations: &dyn CatalogMigrations,
    status: &CatalogStatus,
    lock: &HeldLock,
    release: &str,
    kind: RunKind,
) -> Result<RunReport, MigrationError> {
    if let Some(refusal) = refusal(status, kind) {
        return Err(refusal);
    }
    migrations.run(lock, release, kind).await
}

/// Take the migration lock for `target`, waiting up to `timeout` for
/// another migration and for running servers, run `kind` under it
/// ([`run_locked`]), and release it on every exit path. `migrate --yes`
/// and a server starting under `catalog_upgrade = "apply"` both run this;
/// `when_current` says what a `migrate` run does when the status under the
/// lock leaves it nothing to apply. Under [`WhenCurrent::Release`] the lock
/// is taken with [`CatalogMigrations::lock_unless_migrated`], and a catalog
/// it finds migrated returns a report with no step.
///
/// # Errors
///
/// [`MigrationError::Locked`] (exit 6) when the lock or a running server
/// outlasted `timeout`, or as [`run_locked`].
pub async fn run_with_lock(
    migrations: &dyn CatalogMigrations,
    target: &Target,
    release: &str,
    kind: RunKind,
    timeout: Duration,
    when_current: WhenCurrent,
) -> Result<RunReport, MigrationError> {
    let lock = if when_current == WhenCurrent::Release && kind == RunKind::Migrate {
        match migrations.lock_unless_migrated(target, timeout).await? {
            Some(lock) => lock,
            None => return Ok(RunReport::default()),
        }
    } else {
        migrations.lock(target, timeout).await?
    };
    let report = locked_run(migrations, target, &lock, release, kind, when_current).await;
    migrations.release(lock).await;
    report
}

/// Delete the ledger rows of `id` under `lock`, which `migrations` took for
/// `target`, after reading the status under the lock as [`run_locked`]
/// does: a store that is not a catalog (`Uninitialized`) is refused, naming
/// `extenddb init`, before the backend opens anything to write.
///
/// # Errors
///
/// The store is not a catalog, or as [`CatalogMigrations::forget`].
pub async fn forget_locked(
    migrations: &dyn CatalogMigrations,
    target: &Target,
    lock: &HeldLock,
    id: u32,
) -> Result<(), MigrationError> {
    let status = migrations.status_under_lock(lock, target).await?;
    if status == CatalogStatus::Uninitialized {
        return Err(MigrationError::Status(status));
    }
    migrations.forget(lock, id).await
}

/// The error a run of `kind` stops with on `status`, if any. The runner
/// checks the same statuses again under its own reads.
fn refusal(status: &CatalogStatus, kind: RunKind) -> Option<MigrationError> {
    match (kind, status) {
        (RunKind::Create, CatalogStatus::Uninitialized) => None,
        (RunKind::Create, status) => Some(MigrationError::Refused(format!(
            "the catalog is already initialized ({status}); use 'extenddb migrate' for pending \
             migrations"
        ))),
        (
            _,
            CatalogStatus::Uninitialized
            | CatalogStatus::Changed { .. }
            | CatalogStatus::AheadIncompatible { .. }
            | CatalogStatus::NeedsAttention { .. },
        )
        | (RunKind::Migrate, CatalogStatus::WrittenByOlderRelease { .. }) => {
            Some(MigrationError::Status(status.clone()))
        }
        _ => None,
    }
}

/// The installed backend's catalog migrations, or `None` when no backend is
/// installed.
#[must_use]
pub fn installed() -> Option<&'static dyn CatalogMigrations> {
    crate::backend::try_backend().map(|backend| backend.catalog_migrations)
}

/// What `extenddb version`, `verify` and the `serve` banner call the catalog
/// this binary needs: `migration <n>`, the highest id it carries.
#[must_use]
pub fn binary_catalog_label() -> String {
    format!("migration {}", MigrationId::LATEST.number())
}

#[cfg(test)]
mod tests {
    use super::{AdminRole, RunKind, Target, refusal};
    use crate::migrations::{CatalogStatus, MigrationError, exit};

    #[test]
    fn an_admin_password_is_not_printed() {
        let target = Target {
            admin: Some(AdminRole {
                user: "admin".to_owned(),
                password: Some("s3cret".to_owned()),
            }),
            data_connection: Some("postgres://app:d4ta@db/data".to_owned()),
            ..Target::at("postgres://admin:c4talog@db/catalog")
        };
        let shown = format!("{target:?}");
        assert!(shown.contains("admin"), "{shown}");
        assert!(shown.contains("data_connection: Some("), "{shown}");
        for secret in ["s3cret", "c4talog", "d4ta", "postgres://"] {
            assert!(!shown.contains(secret), "{shown}");
        }
    }

    #[test]
    fn a_run_refuses_what_its_kind_cannot_apply() {
        let current = CatalogStatus::Current { version: 4 };
        let older = CatalogStatus::WrittenByOlderRelease {
            trace: "catalog_version is 0.0.4".to_owned(),
        };
        let attention = CatalogStatus::NeedsAttention {
            items: vec!["collision".to_owned()],
        };
        let code = |status: &CatalogStatus, kind| refusal(status, kind).map(|e| e.exit_code());
        // migrate --yes and --reconverge refuse a store that is not a catalog
        // with the status, so the message names `extenddb init` (exit 1).
        for kind in [RunKind::Migrate, RunKind::Reconverge] {
            assert_eq!(
                refusal(&CatalogStatus::Uninitialized, kind),
                Some(MigrationError::Status(CatalogStatus::Uninitialized))
            );
            assert_eq!(code(&attention, kind), Some(exit::ATTENTION));
            assert_eq!(refusal(&current, kind), None);
        }
        assert_eq!(code(&older, RunKind::Migrate), Some(exit::ATTENTION));
        assert_eq!(refusal(&older, RunKind::Reconverge), None);
        // init creates only what is not a catalog yet.
        assert_eq!(
            refusal(&CatalogStatus::Uninitialized, RunKind::Create),
            None
        );
        let again = refusal(&current, RunKind::Create).expect("refused");
        assert_eq!(again.exit_code(), exit::ERROR);
        assert!(again.to_string().contains("already initialized"), "{again}");
    }
}
