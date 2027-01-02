// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The Cassandra backend's [`CatalogMigrations`], which `init`, `migrate`
//! and `verify` call through the installed backend.
//!
//! A command's [`Target`] gives the config file's connection string, which
//! carries the role the config names, and the admin role the command was
//! given (`--cassandra-user`), which replaces it. Every connect is bounded
//! by 10 s.

use std::time::Duration;

use tokio::time::Instant;

use async_trait::async_trait;
use extenddb_storage::migrations::{
    CatalogMigrations, CatalogStatus, HeldLock, LedgerRow, Listed, LockedStores, MigrationError,
    MigrationId, RunKind, RunReport, Runner, Target, nothing_to_apply,
};

use super::backend::{CassandraMigrations, CassandraStores};
use super::connect::{Deployment, has_columns};
use super::locks::{LeaseHandle, LeaseTimes, MigrationLock};
use super::registrations::wait_for_no_servers;
use super::{catalog_status, foreign_contents, migration, status_holding};
use crate::cassandra_util::CassandraSession;

/// The Cassandra backend's catalog migrations for the commands.
pub struct CassandraCatalogMigrations;

/// What the migration lock carries for [`CatalogMigrations::run`] and
/// [`CatalogMigrations::forget`].
struct Held {
    lock: MigrationLock,
    keyspace_prefix: String,
    /// The application role, when the command connects as another role.
    app_role: Option<String>,
}

fn held(lock: &HeldLock) -> Result<&Held, MigrationError> {
    lock.get::<Held>().ok_or_else(|| {
        MigrationError::Refused("the migration lock was not taken by the Cassandra backend".into())
    })
}

/// The lease of a lock this backend took, which `init`'s bootstrapper checks
/// before each row it writes; `None` for another backend's lock.
pub(crate) fn lease_of(lock: &HeldLock) -> Option<LeaseHandle> {
    held(lock).ok().map(|held| held.lock.handle())
}

/// Refuse an uninitialized catalog keyspace that holds another program's
/// tables or `settings` rows, naming them: the status's advice for
/// `Uninitialized` is to run `extenddb init`, which refuses such a keyspace,
/// so the preview, `verify` and `migrate --yes` say what `init` would say.
///
/// # Errors
///
/// [`MigrationError::Refused`] naming the contents; a read failed.
async fn refuse_foreign(
    session: &CassandraSession,
    deployment: &Deployment,
    status: &CatalogStatus,
) -> Result<(), MigrationError> {
    if *status != CatalogStatus::Uninitialized {
        return Ok(());
    }
    let catalog = deployment.catalog_keyspace();
    let foreign = foreign_contents(session, &catalog).await?;
    if foreign.is_empty() {
        return Ok(());
    }
    Err(MigrationError::Refused(format!(
        "the keyspace {catalog} is not an ExtendDB catalog: it holds {}. Nothing was written to \
         it; check keyspace_prefix in the config file",
        foreign.join(", ")
    )))
}

#[async_trait]
impl CatalogMigrations for CassandraCatalogMigrations {
    fn listed(&self, id: MigrationId) -> Listed {
        Listed::of(&migration(id))
    }

    fn backup_advice(&self, target: &Target) -> String {
        match Deployment::from_target(target) {
            Ok(d) => format!(
                "back up the Cassandra catalog keyspace {} and every account keyspace {}, with \
                 a snapshot on every node taken while every server is stopped",
                d.catalog_keyspace(),
                d.account_keyspace("<account id>")
            ),
            Err(_) => "back up the Cassandra catalog keyspace and every account keyspace, with \
                       a snapshot on every node taken while every server is stopped"
                .to_owned(),
        }
    }

    async fn status(&self, target: &Target) -> Result<CatalogStatus, MigrationError> {
        let deployment = Deployment::from_target(target)?;
        let session = deployment.connect().await?;
        let status = catalog_status(session.clone(), &deployment.keyspace_prefix).await?;
        refuse_foreign(&session, &deployment, &status).await?;
        Ok(status)
    }

    /// Read as the holder, on the lock's session, so the requests of a long
    /// status read are progress that keeps the lock ([`status_holding`]).
    /// Another program's keyspace is refused as [`Self::status`] refuses it.
    async fn status_under_lock(
        &self,
        lock: &HeldLock,
        target: &Target,
    ) -> Result<CatalogStatus, MigrationError> {
        let held = held(lock)?;
        let deployment = Deployment::from_target(target)?;
        let status = status_holding(&held.lock, &held.keyspace_prefix).await?;
        refuse_foreign(held.lock.session(), &deployment, &status).await?;
        Ok(status)
    }

    async fn catalog_ledger(&self, target: &Target) -> Result<Vec<LedgerRow>, MigrationError> {
        let deployment = Deployment::from_target(target)?;
        let session = deployment.connect().await?;
        let migrations = CassandraMigrations::for_status(session, &deployment.keyspace_prefix);
        Runner::new(&migrations, "").catalog_ledger().await
    }

    /// Take the lock, then wait for every registered server to go away,
    /// both within one `timeout` from the start: a migration needs every
    /// replica of the catalog keyspace, and no server may run while the
    /// catalog changes. A server that starts while this waits for the
    /// servers sees the lock and exits 6. An
    /// uninitialized keyspace that holds another program's tables or
    /// `settings` rows is refused before anything is written to it, and
    /// named, since `init` refuses it too; whether it is uninitialized is
    /// read from its ledgers and settings alone, as on MongoDB, so nothing
    /// before the lock reads the policies. A keyspace without the catalog's
    /// `settings` table is not a catalog; `init` creates it before it takes
    /// the lock.
    async fn lock(&self, target: &Target, timeout: Duration) -> Result<HeldLock, MigrationError> {
        let (held, started) = take(target, timeout).await?;
        wait_for_servers(held, target, started, timeout).await
    }

    /// The status is read as the holder once the lock row is held, before
    /// the wait for the servers: a server that migrated the catalog while
    /// this one waited for the row is registered by then, and the wait
    /// would last the whole timeout. The wait for the servers counts
    /// `timeout` without the time of that read.
    async fn lock_unless_migrated(
        &self,
        target: &Target,
        timeout: Duration,
    ) -> Result<Option<HeldLock>, MigrationError> {
        let (held, started) = take(target, timeout).await?;
        let read = Instant::now();
        if status_holding(&held.lock, &held.keyspace_prefix)
            .await
            .is_ok_and(|status| nothing_to_apply(&status))
        {
            held.lock.release().await;
            return Ok(None);
        }
        wait_for_servers(held, target, started + read.elapsed(), timeout)
            .await
            .map(Some)
    }

    async fn run(
        &self,
        lock: &HeldLock,
        release: &str,
        kind: RunKind,
    ) -> Result<RunReport, MigrationError> {
        let held = held(lock)?;
        let migrations = CassandraMigrations::locked(&held.lock, &held.keyspace_prefix)
            .granting(held.app_role.clone())
            .creating(kind == RunKind::Create);
        let runner = Runner::new(&migrations, release);
        match kind {
            RunKind::Create | RunKind::Migrate => runner.migrate().await,
            RunKind::Reconverge => runner.reconverge().await,
        }
    }

    async fn forget(&self, lock: &HeldLock, id: u32) -> Result<(), MigrationError> {
        let held = held(lock)?;
        let migrations = CassandraMigrations::locked(&held.lock, &held.keyspace_prefix);
        Runner::new(&migrations, "").forget(id).await
    }

    /// The catalog keyspace's stores on the lock's session, under its lease.
    /// A Cassandra catalog holds no data connection string row, so
    /// `data_connection` is not read.
    async fn locked_stores(
        &self,
        lock: &HeldLock,
        _data_connection: Option<&str>,
    ) -> Result<Box<dyn LockedStores>, MigrationError> {
        let held = held(lock)?;
        Ok(Box::new(CassandraStores::new(
            held.lock.session().clone(),
            &held.keyspace_prefix,
            Some(held.lock.handle()),
        )))
    }

    async fn release(&self, lock: HeldLock) {
        if let Ok(held) = held(&lock) {
            held.lock.release().await;
        }
    }
}

/// The checks and the take of [`CatalogMigrations::lock`], without its wait
/// for the servers, and the time the take started, from which that wait
/// counts `timeout`.
async fn take(target: &Target, timeout: Duration) -> Result<(Held, Instant), MigrationError> {
    let deployment = Deployment::from_target(target)?;
    let session = deployment.connect().await?;
    let catalog = deployment.catalog_keyspace();
    // Whether this is a catalog, from its ledgers and settings alone: the
    // full status runs the pending migrations' `detect`, which for
    // migration 2 reads every principal's policies, and would run here
    // outside `timeout`. The status under the lock runs it.
    let migrations = CassandraMigrations::for_status(session.clone(), &deployment.keyspace_prefix);
    if !Runner::new(&migrations, "").initialized().await? {
        refuse_foreign(&session, &deployment, &CatalogStatus::Uninitialized).await?;
    }
    if !has_columns(&session, &catalog, "settings", &["key", "value"]).await? {
        return Err(MigrationError::Status(CatalogStatus::Uninitialized));
    }
    let started = Instant::now();
    let lock = MigrationLock::acquire(session, &catalog, LeaseTimes::DEFAULT, timeout).await?;
    Ok((
        Held {
            lock,
            app_role: deployment.app_role_if_other(),
            keyspace_prefix: deployment.keyspace_prefix,
        },
        started,
    ))
}

/// The wait of [`CatalogMigrations::lock`] for the servers, within `timeout`
/// from `started`. The row is released when a server outlasts it.
async fn wait_for_servers(
    held: Held,
    target: &Target,
    started: Instant,
    timeout: Duration,
) -> Result<HeldLock, MigrationError> {
    if let Err(e) = wait_for_no_servers(&held.lock, started, timeout).await {
        held.lock.release().await;
        return Err(e);
    }
    Ok(HeldLock::new(target.location.as_str(), held))
}

#[cfg(test)]
mod tests {
    use extenddb_storage::migrations::{CatalogMigrations, Target};

    use super::CassandraCatalogMigrations;

    #[test]
    fn the_backup_advice_names_the_keyspaces_and_no_password() {
        let advice =
            CassandraCatalogMigrations.backup_advice(&Target::at("app:pw@127.0.0.1:9042/acme"));
        assert_eq!(
            advice,
            "back up the Cassandra catalog keyspace acme_catalog and every account keyspace \
             acme_account_<account id>, with a snapshot on every node taken while every server \
             is stopped"
        );
    }
}
