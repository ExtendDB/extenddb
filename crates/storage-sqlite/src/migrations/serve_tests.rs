// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The server factory reads the catalog status before it opens the
//! database: it serves only `Current` and `AheadCompatible` and writes
//! nothing when it refuses; a dev build creates a missing or empty
//! database first; an in-memory database is created by the runner every
//! time. The startup policy `serve` applies before the factory, which
//! migrates a catalog behind the binary under `catalog_upgrade = "apply"`,
//! and the lock that keeps a migrator, a second migrator and a server
//! apart are tested here too, and so is the refusal of an encryption key
//! that the secret cipher refuses.

use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use extenddb_storage::migrations::{
    CatalogMigrations, CatalogStatus, HeldLock, LedgerRow, Listed, MigrationError, MigrationId,
    Prepared, RunKind, RunReport, Startup, Target, exit, prepare_to_serve,
};
use extenddb_storage::server_components::{
    BackendError, KeySource, ServerComponents, ServerComponentsOptions,
};

use super::tests::{
    DEV_0_1_14, LATEST, RELEASE, copies, exec, load_dump, plain_pool, run, status, temp_db,
};
use super::{SqliteCatalogMigrations, migrate};

const COLLIDING: &str = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"dynamodb:*","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"prod","dynamodb:ResourceTag/env":"dev"}}}]}"#;

fn options(dev: bool) -> ServerComponentsOptions {
    let mut options = ServerComponentsOptions::default();
    options.bootstrap_if_uninitialized = dev;
    options.release = "1.0.0-test";
    options
}

async fn start(path: &str, dev: bool) -> Result<ServerComponents, BackendError> {
    let config = crate::config::SqliteConfig {
        path: path.to_owned(),
        pool_size: 2,
    };
    crate::server_backend::sqlite_server_components_factory(&config, "us-east-1", options(dev))
        .await
}

/// The refusal a factory returned, with its exit code.
fn refusal(result: Result<ServerComponents, BackendError>) -> MigrationError {
    match result {
        Err(BackendError::Catalog(e)) => e,
        Err(other) => panic!("a refusal with an exit code, not {other}"),
        Ok(_) => panic!("the server started"),
    }
}

/// A current catalog as `init` leaves it: every migration, and the
/// encryption key a server reads.
async fn current_catalog(db: &Path) -> String {
    let location = db.to_string_lossy().into_owned();
    super::migrate(&location, "1.0.0-test", Duration::from_secs(5))
        .await
        .expect("a current catalog");
    exec(
        db,
        "INSERT INTO settings (key, value) VALUES \
         ('encryption_key', 'AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=')",
    )
    .await;
    location
}

fn bytes(db: &Path) -> Vec<u8> {
    std::fs::read(db).expect("read the database")
}

#[tokio::test]
async fn a_production_server_refuses_a_missing_catalog_and_creates_no_database() {
    let db = temp_db("serve-missing");
    let err = refusal(start(&db.to_string_lossy(), false).await);
    assert_eq!(err, MigrationError::Status(CatalogStatus::Uninitialized));
    assert_eq!(err.exit_code(), exit::ERROR);
    assert!(!db.exists(), "a refusing server created the database");
}

/// A dev server creates a catalog in a missing or empty file, and refuses a
/// file that holds another program's tables as `migrate --yes` does,
/// naming `extenddb init`, with the file left as it was.
#[tokio::test]
async fn a_dev_server_refuses_a_file_that_is_not_a_catalog() {
    let db = temp_db("serve-dev-foreign");
    exec(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    )
    .await;
    let before = bytes(&db);
    let err = refusal(start(&db.to_string_lossy(), true).await);
    assert_eq!(err, MigrationError::Status(CatalogStatus::Uninitialized));
    assert_eq!(bytes(&db), before, "the dev server wrote to the file");
    assert!(copies(&db).is_empty());

    let empty = temp_db("serve-dev-empty");
    std::fs::write(&empty, b"").expect("an empty file");
    let components = start(&empty.to_string_lossy(), true)
        .await
        .expect("a dev server creates the catalog in an empty file");
    drop(components);
    assert_eq!(
        status(&empty).await,
        CatalogStatus::Current { version: LATEST }
    );
}

#[tokio::test]
async fn a_production_server_refuses_a_released_catalog_and_writes_nothing() {
    let db = temp_db("serve-released");
    load_dump(&db, DEV_0_1_14).await;
    let before = bytes(&db);
    let err = refusal(start(&db.to_string_lossy(), false).await);
    let MigrationError::Status(CatalogStatus::Behind { version, pending }) = &err else {
        panic!("{err:?}");
    };
    assert_eq!(*version, None);
    assert_eq!(pending.len(), MigrationId::ALL.len());
    assert_eq!(err.exit_code(), exit::PENDING);
    assert_eq!(
        bytes(&db),
        before,
        "a refusing server wrote to the database"
    );
    assert!(copies(&db).is_empty());
}

/// A dev build defaults to `catalog_upgrade = "apply"`: `serve` migrates a
/// released catalog through the startup policy, copy included, and the
/// factory then serves it. The factory alone refuses it, as in a
/// production build, so the policy is the one place that migrates.
#[tokio::test]
async fn a_dev_server_migrates_a_released_catalog_with_its_copy_and_serves() {
    let db = temp_db("serve-dev-released");
    load_dump(&db, DEV_0_1_14).await;
    let before = bytes(&db);
    let err = refusal(start(&db.to_string_lossy(), true).await);
    assert_eq!(err.exit_code(), exit::PENDING, "{err:?}");
    assert_eq!(bytes(&db), before, "the factory wrote to the database");
    let dev = Startup {
        creates_uninitialized: true,
        ..startup(true, Duration::from_secs(5))
    };
    let prepared = prepare(&db, &dev).await.expect("the policy migrates");
    assert!(!prepared.run.expect("a run").applied.is_empty());
    let components = start(&db.to_string_lossy(), true)
        .await
        .expect("a dev server starts");
    drop(components);
    assert_eq!(
        status(&db).await,
        CatalogStatus::Current { version: LATEST }
    );
    assert_eq!(
        copies(&db).len(),
        1,
        "the dev build copies before migrating"
    );
}

fn startup(apply: bool, lock_timeout: Duration) -> Startup<'static> {
    Startup {
        apply,
        creates_uninitialized: false,
        release: RELEASE,
        lock_timeout,
        heartbeat: Startup::HEARTBEAT,
    }
}

/// The startup policy `serve` runs before the factory, on the file at `db`.
async fn prepare(db: &Path, startup: &Startup<'_>) -> Result<Prepared, MigrationError> {
    let target = Target::at(db.to_string_lossy());
    prepare_to_serve(&SqliteCatalogMigrations, &target, startup, &|_| {}).await
}

/// `apply` migrates a released catalog before the server opens it, taking
/// the copy first, and a production server then serves it; `refuse` exits
/// 3 and writes nothing.
#[tokio::test]
async fn apply_migrates_a_released_catalog_before_the_server_opens_it() {
    let db = temp_db("startup-apply");
    load_dump(&db, DEV_0_1_14).await;
    let before = bytes(&db);
    let err = prepare(&db, &startup(false, Duration::from_secs(5)))
        .await
        .expect_err("refused");
    assert_eq!(err.exit_code(), exit::PENDING, "{err:?}");
    assert_eq!(bytes(&db), before, "refuse wrote to the database");
    assert!(copies(&db).is_empty());

    let prepared = prepare(&db, &startup(true, Duration::from_secs(5)))
        .await
        .expect("applied");
    let report = prepared.run.expect("a run");
    assert_eq!(report.from, None);
    assert_eq!(report.to, Some(LATEST));
    assert_eq!(report.applied.len(), MigrationId::ALL.len());
    assert_eq!(copies(&db).len(), 1, "the copy is taken before the run");
    drop(
        start(&db.to_string_lossy(), false)
            .await
            .expect("a production server serves the migrated catalog"),
    );
    assert_eq!(
        status(&db).await,
        CatalogStatus::Current { version: LATEST }
    );
}

#[tokio::test]
async fn apply_on_a_current_catalog_writes_nothing() {
    let db = temp_db("startup-current");
    current_catalog(&db).await;
    let before = bytes(&db);
    let prepared = prepare(&db, &startup(true, Duration::from_secs(5)))
        .await
        .expect("served");
    assert_eq!(prepared, Prepared::default());
    assert_eq!(bytes(&db), before, "a current catalog was written to");
    assert!(copies(&db).is_empty());
}

#[tokio::test]
async fn apply_on_a_catalog_that_needs_attention_exits_5_and_writes_nothing() {
    let db = temp_db("startup-attention");
    load_dump(&db, DEV_0_1_14).await;
    collide(&db).await;
    let before = bytes(&db);
    let err = prepare(&db, &startup(true, Duration::from_secs(5)))
        .await
        .expect_err("refused");
    assert!(
        matches!(
            err,
            MigrationError::Status(CatalogStatus::NeedsAttention { .. })
        ),
        "{err:?}"
    );
    assert_eq!(err.exit_code(), exit::ATTENTION);
    assert_eq!(bytes(&db), before);
    assert!(copies(&db).is_empty());
}

/// Another process holds the database's lock: `apply` waits for it up to
/// the timeout, then exits 6 with the catalog still behind and unchanged.
#[cfg(unix)]
#[tokio::test]
async fn apply_waits_for_a_held_lock_and_exits_6() {
    let db = temp_db("startup-locked");
    load_dump(&db, DEV_0_1_14).await;
    let before = bytes(&db);
    let holder = crate::serve_lock::ServeLock::acquire(&db).expect("another process's lock");
    let started = std::time::Instant::now();
    let err = prepare(&db, &startup(true, Duration::from_millis(800)))
        .await
        .expect_err("locked");
    assert!(
        started.elapsed() >= Duration::from_millis(700),
        "it waited {:?}",
        started.elapsed()
    );
    assert!(matches!(err, MigrationError::Locked(_)), "{err:?}");
    assert_eq!(err.exit_code(), exit::LOCKED);
    assert_eq!(bytes(&db), before);
    assert!(copies(&db).is_empty());
    drop(holder);
}

/// Two `prepare_to_serve` runs under `apply` on a released catalog, both
/// waiting for a lock another process holds, as the checks of two servers
/// started together do after their first status read: once it is free, one
/// migrates the catalog, and the other applies nothing. The servers are not
/// started here: a server holds the file's lock for its whole life, so one
/// of two servers on one file exits 6 when its factory takes the lock.
#[cfg(unix)]
#[tokio::test]
async fn two_prepare_to_serve_runs_under_apply_migrate_once() {
    let db = temp_db("startup-two");
    load_dump(&db, DEV_0_1_14).await;
    let holder = crate::serve_lock::ServeLock::acquire(&db).expect("another process's lock");
    let waiting = AtomicUsize::new(0);
    let progress = |line: &str| {
        if line.starts_with("taking the migration lock") {
            waiting.fetch_add(1, Ordering::SeqCst);
        }
    };
    let target = Target::at(db.to_string_lossy());
    let apply = startup(true, Duration::from_secs(60));
    let free = async {
        while waiting.load(Ordering::SeqCst) < 2 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        drop(holder);
    };
    let (a, b, ()) = tokio::join!(
        prepare_to_serve(&SqliteCatalogMigrations, &target, &apply, &progress),
        prepare_to_serve(&SqliteCatalogMigrations, &target, &apply, &progress),
        free,
    );
    let mut applied: Vec<usize> = [a.expect("first"), b.expect("second")]
        .iter()
        .map(|p| p.run.as_ref().expect("each made a run").applied.len())
        .collect();
    applied.sort_unstable();
    assert_eq!(
        applied,
        [0, MigrationId::ALL.len()],
        "one migrates, and the other applies nothing"
    );
    assert_eq!(copies(&db).len(), 1);
    assert_eq!(
        status(&db).await,
        CatalogStatus::Current { version: LATEST }
    );
}

/// The SQLite backend, counting the runs it is asked to make.
#[derive(Default)]
struct CountingRuns {
    runs: AtomicUsize,
}

#[async_trait]
impl CatalogMigrations for CountingRuns {
    fn listed(&self, id: MigrationId) -> Listed {
        SqliteCatalogMigrations.listed(id)
    }
    fn backup_advice(&self, target: &Target) -> String {
        SqliteCatalogMigrations.backup_advice(target)
    }
    fn in_process(&self, target: &Target) -> bool {
        SqliteCatalogMigrations.in_process(target)
    }
    async fn server_creates_catalog(&self, target: &Target) -> Result<bool, MigrationError> {
        SqliteCatalogMigrations.server_creates_catalog(target).await
    }
    async fn status(&self, target: &Target) -> Result<CatalogStatus, MigrationError> {
        SqliteCatalogMigrations.status(target).await
    }
    async fn catalog_ledger(&self, target: &Target) -> Result<Vec<LedgerRow>, MigrationError> {
        SqliteCatalogMigrations.catalog_ledger(target).await
    }
    async fn lock(&self, target: &Target, timeout: Duration) -> Result<HeldLock, MigrationError> {
        SqliteCatalogMigrations.lock(target, timeout).await
    }
    async fn run(
        &self,
        lock: &HeldLock,
        release: &str,
        kind: RunKind,
    ) -> Result<RunReport, MigrationError> {
        self.runs.fetch_add(1, Ordering::SeqCst);
        SqliteCatalogMigrations.run(lock, release, kind).await
    }
    async fn forget(&self, lock: &HeldLock, id: u32) -> Result<(), MigrationError> {
        SqliteCatalogMigrations.forget(lock, id).await
    }
}

/// Another process migrates the catalog while this one waits for the lock:
/// under the lock this one finds it current, and releases the lock and
/// serves it without the backend's run, so it writes nothing to the
/// database and takes no copy.
#[cfg(unix)]
#[tokio::test]
async fn a_catalog_migrated_during_the_wait_is_served_with_nothing_written() {
    let db = temp_db("startup-migrated-meanwhile");
    load_dump(&db, DEV_0_1_14).await;
    let location = db.to_string_lossy().into_owned();
    let other = crate::serve_lock::ServeLock::acquire(&db).expect("another process's lock");
    let backend = CountingRuns::default();
    let waiting = AtomicUsize::new(0);
    let progress = |line: &str| {
        if line.starts_with("taking the migration lock") {
            waiting.fetch_add(1, Ordering::SeqCst);
        }
    };
    let target = Target::at(location.as_str());
    let apply = startup(true, Duration::from_secs(60));
    let other_process = async {
        while waiting.load(Ordering::SeqCst) < 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        super::file_database::migrate_holding(&location, RELEASE, &other)
            .await
            .expect("the other process migrates");
        let written = (bytes(&db), copies(&db));
        drop(other);
        written
    };
    let (prepared, (after_other, copies_after_other)) = tokio::join!(
        prepare_to_serve(&backend, &target, &apply, &progress),
        other_process,
    );
    let report = prepared.expect("served").run.expect("a run under the lock");
    assert!(report.applied.is_empty(), "{report:?}");
    assert_eq!(report.to, Some(LATEST));
    assert_eq!(backend.runs.load(Ordering::SeqCst), 0, "the backend ran");
    assert_eq!(bytes(&db), after_other, "the waiting process wrote");
    assert_eq!(copies(&db), copies_after_other);
    assert_eq!(copies(&db).len(), 1, "only the other process's copy");
    assert_eq!(
        status(&db).await,
        CatalogStatus::Current { version: LATEST }
    );
}

/// Another process migrates the catalog while this one waits for the lock,
/// and keeps the lock, as a server that migrated the catalog at startup and
/// serves it does: this one reads the status between its attempts, finds
/// the catalog migrated, and returns well before its lock timeout, with
/// nothing written. Before that read, it waited out the whole timeout.
#[cfg(unix)]
#[tokio::test]
async fn a_catalog_a_server_migrated_during_the_wait_is_served_before_the_timeout() {
    let db = temp_db("startup-migrated-by-a-server");
    load_dump(&db, DEV_0_1_14).await;
    let location = db.to_string_lossy().into_owned();
    let server = crate::serve_lock::ServeLock::acquire(&db).expect("the other server's lock");
    let waiting = AtomicUsize::new(0);
    let progress = |line: &str| {
        if line.starts_with("taking the migration lock") {
            waiting.fetch_add(1, Ordering::SeqCst);
        }
    };
    let target = Target::at(location.as_str());
    // The bound below, half of this, covers the other server's migration,
    // which takes more than 10 s on a loaded host.
    let timeout = Duration::from_secs(90);
    let apply = startup(true, timeout);
    let started = std::time::Instant::now();
    let other_server = async {
        while waiting.load(Ordering::SeqCst) < 1 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        super::file_database::migrate_holding(&location, RELEASE, &server)
            .await
            .expect("the other server migrates");
        (bytes(&db), copies(&db))
    };
    let (prepared, (after_other, copies_after_other)) = tokio::join!(
        prepare_to_serve(&SqliteCatalogMigrations, &target, &apply, &progress),
        other_server,
    );
    let took = started.elapsed();
    let report = prepared.expect("served").run.expect("a run");
    assert!(report.applied.is_empty(), "{report:?}");
    assert!(took < timeout / 2, "it returned after {took:?}");
    assert_eq!(bytes(&db), after_other, "the waiting process wrote");
    assert_eq!(copies(&db), copies_after_other);
    drop(server);
}

/// A dev build's policy refuses, before the server starts, a file that
/// holds another program's tables, with the refusal the server's factory
/// gives it, and writes nothing; an empty file is left to the server, which
/// creates the catalog in it.
#[tokio::test]
async fn a_dev_policy_refuses_a_file_that_holds_another_programs_tables() {
    let db = temp_db("startup-dev-foreign");
    exec(
        &db,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT)",
    )
    .await;
    let before = bytes(&db);
    let dev = Startup {
        creates_uninitialized: true,
        ..startup(true, Duration::from_secs(5))
    };
    let err = prepare(&db, &dev).await.expect_err("refused");
    assert_eq!(err, MigrationError::Status(CatalogStatus::Uninitialized));
    assert_eq!(err.exit_code(), exit::ERROR);
    assert_eq!(err, refusal(start(&db.to_string_lossy(), true).await));
    assert_eq!(bytes(&db), before, "the policy wrote to the file");
    assert!(copies(&db).is_empty());

    let empty = temp_db("startup-dev-empty");
    std::fs::write(&empty, b"").expect("an empty file");
    let prepared = prepare(&empty, &dev).await.expect("left to the server");
    assert_eq!(prepared, Prepared::default());
}

/// An in-memory database belongs to the server that opens it: the policy
/// reads nothing, and the server creates the catalog.
#[tokio::test]
async fn an_in_memory_database_is_left_to_its_server() {
    let target = Target::at(":memory:");
    assert!(SqliteCatalogMigrations.in_process(&target));
    assert!(!SqliteCatalogMigrations.in_process(&Target::at("/srv/x.sqlite")));
    let prepared = prepare_to_serve(
        &SqliteCatalogMigrations,
        &target,
        &startup(true, Duration::from_secs(5)),
        &|_| {},
    )
    .await
    .expect("left to the server");
    assert_eq!(prepared, Prepared::default());
}

#[tokio::test]
async fn a_dev_server_creates_a_missing_catalog_and_its_rows() {
    let db = temp_db("serve-dev-missing");
    let components = start(&db.to_string_lossy(), true)
        .await
        .expect("a dev server creates the catalog");
    let key = components
        .catalog_store
        .get_setting("encryption_key")
        .await
        .expect("read");
    assert!(key.is_some(), "the dev rows are written");
    drop(components);
    assert_eq!(
        status(&db).await,
        CatalogStatus::Current { version: LATEST }
    );
    assert!(copies(&db).is_empty(), "a new database has nothing to copy");
}

/// A dev server writes no catalog key into a catalog that has a key ring,
/// whether or not it then starts.
#[tokio::test]
async fn a_dev_server_writes_no_catalog_key_beside_a_key_ring() {
    let db = temp_db("serve-dev-ring");
    let location = db.to_string_lossy().into_owned();
    super::migrate(&location, "1.0.0-test", Duration::from_secs(5))
        .await
        .expect("a current catalog");
    exec(
        &db,
        "INSERT INTO settings (key, value) VALUES ('encryption_key_ring', '{}')",
    )
    .await;
    let _ = start(&location, true).await;
    let pool = plain_pool(&db).await;
    let key: Option<String> =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'encryption_key'")
            .fetch_optional(&pool)
            .await
            .expect("read");
    pool.close().await;
    assert!(key.is_none(), "the dev bootstrap wrote a catalog key");
}

/// Give a released catalog's first IAM user a policy migration 2 cannot
/// rewrite, so its status is `NeedsAttention`.
async fn collide(db: &Path) {
    let pool = plain_pool(db).await;
    let (account, user): (String, String) =
        sqlx::query_as("SELECT account_id, user_name FROM iam_users LIMIT 1")
            .fetch_one(&pool)
            .await
            .expect("an IAM user");
    sqlx::query(
        "INSERT INTO iam_policies (account_id, principal_type, principal_name, policy_name, \
         policy_document) VALUES (?, 'user', ?, 'colliding', ?)",
    )
    .bind(&account)
    .bind(&user)
    .bind(COLLIDING)
    .execute(&pool)
    .await
    .expect("policy");
    pool.close().await;
}

#[tokio::test]
async fn a_dev_server_refuses_a_catalog_that_needs_attention() {
    let db = temp_db("serve-dev-attention");
    load_dump(&db, DEV_0_1_14).await;
    collide(&db).await;
    let before = bytes(&db);
    let err = refusal(start(&db.to_string_lossy(), true).await);
    assert!(
        matches!(
            err,
            MigrationError::Status(CatalogStatus::NeedsAttention { .. })
        ),
        "{err:?}"
    );
    assert_eq!(err.exit_code(), exit::ATTENTION);
    assert_eq!(bytes(&db), before);
    assert!(copies(&db).is_empty());
}

#[tokio::test]
async fn a_server_refuses_while_a_migration_holds_the_database() {
    let db = temp_db("serve-locked");
    let location = current_catalog(&db).await;
    let lock = super::lock_for_migration(&location, Duration::ZERO, false)
        .await
        .expect("the migration lock");
    let err = refusal(start(&location, false).await);
    assert!(matches!(err, MigrationError::Locked(_)), "{err:?}");
    assert_eq!(err.exit_code(), exit::LOCKED);
    drop(lock);
    drop(
        start(&location, false)
            .await
            .expect("starts once the lock is free"),
    );
}

/// A server refuses a catalog whose encryption key the secret cipher refuses,
/// and names the reason. Without the check it started, and every signed
/// request failed with a 500.
#[tokio::test]
async fn a_server_refuses_an_encryption_key_the_cipher_refuses() {
    let db = temp_db("serve-bad-key");
    let location = current_catalog(&db).await;
    let set_key =
        |key: &str| format!("UPDATE settings SET value = '{key}' WHERE key = 'encryption_key'");
    // 32 bytes and a trailing newline.
    exec(
        &db,
        &set_key("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=\n"),
    )
    .await;
    match start(&location, false).await {
        Err(BackendError::InvalidEncryptionKey(r)) => {
            assert!(r.starts_with("decode encryption key: "), "{r}");
        }
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(_) => panic!("the server started"),
    }
    exec(
        &db,
        &set_key("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="),
    )
    .await;
    drop(
        start(&location, false)
            .await
            .expect("starts with a 32-byte key"),
    );
}

#[tokio::test]
async fn a_server_serves_a_catalog_ahead_by_additive_migrations_only() {
    let db = temp_db("serve-ahead");
    let location = current_catalog(&db).await;
    exec(
        &db,
        &format!(
            "INSERT INTO extenddb_migrations (id, name, kind, checksum, outcome, notes, \
             applied_by) VALUES ({}, 'later', 'additive', 'x', 'applied', '', 'later')",
            LATEST + 1
        ),
    )
    .await;
    drop(
        start(&location, false)
            .await
            .expect("an additive catalog serves"),
    );
    exec(
        &db,
        &format!(
            "UPDATE extenddb_migrations SET kind = 'breaking' WHERE id = {}",
            LATEST + 1
        ),
    )
    .await;
    let err = refusal(start(&location, false).await);
    assert_eq!(err.exit_code(), exit::AHEAD_INCOMPATIBLE, "{err:?}");
}

#[tokio::test]
async fn an_in_memory_server_creates_its_catalog_through_the_runner() {
    let components = start(":memory:", false)
        .await
        .expect("an in-memory server starts");
    let version = components
        .catalog_store
        .get_setting("catalog_version")
        .await
        .expect("read");
    assert_eq!(version, Some(LATEST.to_string()));
}

/// An in-memory catalog is new at each start, so it refuses key_file.
#[tokio::test]
async fn an_in_memory_server_refuses_a_key_file() {
    let config = crate::config::SqliteConfig {
        path: ":memory:".to_owned(),
        pool_size: 2,
    };
    let mut options = options(false);
    options.key_source = KeySource::Kek(zeroize::Zeroizing::new([3; 32]).into());
    match crate::server_backend::sqlite_server_components_factory(&config, "us-east-1", options)
        .await
    {
        Err(BackendError::InitializationFailed(message)) => {
            assert!(message.contains("in-memory"), "{message}");
        }
        Err(other) => panic!("refused for another reason: {other}"),
        Ok(_) => panic!("an in-memory server started with key_file"),
    }
}

/// A switched catalog (a key ring, no catalog key) starts with the KEK of
/// its ring, and both stores then hold the ring's DEK; without key_file, or
/// with another KEK, the server refuses.
#[tokio::test]
async fn a_server_loads_the_dek_of_a_switched_catalog_with_its_kek() {
    use extenddb_storage::key_ring::KeyRing;
    use extenddb_storage::secret_keys::SecretKeys;

    const KEK: [u8; 32] = [3; 32];
    let db = temp_db("serve-ring");
    let location = current_catalog(&db).await;
    let pool = plain_pool(&db).await;
    let catalog_id: String =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'catalog_id'")
            .fetch_one(&pool)
            .await
            .expect("the catalog id");
    let dek = SecretKeys::dek_for_tests([5; 32], 1, &catalog_id);
    let ring = KeyRing::seal(&KEK, &catalog_id, &[&dek], false, None).expect("a ring");
    sqlx::query("DELETE FROM settings WHERE key = 'encryption_key'")
        .execute(&pool)
        .await
        .expect("delete the catalog key");
    sqlx::query("INSERT INTO settings (key, value) VALUES ('encryption_key_ring', ?)")
        .bind(ring.to_json())
        .execute(&pool)
        .await
        .expect("write the ring");
    pool.close().await;

    let start_with = |key_source: KeySource| {
        let location = location.clone();
        async move {
            let config = crate::config::SqliteConfig {
                path: location,
                pool_size: 2,
            };
            let mut options = options(false);
            options.key_source = key_source;
            crate::server_backend::sqlite_server_components_factory(&config, "us-east-1", options)
                .await
        }
    };
    let kek = |bytes: [u8; 32]| KeySource::Kek(zeroize::Zeroizing::new(bytes).into());
    let started = start_with(kek(KEK)).await.expect("starts with the KEK");
    let keys = started.catalog_store.secret_keys().expect("a key holder");
    assert_eq!(keys.dek_id(), Some(1));
    drop(started);
    for (source, expected) in [
        (KeySource::CatalogKey, "Set [auth.encryption] key_file"),
        (kek([4; 32]), "and the key file holds the KEK with id"),
    ] {
        match start_with(source).await {
            Err(BackendError::InitializationFailed(message)) => {
                assert!(message.contains(expected), "{message}");
            }
            Err(other) => panic!("refused for another reason: {other}"),
            Ok(_) => panic!("the server started"),
        }
    }
}

#[tokio::test]
async fn two_migrators_apply_once() {
    let db = temp_db("two");
    load_dump(&db, DEV_0_1_14).await;
    let (a, b) = tokio::join!(run(&db), run(&db));
    let (a, b) = (a.expect("first"), b.expect("second"));
    assert_eq!(
        [a.applied.is_empty(), b.applied.is_empty()]
            .iter()
            .filter(|e| **e)
            .count(),
        1,
        "one applies and the other finds nothing to do: {a:?} {b:?}"
    );
    assert_eq!(
        status(&db).await,
        CatalogStatus::Current { version: LATEST }
    );
    assert_eq!(copies(&db).len(), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn the_lock_is_retried_and_times_out_with_exit_6() {
    let db = temp_db("lock");
    run(&db).await.expect("fresh");
    let server = crate::serve_lock::ServeLock::acquire(&db).expect("server lock");
    let started = std::time::Instant::now();
    let err = super::lock_for_migration(&db.to_string_lossy(), Duration::from_millis(600), false)
        .await
        .expect_err("held");
    assert!(started.elapsed() >= Duration::from_millis(500), "it waited");
    assert_eq!(err.exit_code(), exit::LOCKED);
    // Released while a migrator waits: the migrator proceeds.
    let release = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(400)).await;
        drop(server);
    });
    super::lock_for_migration(&db.to_string_lossy(), Duration::from_secs(5), false)
        .await
        .expect("taken after the server stops")
        .expect("a file database");
    release.await.expect("release");
}

/// The server's factory holds the serve lock before it opens the engine; a
/// second `flock` from the same process is refused, so it migrates through
/// the entry point that takes the held lock.
#[cfg(unix)]
#[tokio::test]
async fn a_caller_holding_the_serve_lock_migrates_through_migrate_holding() {
    let db = temp_db("holding");
    load_dump(&db, DEV_0_1_14).await;
    let location = db.to_string_lossy().into_owned();
    let held = crate::serve_lock::ServeLock::acquire(&db).expect("serve lock");
    let err = migrate(&location, RELEASE, Duration::from_millis(300))
        .await
        .expect_err("the lock is this process's own");
    assert_eq!(err.exit_code(), exit::LOCKED);
    let report = super::file_database::migrate_holding(&location, RELEASE, &held)
        .await
        .expect("migrate holding the lock");
    assert_eq!(report.to, Some(LATEST));
    assert_eq!(
        status(&db).await,
        CatalogStatus::Current { version: LATEST }
    );

    // Another database's lock is not this one's.
    let other = temp_db("holding-other");
    let other_lock = crate::serve_lock::ServeLock::acquire(&other).expect("other lock");
    let refused = super::file_database::migrate_holding(&location, RELEASE, &other_lock).await;
    assert!(
        matches!(refused, Err(MigrationError::Refused(_))),
        "{refused:?}"
    );
    drop(held);
}

/// The stores of a held migration lock read and write the catalog, and a
/// server refuses to start while the lock is held.
#[tokio::test]
async fn the_stores_of_a_held_lock_write_the_catalog() {
    use extenddb_storage::migrations::{CatalogMigrations, Target};
    use extenddb_storage::secret_keys::SecretTable;

    let db = temp_db("locked-stores");
    let location = current_catalog(&db).await;
    let migrations = super::SqliteCatalogMigrations;
    let lock = migrations
        .lock(&Target::at(&location), Duration::from_secs(5))
        .await
        .expect("the migration lock");
    let stores = migrations
        .locked_stores(&lock, None)
        .await
        .expect("the stores of the lock");
    stores
        .settings()
        .set_setting("locked_stores_test", "written")
        .await
        .expect("write a setting");
    let page = stores
        .management()
        .read_secret_page(SecretTable::AccessKeys, None, 10)
        .await
        .expect("read the access keys");
    assert!(page.rows.is_empty());
    let err = refusal(start(&location, false).await);
    assert!(matches!(err, MigrationError::Locked(_)), "{err:?}");
    drop(stores);
    migrations.release(lock).await;
    let pool = plain_pool(&db).await;
    let value: Option<String> =
        sqlx::query_scalar("SELECT value FROM settings WHERE key = 'locked_stores_test'")
            .fetch_optional(&pool)
            .await
            .expect("read");
    pool.close().await;
    assert_eq!(value.as_deref(), Some("written"));
}
