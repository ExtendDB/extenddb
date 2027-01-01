// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Modes of the SQLite database file and its `-wal` and `-shm` files after
//! `init`, `serve`, a first write, a clean stop and a second `serve`. The
//! database holds the encryption key beside the secrets it protects, so the
//! files must be readable by their owner only, whatever the umask.
//!
//! SQLite creates a database file at 0644 less the umask, and each sidecar
//! with the mode of the database file. These tests run in their own process
//! and set a umask of 022, under which that default comes out 0644. The first
//! test shows that a connection opened outside the crate's openers does leave
//! 0644 files under this umask, so the other tests measure the openers.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::time::Duration;

use extenddb_storage::bootstrapper::{Bootstrapper, write_bootstrap_rows};
use extenddb_storage::migrations::{
    CatalogMigrations, CatalogStatus, RunKind, run_locked, run_with_status,
};
use extenddb_storage::server_components::{ServerComponents, ServerComponentsOptions};
use extenddb_storage::{MetadataEngine, TableEngine};
use extenddb_storage_sqlite::migrations::{SqliteCatalogMigrations, SqliteMigrations};
use extenddb_storage_sqlite::{SqliteBootstrapper, SqliteConfig, SqliteEngine};

const ACCOUNT: &str = "000000000000";

/// The release the migration ledger records for these runs.
const RELEASE: &str = "1.0.0-test";

const LOCK_TIMEOUT: Duration = Duration::from_secs(10);

/// A fresh directory for one test, with the process umask set to 022. The
/// directory is removed when it is dropped, also when the test fails.
fn deployment_dir() -> tempfile::TempDir {
    // SAFETY: umask reads and replaces the process file-mode mask and has no
    // other effect; every test in this binary sets the same value.
    unsafe { libc::umask(0o022) };
    tempfile::Builder::new()
        .prefix("extenddb-file-modes-")
        .tempdir()
        .expect("dir")
}

fn database_path(dir: &Path) -> String {
    dir.join("x.sqlite").to_string_lossy().into_owned()
}

/// Name and mode of every file directly in `dir`. A file that a closing
/// connection removes between the listing and the stat is skipped.
fn modes(dir: &Path) -> BTreeMap<String, u32> {
    std::fs::read_dir(dir)
        .expect("read_dir")
        .filter_map(|entry| {
            let entry = entry.expect("entry");
            let meta = match std::fs::metadata(entry.path()) {
                Ok(meta) => meta,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return None,
                Err(e) => panic!("{}: {e}", entry.path().display()),
            };
            Some((
                entry.file_name().to_string_lossy().into_owned(),
                meta.permissions().mode() & 0o777,
            ))
        })
        .collect()
}

/// Every file in `dir` is 0600; `expected` names files that must be there.
fn assert_owner_only(dir: &Path, step: &str, expected: &[&str]) {
    let modes = modes(dir);
    assert!(
        modes.contains_key("x.sqlite"),
        "after {step}: no database file in {modes:?}"
    );
    for name in expected {
        assert!(
            modes.contains_key(*name),
            "after {step}: {name} missing from {modes:?}"
        );
    }
    for (name, mode) in &modes {
        assert_eq!(
            *mode, 0o600,
            "after {step}: {name} is {mode:o} in {modes:?}"
        );
    }
}

fn set_every_mode(dir: &Path, mode: u32) {
    for name in modes(dir).keys() {
        std::fs::set_permissions(dir.join(name), std::fs::Permissions::from_mode(mode))
            .expect("chmod");
    }
}

/// What `extenddb init --backend sqlite` does: the bootstrapper's steps, then
/// under the migration lock the catalog's migrations, the rows a server needs
/// and the data connection.
async fn init(path: &str) {
    let bootstrapper = SqliteBootstrapper::new(path);
    bootstrapper
        .ensure_app_user()
        .await
        .expect("ensure_app_user");
    bootstrapper
        .grant_app_role_to_admin()
        .await
        .expect("grant_app_role_to_admin");
    bootstrapper
        .create_catalog_db()
        .await
        .expect("create_catalog_db");
    bootstrapper.create_data_db().await.expect("create_data_db");
    let migrations = SqliteCatalogMigrations;
    let target = bootstrapper.init_target();
    let lock = migrations.lock(&target, LOCK_TIMEOUT).await.expect("lock");
    let status = migrations
        .status_under_lock(&lock, &target)
        .await
        .expect("status");
    assert_eq!(status, CatalogStatus::Uninitialized);
    run_with_status(&migrations, &status, &lock, RELEASE, RunKind::Create)
        .await
        .expect("catalog migrations");
    bootstrapper.hold(&lock);
    write_bootstrap_rows(&bootstrapper, None, None)
        .await
        .expect("bootstrap rows");
    bootstrapper
        .record_data_connection()
        .await
        .expect("record_data_connection");
    migrations.release(lock).await;
}

/// What `extenddb migrate --yes` opens on a catalog with nothing pending: the
/// lock, the status under it, then the runner's connection.
async fn migrate(path: &str) {
    let migrations = SqliteCatalogMigrations;
    let target = SqliteBootstrapper::new(path).init_target();
    let lock = migrations.lock(&target, LOCK_TIMEOUT).await.expect("lock");
    let report = run_locked(&migrations, &target, &lock, RELEASE, RunKind::Migrate).await;
    migrations.release(lock).await;
    assert!(report.expect("migrate").applied.is_empty());
}

/// What `extenddb serve` does to open the database.
async fn serve(path: &str, options: ServerComponentsOptions) -> ServerComponents {
    let config = SqliteConfig {
        path: path.to_owned(),
        pool_size: 2,
    };
    (extenddb_storage_sqlite::backend().server_components)(&config, "us-east-1", options)
        .await
        .expect("server components")
}

/// A first write: an account through the management store (the opener the
/// `encryption-key` commands use), then CreateTable and TagResource through
/// the engine.
async fn first_write(path: &str, components: &ServerComponents) {
    let management = (extenddb_storage_sqlite::backend().management_store)(path)
        .await
        .expect("management store");
    management
        .create_account(ACCOUNT, "modes")
        .await
        .expect("create account");
    let input: extenddb_core::types::CreateTableInput = serde_json::from_value(serde_json::json!({
        "TableName": "modes",
        "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
        "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
        "BillingMode": "PAY_PER_REQUEST"
    }))
    .expect("input");
    let engine = &*components.engine;
    TableEngine::create_table(engine, ACCOUNT, input)
        .await
        .expect("create table");
    MetadataEngine::tag_resource(
        engine,
        &format!("arn:aws:dynamodb:us-east-1:{ACCOUNT}:table/modes"),
        &[extenddb_core::types::Tag {
            key: "k".to_owned(),
            value: "v".to_owned(),
        }],
    )
    .await
    .expect("tag resource");
}

/// The control for the other tests: a connection that none of the crate's
/// openers made leaves the database and its sidecars at 0644 under this
/// umask, so a 0600 result below comes from the openers, not the umask.
#[tokio::test]
async fn a_connection_outside_the_openers_leaves_0644_files() {
    use sqlx::Executor;
    let tmp = deployment_dir();
    let dir = tmp.path();
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                conn.execute("PRAGMA journal_mode = WAL").await?;
                Ok(())
            })
        })
        .connect(&format!("sqlite://{}?mode=rwc", database_path(dir)))
        .await
        .expect("connect");
    sqlx::query("CREATE TABLE t (k INTEGER PRIMARY KEY)")
        .execute(&pool)
        .await
        .expect("write");
    let modes = modes(dir);
    for name in ["x.sqlite", "x.sqlite-wal", "x.sqlite-shm"] {
        assert_eq!(modes.get(name), Some(&0o644), "{name} in {modes:?}");
    }
    pool.close().await;
}

/// `init`, `serve`, a first write, a clean stop and a second `serve` leave
/// every file owner-only, with the WAL sidecars present while a server is up.
#[tokio::test]
async fn init_serve_write_stop_and_restart_leave_every_file_owner_only() {
    let tmp = deployment_dir();
    let dir = tmp.path();
    let path = database_path(dir);
    let sidecars = ["x.sqlite-wal", "x.sqlite-shm"];

    init(&path).await;
    assert_owner_only(dir, "init", &["x.sqlite.lock"]);

    let components = serve(&path, ServerComponentsOptions::default()).await;
    assert_owner_only(dir, "serve", &sidecars);

    first_write(&path, &components).await;
    assert_owner_only(dir, "the first write", &sidecars);

    drop(components);
    assert_owner_only(dir, "a clean stop", &[]);

    let again = serve(&path, ServerComponentsOptions::default()).await;
    assert_owner_only(dir, "a second serve", &sidecars);
    drop(again);
}

/// A dev-mode `serve` that bootstraps a database no `init` created makes it
/// owner-only too.
#[tokio::test]
async fn a_bootstrapping_serve_creates_owner_only_files() {
    let tmp = deployment_dir();
    let dir = tmp.path();
    let path = database_path(dir);
    let mut options = ServerComponentsOptions::default();
    options.bootstrap_if_uninitialized = true;
    let components = serve(&path, options).await;
    assert_owner_only(
        dir,
        "a bootstrapping serve",
        &["x.sqlite-wal", "x.sqlite-shm"],
    );
    drop(components);
}

/// Files left at 0644 by an earlier version are set to 0600 by the next
/// `serve`, and by the next `migrate --yes`, before anything reads them.
#[tokio::test]
async fn serve_and_migrate_restrict_files_left_at_0644() {
    let tmp = deployment_dir();
    let dir = tmp.path();
    let path = database_path(dir);
    init(&path).await;

    set_every_mode(dir, 0o644);
    let components = serve(&path, ServerComponentsOptions::default()).await;
    assert_owner_only(
        dir,
        "serve over 0644 files",
        &["x.sqlite-wal", "x.sqlite-shm"],
    );
    drop(components);

    set_every_mode(dir, 0o644);
    migrate(&path).await;
    assert_owner_only(dir, "migrate over 0644 files", &[]);
}

/// The migration runner's connection creates a missing database whatever the
/// location asks. On a `sqlite:` URL without `mode=rwc` whose path is a
/// dangling symlink, the runner creates the link's target at 0600 before the
/// connect, so SQLite never creates the database, and the sidecars take 0600
/// from it. Nothing narrows the files after the connect.
#[tokio::test]
async fn the_migration_runner_creates_the_target_of_a_dangling_symlink_owner_only() {
    let tmp = deployment_dir();
    let dir = tmp.path();
    let link = dir.join("x.sqlite");
    std::os::unix::fs::symlink(dir.join("target.sqlite"), &link).expect("symlink");
    let location = format!("sqlite://{}", link.display());
    let runner = SqliteMigrations::open(&location).await.expect("open");
    assert_owner_only(
        dir,
        "the migration runner's open",
        &["target.sqlite", "target.sqlite-wal", "target.sqlite-shm"],
    );
    drop(runner);
}

/// A database file the runner cannot create is an error that names it, and
/// SQLite opens nothing: here the target of a dangling symlink, in a
/// directory that does not exist.
#[tokio::test]
async fn the_migration_runner_reports_a_database_file_it_cannot_create() {
    let tmp = deployment_dir();
    let dir = tmp.path();
    let target = dir.join("missing").join("target.sqlite");
    let link = dir.join("x.sqlite");
    std::os::unix::fs::symlink(&target, &link).expect("symlink");
    let err = SqliteMigrations::open(&link.to_string_lossy())
        .await
        .err()
        .expect("the runner opened a database it could not create");
    assert_eq!(
        err.to_string(),
        format!(
            "create the database file {}: No such file or directory (os error 2)",
            target.display()
        )
    );
}

/// Over a database an earlier version left at 0644 with no sidecars, the
/// migration runner's open never shows a `-wal` or `-shm` file wider than
/// 0600: the database is narrowed before SQLite opens it, so the sidecars
/// SQLite creates take 0600 from the start. A thread reads their modes for as
/// long as the open runs. A narrowing after the connect would repair the end
/// state, so only these reads can see the sidecars' first mode.
///
/// The test waits for `init`'s connections to close before it starts, and
/// does not remove the sidecars itself. `init` drops its pools, and each
/// connection closes on its own thread after `init` returns. SQLite maps one
/// `-shm` per database file and process: a sidecar removed while such a
/// connection is still open stays mapped, and the runner's connection then
/// shares the removed file and creates no `-shm`. The last connection to
/// close removes both sidecars, so their absence shows that none is open.
#[tokio::test]
async fn the_migration_runner_creates_its_sidecars_at_0600_over_a_0644_database() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};

    let tmp = deployment_dir();
    let dir = tmp.path();
    let path = database_path(dir);
    init(&path).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while ["x.sqlite-wal", "x.sqlite-shm"]
        .iter()
        .any(|name| dir.join(name).exists())
    {
        assert!(
            std::time::Instant::now() < deadline,
            "a connection of init is still open: {:?}",
            modes(dir)
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    std::fs::set_permissions(dir.join("x.sqlite"), std::fs::Permissions::from_mode(0o644))
        .expect("chmod");

    // Every file but the database and its lock file is a sidecar, so a
    // sidecar of another name is read too.
    let stop = Arc::new(AtomicBool::new(false));
    let seen = Arc::new(Mutex::new(BTreeMap::<String, u32>::new()));
    let watcher = {
        let (stop, seen, dir) = (Arc::clone(&stop), Arc::clone(&seen), dir.to_path_buf());
        std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                for (name, mode) in modes(&dir) {
                    if name == "x.sqlite" || name == "x.sqlite.lock" {
                        continue;
                    }
                    let mut seen = seen.lock().expect("lock");
                    let widest = seen.entry(name).or_insert(mode);
                    *widest |= mode;
                }
            }
        })
    };
    let runner = SqliteMigrations::open(&path).await.expect("open");
    // The sidecars stay while the runner's connection is open, so the watcher
    // can read each of them at least once before it stops, however late it
    // was scheduled.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while seen.lock().expect("lock").len() < 2 && std::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    stop.store(true, Ordering::Relaxed);
    watcher.join().expect("watcher");

    let seen = seen.lock().expect("lock").clone();
    assert_eq!(
        seen.keys().map(String::as_str).collect::<Vec<_>>(),
        ["x.sqlite-shm", "x.sqlite-wal"],
        "the watcher saw no sidecar"
    );
    for (name, mode) in &seen {
        assert_eq!(*mode, 0o600, "{name} was {mode:o} during the open");
    }
    drop(runner);
}

// Each opener alone, on a database path that does not exist yet, read before
// any other pool opens the file: a later opener's narrowing cannot hide one
// that skipped its own.

/// The bootstrapper's pool, which `init` opens for the rows a server needs
/// and `destroy` opens to list the tables. On a path with no catalog the
/// listing finds no table.
#[tokio::test]
async fn the_bootstrapper_pool_alone_creates_owner_only_files() {
    let tmp = deployment_dir();
    let dir = tmp.path();
    let path = database_path(dir);
    let tables = SqliteBootstrapper::new(&path)
        .list_table_names()
        .await
        .expect("list_table_names");
    assert!(tables.is_empty(), "{tables:?}");
    assert_owner_only(dir, "the bootstrapper's pool", &[]);
}

/// The engine's pool, which `serve` opens first.
#[tokio::test]
async fn the_engine_pool_alone_creates_owner_only_files() {
    let tmp = deployment_dir();
    let dir = tmp.path();
    let path = database_path(dir);
    let engine = SqliteEngine::new(&path, 2, "us-east-1", 409_600)
        .await
        .expect("engine");
    assert_owner_only(dir, "the engine's pool", &["x.sqlite-wal", "x.sqlite-shm"]);
    drop(engine);
}

/// The catalog pool opened for writing, which `settings`, `verify` and the
/// management store open, here through the settings store factory. Only the
/// database file exists when the factory returns: the pool's connection has
/// run its PRAGMAs but no transaction, and SQLite opens the `-wal` and `-shm`
/// files at the first transaction.
#[tokio::test]
async fn the_catalog_pool_alone_creates_owner_only_files() {
    let tmp = deployment_dir();
    let dir = tmp.path();
    let path = database_path(dir);
    let store = (extenddb_storage_sqlite::backend().settings_store)(&path)
        .await
        .expect("settings store");
    assert_owner_only(dir, "the catalog pool", &[]);
    drop(store);
}

/// The catalog pool opened for writing opens a configured `sqlite:` URL for
/// writing whatever its `mode` is, as `read_only(false)` asks. With
/// `mode=rwc&mode=ro` it creates a missing database, at 0600. With `mode=ro`
/// it writes a setting to a database left at 0644, and sets the database to
/// 0600 first.
#[tokio::test]
async fn the_catalog_pool_writes_through_a_mode_ro_url() {
    let settings_store = extenddb_storage_sqlite::backend().settings_store;
    {
        let tmp = deployment_dir();
        let dir = tmp.path();
        let path = database_path(dir);
        let store = settings_store(&format!("sqlite://{path}?mode=rwc&mode=ro"))
            .await
            .expect("settings store on mode=rwc&mode=ro");
        assert_owner_only(dir, "the catalog pool on mode=rwc&mode=ro", &[]);
        drop(store);
    }
    let tmp = deployment_dir();
    let dir = tmp.path();
    let path = database_path(dir);
    init(&path).await;
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).expect("chmod");
    let store = settings_store(&format!("sqlite://{path}?mode=ro"))
        .await
        .expect("settings store on mode=ro");
    store
        .set_setting("log_level", "debug")
        .await
        .expect("a write through mode=ro");
    assert_owner_only(
        dir,
        "a write through mode=ro",
        &["x.sqlite-wal", "x.sqlite-shm"],
    );
    drop(store);
}

/// The read-only catalog pool of the diagnostics store, which `verify` and
/// `catalog-check` open, changes no mode: over a database an earlier version
/// left at 0644, every file is still 0644 after a read.
#[tokio::test]
async fn the_diagnostics_store_changes_no_mode() {
    let tmp = deployment_dir();
    let dir = tmp.path();
    let path = database_path(dir);
    init(&path).await;
    set_every_mode(dir, 0o644);
    let store = (extenddb_storage_sqlite::backend().diagnostics_store)(&path)
        .await
        .expect("diagnostics store");
    assert_eq!(store.count_tables().await.expect("count_tables"), 0);
    let modes = modes(dir);
    assert!(modes.contains_key("x.sqlite"), "{modes:?}");
    for (name, mode) in &modes {
        assert_eq!(*mode, 0o644, "{name} is {mode:o} in {modes:?}");
    }
    drop(store);
}
