// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The tombstone duty deletes a prefix that lists nothing before it removes
//! the row. A put stopped mid-write by a killed process leaves what no
//! listing shows (the filesystem store's `.put-*.tmp`, an S3 multipart
//! upload), and once the row is gone nothing names the prefix.

use super::*;
use extenddb_backup_store::{BackupStore, FilesystemStore};

/// A fresh owner-only directory, the root the store's owner-only rule
/// accepts. The store is opened on it without the ancestor rule, which
/// refuses every root on a host where `/` belongs to a third user (the
/// overflow uid in a user namespace); the backup store's own tests cover
/// that rule.
fn private_root() -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700))
            .expect("chmod 0700");
    }
    dir
}

fn body(bytes: Vec<u8>) -> extenddb_backup_store::ByteStream {
    Box::pin(futures::stream::once(async move {
        Ok(bytes::Bytes::from(bytes))
    }))
}

/// The files under `dir`, recursively, as paths relative to it.
fn files_under(dir: &std::path::Path) -> Vec<String> {
    let mut found = Vec::new();
    let mut pending = vec![dir.to_path_buf()];
    while let Some(next) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(&next) else {
            continue;
        };
        for entry in entries {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else {
                found.push(path.strip_prefix(dir).unwrap().display().to_string());
            }
        }
    }
    found
}

/// A `put` of `key` that the process abandons after the store has taken
/// the first chunk, with no drop of its future: the temporary stays, as it
/// does when the server is killed mid-write. The body's second poll is the
/// signal, so the temporary exists and holds the first chunk by then.
async fn abandon_put_mid_write(store: &FilesystemStore, key: &str) {
    let (reached, reached_rx) = tokio::sync::oneshot::channel::<()>();
    let mut reached = Some(reached);
    let first = futures::stream::once(async { Ok(bytes::Bytes::from_static(&[7u8; 4096])) });
    let rest = futures::stream::once(async move {
        if let Some(reached) = reached.take() {
            let _ = reached.send(());
        }
        std::future::pending::<Result<bytes::Bytes, extenddb_backup_store::StoreError>>().await
    });
    let mut put = store.put(key, Box::pin(first.chain(rest)));
    tokio::select! {
        done = &mut put => panic!("the put ended before its body did: {:?}", done.map(|m| m.key)),
        reached = reached_rx => reached.expect("the body was polled for its second chunk"),
    }
    // A killed process runs no destructor: the temporary's guard is leaked
    // with the future.
    std::mem::forget(put);
}

/// A server killed while CreateBackup wrote its first data file leaves the
/// file's temporary under the prefix of a backup the reconciler then marks
/// FAILED; a put stopped the same way under a backup since deleted (a
/// DELETED row) leaves one too. The listing hides the temporary, so the
/// FAILED-prefix and DELETED-prefix duties leave it; once the row's
/// retention has passed, the tombstone duty deletes the prefix, the
/// temporary and its directories included, and only then removes the row.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_tombstone_whose_prefix_holds_a_killed_puts_temporary_is_removed_with_it() {
    let root = private_root();
    let fs = Arc::new(
        FilesystemStore::open_without_ancestor_rule(root.path())
            .await
            .unwrap(),
    );
    fs.put(
        STORE_IDENTITY_KEY,
        body(identity_file("store-1", "catalog-1")),
    )
    .await
    .unwrap();
    let fake = Arc::new(Fake::default());
    let now = seconds_since_epoch();
    let mut prefix_dirs = Vec::new();
    for (n, status) in [(1, BackupStatus::Failed), (2, BackupStatus::Deleted)] {
        let arn = arn_n(n);
        let prefix = BackupArn::parse(&arn).unwrap().store_prefix();
        abandon_put_mid_write(&fs, &format!("{prefix}data/00000000.json.gz")).await;
        let prefix_dir = root.path().join(prefix.trim_end_matches('/'));
        let left = files_under(&prefix_dir);
        assert_eq!(left.len(), 1, "{left:?}");
        assert!(
            left[0].starts_with("data/.put-") && left[0].ends_with(".tmp"),
            "{left:?}"
        );
        assert!(
            fs.list(&prefix).try_next().await.unwrap().is_none(),
            "the listing hides the temporary"
        );
        let mut tombstone = row(&arn, status);
        tombstone.heartbeat_at = now - 1000.0;
        tombstone.completed_at = Some(now - 1000.0);
        fake.rows.lock().unwrap().insert(arn.clone(), tombstone);
        prefix_dirs.push((arn, prefix_dir));
    }
    let runtime = runtime()
        .with_store(ConfiguredStore::new(
            store().store_kind,
            store().store_root,
            Arc::clone(&fs) as Arc<dyn BackupStore>,
            None,
            Ok(store()),
        ))
        .with_job_settings(JobSettings {
            failed_row_retention: Duration::from_secs(600),
            ..job_settings()
        });
    let report = cycle_on(&fake, &runtime).await;
    assert_eq!(report.store_healthy, Some(true), "{report:?}");
    assert!(
        report.failed_prefixes_deleted.is_empty() && report.deleted_prefixes_swept.is_empty(),
        "the FAILED-prefix and DELETED-prefix duties act on listed objects only: {report:?}"
    );
    let mut removed = report.tombstones_removed.clone();
    removed.sort();
    assert_eq!(removed, [arn_n(1), arn_n(2)]);
    for (arn, prefix_dir) in prefix_dirs {
        assert!(!fake.rows.lock().unwrap().contains_key(&arn));
        assert!(
            !prefix_dir.exists(),
            "the prefix of {arn} is removed with its row; left: {:?}",
            files_under(&prefix_dir)
        );
    }
}

/// On any store, a tombstone's row goes only once the store's deletion of
/// its prefix has finished: a deletion that fails, or that the store stops
/// at the duty's deadline, keeps the row (no removal is attempted), and the
/// next cycle deletes the prefix and then removes the row.
#[tokio::test]
async fn a_tombstone_is_kept_until_the_deletion_of_its_prefix_finishes() {
    let mem = Arc::new(MemStore::default());
    let fake = Arc::new(Fake::default());
    let now = seconds_since_epoch();
    let arn = arn_n(1);
    let prefix = BackupArn::parse(&arn).unwrap().store_prefix();
    let mut failed = row(&arn, BackupStatus::Failed);
    failed.heartbeat_at = now - 1000.0;
    failed.completed_at = Some(now - 1000.0);
    fake.rows.lock().unwrap().insert(arn.clone(), failed);
    let runtime = runtime_on(&mem, store()).with_job_settings(JobSettings {
        failed_row_retention: Duration::from_secs(600),
        ..job_settings()
    });

    *mem.fail_deletes_of.lock().unwrap() = Some(prefix.clone());
    let report = cycle_on(&fake, &runtime).await;
    assert!(report.tombstones_removed.is_empty(), "{report:?}");
    assert!(fake.rows.lock().unwrap().contains_key(&arn));
    assert!(fake.remove_attempts.lock().unwrap().is_empty());
    *mem.fail_deletes_of.lock().unwrap() = None;

    mem.deadline_reached
        .store(true, std::sync::atomic::Ordering::Release);
    let report = cycle_on(&fake, &runtime).await;
    assert!(report.tombstones_removed.is_empty(), "{report:?}");
    assert!(fake.rows.lock().unwrap().contains_key(&arn));
    assert!(fake.remove_attempts.lock().unwrap().is_empty());
    mem.deadline_reached
        .store(false, std::sync::atomic::Ordering::Release);

    let report = cycle_on(&fake, &runtime).await;
    assert_eq!(report.tombstones_removed, std::slice::from_ref(&arn));
    assert_eq!(*mem.deletes.lock().unwrap(), [prefix]);
    assert_eq!(*fake.remove_attempts.lock().unwrap(), [arn]);
}

/// Two FAILED tombstones past their retention, in the order the duty lists
/// them.
fn two_tombstones(fake: &Fake) -> [String; 2] {
    let now = seconds_since_epoch();
    let arns = [arn_n(1), arn_n(2)];
    for (n, arn) in arns.iter().enumerate() {
        let mut failed = row(arn, BackupStatus::Failed);
        failed.heartbeat_at = now - 1000.0;
        failed.completed_at = Some(now - 1000.0);
        failed.created_at = n as f64;
        fake.rows.lock().unwrap().insert(arn.clone(), failed);
    }
    arns
}

/// A tombstone's prefix deletion that does not answer by the duty's
/// deadline (a store call that stalls) is dropped at it: no row is removed,
/// and the duty stops for this cycle, so the second tombstone's prefix is
/// not deleted either.
#[tokio::test(start_paused = true)]
async fn a_deletion_that_outlasts_the_bound_keeps_the_row_and_stops_the_duty() {
    let mem = Arc::new(MemStore::default());
    let fake = Arc::new(Fake::default());
    let [first, second] = two_tombstones(&fake);
    let runtime = runtime_on(&mem, store()).with_job_settings(JobSettings {
        failed_row_retention: Duration::from_secs(600),
        ..job_settings()
    });
    *mem.delete_delay.lock().unwrap() =
        Some(super::super::reconciler::DUTY_DELETION_BOUND + Duration::from_secs(10));
    let report = cycle_on(&fake, &runtime).await;
    assert!(report.tombstones_removed.is_empty(), "{report:?}");
    assert!(fake.rows.lock().unwrap().contains_key(&first));
    assert!(fake.rows.lock().unwrap().contains_key(&second));
    assert!(fake.remove_attempts.lock().unwrap().is_empty());
    let started: Vec<String> = mem
        .deadlines
        .lock()
        .unwrap()
        .iter()
        .map(|(prefix, _)| prefix.clone())
        .collect();
    assert_eq!(started, [prefix_of(&first)]);
}

/// A tombstone's prefix deletion the store stops at the deadline (it
/// answers unfinished) stops the duty for this cycle: the second
/// tombstone's prefix deletion does not start, and its row stays.
#[tokio::test]
async fn an_unfinished_deletion_stops_the_tombstone_duty_for_the_cycle() {
    let mem = Arc::new(MemStore::default());
    let fake = Arc::new(Fake::default());
    let [first, second] = two_tombstones(&fake);
    let runtime = runtime_on(&mem, store()).with_job_settings(JobSettings {
        failed_row_retention: Duration::from_secs(600),
        ..job_settings()
    });
    mem.deadline_reached
        .store(true, std::sync::atomic::Ordering::Release);
    let report = cycle_on(&fake, &runtime).await;
    assert!(report.tombstones_removed.is_empty(), "{report:?}");
    assert!(fake.rows.lock().unwrap().contains_key(&second));
    let started: Vec<String> = mem
        .deadlines
        .lock()
        .unwrap()
        .iter()
        .map(|(prefix, _)| prefix.clone())
        .collect();
    assert_eq!(started, [prefix_of(&first)]);
}
