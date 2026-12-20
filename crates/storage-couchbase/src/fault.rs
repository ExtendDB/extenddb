// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Test-only fault hooks, compiled in only with `--features fault-hooks`.
//! Default and release builds do not contain this module or any call to it
//! (see the `fault_point!` macro in `lib.rs`).
//!
//! The control surface is a directory, `EXTENDDB_FAULT_DIR`, so a test written
//! in any language drives a running server with plain files; with the variable
//! unset every hook is a no-op.
//!
//! * Pause a named point: create `<dir>/<point>.pause`. A task reaching the
//!   point writes `<dir>/<point>.reached` and waits until the `.pause` file is
//!   removed (at most [`MAX_PAUSE`], so a forgotten file cannot wedge a
//!   server for good). Points: `after_view_read` (single-item write, after the
//!   catalog view is read and before the write), `before_reconciler_write`
//!   (reindex reconciler, before it writes the rewritten item) and
//!   `after_commit_sent` (a query transaction, after COMMIT has returned) and
//!   `before_mark_committing` (a TransactWriteItems, after its last statement
//!   and before its leases are verified and marked `committing`: the commit
//!   fence) and
//!   `after_mark_committing` (a TransactWriteItems, after its leases are marked
//!   `committing` and before COMMIT is sent) and `tgi_between_reads` (a
//!   TransactGetItems, after its first read of a pass) and `after_takeover_cas`
//!   (a taker of a `committed`/`committing` marker, a plain write or a
//!   TransactWriteItems, right after its lease replaced the marker and before
//!   it settles the item) and `gsi_before_backfill_item` (a GSI backfill, before
//!   it rewrites each item: hold the first with `.holdonce` to keep a build in
//!   flight while the index is deleted and created again, C6) and
//!   `gsi_before_flip` (a GSI build, after its pass and before the flip to
//!   ACTIVE) and `after_lease_cas` (a plain write's lease insert
//!   landed, before the lease is handed to the write's own guard). and
//!   `kv_answer_stall_<call>` (a KV mutation really runs and its answer is held
//!   after it: `kv_answer_stall_upsert`, `_replace`, `_insert`, `_remove`,
//!   `_increment`; with `EXTENDDB_KV_DEADLINE` below the hold the caller sees a
//!   deadline error for a write that has already landed: an unknown outcome).
//! * Fail the strict placement lookup: create `<dir>/placement.fail`. While it
//!   exists, `placement_for_strict` (cache included: it models a cold cache and a
//!   failing catalog query) answers a retryable storage error, as a stalled or
//!   faulted query service would, without touching authorization or the
//!   lenient (item read/write) placement path. Callers: the backup/restore copy,
//!   DescribeTable/refresh_table_size counts, TTL-enable index DDL and TTL drop.
//!   Persistent (not one-shot): delete the file to stop.
//! * Skew this process's clock: write a signed integer (milliseconds) to
//!   `<dir>/clock.offset_ms`. Every wall-clock read for a decision or a stored
//!   time (`clock.rs`: record times, fence and lease timing, TTL expiry, the
//!   cluster-clock offset's host side, catalog timestamps) is shifted by it,
//!   re-read on each call, so a test moves one server's clock by +60 s or -60 s
//!   while the others stay true; delete the file to stop. Monotonic timers are
//!   not skewed. Give each server its own `EXTENDDB_FAULT_DIR`.
//! * Pause points for the interleavings the reviews found (all named in the
//!   `.pause` / `.reached` / `.holdonce` protocol above): CreateAccessKey
//!   `iam_before_key_insert` (user checked, key not inserted) and
//!   `iam_after_key_insert` (key inserted, user not re-checked); DeleteUser
//!   `iam_delete_user_after_key_sweep` (keys swept, user row not deleted) and
//!   `iam_delete_user_after_user_row` (user row deleted, mark gone with it);
//!   DeleteBackup `backup_delete_after_mark` (delete mark raised, restore check not
//!   run), `backup_delete_after_deleted` (row DELETED, snapshot items not
//!   deleted) and `backup_delete_after_items` (items deleted, mark not cleared);
//!   RestoreTableFromBackup `restore_after_stamp` (target row written with the
//!   source stamp, backup not re-read); UpdateTable `gsi_delete_after_catalog_cas`
//!   (a GSI delete, after its catalog write and before the `DROP INDEX`: kill the
//!   server here to leave an orphan index for the orphan-index janitor, CB-83);
//!   the stream janitor `stream_janitor_before_floor` (expired records deleted,
//!   trim floor not yet
//!   written); migration 1 `migration_before_key_replace` (an access key read
//!   with its CAS, not yet replaced).
//! * Lose a lease insert's answer: create `<dir>/lease.lostanswer`. The next
//!   plain-write lease insert really lands, then its answer is replaced by
//!   "not written" (`Ok(false)`); one-shot. Pause point `after_lease_false`
//!   follows, before the acquisition reads the lease to decide what the
//!   answer meant.
//! * Tell one hold from another: whatever the test writes INTO the `.pause` or
//!   `.holdonce` file (a unique token) is copied into `.reached` when a task is
//!   held, so the test waits for its own token instead of comparing file times
//!   across a host and a VM (CB-65). Empty in, empty out.
//! * Hold only the first task at a point: create `<dir>/<point>.holdonce`; the
//!   first task to reach the point renames it to `<point>.held`, writes
//!   `<point>.reached` and waits until `.held` is removed; later tasks pass.
//! * Stall an owner's heartbeat: create `<dir>/heartbeat.stop`. While the file
//!   exists, the renewal task of a `committing` lease does not refresh its
//!   `hb` (a process that stopped, as far as a waiter can tell; the held task
//!   itself is paused with `after_mark_committing`). CB-16.
//! * Inject an ambiguous COMMIT: create `<dir>/commit.ambiguous`. The next
//!   COMMIT is really sent and applies, then its answer is replaced by an
//!   ambiguous failure, as if the response had been lost; the file is consumed,
//!   so only one COMMIT is affected.
//! * Inject a post-commit failure: create `<dir>/commit.postcommit`. The next
//!   COMMIT is really sent and applies, then its answer is replaced by the
//!   query service's `failed_post_commit` (committed; unstaging left to
//!   cleanup); one-shot like the above.

use std::path::{Path, PathBuf};
use std::time::Duration;

/// Longest a paused point waits before it carries on.
pub const MAX_PAUSE: Duration = Duration::from_secs(120);
const POLL: Duration = Duration::from_millis(20);

fn dir() -> Option<PathBuf> {
    std::env::var_os("EXTENDDB_FAULT_DIR")
        .filter(|d| !d.is_empty())
        .map(PathBuf::from)
}

/// The hook behind `fault_point!`.
pub async fn point(name: &str) {
    if let Some(d) = dir() {
        pause_in(&d, name, MAX_PAUSE).await;
    }
}

/// Whether this COMMIT should lose its answer (consumes the one-shot marker).
pub fn take_ambiguous_commit() -> bool {
    dir().is_some_and(|d| take_in(&d, "commit.ambiguous"))
}

/// Whether the owner must ignore this process's memory of fences it proved, so
/// a test sees the cross-process path (the tombstone / the lease).
pub fn ignore_fence_memory() -> bool {
    dir().is_some_and(|d| d.join("fence.nomemory").exists())
}

/// Whether owners must skip the heartbeat of their `committing` leases.
pub fn heartbeat_stopped() -> bool {
    dir().is_some_and(|d| d.join("heartbeat.stop").exists())
}

/// Whether the next plain-write lease insert should lose its answer (one-shot).
pub fn take_lost_lease_answer() -> bool {
    dir().is_some_and(|d| take_in(&d, "lease.lostanswer"))
}

/// Whether the strict placement lookup must fail (`<dir>/placement.fail` exists).
pub fn placement_lookup_failing() -> bool {
    dir().is_some_and(|d| placement_fail_in(&d))
}

pub(crate) fn placement_fail_in(dir: &Path) -> bool {
    dir.join("placement.fail").exists()
}

/// Whether this COMMIT should answer `failed_post_commit` (one-shot marker).
pub fn take_post_commit() -> bool {
    dir().is_some_and(|d| take_in(&d, "commit.postcommit"))
}

/// This process's clock offset in milliseconds (`<dir>/clock.offset_ms`, a signed
/// integer; absent, empty or unparsable = 0). Read on every call.
pub fn clock_offset_ms() -> i64 {
    #[cfg(test)]
    if let Some(v) = TEST_SKEW_MS.with(|c| c.get()) {
        return v;
    }
    dir().map_or(0, |d| offset_in(&d))
}

#[cfg(test)]
thread_local! {
    /// A unit test's skew for its own thread only, so it cannot move the clock
    /// other tests in the process read.
    pub(crate) static TEST_SKEW_MS: std::cell::Cell<Option<i64>> =
        const { std::cell::Cell::new(None) };
}

pub(crate) fn offset_in(dir: &Path) -> i64 {
    std::fs::read_to_string(dir.join("clock.offset_ms"))
        .ok()
        .and_then(|s| s.trim().parse::<i64>().ok())
        .unwrap_or(0)
}

pub(crate) async fn pause_in(dir: &Path, name: &str, max: Duration) {
    // One-shot hold: `<point>.holdonce` is taken (renamed to `<point>.held`) by
    // the FIRST task to reach the point, which waits until `.held` is removed;
    // every later task passes (the waiter's own write also passes the point).
    let once = dir.join(format!("{name}.holdonce"));
    if once.exists() {
        let held = dir.join(format!("{name}.held"));
        if std::fs::rename(&once, &held).is_ok() {
            // Echo the arming token (the content of the file the test wrote), so
            // the test can tell THIS hold from an earlier one (CB-65).
            let reached = dir.join(format!("{name}.reached"));
            let mut token = echo_token(&held, &reached, Vec::new());
            let deadline = tokio::time::Instant::now() + max;
            while held.exists() && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(POLL).await;
                token = echo_token(&held, &reached, token);
            }
            return;
        }
    }
    let pause = dir.join(format!("{name}.pause"));
    if !pause.exists() {
        return;
    }
    let reached = dir.join(format!("{name}.reached"));
    let mut token = echo_token(&pause, &reached, Vec::new());
    let deadline = tokio::time::Instant::now() + max;
    while pause.exists() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(POLL).await;
        token = echo_token(&pause, &reached, token);
    }
}

/// Copy the arming token from `from` into `reached`. A read that finds the file
/// empty may have caught a writer between its truncate and its write, so an
/// empty token is not final: it is re-read on every poll while the hold lasts
/// and echoed once it is non-empty. A non-empty token is written once. An
/// arming file that really is empty is echoed as empty (the first call writes
/// it), which is what a test that passes no token waits for.
fn echo_token(from: &Path, reached: &Path, echoed: Vec<u8>) -> Vec<u8> {
    if !echoed.is_empty() {
        return echoed;
    }
    let token = std::fs::read(from).unwrap_or_default();
    let _ = std::fs::write(reached, &token);
    token
}

pub(crate) fn take_in(dir: &Path, file: &str) -> bool {
    std::fs::remove_file(dir.join(file)).is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmp(tag: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("fault-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    #[tokio::test]
    async fn an_unarmed_point_does_not_wait() {
        let d = tmp("unarmed");
        let t = std::time::Instant::now();
        pause_in(&d, "after_view_read", Duration::from_secs(5)).await;
        assert!(t.elapsed() < Duration::from_secs(1));
        assert!(!d.join("after_view_read.reached").exists());
    }

    #[tokio::test]
    async fn an_armed_point_reports_reached_and_waits_for_release() {
        let d = tmp("armed");
        std::fs::write(d.join("after_view_read.pause"), b"").unwrap();
        let d2 = d.clone();
        let task =
            tokio::spawn(
                async move { pause_in(&d2, "after_view_read", Duration::from_secs(10)).await },
            );
        for _ in 0..100 {
            if d.join("after_view_read.reached").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            d.join("after_view_read.reached").exists(),
            "the point must announce itself"
        );
        assert!(
            !task.is_finished(),
            "the point must hold while the pause file exists"
        );
        std::fs::remove_file(d.join("after_view_read.pause")).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn reached_carries_the_token_of_the_hold_that_produced_it() {
        // Two holds in a row at one point, each armed with its own token. The
        // second `.reached` must name the second token, never the first.
        let d = tmp("token");
        for token in ["first-hold", "second-hold"] {
            std::fs::write(d.join("p.pause"), token).unwrap();
            let d2 = d.clone();
            let task =
                tokio::spawn(async move { pause_in(&d2, "p", Duration::from_secs(10)).await });
            for _ in 0..100 {
                if std::fs::read_to_string(d.join("p.reached")).ok().as_deref() == Some(token) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(std::fs::read_to_string(d.join("p.reached")).unwrap(), token);
            std::fs::remove_file(d.join("p.pause")).unwrap();
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
                .unwrap();
        }
        // `.holdonce` carries its token across the rename to `.held`.
        std::fs::write(d.join("q.holdonce"), "once-hold").unwrap();
        let d2 = d.clone();
        let task = tokio::spawn(async move { pause_in(&d2, "q", Duration::from_secs(10)).await });
        for _ in 0..100 {
            if std::fs::read_to_string(d.join("q.reached")).ok().as_deref() == Some("once-hold") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            std::fs::read_to_string(d.join("q.reached")).unwrap(),
            "once-hold"
        );
        std::fs::remove_file(d.join("q.held")).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn a_token_that_is_empty_at_first_read_is_echoed_once_written() {
        // The arming file is seen between a writer's truncate and its write.
        let d = tmp("late");
        std::fs::write(d.join("p.pause"), b"").unwrap();
        let d2 = d.clone();
        let task = tokio::spawn(async move { pause_in(&d2, "p", Duration::from_secs(10)).await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        std::fs::write(d.join("p.pause"), "late-token").unwrap();
        for _ in 0..100 {
            if std::fs::read_to_string(d.join("p.reached")).ok().as_deref() == Some("late-token") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            std::fs::read_to_string(d.join("p.reached")).unwrap(),
            "late-token"
        );
        std::fs::remove_file(d.join("p.pause")).unwrap();
        tokio::time::timeout(Duration::from_secs(5), task)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn a_holdonce_point_holds_the_first_task_and_lets_the_rest_pass() {
        let d = tmp("once");
        std::fs::write(d.join("p.holdonce"), b"").unwrap();
        let d2 = d.clone();
        let first = tokio::spawn(async move { pause_in(&d2, "p", Duration::from_secs(10)).await });
        for _ in 0..100 {
            if d.join("p.reached").exists() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(d.join("p.reached").exists() && d.join("p.held").exists());
        let t = std::time::Instant::now();
        pause_in(&d, "p", Duration::from_secs(10)).await;
        assert!(
            t.elapsed() < Duration::from_secs(1),
            "a second task must pass"
        );
        assert!(!first.is_finished());
        std::fs::remove_file(d.join("p.held")).unwrap();
        tokio::time::timeout(Duration::from_secs(5), first)
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn a_forgotten_pause_file_times_out() {
        let d = tmp("timeout");
        std::fs::write(d.join("p.pause"), b"").unwrap();
        let t = std::time::Instant::now();
        pause_in(&d, "p", Duration::from_millis(150)).await;
        assert!(t.elapsed() >= Duration::from_millis(100));
    }

    #[test]
    fn the_clock_offset_file_is_signed_milliseconds_and_defaults_to_zero() {
        let d = tmp("clock");
        assert_eq!(offset_in(&d), 0);
        std::fs::write(d.join("clock.offset_ms"), b"60000\n").unwrap();
        assert_eq!(offset_in(&d), 60_000);
        std::fs::write(d.join("clock.offset_ms"), b" -60000 ").unwrap();
        assert_eq!(offset_in(&d), -60_000);
        std::fs::write(d.join("clock.offset_ms"), b"soon").unwrap();
        assert_eq!(offset_in(&d), 0);
        std::fs::remove_file(d.join("clock.offset_ms")).unwrap();
        assert_eq!(offset_in(&d), 0);
    }

    #[test]
    fn the_placement_fail_marker_is_persistent_and_file_driven() {
        let d = tmp("placefail");
        assert!(!placement_fail_in(&d));
        std::fs::write(d.join("placement.fail"), b"").unwrap();
        assert!(placement_fail_in(&d));
        assert!(placement_fail_in(&d), "not one-shot");
        std::fs::remove_file(d.join("placement.fail")).unwrap();
        assert!(!placement_fail_in(&d));
    }

    #[test]
    fn the_ambiguous_commit_marker_is_one_shot() {
        let d = tmp("amb");
        assert!(!take_in(&d, "commit.ambiguous"));
        std::fs::write(d.join("commit.ambiguous"), b"").unwrap();
        assert!(take_in(&d, "commit.ambiguous"));
        assert!(!take_in(&d, "commit.ambiguous"));
    }
}
