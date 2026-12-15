// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A stop or a pause a test arms in the next split write to one account
//! keyspace, so it can see what a failure between two batches leaves, and
//! what other requests see while a write is between two batches or a delete
//! is between its read and its hold on the row. Without the `test-hooks` feature
//! nothing is ever armed, [`stops_at`] answers `false` at once and
//! [`before_fence`] returns at once.

#[cfg(feature = "test-hooks")]
use std::sync::Arc;

/// A pause between two batches of a split write: the write signals `reached`
/// when it gets there and waits for `release`.
#[cfg(feature = "test-hooks")]
#[derive(Default)]
pub struct SplitPause {
    reached: tokio::sync::Notify,
    released: tokio::sync::Notify,
}

#[cfg(feature = "test-hooks")]
impl SplitPause {
    /// Wait until the paused write has reached the pause.
    pub async fn reached(&self) {
        self.reached.notified().await;
    }

    /// Let the paused write continue.
    pub fn release(&self) {
        self.released.notify_one();
    }
}

#[cfg(feature = "test-hooks")]
enum Armed {
    Stop(usize),
    Pause(usize, Arc<SplitPause>),
    BeforeFence(Arc<SplitPause>),
    AfterHold(Arc<SplitPause>),
}

#[cfg(feature = "test-hooks")]
static ARMED: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, Armed>>> =
    std::sync::LazyLock::new(Default::default);

#[cfg(feature = "test-hooks")]
fn arm(keyspace: &str, armed: Armed) {
    ARMED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert(keyspace.to_owned(), armed);
}

/// Make the next write to `keyspace` that runs as more than one batch fail
/// before its batch `index` (0-based), with the batches before it applied.
/// The stop fires once.
#[cfg(feature = "test-hooks")]
pub fn stop_split_write_before(keyspace: &str, index: usize) {
    arm(keyspace, Armed::Stop(index));
}

/// Make the next write to `keyspace` that runs as more than one batch wait
/// before its batch `index` until the returned pause is released. The pause
/// fires once.
#[cfg(feature = "test-hooks")]
pub fn pause_split_write_before(keyspace: &str, index: usize) -> Arc<SplitPause> {
    let pause = Arc::new(SplitPause::default());
    arm(keyspace, Armed::Pause(index, Arc::clone(&pause)));
    pause
}

/// Make the next delete in `keyspace` past the batch budget on a table without
/// TTL wait after its read, before it holds the row, until the returned pause
/// is released. The pause fires once.
#[cfg(feature = "test-hooks")]
pub fn pause_delete_before_fence(keyspace: &str) -> Arc<SplitPause> {
    let pause = Arc::new(SplitPause::default());
    arm(keyspace, Armed::BeforeFence(Arc::clone(&pause)));
    pause
}

#[cfg(feature = "test-hooks")]
tokio::task_local! {
    static CLOCK_BEHIND: i64;
}

/// Run `operation` with the host clock that `version::now_micros` reads on its
/// task `micros` behind, or ahead when `micros` is negative, as on a host
/// whose clock trails or leads the Cassandra nodes'. On a delete that clock
/// gives the index tombstones' stamp on a null or counter version, a claimed
/// delete's mutation timestamp, the delete's start time (which a stale
/// absence is compared with) and the partition delete timestamp. The owner
/// timestamps a hold or a claim records (`prepared_txn_timestamp`) read the
/// clock directly and are not skewed.
#[cfg(feature = "test-hooks")]
pub async fn with_host_clock_behind<F: std::future::Future>(
    micros: i64,
    operation: F,
) -> F::Output {
    CLOCK_BEHIND.scope(micros, operation).await
}

/// How far behind a test runs the host clock on this task, 0 without the
/// `test-hooks` feature.
pub(crate) fn host_clock_offset() -> i64 {
    #[cfg(feature = "test-hooks")]
    {
        if let Ok(micros) = CLOCK_BEHIND.try_with(|micros| *micros) {
            return micros;
        }
    }
    0
}

#[cfg(feature = "test-hooks")]
static SETTINGS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<(String, &'static str), i64>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(feature = "test-hooks")]
fn set(keyspace: &str, name: &'static str, value: i64) {
    SETTINGS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .insert((keyspace.to_owned(), name), value);
}

fn get(keyspace: &str, name: &'static str) -> Option<i64> {
    #[cfg(feature = "test-hooks")]
    {
        return SETTINGS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&(keyspace.to_owned(), name))
            .copied();
    }
    #[allow(unreachable_code)]
    {
        let _ = (keyspace, name);
        None
    }
}

/// Make every hold and request claim taken in `keyspace` last `seconds`, so a
/// test can see what a stall longer than a hold leaves.
#[cfg(feature = "test-hooks")]
pub fn set_hold_seconds(keyspace: &str, seconds: u32) {
    set(keyspace, "hold_seconds", i64::from(seconds));
}

/// How long a hold or request claim in `keyspace` lasts: `default` unless a
/// test set it.
pub(crate) fn hold_seconds(keyspace: &str, default: u32) -> u32 {
    get(keyspace, "hold_seconds")
        .and_then(|seconds| u32::try_from(seconds).ok())
        .unwrap_or(default)
}

/// Make the next delete in `keyspace` past the batch budget on a table without
/// TTL wait right after it takes its hold, before it reads the hold's write
/// time, until the returned pause is released. The pause fires once.
#[cfg(feature = "test-hooks")]
pub fn pause_delete_after_hold(keyspace: &str) -> Arc<SplitPause> {
    let pause = Arc::new(SplitPause::default());
    arm(keyspace, Armed::AfterHold(Arc::clone(&pause)));
    pause
}

/// Make the next batch of a write in `keyspace` that runs through
/// `run_units` or `run_sequence` land `milliseconds` later on a task of its
/// own, as a batch still in flight when its request is dropped. Fires once.
#[cfg(feature = "test-hooks")]
pub fn land_next_batch_after(keyspace: &str, milliseconds: u64) {
    set(
        keyspace,
        "in_flight_ms",
        i64::try_from(milliseconds).unwrap_or(i64::MAX),
    );
}

/// The delay a test armed for the next batch in `keyspace`, disarming it.
pub(crate) fn in_flight(keyspace: &str) -> Option<std::time::Duration> {
    #[cfg(feature = "test-hooks")]
    {
        let taken = SETTINGS
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&(keyspace.to_owned(), "in_flight_ms"));
        if let Some(milliseconds) = taken {
            return Some(std::time::Duration::from_millis(
                u64::try_from(milliseconds).unwrap_or(0),
            ));
        }
    }
    let _ = keyspace;
    None
}

/// Remove whatever is armed for `keyspace`, for a test whose write did not
/// reach the batch it armed.
#[cfg(feature = "test-hooks")]
pub fn disarm(keyspace: &str) {
    ARMED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(keyspace);
}

/// Whether an armed stop fires before batch `index` of a split write to
/// `keyspace`, disarming it if so. An armed pause at `index` holds here until
/// it is released and then answers `false`.
pub(crate) async fn stops_at(keyspace: &str, index: usize) -> bool {
    #[cfg(feature = "test-hooks")]
    {
        let fired = {
            let mut armed = ARMED
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let hit = match armed.get(keyspace) {
                Some(Armed::Stop(at)) | Some(Armed::Pause(at, _)) => *at == index,
                Some(Armed::BeforeFence(_) | Armed::AfterHold(_)) | None => false,
            };
            if hit { armed.remove(keyspace) } else { None }
        };
        match fired {
            Some(Armed::Stop(_)) => return true,
            Some(Armed::Pause(_, pause)) => {
                pause.reached.notify_one();
                pause.released.notified().await;
            }
            Some(Armed::BeforeFence(_) | Armed::AfterHold(_)) | None => {}
        }
    }
    let _ = (keyspace, index);
    false
}

/// Hold a delete in `keyspace` between its read and its hold on the row while
/// a pause armed by `pause_delete_before_fence` is unreleased, disarming it.
pub(crate) async fn before_fence(keyspace: &str) {
    #[cfg(feature = "test-hooks")]
    {
        let fired = {
            let mut armed = ARMED
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if matches!(armed.get(keyspace), Some(Armed::BeforeFence(_))) {
                armed.remove(keyspace)
            } else {
                None
            }
        };
        if let Some(Armed::BeforeFence(pause)) = fired {
            pause.reached.notify_one();
            pause.released.notified().await;
        }
    }
    let _ = keyspace;
}

/// Hold a delete in `keyspace` between taking its hold and reading the hold's
/// write time while a pause armed by `pause_delete_after_hold` is unreleased,
/// disarming it.
pub(crate) async fn after_hold(keyspace: &str) {
    #[cfg(feature = "test-hooks")]
    {
        let fired = {
            let mut armed = ARMED
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if matches!(armed.get(keyspace), Some(Armed::AfterHold(_))) {
                armed.remove(keyspace)
            } else {
                None
            }
        };
        if let Some(Armed::AfterHold(pause)) = fired {
            pause.reached.notify_one();
            pause.released.notified().await;
        }
    }
    let _ = keyspace;
}
