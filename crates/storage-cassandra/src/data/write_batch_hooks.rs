// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A stop or a pause a test arms in the next split write to one account
//! keyspace, so it can see what a failure between two batches leaves, and
//! what other requests see while a write is between two batches or a delete
//! is between its effects and its fence. Without the `test-hooks` feature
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

/// Make the next unclaimed delete in `keyspace` that runs its effects before
/// its fence wait after those effects, before the fence, until the returned
/// pause is released. The pause fires once.
#[cfg(feature = "test-hooks")]
pub fn pause_delete_before_fence(keyspace: &str) -> Arc<SplitPause> {
    let pause = Arc::new(SplitPause::default());
    arm(keyspace, Armed::BeforeFence(Arc::clone(&pause)));
    pause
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
                Some(Armed::BeforeFence(_)) | None => false,
            };
            if hit { armed.remove(keyspace) } else { None }
        };
        match fired {
            Some(Armed::Stop(_)) => return true,
            Some(Armed::Pause(_, pause)) => {
                pause.reached.notify_one();
                pause.released.notified().await;
            }
            Some(Armed::BeforeFence(_)) | None => {}
        }
    }
    let _ = (keyspace, index);
    false
}

/// Hold an unclaimed delete in `keyspace` between its effects and its fence
/// while a pause armed by `pause_delete_before_fence` is unreleased,
/// disarming it.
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
