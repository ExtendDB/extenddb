// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! One lock per resource ARN around the stored-tag count and the write of
//! `TagResource`, so calls on one resource run in turn and calls on other
//! resources do not wait.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

type Locks = Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>;

static LOCKS: LazyLock<Locks> = LazyLock::new(Locks::default);

/// Held while a `TagResource` counts and writes. Dropping it frees the lock
/// and forgets the ARN when no other call holds or waits on it.
pub(super) struct TagWriteGuard {
    arn: String,
    guard: Option<tokio::sync::OwnedMutexGuard<()>>,
}

impl Drop for TagWriteGuard {
    fn drop(&mut self) {
        drop(self.guard.take());
        let mut locks = LOCKS.lock().unwrap_or_else(PoisonError::into_inner);
        if locks
            .get(&self.arn)
            .is_some_and(|lock| Arc::strong_count(lock) == 1)
        {
            locks.remove(&self.arn);
        }
    }
}

/// Wait for the lock on `arn`.
// shortcut: a call cancelled while it waits leaves the ARN's entry in the map
// until the next TagResource on that ARN finishes; revisit if memory grows.
pub(super) async fn lock(arn: &str) -> TagWriteGuard {
    let lock = Arc::clone(
        LOCKS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entry(arn.to_owned())
            .or_default(),
    );
    TagWriteGuard {
        arn: arn.to_owned(),
        guard: Some(lock.lock_owned().await),
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::{LOCKS, lock};

    #[tokio::test]
    async fn one_arn_does_not_wait_on_another() {
        let a = "arn:aws:dynamodb:us-east-1:000000000000:table/lock-a";
        let b = "arn:aws:dynamodb:us-east-1:000000000000:table/lock-b";
        let held = lock(a).await;
        tokio::time::timeout(Duration::from_secs(5), lock(b))
            .await
            .expect("another ARN takes its lock while the first is held");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), lock(a))
                .await
                .is_err(),
            "the same ARN waits"
        );
        drop(held);
        tokio::time::timeout(Duration::from_secs(5), lock(a))
            .await
            .expect("the ARN is free once released");
        assert!(!LOCKS.lock().expect("not poisoned").contains_key(a));
    }
}
