// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The setting through a poisoned lock, and the log line of a malformed
//! value.

use super::*;
use crate::test_context::Warnings;

/// Poison `lock` with a thread that panics while holding it.
fn poison<T: Send>(lock: &Mutex<T>) {
    std::thread::scope(|s| {
        let held = s.spawn(|| {
            let _held = lock.lock();
            panic!("poison the lock");
        });
        assert!(held.join().is_err());
    });
    assert!(lock.is_poisoned());
}

/// A thread that panicked while holding the server list, a server's kept
/// read, its change count or its last value read leaves the setting
/// readable, and a failed read still answers the last value read.
#[tokio::test]
async fn a_poisoned_lock_leaves_the_setting_readable() {
    let storage = storage().await;
    // tokio's clock is paused from here, so no kept read expires
    tokio::time::pause();
    let store = Store::value("all");
    install_search_filter_settings(&storage, store.clone());
    poison(&SERVERS);
    assert_eq!(
        enabled_accounts(&storage).await.unwrap(),
        EnabledAccounts::All
    );
    store.set(Answer::Value(Some("off".to_owned())));
    search_filter_settings_changed();
    assert_eq!(
        enabled_accounts(&storage).await.unwrap(),
        EnabledAccounts::Off
    );
    // a server's kept read, change count and last value read, on settings
    // outside the server list, so a search_filter_settings_changed() call
    // from another test does not drop the kept read
    let store = Store::value("all");
    let settings = Settings::new(store.clone());
    poison(&settings.kept);
    poison(&settings.changes);
    poison(&settings.last);
    assert_eq!(
        settings.enabled_accounts().await.unwrap(),
        EnabledAccounts::All
    );
    assert_eq!(
        settings.enabled_accounts().await.unwrap(),
        EnabledAccounts::All
    );
    assert_eq!(store.reads(), 1, "the kept read is used");
    store.set(Answer::Value(Some("off".to_owned())));
    settings.changed();
    assert_eq!(
        settings.enabled_accounts().await.unwrap(),
        EnabledAccounts::Off
    );
    assert_eq!(store.reads(), 2);
    store.set(Answer::Fail);
    settings.changed();
    assert_eq!(
        settings.enabled_accounts().await.unwrap(),
        EnabledAccounts::Off,
        "a failed read answers the last value read"
    );
}

/// A server that reads a malformed value logs it once, and again after the
/// value changes to another malformed one.
#[tokio::test(start_paused = true)]
async fn a_server_logs_a_malformed_value_once_per_change() {
    let (warnings, _guard) = Warnings::capture();
    let store = Store::value("on");
    let settings = Settings::new(store.clone());
    for _ in 0..3 {
        assert_eq!(
            settings.enabled_accounts().await.unwrap(),
            EnabledAccounts::Off
        );
        tokio::time::advance(REFRESH).await;
    }
    store.set(Answer::Value(Some("true".to_owned())));
    tokio::time::advance(REFRESH).await;
    assert_eq!(
        settings.enabled_accounts().await.unwrap(),
        EnabledAccounts::Off
    );
    assert_eq!(store.reads(), 4);
    let reason = "must be empty, 'off', 'all', or a comma-separated list of 12-digit account IDs";
    assert_eq!(
        warnings.lines(),
        [
            format!("search_inequality_filters = \"on\" enables no account: {reason}"),
            format!("search_inequality_filters = \"true\" enables no account: {reason}"),
        ]
    );
}
