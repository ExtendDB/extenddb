// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Backend-independent check for the login attempt records of
//! [`RateLimitStore`], run by each backend's own test suite against a real
//! catalog that has run every migration.
//!
//! A record stands for the name a caller sent, which can be a password typed
//! into the name field, so the server's cleanup worker asks the store to
//! delete every record older than the rate limiter's window. The check records two
//! failures, waits [`WAIT`], records three more, and then sweeps twice: at
//! [`SERVER_AGE_SECONDS`], the age the server passes, which keeps all five.
//! The second sweep's age puts its cutoff in the second after the middle of
//! the wait, so it deletes the first two. The counts the limiter reads, in the window and over
//! a day, report the records that are left, so a swept record is gone from the
//! store and a kept one still counts.
//!
//! The principal and the source are made up for the run, so records another
//! test or an earlier run writes to the same catalog stay out of the counts.
//! [`run`] returns the principal and the source, so a backend's test can read
//! the rows of the source and check that none of them holds the text.

use std::time::{Duration, Instant};

use crate::management_store::RateLimitStore;

/// The time between the first two records and the last three. The second
/// sweep's cutoff falls in the second after the middle of the wait, as the
/// sweep's age is whole seconds. A store that rounds its cutoff down to the
/// second moves it less than a second earlier. So the cutoff stays after the
/// first two records and before the last three, when the store reads its
/// clock for the sweep less than 1.75 s after the check computes the age.
pub const WAIT: Duration = Duration::from_millis(5500);

/// The age the server's cleanup worker passes: the limiter's window and a
/// minute (`LOGIN_ATTEMPT_MAX_AGE_SECONDS` in the server). A store that read
/// the age in the wrong unit would delete the records here.
pub const SERVER_AGE_SECONDS: i64 = 960;

/// The limiter's window, as `rate_limit::WINDOW_SECONDS` in the server.
const WINDOW_SECONDS: i64 = 900;

/// A day, longer than any record of the check.
const DAY_SECONDS: i64 = 86_400;

/// The principal and the source address the check recorded under. Three
/// records of them are left when [`run`] returns.
pub struct Ran {
    /// The text the check sent as the principal.
    pub principal: String,
    /// The source address of every record.
    pub source: String,
}

/// Runs the check against `store`.
///
/// # Panics
///
/// When the store fails a call or its counts are not the ones the check
/// expects.
pub async fn run(store: &dyn RateLimitStore) -> Ran {
    let unique = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let principal = format!("conformance-secret-{unique}");
    let source = format!("conformance-source-{unique}");

    record(store, &principal, &source, 2).await;
    let wait_start = Instant::now();
    tokio::time::sleep(WAIT).await;
    record(store, &principal, &source, 3).await;
    assert_counts(store, &principal, &source, 5, "after five failures").await;

    store.cleanup_old_attempts(SERVER_AGE_SECONDS).await;
    assert_counts(
        store,
        &principal,
        &source,
        5,
        "after a sweep at the server's age, which no record is past",
    )
    .await;

    // Whole seconds since the wait started, less half of the wait (#3206).
    // The wait is 5.5 s, so the age is at least 2. The Cassandra sweep deletes
    // old rows of every principal in the shared test catalog (#3237), and an
    // age of 1 deleted a record of another test.
    let age = wait_start.elapsed().saturating_sub(WAIT / 2).as_secs();
    store
        .cleanup_old_attempts(i64::try_from(age).expect("an age in seconds"))
        .await;
    assert_counts(
        store,
        &principal,
        &source,
        3,
        "after a sweep that the first two records are past",
    )
    .await;
    Ran { principal, source }
}

/// Records `count` failures at once, so two of them can fall in one
/// millisecond. The store must count each of them (#2089).
async fn record(store: &dyn RateLimitStore, principal: &str, source: &str, count: usize) {
    futures::future::join_all(
        (0..count).map(|_| store.record_failed_login(principal, Some(source))),
    )
    .await;
}

async fn assert_counts(
    store: &dyn RateLimitStore,
    principal: &str,
    source: &str,
    expected: i64,
    when: &str,
) {
    for window in [WINDOW_SECONDS, DAY_SECONDS] {
        let pair = store
            .count_principal_failures(principal, source, window)
            .await
            .expect("count the principal's failures");
        assert_eq!(
            pair, expected,
            "failures of the principal from the source in {window} s, {when}"
        );
        let from_source = store
            .count_ip_failures(source, window)
            .await
            .expect("count the source's failures");
        assert_eq!(
            from_source, expected,
            "failures from the source in {window} s, {when}"
        );
    }
}
