// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Tests for the stale-while-revalidate cache primitive.
//!
//! These tests use a counting loader to assert that the cache invokes the
//! upstream the expected number of times. Where the test asserts behavior
//! around timing, we use `tokio::time::sleep` with a short real-world delay —
//! we do not depend on `tokio::time::pause` because `moka`'s internal expiry
//! uses `std::time::Instant` directly, which is unaffected by pause/advance.

#![allow(clippy::unwrap_used)] // tests

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::FutureExt;

use crate::swr::{Loader, SwrCache, SwrCacheConfig, SwrMetricsSnapshot};

/// Wraps a `Fn` so we can build an `Arc<dyn Fn>` loader inline. The closure
/// signature `(K) -> impl Future` is wrapped in `boxed()` to satisfy the
/// `BoxFuture<'static, ...>` return type the cache expects.
fn make_loader<K, V, E, F, Fut>(f: F) -> Loader<K, V, E>
where
    K: Send + Sync + 'static,
    V: Send + Sync + 'static,
    E: Send + Sync + 'static,
    F: Fn(K) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<Option<V>, E>> + Send + 'static,
{
    Arc::new(move |k| f(k).boxed())
}

/// A loader that counts how many times it has been invoked, per-key.
/// Returns `Ok(Some(format!("v={key}, n={count}")))` so tests can also
/// distinguish *which* call returned the cached value.
struct CountingLoader {
    calls: Arc<AtomicUsize>,
    /// If set, the loader sleeps before returning. Useful for racing tests.
    delay: Duration,
}

impl CountingLoader {
    fn new() -> (Self, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        (
            Self {
                calls: calls.clone(),
                delay: Duration::ZERO,
            },
            calls,
        )
    }

    fn with_delay(delay: Duration) -> (Self, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        (
            Self {
                calls: calls.clone(),
                delay,
            },
            calls,
        )
    }

    fn into_loader(self) -> Loader<String, String, &'static str> {
        let calls = self.calls;
        let delay = self.delay;
        make_loader(move |k: String| {
            let calls = calls.clone();
            async move {
                let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                Ok::<_, &'static str>(Some(format!("v={k}, n={n}")))
            }
        })
    }
}

fn fast_config() -> SwrCacheConfig {
    SwrCacheConfig {
        ttl: Duration::from_millis(200),
        soft_ttl: Duration::from_millis(50),
        negative_ttl: Duration::from_millis(50),
        max_entries: 100,
        name: "test",
    }
}

/// `fast_config` with a hard TTL far past any test's run, so an entry past
/// `soft_ttl` stays a stale hit. A refresh that a busy runner runs late then
/// still finds the entry that it replaces, and does not drop its result.
fn long_ttl_config() -> SwrCacheConfig {
    SwrCacheConfig {
        ttl: Duration::from_mins(1),
        ..fast_config()
    }
}

/// Waits until a spawned refresh has ended, counted as a success, a drop or
/// a failure, and returns the metrics at that point. A busy runner can run
/// the refresh task later than any fixed sleep. Fails the test if the
/// refresh has not ended within 5s.
async fn wait_for_refresh(cache: &SwrCache<String, String, &'static str>) -> SwrMetricsSnapshot {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let m = cache.metrics().snapshot();
        if m.refresh_success + m.refresh_dropped_epoch + m.refresh_failure >= 1 {
            return m;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the refresh did not end within 5s; got {m:?}"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Waits until the loader has been called `n` times. A busy runner can start
/// a spawned refresh later than any fixed sleep. Fails the test after 5s.
async fn wait_for_calls(calls: &AtomicUsize, n: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while calls.load(Ordering::SeqCst) < n {
        assert!(
            std::time::Instant::now() < deadline,
            "the loader was not called {n} times within 5s"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// A loader that returns `n={call}` and holds call 2, the refresh in the
/// tests that use it, until the test calls `notify_one` on the returned
/// `Notify`, so the refresh ends when the test releases it. If the release
/// does not come within 5 s, the assert ends the refresh with no count, and
/// `wait_for_refresh` fails the test.
fn gated_loader() -> (
    Loader<String, String, &'static str>,
    Arc<AtomicUsize>,
    Arc<tokio::sync::Notify>,
) {
    let calls = Arc::new(AtomicUsize::new(0));
    let release = Arc::new(tokio::sync::Notify::new());
    let calls_for_loader = calls.clone();
    let release_for_loader = release.clone();
    let loader = make_loader(move |_k: String| {
        let calls = calls_for_loader.clone();
        let release = release_for_loader.clone();
        async move {
            let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
            if n == 2 {
                assert!(
                    tokio::time::timeout(Duration::from_secs(5), release.notified())
                        .await
                        .is_ok(),
                    "call 2 was not released within 5s: a stale hit waited for \
                     the refresh, or a read hard-missed before the refresh ran"
                );
            }
            Ok::<_, &'static str>(Some(format!("n={n}")))
        }
    });
    (loader, calls, release)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn second_call_returns_cached_value_without_loading() {
    let (loader, calls) = CountingLoader::new();
    let cache = SwrCache::new(loader.into_loader(), fast_config());

    let v1 = cache.get("k".into()).await.unwrap().unwrap();
    let v2 = cache.get("k".into()).await.unwrap().unwrap();

    assert_eq!(v1, v2, "cached value should be identical to first load");
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "loader should be called once"
    );

    let m = cache.metrics().snapshot();
    assert_eq!(m.misses, 1);
    assert_eq!(m.hits, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn entry_expires_at_hard_ttl() {
    let (loader, calls) = CountingLoader::new();
    let cache = SwrCache::new(loader.into_loader(), fast_config());

    cache.get("k".into()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(250)).await;
    cache.get("k".into()).await.unwrap();

    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "loader should be invoked twice (initial + post-TTL)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_hit_serves_cached_and_spawns_refresh() {
    let (loader, calls) = CountingLoader::new();
    let cache = SwrCache::new(loader.into_loader(), long_ttl_config());

    // First load: miss + insert. n=1.
    let v1 = cache.get("k".into()).await.unwrap().unwrap();
    assert!(v1.contains("n=1"), "first value: {v1}");

    // Wait past soft_ttl (50ms).
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Stale hit: should return cached n=1 immediately and spawn a refresh.
    // The refresh loads, and sets the refreshed entry's fetched_at, after
    // `refresh_start`.
    let refresh_start = std::time::Instant::now();
    let v2 = cache.get("k".into()).await.unwrap().unwrap();
    assert!(
        v2.contains("n=1"),
        "stale hit must return cached n=1, got {v2}"
    );

    // Wait until the refresh task has ended.
    let m = wait_for_refresh(&cache).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "refresh task should have invoked the loader once more"
    );
    assert_eq!(m.refresh_success, 1);
    assert_eq!(m.refresh_failure, 0);

    // The next access should now see the refreshed value (n=2).
    let v3 = cache.get("k".into()).await.unwrap().unwrap();
    assert!(v3.contains("n=2"), "after refresh, expect n=2, got {v3}");
    // The refreshed entry was younger than this at the v3 read.
    let v3_age_bound = refresh_start.elapsed();

    let m = cache.metrics().snapshot();
    assert_eq!(m.misses, 1, "exactly one hard miss");
    assert_eq!(
        m.hits + m.stale_hits,
        2,
        "v2 and v3 are served from the cache"
    );
    // The refresh reset fetched_at, so a read within soft_ttl of it is a
    // *fresh* hit (not another stale hit). When a busy runner runs the test
    // thread later than that, v3 is a second stale hit whatever fetched_at
    // the refresh wrote, so this run cannot check it.
    if v3_age_bound < long_ttl_config().soft_ttl {
        assert_eq!(m.stale_hits, 1, "exactly one stale hit; got {m:?}");
    } else {
        eprintln!(
            "v3 came {v3_age_bound:?} after the refresh started; stale-hit count not checked"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_stale_hits_spawn_only_one_refresh() {
    // The test releases the refresh after all 16 stale hits have returned,
    // so each of them finds it in flight. If a stale hit waits for the
    // refresh, the release never comes, and the test fails after 5 s.
    let (loader, calls, release) = gated_loader();
    let cache = SwrCache::new(loader, long_ttl_config());

    // Prime the cache.
    cache.get("k".into()).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Wait past soft_ttl. The entry is now stale-but-usable.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Fire many concurrent stale-hits.
    let mut handles = Vec::new();
    for _ in 0..16 {
        let cache = cache.clone();
        handles.push(tokio::spawn(
            async move { cache.get("k".into()).await.unwrap() },
        ));
    }
    for h in handles {
        let _ = h.await;
    }

    // Release the refresh and wait until it has ended.
    release.notify_one();
    let m = wait_for_refresh(&cache).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "16 concurrent stale-hits must trigger exactly one refresh"
    );

    assert_eq!(m.refresh_success, 1, "exactly one refresh succeeded");
    assert!(
        m.refresh_skipped_inflight >= 14,
        "most concurrent triggers should be skipped (got {})",
        m.refresh_skipped_inflight
    );
}

// `concurrent_misses_collapse_to_one_load` was removed: its loose
// (`<= 32`) upper bound is fully subsumed by the strict
// `concurrent_hard_miss_invokes_loader_exactly_once` test added in PR1,
// and the post-warmup hit check is covered by
// `second_call_returns_cached_value_without_loading`.

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn negative_result_is_cached_for_negative_ttl_only() {
    // Each row loads None, then reads the key again `pause` later, under the
    // default 1 minute hard TTL and 30 s soft TTL. The first row's negative
    // TTL outlasts the test, so its second read is a negative hit however
    // late the test thread runs. The second row's second read comes at least
    // 60 ms later, past its 50 ms negative TTL and before the soft TTL, and
    // loads again.
    let rows = [
        (Duration::from_mins(1), Duration::ZERO, 1, 1),
        (Duration::from_millis(50), Duration::from_millis(60), 2, 0),
    ];
    for (negative_ttl, pause, loads, negative_hits) in rows {
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_for_loader = calls.clone();
        let loader: Loader<String, String, &'static str> = make_loader(move |_k: String| {
            let calls = calls_for_loader.clone();
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok::<_, &'static str>(None)
            }
        });
        let config = SwrCacheConfig {
            negative_ttl,
            ..SwrCacheConfig::default()
        };
        let cache = SwrCache::new(loader, config);

        assert!(cache.get("k".into()).await.unwrap().is_none());
        tokio::time::sleep(pause).await;
        assert!(cache.get("k".into()).await.unwrap().is_none());
        assert_eq!(
            calls.load(Ordering::SeqCst),
            loads,
            "loads with negative_ttl {negative_ttl:?}"
        );
        assert_eq!(
            cache.metrics().snapshot().negative_hits,
            negative_hits,
            "negative hits with negative_ttl {negative_ttl:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn errors_are_not_cached() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_loader = calls.clone();
    // Loader fails the first call, succeeds the second.
    let loader: Loader<String, String, &'static str> = make_loader(move |_k: String| {
        let calls = calls_for_loader.clone();
        async move {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                Err::<Option<String>, _>("boom")
            } else {
                Ok(Some("ok".to_owned()))
            }
        }
    });
    let cache = SwrCache::new(loader, fast_config());

    // First call: error propagates.
    let r1 = cache.get("k".into()).await;
    assert_eq!(r1, Err("boom"));
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // Second call: loader is invoked again (error not cached).
    let r2 = cache.get("k".into()).await.unwrap().unwrap();
    assert_eq!(r2, "ok");
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    // Third call: cached.
    let r3 = cache.get("k".into()).await.unwrap().unwrap();
    assert_eq!(r3, "ok");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalidate_forces_next_call_to_load() {
    let (loader, calls) = CountingLoader::new();
    let cache = SwrCache::new(loader.into_loader(), fast_config());

    cache.get("k".into()).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    cache.invalidate(&"k".to_owned()).await;

    cache.get("k".into()).await.unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "invalidation should force a re-fetch"
    );

    let m = cache.metrics().snapshot();
    assert_eq!(m.invalidations, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refresh_failure_does_not_evict_stale_entry() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_loader = calls.clone();
    let loader: Loader<String, String, &'static str> = make_loader(move |_k: String| {
        let calls = calls_for_loader.clone();
        async move {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // First call: succeeds and primes the cache.
                Ok::<_, &'static str>(Some("v1".to_owned()))
            } else {
                // Subsequent calls (refresh): fail.
                Err("refresh boom")
            }
        }
    });
    // A hard miss on the last read would load an error, so the hard TTL
    // must outlast the test however late the refresh ends.
    let cache = SwrCache::new(loader, long_ttl_config());

    let v1 = cache.get("k".into()).await.unwrap().unwrap();
    assert_eq!(v1, "v1");

    // Cross the soft TTL.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Stale-hit triggers a refresh, which fails. We still see v1.
    let v2 = cache.get("k".into()).await.unwrap().unwrap();
    assert_eq!(v2, "v1", "stale-but-usable value still served");

    // Wait until the refresh task has ended.
    let m = wait_for_refresh(&cache).await;
    assert_eq!(m.refresh_failure, 1);
    assert_eq!(m.refresh_success, 0);

    // Another call before hard TTL still serves the stale value (the failed
    // refresh did not evict it).
    let v3 = cache.get("k".into()).await.unwrap().unwrap();
    assert_eq!(v3, "v1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lru_eviction_caps_size_at_max_entries() {
    let (loader, _) = CountingLoader::new();
    let config = SwrCacheConfig {
        ttl: Duration::from_mins(1),
        soft_ttl: Duration::from_secs(30),
        negative_ttl: Duration::from_secs(5),
        max_entries: 4,
        name: "test",
    };
    let cache = SwrCache::new(loader.into_loader(), config);

    for i in 0..16 {
        cache.get(format!("k{i}")).await.unwrap();
    }
    // moka eviction is asynchronous; allow it to settle.
    cache.run_pending_tasks().await;

    let n = cache.entry_count();
    assert!(n <= 4, "entry count must be ≤ max_entries=4, got {n}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn invalidate_all_clears_every_entry() {
    let (loader, _) = CountingLoader::new();
    let cache = SwrCache::new(loader.into_loader(), fast_config());

    for i in 0..5 {
        cache.get(format!("k{i}")).await.unwrap();
    }
    cache.run_pending_tasks().await;
    assert!(cache.entry_count() > 0);

    cache.invalidate_all();
    cache.run_pending_tasks().await;
    assert_eq!(cache.entry_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn config_default_has_expected_values() {
    let cfg = SwrCacheConfig::default();
    assert_eq!(cfg.ttl, Duration::from_mins(1));
    assert_eq!(cfg.soft_ttl, Duration::from_secs(30));
    assert_eq!(cfg.negative_ttl, Duration::from_secs(5));
    assert_eq!(cfg.max_entries, 10_000);
    assert_eq!(cfg.name, "swr-cache");
}

// ─────────────────────────────────────────────────────────────────────
// PR1 tests — single-flight, race epochs, panic safety, config validation
// ─────────────────────────────────────────────────────────────────────

use crate::swr::ConfigError;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn config_validate_rejects_zero_ttl() {
    let cfg = SwrCacheConfig {
        ttl: Duration::ZERO,
        ..fast_config()
    };
    assert_eq!(cfg.validate(), Err(ConfigError::ZeroTtl));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn config_validate_rejects_zero_max_entries() {
    let cfg = SwrCacheConfig {
        max_entries: 0,
        ..fast_config()
    };
    assert_eq!(cfg.validate(), Err(ConfigError::ZeroMaxEntries));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn config_validate_rejects_soft_ttl_above_ttl() {
    let cfg = SwrCacheConfig {
        ttl: Duration::from_secs(10),
        soft_ttl: Duration::from_secs(20),
        negative_ttl: Duration::from_secs(5),
        max_entries: 10,
        name: "test",
    };
    assert_eq!(cfg.validate(), Err(ConfigError::SoftTtlExceedsTtl));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn config_validate_rejects_negative_ttl_above_ttl() {
    let cfg = SwrCacheConfig {
        ttl: Duration::from_secs(10),
        soft_ttl: Duration::from_secs(5),
        negative_ttl: Duration::from_secs(20),
        max_entries: 10,
        name: "test",
    };
    assert_eq!(cfg.validate(), Err(ConfigError::NegativeTtlExceedsTtl));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn try_new_returns_error_for_invalid_config() {
    let (loader, _) = CountingLoader::new();
    let bad = SwrCacheConfig {
        ttl: Duration::ZERO,
        ..fast_config()
    };
    let result = SwrCache::try_new(loader.into_loader(), bad);
    assert!(matches!(result, Err(ConfigError::ZeroTtl)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn config_validate_passes_default() {
    SwrCacheConfig::default().validate().unwrap();
}

/// PR1 C1: with proper single-flight, N concurrent hard-miss callers must
/// invoke the loader **exactly once**. Pre-PR1 this assertion was loose
/// (`<= 32`) because the implementation didn't actually dedup.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_hard_miss_invokes_loader_exactly_once() {
    let (loader, calls) = CountingLoader::with_delay(Duration::from_millis(50));
    let cache = SwrCache::new(loader.into_loader(), fast_config());

    let mut handles = Vec::new();
    for _ in 0..32 {
        let cache = cache.clone();
        handles.push(tokio::spawn(
            async move { cache.get("k".into()).await.unwrap() },
        ));
    }
    for h in handles {
        let _ = h.await.unwrap();
    }

    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "32 concurrent hard misses must collapse to exactly one loader call"
    );
}

/// PR1 C2/C3: a refresh that completes after an explicit `invalidate` must
/// NOT clobber the cache slot with stale loader output.
///
/// Sequence, once for each row:
/// 1. Prime cache. n=1.
/// 2. Sleep past `soft_ttl`. Stale-hit triggers refresh; loader waits inside.
/// 3. Invalidate the row's key, then release the refresh, so the invalidate
///    always comes while the refresh is in flight.
/// 4. Refresh returns n=2; epoch guard discards the value.
/// 5. Next access reads the key again.
///
/// Invalidating "k" also empties its slot, so the identity guard would drop
/// the result too, and the read of step 5 hard-misses and gets n=3.
/// Invalidating another key leaves the n=1 entry in the slot: only the epoch
/// guard drops the result, and step 5 is a stale hit on n=1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refresh_dropped_when_invalidate_races() {
    for (invalidated, v3_expected) in [("k", "n=3"), ("other", "n=1")] {
        let (loader, calls, release) = gated_loader();
        let cache = SwrCache::new(loader, long_ttl_config());

        let v1 = cache.get("k".into()).await.unwrap().unwrap();
        assert_eq!(v1, "n=1");

        // Cross soft_ttl so next access spawns a refresh.
        tokio::time::sleep(Duration::from_millis(80)).await;

        // Stale-hit: spawns a refresh, which waits for its release.
        let v2 = cache.get("k".into()).await.unwrap().unwrap();
        assert_eq!(v2, "n=1", "stale-hit returns cached");

        cache.invalidate(&invalidated.to_owned()).await;
        release.notify_one();

        // Wait until the refresh has ended. Its result must be discarded.
        let m = wait_for_refresh(&cache).await;
        assert_eq!(
            m.refresh_dropped_epoch, 1,
            "refresh that raced the invalidate of {invalidated} must drop its result"
        );
        assert_eq!(
            m.refresh_success, 0,
            "the refresh did not write to the cache"
        );
        assert_eq!(calls.load(Ordering::SeqCst), 2, "initial and refresh");

        let v3 = cache.get("k".into()).await.unwrap().unwrap();
        assert_eq!(
            v3, v3_expected,
            "read after the invalidate of {invalidated}"
        );
    }
}

/// PR-review S1: a slow refresh whose loader started before a concurrent
/// hard miss must NOT clobber the freshly-loaded value.
///
/// Sequence:
/// 1. Prime cache (n=1, Entry-A).
/// 2. Stale-hit triggers refresh; loader waits inside for its release.
/// 3. Sleep past `hard_ttl` (without firing invalidate). The cached entry is
///    now hard-expired. A fresh request hard-misses → loads n=3 (n=2 is the
///    refresh's loader call). Cache slot now holds n=3 (Entry-B), while the
///    refresh is still held.
/// 4. The test releases the refresh, whose loader returns its n=2 value.
/// 5. The identity guard sees the cache slot's Arc no longer matches the
///    Arc the refresh started from → drops the refresh result.
/// 6. Subsequent reads continue to see n=3, not n=2.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refresh_dropped_when_hard_miss_races() {
    // A zero soft_ttl makes every read of a positive entry a stale hit, so
    // step 2 follows the prime with no sleep. The 1s hard TTL gives step 2
    // that long to come before Entry-A expires.
    let cfg = SwrCacheConfig {
        soft_ttl: Duration::ZERO,
        ttl: Duration::from_secs(1),
        ..fast_config()
    };
    let hard_ttl = cfg.ttl;
    let (loader, calls, release) = gated_loader();
    let cache = SwrCache::new(loader, cfg);

    // 1. Prime cache. n=1.
    let v1 = cache.get("k".into()).await.unwrap().unwrap();
    assert_eq!(v1, "n=1");

    // 2. Trigger refresh. The refresh loader waits for its release.
    let v2 = cache.get("k".into()).await.unwrap().unwrap();
    assert_eq!(v2, "n=1", "stale-hit returns cached value");
    // The refresh's loader call is call 2, so the hard miss below is call 3.
    wait_for_calls(&calls, 2).await;

    // 3. Cross hard_ttl (no invalidate). Next read is a hard miss → n=3.
    // Entry-B loads after `b_start`.
    tokio::time::sleep(hard_ttl).await;
    let b_start = std::time::Instant::now();
    let v3 = cache.get("k".into()).await.unwrap().unwrap();
    assert_eq!(v3, "n=3", "hard-miss path loads fresh value");
    let m = cache.metrics().snapshot();
    assert_eq!(
        m.refresh_success + m.refresh_dropped_epoch + m.refresh_failure,
        0,
        "the hard miss must come while the refresh is in flight; got {m:?}"
    );

    // 4 and 5. Release the slow refresh (n=2) and wait for it to end.
    release.notify_one();
    let m = wait_for_refresh(&cache).await;

    // 6. The slow refresh (n=2) must have been dropped by the identity guard,
    // not written back. The snapshot comes before the read of step 7, which
    // starts a refresh of its own.
    assert_eq!(
        m.refresh_success, 0,
        "the slow refresh must NOT have written back; got {m:?}"
    );
    assert!(
        m.refresh_dropped_epoch >= 1,
        "the slow refresh must be counted as dropped; got {m:?}"
    );

    // 7. Subsequent reads still see n=3. If the refresh had clobbered, we'd
    // see n=2 here. Within Entry-B's 1s hard TTL this read is a stale hit;
    // if the refresh had evicted the entry, it would load n=4. When a busy
    // runner makes the read after that TTL, it loads n=4 whatever the
    // refresh did, so only the n=2 check applies.
    let v4 = cache.get("k".into()).await.unwrap().unwrap();
    let b_age_bound = b_start.elapsed();
    assert_ne!(
        v4, "n=2",
        "stale refresh must not overwrite the post-hard-miss value"
    );
    if b_age_bound < hard_ttl {
        assert_eq!(
            v4, "n=3",
            "stale refresh must not evict the post-hard-miss value"
        );
    } else {
        eprintln!("v4 came {b_age_bound:?} after Entry-B loaded; eviction not checked");
    }
}

/// PR1 H4: a panicking loader must NOT leak `refresh_in_flight = true`.
/// Without the RAII guard, future refreshes would be permanently
/// suppressed for that entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn panicking_refresh_does_not_leak_inflight_flag() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_loader = calls.clone();
    let loader: Loader<String, String, &'static str> = make_loader(move |_k: String| {
        let calls = calls_for_loader.clone();
        async move {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            if n == 0 {
                // First call (initial load) — succeeds.
                Ok::<_, &'static str>(Some("v1".to_owned()))
            } else if n == 1 {
                // Second call (first refresh) — panics inside the spawned task.
                panic!("simulated refresh panic");
            } else {
                // Subsequent calls (subsequent refreshes) — succeed.
                Ok::<_, &'static str>(Some("v2".to_owned()))
            }
        }
    });
    // A hard TTL far past the test's run, so the entry stays stale and is
    // never hard-missed: a hard miss would reload through the miss path and
    // hide a leaked flag.
    let cache = SwrCache::new(loader, long_ttl_config());
    // Bounds the last wait below. A slow or busy runner may take far longer
    // than the soft TTL to schedule the spawned refresh, so the test waits
    // for each step instead of sleeping a fixed time.
    let deadline = std::time::Instant::now() + Duration::from_secs(10);

    // Prime cache.
    let v1 = cache.get("k".into()).await.unwrap().unwrap();
    assert_eq!(v1, "v1");

    // Cross soft_ttl. Stale-hit spawns refresh #1, which panics.
    tokio::time::sleep(Duration::from_millis(80)).await;
    cache.get("k".into()).await.unwrap();
    wait_for_calls(&calls, 2).await;

    // Tokio swallows the panic and drops the task, and with it the RAII
    // guard that clears `refresh_in_flight`. Until then a stale-hit counts
    // as `refresh_skipped_inflight`; once the guard has run, a stale-hit
    // spawns refresh #2, which succeeds. A leaked flag never lets one
    // spawn, and the deadline fails the test.
    while cache.metrics().snapshot().refresh_success == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "no refresh succeeded after the first one panicked; got {:?}",
            cache.metrics().snapshot()
        );
        cache.get("k".into()).await.unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "loader called: initial + panicking refresh + recovered refresh"
    );
}

/// PR1: epoch counter increments on every invalidation form.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn epoch_increments_on_each_invalidation() {
    let (loader, _) = CountingLoader::new();
    let cache = SwrCache::new(loader.into_loader(), fast_config());

    let e0 = cache.epoch();
    cache.invalidate(&"k".to_owned()).await;
    let e1 = cache.epoch();
    assert!(e1 > e0);
    cache.invalidate_all();
    let e2 = cache.epoch();
    assert!(e2 > e1);
    cache.invalidate_if(|_k: &String| true).unwrap();
    let e3 = cache.epoch();
    assert!(e3 > e2);
}

// ─────────────────────────────────────────────────────────────────────
// PR2 tests — pass-through (kill switch) mode
// ─────────────────────────────────────────────────────────────────────

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pass_through_invokes_loader_on_every_call() {
    let (loader, calls) = CountingLoader::new();
    let cache = SwrCache::pass_through(loader.into_loader(), fast_config());

    assert!(cache.is_pass_through());
    cache.get("k".into()).await.unwrap();
    cache.get("k".into()).await.unwrap();
    cache.get("k".into()).await.unwrap();

    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "pass-through must call loader on every get; nothing is cached"
    );
    assert_eq!(cache.entry_count(), 0, "no entries are stored");

    // Misses are still counted for observability.
    let m = cache.metrics().snapshot();
    assert_eq!(m.misses, 3);
    assert_eq!(m.hits, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pass_through_invalidate_is_noop() {
    let (loader, calls) = CountingLoader::new();
    let cache = SwrCache::pass_through(loader.into_loader(), fast_config());

    cache.get("k".into()).await.unwrap();
    cache.invalidate(&"k".to_owned()).await;
    cache.invalidate_all();
    cache.invalidate_if(|_: &String| true).unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1, "1 get call");
    let m = cache.metrics().snapshot();
    // No invalidation counters bumped in pass-through mode (the calls were no-ops).
    assert_eq!(m.invalidations, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pass_through_propagates_loader_errors() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_loader = calls.clone();
    let loader: Loader<String, String, &'static str> = make_loader(move |_k: String| {
        let calls = calls_for_loader.clone();
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            Err::<Option<String>, _>("oops")
        }
    });
    let cache = SwrCache::pass_through(loader, fast_config());

    let r1 = cache.get("k".into()).await;
    let r2 = cache.get("k".into()).await;
    assert_eq!(r1, Err("oops"));
    assert_eq!(r2, Err("oops"));
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "pass-through doesn't cache errors (or anything); both calls hit the loader"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn try_pass_through_validates_config() {
    let (loader, _) = CountingLoader::new();
    let bad = SwrCacheConfig {
        ttl: Duration::ZERO,
        ..fast_config()
    };
    let result = SwrCache::try_pass_through(loader.into_loader(), bad);
    assert!(matches!(result, Err(crate::swr::ConfigError::ZeroTtl)));
}

/// PR1: hard-miss followers receive a *cloned* error value (via Clone bound),
/// not a panic. moka's `try_get_with` returns `Arc<E>` for racing callers; we
/// surface each follower's own owned `E`. With single-flight, all 8 racing
/// callers share one loader invocation.
///
/// Errors are not cached, so a caller that first runs after the load ended
/// starts a second one. A paused current-thread runtime advances the clock
/// only once every task waits, so all 8 callers join the in-flight load
/// before the loader's sleep ends, however slow the runner (#1072).
#[tokio::test(start_paused = true)]
async fn concurrent_hard_miss_errors_are_returned_to_each_caller() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_for_loader = calls.clone();
    let loader: Loader<String, String, &'static str> = make_loader(move |_k: String| {
        let calls = calls_for_loader.clone();
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            // Sleep so concurrent callers race on the single-flight entry.
            tokio::time::sleep(Duration::from_millis(30)).await;
            Err::<Option<String>, _>("loader-fail")
        }
    });
    let cache = SwrCache::new(loader, fast_config());

    // 8 concurrent callers. With single-flight, the loader runs once and
    // every caller sees the same error value (cloned).
    let mut handles = Vec::new();
    for _ in 0..8 {
        let cache = cache.clone();
        handles.push(tokio::spawn(async move { cache.get("k".into()).await }));
    }
    let mut err_count = 0;
    for h in handles {
        let r = h.await.unwrap();
        assert_eq!(r, Err("loader-fail"));
        err_count += 1;
    }
    assert_eq!(err_count, 8, "every caller gets the error");
    // moka's try_get_with deduplicates the single-flight call: exactly one
    // loader invocation serves all 8 racing callers. Errors are NOT cached
    // afterward (confirmed by `errors_are_not_cached`), so a subsequent
    // get() would re-attempt.
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "8 concurrent hard-miss callers must collapse to exactly one loader call"
    );
}

/// A refresh that passes its epoch and identity guards before an
/// invalidation and inserts after it must not keep its value, which it loaded
/// before the invalidation: the next read loads again. The test pauses the
/// refresh between its identity guard and its insert, and runs each
/// invalidation form there. A paused current-thread runtime moves its clock
/// only once every task waits, so the sleep after the release returns only
/// after the refresh task has ended.
#[tokio::test(start_paused = true)]
async fn refresh_dropped_when_invalidation_races_its_insert() {
    let mut kept = Vec::new();
    for form in [
        "invalidate",
        "invalidate_if",
        "invalidate_if_value",
        "invalidate_all",
    ] {
        let (loader, _) = CountingLoader::new();
        // A zero soft TTL makes each hit after the first load a stale hit.
        // The hard TTL is far past the test's run.
        let mut cache = SwrCache::new(
            loader.into_loader(),
            SwrCacheConfig {
                ttl: Duration::from_mins(1),
                soft_ttl: Duration::ZERO,
                ..fast_config()
            },
        );
        let pause = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        cache.refresh_insert_pause = Some(pause.clone());
        let (passed_guards, release) = &*pause;
        let key = "k".to_owned();

        // n=1, then a stale hit whose refresh loads n=2 and passes both guards.
        cache.get(key.clone()).await.unwrap();
        cache.get(key.clone()).await.unwrap();
        assert!(
            tokio::time::timeout(Duration::from_secs(5), passed_guards.notified())
                .await
                .is_ok(),
            "{form}: the refresh did not pass its guards"
        );
        match form {
            "invalidate" => cache.invalidate(&key).await,
            "invalidate_if" => cache.invalidate_if(|k: &String| k == "k").unwrap(),
            "invalidate_if_value" => cache.invalidate_if_value(|_| true).unwrap(),
            _ => cache.invalidate_all(),
        }
        release.notify_one();
        tokio::time::sleep(Duration::from_millis(1)).await;

        let m = cache.metrics().snapshot();
        let v = cache.get(key).await.unwrap().unwrap();
        if v != "v=k, n=3" || m.refresh_success != 0 || m.refresh_dropped_epoch != 1 {
            kept.push(format!("{form}: the next read returned {v:?}, {m:?}"));
        }
    }
    assert!(
        kept.is_empty(),
        "a refresh kept its value after the invalidation, or was not counted as dropped: {kept:#?}"
    );
}
