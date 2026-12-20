// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! DescribeTable's ItemCount without a scan per call (issue #245).
//!
//! Counting a table is a full index scan (`COUNT(*) ... WHERE _xdb.tid = ...`),
//! which takes minutes on a 100M-document table. DynamoDB's ItemCount is
//! approximate (refreshed about every 6 h), so [`ItemCountCache::resolve`]:
//!
//! * runs **at most one count per table id** at a time (single flight): later
//!   callers wait on the scan already running;
//! * waits **at most `budget`** for it. Within the budget the caller gets the
//!   exact live count (small tables behave exactly as before); past it the
//!   caller returns at once with the last known count and the scan carries on in
//!   the background, filling the cache for the next call;
//! * after a scan that outlived the budget (an expensive table) reuses its result
//!   without a new scan for `reuse_ttl`. A scan that finished within the budget
//!   is cheap, so it is never reused: every call re-counts and stays exact;
//! * stops the scan when the table is forgotten (`forget`, on DeleteTable).
//!
//! The counting itself is injected as a future, so the logic is testable without
//! Couchbase. No write path touches this.

use std::collections::HashMap;
use std::future::Future;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tokio::task::AbortHandle;

/// Default wait for a live count (`EXTENDDB_DESCRIBE_COUNT_BUDGET_MS`).
pub(crate) const DEFAULT_BUDGET: Duration = Duration::from_secs(2);
/// Default reuse of an expensive table's count (`EXTENDDB_DESCRIBE_COUNT_TTL_SECS`),
/// DynamoDB's own ItemCount refresh period.
pub(crate) const DEFAULT_REUSE_TTL: Duration = Duration::from_secs(6 * 3600);
/// Default server-side timeout of the count query
/// (`EXTENDDB_DESCRIBE_COUNT_QUERY_TIMEOUT_SECS`).
pub(crate) const DEFAULT_QUERY_TIMEOUT: Duration = Duration::from_secs(600);

/// The DescribeTable count knobs (#246), each with the most steps
/// [`parse_env_duration`] accepts for it: `EXTENDDB_DESCRIBE_COUNT_BUDGET_MS`
/// (milliseconds), `EXTENDDB_DESCRIBE_COUNT_TTL_SECS` and
/// `EXTENDDB_DESCRIBE_COUNT_QUERY_TIMEOUT_SECS` (seconds).
pub(crate) const BUDGET_MS_KNOB: (&str, u64) = ("EXTENDDB_DESCRIBE_COUNT_BUDGET_MS", 60_000);
pub(crate) const TTL_SECS_KNOB: (&str, u64) = ("EXTENDDB_DESCRIBE_COUNT_TTL_SECS", 7 * 86_400);
pub(crate) const QUERY_TIMEOUT_SECS_KNOB: (&str, u64) =
    ("EXTENDDB_DESCRIBE_COUNT_QUERY_TIMEOUT_SECS", 86_400);
pub(crate) const COUNT_KNOBS: [(&str, u64); 3] =
    [BUDGET_MS_KNOB, TTL_SECS_KNOB, QUERY_TIMEOUT_SECS_KNOB];

/// The startup check for one count knob (`validate_knobs`): unset or empty, or
/// a plain integer from 0 to `max_steps`, which is exactly what
/// [`parse_env_duration`] uses rather than falling back to the default.
pub(crate) fn check_env_steps(name: &str, raw: Option<&str>, max_steps: u64) -> Result<(), String> {
    match raw.map(str::trim).filter(|v| !v.is_empty()) {
        None => Ok(()),
        Some(v) if v.parse::<u64>().is_ok_and(|n| n <= max_steps) => Ok(()),
        Some(v) => Err(format!(
            "{name}='{v}' is not an integer from 0 to {max_steps}"
        )),
    }
}

/// Parse a plain integer env value (`unit` per step); `default` if absent/invalid.
pub(crate) fn parse_env_duration(
    raw: Option<&str>,
    unit: Duration,
    max_steps: u64,
    default: Duration,
) -> Duration {
    match raw
        .map(str::trim)
        .filter(|v| !v.is_empty())
        .map(str::parse::<u64>)
    {
        None => default,
        Some(Ok(n)) if n <= max_steps => unit * n as u32,
        Some(_) => default,
    }
}

/// What [`ItemCountCache::resolve`] found.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Resolved {
    /// The count completed within the budget: exact as of now.
    Live(i64),
    /// The budget ran out (or the count failed, or a recent expensive result was
    /// reused): the last count this process completed. The scan, if any, goes on.
    Cached(i64),
    /// Nothing known in memory; keep the stored value.
    Unknown,
}

struct Cached {
    value: i64,
    at: Instant,
    /// The scan that produced it outlived the budget.
    expensive: bool,
}

struct Flight {
    id: u64,
    rx: watch::Receiver<Option<Option<i64>>>,
    abort: AbortHandle,
}

#[derive(Default)]
struct Slot {
    cached: Option<Cached>,
    flight: Option<Flight>,
}

#[derive(Default)]
struct Inner {
    slots: HashMap<String, Slot>,
    next_id: u64,
}

pub(crate) struct ItemCountCache {
    inner: std::sync::Arc<Mutex<Inner>>,
    budget: Duration,
    reuse_ttl: Duration,
}

impl ItemCountCache {
    pub(crate) fn new(budget: Duration, reuse_ttl: Duration) -> Self {
        Self {
            inner: std::sync::Arc::new(Mutex::new(Inner::default())),
            budget,
            reuse_ttl,
        }
    }

    pub(crate) fn budget(&self) -> Duration {
        self.budget
    }

    /// Resolve `tid`'s count. `start` builds the counting future; it is called
    /// only when no scan for `tid` is running and no reusable result exists, and
    /// the future is spawned (it outlives this call). `Err` from it is a failed
    /// count (the cache keeps its old value and the next call tries again).
    pub(crate) async fn resolve<F, Fut>(&self, tid: &str, start: F) -> Resolved
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<i64, ()>> + Send + 'static,
    {
        let mut rx = {
            let mut g = self.inner.lock().unwrap();
            let slot = g.slots.entry(tid.to_string()).or_default();
            if let Some(c) = &slot.cached
                && c.expensive
                && c.at.elapsed() < self.reuse_ttl
                && slot.flight.is_none()
            {
                return Resolved::Cached(c.value);
            }
            if let Some(f) = &slot.flight {
                f.rx.clone()
            } else {
                let fut = start();
                let (tx, rx) = watch::channel(None);
                let id = g.next_id;
                g.next_id += 1;
                let (inner, tid_owned, budget) = (self.inner.clone(), tid.to_string(), self.budget);
                let handle = tokio::spawn(async move {
                    let began = Instant::now();
                    let res = fut.await;
                    let elapsed = began.elapsed();
                    {
                        let mut g = inner.lock().unwrap();
                        // Only the flight still registered may publish (a forgotten
                        // table, or a newer incarnation, must not be overwritten).
                        if let Some(slot) = g.slots.get_mut(&tid_owned)
                            && slot.flight.as_ref().map(|f| f.id) == Some(id)
                        {
                            slot.flight = None;
                            if let Ok(v) = res {
                                slot.cached = Some(Cached {
                                    value: v,
                                    at: Instant::now(),
                                    expensive: elapsed > budget,
                                });
                            }
                        }
                    }
                    let _ = tx.send(Some(res.ok()));
                    res
                });
                g.slots.get_mut(tid).expect("slot").flight = Some(Flight {
                    id,
                    rx: rx.clone(),
                    abort: handle.abort_handle(),
                });
                // The JoinHandle is dropped: the task is detached, stoppable via abort.
                rx
            }
        };
        let done = tokio::time::timeout(self.budget, rx.wait_for(|d| d.is_some()))
            .await
            .ok()
            .and_then(|r| r.ok().and_then(|d| *d));
        if let Some(Some(v)) = done {
            return Resolved::Live(v);
        }
        let g = self.inner.lock().unwrap();
        match g.slots.get(tid).and_then(|s| s.cached.as_ref()) {
            Some(c) => Resolved::Cached(c.value),
            None => Resolved::Unknown,
        }
    }

    /// Stop the table's scan and drop its state (DeleteTable).
    pub(crate) fn forget(&self, tid: &str) {
        if let Some(slot) = self.inner.lock().unwrap().slots.remove(tid)
            && let Some(f) = slot.flight
        {
            f.abort.abort();
        }
    }

    #[cfg(test)]
    fn has_flight(&self, tid: &str) -> bool {
        self.inner
            .lock()
            .unwrap()
            .slots
            .get(tid)
            .is_some_and(|s| s.flight.is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn ms(n: u64) -> Duration {
        Duration::from_millis(n)
    }

    #[tokio::test]
    async fn fast_count_is_live_and_never_reused() {
        let c = ItemCountCache::new(ms(500), DEFAULT_REUSE_TTL);
        let n = Arc::new(AtomicUsize::new(0));
        for want in [5i64, 9] {
            let n2 = n.clone();
            let r = c
                .resolve("t1", move || async move {
                    n2.fetch_add(1, Ordering::SeqCst);
                    Ok(want)
                })
                .await;
            assert_eq!(r, Resolved::Live(want));
        }
        assert_eq!(
            n.load(Ordering::SeqCst),
            2,
            "cheap counts re-scan, staying exact"
        );
    }

    #[tokio::test]
    async fn slow_count_returns_cached_then_completes_in_background() {
        let c = ItemCountCache::new(ms(30), DEFAULT_REUSE_TTL);
        // Nothing known: Unknown at the budget, scan continues.
        let r = c
            .resolve("t1", || async {
                tokio::time::sleep(ms(150)).await;
                Ok(42)
            })
            .await;
        assert_eq!(r, Resolved::Unknown);
        assert!(c.has_flight("t1"));
        tokio::time::sleep(ms(250)).await;
        assert!(!c.has_flight("t1"));
        // Expensive result is reused without a scan.
        let r = c
            .resolve("t1", || async { panic!("must not start a scan") })
            .await;
        assert_eq!(r, Resolved::Cached(42));
    }

    #[tokio::test]
    async fn expired_expensive_result_rescans_and_falls_back_to_old_value() {
        let c = ItemCountCache::new(ms(30), ms(200));
        c.resolve("t1", || async {
            tokio::time::sleep(ms(60)).await;
            Ok(7)
        })
        .await;
        tokio::time::sleep(ms(250)).await; // finished and aged past the reuse ttl
        let r = c
            .resolve("t1", || async {
                tokio::time::sleep(ms(100)).await;
                Ok(8)
            })
            .await;
        assert_eq!(r, Resolved::Cached(7));
        tokio::time::sleep(ms(150)).await;
        assert_eq!(
            c.resolve("t1", || async { panic!("reused") }).await,
            Resolved::Cached(8)
        );
    }

    #[tokio::test]
    async fn concurrent_callers_share_one_scan() {
        let c = Arc::new(ItemCountCache::new(ms(500), DEFAULT_REUSE_TTL));
        let n = Arc::new(AtomicUsize::new(0));
        let mut hs = vec![];
        for _ in 0..20 {
            let (c, n) = (c.clone(), n.clone());
            hs.push(tokio::spawn(async move {
                c.resolve("t1", move || async move {
                    n.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(ms(100)).await;
                    Ok(11)
                })
                .await
            }));
        }
        for h in hs {
            assert_eq!(h.await.unwrap(), Resolved::Live(11));
        }
        assert_eq!(n.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn tables_are_independent_and_failure_is_not_cached() {
        let c = ItemCountCache::new(ms(200), DEFAULT_REUSE_TTL);
        assert_eq!(
            c.resolve("a", || async { Err(()) }).await,
            Resolved::Unknown
        );
        assert_eq!(c.resolve("a", || async { Ok(3) }).await, Resolved::Live(3));
        assert_eq!(c.resolve("b", || async { Ok(4) }).await, Resolved::Live(4));
    }

    #[tokio::test]
    async fn failure_keeps_previous_value() {
        let c = ItemCountCache::new(ms(200), DEFAULT_REUSE_TTL);
        c.resolve("a", || async { Ok(3) }).await;
        assert_eq!(
            c.resolve("a", || async { Err(()) }).await,
            Resolved::Cached(3)
        );
    }

    #[tokio::test]
    async fn forget_aborts_the_scan() {
        let c = ItemCountCache::new(ms(20), DEFAULT_REUSE_TTL);
        let done = Arc::new(AtomicUsize::new(0));
        let d2 = done.clone();
        c.resolve("t1", move || async move {
            tokio::time::sleep(ms(150)).await;
            d2.fetch_add(1, Ordering::SeqCst);
            Ok(1)
        })
        .await;
        c.forget("t1");
        tokio::time::sleep(ms(250)).await;
        assert_eq!(done.load(Ordering::SeqCst), 0, "aborted before finishing");
        assert!(!c.has_flight("t1"));
        // A recreated table starts clean.
        assert_eq!(c.resolve("t1", || async { Ok(2) }).await, Resolved::Live(2));
    }

    #[test]
    fn env_parsing() {
        let u = ms(1);
        assert_eq!(parse_env_duration(Some("1"), u, 60_000, ms(5)), ms(1));
        assert_eq!(parse_env_duration(None, u, 60_000, ms(5)), ms(5));
        assert_eq!(parse_env_duration(Some("x"), u, 60_000, ms(5)), ms(5));
        assert_eq!(parse_env_duration(Some("999999"), u, 60_000, ms(5)), ms(5));
        // The startup check refuses exactly the values the parser would ignore.
        for raw in [
            None,
            Some(""),
            Some(" "),
            Some("0"),
            Some("1"),
            Some("60000"),
        ] {
            assert!(check_env_steps("K", raw, 60_000).is_ok(), "{raw:?}");
        }
        for raw in ["x", "-5", "1.5", "60001", "99999999", "ten"] {
            let e = check_env_steps("K", Some(raw), 60_000).unwrap_err();
            assert!(e.contains("K=") && e.contains(raw), "{e}");
            assert_eq!(
                parse_env_duration(Some(raw), u, 60_000, ms(5)),
                ms(5),
                "{raw}"
            );
        }
    }
}
