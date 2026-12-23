// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The cluster's clock, as this process sees it.
//!
//! Stream record times and the readers that age them must agree across API
//! hosts whose own clocks differ, so they are taken on the Couchbase cluster's
//! clock: [`cluster_now`] is this host's time plus an offset measured against
//! the query service (`SELECT RAW NOW_MILLIS()`).
//!
//! How the offset is kept (W7, #351 and its follow-up):
//!
//! * **Measured before serving.** `CouchbaseConn::connect` takes a short burst
//!   of samples under a bounded wait ([`STARTUP_BUDGET`]); if none succeeds it
//!   proceeds with offset 0, logs a warning and [`status`] says `measured:
//!   false`.
//! * **By its own loop**, not the watchdog's, so it also runs with
//!   `EXTENDDB_WATCHDOG_DISABLED` set.
//! * **Median of the last [`WINDOW`] accepted samples.** Each query may be
//!   answered by a different query node, and nodes' clocks differ; one skewed
//!   node moves one sample, not the median.
//! * **No valid sample** (query service down, every round trip over
//!   [`MAX_RTT_MS`]): the last value stays. The offset never returns to 0
//!   after it has been measured. [`Status::last_sample_age`] and the loop's
//!   warnings say how stale it is.
//!
//! Host time is read only through [`crate::clock::unix_ms`], so the
//! `fault-hooks` skew (`clock.offset_ms`) applies to it: a test can skew one
//! server's host clock and the measured offset compensates.

use std::collections::VecDeque;
use std::sync::Mutex;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

/// Accepted samples the median is taken over.
pub(crate) const WINDOW: usize = 7;

/// A round trip longer than this says little about when the cluster read its
/// clock, so its sample is not used.
pub(crate) const MAX_RTT_MS: i64 = 2_000;

/// Samples taken back to back at connect: successive queries are spread over
/// the query nodes, so a burst already gives a median across nodes.
pub(crate) const STARTUP_SAMPLES: usize = 5;

/// Longest the connect-time measurement may take in all.
pub(crate) const STARTUP_BUDGET: Duration = Duration::from_secs(5);

/// Time between samples once serving.
pub(crate) const SAMPLE_INTERVAL: Duration = Duration::from_secs(15);

/// A last accepted sample older than this is reported as stale.
pub(crate) const STALE_AFTER: Duration = Duration::from_secs(300);

/// The offset `cluster_now` applies: the median of the window, or 0 before any
/// sample. Kept in an atomic so the hot path takes no lock.
static OFFSET_MS: AtomicI64 = AtomicI64::new(0);
static TRACKER: Mutex<Tracker> = Mutex::new(Tracker::new());

/// The cluster clock's offset from a reading taken between two host readings
/// (assumed halfway), or `None` when the round trip was too long to trust.
pub(crate) fn offset_from_sample(
    host_before_ms: i64,
    cluster_ms: i64,
    host_after_ms: i64,
) -> Option<i64> {
    let rtt = host_after_ms - host_before_ms;
    if !(0..=MAX_RTT_MS).contains(&rtt) {
        return None;
    }
    Some(cluster_ms - (host_before_ms + rtt / 2))
}

/// Epoch seconds on the cluster's clock (this host's, corrected by the current
/// offset). Used for the times stream records carry and are aged by.
pub(crate) fn cluster_now() -> f64 {
    (crate::clock::unix_ms() + OFFSET_MS.load(Ordering::Relaxed)) as f64 / 1000.0
}

/// `host_ms` moved onto the cluster's clock by `offset_ms`, never below 0.
pub(crate) fn to_cluster_ms(host_ms: i64, offset_ms: i64) -> u64 {
    host_ms.saturating_add(offset_ms).max(0) as u64
}

/// Milliseconds on the cluster's clock: the time every lease stamp (`exp`,
/// `commit_by`, `hb`) is written and judged on, so two API hosts whose own
/// clocks differ still agree on whether a heartbeat is stale (C3). Before any
/// sample the offset is 0 (host time): see [`status`]`().measured`.
///
/// Unit-test builds read the host clock without the offset: tests in this
/// module set the process-wide offset, which must not move other tests' leases.
pub(crate) fn cluster_now_ms() -> u64 {
    let offset = if cfg!(test) {
        0
    } else {
        OFFSET_MS.load(Ordering::Relaxed)
    };
    to_cluster_ms(crate::clock::unix_ms(), offset)
}

/// Whether the offset comes from a measurement. Without one the host clock is
/// all there is, and a host's clock cannot be compared with another's.
pub(crate) fn measured() -> bool {
    TRACKER
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .last_accepted
        .is_some()
}

/// The sliding window of accepted samples and the counters around it.
struct Tracker {
    samples: VecDeque<i64>,
    last_accepted: Option<Instant>,
    /// Attempts since the last accepted sample (failed query, or round trip too long).
    failed_since_ok: u64,
}

impl Tracker {
    const fn new() -> Self {
        Self {
            samples: VecDeque::new(),
            last_accepted: None,
            failed_since_ok: 0,
        }
    }

    /// Add an accepted sample; returns the new median.
    fn accept(&mut self, offset_ms: i64, at: Instant) -> i64 {
        if self.samples.len() == WINDOW {
            self.samples.pop_front();
        }
        self.samples.push_back(offset_ms);
        self.last_accepted = Some(at);
        self.failed_since_ok = 0;
        self.median().unwrap_or(offset_ms)
    }

    fn reject(&mut self) {
        self.failed_since_ok += 1;
    }

    /// Median of the window; for an even count the mean of the two middle values.
    fn median(&self) -> Option<i64> {
        let mut v: Vec<i64> = self.samples.iter().copied().collect();
        if v.is_empty() {
            return None;
        }
        v.sort_unstable();
        let n = v.len();
        Some(if n % 2 == 1 {
            v[n / 2]
        } else {
            ((v[n / 2 - 1] as i128 + v[n / 2] as i128) / 2) as i64
        })
    }
}

/// Record one accepted offset sample; returns the offset now in force.
pub(crate) fn record_sample(offset_ms: i64) -> i64 {
    let mut t = TRACKER.lock().unwrap_or_else(|e| e.into_inner());
    let m = t.accept(offset_ms, Instant::now());
    OFFSET_MS.store(m, Ordering::Relaxed);
    m
}

/// Record an attempt that produced no usable sample. The offset is untouched.
pub(crate) fn record_failure() {
    TRACKER.lock().unwrap_or_else(|e| e.into_inner()).reject();
}

/// What the clock measurement looks like now, for logs and health output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Status {
    /// At least one sample has been accepted since the process started.
    pub measured: bool,
    /// The offset `cluster_now` applies (cluster minus host, ms).
    pub offset_ms: i64,
    /// Accepted samples in the window.
    pub samples: usize,
    /// Age of the last accepted sample, if any.
    pub last_sample_age: Option<Duration>,
    /// Failed attempts since the last accepted sample.
    pub failed_since_ok: u64,
}

impl Status {
    /// Measured once but nothing accepted for [`STALE_AFTER`] (the value in
    /// force is the last known, not a fresh one).
    pub fn stale(&self) -> bool {
        self.last_sample_age.is_some_and(|a| a > STALE_AFTER)
    }
}

pub fn status() -> Status {
    let t = TRACKER.lock().unwrap_or_else(|e| e.into_inner());
    Status {
        measured: t.last_accepted.is_some(),
        offset_ms: OFFSET_MS.load(Ordering::Relaxed),
        samples: t.samples.len(),
        last_sample_age: t.last_accepted.map(|a| a.elapsed()),
        failed_since_ok: t.failed_since_ok,
    }
}

/// How the connect-time measurement ended.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Startup {
    /// This many samples were accepted; the offset is their median.
    Measured { accepted: usize, offset_ms: i64 },
    /// None was: the process carries on with offset 0 (host time).
    Unmeasured { last_error: String },
}

/// Take up to [`STARTUP_SAMPLES`] samples with `sample`, none of them started
/// after `budget` has run out, and record the accepted ones.
pub(crate) async fn measure_at_startup<F, Fut>(sample: F, budget: Duration) -> Startup
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = Result<i64, String>>,
{
    let began = Instant::now();
    let mut accepted = 0;
    let mut last_error = String::from("no attempt made");
    for _ in 0..STARTUP_SAMPLES {
        let Some(left) = budget.checked_sub(began.elapsed()).filter(|d| !d.is_zero()) else {
            break;
        };
        match tokio::time::timeout(left, sample()).await {
            Ok(Ok(off)) => {
                record_sample(off);
                accepted += 1;
            }
            Ok(Err(e)) => {
                record_failure();
                last_error = e;
            }
            Err(_) => {
                record_failure();
                last_error = format!("no answer within {}ms", budget.as_millis());
                break;
            }
        }
    }
    if accepted == 0 {
        Startup::Unmeasured { last_error }
    } else {
        Startup::Measured {
            accepted,
            offset_ms: OFFSET_MS.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tracker_with(samples: &[i64]) -> Tracker {
        let mut t = Tracker::new();
        for s in samples {
            t.accept(*s, Instant::now());
        }
        t
    }

    #[test]
    fn halfway_sample_and_long_round_trip_rejected() {
        assert_eq!(offset_from_sample(1_000, 5_100, 1_200), Some(4_000));
        assert_eq!(offset_from_sample(1_000, 900, 1_200), Some(-200));
        assert_eq!(offset_from_sample(1_000, 1_100, 3_500), None);
        assert_eq!(offset_from_sample(2_000, 2_000, 1_000), None);
        // Exactly the limit is still accepted.
        assert!(offset_from_sample(0, 0, MAX_RTT_MS).is_some());
    }

    #[test]
    fn to_cluster_ms_applies_the_offset_and_never_goes_negative() {
        assert_eq!(to_cluster_ms(10_000, -8_500), 1_500);
        assert_eq!(to_cluster_ms(10_000, 2_000), 12_000);
        assert_eq!(to_cluster_ms(1_000, -5_000), 0);
    }

    #[test]
    fn median_picks_the_middle_value() {
        assert_eq!(tracker_with(&[]).median(), None);
        assert_eq!(tracker_with(&[40]).median(), Some(40));
        assert_eq!(tracker_with(&[30, 10, 20]).median(), Some(20));
        assert_eq!(tracker_with(&[10, 20, 30, 40]).median(), Some(25));
        assert_eq!(tracker_with(&[-3, -2]).median(), Some(-2));
    }

    /// Fails with the old "last sample wins" rule: there the offset would be
    /// the skewed node's 90_000.
    #[test]
    fn one_skewed_query_node_does_not_move_the_offset() {
        let mut t = tracker_with(&[100, 102, 98, 101, 99, 100]);
        assert_eq!(t.median(), Some(100));
        // The next query lands on a node whose clock is 90 s ahead.
        let m = t.accept(90_000, Instant::now());
        assert_eq!(m, 100);
        // Two skewed samples of seven still do not.
        let m = t.accept(90_000, Instant::now());
        assert!((99..=101).contains(&m), "median moved to {m}");
    }

    #[test]
    fn window_keeps_only_the_last_n_samples() {
        let mut t = Tracker::new();
        for _ in 0..WINDOW {
            t.accept(1_000, Instant::now());
        }
        // The host's clock was stepped: after WINDOW new samples the old ones are gone.
        let mut m = 0;
        for _ in 0..WINDOW {
            m = t.accept(5, Instant::now());
        }
        assert_eq!(m, 5);
        assert_eq!(t.samples.len(), WINDOW);
    }

    #[test]
    fn failures_leave_the_value_and_count_up() {
        let mut t = tracker_with(&[250, 250, 250]);
        let before = t.median();
        t.reject();
        t.reject();
        assert_eq!(t.median(), before);
        assert_eq!(t.failed_since_ok, 2);
        // An accepted sample resets the count.
        t.accept(250, Instant::now());
        assert_eq!(t.failed_since_ok, 0);
    }

    #[test]
    fn stale_only_after_a_measurement_that_has_aged() {
        let mut s = Status {
            measured: false,
            offset_ms: 0,
            samples: 0,
            last_sample_age: None,
            failed_since_ok: 0,
        };
        assert!(!s.stale(), "never measured is 'unmeasured', not 'stale'");
        s.last_sample_age = Some(STALE_AFTER + Duration::from_secs(1));
        assert!(s.stale());
        s.last_sample_age = Some(Duration::from_secs(1));
        assert!(!s.stale());
    }

    // The next tests share the process-wide offset, so they run in one test body.
    #[tokio::test]
    async fn startup_measurement_success_failure_and_no_snap_to_zero() {
        // Failure first (nothing measured yet): proceeds on 0, says why.
        let r = measure_at_startup(
            || async { Err::<i64, String>("query service down".into()) },
            Duration::from_secs(1),
        )
        .await;
        assert_eq!(
            r,
            Startup::Unmeasured {
                last_error: "query service down".into()
            }
        );
        assert_eq!(cluster_offset_for_test(), 0);
        let s = status();
        assert!(!s.measured && s.failed_since_ok == STARTUP_SAMPLES as u64);

        // A hang is bounded by the budget.
        let t = Instant::now();
        let r = measure_at_startup(
            || async {
                tokio::time::sleep(Duration::from_secs(30)).await;
                Ok(1)
            },
            Duration::from_millis(100),
        )
        .await;
        assert!(matches!(r, Startup::Unmeasured { .. }));
        assert!(t.elapsed() < Duration::from_secs(5));

        // Success: the offset is in force before anything else runs, so
        // cluster_now is already corrected at the first tick.
        let before = cluster_now();
        let r = measure_at_startup(|| async { Ok(7_000) }, Duration::from_secs(1)).await;
        assert_eq!(
            r,
            Startup::Measured {
                accepted: STARTUP_SAMPLES,
                offset_ms: 7_000
            }
        );
        let after = cluster_now();
        assert!(
            after - before > 6.9,
            "cluster_now not shifted: {before} -> {after}"
        );
        assert!(status().measured);

        // No valid sample later: stays on the last value, never back to 0.
        record_failure();
        let r = measure_at_startup(
            || async { Err::<i64, String>("down again".into()) },
            Duration::from_secs(1),
        )
        .await;
        assert!(matches!(r, Startup::Unmeasured { .. }));
        assert_eq!(cluster_offset_for_test(), 7_000);
        assert!(status().measured && status().failed_since_ok > 0);
    }

    fn cluster_offset_for_test() -> i64 {
        OFFSET_MS.load(Ordering::Relaxed)
    }

    /// With this host's clock skewed by +/-60 s (the fault-hooks
    /// `clock.offset_ms` skew, which `crate::clock::unix_ms` applies), samples
    /// from a fake source that answers on the true time give an offset that
    /// brings `host + offset` back to the cluster's time.
    #[cfg(feature = "fault-hooks")]
    #[test]
    fn a_skewed_host_clock_is_compensated_by_the_measured_offset() {
        fn true_ms() -> i64 {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_millis() as i64
        }
        for skew in [60_000_i64, -60_000, 0] {
            crate::fault::TEST_SKEW_MS.with(|c| c.set(Some(skew)));
            let mut t = Tracker::new();
            for _ in 0..WINDOW {
                let before = crate::clock::unix_ms();
                let cluster = true_ms(); // the fake query node answers on the true time
                let after = crate::clock::unix_ms();
                let off = offset_from_sample(before, cluster, after).unwrap();
                t.accept(off, Instant::now());
            }
            let off = t.median().unwrap();
            let corrected = crate::clock::unix_ms() + off;
            crate::fault::TEST_SKEW_MS.with(|c| c.set(None));
            assert!(
                (corrected - true_ms()).abs() < 500,
                "skew {skew}: corrected host time is {}ms off",
                corrected - true_ms()
            );
            assert!(
                (off + skew).abs() < 500,
                "offset {off} should undo skew {skew}"
            );
        }
    }
}
