// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Storage-call deadlines and the connection watchdog (CB-02).
//!
//! The Couchbase Rust SDK can end up in a state where its KV client never
//! reconnects: a connection that the peer closes in the middle of the
//! bootstrap leaves the client builder parked in a wait that has no deadline
//! (`couchbase-core` 1.1.0 and 1.1.2, `op_auth_saslauto`). From then on every
//! KV call waits without end, although the node is healthy again. The SDK's own
//! operation timeouts do not fire in that state, so a client sees a read
//! timeout and no DynamoDB error, and `/health` (served by ExtendDB itself)
//! stays green.
//!
//! This module holds the parts that need no cluster, so they are unit-tested:
//!
//! * the knobs (strict parsing: a bad value is an error that names the knob),
//! * the class of a deadline error (a write's outcome is unknown, a read's is
//!   not), and
//! * [`Watchdog`], the state machine that decides when to rebuild the SDK
//!   connection and when to give up and exit.
//!
//! `conn.rs` applies the deadlines and runs the loop that drives the state
//! machine.

use std::time::Duration;

use extenddb_storage::error::StorageError;

/// The kind of storage call that missed its deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CallKind {
    /// A call that cannot have changed anything (KV get, Query/Scan).
    Read,
    /// A call that may have changed something (KV mutation, a statement run
    /// through `exec`/`rows`, which may be DML or DDL). A deadline here means
    /// the outcome is unknown.
    Write,
}

/// The error for a call that missed its deadline.
///
/// A write maps to `StorageError::Internal`: the variant every SDK failure of a
/// write, including the SDK's own timeouts and `DurabilityAmbiguous`, maps to
/// today. Nothing that matches on `Transient` ("nothing happened, retry")
/// can therefore see this as a clean failure of a write that may have landed.
/// A read maps to `Transient` (a 503 the client may retry).
///
/// The message names no Couchbase text; it is for logs, and the engine shows
/// the client only a generic DynamoDB error.
pub(crate) fn deadline_error(kind: CallKind, what: &str, limit: Duration) -> StorageError {
    match kind {
        CallKind::Read => StorageError::Transient(format!(
            "storage {what} made no progress within {}ms",
            limit.as_millis()
        )),
        CallKind::Write => StorageError::Internal(format!(
            "storage {what} made no progress within {}ms; the outcome is unknown",
            limit.as_millis()
        )),
    }
}

/// How many real KV calls in a row must have hit their deadline, with none answered
/// in between, before the connection counts as wedged (see [`KvLiveness`]).
pub(crate) const WEDGE_MIN_MISSES: u32 = 5;
/// How long that run of misses must have lasted. Longer than a KV deadline (12 s by
/// default) so one burst against a slow moment never qualifies.
pub(crate) const WEDGE_MIN_SILENCE: Duration = Duration::from_secs(30);

/// What the real KV traffic says about the connection, apart from the watchdog's
/// probes. A connection the SDK keeps for a data node that came back can stay stuck
/// while the probe keys (which may use other connections or vBuckets) all answer, so
/// the probes call it healthy and nothing rebuilds it; every real request fails until
/// the process is restarted. A run of deadline misses with no call answered in
/// between, over a stretch of time, is that state. One answered call (even "not found")
/// ends the run, so a hung node that leaves other nodes serving never counts.
#[derive(Debug, Default)]
pub(crate) struct KvLiveness {
    misses: u32,
    first_miss: Option<std::time::Instant>,
}

impl KvLiveness {
    /// An empty record, usable in a `static`.
    pub(crate) const fn new_const() -> Self {
        Self {
            misses: 0,
            first_miss: None,
        }
    }

    /// A KV call got an answer of any kind within its deadline.
    pub(crate) fn answered(&mut self, _now: std::time::Instant) {
        self.reset();
    }

    /// A KV call hit its deadline.
    pub(crate) fn missed(&mut self, now: std::time::Instant) {
        self.misses = self.misses.saturating_add(1);
        self.first_miss.get_or_insert(now);
    }

    /// Whether the run of misses is long and many enough to be a wedge at `now`.
    pub(crate) fn wedged(&self, now: std::time::Instant) -> bool {
        self.misses >= WEDGE_MIN_MISSES
            && self
                .first_miss
                .is_some_and(|f| now.saturating_duration_since(f) >= WEDGE_MIN_SILENCE)
    }

    /// Forget the run (a rebuilt connection starts clean).
    pub(crate) fn reset(&mut self) {
        self.misses = 0;
        self.first_miss = None;
    }
}

/// What a KV mutation's error says about whether the write may still apply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteOutcome {
    /// The server refused the write, or it never left this process: it did not
    /// and will not apply.
    NotApplied,
    /// The write may have been applied, or may still be applied, though the
    /// client got no answer or an ambiguous one.
    Unknown,
}

/// The outcome of a failed KV mutation, from the SDK's error kind.
///
/// Only kinds that PROVE the write was not applied are `NotApplied`: the server
/// answered with a refusal (CAS mismatch, key exists or missing, locked, too
/// large, a durability level it cannot give, "retry later"), or the SDK refused
/// it locally before sending (bad argument, encoding, cluster dropped).
/// Everything else is `Unknown`, including `DurabilityAmbiguous`,
/// `ServerTimeout`, `RequestCanceled`, `InternalServerFailure` and
/// `OtherFailure` (which is where this SDK reports its own timeouts, a closed
/// or lost connection and a cancelled dispatch: the request may have been
/// sent). `ErrorKind` is `#[non_exhaustive]`, so a kind added later is
/// `Unknown` until someone classifies it: the safe direction.
pub(crate) fn write_outcome(kind: &couchbase::error::ErrorKind) -> WriteOutcome {
    use couchbase::error::ErrorKind as K;
    match kind {
        K::CasMismatch
        | K::DocumentExists
        | K::DocumentNotFound
        | K::DocumentLocked
        | K::ValueTooLarge
        | K::ValueTooDeep
        | K::TemporaryFailure
        | K::DurabilityImpossible
        | K::DurabilityLevelNotAvailable
        | K::DurabilityWriteInProgress
        | K::DurableWriteRecommitInProgress
        | K::InvalidArgument(_)
        | K::EncodingFailure(_)
        | K::AuthenticationFailure
        | K::BucketNotFound
        | K::ScopeNotFound
        | K::CollectionNotFound
        | K::RateLimitedFailure
        | K::QuotaLimitedFailure
        | K::UnsupportedOperation
        | K::FeatureNotAvailable(_)
        | K::ServiceNotAvailable(_)
        | K::ClusterDropped => WriteOutcome::NotApplied,
        _ => WriteOutcome::Unknown,
    }
}

/// Longest a nudged probe ([`next_probe_wait`]) is held back after the last one:
/// a burst of overruns must not turn the watchdog into a probe flood.
pub(crate) const NUDGE_MIN_SPACING: Duration = Duration::from_secs(2);

/// How long the watchdog waits before its next probe. Normally the rest of
/// `interval`; when a KV call has just overrun its deadline (`nudged`), probe
/// sooner, but not sooner than [`NUDGE_MIN_SPACING`] after the last probe.
/// A nudge only moves a probe earlier: whether it failed is the probe's own
/// result, so an overrun alone never counts as a failure.
pub(crate) fn next_probe_wait(since_last: Duration, interval: Duration, nudged: bool) -> Duration {
    let target = if nudged {
        NUDGE_MIN_SPACING.min(interval)
    } else {
        interval
    };
    target.saturating_sub(since_last)
}

/// Parse a duration knob: a number of seconds, or a number with an `ms`, `s` or
/// `m` suffix. Unlike the older timeout knobs this refuses garbage, zero and
/// out-of-range values with an error that names the knob, so a typo stops
/// startup instead of silently running at a default.
pub(crate) fn strict_duration(
    name: &str,
    raw: Option<&str>,
    default: Duration,
    min: Duration,
    max: Duration,
) -> Result<Duration, String> {
    let Some(v) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(default);
    };
    let (num, unit_ms) = if let Some(n) = v.strip_suffix("ms") {
        (n, 1u64)
    } else if let Some(n) = v.strip_suffix('s') {
        (n, 1_000)
    } else if let Some(n) = v.strip_suffix('m') {
        (n, 60_000)
    } else {
        (v, 1_000)
    };
    let d = num
        .trim()
        .parse::<u64>()
        .ok()
        .filter(|n| *n > 0)
        .map(|n| Duration::from_millis(n.saturating_mul(unit_ms)))
        .ok_or_else(|| {
            format!("{name}='{v}' is not a positive duration (seconds, or a number with ms/s/m)")
        })?;
    if d < min || d > max {
        return Err(format!(
            "{name}='{v}' is outside {}ms to {}ms",
            min.as_millis(),
            max.as_millis()
        ));
    }
    Ok(d)
}

/// Parse a count knob in `min..=max`; an error names the knob.
pub(crate) fn strict_count(
    name: &str,
    raw: Option<&str>,
    default: u32,
    min: u32,
    max: u32,
) -> Result<u32, String> {
    let Some(v) = raw.map(str::trim).filter(|v| !v.is_empty()) else {
        return Ok(default);
    };
    match v.parse::<u32>() {
        Ok(n) if (min..=max).contains(&n) => Ok(n),
        _ => Err(format!(
            "{name}='{v}' is not an integer from {min} to {max}"
        )),
    }
}

/// Largest `EXTENDDB_KV_DEADLINE`. A plain write's lease is `19 s + 4 x` the
/// deadline (`engine::plain_lease_ttl_for`), so 60 s is a 259 s lease (under
/// 5 min); the old 10 min limit would have been a 40 min one, which a crashed
/// writer would hold its item for.
pub(crate) const KV_DEADLINE_MAX: Duration = Duration::from_secs(60);

/// Deadlines, watchdog and exit settings. All come from `EXTENDDB_*` knobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Resilience {
    /// `EXTENDDB_KV_DEADLINE`: the longest any one KV call may take. Default
    /// 12 s: the SDK's durable-write timeout (10 s) plus 2 s, so the SDK's own
    /// timeout (2.5 s plain, 10 s durable) always answers first when it works.
    pub kv_deadline: Duration,
    /// `EXTENDDB_QUERY_DEADLINE_MARGIN`: added to the statement's server-side
    /// timeout (`EXTENDDB_QUERY_TIMEOUT`, 75 s by default, or the per-call
    /// timeout of a heavy scan) to give the deadline of a query-service call.
    /// The query service cancels a statement at the server timeout, so a valid
    /// long statement is never cut off before that.
    pub query_margin: Duration,
    /// `EXTENDDB_WATCHDOG_DISABLED`: no watchdog (and no rebuild, no exit).
    pub watchdog_enabled: bool,
    /// `EXTENDDB_WATCHDOG_INTERVAL`: time between probes. Default 5 s.
    pub probe_interval: Duration,
    /// `EXTENDDB_WATCHDOG_PROBE_DEADLINE`: deadline of one probe. Default 5 s.
    pub probe_deadline: Duration,
    /// `EXTENDDB_WATCHDOG_FAILURES`: consecutive failed probes before the first
    /// rebuild. Default 3.
    pub fail_threshold: u32,
    /// `EXTENDDB_WATCHDOG_BACKOFF_BASE` and `_MAX`: the wait after the first
    /// failed rebuild (2 s) and its cap (60 s); it doubles per failure.
    pub backoff_base: Duration,
    pub backoff_max: Duration,
    /// `EXTENDDB_STORAGE_EXIT_AFTER`: opt in (unset = off). Exit the process
    /// (non-zero) once storage has been unreachable this long and the rebuilds
    /// have not restored it, so an orchestrator restarts the process.
    pub exit_after: Option<Duration>,
}

const S: fn(u64) -> Duration = Duration::from_secs;

impl Default for Resilience {
    fn default() -> Self {
        Resilience {
            kv_deadline: S(12),
            query_margin: S(15),
            watchdog_enabled: true,
            probe_interval: S(5),
            probe_deadline: S(5),
            fail_threshold: 3,
            backoff_base: S(2),
            backoff_max: S(60),
            exit_after: None,
        }
    }
}

impl Resilience {
    /// Read every knob through `get`; the second value is the list of bad ones
    /// (each names its knob), so callers report all of them at once.
    pub(crate) fn from_getter(get: &dyn Fn(&str) -> Option<String>) -> (Self, Vec<String>) {
        let d = Resilience::default();
        let mut errs = Vec::new();
        let mut dur = |name: &str, default: Duration, min: Duration, max: Duration| {
            strict_duration(name, get(name).as_deref(), default, min, max).unwrap_or_else(|e| {
                errs.push(e);
                default
            })
        };
        let ms = Duration::from_millis;
        let kv_deadline = dur("EXTENDDB_KV_DEADLINE", d.kv_deadline, S(1), KV_DEADLINE_MAX);
        let query_margin = dur(
            "EXTENDDB_QUERY_DEADLINE_MARGIN",
            d.query_margin,
            S(1),
            S(600),
        );
        let probe_interval = dur("EXTENDDB_WATCHDOG_INTERVAL", d.probe_interval, S(1), S(300));
        let probe_deadline = dur(
            "EXTENDDB_WATCHDOG_PROBE_DEADLINE",
            d.probe_deadline,
            ms(500),
            S(120),
        );
        let backoff_base = dur(
            "EXTENDDB_WATCHDOG_BACKOFF_BASE",
            d.backoff_base,
            ms(100),
            S(300),
        );
        let backoff_max = dur(
            "EXTENDDB_WATCHDOG_BACKOFF_MAX",
            d.backoff_max,
            ms(100),
            S(3600),
        );
        // Opt in: unset or empty means off, so there is no default to fall back to.
        let exit_after = match get("EXTENDDB_STORAGE_EXIT_AFTER")
            .as_deref()
            .map(str::trim)
            .filter(|v| !v.is_empty())
        {
            None => None,
            Some(v) => match strict_duration(
                "EXTENDDB_STORAGE_EXIT_AFTER",
                Some(v),
                S(60),
                S(10),
                S(86_400),
            ) {
                Ok(t) => Some(t),
                Err(e) => {
                    errs.push(e);
                    None
                }
            },
        };
        let fail_threshold = strict_count(
            "EXTENDDB_WATCHDOG_FAILURES",
            get("EXTENDDB_WATCHDOG_FAILURES").as_deref(),
            d.fail_threshold,
            1,
            100,
        )
        .unwrap_or_else(|e| {
            errs.push(e);
            d.fail_threshold
        });
        let watchdog_enabled = match crate::conn::env_flag_from(
            "EXTENDDB_WATCHDOG_DISABLED",
            get("EXTENDDB_WATCHDOG_DISABLED").as_deref(),
        ) {
            Ok(off) => !off,
            Err(e) => {
                errs.push(e);
                true
            }
        };
        if backoff_max < backoff_base {
            errs.push(
                "EXTENDDB_WATCHDOG_BACKOFF_MAX is below EXTENDDB_WATCHDOG_BACKOFF_BASE".to_string(),
            );
        }
        (
            Resilience {
                kv_deadline,
                query_margin,
                watchdog_enabled,
                probe_interval,
                probe_deadline,
                fail_threshold,
                backoff_base,
                backoff_max,
                exit_after,
            },
            errs,
        )
    }

    /// The KV deadline to apply now. While the watchdog's KV probe is failing
    /// (`suspect`), storage is known to be in trouble, and a request that makes
    /// several KV calls in a row must still end with a DynamoDB error before a
    /// client's own read timeout, so the deadline drops to the probe deadline.
    /// It returns to `kv_deadline` as soon as a probe answers.
    pub(crate) fn effective_kv_deadline(&self, suspect: bool) -> Duration {
        if suspect {
            self.kv_deadline.min(self.probe_deadline)
        } else {
            self.kv_deadline
        }
    }

    /// Wait after `failed` consecutive failed rebuilds (`failed >= 1`):
    /// `base * 2^(failed-1)`, capped at `backoff_max`.
    pub(crate) fn backoff(&self, failed: u32) -> Duration {
        let shift = failed.saturating_sub(1).min(20);
        self.backoff_base
            .saturating_mul(1u32 << shift)
            .min(self.backoff_max)
    }
}

/// What the watchdog loop should do after a probe.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Decision {
    /// Storage answered.
    Healthy,
    /// A probe failed; `n` in a row so far, below the rebuild threshold.
    Failing(u32),
    /// Rebuild the SDK connection now.
    Rebuild,
    /// Enough probes failed, but the last rebuild failed too: wait until `at`.
    Backoff { at: Duration },
    /// KV has been down for the opt-in exit time, and rebuilds have not
    /// restored it: exit the process.
    Exit,
}

/// Failure counting, rebuild backoff and the exit clock. Time is passed in
/// (monotonic time since the watchdog started), so the machine is pure.
#[derive(Debug)]
pub(crate) struct Watchdog {
    cfg: Resilience,
    failures: u32,
    rebuild_failures: u32,
    next_rebuild_at: Duration,
    /// When KV started failing; the exit clock. Query failures do not set it.
    kv_down_since: Option<Duration>,
}

impl Watchdog {
    pub(crate) fn new(cfg: Resilience) -> Self {
        Watchdog {
            cfg,
            failures: 0,
            rebuild_failures: 0,
            next_rebuild_at: Duration::ZERO,
            kv_down_since: None,
        }
    }

    /// Consecutive failed probes.
    #[cfg(test)]
    pub(crate) fn failures(&self) -> u32 {
        self.failures
    }

    /// Failed rebuilds since storage last answered.
    pub(crate) fn rebuild_failures(&self) -> u32 {
        self.rebuild_failures
    }

    /// Record one probe made at `now` whose KV and query halves failed or
    /// held together (`ok`). Only the tests use it; the loop calls
    /// [`Watchdog::probe_split`].
    #[cfg(test)]
    pub(crate) fn probe(&mut self, now: Duration, ok: bool) -> Decision {
        self.probe_split(now, ok, ok)
    }

    /// Record one probe made at `now`. `ok` is the whole probe (KV and query):
    /// it drives the failure count and the rebuilds. `kv_ok` is its KV half
    /// alone: it drives the exit clock. A process that restarts cannot repair
    /// a query service that is down while KV answers, so the exit follows KV.
    pub(crate) fn probe_split(&mut self, now: Duration, ok: bool, kv_ok: bool) -> Decision {
        if kv_ok {
            self.kv_down_since = None;
        }
        if ok {
            self.failures = 0;
            self.rebuild_failures = 0;
            self.next_rebuild_at = Duration::ZERO;
            return Decision::Healthy;
        }
        self.failures = self.failures.saturating_add(1);
        if !kv_ok {
            let since = *self.kv_down_since.get_or_insert(now);
            if let Some(limit) = self.cfg.exit_after {
                // Only once at least one rebuild has been tried and failed: the
                // exit is the last resort, not the first reaction.
                if self.rebuild_failures > 0 && now.saturating_sub(since) >= limit {
                    return Decision::Exit;
                }
            }
        }
        if self.failures < self.cfg.fail_threshold {
            return Decision::Failing(self.failures);
        }
        if now < self.next_rebuild_at {
            return Decision::Backoff {
                at: self.next_rebuild_at,
            };
        }
        Decision::Rebuild
    }

    /// Record the outcome of the rebuild the last [`Decision::Rebuild`] asked
    /// for, finished at `now`. A good rebuild resets everything (the new
    /// connection was verified before it was swapped in); a bad one schedules
    /// the next try after an exponentially growing wait.
    pub(crate) fn rebuilt(&mut self, now: Duration, ok: bool) {
        if ok {
            self.failures = 0;
            self.rebuild_failures = 0;
            self.next_rebuild_at = Duration::ZERO;
            self.kv_down_since = None;
        } else {
            self.rebuild_failures = self.rebuild_failures.saturating_add(1);
            self.next_rebuild_at = now + self.cfg.backoff(self.rebuild_failures);
        }
    }
}

#[cfg(test)]
mod tests {
    use couchbase::error::ErrorKind as K;

    #[test]
    fn a_write_that_may_have_landed_is_an_unknown_outcome() {
        for k in [
            K::DurabilityAmbiguous,
            K::ServerTimeout,
            K::RequestCanceled,
            K::InternalServerFailure,
            K::OtherFailure("timed out".into()),
            K::OtherFailure("connection closed".into()),
        ] {
            assert_eq!(write_outcome(&k), WriteOutcome::Unknown, "{k:?}");
        }
    }

    #[test]
    fn a_write_the_server_refused_is_not_applied() {
        for k in [
            K::CasMismatch,
            K::DocumentExists,
            K::DocumentNotFound,
            K::DocumentLocked,
            K::ValueTooLarge,
            K::TemporaryFailure,
            K::DurabilityImpossible,
            K::DurabilityWriteInProgress,
            K::ClusterDropped,
            K::EncodingFailure("x".into()),
        ] {
            assert_eq!(write_outcome(&k), WriteOutcome::NotApplied, "{k:?}");
        }
    }

    #[test]
    fn a_nudged_probe_comes_early_but_not_in_a_burst() {
        let s = Duration::from_secs;
        // Not nudged: the rest of the interval.
        assert_eq!(next_probe_wait(s(1), s(5), false), s(4));
        // Nudged right after a probe: held to the minimum spacing.
        assert_eq!(next_probe_wait(s(0), s(5), true), NUDGE_MIN_SPACING);
        // Nudged long after the last probe: at once.
        assert_eq!(next_probe_wait(s(4), s(5), true), Duration::ZERO);
        // Never later than the plain interval allows.
        assert_eq!(next_probe_wait(s(0), s(1), true), s(1));
    }

    use super::*;
    use std::collections::HashMap;

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn from_env(pairs: &[(&str, &str)]) -> (Resilience, Vec<String>) {
        let env: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();
        Resilience::from_getter(&move |n| env.get(n).cloned())
    }

    #[test]
    fn a_write_deadline_is_ambiguous_and_a_read_deadline_is_transient() {
        // A write: the variant the SDK's own timeout maps to today (Internal),
        // never Transient, which callers read as "nothing happened, retry".
        let w = deadline_error(CallKind::Write, "upsert", secs(12));
        assert!(matches!(&w, StorageError::Internal(m) if m.contains("outcome is unknown")));
        assert!(!matches!(w, StorageError::Transient(_)));
        let r = deadline_error(CallKind::Read, "get", secs(12));
        assert!(matches!(&r, StorageError::Transient(m) if m.contains("12000ms")));
        // No Couchbase wording in either message.
        for e in [w, r] {
            let m = e.to_string().to_lowercase();
            assert!(!m.contains("couchbase") && !m.contains("n1ql"), "{m}");
        }
    }

    #[test]
    fn knobs_default_when_unset_and_accept_valid_values() {
        let (r, errs) = from_env(&[]);
        assert!(errs.is_empty(), "{errs:?}");
        assert_eq!(r, Resilience::default());
        assert_eq!(r.kv_deadline, secs(12));
        assert_eq!(r.exit_after, None);
        let (r, errs) = from_env(&[
            ("EXTENDDB_KV_DEADLINE", "8"),
            ("EXTENDDB_QUERY_DEADLINE_MARGIN", "30s"),
            ("EXTENDDB_WATCHDOG_INTERVAL", "2s"),
            ("EXTENDDB_WATCHDOG_PROBE_DEADLINE", "1500ms"),
            ("EXTENDDB_WATCHDOG_FAILURES", "5"),
            ("EXTENDDB_WATCHDOG_BACKOFF_BASE", "1s"),
            ("EXTENDDB_WATCHDOG_BACKOFF_MAX", "2m"),
            ("EXTENDDB_STORAGE_EXIT_AFTER", "5m"),
            ("EXTENDDB_WATCHDOG_DISABLED", "no"),
        ]);
        assert!(errs.is_empty(), "{errs:?}");
        assert_eq!(r.kv_deadline, secs(8));
        assert_eq!(r.query_margin, secs(30));
        assert_eq!(r.probe_interval, secs(2));
        assert_eq!(r.probe_deadline, Duration::from_millis(1500));
        assert_eq!(r.fail_threshold, 5);
        assert_eq!(r.backoff_max, secs(120));
        assert_eq!(r.exit_after, Some(secs(300)));
        assert!(r.watchdog_enabled);
        let (r, _) = from_env(&[("EXTENDDB_WATCHDOG_DISABLED", "1")]);
        assert!(!r.watchdog_enabled);
    }

    #[test]
    fn the_kv_deadline_may_not_make_a_plain_lease_longer_than_five_minutes() {
        let (r, errs) = from_env(&[("EXTENDDB_KV_DEADLINE", "60s")]);
        assert!(errs.is_empty(), "{errs:?}");
        assert_eq!(r.kv_deadline, KV_DEADLINE_MAX);
        // 10 s CAS loop + 2 x 60 s body + 2 x 60 s mark + 9 s of margins.
        assert!(
            Duration::from_secs(19) + KV_DEADLINE_MAX * 4 <= Duration::from_secs(300),
            "a plain lease at the largest deadline stays under 5 min"
        );
    }

    #[test]
    fn knobs_refuse_garbage_and_name_the_knob() {
        for (name, bad) in [
            ("EXTENDDB_KV_DEADLINE", "soon"),
            ("EXTENDDB_KV_DEADLINE", "0"),
            ("EXTENDDB_KV_DEADLINE", "-3"),
            ("EXTENDDB_KV_DEADLINE", "99h"),
            ("EXTENDDB_KV_DEADLINE", "61"),
            ("EXTENDDB_KV_DEADLINE", "10m"),
            ("EXTENDDB_QUERY_DEADLINE_MARGIN", "1.5"),
            ("EXTENDDB_WATCHDOG_INTERVAL", "never"),
            ("EXTENDDB_WATCHDOG_PROBE_DEADLINE", "100ms"),
            ("EXTENDDB_WATCHDOG_FAILURES", "0"),
            ("EXTENDDB_WATCHDOG_FAILURES", "three"),
            ("EXTENDDB_WATCHDOG_BACKOFF_BASE", "x"),
            ("EXTENDDB_STORAGE_EXIT_AFTER", "5"),
            ("EXTENDDB_STORAGE_EXIT_AFTER", "later"),
            ("EXTENDDB_WATCHDOG_DISABLED", "maybe"),
        ] {
            let (_, errs) = from_env(&[(name, bad)]);
            assert_eq!(errs.len(), 1, "{name}={bad}: {errs:?}");
            assert!(errs[0].contains(name), "{name}={bad}: {errs:?}");
        }
        // Every bad knob is reported, not only the first.
        let (_, errs) = from_env(&[
            ("EXTENDDB_KV_DEADLINE", "soon"),
            ("EXTENDDB_WATCHDOG_FAILURES", "none"),
        ]);
        assert_eq!(errs.len(), 2);
        // A cap below the base is refused.
        let (_, errs) = from_env(&[
            ("EXTENDDB_WATCHDOG_BACKOFF_BASE", "30s"),
            ("EXTENDDB_WATCHDOG_BACKOFF_MAX", "10s"),
        ]);
        assert!(errs.iter().any(|e| e.contains("BACKOFF_MAX")), "{errs:?}");
    }

    #[test]
    fn the_kv_deadline_shortens_only_while_probes_fail() {
        let r = Resilience::default(); // kv 12 s, probe 5 s
        assert_eq!(r.effective_kv_deadline(false), secs(12));
        assert_eq!(r.effective_kv_deadline(true), secs(5));
        // Never longer than the configured deadline.
        let short = Resilience {
            kv_deadline: secs(3),
            ..r
        };
        assert_eq!(short.effective_kv_deadline(true), secs(3));
    }

    #[test]
    fn backoff_doubles_and_is_capped() {
        let r = Resilience::default(); // base 2 s, cap 60 s
        let got: Vec<u64> = (1..=8).map(|n| r.backoff(n).as_secs()).collect();
        assert_eq!(got, [2, 4, 8, 16, 32, 60, 60, 60]);
        assert_eq!(r.backoff(500), secs(60), "no overflow at large counts");
    }

    fn cfg() -> Resilience {
        Resilience {
            fail_threshold: 3,
            backoff_base: secs(2),
            backoff_max: secs(60),
            exit_after: None,
            ..Resilience::default()
        }
    }

    #[test]
    fn rebuild_only_after_the_threshold_of_consecutive_failures() {
        let mut w = Watchdog::new(cfg());
        assert_eq!(w.probe(secs(0), false), Decision::Failing(1));
        assert_eq!(w.probe(secs(5), false), Decision::Failing(2));
        assert_eq!(w.probe(secs(10), false), Decision::Rebuild);
        // One answer resets the count: failures must be consecutive.
        let mut w = Watchdog::new(cfg());
        w.probe(secs(0), false);
        w.probe(secs(5), false);
        assert_eq!(w.probe(secs(10), true), Decision::Healthy);
        assert_eq!(w.failures(), 0);
        assert_eq!(w.probe(secs(15), false), Decision::Failing(1));
        assert_eq!(w.probe(secs(20), false), Decision::Failing(2));
    }

    #[test]
    fn failed_rebuilds_back_off_exponentially_and_success_resets() {
        let mut w = Watchdog::new(cfg());
        for t in [0, 5] {
            w.probe(secs(t), false);
        }
        assert_eq!(w.probe(secs(10), false), Decision::Rebuild);
        w.rebuilt(secs(12), false); // next try at 14
        assert_eq!(w.rebuild_failures(), 1);
        assert_eq!(w.probe(secs(13), false), Decision::Backoff { at: secs(14) });
        assert_eq!(w.probe(secs(15), false), Decision::Rebuild);
        w.rebuilt(secs(16), false); // 4 s: next at 20
        assert_eq!(w.probe(secs(18), false), Decision::Backoff { at: secs(20) });
        assert_eq!(w.probe(secs(20), false), Decision::Rebuild);
        w.rebuilt(secs(21), false); // 8 s: next at 29
        assert_eq!(w.probe(secs(25), false), Decision::Backoff { at: secs(29) });
        // A good rebuild resets the count and the schedule.
        assert_eq!(w.probe(secs(29), false), Decision::Rebuild);
        w.rebuilt(secs(30), true);
        assert_eq!((w.failures(), w.rebuild_failures()), (0, 0));
        assert_eq!(w.probe(secs(31), false), Decision::Failing(1));
        // And a good probe after failed rebuilds (the node came back) does too.
        let mut w = Watchdog::new(cfg());
        for t in [0, 5, 10] {
            w.probe(secs(t), false);
        }
        w.rebuilt(secs(11), false);
        assert_eq!(w.probe(secs(30), true), Decision::Healthy);
        assert_eq!(w.rebuild_failures(), 0);
        for t in [35, 40] {
            w.probe(secs(t), false);
        }
        assert_eq!(
            w.probe(secs(45), false),
            Decision::Rebuild,
            "no stale backoff"
        );
    }

    #[test]
    fn a_query_only_outage_rebuilds_but_never_exits() {
        let on = Resilience {
            exit_after: Some(secs(60)),
            ..cfg()
        };
        let mut w = Watchdog::new(on);
        // KV answers (kv_ok), the query half fails throughout.
        assert_eq!(w.probe_split(secs(0), false, true), Decision::Failing(1));
        w.probe_split(secs(5), false, true);
        assert_eq!(w.probe_split(secs(10), false, true), Decision::Rebuild);
        w.rebuilt(secs(12), false);
        for t in [60, 120, 100_000] {
            assert_ne!(w.probe_split(secs(t), false, true), Decision::Exit);
        }
    }

    #[test]
    fn the_exit_clock_starts_when_kv_fails_and_resets_when_kv_answers() {
        let on = Resilience {
            exit_after: Some(secs(60)),
            ..cfg()
        };
        let mut w = Watchdog::new(on);
        // Query down from 0; a failed rebuild; KV goes down only at 100.
        w.probe_split(secs(0), false, true);
        w.probe_split(secs(5), false, true);
        w.probe_split(secs(10), false, true);
        w.rebuilt(secs(12), false);
        assert_ne!(w.probe_split(secs(100), false, false), Decision::Exit);
        assert_ne!(w.probe_split(secs(159), false, false), Decision::Exit);
        assert_eq!(w.probe_split(secs(160), false, false), Decision::Exit);
        // KV answering again (query still down) restarts that clock.
        let mut w = Watchdog::new(on);
        w.probe_split(secs(0), false, false);
        w.rebuilt(secs(1), false);
        w.probe_split(secs(50), false, true);
        assert_ne!(w.probe_split(secs(70), false, false), Decision::Exit);
        assert_eq!(w.probe_split(secs(130), false, false), Decision::Exit);
    }

    #[test]
    fn exit_is_opt_in_and_needs_a_failed_rebuild_and_the_full_time() {
        // Off: never exits however long storage is down.
        let mut w = Watchdog::new(cfg());
        w.probe(secs(0), false);
        w.rebuilt(secs(1), false);
        assert_ne!(w.probe(secs(100_000), false), Decision::Exit);

        let on = Resilience {
            exit_after: Some(secs(60)),
            ..cfg()
        };
        let mut w = Watchdog::new(on);
        assert_eq!(w.probe(secs(0), false), Decision::Failing(1));
        w.probe(secs(5), false);
        assert_eq!(w.probe(secs(10), false), Decision::Rebuild);
        // The time has not passed yet.
        w.rebuilt(secs(12), false);
        assert_ne!(w.probe(secs(59), false), Decision::Exit);
        // Down since 0; at 60 with a failed rebuild: exit.
        assert_eq!(w.probe(secs(60), false), Decision::Exit);

        // No failed rebuild yet (still below the threshold): no exit even
        // when the time has passed (a very slow probe cadence).
        let on = Resilience {
            exit_after: Some(secs(10)),
            fail_threshold: 5,
            ..cfg()
        };
        let mut w = Watchdog::new(on);
        w.probe(secs(0), false);
        assert_eq!(w.probe(secs(30), false), Decision::Failing(2));

        // A recovery restarts the clock.
        let on = Resilience {
            exit_after: Some(secs(60)),
            ..cfg()
        };
        let mut w = Watchdog::new(on);
        w.probe(secs(0), false);
        w.rebuilt(secs(1), false);
        assert_eq!(w.probe(secs(50), true), Decision::Healthy);
        w.probe(secs(55), false);
        w.rebuilt(secs(56), false);
        assert_ne!(w.probe(secs(70), false), Decision::Exit);
        assert_eq!(w.probe(secs(115), false), Decision::Exit);
    }
}

#[cfg(test)]
mod kv_liveness_tests {
    use super::{KvLiveness, WEDGE_MIN_MISSES, WEDGE_MIN_SILENCE};
    use std::time::{Duration, Instant};

    fn misses(l: &mut KvLiveness, start: Instant, n: u32, every: Duration) {
        for i in 0..n {
            l.missed(start + every * i);
        }
    }

    /// A gateway whose real KV calls all hit their deadline for a while, with no call
    /// answered in between, is wedged even when the watchdog's own probe keys answer
    /// (a connection the SDK keeps for a node that came back stuck; the probes use other
    /// connections or keys). Independent review v3: down 16 minutes, health reported fine.
    #[test]
    fn many_deadline_misses_with_no_answer_for_a_while_is_a_wedge() {
        let t0 = Instant::now();
        let mut l = KvLiveness::default();
        misses(
            &mut l,
            t0,
            WEDGE_MIN_MISSES,
            WEDGE_MIN_SILENCE / WEDGE_MIN_MISSES,
        );
        let end = t0 + WEDGE_MIN_SILENCE;
        assert!(l.wedged(end), "{l:?}");
    }

    #[test]
    fn one_answered_call_ends_the_run() {
        let t0 = Instant::now();
        let mut l = KvLiveness::default();
        misses(&mut l, t0, WEDGE_MIN_MISSES * 2, Duration::from_secs(10));
        assert!(l.wedged(t0 + Duration::from_secs(100)));
        l.answered(t0 + Duration::from_secs(101));
        assert!(!l.wedged(t0 + Duration::from_secs(500)));
    }

    /// One hung node: the other nodes' keys keep answering, so the run never builds up.
    #[test]
    fn a_partly_working_cluster_is_never_a_wedge() {
        let t0 = Instant::now();
        let mut l = KvLiveness::default();
        for i in 0..100u32 {
            let at = t0 + Duration::from_secs(u64::from(i));
            if i % 3 == 0 {
                l.answered(at);
            } else {
                l.missed(at);
            }
        }
        assert!(!l.wedged(t0 + Duration::from_secs(200)));
    }

    #[test]
    fn a_short_burst_or_a_few_misses_are_not_a_wedge() {
        let t0 = Instant::now();
        let mut burst = KvLiveness::default();
        misses(
            &mut burst,
            t0,
            WEDGE_MIN_MISSES * 3,
            Duration::from_millis(100),
        );
        assert!(
            !burst.wedged(t0 + Duration::from_secs(3)),
            "a burst, not a silence"
        );
        let mut few = KvLiveness::default();
        misses(&mut few, t0, WEDGE_MIN_MISSES - 1, Duration::from_secs(60));
        assert!(!few.wedged(t0 + Duration::from_secs(600)));
    }

    #[test]
    fn a_reset_forgets_the_run() {
        let t0 = Instant::now();
        let mut l = KvLiveness::default();
        misses(&mut l, t0, WEDGE_MIN_MISSES * 2, Duration::from_secs(10));
        l.reset();
        assert!(!l.wedged(t0 + Duration::from_secs(1000)));
    }
}
