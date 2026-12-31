// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The one place this process reads the wall clock for a decision or a stored
//! time. Every comparison of "my clock" with a time written by another host goes
//! through here, so a test build can skew this process's clock (see
//! `fault::clock_offset_ms`: `<EXTENDDB_FAULT_DIR>/clock.offset_ms`) and a
//! reviewer can find every such read with one grep. A build without the
//! `fault-hooks` feature adds nothing: the offset is a constant 0.
//!
//! Monotonic timing (`Instant`, `tokio::time`) is not here and is never skewed.

use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(feature = "fault-hooks")]
fn skew_ms() -> i64 {
    crate::fault::clock_offset_ms()
}

#[cfg(not(feature = "fault-hooks"))]
#[inline(always)]
const fn skew_ms() -> i64 {
    0
}

/// Milliseconds since the Unix epoch on this process's (possibly skewed) clock.
pub(crate) fn unix_ms() -> i64 {
    let host = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    host.saturating_add(skew_ms())
}

/// [`unix_ms`] as an unsigned count, floored at 0 (a clock skewed before the epoch).
pub(crate) fn unix_ms_u64() -> u64 {
    unix_ms().max(0) as u64
}

/// Seconds since the Unix epoch, fractional, on the same clock.
pub(crate) fn unix_secs() -> f64 {
    unix_ms() as f64 / 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_clock_reads_the_host_time_without_a_skew_file() {
        let host = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let ours = unix_ms();
        assert!((ours - host).abs() < 1_000, "{ours} vs {host}");
        assert!((unix_secs() * 1000.0 - ours as f64).abs() < 1_000.0);
    }

    #[test]
    fn the_unsigned_reading_is_the_signed_one_floored_at_zero() {
        let signed = unix_ms().max(0) as u64;
        let unsigned = unix_ms_u64();
        assert!(unsigned.abs_diff(signed) < 1_000, "{unsigned} vs {signed}");
    }
}
