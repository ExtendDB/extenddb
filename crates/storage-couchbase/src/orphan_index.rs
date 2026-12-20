// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! CB-83: the pure decisions of the orphan-GSI-index janitor.
//!
//! An UpdateTable that deletes a GSI writes the catalog first and drops the
//! Couchbase index (`idx_<tid>_g<8 hex>` and its `_desc` twin) after. A crash
//! between the two leaves the index behind: it counts against the index limit
//! and nothing else removes it until the table is deleted. The janitor finds
//! such an index and finishes the drop. It must never drop an index that is not
//! this backend's, or one a catalog row still lists (a CREATING GSI included),
//! or one a concurrent UpdateTable has built and not yet listed; the last is
//! what the grace period is for.
//!
//! No Couchbase access here: the engine reads the names and the catalog and
//! acts on the answer.

use std::collections::HashMap;
use std::time::Duration;

/// How long an unlisted GSI index must have been seen, pass after pass, before
/// it is dropped. An UpdateTable builds the index (deferred) a moment before its
/// catalog write lists it; this is far longer than that.
pub(crate) const DEFAULT_ORPHAN_GRACE: Duration = Duration::from_secs(600);

/// `EXTENDDB_ORPHAN_INDEX_GRACE_SECS`: unset, invalid or `0` gives the default (a
/// drop at first sight would race an UpdateTable that is building the index).
pub(crate) fn parse_orphan_grace(raw: Option<&str>) -> Duration {
    match raw.map(str::trim).and_then(|v| v.parse::<u64>().ok()) {
        Some(secs) if secs >= 1 => Duration::from_secs(secs),
        _ => DEFAULT_ORPHAN_GRACE,
    }
}

/// The names (of `index_names`, one table's indexes on its items keyspace) the
/// janitor may drop: the ascending GSI index `idx_<tid>_g<8 hex>` that no
/// listed GSI of the table owns, and its `_desc` twin. `listed` are the
/// ascending index names of every GSI the table's catalog row lists, whatever
/// its status. `scope`/`coll` is the keyspace and `recorded` the placements in
/// the catalog, as [`crate::bootstrap::is_our_index`] takes them.
pub(crate) fn orphan_gsi_indexes(
    index_names: &[String],
    tid: &str,
    listed: &[String],
    scope: &str,
    coll: &str,
    recorded: &[(String, String)],
) -> Vec<String> {
    let prefix = format!("idx_{tid}_g");
    index_names
        .iter()
        .filter(|name| {
            let base = name.strip_suffix("_desc").unwrap_or(name);
            is_gsi_slot(base.strip_prefix(prefix.as_str()))
                && crate::bootstrap::is_our_index(name, scope, coll, recorded)
                && !listed.iter().any(|l| l == base)
        })
        .cloned()
        .collect()
}

/// `g<8 hex>` less its `g`: the slot a GSI's name hashes to
/// (`stable_index_id("g", ..)`), exactly eight lower-case hex digits.
fn is_gsi_slot(slot: Option<&str>) -> bool {
    slot.is_some_and(|s| {
        s.len() == 8
            && s.bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

/// What the janitor has seen: the first time (epoch seconds) each candidate was
/// seen unlisted. In memory only: a restart or a change of leader starts the
/// grace again, which is the safe direction.
/// Two reconcile ticks of 30 s: how late a pass may be beyond one grace before the
/// earlier sightings are dropped.
const PASS_GAP_SLACK_SECS: f64 = 60.0;

#[derive(Debug, Default)]
pub(crate) struct OrphanSeen {
    first_seen: HashMap<String, f64>,
    /// When the last pass called [`Self::due`].
    last_pass: Option<f64>,
}

impl OrphanSeen {
    /// Record this pass's `candidates` (a unique key each: keyspace and name)
    /// and return those seen unlisted for `grace` or longer. A key that is not a
    /// candidate any more (listed after all, or gone) is forgotten, so a later
    /// orphan under the same name starts its grace from zero.
    pub(crate) fn due(&mut self, candidates: &[String], now: f64, grace: Duration) -> Vec<String> {
        // A pass later than one grace plus two worker ticks after the previous one (lost
        // lease, a scan that kept failing) cannot vouch for what it saw before the
        // gap: start over. The slack keeps a small grace working: passes come every
        // half grace, rounded up to a worker tick.
        if self
            .last_pass
            .is_some_and(|last| now - last > grace.as_secs_f64() + PASS_GAP_SLACK_SECS)
        {
            self.first_seen.clear();
        }
        self.last_pass = Some(now);
        self.first_seen.retain(|k, _| candidates.contains(k));
        let mut due = Vec::new();
        for k in candidates {
            let first = *self.first_seen.entry(k.clone()).or_insert(now);
            if now - first >= grace.as_secs_f64() && !due.contains(k) {
                due.push(k.clone());
            }
        }
        due
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TID: &str = "0123456789abcdef0123456789abcdef";
    const OTHER: &str = "fedcba9876543210fedcba9876543210";

    fn names(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    fn gsi(slot: &str) -> String {
        format!("idx_{TID}_g{slot}")
    }

    fn rec() -> Vec<(String, String)> {
        vec![("acct_1".into(), "t_abc".into())]
    }

    /// A pass that comes late (the leader lost its lease, or the catalog scan failed
    /// for a while) must not trust sightings from before the gap: the name may have
    /// been listed and unlisted again in between, for instance by an UpdateTable
    /// building a GSI under it, and would otherwise be due at once.
    #[test]
    fn a_sighting_from_before_a_long_gap_does_not_count() {
        let grace = Duration::from_secs(20);
        let mut seen = OrphanSeen::default();
        let c = vec!["data.items:idx_x_g11111111".to_string()];
        assert!(seen.due(&c, 1000.0, grace).is_empty()); // first sight
        assert_eq!(seen.due(&c, 1010.0, grace), Vec::<String>::new()); // 10 s: not due
        assert_eq!(seen.due(&c, 1025.0, grace), c); // 25 s, passes were regular: due
        let mut late = OrphanSeen::default();
        assert!(late.due(&c, 1000.0, grace).is_empty());
        // The next pass is 500 s later: the sighting is not trusted, grace restarts.
        assert!(late.due(&c, 1500.0, grace).is_empty());
        assert_eq!(late.due(&c, 1520.0, grace), c);
        // A small grace with passes every 30 s (one worker tick) keeps working.
        let mut small = OrphanSeen::default();
        assert!(small.due(&c, 2000.0, grace).is_empty());
        assert_eq!(small.due(&c, 2030.0, grace), c);
    }

    #[test]
    fn an_unlisted_gsi_index_and_its_twin_are_orphans() {
        let idx = names(&[
            &gsi("1111aaaa"),
            &format!("{}_desc", gsi("1111aaaa")),
            &gsi("2222bbbb"),
            &format!("{}_desc", gsi("2222bbbb")),
        ]);
        let listed = names(&[&gsi("2222bbbb")]);
        let mut got = orphan_gsi_indexes(&idx, TID, &listed, "data", "items", &[]);
        got.sort();
        assert_eq!(
            got,
            names(&[&gsi("1111aaaa"), &format!("{}_desc", gsi("1111aaaa"))])
        );
    }

    #[test]
    fn a_listed_gsi_is_never_an_orphan() {
        // The twin of a listed GSI follows it; a CREATING GSI is listed too.
        let idx = names(&[&gsi("2222bbbb"), &format!("{}_desc", gsi("2222bbbb"))]);
        let listed = names(&[&gsi("2222bbbb")]);
        assert!(orphan_gsi_indexes(&idx, TID, &listed, "data", "items", &[]).is_empty());
        // No listed GSI and no index: nothing to do.
        assert!(orphan_gsi_indexes(&[], TID, &[], "data", "items", &[]).is_empty());
    }

    #[test]
    fn only_this_tables_gsi_shaped_indexes_are_candidates() {
        let idx = names(&[
            // Another table's GSI index: that table's own pass decides.
            &format!("idx_{OTHER}_g1111aaaa"),
            // Not GSI-shaped: vector, LSI, TTL, legacy, base and stream indexes.
            &format!("idx_{TID}_v0"),
            &format!("idx_{TID}_l1111aaaa"),
            &format!("idx_ttl_{TID}"),
            &format!("idx_{TID}_g1111aaaa_extra"),
            &format!("idx_{TID}_g1111aa"),
            &format!("idx_{TID}_gXXXXXXXX"),
            &format!("idx_{TID}_g1111AAAA"),
            "idx_items_pk",
            "idx_stream_ts",
            "idx_t_abc_pk_sk",
            "someone_elses_index",
            "primary_idx",
        ]);
        assert!(orphan_gsi_indexes(&idx, TID, &[], "data", "items", &rec()).is_empty());
    }

    #[test]
    fn an_index_on_a_keyspace_that_is_not_ours_is_left_alone() {
        let idx = names(&[&gsi("1111aaaa")]);
        // `_default`, an unrecorded collection and another application's scope.
        for (s, c) in [
            ("_default", "_default"),
            ("acct_9", "t_zzz"),
            ("data", "other"),
        ] {
            assert!(
                orphan_gsi_indexes(&idx, TID, &[], s, c, &rec()).is_empty(),
                "{s}.{c}"
            );
        }
        // A recorded table collection is ours.
        assert_eq!(
            orphan_gsi_indexes(&idx, TID, &[], "acct_1", "t_abc", &rec()),
            idx
        );
    }

    #[test]
    fn the_grace_period_counts_from_the_first_sighting() {
        let g = Duration::from_secs(600);
        let mut seen = OrphanSeen::default();
        let a = names(&["data.items/idx_a"]);
        assert!(
            seen.due(&a, 1_000.0, g).is_empty(),
            "first sight never drops"
        );
        assert!(seen.due(&a, 1_599.0, g).is_empty());
        assert_eq!(seen.due(&a, 1_600.0, g), a);
    }

    #[test]
    fn a_name_listed_again_starts_its_grace_over() {
        let g = Duration::from_secs(600);
        let mut seen = OrphanSeen::default();
        let a = names(&["data.items/idx_a"]);
        assert!(seen.due(&a, 0.0, g).is_empty());
        // A pass in which it is not a candidate (the GSI was created again).
        assert!(seen.due(&[], 400.0, g).is_empty());
        // Orphaned again: counted from here, not from 0.
        assert!(seen.due(&a, 700.0, g).is_empty());
        assert!(seen.due(&a, 1_299.0, g).is_empty());
        assert_eq!(seen.due(&a, 1_300.0, g), a);
    }

    #[test]
    fn the_grace_setting_has_a_floor() {
        assert_eq!(parse_orphan_grace(None), DEFAULT_ORPHAN_GRACE);
        assert_eq!(parse_orphan_grace(Some("")), DEFAULT_ORPHAN_GRACE);
        assert_eq!(parse_orphan_grace(Some("abc")), DEFAULT_ORPHAN_GRACE);
        assert_eq!(parse_orphan_grace(Some(" 30 ")), Duration::from_secs(30));
        assert_eq!(parse_orphan_grace(Some("0")), DEFAULT_ORPHAN_GRACE);
    }
}
