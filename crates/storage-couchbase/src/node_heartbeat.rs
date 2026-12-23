// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The rolling-upgrade gate of stream generations.
//!
//! A server built before stream generations existed hard-codes generation 1 for
//! every stream record. If a newer server created generation 2 (a stream turned
//! off and on again), such a server would keep writing into the retired
//! generation-1 shard and a reader of the new stream would replay the old one.
//! So a node creates a new generation only when:
//!
//! 1. this node has not turned them off: `EXTENDDB_STREAM_GENERATIONS` is on by
//!    default. `off` keeps the behaviour from before generations (a re-enable
//!    resumes the old stream) and is unsafe for KCL and Lambda consumers, which
//!    checkpoint a closed shard and then miss every record written after the
//!    re-enable;
//! 2. every live node has written a heartbeat that reports the same flag and a
//!    feature level that knows generations ([`STREAM_GENERATIONS_BUILD`]), and
//!    this node's own heartbeat is among them.
//!
//! A node built before generations writes no heartbeat, so condition 2 cannot see
//! it. No build of this backend in the ExtendDB tree predates the heartbeat, so the
//! default is on. A deployment that moves here from the earlier out-of-tree
//! build, which defaulted to off, sets `off` until its last old node is gone and
//! then removes it. The switch is an environment variable, not a
//! `migrate` step or flag, because `migrate` and its command line belong to the
//! shared ExtendDB runner (a closed set of migration ids and a fixed clap
//! interface) that this backend cannot extend.
//!
//! A heartbeat is the document `node#<id>` in `catalog.leases`, written every
//! [`HEARTBEAT_EVERY`] with a native expiry of [`HEARTBEAT_TTL`], so a node that
//! stops disappears from the gate by itself.

use std::sync::OnceLock;
use std::time::Duration;

use extenddb_storage::hooks::{CancellationToken, sleep_or_shutdown};
use serde_json::{Value, json};

use crate::conn::{CATALOG_SCOPE, CouchbaseConn};
use crate::leader::LEASES_COLLECTION;

/// The feature level this build reports: 1 = knows stream generations.
pub(crate) const STREAM_GENERATIONS_BUILD: u64 = 1;

/// The operator's "every node is upgraded" switch.
pub(crate) const FINALIZE_ENV: &str = "EXTENDDB_STREAM_GENERATIONS";

/// How often a node refreshes its heartbeat.
pub(crate) const HEARTBEAT_EVERY: Duration = Duration::from_secs(10);

/// Native expiry of a heartbeat document: a few refresh intervals, so one missed
/// refresh does not drop the node from the gate.
pub(crate) const HEARTBEAT_TTL: Duration = Duration::from_secs(40);

/// A heartbeat older than this does not count as live, whatever the expiry
/// reaper has done yet (the check is on the stored `at`).
const LIVE_SECS: f64 = 40.0;

const KEY_PREFIX: &str = "node#";

/// Whether this node may create a new stream on a re-enable: `true` only when
/// the operator opted in with `EXTENDDB_STREAM_GENERATIONS=on`. Read once per
/// process. The value is also what the heartbeat reports as `finalized`, so one
/// node that has not opted in closes the gate of every node.
pub(crate) fn finalized() -> bool {
    static FLAG: OnceLock<bool> = OnceLock::new();
    *FLAG.get_or_init(|| switch_state(std::env::var(FINALIZE_ENV).ok().as_deref()).0)
}

/// The switch's value and whether the text was recognised. Unset or empty is the
/// default (on). Off: `off`, `0`, `false`, `no`. On: `on`, `1`, `true`, `yes`.
/// Anything else is a typo: it keeps the default (on) and the caller logs it.
fn switch_state(v: Option<&str>) -> (bool, bool) {
    let Some(v) = v.map(|v| v.trim().to_ascii_lowercase()) else {
        return (true, true);
    };
    match v.as_str() {
        "" | "on" | "1" | "true" | "yes" => (true, true),
        "off" | "0" | "false" | "no" => (false, true),
        _ => (true, false),
    }
}

/// This process's heartbeat id.
pub(crate) fn this_node() -> &'static str {
    static ID: OnceLock<String> = OnceLock::new();
    ID.get_or_init(crate::leader::node_id)
}

/// The time of a heartbeat, written and judged alike: epoch seconds on the
/// cluster's clock ([`crate::cluster_clock::cluster_now`]), never the host's, so nodes
/// whose own clocks differ still agree on how old a heartbeat is. The offset is
/// measured at connect, before serving, so it is in force from the first
/// heartbeat; only when that measurement failed does `cluster_now()` have
/// offset 0 (the host clock) until the sampler succeeds, and a heartbeat
/// written then carries the host's skew, which the next refresh (10 s) corrects.
pub(crate) fn heartbeat_now() -> f64 {
    crate::cluster_clock::cluster_now()
}

/// One node's heartbeat, as stored.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Heartbeat {
    pub id: String,
    pub build: u64,
    pub finalized: bool,
    /// Epoch seconds of the node's last refresh.
    pub at: f64,
}

impl Heartbeat {
    /// From a row `{id, build, finalized, at}` of [`CouchbaseConn`]'s query.
    pub(crate) fn from_row(row: &Value) -> Option<Self> {
        Some(Self {
            id: row
                .get("id")?
                .as_str()?
                .strip_prefix(KEY_PREFIX)?
                .to_string(),
            build: row.get("build").and_then(Value::as_u64).unwrap_or(0),
            finalized: row
                .get("finalized")
                .and_then(Value::as_bool)
                .unwrap_or(false),
            at: row.get("at").and_then(Value::as_f64).unwrap_or(0.0),
        })
    }
}

/// The gate's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum GenerationGate {
    /// Every node knows generations: a re-enable may create a new stream.
    Open,
    /// A re-enable resumes the old stream; why.
    Closed(String),
}

/// May this node create a new stream generation? Pure: `flag` is this node's
/// switch, `beats` every heartbeat document found, `now` epoch seconds on the
/// cluster clock (see [`heartbeat_now`]; the stored `at` values are on it too).
pub(crate) fn generations_gate(
    me: &str,
    flag: bool,
    beats: &[Heartbeat],
    now: f64,
) -> GenerationGate {
    if !flag {
        return GenerationGate::Closed(format!(
            "{FINALIZE_ENV} is off on this node: stream generations are turned off"
        ));
    }
    let live: Vec<&Heartbeat> = beats.iter().filter(|b| now - b.at < LIVE_SECS).collect();
    if !live.iter().any(|b| b.id == me) {
        return GenerationGate::Closed("this node has no live heartbeat yet".into());
    }
    if let Some(b) = live.iter().find(|b| b.build < STREAM_GENERATIONS_BUILD) {
        return GenerationGate::Closed(format!(
            "node {} reports feature level {} (needs {STREAM_GENERATIONS_BUILD})",
            b.id, b.build
        ));
    }
    if let Some(b) = live.iter().find(|b| !b.finalized) {
        return GenerationGate::Closed(format!(
            "node {} has not set {FINALIZE_ENV}=on (or is an unfinalized build)",
            b.id
        ));
    }
    GenerationGate::Open
}

/// The ids of the nodes other than `me` with a live heartbeat at `now`.
pub(crate) fn other_live_nodes(me: &str, beats: &[Heartbeat], now: f64) -> Vec<String> {
    beats
        .iter()
        .filter(|b| b.id != me && now - b.at < LIVE_SECS)
        .map(|b| b.id.clone())
        .collect()
}

/// The heartbeat document this node writes.
fn heartbeat_doc(now: f64) -> Value {
    json!({
        "build": STREAM_GENERATIONS_BUILD,
        "finalized": finalized(),
        "at": now,
    })
}

/// The statement that reads every heartbeat, on `keyspace` (`catalog.leases`).
pub(crate) fn heartbeats_statement(keyspace: &str) -> String {
    format!(
        "SELECT META(h).id AS `id`, h.`build` AS `build`, h.`finalized` AS `finalized`, \
         h.`at` AS `at` FROM {keyspace} h WHERE META(h).id LIKE '{KEY_PREFIX}%' ESCAPE '\\\\'"
    )
}

/// The statement that creates the primary index the heartbeat read needs.
fn primary_index_statement(keyspace: &str, with: &str) -> String {
    format!("CREATE PRIMARY INDEX IF NOT EXISTS ON {keyspace}{with}")
}

/// Write this node's heartbeat every [`HEARTBEAT_EVERY`] until shutdown, and take
/// it back on the way out so the gate does not wait for the expiry.
pub(crate) async fn heartbeat_worker(conn: CouchbaseConn, shutdown: CancellationToken) {
    let key = format!("{KEY_PREFIX}{}", this_node());
    // A deployment that predates the leases collection (the leader lease creates
    // it too); "already exists" is ignored.
    let _ = conn
        .exec(&format!(
            "CREATE COLLECTION `{}`.`{CATALOG_SCOPE}`.`{LEASES_COLLECTION}`",
            conn.bucket_name()
        ))
        .await;
    tracing::info!(node = %this_node(), finalized = finalized(), "node heartbeat started");
    let raw = std::env::var(FINALIZE_ENV).ok();
    if !switch_state(raw.as_deref()).1 {
        tracing::warn!(
            "{FINALIZE_ENV}={:?} is not recognised: treated as the default (on); \
             use `off` to turn stream generations off",
            raw.unwrap_or_default()
        );
    }
    if !finalized() {
        tracing::warn!(
            "{FINALIZE_ENV} is off: a stream turned off and on again resumes its old stream \
             (same ARN and shard) on this node, and no node creates a new stream while \
             this one runs. A consumer that saw the shard closed (KCL, Lambda) misses \
             everything written after the re-enable"
        );
    }
    // The gate reads the heartbeats with a query, which needs an index. A fresh
    // `init` creates the primary index of every catalog collection; one that
    // predates the leases collection has none until now. Retried each beat until
    // it succeeds (a new collection takes a moment to be indexable); until then
    // the gate query fails and the gate stays closed.
    let mut indexed = false;
    loop {
        beat(&conn, &key, &heartbeat_doc(heartbeat_now())).await;
        if !indexed {
            indexed = conn
                .exec(&primary_index_statement(
                    &conn.catalog(LEASES_COLLECTION),
                    &crate::conn::index_replica_with(),
                ))
                .await
                .is_ok();
        }
        if !sleep_or_shutdown(&shutdown, HEARTBEAT_EVERY).await {
            break;
        }
    }
    let _ = conn.kv_remove(CATALOG_SCOPE, LEASES_COLLECTION, &key).await;
}

/// One refresh: insert the document, or replace it with a fresh expiry.
async fn beat(conn: &CouchbaseConn, key: &str, doc: &Value) {
    let result = match conn.kv_get_cas(CATALOG_SCOPE, LEASES_COLLECTION, key).await {
        Ok(Some((_, cas))) => conn
            .kv_replace_cas_expiring(
                CATALOG_SCOPE,
                LEASES_COLLECTION,
                key,
                doc,
                cas,
                HEARTBEAT_TTL,
            )
            .await
            .map(|_| ()),
        Ok(None) => conn
            .kv_insert_expiring_cas(CATALOG_SCOPE, LEASES_COLLECTION, key, doc, HEARTBEAT_TTL)
            .await
            .map(|_| ()),
        Err(e) => Err(e),
    };
    if let Err(e) = result {
        tracing::warn!("node heartbeat: cannot write {key}: {e}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Words Couchbase 8.0 reserves that a field or an alias here could be.
    const RESERVED: &[&str] = &[
        "build",
        "at",
        "by",
        "user",
        "key",
        "value",
        "type",
        "status",
        "end",
        "order",
        "group",
        "left",
        "first",
        "last",
        "join",
        "index",
        "values",
        "path",
        "namespace",
    ];

    /// The reserved words `sql` uses unquoted as a field (after a `.`) or as an
    /// alias (after `AS`): Couchbase 8.0 refuses those with a syntax error.
    /// Text in backticks or single quotes is skipped.
    pub(crate) fn unquoted_reserved_words(sql: &str) -> Vec<String> {
        let mut bare = String::new();
        let mut quote: Option<char> = None;
        for c in sql.chars() {
            match (quote, c) {
                (Some(q), c) if c == q => {
                    quote = None;
                    bare.push(' ');
                }
                (Some(_), _) => {}
                (None, '`' | '\'') => quote = Some(c),
                (None, c) => bare.push(c),
            }
        }
        let tokens: Vec<String> = bare
            .replace('.', " . ")
            .split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.'))
            .filter(|t| !t.is_empty())
            .map(str::to_string)
            .collect();
        let mut found = Vec::new();
        for w in tokens.windows(2) {
            let after_dot = w[0] == ".";
            let after_as = w[0].eq_ignore_ascii_case("as");
            if (after_dot || after_as) && RESERVED.contains(&w[1].to_lowercase().as_str()) {
                found.push(w[1].clone());
            }
        }
        found
    }

    #[test]
    fn the_scanner_flags_unquoted_reserved_words_only() {
        let bad = "SELECT h.build AS build, h.`at` AS at FROM ks h";
        assert_eq!(unquoted_reserved_words(bad), vec!["build", "build", "at"]);
        assert!(unquoted_reserved_words("SELECT h.`build` AS `build` FROM ks h").is_empty());
        assert!(unquoted_reserved_words("WHERE META(h).id LIKE 'node#%'").is_empty());
    }

    #[test]
    fn the_statements_use_no_unquoted_reserved_word() {
        for sql in [
            heartbeats_statement("`b`.`catalog`.`leases`"),
            primary_index_statement("`b`.`catalog`.`leases`", " WITH {\"num_replica\": 1}"),
        ] {
            assert!(
                unquoted_reserved_words(&sql).is_empty(),
                "{sql}: {:?}",
                unquoted_reserved_words(&sql)
            );
        }
    }

    fn beat(id: &str, build: u64, finalized: bool, at: f64) -> Heartbeat {
        Heartbeat {
            id: id.into(),
            build,
            finalized,
            at,
        }
    }

    #[test]
    fn the_gate_opens_only_when_every_live_node_knows_generations() {
        let all_new = [beat("a", 1, true, 100.0), beat("b", 1, true, 95.0)];
        assert_eq!(
            generations_gate("a", true, &all_new, 110.0),
            GenerationGate::Open
        );
    }

    #[test]
    fn one_old_heartbeat_keeps_it_closed() {
        let mixed = [beat("a", 1, true, 100.0), beat("b", 0, true, 100.0)];
        assert!(matches!(
            generations_gate("a", true, &mixed, 110.0),
            GenerationGate::Closed(m) if m.contains("feature level")
        ));
        // A node on the new build that has not opted in (EXTENDDB_STREAM_GENERATIONS unset or off).
        let unfinal = [beat("a", 1, true, 100.0), beat("b", 1, false, 100.0)];
        assert!(matches!(
            generations_gate("a", true, &unfinal, 110.0),
            GenerationGate::Closed(m) if m.contains("=on")
        ));
    }

    #[test]
    fn other_live_nodes_skips_me_and_the_expired() {
        let beats = [
            beat("me", 1, true, 100.0),
            beat("a", 1, true, 90.0),
            beat("old", 1, true, 10.0),
        ];
        assert_eq!(other_live_nodes("me", &beats, 100.0), vec!["a".to_owned()]);
        assert!(other_live_nodes("me", &beats[..1], 100.0).is_empty());
    }

    #[test]
    fn an_expired_heartbeat_does_not_count() {
        let beats = [beat("a", 1, true, 100.0), beat("dead", 0, false, 10.0)];
        assert_eq!(
            generations_gate("a", true, &beats, 110.0),
            GenerationGate::Open
        );
        // This node's own heartbeat expired (or was never written): closed.
        assert!(matches!(
            generations_gate("a", true, &[beat("a", 1, true, 10.0)], 110.0),
            GenerationGate::Closed(m) if m.contains("no live heartbeat")
        ));
        assert!(matches!(
            generations_gate("a", true, &[], 110.0),
            GenerationGate::Closed(_)
        ));
    }

    #[test]
    fn a_skewed_host_clock_does_not_change_the_gate() {
        // The cluster clock reads 1000 s; the heartbeats were written on it.
        let cluster = 1000.0;
        let beats = [beat("a", 1, true, 995.0), beat("b", 1, true, 990.0)];
        let honest = generations_gate("a", true, &beats, cluster);
        assert_eq!(honest, GenerationGate::Open);
        // A host whose clock runs 5 minutes fast or slow: the judge applies the
        // measured offset (what `cluster_now` does), so `now` is the same.
        for skew in [300.0_f64, -300.0] {
            let host_now = cluster + skew;
            let offset = -skew;
            assert_eq!(
                generations_gate("a", true, &beats, host_now + offset),
                honest,
                "skew {skew}"
            );
        }
        // Without the offset the same skew would wrongly change the answer.
        assert_ne!(generations_gate("a", true, &beats, cluster + 300.0), honest);
    }

    #[test]
    fn an_opted_out_node_keeps_its_own_gate_closed() {
        let beats = [beat("a", 1, true, 100.0)];
        assert!(matches!(
            generations_gate("a", false, &beats, 110.0),
            GenerationGate::Closed(m) if m.contains(FINALIZE_ENV)
        ));
    }

    #[test]
    fn the_switch_defaults_on_and_an_explicit_off_turns_it_off() {
        // ExtendDB's behaviour: a stream turned off and on again is a new stream. This
        // backend supports one server for each catalog, and no build of it predates the
        // heartbeat, so the default is on.
        assert_eq!(switch_state(None), (true, true));
        assert_eq!(switch_state(Some("")), (true, true));
        for v in ["on", "ON", " 1 ", "true", "yes"] {
            assert_eq!(switch_state(Some(v)), (true, true), "{v}");
        }
        // The explicit off still means off.
        for v in ["off", "OFF", " 0 ", "false", "no"] {
            assert_eq!(switch_state(Some(v)), (false, true), "{v}");
        }
        // A typo keeps the default (on), reported as unrecognised.
        assert_eq!(switch_state(Some("of")), (true, false));
        assert_eq!(switch_state(Some("disabled")), (true, false));
    }

    #[test]
    fn a_heartbeat_row_parses_and_others_do_not() {
        let row = json!({"id": "node#n1", "build": 1, "finalized": true, "at": 5.5});
        assert_eq!(Heartbeat::from_row(&row), Some(beat("n1", 1, true, 5.5)));
        assert_eq!(Heartbeat::from_row(&json!({"id": "lease"})), None);
        // Missing fields read as an old, unfinalized, long-expired node.
        assert_eq!(
            Heartbeat::from_row(&json!({"id": "node#x"})),
            Some(beat("x", 0, false, 0.0))
        );
    }
}
