// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Best-effort leader election for singleton background workers.
//!
//! The TTL sweeper's operations are all idempotent or CAS-conditional, so
//! running it on every instance is *safe* but *wasteful*: N instances issue N×
//! the catalog scans and delete probes. This lease elects one instance at a
//! time to run the sweeper, using a single Couchbase document and the same CAS
//! primitives conditional writes are built on — no new infrastructure.
//!
//! It is an optimization over an already-correct floor. If clock skew or a
//! renew race briefly produces two leaders, the underlying conditional
//! operations keep the result correct; the lease only trims redundant work. So
//! the design favours simplicity (a plain TTL'd document) over the stronger
//! guarantees a real consensus protocol would need.

use serde_json::json;

use crate::conn::{CATALOG_SCOPE, CouchbaseConn};

pub(crate) const LEASES_COLLECTION: &str = "leases";

/// How long a claimed lease stays valid without renewal. 3× the sweeper's
/// 30 s scan interval: one missed renewal (a transient Couchbase blip) does not
/// drop leadership, while a dead leader is replaced within the window.
pub const LEASE_TTL_SECS: u64 = 90;

/// What to do given the currently-stored lease. Kept pure and separate from the
/// KV calls so the decision logic is unit-testable without Couchbase.
#[derive(Debug, PartialEq, Eq)]
enum Decision {
    /// No lease exists — insert one (fails if a peer races us).
    AcquireNew,
    /// The lease is ours, expired, or unreadable — replace it at this CAS.
    Claim(u64),
    /// A peer holds a still-valid lease — stand down this cycle.
    NotLeader,
}

/// `owner`/`expires_at_ms` parsed out of the stored lease, plus its CAS.
struct Observed {
    owner: Option<String>,
    expires_at_ms: u64,
    cas: u64,
}

fn decide(current: Option<Observed>, me: &str, now_ms: u64) -> Decision {
    match current {
        None => Decision::AcquireNew,
        Some(o) => match o.owner.as_deref() {
            // Unreadable / legacy document (owner missing) → reclaim it.
            None => Decision::Claim(o.cas),
            Some(owner) if owner == me => Decision::Claim(o.cas),
            Some(_) if o.expires_at_ms <= now_ms => Decision::Claim(o.cas),
            Some(_) => Decision::NotLeader,
        },
    }
}

/// A Couchbase-document lease that elects one worker instance at a time.
pub struct LeaderLease {
    conn: CouchbaseConn,
    key: String,
    node_id: String,
}

impl LeaderLease {
    /// `worker` names the singleton (e.g. `"ttl-sweeper"`) and is the lease
    /// document key, so distinct workers hold independent leases.
    pub fn new(conn: CouchbaseConn, worker: &str) -> Self {
        Self {
            conn,
            key: worker.to_owned(),
            node_id: node_id(),
        }
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// Best-effort ensure the leases collection exists. A fresh init already
    /// lists it; deployments created before this feature predate it. Errors
    /// (including "already exists") are ignored — `try_acquire` retries anyway.
    pub async fn ensure_collection(&self) {
        let stmt = format!(
            "CREATE COLLECTION `{}`.`{CATALOG_SCOPE}`.`{LEASES_COLLECTION}`",
            self.conn.bucket_name()
        );
        let _ = self.conn.exec(&stmt).await;
    }

    /// Try to become (or stay) leader. Returns `true` iff this node now holds
    /// the lease. Never errors: a Couchbase hiccup yields `false` (skip this
    /// cycle) rather than crashing the worker.
    pub async fn try_acquire(&self) -> bool {
        self.try_acquire_at(now_ms()).await
    }

    /// [`Self::try_acquire`] judged at `now` (epoch ms) instead of this host's
    /// clock — the TTL sweeper passes its cluster-clock estimate, so a host
    /// whose clock runs ahead cannot see a peer's live lease as expired.
    pub async fn try_acquire_at(&self, now: u64) -> bool {
        let observed = match self
            .conn
            .kv_get_cas(CATALOG_SCOPE, LEASES_COLLECTION, &self.key)
            .await
        {
            Ok(Some((v, cas))) => Some(Observed {
                owner: v.get("owner").and_then(|o| o.as_str()).map(str::to_owned),
                expires_at_ms: v
                    .get("expires_at_ms")
                    .and_then(serde_json::Value::as_u64)
                    .unwrap_or(0),
                cas,
            }),
            Ok(None) => None,
            Err(_) => return false,
        };

        let doc = json!({
            "owner": self.node_id,
            "expires_at_ms": now + LEASE_TTL_SECS * 1000,
            "renewed_at_ms": now,
        });

        match decide(observed, &self.node_id, now) {
            Decision::AcquireNew => matches!(
                self.conn
                    .kv_insert(CATALOG_SCOPE, LEASES_COLLECTION, &self.key, &doc)
                    .await,
                Ok(true)
            ),
            Decision::Claim(cas) => matches!(
                self.conn
                    .kv_replace_cas(CATALOG_SCOPE, LEASES_COLLECTION, &self.key, &doc, cas)
                    .await,
                Ok(true)
            ),
            Decision::NotLeader => false,
        }
    }

    /// On shutdown, if we still own the lease, stamp it expired via CAS so a
    /// peer takes over on its next cycle instead of waiting out `LEASE_TTL_SECS`.
    /// Best-effort; a lost CAS race just falls back to TTL expiry.
    pub async fn release(&self) {
        if let Ok(Some((v, cas))) = self
            .conn
            .kv_get_cas(CATALOG_SCOPE, LEASES_COLLECTION, &self.key)
            .await
            && v.get("owner").and_then(|o| o.as_str()) == Some(self.node_id.as_str())
        {
            let expired = json!({
                "owner": self.node_id,
                "expires_at_ms": 0,
                "renewed_at_ms": now_ms(),
            });
            let _ = self
                .conn
                .kv_replace_cas(CATALOG_SCOPE, LEASES_COLLECTION, &self.key, &expired, cas)
                .await;
        }
    }
}

/// A stable-per-process id: the container hostname (unique per Docker instance)
/// plus random bytes, so two instances that happen to share a hostname still
/// get distinct ids.
pub(crate) fn node_id() -> String {
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "node".to_owned());
    let mut b = [0u8; 4];
    let _ = getrandom::getrandom(&mut b);
    format!("{host}-{:02x}{:02x}{:02x}{:02x}", b[0], b[1], b[2], b[3])
}

use crate::clock::unix_ms_u64 as now_ms;

#[cfg(test)]
mod tests {
    use super::*;

    fn obs(owner: Option<&str>, expires: u64, cas: u64) -> Observed {
        Observed {
            owner: owner.map(str::to_owned),
            expires_at_ms: expires,
            cas,
        }
    }

    #[test]
    fn no_lease_acquires_new() {
        assert_eq!(decide(None, "me", 1000), Decision::AcquireNew);
    }

    #[test]
    fn own_lease_is_renewed() {
        assert_eq!(
            decide(Some(obs(Some("me"), 5000, 42)), "me", 1000),
            Decision::Claim(42)
        );
    }

    #[test]
    fn peer_valid_lease_stands_down() {
        assert_eq!(
            decide(Some(obs(Some("other"), 5000, 42)), "me", 1000),
            Decision::NotLeader
        );
    }

    #[test]
    fn peer_expired_lease_is_claimed() {
        assert_eq!(
            decide(Some(obs(Some("other"), 500, 42)), "me", 1000),
            Decision::Claim(42)
        );
    }

    #[test]
    fn expiry_boundary_is_claimable() {
        // expires_at == now counts as expired (<=).
        assert_eq!(
            decide(Some(obs(Some("other"), 1000, 7)), "me", 1000),
            Decision::Claim(7)
        );
    }

    #[test]
    fn unreadable_lease_is_reclaimed() {
        assert_eq!(
            decide(Some(obs(None, 9999, 7)), "me", 1000),
            Decision::Claim(7)
        );
    }
}
