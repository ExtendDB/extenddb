// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! The session settings both transports share: the pool size, the heartbeat
//! timeout, the reconnection policy, the connect bound, the nodes the session
//! treats as local, and the hint of a failed build.

use cdrs_tokio::cluster::ConnectionManager;
use cdrs_tokio::cluster::connection_pool::ConnectionPoolConfigBuilder;
use cdrs_tokio::cluster::session::{Session, SessionBuilder};
use cdrs_tokio::load_balancing::LoadBalancingStrategy;
use cdrs_tokio::load_balancing::node_distance_evaluator::{
    NodeDistanceEvaluator, TopologyAwareNodeDistanceEvaluator,
};
use cdrs_tokio::retry::ExponentialReconnectionPolicy;
use cdrs_tokio::transport::CdrsTransport;

use extenddb_storage::error::StorageError;

use crate::config::CassandraStorageConfig;

// Reconnection backoff bounds for the driver (issue #403).
//
// cdrs-tokio's default policy doubles a 1s base up to 60s, and each outage
// starts a new schedule, so it reaches 60s after about a minute of failed
// attempts. We cap it at 5s: the waits are about 2s, about 4s, then 4.25 to
// 5s for each later attempt, with no retry limit (cdrs-tokio 9.1.0 jitters
// the capped delay too). The pool and the control connection both use this
// policy. Declared as constants so they are easy to surface as config later
// if needed.
const RECONNECT_BASE_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
const RECONNECT_MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(5);
/// Attempts after which the exponential delay has saturated at
/// `RECONNECT_MAX_DELAY`. With a 1s base and 5s cap, the backoff delay will hit
/// the cap by the third attempt.
const RECONNECT_MAX_ATTEMPTS: usize = 3;

/// How long a heartbeat waits for the node's answer. After this time,
/// cdrs-tokio 9.1.0 marks the connection broken and fails each request in
/// flight on it. Its default is 10 s, and 9.0.2 waited with no limit. When a
/// node stops for longer, as in a long garbage collection pause, the driver
/// fails the requests that 9.0.2 only delayed. The CI node stops for up to
/// 68 s (#2085). 120 s waits out such a pause. The driver still closes the
/// connections of a node that stops answering within 150 s: the 30 s
/// heartbeat interval plus this timeout.
const HEARTBEAT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

/// The error of a node configuration build that failed, on either transport.
pub(crate) fn build_failed(e: cdrs_tokio::error::Error) -> StorageError {
    StorageError::Connection(format!("Failed to build cluster config: {e}"))
}

/// The node distance evaluator of a session: the nodes of `datacenter` are
/// local, and every other node is remote.
fn node_distance(datacenter: &str) -> Box<dyn NodeDistanceEvaluator + Send + Sync> {
    Box::new(TopologyAwareNodeDistanceEvaluator::new(
        datacenter.to_owned(),
    ))
}

/// The session `builder` gives with the engine's pool size, heartbeat
/// timeout, reconnection policy, 10 s connect bound and [`node_distance`], on
/// either transport. It refuses a cluster that has no node in `datacenter`.
pub(crate) async fn build_session<T, CM, LB, B>(
    builder: B,
    config: &CassandraStorageConfig,
) -> Result<Session<T, CM, LB>, StorageError>
where
    T: CdrsTransport + 'static,
    CM: ConnectionManager<T> + Send + Sync + 'static,
    LB: LoadBalancingStrategy<T, CM> + Send + Sync + 'static,
    B: SessionBuilder<T, CM, LB>,
{
    // Pool size: cdrs-tokio defaults to ONE connection per node
    // (ConnectionPoolConfig::default is local_size=1, remote_size=1). One
    // connection serializes the whole CQL stream-id space onto a single
    // socket and gives no headroom if that socket drops, so we size the pool
    // from `max_connections` (default 10) and scatter requests across it.
    // This also eases the cdrs-tokio stream-id reuse hazard (issue #403):
    // more connections divide the id space. A single-node
    // deployment is "local", so local_size is the one that matters; we set
    // remote_size the same for multi-node clusters.
    let pool_size = pool_size_for(config.max_connections);
    let pool_config = ConnectionPoolConfigBuilder::new()
        .with_local_size(pool_size)
        .with_remote_size(pool_size)
        .with_heartbeat_timeout(HEARTBEAT_TIMEOUT)
        .build();
    // Wrap in timeout to prevent indefinite hangs on connection/auth failures
    const CONNECTION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);
    let session_future = builder
        .with_connection_pool_config(pool_config)
        // Cap the reconnection delay at 5s instead of the driver's default
        // 60s (issue #403). See the RECONNECT_* constants.
        .with_reconnection_policy(std::sync::Arc::new(ExponentialReconnectionPolicy::new(
            RECONNECT_BASE_DELAY,
            RECONNECT_MAX_DELAY,
            RECONNECT_MAX_ATTEMPTS,
        )))
        .with_node_distance_evaluator(node_distance(&config.datacenter))
        .build();

    // The driver's error names neither a refused password nor a failed TLS
    // handshake (a certificate another CA signed, or one for another name),
    // so the hint covers both.
    let tls_hint = crate::tls::hint(config.tls.as_ref().filter(|tls| tls.enabled));
    let check = format!(
        "Check that Cassandra is running and accessible at {:?}. \
         If authentication is enabled, verify username/password are correct.{tls_hint}",
        config.contact_points
    );
    let fail = |text: String| StorageError::Connection(format!("{text}. {check}"));
    let session = tokio::time::timeout(CONNECTION_TIMEOUT, session_future)
        .await
        .map_err(|_| fail(format!("Connection timeout after {CONNECTION_TIMEOUT:?}")))?
        // The driver fails the build at once when no contact point
        // accepts a connection, a refused password included, and its
        // error names neither cause.
        .map_err(|e| fail(format!("Failed to build session: {e}")))?;

    // The keyspaces replicate in `datacenter` only, and a coordinator in
    // another datacenter answers LOCAL_QUORUM and LOCAL_ONE with
    // Unavailable (#594), so the session sends statements to the nodes of
    // `datacenter` only. A cluster with no node there cannot hold the
    // keyspaces: Cassandra refuses a keyspace in a datacenter no node is in.
    let cluster = session.cluster_metadata();
    if cluster.datacenter(&config.datacenter).is_none() {
        let mut datacenters: Vec<&str> = cluster.datacenters().keys().map(String::as_str).collect();
        datacenters.sort_unstable();
        return Err(StorageError::Connection(format!(
            "The config sets datacenter = \"{}\", but this cluster's datacenters are {}. \
             Set datacenter in [storage.cassandra] (or init's --datacenter) to the \
             datacenter of the keyspaces. Do not change the keyspaces to match the config \
             (docs/cassandra-setup.md, Keyspace replication).",
            config.datacenter,
            datacenters.join(", ")
        )));
    }
    Ok(session)
}

/// Map the configured `max_connections` to the per-node pool size we request
/// from cdrs-tokio.
///
/// cdrs-tokio defaults to a single connection per node; we instead size the
/// pool from `max_connections`. The driver takes a `usize`, and a pool of zero
/// connections is unusable, so clamp to at least 1. This is the only decision
/// ExtendDB owns here — the driver then opens and manages that many connections.
/// It is a free function so it can be unit-tested without a session, a driver,
/// or a node.
fn pool_size_for(max_connections: u32) -> usize {
    (max_connections.max(1)) as usize
}

#[cfg(test)]
mod node_distance_tests {
    use cdrs_tokio::cluster::NodeInfo;
    use cdrs_tokio::cluster::topology::NodeDistance;

    /// A session with `datacenter = "dc1"` treats the nodes of `dc1` as
    /// local and every other node as remote (#594).
    #[test]
    fn a_session_treats_only_the_nodes_of_its_datacenter_as_local() {
        let evaluator = super::node_distance("dc1");
        for (datacenter, distance) in [
            ("dc1", NodeDistance::Local),
            ("dc2", NodeDistance::Remote),
            ("datacenter1", NodeDistance::Remote),
        ] {
            let node = NodeInfo::new(
                uuid::Uuid::nil(),
                "127.0.0.1:9042".parse().expect("an address"),
                None,
                datacenter.to_owned(),
                Vec::new(),
                "rack1".to_owned(),
            );
            assert_eq!(
                evaluator.compute_distance(&node),
                Some(distance),
                "{datacenter}"
            );
        }
    }
}

#[cfg(test)]
mod pool_size_tests {
    use super::pool_size_for;

    #[test]
    fn maps_max_connections_to_pool_size() {
        // The configured value passes through unchanged for any usable size.
        assert_eq!(pool_size_for(1), 1);
        assert_eq!(pool_size_for(2), 2);
        assert_eq!(pool_size_for(8), 8);
        assert_eq!(pool_size_for(10), 10);
    }

    #[test]
    fn clamps_zero_to_one() {
        // A zero-size pool is unusable; we request at least one connection.
        assert_eq!(pool_size_for(0), 1);
    }
}
