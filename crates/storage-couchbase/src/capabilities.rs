// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Which Couchbase edition the cluster is, and what that rules out.
//!
//! Community Edition lacks several features the backend can use: index replicas,
//! vector indexes, magma buckets, and the fine-grained RBAC roles. Rather than let
//! each call fail on its own error, the edition is read once at connect (`GET /pools`,
//! `isEnterprise`) and the few places that matter ask this module. An error the
//! server itself reports as enterprise-only (query code 3230, key
//! `indexing.enterprise_only_feature`) is recognised too, so a cluster whose edition
//! could not be read still answers with a clear message.
//!
//! Unknown means Enterprise: that is what the backend always assumed, so reading
//! nothing changes nothing.

use extenddb_storage::error::StorageError;
use serde_json::Value;
use std::sync::OnceLock;

/// What the connected cluster can do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CbCapabilities {
    /// `false` only when the cluster reported `isEnterprise: false`.
    pub enterprise: bool,
}

impl CbCapabilities {
    pub(crate) const ENTERPRISE: Self = Self { enterprise: true };

    /// The edition a `/pools` payload reports; `None` when it does not say.
    pub(crate) fn from_pools(pools: &Value) -> Option<Self> {
        pools
            .get("isEnterprise")
            .and_then(Value::as_bool)
            .map(|enterprise| Self { enterprise })
    }

    /// Edition name for logs.
    pub(crate) fn edition(self) -> &'static str {
        if self.enterprise {
            "Enterprise"
        } else {
            "Community"
        }
    }
}

static CAPABILITIES: OnceLock<CbCapabilities> = OnceLock::new();

/// Publish the connected cluster's capabilities (the first call wins).
pub(crate) fn set_capabilities(c: CbCapabilities) {
    let _ = CAPABILITIES.set(c);
}

/// The capabilities already published, if any.
pub(crate) fn resolved() -> Option<CbCapabilities> {
    CAPABILITIES.get().copied()
}

/// The connected cluster's capabilities; Enterprise until they are read.
pub(crate) fn capabilities() -> CbCapabilities {
    CAPABILITIES
        .get()
        .copied()
        .unwrap_or(CbCapabilities::ENTERPRISE)
}

/// Whether an error text is the server saying a feature is Enterprise-only (query
/// code 3230, `indexing.enterprise_only_feature`; the cluster manager says
/// "supported in enterprise edition only").
pub(crate) fn is_enterprise_only_error(text: &str) -> bool {
    let t = text.to_ascii_lowercase();
    t.contains("enterprise_only_feature")
        || t.contains("enterprise level feature")
        || t.contains("enterprise edition only")
        || (t.contains("3230") && t.contains("enterprise"))
}

/// The replica count to use for indexes: what the operator asked for, clamped to
/// the index nodes available, and `0` on Community Edition (which refuses index
/// replicas). The second value is a warning to log when the answer differs from the
/// request.
pub(crate) fn effective_index_replicas(
    desired: usize,
    index_nodes: Option<usize>,
    caps: CbCapabilities,
) -> (usize, Option<String>) {
    if desired == 0 {
        return (0, None);
    }
    if !caps.enterprise {
        return (
            0,
            Some(format!(
                "EXTENDDB_INDEX_NUM_REPLICAS={desired} ignored: Couchbase Community Edition \
                 does not support index replicas (query error 3230); using 0"
            )),
        );
    }
    match index_nodes {
        Some(nodes) => {
            let max = nodes.saturating_sub(1);
            let n = desired.min(max);
            let warn = (n < desired).then(|| {
                format!(
                    "EXTENDDB_INDEX_NUM_REPLICAS={desired} exceeds capacity: {nodes} \
                     index-service node(s) support at most {max} replica(s); using {n}"
                )
            });
            (n, warn)
        }
        // Topology unreadable: do not emit a num_replica the cluster might not satisfy
        // (every CREATE INDEX would fail); fail closed to 0.
        None => (
            0,
            Some(format!(
                "EXTENDDB_INDEX_NUM_REPLICAS={desired} requested but the cluster topology \
                 could not be read; using 0 replicas (no index created will fail for want \
                 of nodes)"
            )),
        ),
    }
}

/// The answer for a vector index on a cluster that cannot build one.
pub(crate) fn vector_index_unsupported() -> String {
    "Vector indexes need Couchbase Enterprise Edition; this cluster is Community Edition \
     (create the table without VectorIndexes, or connect to an Enterprise cluster)"
        .to_string()
}

/// Whether the backend offers vector search at all: only where Couchbase can build a
/// vector index (Enterprise). Where it cannot, `as_vector_search()` is `None`, and the
/// shared engine refuses the vector requests itself with its standard messages, as it
/// does for every backend without vector search.
pub(crate) fn vector_search_available(caps: CbCapabilities) -> bool {
    caps.enterprise
}

/// Refuse a request that needs a vector index on a cluster that cannot build one,
/// before anything is created (a half-made table would otherwise be left behind).
pub(crate) fn require_vector_support(
    caps: CbCapabilities,
    wants_vector: bool,
) -> Result<(), StorageError> {
    if wants_vector && !caps.enterprise {
        return Err(StorageError::Validation(vector_index_unsupported()));
    }
    Ok(())
}

/// Whether `GET /whoami` lists the `admin` role; `None` when it lists no roles at all.
pub(crate) fn has_admin_role(whoami: &Value) -> Option<bool> {
    let roles = whoami.get("roles")?.as_array()?;
    Some(
        roles
            .iter()
            .any(|r| r.get("role").and_then(Value::as_str) == Some("admin")),
    )
}

/// A warning for start-up: collection or scope isolation creates a Couchbase
/// collection per table (and scopes), which Community Edition allows only to `admin`;
/// without it every CreateTable fails (query error 13014) after a retry delay.
pub(crate) fn isolation_role_warning(
    isolation: &str,
    caps: CbCapabilities,
    has_admin: Option<bool>,
) -> Option<String> {
    (!caps.enterprise && isolation != "shared" && has_admin == Some(false)).then(|| {
        format!(
            "EXTENDDB_TABLE_ISOLATION={isolation} creates a Couchbase collection per table, and \
             on Community Edition only the `admin` role may do that (the serving user lacks it; \
             CreateTable will fail with query error 13014). Use an `admin` user, or the default \
             shared isolation"
        )
    })
}

/// A hint for a denied `CREATE`/`DROP` of a scope or collection (query error 13014):
/// on Community Edition that needs `admin`. Only appended to the error text; nothing
/// is classified from it.
pub(crate) fn missing_role_hint(codes: &[u32], display: &str) -> Option<&'static str> {
    let upper = display.to_ascii_uppercase();
    let ddl = [
        "CREATE COLLECTION",
        "CREATE SCOPE",
        "DROP COLLECTION",
        "DROP SCOPE",
    ]
    .iter()
    .any(|s| upper.contains(s));
    (codes.contains(&13014) && ddl).then_some(
        "the Couchbase user may lack the role to create scopes and collections: \
         on Community Edition that needs `admin`",
    )
}

/// A deployment or role problem, with what Community Edition offers added: it has
/// no `data_reader`, `query_select`, `scope_admin` and the like (the server rejects
/// them), only `admin`, `bucket_full_access` and `ro_admin`, and creating scopes and
/// collections needs `admin`.
pub(crate) fn with_edition_hint(message: &str, caps: CbCapabilities) -> String {
    if caps.enterprise {
        return message.to_string();
    }
    format!(
        "{message}. This cluster is Community Edition, which has no fine-grained roles \
         (data_reader, query_select, scope_admin and the like): run `init` and `migrate` as a \
         user with the `admin` role, and use `admin` for collection or scope isolation; serving \
         with the default shared isolation also works as `bucket_full_access`, which cannot \
         create scopes or collections"
    )
}

/// Whether any node lists the Eventing service in `GET /pools/default/nodeServices`
/// (its keys are port names such as `eventingAdminPort`); `None` when the payload has
/// no node list.
pub(crate) fn has_eventing_service(node_services: &Value) -> Option<bool> {
    let nodes = node_services.get("nodesExt")?.as_array()?;
    Some(nodes.iter().any(|n| {
        n.get("services")
            .and_then(Value::as_object)
            .is_some_and(|s| s.keys().any(|k| k.starts_with("eventing")))
    }))
}

/// The start-up warning for a cluster that cannot reconcile out-of-band writes: the
/// reindex reconciler is fed by Eventing, which Community Edition lacks. `eventing`
/// is what the topology says (`None` when unread); Community needs no read.
pub(crate) fn eventing_warning(caps: CbCapabilities, eventing: Option<bool>) -> Option<String> {
    (!caps.enterprise || eventing == Some(false)).then(|| {
        "no Couchbase Eventing service (Community Edition, or no eventing node): writes made \
         outside ExtendDB (Couchbase Lite, Sync Gateway, the native SDK) are not reconciled; \
         those items get no derived fields and are invisible to Query, GSI and TTL"
            .to_string()
    })
}

/// Whether per-account RBAC provisioning can work here: it needs fine-grained roles,
/// which Community Edition rejects.
pub(crate) fn account_rbac_supported(caps: CbCapabilities) -> bool {
    caps.enterprise
}

/// The start-up warning when per-account RBAC was asked for (scope isolation with
/// `EXTENDDB_PROVISION_ACCOUNT_RBAC`) on Community Edition, where it is skipped.
pub(crate) fn account_rbac_warning(
    isolation: &str,
    requested: bool,
    caps: CbCapabilities,
) -> Option<String> {
    (requested && isolation == "scope" && !account_rbac_supported(caps)).then(|| {
        "EXTENDDB_PROVISION_ACCOUNT_RBAC is skipped on Community Edition (no fine-grained roles, \
         so no `xdb_acct_<id>` users): tenant isolation is logical only, and the gateway must \
         run as `admin`, which holds full-cluster credentials"
            .to_string()
    })
}

/// The statement to retry when a `CREATE INDEX` that carried `num_replica` was refused
/// as Enterprise-only: the same statement without the replica option. `None` when the
/// error is something else, no replicas were asked for, or the statement carries none.
pub(crate) fn replica_fallback(ddl: &str, err: &str, replicas: usize) -> Option<String> {
    // Only a CREATE INDEX is ever rewritten: the error text echoes the statement, so a
    // data statement whose caller-chosen name contains the replica fragment must not
    // be altered and re-run.
    let is_create_index = ddl
        .trim_start()
        .get(..12)
        .is_some_and(|h| h.eq_ignore_ascii_case("create index"));
    if !is_create_index || replicas == 0 || !is_enterprise_only_error(err) {
        return None;
    }
    let sole = format!(" WITH {{\"num_replica\": {replicas}}}");
    let tail = format!(", \"num_replica\": {replicas}");
    if ddl.contains(&sole) {
        Some(ddl.replacen(&sole, "", 1))
    } else if ddl.contains(&tail) {
        Some(ddl.replacen(&tail, "", 1))
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const CE: CbCapabilities = CbCapabilities { enterprise: false };

    #[test]
    fn the_edition_comes_from_is_enterprise() {
        assert_eq!(
            CbCapabilities::from_pools(
                &json!({"isEnterprise": false, "implementationVersion": "8.0.2-5503-community"})
            ),
            Some(CE)
        );
        assert_eq!(
            CbCapabilities::from_pools(&json!({"isEnterprise": true})),
            Some(CbCapabilities::ENTERPRISE)
        );
        // Not said (or not a bool): unknown, which callers treat as Enterprise.
        assert_eq!(CbCapabilities::from_pools(&json!({})), None);
        assert_eq!(
            CbCapabilities::from_pools(&json!({"isEnterprise": "no"})),
            None
        );
        assert_eq!(capabilities(), CbCapabilities::ENTERPRISE);
    }

    #[test]
    fn the_servers_own_enterprise_only_errors_are_recognised() {
        // Measured on couchbase:community-8.0.2 (live probe, ce-audit.md section 8).
        assert!(is_enterprise_only_error(
            "code 5000: cause code 3230 indexing.enterprise_only_feature: 'Index Replica' is an enterprise level feature"
        ));
        assert!(is_enterprise_only_error(
            "'Index with vector key' is an enterprise level feature."
        ));
        assert!(is_enterprise_only_error(
            "Magma is supported in enterprise edition only"
        ));
        // Other index errors are not.
        assert!(!is_enterprise_only_error(
            "not enough indexer nodes to create index with replica 1"
        ));
        assert!(!is_enterprise_only_error(
            "Index idx_a already exists (code 4300)"
        ));
    }

    #[test]
    fn community_edition_gets_no_index_replicas_and_says_why() {
        let (n, warn) = effective_index_replicas(2, Some(3), CE);
        assert_eq!(n, 0);
        assert!(warn.unwrap().contains("Community Edition"));
        // Nothing asked: nothing to say, on either edition.
        assert_eq!(effective_index_replicas(0, None, CE), (0, None));
        assert_eq!(
            effective_index_replicas(0, Some(3), CbCapabilities::ENTERPRISE),
            (0, None)
        );
    }

    #[test]
    fn enterprise_clamps_replicas_to_the_index_nodes() {
        let ee = CbCapabilities::ENTERPRISE;
        assert_eq!(effective_index_replicas(1, Some(3), ee), (1, None));
        let (n, warn) = effective_index_replicas(5, Some(3), ee);
        assert_eq!(n, 2);
        assert!(warn.unwrap().contains("at most 2"));
        // One index node supports no replica.
        assert_eq!(effective_index_replicas(1, Some(1), ee).0, 0);
        // Topology unreadable: fail closed.
        let (n, warn) = effective_index_replicas(1, None, ee);
        assert_eq!(n, 0);
        assert!(warn.unwrap().contains("could not be read"));
    }

    #[test]
    fn the_vector_engine_is_offered_only_where_vector_indexes_can_be_built() {
        // ExtendDB's engine answers "Vector indexes are not supported by this storage
        // backend" (and the SearchVectors twin) itself when `as_vector_search()` is
        // None; its own suite probes for exactly that text.
        assert!(vector_search_available(CbCapabilities::ENTERPRISE));
        assert!(!vector_search_available(CE));
    }

    #[test]
    fn a_vector_request_is_refused_up_front_on_community_edition_only() {
        assert!(matches!(
            require_vector_support(CE, true),
            Err(StorageError::Validation(m)) if m.contains("Enterprise Edition")
        ));
        assert!(require_vector_support(CE, false).is_ok());
        assert!(require_vector_support(CbCapabilities::ENTERPRISE, true).is_ok());
    }

    #[test]
    fn a_missing_role_message_says_what_community_edition_offers() {
        let base = "bucket `b` does not exist, or user `app` has no role on it";
        // Enterprise: unchanged.
        assert_eq!(with_edition_hint(base, CbCapabilities::ENTERPRISE), base);
        // Community: the fine-grained roles do not exist there.
        let m = with_edition_hint(base, CE);
        assert!(m.starts_with(base));
        assert!(
            m.contains("Community Edition")
                && m.contains("`admin`")
                && m.contains("`bucket_full_access`")
                && m.contains("shared"),
            "{m}"
        );
    }

    #[test]
    fn the_admin_role_is_read_from_whoami() {
        use serde_json::json;
        // GET /whoami on Community Edition (shape as the server answers it).
        let admin = json!({"id": "xdb", "domain": "local", "roles": [{"role": "admin"}]});
        let bfa = json!({"id": "bfa", "domain": "local",
                         "roles": [{"role": "bucket_full_access", "bucket_name": "extenddb"}]});
        assert_eq!(has_admin_role(&admin), Some(true));
        assert_eq!(has_admin_role(&bfa), Some(false));
        // Roles not reported: unknown, never a warning.
        assert_eq!(has_admin_role(&json!({"id": "x"})), None);
    }

    #[test]
    fn collection_or_scope_isolation_without_admin_on_community_warns_up_front() {
        let w = isolation_role_warning("collection", CE, Some(false)).unwrap();
        assert!(
            w.contains("collection") && w.contains("`admin`") && w.contains("13014"),
            "{w}"
        );
        assert!(isolation_role_warning("scope", CE, Some(false)).is_some());
        // Shared isolation, an admin user, unknown roles, or Enterprise: nothing to say.
        assert_eq!(isolation_role_warning("shared", CE, Some(false)), None);
        assert_eq!(isolation_role_warning("collection", CE, Some(true)), None);
        assert_eq!(isolation_role_warning("collection", CE, None), None);
        assert_eq!(
            isolation_role_warning("collection", CbCapabilities::ENTERPRISE, Some(false)),
            None
        );
    }

    #[test]
    fn a_denied_create_collection_gets_the_role_hint_and_other_denials_do_not() {
        let ddl = r#"authentication failure: {"extended_context":{"statement":"CREATE COLLECTION `b`.`data`.`t_1` IF NOT EXISTS"}}"#;
        assert!(
            missing_role_hint(&[13014], ddl)
                .unwrap()
                .contains("`admin`")
        );
        assert!(missing_role_hint(&[13014], &ddl.replace("COLLECTION", "SCOPE")).is_some());
        // The same code on a read, another code, or no code: no hint.
        let select = r#"authentication failure: {"extended_context":{"statement":"SELECT 1"}}"#;
        assert_eq!(missing_role_hint(&[13014], select), None);
        assert_eq!(missing_role_hint(&[12003], ddl), None);
        assert_eq!(missing_role_hint(&[], ddl), None);
    }

    #[test]
    fn the_vector_message_names_the_edition_and_the_way_out() {
        let m = vector_index_unsupported();
        assert!(m.contains("Enterprise Edition") && m.contains("Community"));
    }

    #[test]
    fn eventing_is_read_from_node_services() {
        // GET /pools/default/nodeServices: services per node, keyed by port name.
        let with = json!({"nodesExt": [
            {"services": {"kv": 11210, "mgmt": 8091, "eventingAdminPort": 8096}},
            {"services": {"kv": 11210, "mgmt": 8091}}]});
        let without = json!({"nodesExt": [
            {"services": {"kv": 11210, "mgmt": 8091, "n1ql": 8093, "indexAdmin": 9100}}]});
        assert_eq!(has_eventing_service(&with), Some(true));
        assert_eq!(has_eventing_service(&without), Some(false));
        assert_eq!(has_eventing_service(&json!({"nodesExt": []})), Some(false));
        assert_eq!(has_eventing_service(&json!({})), None);
    }

    #[test]
    fn a_cluster_without_eventing_warns_once_about_unreconciled_writes() {
        let w = eventing_warning(CE, None).unwrap();
        assert!(
            w.contains("Eventing")
                && w.contains("Couchbase Lite")
                && w.contains("Sync Gateway")
                && w.contains("not reconciled")
                && w.contains("Query")
                && w.contains("TTL"),
            "{w}"
        );
        // Enterprise with no eventing node: same consequence.
        assert!(eventing_warning(CbCapabilities::ENTERPRISE, Some(false)).is_some());
        // Eventing present, or Enterprise with the topology unreadable: silent.
        assert_eq!(
            eventing_warning(CbCapabilities::ENTERPRISE, Some(true)),
            None
        );
        assert_eq!(eventing_warning(CbCapabilities::ENTERPRISE, None), None);
        // CE needs no topology read to know.
        assert!(eventing_warning(CE, Some(false)).is_some());
    }

    #[test]
    fn account_rbac_is_attempted_on_enterprise_only() {
        assert!(account_rbac_supported(CbCapabilities::ENTERPRISE));
        assert!(!account_rbac_supported(CE));
    }

    #[test]
    fn requested_account_rbac_on_community_warns_once_that_isolation_is_logical() {
        let w = account_rbac_warning("scope", true, CE).unwrap();
        assert!(
            w.contains("logical") && w.contains("`admin`") && w.contains("xdb_acct_"),
            "{w}"
        );
        // Not requested, other isolation, or Enterprise: nothing to say.
        assert_eq!(account_rbac_warning("scope", false, CE), None);
        assert_eq!(account_rbac_warning("shared", true, CE), None);
        assert_eq!(
            account_rbac_warning("scope", true, CbCapabilities::ENTERPRISE),
            None
        );
    }

    #[test]
    fn a_replica_ddl_refused_as_enterprise_only_is_retried_without_replicas() {
        let err = "code 5000: cause code 3230 indexing.enterprise_only_feature: \
                   'Index Replica' is an enterprise level feature";
        let with = "CREATE INDEX `i` ON `b`.`s`.`c`(`a`) WITH {\"num_replica\": 1}";
        assert_eq!(
            replica_fallback(with, err, 1).as_deref(),
            Some("CREATE INDEX `i` ON `b`.`s`.`c`(`a`)")
        );
        let frag = "CREATE INDEX `i` ON `b`(`a`) WITH {\"defer_build\": true, \"num_replica\": 2}";
        assert_eq!(
            replica_fallback(frag, err, 2).as_deref(),
            Some("CREATE INDEX `i` ON `b`(`a`) WITH {\"defer_build\": true}")
        );
        // Not enterprise-only, no replicas asked, or no replica in the statement: no retry.
        assert_eq!(replica_fallback(with, "Index i already exists", 1), None);
        assert_eq!(replica_fallback(with, err, 0), None);
        assert_eq!(
            replica_fallback("CREATE INDEX `i` ON `b`(`a`)", err, 1),
            None
        );
    }

    #[test]
    fn only_a_create_index_statement_is_ever_rewritten() {
        // The error text echoes the statement. A data statement that carries a
        // caller-chosen name containing the replica fragment must never be rewritten
        // and re-run (review finding).
        let err = "enterprise_only_feature in 'x'";
        let del = "DELETE FROM `b`.`s`.`c` USE KEYS 'a\", \"num_replica\": 1'";
        assert_eq!(replica_fallback(del, err, 1), None);
        let upd = "UPDATE `b` SET v = ' WITH {\"num_replica\": 1}'";
        assert_eq!(replica_fallback(upd, err, 1), None);
        // A real CREATE INDEX, whatever its case or leading space, still is.
        let ci = "  create index `i` ON `b`(`a`) WITH {\"num_replica\": 1}";
        assert_eq!(
            replica_fallback(ci, err, 1).as_deref(),
            Some("  create index `i` ON `b`(`a`)")
        );
    }
}
