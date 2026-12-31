// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `CatalogStore`: IAM, admin users, settings, metrics, rate limiting.
//!
//! None of this carries DynamoDB semantics — it is the operational surface a
//! backend must provide before the server will boot. High volume, low difficulty,
//! and the obvious place to parallelise.

use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use extenddb_storage::authorization_store::*;
use extenddb_storage::error::StorageError;
use extenddb_storage::management_store::*;
use serde_json::Value;

/// Couchbase-backed `CatalogStore`.
#[derive(Debug, Clone)]
pub struct CouchbaseCatalogStore {
    pub(crate) conn: crate::conn::CouchbaseConn,
    /// The key holder the store and its credential store share (the catalog key
    /// or a key ring's data key); `None` for a store built without one, which
    /// writes no credential.
    pub(crate) keys: Option<std::sync::Arc<extenddb_storage::secret_keys::SecretKeys>>,
}

impl CouchbaseCatalogStore {
    pub fn new(conn: crate::conn::CouchbaseConn) -> Self {
        Self { conn, keys: None }
    }

    /// The same store holding `keys`.
    #[must_use]
    pub fn with_keys(
        mut self,
        keys: Option<std::sync::Arc<extenddb_storage::secret_keys::SecretKeys>>,
    ) -> Self {
        self.keys = keys;
        self
    }

    /// [`Self::ensure_catalog_collection`] for the migration module.
    pub(crate) async fn ensure_catalog_collection_pub(&self, name: &str) -> Result<(), OpError> {
        self.ensure_catalog_collection(name).await
    }

    /// Policies are stored per principal, keyed `{account_id}#{principal}`,
    /// with the IAM policy documents in a `documents` array.
    async fn policies_for(
        &self,
        account_id: &str,
        principal: &str,
    ) -> Result<Vec<String>, OpError> {
        self.policy_documents(&format!("{account_id}#{principal}"))
            .await
    }

    /// The flat policy-document strings at one policies key — what the policy
    /// evaluator consumes. A KV read, so authorization does not depend on the
    /// query service.
    async fn policy_documents(&self, key: &str) -> Result<Vec<String>, OpError> {
        policy_documents_from(
            key,
            self.conn
                .kv_get_auth(crate::conn::CATALOG_SCOPE, "policies", key)
                .await,
        )
    }

    /// Newer catalog collections (groups, roles, sessions) join
    /// `CATALOG_COLLECTIONS` for fresh inits; deployments initialised before
    /// then get them created on first WRITE — both statements are idempotent.
    async fn ensure_catalog_collection(&self, name: &str) -> Result<(), OpError> {
        let ks = self.conn.catalog(name);
        self.conn
            .ensure_collection(crate::conn::CATALOG_SCOPE, name)
            .await
            .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
        self.conn
            .exec(&format!(
                "CREATE PRIMARY INDEX IF NOT EXISTS ON {ks}{}",
                crate::conn::index_replica_with()
            ))
            .await
            .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
    }

    /// Read that treats a missing collection as absent data, so read paths
    /// (including per-request authorization) never issue DDL: the collection
    /// appears when something first writes to it.
    async fn rows_or_empty(&self, statement: &str) -> Result<Vec<Value>, OpError> {
        match self.conn.rows_consistent(statement).await {
            Ok(rows) => Ok(rows),
            Err(e) => {
                if is_keyspace_not_found(&e) {
                    Ok(Vec::new())
                } else {
                    Err(OpError::Internal(crate::conn::untagged(&e)))
                }
            }
        }
    }

    /// The metrics rows of one range, for the account when given.
    fn query_metrics_in(
        &self,
        start: time::OffsetDateTime,
        end: time::OffsetDateTime,
        account_id: Option<&str>,
        table_name: Option<&str>,
        metric: Option<&str>,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<MetricsRow>, OpError>> + Send>> {
        let (this, account, table, metric) = (
            self.clone(),
            account_id.map(str::to_string),
            table_name.map(str::to_string),
            metric.map(str::to_string),
        );
        Box::pin(async move {
            this.ensure_metrics_collection().await?;
            let mut preds = vec![format!(
                "m.`bucket` >= {} AND m.`bucket` <= {}",
                start.unix_timestamp(),
                end.unix_timestamp()
            )];
            if let Some(a) = &account {
                preds.push(format!("m.`account_id` = '{}'", crate::conn::escape(a)));
            }
            if let Some(t) = &table {
                preds.push(format!("m.`table_name` = '{}'", crate::conn::escape(t)));
            }
            if let Some(mt) = &metric {
                preds.push(format!("m.`metric` = '{}'", crate::conn::escape(mt)));
            }
            let rows = this
                .conn
                .rows_consistent(&format!(
                    "SELECT m.* FROM {} m WHERE {} ORDER BY m.`bucket`",
                    this.conn.catalog("metrics"),
                    preds.join(" AND ")
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                let ts = r.get("bucket").and_then(|v| v.as_i64()).unwrap_or_default();
                out.push(MetricsRow {
                    bucket: time::OffsetDateTime::from_unix_timestamp(ts)
                        .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?,
                    account_id: r
                        .get("account_id")
                        .and_then(|v| v.as_str())
                        .filter(|a| !a.is_empty())
                        .map(str::to_string),
                    metric: r
                        .get("metric")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    table_name: r
                        .get("table_name")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                    index_name: r
                        .get("index_name")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                    operation: r
                        .get("operation")
                        .and_then(|v| v.as_str())
                        .map(str::to_string),
                    sum: r.get("sum").and_then(|v| v.as_f64()).unwrap_or_default(),
                    count: r.get("count").and_then(|v| v.as_i64()).unwrap_or_default(),
                    min: r.get("min").and_then(|v| v.as_f64()).unwrap_or_default(),
                    max: r.get("max").and_then(|v| v.as_f64()).unwrap_or_default(),
                });
            }
            Ok(out)
        })
    }

    /// `(group_name, policy_document)` of every group the user belongs to,
    /// hardened for evaluation.
    async fn user_group_policies(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Result<Vec<(String, String)>, OpError> {
        // By key from the user doc's `groups` list, each group verified against
        // its group doc, so authorization needs neither the query nor the index
        // service. By scan only for a user doc without the list: memberships
        // from before it, until `migrate` records them.
        let groups = match self.listed_member_groups(account_id, user_name).await? {
            Some(groups) => groups,
            None => self.scanned_groups(account_id, user_name).await?,
        };
        let mut out = Vec::new();
        for g in groups.iter() {
            let docs = self
                .policy_documents(&Self::policy_key(account_id, "group", g))
                .await?;
            out.extend(
                harden_policies(docs, Some(user_name))
                    .into_iter()
                    .map(|d| (g.to_string(), d)),
            );
        }
        Ok(out)
    }

    /// Point read by key. KV first, so the authorization reads (boundaries,
    /// tags, resource tags) do not depend on the query service. A KV error —
    /// including a collection an older deployment has not created yet, which
    /// the SDK retries until its timeout — falls back to the query service,
    /// which reports a missing keyspace as absent data.
    async fn get_doc_or_none(&self, collection: &str, key: &str) -> Result<Option<Value>, OpError> {
        match self
            .conn
            .kv_get(crate::conn::CATALOG_SCOPE, collection, key)
            .await
        {
            Ok(doc) => return Ok(doc),
            Err(e) if !kv_error_falls_back_to_query(&e) => {
                return Err(OpError::Internal(crate::conn::untagged(&e)));
            }
            Err(e) => tracing::debug!(
                "catalog {collection} KV read of {key}: {e}; trying the query service"
            ),
        }
        Ok(self
            .rows_or_empty(&format!(
                "SELECT RAW d FROM {} d USE KEYS '{}'",
                self.conn.catalog(collection),
                crate::conn::escape(key)
            ))
            .await?
            .into_iter()
            .next())
    }

    /// [`Self::get_doc_or_none`] for a read that feeds no write (authorization):
    /// the replica-capable read, so with `EXTENDDB_AUTH_REPLICA_READ` on it
    /// survives the loss of the active node (H2). Same fallback rules.
    async fn get_doc_auth_or_none(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Option<Value>, OpError> {
        match self
            .conn
            .kv_get_auth(crate::conn::CATALOG_SCOPE, collection, key)
            .await
        {
            Ok(doc) => return Ok(doc),
            Err(e) if !kv_error_falls_back_to_query(&e) => {
                return Err(OpError::Internal(crate::conn::untagged(&e)));
            }
            Err(e) => tracing::debug!(
                "catalog {collection} KV read of {key}: {e}; trying the query service"
            ),
        }
        Ok(self
            .rows_or_empty(&format!(
                "SELECT RAW d FROM {} d USE KEYS '{}'",
                self.conn.catalog(collection),
                crate::conn::escape(key)
            ))
            .await?
            .into_iter()
            .next())
    }

    /// Read-modify-write one catalog document under CAS, so concurrent
    /// writers never lose each other's change (AU-47: a blind read → upsert
    /// dropped 10 of 12 parallel policy PUTs). `step` sees the current
    /// document (`None` if absent) and runs again after every lost race;
    /// bounded by [`CATALOG_CAS_DEADLINE`].
    async fn cas_update<F>(&self, collection: &str, key: &str, mut step: F) -> Result<(), OpError>
    where
        F: FnMut(Option<Value>) -> Result<CasStep, OpError> + Send,
    {
        let scope = crate::conn::CATALOG_SCOPE;
        let internal = |e: StorageError| OpError::Internal(crate::conn::untagged(&e));
        let deadline = std::time::Instant::now() + CATALOG_CAS_DEADLINE;
        let mut attempt = 0usize;
        loop {
            if attempt > 0 {
                catalog_cas_backoff(attempt - 1).await;
            }
            let current = self
                .conn
                .kv_get_cas(scope, collection, key)
                .await
                .map_err(internal)?;
            let (doc, cas) = match current {
                Some((d, c)) => (Some(d), Some(c)),
                None => (None, None),
            };
            let done = match (step(doc)?, cas) {
                (CasStep::Keep, _) | (CasStep::Remove, None) => true,
                (CasStep::Put(v), Some(cas)) => self
                    .conn
                    .kv_replace_cas(scope, collection, key, &v, cas)
                    .await
                    .map_err(internal)?,
                (CasStep::Put(v), None) => self
                    .conn
                    .kv_insert(scope, collection, key, &v)
                    .await
                    .map_err(internal)?,
                (CasStep::Remove, Some(cas)) => self
                    .conn
                    .kv_remove_cas_strict(scope, collection, key, cas)
                    .await
                    .map_err(internal)?,
            };
            if done {
                return Ok(());
            }
            attempt += 1;
            if std::time::Instant::now() >= deadline {
                return Err(OpError::Internal(format!(
                    "catalog {collection} update of {key}: CAS contention did not converge \
                     within {CATALOG_CAS_DEADLINE:?}"
                )));
            }
        }
    }

    /// Names of the groups of `account_id` whose `members` list `user_name`, by
    /// a scan of `catalog.groups` — so it needs the query service and that
    /// collection's primary index. Authorization uses it only for a user doc
    /// with no `groups` list yet; `migrate` uses it to record that list.
    pub(crate) async fn scanned_groups(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Result<Vec<String>, OpError> {
        Ok(self
            .rows_or_empty(&format!(
                "SELECT RAW g.`group_name` FROM {} g WHERE g.`account_id` = '{}' \
                 AND ARRAY_CONTAINS(g.`members`, '{}')",
                self.conn.catalog("groups"),
                crate::conn::escape(account_id),
                crate::conn::escape(user_name)
            ))
            .await?
            .into_iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect())
    }

    /// The user's groups by key, without the query or index service: the
    /// `groups` list on the user doc, each group kept only if its group doc
    /// lists the user ([`verified_groups`]); no groups when there is no user
    /// doc ([`group_list_from`]). `None` when the user doc has no list, for
    /// the caller to scan instead. A failed read is an error, never "no
    /// groups".
    async fn listed_member_groups(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Result<Option<Vec<String>>, OpError> {
        let scope = crate::conn::CATALOG_SCOPE;
        let user_key = format!("{account_id}#{user_name}");
        let Some(listed) = group_list_from(
            &user_key,
            self.conn.kv_get_auth(scope, "users", &user_key).await,
        )?
        else {
            return Ok(None);
        };
        let reads = listed.iter().map(|g| {
            let key = format!("{account_id}#{g}");
            async move {
                self.conn
                    .kv_get_auth(scope, "groups", &key)
                    .await
                    .map_err(|e| {
                        OpError::Internal(format!(
                            "group read of {key}: {}",
                            crate::conn::untagged(&e)
                        ))
                    })
            }
        });
        let docs = futures::future::try_join_all(reads).await?;
        Ok(Some(verified_groups(
            user_name,
            listed.into_iter().zip(docs).collect(),
        )))
    }

    /// AddUserToGroup's first write (CAS): put `group` on the user's `groups`
    /// list and record the add as in flight (`groups_adding`, keyed by `op`)
    /// BEFORE the group doc's `members` gains the user. While that marker is
    /// fresh, no unlisting (`unlist_group`) takes the group off the list and a
    /// `migrate` backfill lists it, so the list never misses a group whose
    /// members list the user, even if this add stops before
    /// [`Self::finish_adding`] (a crash, a failed write). A missing user, or
    /// one a DeleteUser is deleting ([`being_deleted`]), is NotFound. A doc
    /// with no list keeps none ([`with_add_marker`]).
    async fn mark_adding(
        &self,
        account_id: &str,
        user_name: &str,
        group: &str,
        op: &str,
    ) -> Result<(), OpError> {
        let now = unix_now();
        self.cas_update("users", &format!("{account_id}#{user_name}"), |doc| {
            let doc = doc
                .filter(|d| !being_deleted(d, now))
                .ok_or_else(|| OpError::NotFound("IAM user not found".to_string()))?;
            with_add_marker(doc, group, op, now)
                .map(CasStep::Put)
                .ok_or_else(|| {
                    OpError::Internal(format!("IAM user {account_id}/{user_name}: not an object"))
                })
        })
        .await
    }

    /// AddUserToGroup's last write (CAS): list `group` again (a racing
    /// RemoveUserFromGroup of the same user may have taken it off before this
    /// add's marker), drop this add's marker and any marker past
    /// [`ADD_MARKER_TTL`] ([`with_add_done`]). A user deleted meanwhile is
    /// left deleted.
    async fn finish_adding(
        &self,
        account_id: &str,
        user_name: &str,
        group: &str,
        op: &str,
    ) -> Result<(), OpError> {
        let now = unix_now();
        self.cas_update("users", &format!("{account_id}#{user_name}"), |doc| {
            let Some(doc) = doc else {
                return Ok(CasStep::Keep);
            };
            let (doc, changed) = with_add_done(doc, group, op, now);
            Ok(if changed {
                CasStep::Put(doc)
            } else {
                CasStep::Keep
            })
        })
        .await
    }

    /// Take `group` off the user's `groups` list — unless an AddUserToGroup of
    /// that group is in flight (a fresh `groups_adding` marker) or the group
    /// doc lists the user (again). The user doc is read first and replaced at
    /// that CAS, with the group doc read in between. A racing add writes its
    /// marker before its group-doc write ([`Self::mark_adding`]): if the marker
    /// is already there this leaves the listing, and if it lands after the read
    /// it moves the CAS, so this re-reads and sees it. A group whose members
    /// list the user therefore never leaves the list, even if the add stops
    /// after its group-doc write.
    async fn unlist_group(
        &self,
        account_id: &str,
        user_name: &str,
        group: &str,
    ) -> Result<(), OpError> {
        let scope = crate::conn::CATALOG_SCOPE;
        let internal = |e: StorageError| OpError::Internal(crate::conn::untagged(&e));
        let (user_key, group_key) = (
            format!("{account_id}#{user_name}"),
            format!("{account_id}#{group}"),
        );
        let deadline = std::time::Instant::now() + CATALOG_CAS_DEADLINE;
        let mut attempt = 0usize;
        loop {
            if attempt > 0 {
                catalog_cas_backoff(attempt - 1).await;
            }
            let Some((doc, cas)) = self
                .conn
                .kv_get_cas(scope, "users", &user_key)
                .await
                .map_err(internal)?
            else {
                return Ok(());
            };
            if adding_groups(&doc, unix_now()).iter().any(|g| g == group) {
                return Ok(());
            }
            let (doc, changed) = without_listed_group(doc, group);
            if !changed {
                return Ok(());
            }
            let group_doc = self
                .conn
                .kv_get(scope, "groups", &group_key)
                .await
                .map_err(internal)?;
            if group_doc.is_some_and(|d| lists_member(&d, user_name)) {
                return Ok(());
            }
            if self
                .conn
                .kv_replace_cas(scope, "users", &user_key, &doc, cas)
                .await
                .map_err(internal)?
            {
                return Ok(());
            }
            attempt += 1;
            if std::time::Instant::now() >= deadline {
                return Err(OpError::Internal(format!(
                    "catalog users update of {user_key}: CAS contention did not converge \
                     within {CATALOG_CAS_DEADLINE:?}"
                )));
            }
        }
    }

    /// The rest of `delete_user`, once the user doc carries `deleting_at`.
    /// The cascade of DeleteUser `by`, whose mark (`deleting_by`) is on the user doc.
    async fn delete_marked_user(
        &self,
        account_id: &str,
        user_name: &str,
        by: &str,
    ) -> Result<(), OpError> {
        let (account_id, user_name) = (account_id.to_string(), user_name.to_string());
        let Some(user_doc) = self
            .user_doc_without_adds_in_flight(&account_id, &user_name)
            .await?
        else {
            return Err(OpError::NotFound("IAM user not found".to_string()));
        };
        // Cascade, as the server's delete handler expects of the store:
        // the user's group memberships, access keys and policy document go
        // with the user, so a deleted user's credentials stop
        // authenticating as soon as the caches let go of them, and a
        // re-created user of the same name inherits no group (AU-37).
        // Every group the scan finds, every group the user doc lists, and
        // the group of every add marker left on it.
        let mut groups = self.groups_of(&account_id, &user_name).await?;
        let listed = listed_groups(&user_doc).unwrap_or_default();
        let mut touched = std::collections::HashSet::new();
        for g in listed.into_iter().chain(marked_groups(&user_doc)) {
            let key = format!("{account_id}#{g}");
            touched.insert(key.clone());
            if !groups.contains(&key) {
                groups.push(key);
            }
        }
        for group in groups {
            let bump = touched.contains(&group);
            self.cas_update("groups", &group, |doc| {
                Ok(cascade_group_step(doc, &user_name, bump))
            })
            .await?;
        }
        // Every write below is a CAS write of a doc just read, like the group
        // writes above: `delete_user`'s timeout can abandon one in flight, and
        // it must then fail against any write made after the call gave up,
        // never undo it. The access keys are those listed now, each removed by
        // CAS: a key created later is not in the list, so it is never revoked
        // here, and `create_access_key` takes back a key it created once this
        // listing could have missed it (the user marked as being deleted).
        let keys = self
            .conn
            .rows_consistent(&format!(
                "SELECT RAW META(k).id FROM {} k WHERE k.`account_id` = '{}' AND k.`principal_name` = '{}'",
                self.conn.catalog("access_keys"),
                crate::conn::escape(&account_id),
                crate::conn::escape(&user_name)
            ))
            .await
            .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
        for key_id in keys.iter().filter_map(Value::as_str) {
            self.cas_update("access_keys", key_id, |doc| {
                Ok(owned_key_removal_step(doc, &account_id, &user_name))
            })
            .await?;
        }
        fault_point!("iam_delete_user_after_key_sweep");
        // A failed policy delete must fail the call with the user still in place:
        // swallowing it let a re-created user of the same name inherit the old
        // inline policies (R1B-07). A CAS remove: a PutUserPolicy made after the
        // call gave up moves the doc's CAS, so a late remove cannot erase it.
        policy_delete_outcome(
            self.cas_update(
                "policies",
                &Self::policy_key(&account_id, "user", &user_name),
                |_| Ok(CasStep::Remove),
            )
            .await
            .map_err(|e| format!("{e:?}")),
        )?;
        // Last, the user doc: a CAS remove that only this call's own mark allows
        // ([`final_user_removal_step`]). `delete_user`'s timeout can abandon it
        // in flight; it then lands only before that call clears the mark, since
        // clearing moves the doc's CAS. A late remove fails instead of deleting a
        // user whom AddUserToGroup can reach again, which would leave a
        // membership behind for a re-created user of the same name.
        let key = format!("{account_id}#{user_name}");
        self.cas_update("users", &key, |doc| final_user_removal_step(doc, by))
            .await?;
        fault_point!("iam_delete_user_after_user_row");
        Ok(())
    }

    /// The user doc (KV) once no AddUserToGroup marker on it may still have
    /// its member write ahead or pending ([`adds_in_flight`]); `None` if the
    /// doc is gone. Markers only age, so this waits at most
    /// ADD_WRITE_WINDOW plus ADD_CLOCK_MARGIN, and gives up (with a warning)
    /// a little after that against a marker stamped by a clock far ahead.
    async fn user_doc_without_adds_in_flight(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Result<Option<Value>, OpError> {
        let key = format!("{account_id}#{user_name}");
        let limit = std::time::Instant::now()
            + ADD_WRITE_WINDOW
            + Duration::from_secs(ADD_CLOCK_MARGIN + 5);
        loop {
            let doc = self
                .conn
                .kv_get(crate::conn::CATALOG_SCOPE, "users", &key)
                .await
                .map_err(|e| {
                    OpError::Internal(format!("user read of {key}: {}", crate::conn::untagged(&e)))
                })?;
            let Some(doc) = doc else { return Ok(None) };
            if !adds_in_flight(&doc, unix_now()) {
                return Ok(Some(doc));
            }
            if std::time::Instant::now() >= limit {
                tracing::warn!(
                    "DeleteUser {key}: an AddUserToGroup marker is still fresh after the add window; deleting anyway"
                );
                return Ok(Some(doc));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// The user docs (keys) `migrate` gives a `groups` list or completes one
    /// ([`users_needing_group_list`]): no list, one [`listed_groups`] rejects
    /// (read by scan), or a well-formed list missing a group whose doc lists
    /// the user. The last is what an AddUserToGroup served by a release
    /// without the list leaves (a rolling upgrade's old pods): authorization
    /// would miss that group, Deny included, until the list is completed.
    async fn users_needing_group_list(&self) -> Result<Vec<String>, OpError> {
        let users = self
            .rows_or_empty(&format!(
                "SELECT META(u).id AS id, u.`account_id` AS a, u.`user_name` AS n, u.`groups` AS g FROM {} u",
                self.conn.catalog("users")
            ))
            .await?;
        let groups = self
            .rows_or_empty(&format!(
                "SELECT g.`account_id` AS a, g.`group_name` AS n, g.`members` AS m FROM {} g",
                self.conn.catalog("groups")
            ))
            .await?;
        Ok(users_needing_group_list(&users, &groups))
    }

    /// How many user docs `migrate`'s backfill has left to list or complete.
    pub(crate) async fn count_users_needing_group_list(&self) -> Result<i64, OpError> {
        Ok(self.users_needing_group_list().await?.len() as i64)
    }

    /// `migrate`: give every user doc without a `groups` list the list of the
    /// groups whose `members` name the user, and add to a well-formed list
    /// any such group it misses ([`Self::users_needing_group_list`]), so
    /// authorization reads them by key. Each write is a CAS replace of the
    /// doc that was read, and the scan (at request_plus) runs after that
    /// read. The list also takes the group of every fresh in-flight
    /// AddUserToGroup marker on the doc. An add racing this writes its marker
    /// before its group-doc write, so either the marker is in the doc read,
    /// or it moves the CAS and the doc is re-read. A list only ever gains
    /// groups here: an extra listing is ignored by authorization. A deleted
    /// user is skipped, never re-created. Idempotent; a doc left without a
    /// list is still read by scan.
    pub(crate) async fn backfill_group_lists(&self) -> Result<GroupListBackfill, OpError> {
        let scope = crate::conn::CATALOG_SCOPE;
        let internal = |e: StorageError| OpError::Internal(crate::conn::untagged(&e));
        let ids = self.users_needing_group_list().await?;
        let mut done = GroupListBackfill::default();
        for id in &ids {
            let mut settled = false;
            // A well-formed list that is short, rather than missing or malformed:
            // authorization trusts it without a scan, so leaving it is not safe.
            let mut short = false;
            for _ in 0..5 {
                let Some((doc, cas)) = self
                    .conn
                    .kv_get_cas(scope, "users", id)
                    .await
                    .map_err(internal)?
                else {
                    settled = true; // deleted meanwhile
                    break;
                };
                if !doc.is_object() {
                    done.skipped += 1;
                    settled = true;
                    break;
                }
                let field = |k: &str| doc.get(k).and_then(Value::as_str).map(str::to_string);
                let (Some(account_id), Some(user_name)) = (field("account_id"), field("user_name"))
                else {
                    done.skipped += 1;
                    settled = true;
                    break;
                };
                if format!("{account_id}#{user_name}") != *id {
                    done.skipped += 1;
                    settled = true;
                    break;
                }
                // The scan, plus the groups of any add in flight: its member
                // write may land after the scan, and the add may stop before
                // it lists the group itself.
                let mut groups = self.scanned_groups(&account_id, &user_name).await?;
                groups.extend(adding_groups(&doc, unix_now()));
                short = listed_groups(&doc).is_some();
                let Some(next) = with_group_list(doc, groups) else {
                    settled = true; // its list already holds every group
                    break;
                };
                if self
                    .conn
                    .kv_replace_cas(scope, "users", id, &next, cas)
                    .await
                    .map_err(internal)?
                {
                    if short {
                        done.completed += 1;
                    } else {
                        done.recorded += 1;
                    }
                    settled = true;
                    break;
                }
            }
            if !settled {
                if short {
                    done.short_left += 1;
                } else {
                    done.lost_race += 1;
                }
            }
        }
        Ok(done)
    }

    /// Group docs (keys) of `account_id` that list `user_name` as a member.
    async fn groups_of(&self, account_id: &str, user_name: &str) -> Result<Vec<String>, OpError> {
        Ok(self
            .rows_or_empty(&format!(
                "SELECT RAW META(g).id FROM {} g WHERE g.`account_id` = '{}' \
                 AND ARRAY_CONTAINS(g.`members`, '{}')",
                self.conn.catalog("groups"),
                crate::conn::escape(account_id),
                crate::conn::escape(user_name)
            ))
            .await?
            .into_iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect())
    }

    /// Statement that tolerates a collection an older deployment has not
    /// created yet (nothing to delete there).
    async fn exec_or_absent(&self, statement: &str) -> Result<(), OpError> {
        match self.conn.exec_durable(statement).await {
            Ok(()) => Ok(()),
            Err(e) => {
                if is_keyspace_not_found(&e) {
                    Ok(())
                } else {
                    Err(OpError::Internal(crate::conn::untagged(&e)))
                }
            }
        }
    }

    /// Delete every session issued for a role (AU-38): they must not outlive
    /// the role, nor come back with a re-created role of the same name.
    async fn delete_role_sessions(&self, account_id: &str, role_name: &str) -> Result<(), OpError> {
        self.exec_or_absent(&format!(
            "DELETE FROM {} s WHERE s.`account_id` = '{}' AND s.`role_name` = '{}'",
            self.conn.catalog("sessions"),
            crate::conn::escape(account_id),
            crate::conn::escape(role_name)
        ))
        .await
    }

    /// Set (`Some`) or clear (`None`) the `boundary` field on a principal doc.
    /// Merge tags into a principal doc's `tags` map (the store for
    /// `aws:PrincipalTag/*` conditions). Mirrors `set_boundary`: one field on
    /// the same catalog doc.
    async fn add_principal_tags(
        &self,
        collection: &str,
        key: &str,
        tags: &[(String, String)],
        missing: &str,
    ) -> Result<(), OpError> {
        self.cas_update(collection, key, |doc| {
            let Some(mut doc) = doc else {
                return Err(OpError::NotFound(missing.to_string()));
            };
            if let Some(obj) = doc.as_object_mut() {
                let map = obj
                    .entry("tags")
                    .or_insert_with(|| Value::Object(serde_json::Map::new()));
                if let Some(m) = map.as_object_mut() {
                    for (k, v) in tags {
                        m.insert(k.clone(), Value::String(v.clone()));
                    }
                }
            }
            Ok(CasStep::Put(doc))
        })
        .await
    }

    /// Remove tag keys from a principal doc's `tags` map.
    async fn remove_principal_tags(
        &self,
        collection: &str,
        key: &str,
        keys: &[String],
        missing: &str,
    ) -> Result<(), OpError> {
        self.cas_update(collection, key, |doc| {
            let Some(mut doc) = doc else {
                return Err(OpError::NotFound(missing.to_string()));
            };
            if let Some(m) = doc.get_mut("tags").and_then(|v| v.as_object_mut()) {
                for k in keys {
                    m.remove(k);
                }
            }
            Ok(CasStep::Put(doc))
        })
        .await
    }

    /// A principal doc's tags as `(key, value)` pairs; empty if the doc or the
    /// `tags` field is absent (so authz reads never fail on a missing tag map).
    async fn read_principal_tags(
        &self,
        collection: &str,
        key: &str,
    ) -> Result<Vec<(String, String)>, OpError> {
        Ok(self
            .get_doc_auth_or_none(collection, key)
            .await?
            .map(|d| Self::tags_from(d.get("tags")))
            .unwrap_or_default())
    }

    async fn set_boundary(
        &self,
        collection: &str,
        key: &str,
        boundary: Option<Value>,
        missing: &str,
    ) -> Result<(), OpError> {
        if let Some(b) = &boundary {
            validate_policy_document(b)?;
        }
        self.cas_update(collection, key, |doc| {
            boundary_step(doc, boundary.as_ref(), missing)
        })
        .await
    }

    /// AWS-style session/tag lists (`[{Key, Value}]` or a flat object) as pairs.
    fn tags_from(v: Option<&Value>) -> Vec<(String, String)> {
        match v {
            Some(Value::Array(a)) => a
                .iter()
                .filter_map(|t| {
                    Some((
                        t.get("Key")?.as_str()?.to_string(),
                        t.get("Value")?.as_str()?.to_string(),
                    ))
                })
                .collect(),
            Some(Value::Object(o)) => o
                .iter()
                .filter_map(|(k, v)| Some((k.clone(), v.as_str()?.to_string())))
                .collect(),
            _ => Vec::new(),
        }
    }

    fn now() -> f64 {
        crate::clock::unix_secs()
    }

    /// The secret sealed by the shared key holder, base64, bound as that key
    /// mode binds it. Fails loudly without a key: a credential is never written
    /// plaintext.
    async fn encrypt_access_key_secret(
        &self,
        access_key_id: &str,
        account_id: &str,
        principal_name: &str,
        secret: &str,
    ) -> Result<String, OpError> {
        use base64::Engine as _;
        let keys = extenddb_storage::secret_keys::require_keys(self.keys.as_deref())?;
        let row = extenddb_storage::secret_keys::SecretRow::access_key(
            access_key_id,
            account_id,
            principal_name,
        );
        let sealed = keys.encrypt(&row, secret).map_err(|e| {
            OpError::Internal(format!(
                "cannot encrypt access key secret: {}",
                crate::conn::untagged(&e)
            ))
        })?;
        Ok(base64::engine::general_purpose::STANDARD.encode(sealed))
    }

    /// `created_at` (epoch seconds) from a catalog doc, as the trait's type.
    fn created_at(doc: &Value) -> time::OffsetDateTime {
        time::OffsetDateTime::from_unix_timestamp(
            doc.get("created_at")
                .and_then(|v| v.as_f64())
                .unwrap_or(0.0) as i64,
        )
        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH)
    }

    /// A catalog doc's `created_at` (epoch seconds) as an RFC 3339 UTC string —
    /// the shape the authorization store's creation-time lookups return. It feeds
    /// a principal's `aws:userid` derivation (user/role) and `aws:TokenIssueTime`
    /// (session). `None` if the field is absent or cannot be represented, which
    /// the IAM condition evaluator treats as "unknown" rather than matching.
    fn created_at_rfc3339(doc: &Value) -> Option<String> {
        let secs = doc.get("created_at").and_then(|v| v.as_f64())? as i64;
        time::OffsetDateTime::from_unix_timestamp(secs)
            .ok()?
            .format(&time::format_description::well_known::Rfc3339)
            .ok()
    }

    /// Key of a principal's policy document. Users keep the bare
    /// `{account}#{name}` key because the SigV4 authorization path
    /// (`fetch_user_policies` → `policies_for`) and the demo seed both use
    /// exactly that; other principal types carry the type in the key so
    /// same-named principals cannot collide.
    fn policy_key(account_id: &str, principal_type: &str, principal_name: &str) -> String {
        if principal_type == "user" {
            format!("{account_id}#{principal_name}")
        } else {
            format!("{account_id}#{principal_type}#{principal_name}")
        }
    }

    /// The named entries of a policy document. Docs written before named
    /// policies existed (the demo seed) carry only `documents`; those get
    /// synthesized names so they list and delete like any other.
    fn policy_entries(doc: &Value) -> Vec<(String, Value, f64)> {
        if let Some(entries) = doc.get("policies").and_then(|v| v.as_array()) {
            return entries
                .iter()
                .map(|e| {
                    (
                        e.get("name")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string(),
                        e.get("document").cloned().unwrap_or(Value::Null),
                        e.get("created_at").and_then(|v| v.as_f64()).unwrap_or(0.0),
                    )
                })
                .collect();
        }
        doc.get("documents")
            .and_then(|v| v.as_array())
            .map(|a| {
                a.iter()
                    .enumerate()
                    .map(|(i, d)| {
                        let parsed = d
                            .as_str()
                            .and_then(|s| serde_json::from_str(s).ok())
                            .unwrap_or_else(|| d.clone());
                        (format!("policy-{}", i + 1), parsed, 0.0)
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Policy entries in the stored dual format: `policies` carries the
    /// named entries; `documents` stays the flat string array the
    /// authorization path evaluates.
    fn policy_doc(entries: &[(String, Value, f64)]) -> Value {
        let documents: Vec<Value> = entries
            .iter()
            .map(|(_, d, _)| Value::String(d.to_string()))
            .collect();
        let policies: Vec<Value> = entries
            .iter()
            .map(|(n, d, c)| serde_json::json!({"name": n, "document": d, "created_at": c}))
            .collect();
        serde_json::json!({ "documents": documents, "policies": policies })
    }

    /// Forget the failed logins of one sign-in name (`account_id/user_name`), or of every
    /// name of an account (`prefix`): a principal created under a name a deleted one
    /// held must start with none. A missing collection holds none.
    async fn clear_login_failures(&self, principal: &str, prefix: bool) -> Result<(), OpError> {
        local_login_failures().forget(principal, prefix);
        self.exec_or_absent(&login_failures_delete(
            &self.conn.catalog("login_attempts"),
            principal,
            prefix,
        ))
        .await
    }

    /// The policy every new IAM user is seeded with, named `SelfServicePolicy`: the
    /// user may manage its own access keys and password, and nothing else.
    fn self_service_policy(user_arn: &str) -> Value {
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": [
                    "iam:CreateAccessKey",
                    "iam:DeleteAccessKey",
                    "iam:ListAccessKeys",
                    "iam:ChangePassword"
                ],
                "Resource": user_arn,
            }]
        })
    }

    /// put_policy's CAS step: the stored doc with `name` added, or replaced
    /// in place (keeping its `created_at`).
    fn with_policy(doc: Option<Value>, name: &str, document: &Value, now: f64) -> CasStep {
        let mut entries = doc.map(|d| Self::policy_entries(&d)).unwrap_or_default();
        match entries.iter_mut().find(|(n, _, _)| n == name) {
            Some(entry) => entry.1 = document.clone(),
            None => entries.push((name.to_string(), document.clone(), now)),
        }
        CasStep::Put(Self::policy_doc(&entries))
    }

    /// delete_policy's CAS step: the stored doc without `name`, removed once
    /// empty; NotFound if `name` is not there.
    fn without_policy(doc: Option<Value>, name: &str) -> Result<CasStep, OpError> {
        let mut entries = doc
            .map(|d| Self::policy_entries(&d))
            .ok_or_else(|| OpError::NotFound("policy not found".to_string()))?;
        let before = entries.len();
        entries.retain(|(n, _, _)| n != name);
        if entries.len() == before {
            return Err(OpError::NotFound("policy not found".to_string()));
        }
        Ok(if entries.is_empty() {
            CasStep::Remove
        } else {
            CasStep::Put(Self::policy_doc(&entries))
        })
    }

    /// NotFound unless the principal a policy is attached to exists (AU-46):
    /// a policy planted on a missing name would be inherited by a later
    /// principal of that name.
    async fn require_principal(
        &self,
        account_id: &str,
        principal_type: &str,
        principal_name: &str,
    ) -> Result<(), OpError> {
        let (collection, missing) = match principal_type {
            "user" => ("users", "IAM user not found"),
            "group" => ("groups", "group not found"),
            "role" => ("roles", "role not found"),
            other => {
                return Err(OpError::Validation(format!(
                    "unknown principal type '{other}'"
                )));
            }
        };
        match self
            .get_doc_or_none(collection, &format!("{account_id}#{principal_name}"))
            .await?
        {
            Some(_) => Ok(()),
            None => Err(OpError::NotFound(missing.to_string())),
        }
    }

    async fn get_user_doc(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Result<Option<Value>, OpError> {
        self.conn
            .get(
                &self.conn.catalog("users"),
                &format!("{account_id}#{user_name}"),
            )
            .await
            .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
    }

    async fn accounts_rows(
        &self,
        only: Option<&str>,
    ) -> Result<Vec<(String, String, time::OffsetDateTime)>, OpError> {
        let filter = match only {
            Some(id) => format!("WHERE a.`account_id` = '{}'", crate::conn::escape(id)),
            None => String::new(),
        };
        let rows = self
            .conn
            .rows_consistent(&format!(
                "SELECT a.`account_id` AS id, a.`name` AS name, a.`created_at` AS created_at \
                 FROM {} a {filter} ORDER BY a.`account_id`",
                self.conn.catalog("accounts")
            ))
            .await
            .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
        Ok(rows
            .into_iter()
            .map(|r| {
                (
                    r.get("id")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    r.get("name")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    Self::created_at(&r),
                )
            })
            .collect())
    }

    async fn account_exists(&self, account_id: &str) -> Result<bool, OpError> {
        // By field, not key: the bootstrap's default account is keyed by name.
        let rows = self
            .conn
            .rows_consistent(&format!(
                "SELECT RAW 1 FROM {} a WHERE a.`account_id` = '{}' LIMIT 1",
                self.conn.catalog("accounts"),
                crate::conn::escape(account_id)
            ))
            .await
            .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
        Ok(!rows.is_empty())
    }
}

// -------------------------------------------------------------- ManagementStore (46)
impl ManagementStore for CouchbaseCatalogStore {
    fn read_secret_page(
        &self,
        table: extenddb_storage::secret_keys::SecretTable,
        page: Option<&str>,
        page_size: usize,
    ) -> Pin<Box<dyn Future<Output = Result<SecretPage, OpError>> + Send>> {
        let (conn, page) = (self.conn.clone(), page.map(str::to_string));
        Box::pin(async move {
            crate::secrets::read_secret_page(&conn, table, page.as_deref(), page_size).await
        })
    }

    fn write_secrets(
        &self,
        table: extenddb_storage::secret_keys::SecretTable,
        rows: &[SecretWrite],
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (conn, rows) = (self.conn.clone(), rows.to_vec());
        Box::pin(async move { crate::secrets::write_secrets(&conn, table, &rows).await })
    }

    fn delete_secrets(
        &self,
        table: extenddb_storage::secret_keys::SecretTable,
        keys: &[String],
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (conn, keys) = (self.conn.clone(), keys.to_vec());
        Box::pin(async move { crate::secrets::delete_secrets(&conn, table, &keys).await })
    }

    /// Delete the settings document `key`; an absent one is not an error
    /// (a key-value delete would report it, so this is the statement form).
    fn delete_setting(
        &self,
        key: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (conn, key) = (self.conn.clone(), key.to_string());
        Box::pin(async move {
            conn.delete(&conn.catalog("settings"), &key)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
        })
    }

    fn create_account(
        &self,
        account_id: &str,
        account_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, id, name) = (
            self.clone(),
            account_id.to_string(),
            account_name.to_string(),
        );
        Box::pin(async move {
            if this.account_exists(&id).await? {
                return Err(OpError::AlreadyExists(format!(
                    "account {id} already exists"
                )));
            }
            let created = this
                .conn
                .insert_new(
                    &this.conn.catalog("accounts"),
                    &id,
                    &serde_json::json!({"account_id": id, "name": name, "created_at": Self::now()}),
                )
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            if !created {
                return Err(OpError::AlreadyExists(format!(
                    "account {id} already exists"
                )));
            }
            Ok(())
        })
    }

    fn delete_account(
        &self,
        account_id: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, id) = (self.clone(), account_id.to_string());
        Box::pin(async move {
            if !this.account_exists(&id).await? {
                return Err(OpError::NotFound(format!("account {id} not found")));
            }
            // The trait contract (and the reference backends): refuse while
            // the account owns tables. Its backups count too — they are listed
            // per account id, so a re-created account would inherit them.
            let a = crate::conn::escape(&id);
            let owns = |ks: String, pred: String| {
                let conn = this.conn.clone();
                async move {
                    conn.rows_consistent(&format!("SELECT RAW 1 FROM {ks} d WHERE {pred} LIMIT 1"))
                        .await
                        .map(|r| !r.is_empty())
                        .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
                }
            };
            if owns(
                this.conn.catalog("tables"),
                format!("META(d).id >= '{a}#' AND META(d).id < '{a}$'"),
            )
            .await?
            {
                return Err(OpError::HasDependents(
                    "Cannot delete account with existing tables. Delete all tables first."
                        .to_string(),
                ));
            }
            if owns(
                this.conn.catalog("backups"),
                format!("d.`account_id` = '{a}' AND d.`backup_status` != 'DELETED'"),
            )
            .await?
            {
                return Err(OpError::HasDependents(
                    "Cannot delete account with existing backups. Delete all backups first."
                        .to_string(),
                ));
            }
            // The account's Couchbase user and its password document go before
            // anything else is deleted. A failure fails the delete (the account
            // doc is still there, so the caller simply retries): the smaller
            // option than a retry queue, and it never leaves a user that a
            // re-created account id would hand to the old tenant.
            let pw_key = format!("{}{id}", crate::bootstrap::RBAC_PASSWORD_KEY_PREFIX);
            let has_doc = this
                .conn
                .kv_get(crate::conn::CATALOG_SCOPE, "settings", &pw_key)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .is_some();
            if let Some(user) = crate::bootstrap::account_rbac_user_to_drop(&id, has_doc) {
                crate::conn::rbac_drop_user(&user).await.map_err(|e| {
                    tracing::error!(
                        "DeleteAccount {id}: dropping Couchbase user `{user}` failed: {e}"
                    );
                    OpError::Internal(format!(
                        "could not drop the account's Couchbase user `{user}` ({e}); \
                         the account was not deleted, retry once the RBAC admin is reachable"
                    ))
                })?;
                this.conn
                    .kv_remove(crate::conn::CATALOG_SCOPE, "settings", &pw_key)
                    .await
                    .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            }
            // Everything the account owns goes with it (AU-35/36): its keys and
            // sessions stop authenticating, and a re-created account starts
            // empty. Dependents first, the account doc last, so a cascade that
            // fails part-way is finished by a retry.
            for statement in account_cascade(|c| this.conn.catalog(c), &id) {
                this.exec_or_absent(&statement).await?;
            }
            // The failed logins of every user of the account (names `<id>/...`), and of
            // no other account.
            this.clear_login_failures(&id, true).await?;
            Ok(())
        })
    }

    fn list_all_accounts(
        &self,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Vec<(std::string::String, std::string::String)>, OpError>>
                + Send,
        >,
    > {
        let this = self.clone();
        Box::pin(async move {
            Ok(this
                .accounts_rows(None)
                .await?
                .into_iter()
                .map(|(id, name, _)| (id, name))
                .collect())
        })
    }

    fn default_account_id(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Option<std::string::String>, OpError>> + Send>> {
        let this = self.clone();
        Box::pin(async move {
            // The bootstrap writes the default account under the key "default".
            let doc = this
                .conn
                .get(&this.conn.catalog("accounts"), "default")
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            if let Some(id) = doc
                .as_ref()
                .and_then(|d| d.get("account_id"))
                .and_then(|v| v.as_str())
            {
                return Ok(Some(id.to_string()));
            }
            Ok(this
                .accounts_rows(None)
                .await?
                .into_iter()
                .next()
                .map(|(id, _, _)| id))
        })
    }

    fn list_all_accounts_full(
        &self,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        Vec<(
                            std::string::String,
                            std::string::String,
                            time::OffsetDateTime,
                        )>,
                        OpError,
                    >,
                > + Send,
        >,
    > {
        let this = self.clone();
        Box::pin(async move { this.accounts_rows(None).await })
    }

    fn list_accounts_for(
        &self,
        account_id: &str,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<Vec<(std::string::String, std::string::String)>, OpError>>
                + Send,
        >,
    > {
        let (this, id) = (self.clone(), account_id.to_string());
        Box::pin(async move {
            Ok(this
                .accounts_rows(Some(&id))
                .await?
                .into_iter()
                .map(|(id, name, _)| (id, name))
                .collect())
        })
    }

    fn get_account_detail(
        &self,
        account_id: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<AccountDetail>, OpError>> + Send>> {
        let (this, id) = (self.clone(), account_id.to_string());
        Box::pin(async move {
            let mut rows = this.accounts_rows(Some(&id)).await?;
            let Some((_, account_name, _)) = rows.pop() else {
                return Ok(None);
            };
            let users = this
                .conn
                .rows_consistent(&format!(
                    "SELECT RAW u.`user_name` FROM {} u WHERE u.`account_id` = '{}' \
                     ORDER BY u.`user_name`",
                    this.conn.catalog("users"),
                    crate::conn::escape(&id)
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .into_iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect();
            let groups = this
                .conn
                .rows_consistent(&format!(
                    "SELECT RAW g.`group_name` FROM {} g WHERE g.`account_id` = '{}' \
                     ORDER BY g.`group_name`",
                    this.conn.catalog("groups"),
                    crate::conn::escape(&id)
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .into_iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect();
            let roles = this
                .conn
                .rows_consistent(&format!(
                    "SELECT RAW r.`role_name` FROM {} r WHERE r.`account_id` = '{}' \
                     ORDER BY r.`role_name`",
                    this.conn.catalog("roles"),
                    crate::conn::escape(&id)
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .into_iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect();
            Ok(Some(AccountDetail {
                account_name,
                users,
                groups,
                roles,
            }))
        })
    }

    fn dashboard_counts(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<(i64, i64), OpError>> + Send>> {
        let this = self.clone();
        Box::pin(async move {
            let count = |ks: String| {
                let conn = this.conn.clone();
                async move {
                    conn.rows_consistent(&format!("SELECT RAW COUNT(*) FROM {ks}"))
                        .await
                        .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
                        .map(|r| r.first().and_then(|v| v.as_i64()).unwrap_or(0))
                }
            };
            let accounts = count(this.conn.catalog("accounts")).await?;
            let tables = count(this.conn.catalog("tables")).await?;
            Ok((accounts, tables))
        })
    }

    fn create_user(
        &self,
        account_id: &str,
        user_name: &str,
        password_hash: Option<&str>,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, account_id, user_name) =
            (self.clone(), account_id.to_string(), user_name.to_string());
        let password_hash = password_hash.map(str::to_string);
        Box::pin(async move {
            if !this.account_exists(&account_id).await? {
                return Err(OpError::NotFound(format!("account {account_id} not found")));
            }
            let doc = serde_json::json!({
                "account_id": account_id,
                "user_name": user_name,
                "user_arn": format!("arn:aws:iam::{account_id}:user/{user_name}"),
                "password_hash": password_hash,
                "created_at": Self::now(),
                // The groups the user is added to, read by key at
                // authorization (`listed_member_groups`).
                "groups": [],
            });
            let created = this
                .conn
                .insert_new(
                    &this.conn.catalog("users"),
                    &format!("{account_id}#{user_name}"),
                    &doc,
                )
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            if !created {
                return Err(OpError::AlreadyExists(
                    "IAM user already exists".to_string(),
                ));
            }
            // A name an earlier user held may have left failed logins behind.
            this.clear_login_failures(&format!("{account_id}/{user_name}"), false)
                .await?;
            // Every new user starts with the self-service policy and nothing else. A
            // user deleted earlier left no policy document under this name (the delete
            // removes it), so this adds the one entry.
            let policy =
                Self::self_service_policy(&format!("arn:aws:iam::{account_id}:user/{user_name}"));
            this.cas_update(
                "policies",
                &Self::policy_key(&account_id, "user", &user_name),
                |doc| {
                    Ok(Self::with_policy(
                        doc,
                        "SelfServicePolicy",
                        &policy,
                        Self::now(),
                    ))
                },
            )
            .await?;
            Ok(())
        })
    }

    fn delete_user(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, account_id, user_name) =
            (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move {
            let user_key = format!("{account_id}#{user_name}");
            // First hold off new AddUserToGroup calls: `mark_adding` refuses a
            // user doc carrying a fresh `deleting_at`. Then wait out the adds
            // already marked, whose member write may still be ahead of them
            // (each issues it within ADD_WRITE_WINDOW of its marker, and
            // abandons it after). Only then take the user off its groups:
            // an add's member write landing after that cascade would leave
            // the user in the group's `members` with no user doc, and the
            // membership would come back with a re-created user of the same
            // name (AU-37).
            //
            // The mark is this call's own (`deleting_by`): a second DeleteUser
            // that finds a fresh mark refuses instead of cascading alongside, and
            // only the owner clears the mark, so no call can lift the fence
            // while another is still cascading. And the cascade is abandoned at
            // DELETE_RUN_LIMIT, inside DELETE_HOLD on any pod's clock: an add
            // accepted once the mark expires never meets a cascade that is
            // still running. A step the timeout abandons in flight cannot undo
            // a write made after the call gave up either: every write of the
            // cascade (groups, access keys, the policy doc, the user doc) is a
            // CAS write of a doc just read, and clearing the mark moves the user
            // doc's CAS.
            let started = tokio::time::Instant::now();
            let now = unix_now();
            let me = new_delete_id()?;
            let mut mark = DeleteMark::NoUser;
            this.cas_update("users", &user_key, |doc| {
                let Some(doc) = doc else {
                    mark = DeleteMark::NoUser;
                    return Ok(CasStep::Keep);
                };
                if being_deleted(&doc, now) {
                    mark = DeleteMark::Held;
                    return Ok(CasStep::Keep);
                }
                mark = DeleteMark::Ours;
                with_deleting_mark(doc, now, &me)
                    .map(CasStep::Put)
                    .ok_or_else(|| OpError::Internal(format!("IAM user {user_key}: not an object")))
            })
            .await?;
            match mark {
                DeleteMark::NoUser => return Err(OpError::NotFound("IAM user not found".to_string())),
                DeleteMark::Held => {
                    return Err(OpError::HasDependents(
                        "Cannot delete entity: another DeleteUser of this user is in progress; retry later"
                            .to_string(),
                    ))
                }
                DeleteMark::Ours => {}
            }
            let deleted = match tokio::time::timeout_at(
                started + DELETE_RUN_LIMIT,
                this.delete_marked_user(&account_id, &user_name, &me),
            )
            .await
            {
                Ok(r) => r,
                Err(_) => Err(OpError::Internal(format!(
                    "DeleteUser {user_key} did not finish within {DELETE_RUN_LIMIT:?}; abandoned"
                ))),
            };
            // The failed logins of the deleted name go with it, so a user created under it
            // later starts with none.
            let deleted = match deleted {
                Ok(()) => {
                    this.clear_login_failures(&format!("{account_id}/{user_name}"), false)
                        .await
                }
                failed => failed,
            };
            if deleted.is_err() {
                // The user stays: let adds through again, unless the mark is no
                // longer this call's.
                let cleared = this
                    .cas_update("users", &user_key, |doc| {
                        Ok(doc
                            .and_then(|d| without_deleting_mark(d, &me))
                            .map_or(CasStep::Keep, CasStep::Put))
                    })
                    .await;
                if let Err(e) = cleared {
                    tracing::warn!(
                        "DeleteUser {user_key} failed and its deleting mark stays until it expires: {e:?}"
                    );
                }
            }
            deleted
        })
    }

    fn list_users(
        &self,
        account_id: &str,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        Vec<(
                            std::string::String,
                            std::string::String,
                            std::string::String,
                            bool,
                            time::OffsetDateTime,
                        )>,
                        OpError,
                    >,
                > + Send,
        >,
    > {
        let (this, account_id) = (self.clone(), account_id.to_string());
        Box::pin(async move {
            let rows = this
                .conn
                .rows_consistent(&format!(
                    "SELECT u.* FROM {} u WHERE u.`account_id` = '{}' ORDER BY u.`user_name`",
                    this.conn.catalog("users"),
                    crate::conn::escape(&account_id)
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            Ok(rows
                .into_iter()
                .map(|u| {
                    let s = |k: &str| {
                        u.get(k)
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string()
                    };
                    let has_password = u
                        .get("password_hash")
                        .map(|v| !v.is_null())
                        .unwrap_or(false);
                    (
                        s("account_id"),
                        s("user_name"),
                        s("user_arn"),
                        has_password,
                        Self::created_at(&u),
                    )
                })
                .collect())
        })
    }

    fn get_user_detail(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<UserDetail>, OpError>> + Send>> {
        let (this, account_id, user_name) =
            (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move {
            if this.get_user_doc(&account_id, &user_name).await?.is_none() {
                return Ok(None);
            }
            let keys = this
                .conn
                .rows_consistent(&format!(
                    "SELECT META(k).id AS id, k.`is_active` AS active FROM {} k \
                     WHERE k.`account_id` = '{}' AND k.`principal_name` = '{}' ORDER BY META(k).id",
                    this.conn.catalog("access_keys"),
                    crate::conn::escape(&account_id),
                    crate::conn::escape(&user_name)
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .into_iter()
                .map(|r| {
                    (
                        r.get("id")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string(),
                        r.get("active").and_then(|v| v.as_bool()).unwrap_or(true),
                    )
                })
                .collect();
            let policies = this
                .conn
                .get(
                    &this.conn.catalog("policies"),
                    &Self::policy_key(&account_id, "user", &user_name),
                )
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .map(|doc| {
                    Self::policy_entries(&doc)
                        .into_iter()
                        .map(|(n, _, _)| n)
                        .collect()
                })
                .unwrap_or_default();
            let tags = this
                .read_principal_tags("users", &format!("{account_id}#{user_name}"))
                .await?;
            let groups = this
                .conn
                .rows_consistent(&format!(
                    "SELECT RAW g.`group_name` FROM {} g WHERE g.`account_id` = '{}' \
                     AND ARRAY_CONTAINS(g.`members`, '{}') ORDER BY g.`group_name`",
                    this.conn.catalog("groups"),
                    crate::conn::escape(&account_id),
                    crate::conn::escape(&user_name)
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .into_iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect();
            Ok(Some(UserDetail {
                keys,
                policies,
                tags,
                groups,
            }))
        })
    }

    fn verify_iam_user_password(
        &self,
        account_id: &str,
        user_name: &str,
        password: &str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, OpError>> + Send>> {
        let (this, account_id, user_name, password) = (
            self.clone(),
            account_id.to_string(),
            user_name.to_string(),
            password.to_string(),
        );
        Box::pin(async move {
            // The server hashes with bcrypt before create_user/change_user_password,
            // so verification is a bcrypt check against the stored hash. A
            // missing user or password costs one bcrypt too (SC-38).
            let hash = this
                .get_user_doc(&account_id, &user_name)
                .await?
                .and_then(|d| {
                    d.get("password_hash")
                        .and_then(|v| v.as_str())
                        .map(str::to_string)
                });
            bcrypt_verify(password, hash).await
        })
    }

    fn change_user_password(
        &self,
        account_id: &str,
        user_name: &str,
        password_hash: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, account_id, user_name, password_hash) = (
            self.clone(),
            account_id.to_string(),
            user_name.to_string(),
            password_hash.to_string(),
        );
        Box::pin(async move {
            // Under CAS like every other user-doc write: a blind read → upsert
            // could put back a `groups` list from before a concurrent
            // AddUserToGroup, hiding that group (and its Deny) from
            // authorization — or undo a concurrent tag or boundary change.
            this.cas_update("users", &format!("{account_id}#{user_name}"), |doc| {
                let Some(mut doc) = doc else {
                    return Err(OpError::NotFound("IAM user not found".to_string()));
                };
                user_password_doc(&mut doc, password_hash.clone())?;
                Ok(CasStep::Put(doc))
            })
            .await
        })
    }

    fn tag_user(
        &self,
        account_id: &str,
        user_name: &str,
        tags: &[(String, String)],
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, key, tags) = (
            self.clone(),
            format!("{account_id}#{user_name}"),
            tags.to_vec(),
        );
        Box::pin(async move {
            this.add_principal_tags("users", &key, &tags, "IAM user not found")
                .await
        })
    }

    fn untag_user(
        &self,
        account_id: &str,
        user_name: &str,
        keys: &[String],
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, key, keys) = (
            self.clone(),
            format!("{account_id}#{user_name}"),
            keys.to_vec(),
        );
        Box::pin(async move {
            this.remove_principal_tags("users", &key, &keys, "IAM user not found")
                .await
        })
    }

    fn list_user_tags(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<(String, String)>, OpError>> + Send>> {
        let (this, key) = (self.clone(), format!("{account_id}#{user_name}"));
        Box::pin(async move { this.read_principal_tags("users", &key).await })
    }

    fn create_group(
        &self,
        account_id: &str,
        group_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, g) = (self.clone(), account_id.to_string(), group_name.to_string());
        Box::pin(async move {
            // As create_user: no group under an account that does not exist (MG-06).
            if !this.account_exists(&a).await? {
                return Err(OpError::NotFound(format!("account {a} not found")));
            }
            this.ensure_catalog_collection("groups").await?;
            let created = this
                .conn
                .insert_new(
                    &this.conn.catalog("groups"),
                    &format!("{a}#{g}"),
                    &serde_json::json!({
                        "account_id": a,
                        "group_name": g,
                        "group_arn": format!("arn:aws:iam::{a}:group/{g}"),
                        "members": [],
                        "created_at": Self::now(),
                    }),
                )
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            if !created {
                return Err(OpError::AlreadyExists("group already exists".to_string()));
            }
            Ok(())
        })
    }

    fn delete_group(
        &self,
        account_id: &str,
        group_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, g) = (self.clone(), account_id.to_string(), group_name.to_string());
        Box::pin(async move {
            let Some(doc) = this.get_doc_or_none("groups", &format!("{a}#{g}")).await? else {
                return Err(OpError::NotFound("group not found".to_string()));
            };
            // Propagate a failed policy delete (R1B-07), principal still in place.
            policy_delete_outcome(
                this.conn
                    .delete(
                        &this.conn.catalog("policies"),
                        &Self::policy_key(&a, "group", &g),
                    )
                    .await,
            )?;
            this.conn
                .delete(&this.conn.catalog("groups"), &format!("{a}#{g}"))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            // The group doc goes first, then the group off each former
            // member's `groups` list. Best effort: authorization ignores a
            // listed group whose doc is gone, or that a later group of the
            // same name (which starts empty) does not list the user.
            for member in members_of(&doc) {
                if let Err(e) = this.unlist_group(&a, &member, &g).await {
                    tracing::warn!(
                        "DeleteGroup {a}/{g}: group left on {member}'s group list: {e:?}"
                    );
                }
            }
            Ok(())
        })
    }

    fn list_groups(
        &self,
        account_id: &str,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        Vec<(
                            std::string::String,
                            std::string::String,
                            std::string::String,
                            time::OffsetDateTime,
                        )>,
                        OpError,
                    >,
                > + Send,
        >,
    > {
        let (this, a) = (self.clone(), account_id.to_string());
        Box::pin(async move {
            Ok(this
                .rows_or_empty(&format!(
                    "SELECT g.* FROM {} g WHERE g.`account_id` = '{}' ORDER BY g.`group_name`",
                    this.conn.catalog("groups"),
                    crate::conn::escape(&a)
                ))
                .await?
                .into_iter()
                .map(|g| {
                    let s = |k: &str| {
                        g.get(k)
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string()
                    };
                    (
                        s("account_id"),
                        s("group_name"),
                        s("group_arn"),
                        Self::created_at(&g),
                    )
                })
                .collect())
        })
    }

    fn get_group_detail(
        &self,
        account_id: &str,
        group_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<GroupDetail>, OpError>> + Send>> {
        let (this, a, g) = (self.clone(), account_id.to_string(), group_name.to_string());
        Box::pin(async move {
            let Some(doc) = this.get_doc_or_none("groups", &format!("{a}#{g}")).await? else {
                return Ok(None);
            };
            let members = members_of(&doc);
            let policies = this
                .conn
                .get(
                    &this.conn.catalog("policies"),
                    &Self::policy_key(&a, "group", &g),
                )
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .map(|d| {
                    Self::policy_entries(&d)
                        .into_iter()
                        .map(|(n, _, _)| n)
                        .collect()
                })
                .unwrap_or_default();
            let all_users = this
                .rows_or_empty(&format!(
                    "SELECT RAW u.`user_name` FROM {} u WHERE u.`account_id` = '{}' ORDER BY u.`user_name`",
                    this.conn.catalog("users"),
                    crate::conn::escape(&a)
                ))
                .await?
                .into_iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect();
            Ok(Some(GroupDetail {
                members,
                policies,
                all_users,
            }))
        })
    }

    fn add_group_member(
        &self,
        account_id: &str,
        group_name: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, g, u) = (
            self.clone(),
            account_id.to_string(),
            group_name.to_string(),
            user_name.to_string(),
        );
        Box::pin(async move {
            if this.get_user_doc(&a, &u).await?.is_none() {
                return Err(OpError::NotFound("IAM user not found".to_string()));
            }
            if this
                .get_doc_or_none("groups", &format!("{a}#{g}"))
                .await?
                .is_none()
            {
                return Err(OpError::NotFound("group not found".to_string()));
            }
            // Authorization reads a user's groups from the `groups` list on
            // the user doc and keeps each only if the group doc's `members`
            // lists the user (`listed_member_groups`). So the list (with this
            // add's in-flight marker) is written FIRST and the members second:
            // at no point does a group whose members list the user miss from
            // the list, which would drop that group's explicit Deny (fail-open,
            // #82). A listing the members never back is ignored.
            let op = add_op_id()?;
            // The member write is issued, and lands or is abandoned, within
            // ADD_WRITE_WINDOW of the marker (the window starts before it).
            // A marker older than that therefore has no write of its add left
            // to land, which is what lets a marker expire (ADD_MARKER_TTL, 20
            // times longer) and DeleteUser wait out the adds in flight.
            let window_end = tokio::time::Instant::now() + ADD_WRITE_WINDOW;
            this.mark_adding(&a, &u, &g, &op).await?;
            let group_key = format!("{a}#{g}");
            let write = this.cas_update("groups", &group_key, |doc| add_member_step(doc, &u));
            match member_write_within(window_end, write).await {
                MemberWrite::Done => this.finish_adding(&a, &u, &g, &op).await,
                // Nothing was written (the group doc is gone, or the window
                // closed before the write was issued): end the add and take
                // the listing back, unless the group lists the user (another
                // add). Best effort: a listing the members never back is
                // ignored by authorization.
                MemberWrite::NotWritten(e) => {
                    let undo = match this.finish_adding(&a, &u, &g, &op).await {
                        Ok(()) => this.unlist_group(&a, &u, &g).await,
                        Err(e) => Err(e),
                    };
                    if let Err(undo) = undo {
                        tracing::warn!(
                            "AddUserToGroup {a}/{g}: unbacked entry left on {u}'s group list: {undo:?}"
                        );
                    }
                    Err(e)
                }
                // The write may still commit (a KV error with an unknown
                // outcome, or a write abandoned at the window's end). A
                // single read of the group doc cannot rule that out, so the
                // marker and the listing stay: the marker holds the listing
                // against unlistings until it expires, long after any such
                // write, and an unbacked listing is ignored by authorization.
                MemberWrite::Unknown(e) => {
                    tracing::warn!(
                        "AddUserToGroup {a}/{g}: member write of {u} has an unknown outcome; listing kept: {e:?}"
                    );
                    Err(e)
                }
            }
        })
    }

    fn remove_group_member(
        &self,
        account_id: &str,
        group_name: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, g, u) = (
            self.clone(),
            account_id.to_string(),
            group_name.to_string(),
            user_name.to_string(),
        );
        Box::pin(async move {
            if this
                .get_doc_or_none("groups", &format!("{a}#{g}"))
                .await?
                .is_none()
            {
                return Err(OpError::NotFound("group not found".to_string()));
            }
            this.cas_update("groups", &format!("{a}#{g}"), |doc| {
                let Some(doc) = doc else {
                    return Err(OpError::NotFound("group not found".to_string()));
                };
                // The reference store answers 404 for a non-member (MG-08).
                without_member(doc, &u)
                    .map(CasStep::Put)
                    .ok_or_else(|| OpError::NotFound("Membership not found".to_string()))
            })
            .await?;
            // Members first, then the group off the user's list: a failure
            // here only leaves a listing the group doc no longer backs, which
            // authorization ignores.
            if let Err(e) = this.unlist_group(&a, &u, &g).await {
                tracing::warn!(
                    "RemoveUserFromGroup {a}/{g}: unbacked entry left on {u}'s group list: {e:?}"
                );
            }
            Ok(())
        })
    }

    fn create_role(
        &self,
        account_id: &str,
        role_name: &str,
        trust_policy: &Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, r, tp) = (
            self.clone(),
            account_id.to_string(),
            role_name.to_string(),
            trust_policy.clone(),
        );
        Box::pin(async move {
            // As create_user: no role under an account that does not exist —
            // AssumeRole on it would mint working credentials (MG-06).
            if !this.account_exists(&a).await? {
                return Err(OpError::NotFound(format!("account {a} not found")));
            }
            this.ensure_catalog_collection("roles").await?;
            if this
                .get_doc_or_none("roles", &format!("{a}#{r}"))
                .await?
                .is_some()
            {
                return Err(OpError::AlreadyExists("role already exists".to_string()));
            }
            // Sessions of an earlier role of this name, left by a delete from
            // before the cascade, must not come back to life with this one.
            this.delete_role_sessions(&a, &r).await?;
            let created = this
                .conn
                .insert_new(
                    &this.conn.catalog("roles"),
                    &format!("{a}#{r}"),
                    &serde_json::json!({
                        "account_id": a,
                        "role_name": r,
                        "role_arn": format!("arn:aws:iam::{a}:role/{r}"),
                        "trust_policy": tp,
                        "created_at": Self::now(),
                    }),
                )
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            if !created {
                return Err(OpError::AlreadyExists("role already exists".to_string()));
            }
            Ok(())
        })
    }

    fn delete_role(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, r) = (self.clone(), account_id.to_string(), role_name.to_string());
        Box::pin(async move {
            if this
                .get_doc_or_none("roles", &format!("{a}#{r}"))
                .await?
                .is_none()
            {
                return Err(OpError::NotFound("role not found".to_string()));
            }
            // The role's sessions go first: they stop authenticating with it.
            this.delete_role_sessions(&a, &r).await?;
            // Propagate a failed policy delete (R1B-07), principal still in place.
            policy_delete_outcome(
                this.conn
                    .delete(
                        &this.conn.catalog("policies"),
                        &Self::policy_key(&a, "role", &r),
                    )
                    .await,
            )?;
            this.conn
                .delete(&this.conn.catalog("roles"), &format!("{a}#{r}"))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
        })
    }

    fn list_roles(
        &self,
        account_id: &str,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        Vec<(
                            std::string::String,
                            std::string::String,
                            std::string::String,
                            Value,
                            time::OffsetDateTime,
                        )>,
                        OpError,
                    >,
                > + Send,
        >,
    > {
        let (this, a) = (self.clone(), account_id.to_string());
        Box::pin(async move {
            Ok(this
                .rows_or_empty(&format!(
                    "SELECT r.* FROM {} r WHERE r.`account_id` = '{}' ORDER BY r.`role_name`",
                    this.conn.catalog("roles"),
                    crate::conn::escape(&a)
                ))
                .await?
                .into_iter()
                .map(|r| {
                    let s = |k: &str| {
                        r.get(k)
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string()
                    };
                    (
                        s("account_id"),
                        s("role_name"),
                        s("role_arn"),
                        r.get("trust_policy").cloned().unwrap_or(Value::Null),
                        Self::created_at(&r),
                    )
                })
                .collect())
        })
    }

    fn get_role_detail(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<RoleDetail>, OpError>> + Send>> {
        let (this, a, r) = (self.clone(), account_id.to_string(), role_name.to_string());
        Box::pin(async move {
            let Some(doc) = this.get_doc_or_none("roles", &format!("{a}#{r}")).await? else {
                return Ok(None);
            };
            let policies = this
                .conn
                .get(
                    &this.conn.catalog("policies"),
                    &Self::policy_key(&a, "role", &r),
                )
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .map(|d| {
                    Self::policy_entries(&d)
                        .into_iter()
                        .map(|(n, _, _)| n)
                        .collect()
                })
                .unwrap_or_default();
            Ok(Some(RoleDetail {
                trust_policy: doc.get("trust_policy").cloned().unwrap_or(Value::Null),
                policies,
                tags: Self::tags_from(doc.get("tags")),
            }))
        })
    }

    fn get_role_trust_policy(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Value>, OpError>> + Send>> {
        let (this, a, r) = (self.clone(), account_id.to_string(), role_name.to_string());
        Box::pin(async move {
            Ok(this
                .get_doc_or_none("roles", &format!("{a}#{r}"))
                .await?
                .and_then(|d| d.get("trust_policy").cloned()))
        })
    }

    fn tag_role(
        &self,
        account_id: &str,
        role_name: &str,
        tags: &[(String, String)],
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, key, tags) = (
            self.clone(),
            format!("{account_id}#{role_name}"),
            tags.to_vec(),
        );
        Box::pin(async move {
            this.add_principal_tags("roles", &key, &tags, "role not found")
                .await
        })
    }

    fn untag_role(
        &self,
        account_id: &str,
        role_name: &str,
        keys: &[String],
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, key, keys) = (
            self.clone(),
            format!("{account_id}#{role_name}"),
            keys.to_vec(),
        );
        Box::pin(async move {
            this.remove_principal_tags("roles", &key, &keys, "role not found")
                .await
        })
    }

    fn list_role_tags(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<(String, String)>, OpError>> + Send>> {
        let (this, key) = (self.clone(), format!("{account_id}#{role_name}"));
        Box::pin(async move { this.read_principal_tags("roles", &key).await })
    }

    fn put_policy(
        &self,
        account_id: &str,
        principal_type: &str,
        principal_name: &str,
        policy_name: &str,
        document: &Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, key, policy_name, document) = (
            self.clone(),
            Self::policy_key(account_id, principal_type, principal_name),
            policy_name.to_string(),
            document.clone(),
        );
        let (a, ptype, pname) = (
            account_id.to_string(),
            principal_type.to_string(),
            principal_name.to_string(),
        );
        Box::pin(async move {
            validate_policy_document(&document)?;
            this.require_principal(&a, &ptype, &pname).await?;
            this.cas_update("policies", &key, |doc| {
                Ok(Self::with_policy(doc, &policy_name, &document, Self::now()))
            })
            .await
        })
    }

    fn delete_policy(
        &self,
        account_id: &str,
        principal_type: &str,
        principal_name: &str,
        policy_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, key, policy_name) = (
            self.clone(),
            Self::policy_key(account_id, principal_type, principal_name),
            policy_name.to_string(),
        );
        Box::pin(async move {
            this.cas_update("policies", &key, |doc| {
                Self::without_policy(doc, &policy_name)
            })
            .await
        })
    }

    fn list_policies(
        &self,
        account_id: &str,
        principal_type: &str,
        principal_name: &str,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        Vec<(std::string::String, Value, time::OffsetDateTime)>,
                        OpError,
                    >,
                > + Send,
        >,
    > {
        let (this, key) = (
            self.clone(),
            Self::policy_key(account_id, principal_type, principal_name),
        );
        Box::pin(async move {
            Ok(this
                .conn
                .get(&this.conn.catalog("policies"), &key)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .map(|d| Self::policy_entries(&d))
                .unwrap_or_default()
                .into_iter()
                .map(|(n, d, c)| {
                    let ts = time::OffsetDateTime::from_unix_timestamp(c as i64)
                        .unwrap_or(time::OffsetDateTime::UNIX_EPOCH);
                    (n, d, ts)
                })
                .collect())
        })
    }

    // Boundaries live as a `boundary` field on the principal's own document,
    // so they delete with the principal and need no collection of their own.
    fn set_user_boundary(
        &self,
        account_id: &str,
        user_name: &str,
        document: &Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, u, d) = (
            self.clone(),
            account_id.to_string(),
            user_name.to_string(),
            document.clone(),
        );
        Box::pin(async move {
            this.set_boundary("users", &format!("{a}#{u}"), Some(d), "IAM user not found")
                .await
        })
    }

    fn get_user_boundary(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Value>, OpError>> + Send>> {
        let (this, a, u) = (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move {
            Ok(this
                .get_doc_or_none("users", &format!("{a}#{u}"))
                .await?
                .and_then(|d| d.get("boundary").filter(|b| !b.is_null()).cloned()))
        })
    }

    fn delete_user_boundary(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, u) = (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move {
            this.set_boundary("users", &format!("{a}#{u}"), None, "IAM user not found")
                .await
        })
    }

    fn set_role_boundary(
        &self,
        account_id: &str,
        role_name: &str,
        document: &Value,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, r, d) = (
            self.clone(),
            account_id.to_string(),
            role_name.to_string(),
            document.clone(),
        );
        Box::pin(async move {
            this.set_boundary("roles", &format!("{a}#{r}"), Some(d), "role not found")
                .await
        })
    }

    fn get_role_boundary(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<Value>, OpError>> + Send>> {
        let (this, a, r) = (self.clone(), account_id.to_string(), role_name.to_string());
        Box::pin(async move {
            Ok(this
                .get_doc_or_none("roles", &format!("{a}#{r}"))
                .await?
                .and_then(|d| d.get("boundary").filter(|b| !b.is_null()).cloned()))
        })
    }

    fn delete_role_boundary(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, r) = (self.clone(), account_id.to_string(), role_name.to_string());
        Box::pin(async move {
            this.set_boundary("roles", &format!("{a}#{r}"), None, "role not found")
                .await
        })
    }

    fn create_access_key(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<AccessKeyCreated, OpError>> + Send>> {
        let (this, account_id, user_name) =
            (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move {
            if this.get_user_doc(&account_id, &user_name).await?.is_none() {
                return Err(OpError::NotFound("IAM user not found".to_string()));
            }
            fault_point!("iam_before_key_insert");
            // The AKIAEXTENDDB prefix matches the other backends, so generated
            // keys are distinguishable from real AWS keys; the stored document
            // is the shape the SigV4 CredentialStore reads. The secret is
            // stored AES-256-GCM-encrypted (AAD = the access key id) under the
            // deployment's encryption key — never plaintext. The id is global
            // (one catalog collection for every account), so an id already taken
            // is drawn again rather than failing the call.
            let secret_access_key = format!("extenddb{}", crate::bootstrap::random_hex(16));
            let mut access_key_id = String::new();
            let mut created = false;
            for _ in 0..ACCESS_KEY_ID_ATTEMPTS {
                access_key_id = new_access_key_id();
                let secret_enc = this
                    .encrypt_access_key_secret(
                        &access_key_id,
                        &account_id,
                        &user_name,
                        &secret_access_key,
                    )
                    .await?;
                created = this
                    .conn
                    .insert_new(
                        &this.conn.catalog("access_keys"),
                        &access_key_id,
                        &serde_json::json!({
                            "secret_enc": secret_enc,
                            "account_id": account_id,
                            "principal_name": user_name,
                            "is_active": true,
                            "created_at": Self::now(),
                        }),
                    )
                    .await
                    .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
                if created {
                    break;
                }
            }
            if !created {
                return Err(OpError::Internal(format!(
                    "no free access key id after {ACCESS_KEY_ID_ATTEMPTS} attempts"
                )));
            }
            fault_point!("iam_after_key_insert");
            // A DeleteUser lists the user's keys after marking the user doc. A
            // key inserted before that listing is in it; one inserted after the
            // mark finds the mark (or no user) on this re-read, made after the
            // insert, and is taken back here. So no key outlives its user, to
            // authenticate a re-created user of the same name.
            let user = this
                .conn
                .kv_get(
                    crate::conn::CATALOG_SCOPE,
                    "users",
                    &format!("{account_id}#{user_name}"),
                )
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)));
            if let Some(refused) =
                key_creation_refusal(user.as_ref().map(Option::as_ref), unix_now())
            {
                if let Err(e) = this
                    .conn
                    .kv_remove(crate::conn::CATALOG_SCOPE, "access_keys", &access_key_id)
                    .await
                {
                    tracing::warn!(
                        "CreateAccessKey {account_id}/{user_name}: taking back {} failed: {e}",
                        crate::credentials::key_prefix(&access_key_id)
                    );
                }
                return Err(refused);
            }
            Ok(AccessKeyCreated {
                access_key_id,
                secret_access_key,
            })
        })
    }

    fn delete_access_key(
        &self,
        account_id: &str,
        user_name: &str,
        key_id: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, account_id, user_name, key_id) = (
            self.clone(),
            account_id.to_string(),
            user_name.to_string(),
            key_id.to_string(),
        );
        Box::pin(async move {
            let doc = this
                .conn
                .get(&this.conn.catalog("access_keys"), &key_id)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            let owned = doc.as_ref().is_some_and(|d| {
                d.get("account_id").and_then(|v| v.as_str()) == Some(account_id.as_str())
                    && d.get("principal_name").and_then(|v| v.as_str()) == Some(user_name.as_str())
            });
            if !owned {
                return Err(OpError::NotFound("access key not found".to_string()));
            }
            this.conn
                .delete(&this.conn.catalog("access_keys"), &key_id)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
        })
    }

    fn list_access_keys(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        Vec<(std::string::String, bool, time::OffsetDateTime)>,
                        OpError,
                    >,
                > + Send,
        >,
    > {
        let (this, account_id, user_name) =
            (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move {
            let rows = this
                .conn
                .rows_consistent(&format!(
                    "SELECT META(k).id AS id, k.`is_active` AS active, k.`created_at` AS created_at \
                     FROM {} k WHERE k.`account_id` = '{}' AND k.`principal_name` = '{}' \
                     ORDER BY META(k).id",
                    this.conn.catalog("access_keys"),
                    crate::conn::escape(&account_id),
                    crate::conn::escape(&user_name)
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            Ok(rows
                .into_iter()
                .map(|r| {
                    (
                        r.get("id")
                            .and_then(|v| v.as_str())
                            .unwrap_or_default()
                            .to_string(),
                        r.get("active").and_then(|v| v.as_bool()).unwrap_or(true),
                        Self::created_at(&r),
                    )
                })
                .collect())
        })
    }

    fn import_access_key(
        &self,
        account_id: &str,
        user_name: &str,
        access_key_id: &str,
        secret_access_key: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, a, u, id, secret) = (
            self.clone(),
            account_id.to_string(),
            user_name.to_string(),
            access_key_id.to_string(),
            secret_access_key.to_string(),
        );
        Box::pin(async move {
            // An AWS access-key id is AKIA + 16 upper-case letters or digits.
            // The handler checks only the length and prefix, and the console
            // renders the id inside inline JavaScript, so anything else is a
            // stored-XSS vector (SC-27).
            if !is_aws_access_key_id(&id) {
                return Err(OpError::Validation(
                    "access_key_id must be AKIA followed by 16 upper-case letters or digits"
                        .to_string(),
                ));
            }
            if this.get_user_doc(&a, &u).await?.is_none() {
                return Err(OpError::NotFound("IAM user not found".to_string()));
            }
            // Stored in the same shape create_access_key writes — the secret
            // encrypted under the deployment key, AAD-bound to the key id.
            let secret_enc = this.encrypt_access_key_secret(&id, &a, &u, &secret).await?;
            let created = this
                .conn
                .insert_new(
                    &this.conn.catalog("access_keys"),
                    &id,
                    &serde_json::json!({
                        "secret_enc": secret_enc,
                        "account_id": a,
                        "principal_name": u,
                        "is_active": true,
                        "created_at": Self::now(),
                    }),
                )
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            if !created {
                return Err(OpError::AlreadyExists(
                    "Access key ID already exists".to_string(),
                ));
            }
            Ok(())
        })
    }

    fn store_session(
        &self,
        session_token: &str,
        access_key_id: &str,
        secret_key_encrypted: &[u8],
        account_id: &str,
        role_name: &str,
        session_name: &str,
        session_tags: &Option<Value>,
        session_policy: &Option<Value>,
        expires_at: time::OffsetDateTime,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        use base64::Engine as _;
        let (this, token, akid, a, r, sname) = (
            self.clone(),
            session_token.to_string(),
            access_key_id.to_string(),
            account_id.to_string(),
            role_name.to_string(),
            session_name.to_string(),
        );
        // The secret arrives AES-256-GCM-encrypted by the server; it is stored
        // as base64 and decrypted only in the CredentialStore lookup.
        let secret_b64 = base64::engine::general_purpose::STANDARD.encode(secret_key_encrypted);
        let (tags, policy) = (session_tags.clone(), session_policy.clone());
        let expires = expires_at.unix_timestamp() as f64;
        Box::pin(async move {
            this.ensure_catalog_collection("sessions").await?;
            this.conn
                .upsert(
                    &this.conn.catalog("sessions"),
                    &akid,
                    &serde_json::json!({
                        "session_token": token,
                        "secret_b64": secret_b64,
                        "account_id": a,
                        "role_name": r,
                        "session_name": sname,
                        "session_tags": tags,
                        "session_policy": policy,
                        "expires_at": expires,
                        "created_at": Self::now(),
                    }),
                )
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
        })
    }

    fn fetch_caller_tags(
        &self,
        account_id: &str,
        resource: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<(String, String)>, OpError>> + Send>> {
        // The caller ARN's resource part: `user/<name>`, `role/<name>`, or
        // `assumed-role/<name>/<session>`. Used when evaluating a role's
        // assume policy against the caller's `aws:PrincipalTag/*`. Unknown
        // principal shapes contribute no tags.
        let (this, account_id, resource) =
            (self.clone(), account_id.to_string(), resource.to_string());
        Box::pin(async move {
            let (collection, name) = if let Some(u) = resource.strip_prefix("user/") {
                ("users", u)
            } else if let Some(r) = resource.strip_prefix("assumed-role/") {
                ("roles", r.split('/').next().unwrap_or(r))
            } else if let Some(r) = resource.strip_prefix("role/") {
                ("roles", r)
            } else {
                return Ok(Vec::new());
            };
            this.read_principal_tags(collection, &format!("{account_id}#{name}"))
                .await
        })
    }
}

// -------------------------------------------------------------- AdminStore (5)
impl AdminStore for CouchbaseCatalogStore {
    fn create_admin(
        &self,
        admin_name: &str,
        password_hash: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        // The server bcrypt-hashes before calling (same contract as
        // change_admin_password), so the hash is stored as received — the same
        // `{username, password_hash, created_at}` shape bootstrap_admin_user
        // writes and verify_admin_password reads.
        let (conn, name, hash) = (
            self.conn.clone(),
            admin_name.to_string(),
            password_hash.to_string(),
        );
        Box::pin(async move {
            let doc = serde_json::json!({
                "username": name,
                "password_hash": hash,
                "created_at": Self::now(),
            });
            let created = conn
                .insert_new(&conn.catalog("admins"), &name, &doc)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            if !created {
                return Err(OpError::AlreadyExists(
                    "admin user already exists".to_string(),
                ));
            }
            Ok(())
        })
    }

    fn list_admins(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<AdminEntry>, OpError>> + Send>> {
        let conn = self.conn.clone();
        Box::pin(async move {
            let rows = conn
                .rows_consistent(&format!(
                    "SELECT a.* FROM {} a ORDER BY a.`username`",
                    conn.catalog("admins")
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            Ok(rows
                .into_iter()
                .map(|a| AdminEntry {
                    admin_name: a
                        .get("username")
                        .and_then(|v| v.as_str())
                        .unwrap_or_default()
                        .to_string(),
                    // Documents written before create_admin stamped created_at
                    // (e.g. the bootstrapped admin) fall back to the epoch.
                    created_at: Self::created_at(&a),
                })
                .collect())
        })
    }

    fn delete_admin(
        &self,
        admin_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (conn, name) = (self.conn.clone(), admin_name.to_string());
        Box::pin(async move {
            let keyspace = conn.catalog("admins");
            if conn
                .get(&keyspace, &name)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
                .is_none()
            {
                return Err(OpError::NotFound("admin user not found".to_string()));
            }
            conn.delete(&keyspace, &name)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
        })
    }

    fn change_admin_password(
        &self,
        admin_name: &str,
        password_hash: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        // The server bcrypt-hashes before calling (same contract as
        // change_user_password), so the hash is stored as received.
        let (conn, name, hash) = (
            self.conn.clone(),
            admin_name.to_string(),
            password_hash.to_string(),
        );
        Box::pin(async move {
            let keyspace = conn.catalog("admins");
            let Some(mut doc) = conn
                .get(&keyspace, &name)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
            else {
                return Err(OpError::NotFound("admin user not found".to_string()));
            };
            admin_password_doc(&mut doc, hash)?;
            conn.upsert(&keyspace, &name, &doc)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
        })
    }

    fn verify_admin_password(
        &self,
        admin_name: &str,
        password: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<bool>, OpError>> + Send>> {
        let (conn, name, pass) = (
            self.conn.clone(),
            admin_name.to_string(),
            password.to_string(),
        );
        Box::pin(async move {
            let keyspace = conn.catalog("admins");
            let Some(mut doc) = conn
                .get(&keyspace, &name)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?
            else {
                // Cost one bcrypt anyway, so the timing does not say whether
                // the admin exists (SC-38). An `account/user` name falls
                // through to verify_iam_user_password, which pays its own.
                if !name.contains('/') {
                    bcrypt_verify(pass, None).await?;
                }
                return Ok(None);
            };
            // Documents written before the bcrypt move carry a plaintext
            // `password`; hash the stored value and rewrite the document the
            // first time it is read, so a legacy deployment converges to
            // hashed-at-rest without a migration step.
            if doc.get("password_hash").and_then(|v| v.as_str()).is_none() {
                let Some(stored) = doc
                    .get("password")
                    .and_then(|v| v.as_str())
                    .map(str::to_string)
                else {
                    return Ok(Some(false));
                };
                let hash = tokio::task::spawn_blocking(move || {
                    bcrypt::hash(&stored, bcrypt::DEFAULT_COST)
                })
                .await
                .map_err(|e| {
                    OpError::Internal(format!("bcrypt task: {}", crate::conn::untagged(&e)))
                })?
                .map_err(|e| OpError::Internal(format!("bcrypt: {}", crate::conn::untagged(&e))))?;
                doc["password_hash"] = Value::String(hash);
                doc.as_object_mut().map(|o| o.remove("password"));
                conn.upsert(&keyspace, &name, &doc)
                    .await
                    .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            }
            let Some(hash) = doc
                .get("password_hash")
                .and_then(|v| v.as_str())
                .map(str::to_string)
            else {
                return Ok(Some(false));
            };
            // bcrypt is deliberately slow; keep it off the async workers,
            // exactly as the reference backends do.
            let verified = tokio::task::spawn_blocking(move || bcrypt::verify(&pass, &hash))
                .await
                .map_err(|e| {
                    OpError::Internal(format!("bcrypt task: {}", crate::conn::untagged(&e)))
                })?
                .unwrap_or(false);
            Ok(Some(verified))
        })
    }
}

// -------------------------------------------------------------- SettingsStore (3)
/// The statement behind `replace_setting`: set `value` on the document `key` only
/// while its `value` equals `expected`; one row comes back when it did.
fn replace_setting_statement(ks: &str, key: &str, expected: &str, value: &str) -> String {
    let lit = |s: &str| serde_json::to_string(s).expect("a string serializes");
    format!(
        "UPDATE {ks} AS d USE KEYS '{}' SET d.`value` = {} WHERE d.`value` = {} RETURNING RAW 1",
        crate::conn::escape(key),
        lit(value),
        lit(expected)
    )
}

impl SettingsStore for CouchbaseCatalogStore {
    fn get_setting(
        &self,
        key: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, OpError>> + Send>> {
        let (conn, key) = (self.conn.clone(), key.to_string());
        Box::pin(async move {
            let doc = conn
                .get(&conn.catalog("settings"), &key)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            Ok(doc.and_then(|d| {
                let raw = d
                    .get("value")
                    .or_else(|| d.get("key"))
                    // init writes typed marker docs like {"version": "1"};
                    // read the scalar out so `get_setting("catalog_version")`
                    // returns "1", not the stringified object (which made
                    // `verify` report a spurious version mismatch).
                    .or_else(|| d.get("version"))
                    .map(|v| match v {
                        serde_json::Value::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    // Last resort for any other shape: the whole document.
                    .or_else(|| Some(d.to_string()));
                // The AssumeRole path feeds this straight into AES-256-GCM,
                // which needs base64 of 32 bytes; older deployments stored hex.
                if key == "encryption_key" {
                    return raw.and_then(|r| crate::conn::normalize_encryption_key(&r));
                }
                raw
            }))
        })
    }

    fn set_setting(
        &self,
        key: &str,
        value: &str,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (conn, key, value) = (self.conn.clone(), key.to_string(), value.to_string());
        Box::pin(async move {
            conn.upsert(
                &conn.catalog("settings"),
                &key,
                &serde_json::json!({ "value": value }),
            )
            .await
            .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
        })
    }

    /// Compare-and-set of a settings row: `rewrap` replaces the key ring only while
    /// the row still holds the text it read. One UPDATE, so the test and the write
    /// are atomic on the document.
    fn replace_setting(
        &self,
        key: &str,
        expected: &str,
        value: &str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, OpError>> + Send>> {
        let conn = self.conn.clone();
        let statement = replace_setting_statement(&conn.catalog("settings"), key, expected, value);
        Box::pin(async move {
            let rows = conn
                .rows(&statement)
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            Ok(!rows.is_empty())
        })
    }

    fn list_settings(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<(String, String)>, OpError>> + Send>> {
        let conn = self.conn.clone();
        Box::pin(async move {
            let rows = conn
                .rows(&format!(
                    "SELECT META(d).id AS k, d.`value` AS v FROM {} d",
                    conn.catalog("settings")
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
            Ok(rows
                .into_iter()
                .filter_map(|r| {
                    let k = r.get("k")?.as_str()?.to_string();
                    let v = r.get("v").map(|v| match v {
                        serde_json::Value::String(s) => s.clone(),
                        o => o.to_string(),
                    })?;
                    Some((k, v))
                })
                .collect())
        })
    }
}

// -------------------------------------------------------------- MetricsStore (3)

impl CouchbaseCatalogStore {
    /// Metrics live in their own catalog collection. Deployments initialised
    /// before it joined `CATALOG_COLLECTIONS` get it created on first use —
    /// both statements are idempotent.
    async fn ensure_metrics_collection(&self) -> Result<(), OpError> {
        let ks = self.conn.catalog("metrics");
        self.conn
            .ensure_collection(crate::conn::CATALOG_SCOPE, "metrics")
            .await
            .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
        self.conn
            .exec(&format!(
                "CREATE PRIMARY INDEX IF NOT EXISTS ON {ks}{}",
                crate::conn::index_replica_with()
            ))
            .await
            .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
    }

    /// Count failed-login rows matching one field within the lookback window.
    ///
    /// `field` is an internal literal (`principal` or `source_ip`), never user
    /// input; `value` is escaped. A high count makes the server lock the login out.
    ///
    /// A **missing collection** (nothing recorded yet) returns 0 — genuinely zero
    /// failures, not a failure to measure. Any **other** query error FAILS CLOSED:
    /// it returns an over-the-limit count, so a Couchbase blip cannot open an
    /// unthrottled brute-force window (the old behaviour returned 0 = no lockout).
    /// Operators who would rather never lock admins out on a datastore blip can opt
    /// back into fail-open with `EXTENDDB_RATE_LIMIT_FAIL_OPEN=1`. Read at
    /// request_plus so the attempt just recorded is counted.
    async fn count_login_failures(
        &self,
        field: &str,
        value: &str,
        from_ip: Option<&str>,
        window_seconds: i64,
    ) -> i64 {
        let cutoff = Self::now() - window_seconds as f64;
        let ip_pred = from_ip.map_or_else(String::new, |ip| {
            format!(" AND l.`source_ip` = '{}'", crate::conn::escape(ip))
        });
        let stmt = format!(
            "SELECT RAW COUNT(*) FROM {} l WHERE l.`{field}` = '{}'{ip_pred} AND l.`attempted_at` > {cutoff}",
            self.conn.catalog("login_attempts"),
            crate::conn::escape(value)
        );
        match self.conn.rows_consistent(&stmt).await {
            Ok(rows) => rows
                .first()
                .and_then(|v| v.as_i64())
                .unwrap_or(0)
                .saturating_add(local_login_failures().count(field, value, from_ip, cutoff)),
            Err(e) => {
                let missing = is_keyspace_not_found(&e);
                let fail_open = crate::conn::env_flag("EXTENDDB_RATE_LIMIT_FAIL_OPEN");
                if !missing {
                    tracing::warn!("count_login_failures({field}): {e}");
                }
                login_failures_on_error(
                    missing,
                    fail_open,
                    local_login_failures().count(field, value, from_ip, cutoff),
                )
            }
        }
    }
}

impl MetricsStore for CouchbaseCatalogStore {
    fn insert_metrics(
        &self,
        rows: &[MetricsRow],
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let (this, rows) = (self.clone(), rows.to_vec());
        Box::pin(async move {
            if rows.is_empty() {
                return Ok(());
            }
            // The flush worker ignores the result ("insert_metrics logs
            // per-row failures internally and always returns Ok"), so a
            // failed row is logged and the rest of the flush still lands.
            if let Err(e) = this.ensure_metrics_collection().await {
                tracing::warn!("metrics flush: {} rows dropped: {e:?}", rows.len());
                return Ok(());
            }
            for r in &rows {
                // A row adds to the stored aggregate, as the reference store
                // does (`sum = sum + EXCLUDED.sum`): upstream flushes a minute
                // in two parts, and every instance flushes its own share of
                // it (CP-41, CP-38). Overwriting dropped all but the last.
                let key = metrics_key(r);
                if let Err(e) = this
                    .cas_update("metrics", &key, |doc| {
                        Ok(CasStep::Put(merge_metrics(doc.as_ref(), r)))
                    })
                    .await
                {
                    tracing::warn!("metrics flush: row {key} dropped: {e:?}");
                }
            }
            Ok(())
        })
    }

    /// Rows of `filter.account_id` only, when it is set: a row recorded for
    /// the whole deployment (no account) is never returned for an account.
    fn query_metrics(
        &self,
        start: time::OffsetDateTime,
        end: time::OffsetDateTime,
        filter: &MetricsFilter,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<MetricsRow>, OpError>> + Send>> {
        self.query_metrics_in(
            start,
            end,
            filter.account_id(),
            filter.table_name(),
            filter.metric(),
        )
    }

    fn prune_metrics(
        &self,
        retention: Duration,
    ) -> Pin<Box<dyn Future<Output = Result<(), OpError>> + Send>> {
        let this = self.clone();
        Box::pin(async move {
            this.ensure_metrics_collection().await?;
            let cutoff = crate::clock::unix_ms() / 1000 - retention.as_secs() as i64;
            this.conn
                .exec(&format!(
                    "DELETE FROM {} m WHERE m.`bucket` < {cutoff}",
                    this.conn.catalog("metrics")
                ))
                .await
                .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
        })
    }
}

/// Whether a failed KV point read may be retried through the query service.
/// A KV read that missed its deadline ([`crate::resilience::deadline_error`],
/// `Transient`) means storage is not answering; the query service would wait a
/// further query timeout on the same hung cluster, so the error is returned.
fn kv_error_falls_back_to_query(e: &StorageError) -> bool {
    // Only the deadline miss is final. A KV temporary failure is also `Transient`
    // (E5), but says nothing about the query service, so it still falls back.
    !matches!(e, StorageError::Transient(m) if m.contains("made no progress"))
}

/// Whether a query error means only that the collection does not exist yet:
/// Couchbase 12003 "Keyspace not found", decided by the numeric code the
/// connection read from the SDK's structured error, never by message text: the
/// text echoes the statement (names, keys, documents a caller chose), so a name
/// containing "12003" must not read as a missing collection.
pub(crate) fn is_keyspace_not_found(e: &extenddb_storage::error::StorageError) -> bool {
    crate::conn::has_query_code(e, 12003)
}

/// The failure count to report when counting failed logins errored: 0 when the
/// collection does not exist yet (nothing recorded); on any other error, 0 only
/// when the operator opted into fail-open, else over the limit (fail closed),
/// except that failures counted in memory (the ones that could not be stored)
/// still count when higher.
fn login_failures_on_error(missing_collection: bool, fail_open: bool, in_memory: i64) -> i64 {
    if missing_collection || fail_open {
        in_memory
    } else {
        i64::MAX
    }
}

/// Failed logins that could not be stored, kept per instance so the lockout
/// still trips when the catalog write fails. Bounded.
#[derive(Default)]
struct LocalLoginFailures {
    // (principal, source_ip, attempted_at)
    rows: std::sync::Mutex<Vec<(String, Option<String>, f64)>>,
}

impl LocalLoginFailures {
    const MAX_ROWS: usize = 10_000;

    fn record(&self, principal: &str, ip: Option<&str>, at: f64) {
        let mut rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        if rows.len() >= Self::MAX_ROWS {
            rows.remove(0);
        }
        rows.push((principal.to_string(), ip.map(str::to_string), at));
    }

    /// Drop the in-memory rows of one sign-in name, or (`prefix`) of every name of an
    /// account: those that start with `<account_id>/`.
    fn forget(&self, principal: &str, prefix: bool) {
        let mut rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        let account_prefix = format!("{principal}/");
        rows.retain(|r| {
            if prefix {
                !r.0.starts_with(&account_prefix)
            } else {
                r.0 != principal
            }
        });
    }

    /// Attempts after `cutoff` for the `principal` or `source_ip` field; with
    /// `from_ip`, only those from that address.
    fn count(&self, field: &str, value: &str, from_ip: Option<&str>, cutoff: f64) -> i64 {
        let mut rows = self.rows.lock().unwrap_or_else(|e| e.into_inner());
        rows.retain(|r| r.2 > cutoff);
        rows.iter()
            .filter(|r| from_ip.is_none_or(|ip| r.1.as_deref() == Some(ip)))
            .filter(|r| match field {
                "principal" => r.0 == value,
                _ => r.1.as_deref() == Some(value),
            })
            .count() as i64
    }
}

/// Keyspaces whose collection and index this process has already ensured, so a
/// hot path (a failed login) issues the DDL once, not per request. A failed
/// ensure is not recorded, so it is retried.
#[derive(Default)]
struct EnsuredOnce(std::sync::Mutex<std::collections::HashSet<String>>);

impl EnsuredOnce {
    fn needs(&self, keyspace: &str) -> bool {
        !self
            .0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(keyspace)
    }
    fn done(&self, keyspace: &str) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(keyspace.to_string());
    }
}

fn ensured_collections() -> &'static EnsuredOnce {
    static E: std::sync::OnceLock<EnsuredOnce> = std::sync::OnceLock::new();
    E.get_or_init(EnsuredOnce::default)
}

/// The statement that deletes the stored failed-login rows of one sign-in name
/// (`account_id/user_name`), or (`prefix`) of every name of the account `principal`
/// (`account_id/` followed by anything: another account whose id starts with the same
/// digits is not touched).
fn login_failures_delete(keyspace: &str, principal: &str, prefix: bool) -> String {
    let p = crate::conn::escape(principal);
    if prefix {
        format!("DELETE FROM {keyspace} WHERE `principal` LIKE '{p}/%'")
    } else {
        format!("DELETE FROM {keyspace} WHERE `principal` = '{p}'")
    }
}

fn local_login_failures() -> &'static LocalLoginFailures {
    static L: std::sync::OnceLock<LocalLoginFailures> = std::sync::OnceLock::new();
    L.get_or_init(LocalLoginFailures::default)
}

/// A stored catalog document as a JSON object. A document in the bucket can be
/// valid JSON and still not an object (corrupt, or written by something else);
/// indexing it with `doc["field"] = ...` would panic the request task, so a write
/// path takes the object once and answers an internal error instead.
fn doc_object_mut<'a>(
    doc: &'a mut Value,
    what: &str,
) -> Result<&'a mut serde_json::Map<String, Value>, OpError> {
    doc.as_object_mut().ok_or_else(|| {
        OpError::Internal(format!("the stored {what} document is not a JSON object"))
    })
}

/// Set `key` on a stored catalog document, or an internal error when it is not an object.
fn set_doc_field(doc: &mut Value, what: &str, key: &str, v: Value) -> Result<(), OpError> {
    doc_object_mut(doc, what)?.insert(key.to_string(), v);
    Ok(())
}

/// The CAS step of `set_boundary`: put (or clear) the `boundary` field on a stored
/// principal document. Its own function so a unit test can feed it a document
/// that is not a JSON object (CB-37, CB-63).
fn boundary_step(
    doc: Option<Value>,
    boundary: Option<&Value>,
    missing: &str,
) -> Result<CasStep, OpError> {
    let Some(mut doc) = doc else {
        return Err(OpError::NotFound(missing.to_string()));
    };
    match boundary {
        Some(b) => set_doc_field(&mut doc, "boundary target", "boundary", b.clone())?,
        None => {
            if let Some(o) = doc.as_object_mut() {
                o.remove("boundary");
            }
        }
    }
    Ok(CasStep::Put(doc))
}

/// `change_user_password`'s edit of the stored user document (CB-37, CB-63).
fn user_password_doc(doc: &mut Value, password_hash: String) -> Result<(), OpError> {
    set_doc_field(
        doc,
        "IAM user",
        "password_hash",
        Value::String(password_hash),
    )
}

/// `change_admin_password`'s edit of the stored admin document (CB-37, CB-63).
fn admin_password_doc(doc: &mut Value, hash: String) -> Result<(), OpError> {
    set_doc_field(doc, "admin", "password_hash", Value::String(hash))?;
    doc.as_object_mut().map(|o| o.remove("password"));
    Ok(())
}

#[cfg(test)]
mod non_object_doc_tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_non_object_document_is_an_error_not_a_panic() {
        for mut doc in [json!("text"), json!(7), json!([1, 2]), json!(true)] {
            let err = set_doc_field(&mut doc, "IAM user", "password_hash", json!("h")).unwrap_err();
            assert!(
                matches!(&err, OpError::Internal(m) if m.contains("IAM user") && m.contains("not a JSON object")),
                "{err:?}"
            );
            assert!(doc_object_mut(&mut doc, "group").is_err());
        }
    }

    /// CB-63: each of the four write paths, fed a stored document that is valid
    /// JSON but not an object, answers an internal error instead of panicking.
    /// The paths call these functions, so a call site reverted to
    /// `doc["x"] = ...` fails here (indexing a non-object panics).
    #[test]
    fn every_write_path_answers_an_error_for_a_non_object_document() {
        let bad = || {
            [
                json!("text"),
                json!(7),
                json!([1, 2]),
                json!(null),
                json!(true),
            ]
        };
        for doc in bad() {
            let r = boundary_step(Some(doc.clone()), Some(&json!({"a": 1})), "x");
            assert!(matches!(r, Err(OpError::Internal(_))), "boundary: {r:?}");
        }
        for mut doc in bad() {
            let r = user_password_doc(&mut doc, "h".into());
            assert!(matches!(r, Err(OpError::Internal(_))), "user: {r:?}");
        }
        for mut doc in bad() {
            let r = admin_password_doc(&mut doc, "h".into());
            assert!(matches!(r, Err(OpError::Internal(_))), "admin: {r:?}");
        }
        for doc in bad() {
            let r = add_member_step(Some(doc.clone()), "u");
            assert!(matches!(r, Err(OpError::Internal(_))), "group: {r:?}");
        }
    }

    #[test]
    fn every_write_path_still_edits_an_object_document() {
        match boundary_step(Some(json!({"a": 1})), Some(&json!("b")), "x").unwrap() {
            CasStep::Put(d) => assert_eq!(d, json!({"a": 1, "boundary": "b"})),
            s => panic!("{s:?}"),
        }
        match boundary_step(Some(json!({"boundary": 1})), None, "x").unwrap() {
            CasStep::Put(d) => assert_eq!(d, json!({})),
            s => panic!("{s:?}"),
        }
        assert!(matches!(
            boundary_step(None, None, "x"),
            Err(OpError::NotFound(_))
        ));
        let mut u = json!({"password_hash": "old"});
        user_password_doc(&mut u, "new".into()).unwrap();
        assert_eq!(u, json!({"password_hash": "new"}));
        let mut a = json!({"password": "plain", "password_hash": "old"});
        admin_password_doc(&mut a, "new".into()).unwrap();
        assert_eq!(a, json!({"password_hash": "new"}));
        match add_member_step(Some(json!({"members": ["a"]})), "b").unwrap() {
            CasStep::Put(d) => assert_eq!(d, json!({"members": ["a", "b"]})),
            s => panic!("{s:?}"),
        }
        // An existing member is rewritten unchanged, not kept: that moves the
        // group doc's CAS (see `add_member_step`).
        match add_member_step(Some(json!({"members": ["a"]})), "a").unwrap() {
            CasStep::Put(d) => assert_eq!(d, json!({"members": ["a"]})),
            s => panic!("{s:?}"),
        }
        assert!(matches!(
            add_member_step(None, "a"),
            Err(OpError::NotFound(_))
        ));
    }

    /// The paths must call the functions above: a body that indexes the document
    /// directly would bypass what the two tests above pin.
    #[test]
    fn the_write_paths_call_the_pure_functions() {
        let src = include_str!("catalog.rs");
        let prod = &src[..src.find("#[cfg(test)]\nmod non_object_doc_tests").unwrap()];
        for call in [
            "boundary_step(doc, boundary.as_ref(), missing)",
            "user_password_doc(&mut doc, password_hash.clone())",
            "admin_password_doc(&mut doc, hash)",
            "add_member_step(doc, &u)",
        ] {
            assert!(prod.contains(call), "a write path no longer calls {call}");
        }
    }

    #[test]
    fn an_object_document_takes_the_field() {
        let mut doc = json!({"a": 1});
        set_doc_field(&mut doc, "admin", "password_hash", json!("h")).unwrap();
        assert_eq!(doc, json!({"a": 1, "password_hash": "h"}));
        // The group-add shape: members taken from the object, then put back.
        let obj = doc_object_mut(&mut doc, "group").unwrap();
        assert!(
            obj.get_mut("members")
                .and_then(Value::as_array_mut)
                .is_none()
        );
    }
}

#[cfg(test)]
mod login_limiter_tests {
    use super::*;

    #[test]
    fn the_login_attempts_ddl_runs_once_and_is_retried_after_a_failure() {
        let e = EnsuredOnce::default();
        assert!(e.needs("b.catalog.login_attempts"), "first attempt ensures");
        // The ensure failed: nothing was recorded, so the next attempt retries.
        assert!(e.needs("b.catalog.login_attempts"));
        e.done("b.catalog.login_attempts");
        assert!(
            !e.needs("b.catalog.login_attempts"),
            "once ensured, only the insert runs"
        );
        assert!(e.needs("other.catalog.login_attempts"), "per keyspace");
    }

    fn query_err(kind: couchbase::error::ErrorKind, display: &str) -> StorageError {
        StorageError::Internal(crate::conn::tag_query_error(&kind, display))
    }

    /// A KV read that missed its deadline means storage is not answering: the
    /// query-service fallback of `get_doc_or_none` would wait a further
    /// query timeout (75 s) on the same hung cluster, so it is not tried. Any
    /// other KV error still falls back (an older deployment without the
    /// collection).
    #[test]
    fn a_kv_deadline_miss_is_not_retried_through_the_query_service() {
        let deadline = crate::resilience::deadline_error(
            crate::resilience::CallKind::Read,
            "get",
            Duration::from_secs(12),
        );
        assert!(!kv_error_falls_back_to_query(&deadline));
        let sdk = StorageError::Internal("collection not found".into());
        assert!(kv_error_falls_back_to_query(&sdk));
    }

    #[test]
    fn only_the_exact_keyspace_not_found_reads_as_zero() {
        use couchbase::error::ErrorKind;
        let missing = query_err(
            ErrorKind::CollectionNotFound,
            r#"collection not found: {"extended_context":{"statement":"SELECT 1","code":12003,"message":"Keyspace not found in CB datastore: default:b.catalog.login_attempts","descs":[]}}"#,
        );
        let no_index = query_err(
            ErrorKind::PlanningFailure,
            r#"planning failure: {"extended_context":{"statement":"SELECT 1","code":4000,"message":"No index available on keyspace default:b.catalog.login_attempts","descs":[]}}"#,
        );
        assert!(is_keyspace_not_found(&missing));
        assert!(!is_keyspace_not_found(&no_index));
        assert_eq!(login_failures_on_error(true, false, 0), 0);
        assert_eq!(
            login_failures_on_error(false, false, 0),
            i64::MAX,
            "fail closed"
        );
        assert_eq!(
            login_failures_on_error(false, true, 0),
            0,
            "explicit opt-in only"
        );
    }

    /// Security: a principal, role or session name containing "12003" (or the
    /// words "keyspace not found") is echoed in the statement of ANY query
    /// error. It must not read as a missing collection, which would turn a
    /// failed policy read into "no policy" (fail open) and a failed delete into
    /// success.
    #[test]
    fn a_name_containing_12003_does_not_read_as_a_missing_keyspace() {
        use couchbase::error::ErrorKind;
        for echoed in ["role-12003", "keyspace not found", "x' 12003 '"] {
            let display = serde_json::json!({"extended_context": {
                "statement": format!("SELECT RAW d FROM `b`.`catalog`.`policies` d WHERE d.`name` = '{echoed}'"),
                "code": 5000,
                "message": format!("Internal Error near '{echoed}'"),
                "descs": [],
            }})
            .to_string();
            let e = query_err(
                ErrorKind::InternalServerFailure,
                &format!("internal server failure: {display}"),
            );
            assert!(!is_keyspace_not_found(&e), "{echoed}");
        }
        // Text that merely looks like the tag, inside an untagged error, is not one.
        let forged =
            StorageError::Internal("boom cb-query-error[codes=12003] role-12003".to_string());
        assert!(!is_keyspace_not_found(&forged));
        // An untagged error (KV, transport) never reads as a missing keyspace.
        assert!(!is_keyspace_not_found(&StorageError::Internal(
            "keyspace not found code 12003".into()
        )));
    }

    #[test]
    fn unstored_failures_still_trip_the_lockout() {
        let l = LocalLoginFailures::default();
        for _ in 0..5 {
            l.record("admin", Some("10.0.0.1"), 100.0);
        }
        l.record("other", Some("10.0.0.2"), 100.0);
        assert_eq!(l.count("principal", "admin", None, 50.0), 5);
        assert_eq!(l.count("source_ip", "10.0.0.1", None, 50.0), 5);
        assert_eq!(l.count("principal", "admin", Some("10.0.0.1"), 50.0), 5);
        assert_eq!(
            l.count("principal", "admin", Some("10.9.9.9"), 50.0),
            0,
            "a failure from another address does not count"
        );
        assert_eq!(
            l.count("principal", "admin", None, 100.0),
            0,
            "outside the window"
        );
        // Counted on a missing collection too, so a failed write cannot hide attempts.
        assert_eq!(login_failures_on_error(true, false, 5), 5);
    }
}

// -------------------------------------------------------------- RateLimitStore (4)
impl RateLimitStore for CouchbaseCatalogStore {
    // Real windowed counters. Failed admin/IAM logins are recorded as rows in
    // `catalog.login_attempts`; the counts drive the server's lockout (5 per
    // principal / 20 per IP within a 15-minute window). Only the management and
    // IAM login paths reach here — SigV4 data-plane requests do not — so this
    // gates brute force without touching normal traffic. Counts FAIL CLOSED (see
    // count_login_failures): a real query error is treated as over-the-limit so a
    // Couchbase blip cannot open a brute-force window (opt out with
    // EXTENDDB_RATE_LIMIT_FAIL_OPEN=1). A not-yet-created collection still reads as
    // zero — genuinely no attempts recorded.

    /// Failures of one principal from one source address only, so a third
    /// party cannot lock the principal out of its own address.
    fn count_principal_failures(
        &self,
        principal: &str,
        source_ip: &str,
        window_seconds: i64,
    ) -> Pin<Box<dyn Future<Output = Result<i64, OpError>> + Send>> {
        let (this, principal, ip) = (self.clone(), principal.to_string(), source_ip.to_string());
        Box::pin(async move {
            Ok(this
                .count_login_failures("principal", &principal, Some(&ip), window_seconds)
                .await)
        })
    }

    fn count_ip_failures(
        &self,
        source_ip: &str,
        window_seconds: i64,
    ) -> Pin<Box<dyn Future<Output = Result<i64, OpError>> + Send>> {
        let (this, ip) = (self.clone(), source_ip.to_string());
        Box::pin(async move {
            Ok(this
                .count_login_failures("source_ip", &ip, None, window_seconds)
                .await)
        })
    }

    fn record_failed_login(
        &self,
        principal: &str,
        source_ip: Option<&str>,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let (this, principal, ip) = (
            self.clone(),
            principal.to_string(),
            source_ip.map(str::to_string),
        );
        Box::pin(async move {
            // Fire-and-forget: no error channel. One row per attempt, unique
            // random key; the collection is created on first use for a
            // deployment initialised before it joined CATALOG_COLLECTIONS.
            let write = async {
                let ks = this.conn.catalog("login_attempts");
                // Two DDL statements per unauthenticated failure was an
                // amplification vector (S1-02/S1-03): ensure once per process,
                // retry only after a failure.
                if ensured_collections().needs(&ks) {
                    this.ensure_catalog_collection("login_attempts").await?;
                    ensured_collections().done(&ks);
                }
                let key = format!("att#{}", crate::bootstrap::random_hex(16));
                this.conn
                    .insert_new(
                        &this.conn.catalog("login_attempts"),
                        &key,
                        &serde_json::json!({
                            "principal": principal,
                            "source_ip": ip,
                            "attempted_at": Self::now(),
                        }),
                    )
                    .await
                    .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
                Ok::<(), OpError>(())
            };
            if let Err(e) = write.await {
                // The attempt could not be stored: count it in memory so the
                // lockout still trips on this instance (the count adds it in).
                tracing::error!(
                    "record_failed_login: the attempt for {principal} was not stored, counting it in memory: {e:?}"
                );
                local_login_failures().record(&principal, ip.as_deref(), Self::now());
            }
        })
    }

    fn cleanup_old_attempts(
        &self,
        max_age_seconds: i64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        let this = self.clone();
        Box::pin(async move {
            let cutoff = Self::now() - max_age_seconds as f64;
            // Tolerate a missing collection / transient error: cleanup is
            // best-effort and the window bounds the collection anyway.
            let _ = this
                .conn
                .exec(&format!(
                    "DELETE FROM {} WHERE `attempted_at` < {cutoff}",
                    this.conn.catalog("login_attempts")
                ))
                .await;
        })
    }
}

// --------------------------------------------- IAM store helpers (QE round 2)

/// How long a catalog read-modify-write retries lost CAS races, as the
/// engine's single-item `CAS_DEADLINE`.
const CATALOG_CAS_DEADLINE: Duration = Duration::from_secs(10);

/// What one [`CouchbaseCatalogStore::cas_update`] step does with the document.
#[derive(Debug)]
enum CasStep {
    /// Write this document (inserted if it was absent).
    Put(Value),
    /// Remove the document.
    Remove,
    /// Leave it as it is.
    Keep,
}

/// Jittered exponential backoff between CAS attempts (200 µs → ~12.8 ms), the
/// shape of the engine's `cas_backoff`, so racing writers spread out.
async fn catalog_cas_backoff(attempt: usize) {
    let base_us = 200u64.saturating_mul(1u64 << attempt.min(6));
    let mut b = [0u8; 2];
    let _ = getrandom::getrandom(&mut b);
    let jitter = u64::from(u16::from_le_bytes(b)) % base_us.max(1);
    tokio::time::sleep(Duration::from_micros(jitter)).await;
}

/// The flat policy-document strings from a read of one policies doc. A
/// missing doc is "no policies"; any other failure is an error, never an
/// empty list: silently dropping one source can drop an explicit Deny while
/// an Allow from another source still loads (fail-open).
fn policy_documents_from(
    key: &str,
    read: Result<Option<Value>, StorageError>,
) -> Result<Vec<String>, OpError> {
    let doc = read.map_err(|e| {
        OpError::Internal(format!(
            "policy read of {key}: {}",
            crate::conn::untagged(&e)
        ))
    })?;
    Ok(doc
        .and_then(|d| {
            d.get("documents").and_then(|v| v.as_array()).map(|a| {
                a.iter()
                    .map(|v| match v {
                        Value::String(s) => s.clone(),
                        other => other.to_string(),
                    })
                    .collect()
            })
        })
        .unwrap_or_default())
}

/// A group doc with `user` removed from its `members`; `None` if not a member.
fn without_member(mut doc: Value, user: &str) -> Option<Value> {
    let members = doc.get_mut("members")?.as_array_mut()?;
    let before = members.len();
    members.retain(|m| m.as_str() != Some(user));
    let removed = members.len() != before;
    removed.then_some(doc)
}

/// The user names a group doc's `members` lists.
fn members_of(group_doc: &Value) -> Vec<String> {
    group_doc
        .get("members")
        .and_then(Value::as_array)
        .map(|m| {
            m.iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// True when a group doc's `members` lists `user`.
fn lists_member(group_doc: &Value, user: &str) -> bool {
    group_doc
        .get("members")
        .and_then(Value::as_array)
        .is_some_and(|m| m.iter().any(|v| v.as_str() == Some(user)))
}

/// The `groups` list on a user doc: the groups the user was added to, kept a
/// superset of the groups whose `members` lists the user (the group doc stays
/// the truth; see `add_group_member`). `None` when the doc carries no
/// well-formed list — a user whose memberships predate the field, until
/// `migrate` records them: those are read by scan, because a partial list
/// would hide a group, and with it that group's explicit Deny (#82).
pub(crate) fn listed_groups(user_doc: &Value) -> Option<Vec<String>> {
    user_doc
        .get("groups")?
        .as_array()?
        .iter()
        .map(|g| g.as_str().map(str::to_string))
        .collect()
}

/// What a KV read of a user doc says about the user's groups: `Some(list)` to
/// verify by key, `None` to fall back to the scan (a doc with no list).
///
/// No user doc at all is "no groups", not a scan: a group gains a member only
/// through `add_group_member`, which refuses a user without a doc (NotFound,
/// as before the list), and `delete_user` takes the user off every group
/// before its doc goes. So no group written through the API lists such a
/// principal. It is the one seeded straight into `access_keys` (a demo or
/// test rig seeds `admin` this way), and scanning for it put the query and index services
/// back on every authorization-cache miss (#271).
///
/// A failed read is an error, never "no groups": dropping a group drops its
/// explicit Deny (fail-open).
fn group_list_from(
    key: &str,
    read: Result<Option<Value>, StorageError>,
) -> Result<Option<Vec<String>>, OpError> {
    match read.map_err(|e| {
        OpError::Internal(format!("user read of {key}: {}", crate::conn::untagged(&e)))
    })? {
        None => Ok(Some(Vec::new())),
        Some(doc) => Ok(listed_groups(&doc)),
    }
}

/// The groups `user` belongs to, from the groups its user doc lists, each with
/// its group doc (`None`: no such group). A listed group counts only when its
/// doc lists the user — a removal's leftover, a deleted group, or a group
/// re-created under the same name (which starts empty) is dropped — so the
/// list can never add a group the group docs do not; duplicates collapse.
fn verified_groups(user: &str, listed: Vec<(String, Option<Value>)>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for (group, doc) in listed {
        if doc.as_ref().is_some_and(|d| lists_member(d, user)) && !out.contains(&group) {
            out.push(group);
        }
    }
    out
}

/// A user doc with `group` on its `groups` list, and whether that changed it.
/// A doc without a well-formed list comes back unchanged: starting one here
/// would hide the memberships recorded before the list existed (they stay
/// read by scan until `migrate` records the whole list).
fn with_listed_group(mut doc: Value, group: &str) -> (Value, bool) {
    if listed_groups(&doc).is_none() {
        return (doc, false);
    }
    match doc.get_mut("groups").and_then(Value::as_array_mut) {
        Some(list) if !list.iter().any(|g| g.as_str() == Some(group)) => {
            list.push(Value::String(group.to_string()));
            (doc, true)
        }
        _ => (doc, false),
    }
}

/// A user doc with `group` off its `groups` list, and whether that changed it.
fn without_listed_group(mut doc: Value, group: &str) -> (Value, bool) {
    match doc.get_mut("groups").and_then(Value::as_array_mut) {
        Some(list) => {
            let before = list.len();
            list.retain(|g| g.as_str() != Some(group));
            let changed = list.len() != before;
            (doc, changed)
        }
        None => (doc, false),
    }
}

/// A user doc with its `groups` list set to `groups` when it has none (or a
/// malformed one), or its well-formed list with each of `groups` it misses
/// appended (the `migrate` backfill); `None` when nothing changes (the list
/// already holds them all), or the doc is not an object. A list only gains
/// groups here.
fn with_group_list(mut doc: Value, groups: Vec<String>) -> Option<Value> {
    let current = listed_groups(&doc);
    let mut list: Vec<Value> = current
        .clone()
        .unwrap_or_default()
        .into_iter()
        .map(Value::String)
        .collect();
    for g in groups {
        let g = Value::String(g);
        if !list.contains(&g) {
            list.push(g);
        }
    }
    if current.is_some_and(|c| c.len() == list.len()) {
        return None;
    }
    doc.as_object_mut()?
        .insert("groups".to_string(), Value::Array(list));
    Some(doc)
}

/// The keys of the user rows (`{id, a: account_id, n: user_name, g: groups}`)
/// whose `groups` is missing or malformed, or misses a group of the group
/// rows (`{a: account_id, n: group_name, m: members}`) that lists the user.
fn users_needing_group_list(users: &[Value], groups: &[Value]) -> Vec<String> {
    let s = |v: &Value, k: &str| v.get(k).and_then(Value::as_str).map(str::to_string);
    let mut member_of: std::collections::HashMap<(String, String), Vec<String>> =
        Default::default();
    for g in groups {
        let (Some(account), Some(name)) = (s(g, "a"), s(g, "n")) else {
            continue;
        };
        for m in g
            .get("m")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
        {
            member_of
                .entry((account.clone(), m.to_string()))
                .or_default()
                .push(name.clone());
        }
    }
    users
        .iter()
        .filter_map(|u| {
            let id = s(u, "id")?;
            let list = u
                .get("g")
                .and_then(|g| listed_groups(&serde_json::json!({ "groups": g })));
            let needs = match (list, s(u, "a"), s(u, "n")) {
                (None, _, _) => true,
                (Some(list), Some(a), Some(n)) => member_of
                    .get(&(a, n))
                    .is_some_and(|gs| gs.iter().any(|g| !list.contains(g))),
                (Some(_), _, _) => false,
            };
            needs.then_some(id)
        })
        .collect()
}

/// How long an AddUserToGroup's `groups_adding` marker holds its group on the
/// user's list against an unlisting. An add issues its member write only
/// within [`ADD_WRITE_WINDOW`] of the marker and abandons it if still pending
/// then, so a marker older than this belongs to an add whose member write can
/// no longer land (or a crashed add). Its group stays listed if that write
/// did land, because the group doc then lists the user.
const ADD_MARKER_TTL: u64 = 600;

/// How long after its marker an AddUserToGroup may still write the group
/// doc's `members`: it issues no member write after this, and abandons one
/// still pending (its outcome is then unknown, and the marker stays).
const ADD_WRITE_WINDOW: Duration = Duration::from_secs(30);

/// Clock-skew allowance when one pod judges the age of a marker another
/// pod stamped.
const ADD_CLOCK_MARGIN: u64 = 30;

/// How long a DeleteUser's `deleting_at` holds off AddUserToGroup calls (a
/// DeleteUser that stopped without clearing it).
const DELETE_HOLD: u64 = 300;

/// How long a DeleteUser may cascade once it has marked the user. It is
/// abandoned (and fails) past this, so its cascade is over while the mark still
/// holds off adds, even on a pod whose clock runs ADD_CLOCK_MARGIN ahead.
const DELETE_RUN_LIMIT: Duration = Duration::from_secs(DELETE_HOLD - ADD_CLOCK_MARGIN - 30);

// The cascade ends inside the hold on any pod's clock, and has time to wait
// out the adds in flight (`user_doc_without_adds_in_flight`) first.
const _: () = assert!(DELETE_RUN_LIMIT.as_secs() + ADD_CLOCK_MARGIN < DELETE_HOLD);
const _: () =
    assert!(DELETE_RUN_LIMIT.as_secs() > 2 * (ADD_WRITE_WINDOW.as_secs() + ADD_CLOCK_MARGIN + 5));

/// What a DeleteUser found when it tried to mark the user.
enum DeleteMark {
    NoUser,
    /// Another DeleteUser's mark is still fresh.
    Held,
    Ours,
}

// A marker outlives its add's member write by far, on any pod's clock.
const _: () = assert!(ADD_MARKER_TTL >= 10 * (ADD_WRITE_WINDOW.as_secs() + ADD_CLOCK_MARGIN));

/// DeleteUser's step on one group doc: take the user off its `members`. A group
/// the user doc lists or carries an add marker for (`bump`) is rewritten even
/// when the user is not (yet) a member. An add's member write is a CAS replace,
/// and one abandoned at the end of its window (`MemberWrite::Unknown`) may still
/// reach the server later with the CAS it read. The rewrite moves the group's
/// CAS, so that write fails instead of putting the user back after the cascade.
/// Otherwise the membership, and its Deny, would survive the user and be hidden
/// from a re-created user by its empty list.
fn cascade_group_step(doc: Option<Value>, user_name: &str, bump: bool) -> CasStep {
    let Some(doc) = doc else { return CasStep::Keep };
    match without_member(doc.clone(), user_name) {
        Some(next) => CasStep::Put(next),
        None if bump => CasStep::Put(doc),
        None => CasStep::Keep,
    }
}

/// The outcome of an AddUserToGroup's member write ([`member_write_within`]).
#[derive(Debug)]
enum MemberWrite {
    Done,
    /// Nothing was written: the group doc is gone (NotFound), or the window
    /// closed before the write was issued.
    NotWritten(OpError),
    /// It may still commit: a KV error, or abandoned at the window's end.
    Unknown(OpError),
}

/// Run an add's member write within its window: not started once `end` has
/// passed, and dropped (abandoned) if still pending at `end`.
async fn member_write_within<F>(end: tokio::time::Instant, write: F) -> MemberWrite
where
    F: std::future::Future<Output = Result<(), OpError>>,
{
    if tokio::time::Instant::now() >= end {
        return MemberWrite::NotWritten(OpError::Internal(format!(
            "AddUserToGroup: the {ADD_WRITE_WINDOW:?} write window closed before the member write"
        )));
    }
    match tokio::time::timeout_at(end, write).await {
        Ok(Ok(())) => MemberWrite::Done,
        Ok(Err(e @ OpError::NotFound(_))) => MemberWrite::NotWritten(e),
        Ok(Err(e)) => MemberWrite::Unknown(e),
        Err(_) => MemberWrite::Unknown(OpError::Internal(format!(
            "AddUserToGroup: member write abandoned at the end of its {ADD_WRITE_WINDOW:?} window"
        ))),
    }
}

/// `(at, group)` of every `groups_adding` marker on a user doc, whatever its age.
fn add_markers(user_doc: &Value) -> Vec<(u64, String)> {
    user_doc
        .get("groups_adding")
        .and_then(Value::as_object)
        .map(|m| {
            m.values()
                .filter_map(|v| Some((v.get("at")?.as_u64()?, v.get("g")?.as_str()?.to_string())))
                .collect()
        })
        .unwrap_or_default()
}

/// The group of every add marker on a user doc, whatever its age.
fn marked_groups(user_doc: &Value) -> Vec<String> {
    add_markers(user_doc).into_iter().map(|(_, g)| g).collect()
}

/// Whether an add marker on the doc may still have its member write ahead
/// or pending: younger than [`ADD_WRITE_WINDOW`] plus [`ADD_CLOCK_MARGIN`]
/// (a marker stamped in the future counts as fresh).
fn adds_in_flight(user_doc: &Value, now: u64) -> bool {
    let window = ADD_WRITE_WINDOW.as_secs() + ADD_CLOCK_MARGIN;
    add_markers(user_doc)
        .iter()
        .any(|(at, _)| now.saturating_sub(*at) < window)
}

/// Whether a DeleteUser is deleting this user (`deleting_at` younger than
/// [`DELETE_HOLD`]): AddUserToGroup then answers NotFound.
fn being_deleted(user_doc: &Value, now: u64) -> bool {
    user_doc
        .get("deleting_at")
        .and_then(Value::as_u64)
        .is_some_and(|at| now.saturating_sub(at) < DELETE_HOLD)
}

/// A user doc marked as being deleted at `now` by the DeleteUser `by`; `None`
/// if not an object.
fn with_deleting_mark(mut doc: Value, now: u64, by: &str) -> Option<Value> {
    let o = doc.as_object_mut()?;
    o.insert("deleting_at".to_string(), serde_json::json!(now));
    o.insert("deleting_by".to_string(), serde_json::json!(by));
    Some(doc)
}

/// A user doc with the deleting mark of DeleteUser `by` removed; `None` if it
/// carries no mark or another DeleteUser's: only a mark's owner clears it.
fn without_deleting_mark(mut doc: Value, by: &str) -> Option<Value> {
    if doc.get("deleting_by").and_then(Value::as_str) != Some(by) {
        return None;
    }
    let o = doc.as_object_mut()?;
    o.remove("deleting_at");
    o.remove("deleting_by");
    Some(doc)
}

/// DeleteUser `by`'s last step on the user doc, for `cas_update`: remove it
/// while it carries `by`'s mark, so the remove is a CAS remove of a doc with
/// that mark. A doc whose mark was cleared (or is another call's) stays, and
/// the call fails; a doc already gone is done.
fn final_user_removal_step(doc: Option<Value>, by: &str) -> Result<CasStep, OpError> {
    match doc {
        None => Ok(CasStep::Keep),
        Some(d) if d.get("deleting_by").and_then(Value::as_str) == Some(by) => Ok(CasStep::Remove),
        Some(_) => Err(OpError::Internal(
            "DeleteUser: the user's deleting mark is no longer this call's; the user was not removed".to_string(),
        )),
    }
}

/// AddUserToGroup's member write, for `cas_update`: add `user` to `members`.
/// A group that already lists the user is rewritten unchanged rather than
/// kept: that moves its CAS, so a cascade write DeleteUser abandoned (one
/// that would take the user off `members`) fails instead of undoing this add.
fn add_member_step(doc: Option<Value>, user: &str) -> Result<CasStep, OpError> {
    let Some(mut doc) = doc else {
        return Err(OpError::NotFound("group not found".to_string()));
    };
    let obj = doc_object_mut(&mut doc, "group")?;
    let mut members = obj
        .get_mut("members")
        .and_then(Value::as_array_mut)
        .map(std::mem::take)
        .unwrap_or_default();
    if !members.iter().any(|m| m.as_str() == Some(user)) {
        members.push(Value::String(user.to_string()));
    }
    obj.insert("members".to_string(), Value::Array(members));
    Ok(CasStep::Put(doc))
}

/// DeleteUser's removal of one listed access key, for `cas_update`: remove it
/// while it is still `account_id`/`user_name`'s.
fn owned_key_removal_step(doc: Option<Value>, account_id: &str, user_name: &str) -> CasStep {
    let owned = doc.as_ref().is_some_and(|d| {
        d.get("account_id").and_then(Value::as_str) == Some(account_id)
            && d.get("principal_name").and_then(Value::as_str) == Some(user_name)
    });
    if owned {
        CasStep::Remove
    } else {
        CasStep::Keep
    }
}

/// Why a key just created for a user must be taken back, from the user doc
/// read after the insert: the user is gone, or a DeleteUser is under way (its
/// key listing may have missed the key). A failed read takes it back too.
fn key_creation_refusal(user: Result<Option<&Value>, &OpError>, now: u64) -> Option<OpError> {
    match user {
        Ok(Some(doc)) if !being_deleted(doc, now) => None,
        Ok(Some(_)) => Some(OpError::HasDependents(
            "Cannot create access key: a DeleteUser of this user is in progress; retry later"
                .to_string(),
        )),
        Ok(None) => Some(OpError::NotFound("IAM user not found".to_string())),
        Err(e) => Some(OpError::Internal(format!(
            "user re-read after the access key insert: {e:?}"
        ))),
    }
}

/// A DeleteUser's own id for its mark (`deleting_by`).
fn new_delete_id() -> Result<String, OpError> {
    let mut b = [0u8; 8];
    getrandom::getrandom(&mut b)
        .map_err(|e| OpError::Internal(format!("no OS randomness for a DeleteUser id: {e}")))?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

/// Seconds since the epoch.
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// A random id for one AddUserToGroup's marker.
fn add_op_id() -> Result<String, OpError> {
    let mut b = [0u8; 8];
    getrandom::getrandom(&mut b).map_err(|e| OpError::Internal(format!("random op id: {e}")))?;
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

/// The groups of the fresh (younger than [`ADD_MARKER_TTL`]) AddUserToGroup
/// markers on a user doc: `groups_adding` is `{op: {"g": group, "at": secs}}`.
fn adding_groups(user_doc: &Value, now: u64) -> Vec<String> {
    user_doc
        .get("groups_adding")
        .and_then(Value::as_object)
        .map(|m| {
            m.values()
                .filter(|v| {
                    v.get("at")
                        .and_then(Value::as_u64)
                        .is_some_and(|at| now.saturating_sub(at) < ADD_MARKER_TTL)
                })
                .filter_map(|v| v.get("g").and_then(Value::as_str).map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// A user doc with `group` on its `groups` list (when it has a well-formed
/// one, see [`with_listed_group`]) and the marker of add `op` recorded;
/// `None` when the doc is not an object.
fn with_add_marker(doc: Value, group: &str, op: &str, now: u64) -> Option<Value> {
    let (mut doc, _) = with_listed_group(doc, group);
    let obj = doc.as_object_mut()?;
    let markers = obj
        .entry("groups_adding")
        .or_insert_with(|| Value::Object(Default::default()));
    if !markers.is_object() {
        *markers = Value::Object(Default::default());
    }
    markers
        .as_object_mut()?
        .insert(op.to_string(), serde_json::json!({"g": group, "at": now}));
    Some(doc)
}

/// A user doc with `group` listed again (when it has a well-formed list), the
/// marker of add `op` dropped, and every expired marker pruned; and whether
/// that changed it.
fn with_add_done(doc: Value, group: &str, op: &str, now: u64) -> (Value, bool) {
    let (mut doc, mut changed) = with_listed_group(doc, group);
    let mut empty = false;
    if let Some(m) = doc.get_mut("groups_adding").and_then(Value::as_object_mut) {
        let before = m.len();
        m.retain(|k, v| {
            k != op
                && v.get("at")
                    .and_then(Value::as_u64)
                    .is_some_and(|at| now.saturating_sub(at) < ADD_MARKER_TTL)
        });
        changed |= m.len() != before;
        empty = m.is_empty();
    }
    if empty {
        doc.as_object_mut().map(|o| o.remove("groups_adding"));
        changed = true;
    }
    (doc, changed)
}

/// What [`CouchbaseCatalogStore::backfill_group_lists`] did.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct GroupListBackfill {
    /// User docs given their `groups` list (they had none, or a malformed one).
    pub recorded: usize,
    /// Well-formed but short lists completed with the groups they lacked.
    pub completed: usize,
    /// User docs left as they are because they are not an object or their
    /// key is not `{account_id}#{user_name}` of their own fields; still read
    /// by scan.
    pub skipped: usize,
    /// User docs still without the list after repeated concurrent edits
    /// (still read by scan).
    pub lost_race: usize,
    /// Well-formed lists still short after repeated concurrent edits.
    /// Authorization reads them without a scan, so these users miss the groups
    /// the lists lack, Deny statements included, until a migrate completes them.
    pub short_left: usize,
}

/// Statements deleting what an account owns: dependents first and the account
/// doc last, so a cascade that fails part-way is finished by a retry; keys and
/// sessions first of all, so they stop authenticating before anything else.
/// Boundaries and tags are fields of the user and role docs. `ks` names a
/// catalog collection's keyspace.
fn account_cascade(ks: impl Fn(&str) -> String, account_id: &str) -> Vec<String> {
    let a = crate::conn::escape(account_id);
    let by_field = |c: &str| format!("DELETE FROM {} d WHERE d.`account_id` = '{a}'", ks(c));
    vec![
        by_field("access_keys"),
        by_field("sessions"),
        // Policy docs carry no account field: their keys start `{account}#`.
        format!(
            "DELETE FROM {} d WHERE META(d).id >= '{a}#' AND META(d).id < '{a}$'",
            ks("policies")
        ),
        by_field("groups"),
        by_field("roles"),
        by_field("users"),
        // By field, not key, so the bootstrap's name-keyed default account
        // deletes the same way as API-created ones.
        by_field("accounts"),
    ]
}

/// A bcrypt hash at the server's cost, verified against when the principal or
/// its hash is missing, so every login costs one bcrypt and its timing does
/// not say whether the name exists (SC-38).
fn dummy_password_hash() -> &'static str {
    static HASH: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    HASH.get_or_init(|| {
        bcrypt::hash("extenddb login timing equaliser", bcrypt::DEFAULT_COST).unwrap_or_default()
    })
}

/// bcrypt-verify on the blocking pool, off the async workers (it is
/// deliberately slow). With no hash it verifies against
/// [`dummy_password_hash`] and answers false.
async fn bcrypt_verify(password: String, hash: Option<String>) -> Result<bool, OpError> {
    tokio::task::spawn_blocking(move || match hash {
        Some(h) => bcrypt::verify(&password, &h).unwrap_or(false),
        None => {
            let _ = bcrypt::verify(&password, dummy_password_hash());
            false
        }
    })
    .await
    .map_err(|e| OpError::Internal(format!("bcrypt task: {}", crate::conn::untagged(&e))))
}

/// Draws of a generated access key id before CreateAccessKey gives up.
const ACCESS_KEY_ID_ATTEMPTS: usize = 5;

/// A new access key id: `AKIAEXTENDDB` and 8 random upper-case letters or
/// digits (about 41 bits), which keeps the 20-character shape
/// [`is_aws_access_key_id`] and the SDKs expect. Hex gave 32 bits.
fn new_access_key_id() -> String {
    const ALPHABET: &[u8; 36] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";
    let mut b = [0u8; 8];
    // A failed read leaves zeros; the insert then collides and the next draw
    // is a new attempt (the same fallback as the CAS backoff jitter).
    let _ = getrandom::getrandom(&mut b);
    let tail: String = b
        .iter()
        .map(|x| ALPHABET[usize::from(*x) % ALPHABET.len()] as char)
        .collect();
    format!("AKIAEXTENDDB{tail}")
}

/// An AWS access-key id: `AKIA` and 16 upper-case letters or digits.
fn is_aws_access_key_id(id: &str) -> bool {
    id.len() == 20
        && id.starts_with("AKIA")
        && id
            .bytes()
            .skip(4)
            .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
}

/// Document key of a metrics row — its identity (metric, minute, table, index,
/// operation), hashed past Couchbase's key limit as `engine::table_key` does,
/// so a long table or index name cannot fail the row.
fn metrics_key(r: &MetricsRow) -> String {
    let bucket = r.bucket.unix_timestamp();
    // A row of the whole deployment keeps the key it always had; a row of an
    // account adds the account, so two accounts' rows never merge.
    let account = row_account(r).map_or_else(String::new, |a| format!("{a}#"));
    let key = format!(
        "{account}{}#{bucket}#{}#{}#{}",
        r.metric,
        r.table_name.as_deref().unwrap_or("-"),
        r.index_name.as_deref().unwrap_or("-"),
        r.operation.as_deref().unwrap_or("-")
    );
    if key.len() <= crate::engine::MAX_RAW_KEY_LEN {
        return key;
    }
    use sha2::{Digest, Sha256};
    format!(
        "{account}{}#{bucket}#H#{:x}",
        r.metric,
        Sha256::digest(key.as_bytes())
    )
}

/// The account a metrics row was recorded for; `None` for the whole deployment
/// (and always before ExtendDB's metrics carried an account).
fn row_account(r: &MetricsRow) -> Option<&str> {
    r.account_id.as_deref().filter(|a| !a.is_empty())
}

/// `r` added to the stored aggregate of its bucket (`None`: the first part):
/// sums and counts add, min and max fold.
fn merge_metrics(stored: Option<&Value>, r: &MetricsRow) -> Value {
    let num = |k: &str| stored.and_then(|d| d.get(k)).and_then(Value::as_f64);
    let count = stored
        .and_then(|d| d.get("count"))
        .and_then(Value::as_i64)
        .unwrap_or(0)
        .saturating_add(r.count);
    serde_json::json!({
        "bucket": r.bucket.unix_timestamp(),
        "account_id": row_account(r),
        "metric": r.metric,
        "table_name": r.table_name,
        "index_name": r.index_name,
        "operation": r.operation,
        "sum": num("sum").unwrap_or(0.0) + r.sum,
        "count": count,
        "min": num("min").map_or(r.min, |m| m.min(r.min)),
        "max": num("max").map_or(r.max, |m| m.max(r.max)),
    })
}

/// The data a session document carries for authorization.
fn session_data_of(doc: &Value) -> SessionData {
    SessionData {
        session_policy: doc
            .get("session_policy")
            .filter(|p| !p.is_null())
            .map(|p| harden_policy(&p.to_string(), None)),
        session_tags: CouchbaseCatalogStore::tags_from(doc.get("session_tags")),
        // aws:TokenIssueTime for the role session, RFC 3339 UTC.
        created_at: doc
            .get("created_at")
            .and_then(Value::as_f64)
            .and_then(|s| time::OffsetDateTime::from_unix_timestamp(s as i64).ok())
            .and_then(|t| {
                t.format(&time::format_description::well_known::Rfc3339)
                    .ok()
            }),
    }
}

// --------------------------------------------------- policy hardening (QE AU-10)
//
// `dynamodb:LeadingKeys` is now extracted and enforced upstream (#418) for every
// key-bearing operation — GetItem/PutItem/UpdateItem/DeleteItem, Query, Scan,
// BatchGetItem/BatchWriteItem and TransactGetItems/TransactWriteItems — matching
// IAM (a Scan has no partition, so a `ForAllValues` allow is vacuously met and
// permitted). The former store-time compensation (a `Null: false` presence guard
// on LeadingKeys Allows and an absent-key companion on LeadingKeys Denies) is
// therefore retired: it is redundant and would over-deny (e.g. Scan under
// ForAllValues). Tenant-isolation coverage moved to the upstream
// `test_fgac_leading_keys` conformance suite.
// `${aws:username}` is still expanded here — for IAM users only, as in AWS — since
// the evaluator leaves it as a literal.
//
// Round 2 (QE AU-48/49/51/52/58), more evaluator gaps closed the same way:
//  * condition-key names were matched exactly by the pre-#420 evaluator but are
//    case-insensitive in IAM, so they are rewritten to the evaluator's spelling
//    first — a lowercase `dynamodb:leadingkeys` otherwise bypassed all of the
//    above. (#420 later made the evaluator case-insensitive itself; the rewrite
//    is harmless now.) `aws:ResourceTag/*` is kept as written: upstream #421
//    resolves resource tags only under that key (`dynamodb:ResourceTag/*` is
//    absent, with a migrate for old policies);
//  * a Deny using a negated operator gets companions for the keys being absent,
//    which IAM evaluates as true and upstream as false (condition.rs:110-112);
//  * a Deny on `dynamodb:Attributes` also covers paths under a denied attribute
//    (`a.b`, `a[0]`) and compound `#placeholder` paths, because upstream hands
//    over raw ProjectionExpression tokens (request_helpers.rs:203-224);
//  * an Allow conditioned on `dynamodb:Attributes` needs the key present, like
//    LeadingKeys: with no projection upstream leaves it absent and an allow-list
//    passed vacuously (request_helpers.rs:203-208).
// `validate_policy_keys` refuses, when a policy is stored, condition keys the
// evaluator can never resolve. Stored documents stay exactly as written.

const LEADING_KEYS: &str = "dynamodb:LeadingKeys";
const ATTRIBUTES: &str = "dynamodb:Attributes";

/// The request keys upstream's `RequestContext::resolve_key` resolves, spelled
/// as it matches them.
const REQUEST_KEYS: [&str; 23] = [
    LEADING_KEYS,
    ATTRIBUTES,
    "dynamodb:Select",
    "dynamodb:ReturnValues",
    "dynamodb:ReturnConsumedCapacity",
    "dynamodb:FullTableScan",
    "dynamodb:EnclosingOperation",
    // AWS global keys the pinned upstream evaluator resolves from the request /
    // principal context (crates/auth/src/policy/context.rs `resolve_key`). Before
    // the evaluator populated these, accepting them would have let a Deny silently
    // never apply, so we refused them; it now resolves them (and fails closed on
    // any it genuinely cannot), so refusing them here only rejects valid policies.
    // Keys the evaluator still does not resolve (e.g. aws:PrincipalOrgID) stay off
    // this list and remain refused at write time. Keep in sync with `resolve_key`
    // on each upstream pin bump.
    "aws:PrincipalArn",
    "aws:PrincipalAccount",
    "aws:RequestedRegion",
    "aws:SecureTransport",
    "aws:CurrentTime",
    "aws:EpochTime",
    "aws:PrincipalType",
    "aws:username",
    "aws:SourceIp",
    "aws:UserAgent",
    "aws:userid",
    "aws:ResourceAccount",
    "aws:TokenIssueTime",
    "aws:MultiFactorAuthPresent",
    "aws:ViaAWSService",
    "aws:PrincipalIsAWSService",
];

/// Tag-key prefixes as `(written, resolved)`; the tag key after `/` is kept.
/// Upstream knows only `dynamodb:ResourceTag/`, not the global alias (AU-58).
const TAG_PREFIXES: [(&str, &str); 3] = [
    ("aws:PrincipalTag/", "aws:PrincipalTag/"),
    ("dynamodb:ResourceTag/", "dynamodb:ResourceTag/"),
    // Upstream #421 resolves resource tags only as aws:ResourceTag/<key> (and
    // leaves dynamodb:ResourceTag/<key> absent, with a migrate that rewrites old
    // policies). So aws:ResourceTag is kept as written — not rewritten to
    // dynamodb:ResourceTag as the pre-#421 evaluator required.
    ("aws:ResourceTag/", "aws:ResourceTag/"),
];

/// Bare negated operators: true on an absent key in IAM, false upstream.
const NEGATED_OPS: [&str; 6] = [
    "StringNotEquals",
    "StringNotLike",
    "NumericNotEquals",
    "DateNotEquals",
    "ArnNotEquals",
    "ArnNotLike",
];

/// One exact companion per subset of negated keys up to this many keys; above
/// it a single companion drops those clauses (over-denies, never under-denies).
const MAX_NEGATED_KEYS: usize = 3;

/// What may follow an attribute name in a document path: `.`, `[`, or the
/// whitespace upstream's expression tokenizer skips.
const PATH_SEPARATORS: [&str; 6] = [".", "[", " ", "\t", "\n", "\r"];

/// Upstream `PolicyDocument::from_json` refuses (fail closed) a larger document.
const POLICY_MAX_BYTES: usize = 6_144;

/// `key` as the evaluator spells it, or `None` if the evaluator never resolves
/// it. Condition-key names are case-insensitive in IAM (AU-49).
fn canonical_condition_key(key: &str) -> Option<String> {
    for (written, resolved) in TAG_PREFIXES {
        if key
            .get(..written.len())
            .is_some_and(|p| p.eq_ignore_ascii_case(written))
        {
            return Some(format!("{resolved}{}", &key[written.len()..]));
        }
    }
    REQUEST_KEYS
        .iter()
        .find(|k| k.eq_ignore_ascii_case(key))
        .map(|k| (*k).to_string())
}

fn value_list(v: Value) -> Vec<Value> {
    match v {
        Value::Array(a) => a,
        one => vec![one],
    }
}

fn string_values(v: &Value) -> Vec<&str> {
    match v {
        Value::String(s) => vec![s.as_str()],
        Value::Array(a) => a.iter().filter_map(Value::as_str).collect(),
        _ => Vec::new(),
    }
}

/// Rename every condition key to the evaluator's spelling; unknown keys stay as
/// written. Returns `true` if two keys under one operator became one (their
/// values are then merged).
fn canonicalise_condition_keys(condition: &mut serde_json::Map<String, Value>) -> bool {
    let mut collided = false;
    for keys in condition.values_mut() {
        let Some(map) = keys.as_object_mut() else {
            continue;
        };
        let mut renamed = serde_json::Map::with_capacity(map.len());
        for (key, values) in std::mem::take(map) {
            let key = canonical_condition_key(&key).unwrap_or(key);
            match renamed.get_mut(&key) {
                None => {
                    renamed.insert(key, values);
                }
                Some(prev) => {
                    collided = true;
                    let mut all = value_list(std::mem::take(prev));
                    for v in value_list(values) {
                        if !all.contains(&v) {
                            all.push(v);
                        }
                    }
                    *prev = Value::Array(all);
                }
            }
        }
        *map = renamed;
    }
    collided
}

fn mentions_key(condition: &serde_json::Map<String, Value>, key: &str) -> bool {
    condition
        .iter()
        .any(|(op, keys)| op != "Null" && keys.as_object().is_some_and(|m| m.contains_key(key)))
}

fn drop_empty_operators(condition: &mut serde_json::Map<String, Value>) {
    condition.retain(|_, keys| !keys.as_object().is_some_and(serde_json::Map::is_empty));
}

/// A copy of `st` to turn into a companion statement (Sids stay unique).
fn companion_of(st: &Value) -> Value {
    let mut c = st.clone();
    if let Some(obj) = c.as_object_mut() {
        obj.remove("Sid");
    }
    c
}

/// AU-48: for each non-empty set of keys a Deny tests with a bare negated
/// operator, the statement as IAM evaluates it when those keys are absent: their
/// negated clauses replaced by `Null: {key: "true"}`, every other clause kept.
fn absent_key_companions(st: &Value) -> Vec<Value> {
    let Some(cond) = st.get("Condition").and_then(Value::as_object) else {
        return Vec::new();
    };
    let mut keys: Vec<&str> = NEGATED_OPS
        .iter()
        .filter_map(|op| cond.get(*op)?.as_object())
        .flat_map(|m| m.keys().map(String::as_str))
        .collect();
    keys.sort_unstable();
    keys.dedup();
    let exact = keys.len() <= MAX_NEGATED_KEYS;
    let subsets: Vec<Vec<&str>> = if exact {
        (1..1usize << keys.len())
            .map(|mask| {
                keys.iter()
                    .enumerate()
                    .filter(|(i, _)| (mask >> i) & 1 == 1)
                    .map(|(_, k)| *k)
                    .collect()
            })
            .collect()
    } else {
        vec![keys.clone()]
    };
    subsets
        .into_iter()
        .filter_map(|absent| {
            let mut c = companion_of(st);
            let cond = c.get_mut("Condition")?.as_object_mut()?;
            for op in NEGATED_OPS {
                if let Some(m) = cond.get_mut(op).and_then(Value::as_object_mut) {
                    for k in &absent {
                        m.remove(*k);
                    }
                }
            }
            drop_empty_operators(cond);
            if exact {
                let null = cond
                    .entry("Null")
                    .or_insert_with(|| Value::Object(Default::default()))
                    .as_object_mut()?;
                for k in absent {
                    match null.get(k).map(Value::as_str) {
                        None => {
                            null.insert(k.to_string(), Value::String("true".into()));
                        }
                        Some(Some("true")) => {}
                        // The statement also requires the key present: never applies.
                        Some(_) => return None,
                    }
                }
            }
            Some(c)
        })
        .collect()
}

/// `ForAnyValue` operators that name attributes positively.
fn names_attributes(op: &str) -> bool {
    let base = op
        .strip_prefix("ForAnyValue:")
        .map(|b| b.strip_suffix("IfExists").unwrap_or(b));
    matches!(
        base,
        Some("StringEquals" | "StringLike" | "StringEqualsIgnoreCase")
    )
}

/// AU-51: a Deny on attributes `[a, …]` again, for every path under them
/// (`a.*`, `a[*`, …) and for every compound `#placeholder` path (`#*`): a policy
/// cannot see ExpressionAttributeNames, so `#p.x` is denied whatever `#p` names.
fn attribute_path_companion(st: &Value) -> Option<Value> {
    let cond = st.get("Condition")?.as_object()?;
    let names: Vec<&str> = cond
        .iter()
        .filter(|(op, _)| names_attributes(op))
        .filter_map(|(_, keys)| keys.get(ATTRIBUTES))
        .flat_map(string_values)
        .collect();
    if names.is_empty() {
        return None;
    }
    let mut patterns: Vec<Value> = names
        .iter()
        .flat_map(|a| PATH_SEPARATORS.map(|s| Value::String(format!("{a}{s}*"))))
        .collect();
    patterns.push(Value::String("#*".into()));
    let mut c = companion_of(st);
    let cond = c.get_mut("Condition")?.as_object_mut()?;
    for (op, keys) in cond.iter_mut() {
        if let (true, Some(m)) = (names_attributes(op), keys.as_object_mut()) {
            m.remove(ATTRIBUTES);
        }
    }
    drop_empty_operators(cond);
    cond.entry("ForAnyValue:StringLike")
        .or_insert_with(|| Value::Object(Default::default()))
        .as_object_mut()?
        .insert(ATTRIBUTES.into(), Value::Array(patterns));
    Some(c)
}

fn expand_username(v: &mut Value, username: &str) {
    match v {
        Value::String(s) if s.contains("${aws:username}") => {
            *s = s.replace("${aws:username}", username);
        }
        Value::Array(a) => a.iter_mut().for_each(|x| expand_username(x, username)),
        Value::Object(o) => o.values_mut().for_each(|x| expand_username(x, username)),
        _ => {}
    }
}

/// One policy document as the evaluator should see it (see the section note).
/// Anything that is not a JSON policy object is passed through untouched.
pub(crate) fn harden_policy(doc: &str, username: Option<&str>) -> String {
    let Ok(Value::Object(mut policy)) = serde_json::from_str::<Value>(doc) else {
        return doc.to_string();
    };
    let variables = policy.get("Version").and_then(Value::as_str) == Some("2012-10-17");
    let statements = match policy.remove("Statement") {
        Some(Value::Array(a)) => a,
        Some(one @ Value::Object(_)) => vec![one],
        Some(other) => {
            policy.insert("Statement".into(), other);
            return doc.to_string();
        }
        None => return doc.to_string(),
    };
    let mut out = Vec::with_capacity(statements.len());
    for mut st in statements {
        if let (true, Some(user)) = (variables, username) {
            for field in ["Resource", "NotResource", "Condition"] {
                if let Some(v) = st.get_mut(field) {
                    expand_username(v, user);
                }
            }
        }
        let collided = st
            .get_mut("Condition")
            .and_then(Value::as_object_mut)
            .is_some_and(canonicalise_condition_keys);
        // Upstream parses Effect case-insensitively, so "allow" is an Allow too.
        let (allow, deny) = {
            let effect = st.get("Effect").and_then(Value::as_str).unwrap_or_default();
            (
                effect.eq_ignore_ascii_case("Allow"),
                effect.eq_ignore_ascii_case("Deny"),
            )
        };
        if collided && allow {
            // Merged values would widen the Allow; drop it (fail closed). A
            // Deny keeps the merge, which can only make it apply more often.
            continue;
        }
        let cond = st.get("Condition").and_then(Value::as_object);
        // dynamodb:LeadingKeys is now extracted and enforced upstream (#418) for
        // every key-bearing operation — Query, Scan, batch and transaction
        // included (a Scan has no partition, so a ForAllValues allow is vacuously
        // met and permitted). Its store-time compensation is therefore retired;
        // keeping it would over-deny (e.g. Scan under ForAllValues). Only
        // dynamodb:Attributes still needs the presence guard: upstream leaves it
        // absent when no projection is sent, so an allow-list would pass vacuously.
        let fenced: Vec<&str> = [ATTRIBUTES]
            .into_iter()
            .filter(|k| allow && cond.is_some_and(|c| mentions_key(c, k)))
            .collect();
        if let Some(cond) = st.get_mut("Condition").and_then(Value::as_object_mut) {
            for key in fenced {
                let null = cond
                    .entry("Null")
                    .or_insert_with(|| Value::Object(Default::default()));
                if let Some(null) = null.as_object_mut() {
                    null.entry(key)
                        .or_insert_with(|| Value::String("false".into()));
                }
            }
        }
        let mut variants = vec![st];
        if deny {
            variants.extend(attribute_path_companion(&variants[0]));
        }
        for v in variants {
            let absent = if deny {
                absent_key_companions(&v)
            } else {
                Vec::new()
            };
            out.push(v);
            out.extend(absent);
        }
    }
    policy.insert("Statement".into(), Value::Array(out));
    // Compact output: the evaluator caps a policy document at 6,144 bytes.
    Value::Object(policy).to_string()
}

fn harden_policies(docs: Vec<String>, username: Option<&str>) -> Vec<String> {
    docs.iter().map(|d| harden_policy(d, username)).collect()
}

/// Store-time check for an identity policy or a permissions boundary. The pinned
/// upstream evaluator handles every condition key correctly — it resolves the
/// keys it knows, applies IAM absent-key semantics to the rest, and fails closed
/// on a key the service would populate but this context cannot
/// (`is_unresolvable_key`). So an unknown or currently-unresolvable key is no
/// longer pre-refused (that only rejected valid policies); it is left for the
/// evaluator. Two spellings of one key under one operator are still refused
/// (a duplicate that could widen an Allow), and a document that outgrows the
/// evaluator's size cap once hardened is refused (it would deny its principal
/// every request). The document is only read: it is stored exactly as written,
/// and hardened on every read for evaluation.
pub(crate) fn validate_policy_keys(document: &Value) -> Result<(), OpError> {
    let statements = match document.get("Statement") {
        Some(Value::Array(a)) => a.as_slice(),
        Some(one) => std::slice::from_ref(one),
        None => &[],
    };
    for cond in statements
        .iter()
        .filter_map(|s| s.get("Condition")?.as_object())
    {
        for (op, keys) in cond {
            let mut seen = Vec::new();
            // Unknown/unresolvable keys are accepted and deferred to the
            // evaluator; duplicate-spelling detection applies to the keys we can
            // canonicalize (the common case that could widen an Allow).
            for key in keys.as_object().into_iter().flat_map(|m| m.keys()) {
                if let Some(c) = canonical_condition_key(key) {
                    if seen.contains(&c) {
                        return Err(OpError::Validation(format!(
                            "Invalid policy document: condition key names are case-insensitive, \
                             and '{op}' names '{c}' more than once"
                        )));
                    }
                    seen.push(c);
                }
            }
        }
    }
    let hardened = harden_policy(&document.to_string(), None).len();
    if hardened > POLICY_MAX_BYTES {
        return Err(OpError::Validation(format!(
            "Invalid policy document: {hardened} bytes once expanded for evaluation \
             (limit {POLICY_MAX_BYTES}); split it into smaller policies"
        )));
    }
    Ok(())
}

/// Policy elements as IAM spells them. Element names are case-sensitive.
const POLICY_ELEMENTS: [&str; 3] = ["Version", "Id", "Statement"];
const STATEMENT_ELEMENTS: [&str; 9] = [
    "Sid",
    "Effect",
    "Principal",
    "NotPrincipal",
    "Action",
    "NotAction",
    "Resource",
    "NotResource",
    "Condition",
];
const POLICY_VERSIONS: [&str; 2] = ["2012-10-17", "2008-10-17"];

/// Write-time check for an identity policy or a permissions boundary
/// (put_policy, set_*_boundary), before it is stored:
///  * upstream's strict parse with its 6,144-byte cap. The management handler
///    runs it for policies but not for boundaries, so a malformed or oversize
///    boundary was stored and then denied every call of its principal (MG-12);
///  * element names, `Effect` and `Version` exactly as IAM spells them. The
///    evaluator reads `Condition` by exact key, so a statement written with
///    `"condition"` was evaluated with no condition at all, and a conditioned
///    Allow became an unconditional grant (AU-62);
///  * [`validate_policy_keys`].
pub(crate) fn validate_policy_document(document: &Value) -> Result<(), OpError> {
    let invalid = |m: String| OpError::Validation(format!("Invalid policy document: {m}"));
    extenddb_auth::policy::document::PolicyDocument::from_json(&document.to_string())
        .map_err(|e| invalid(e.to_string()))?;
    let policy = document
        .as_object()
        .ok_or_else(|| invalid("a policy is a JSON object".to_string()))?;
    let unknown = |keys: &serde_json::Map<String, Value>, known: &[&str], what: &str| {
        keys.keys().find(|k| !known.contains(&k.as_str())).map(|k| {
            invalid(format!(
                "unknown {what} element '{k}'; elements are case-sensitive: {}",
                known.join(", ")
            ))
        })
    };
    if let Some(e) = unknown(policy, &POLICY_ELEMENTS, "policy") {
        return Err(e);
    }
    if !policy
        .get("Version")
        .and_then(Value::as_str)
        .is_some_and(|v| POLICY_VERSIONS.contains(&v))
    {
        return Err(invalid(format!(
            "Version must be {}",
            POLICY_VERSIONS.join(" or ")
        )));
    }
    let statements = match policy.get("Statement") {
        Some(Value::Array(a)) => a.as_slice(),
        Some(one) => std::slice::from_ref(one),
        None => &[],
    };
    for st in statements.iter().filter_map(Value::as_object) {
        if let Some(e) = unknown(st, &STATEMENT_ELEMENTS, "statement") {
            return Err(e);
        }
        if let Some(effect) = st.get("Effect").and_then(Value::as_str)
            && effect != "Allow"
            && effect != "Deny"
        {
            return Err(invalid(format!(
                "Effect must be Allow or Deny, not '{effect}'"
            )));
        }
    }
    validate_policy_keys(document)
}

// -------------------------------------------------------------- AuthorizationStore (9)
impl AuthorizationStore for CouchbaseCatalogStore {
    fn fetch_user_policies(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<String>, OpError>> + Send>> {
        let (this, a, u) = (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move { Ok(harden_policies(this.policies_for(&a, &u).await?, Some(&u))) })
    }

    /// Each document with the name of the group it came from.
    fn fetch_user_group_policies(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<(String, String)>, OpError>> + Send>> {
        let (this, a, u) = (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move { this.user_group_policies(&a, &u).await })
    }

    fn fetch_user_boundary(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, OpError>> + Send>> {
        let (this, a, u) = (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move {
            Ok(this
                .get_doc_auth_or_none("users", &format!("{a}#{u}"))
                .await?
                .and_then(|d| {
                    d.get("boundary")
                        .filter(|b| !b.is_null())
                        .map(|b| b.to_string())
                })
                .map(|b| harden_policy(&b, Some(&u))))
        })
    }

    fn fetch_role_policies(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<String>, OpError>> + Send>> {
        let (this, a, r) = (self.clone(), account_id.to_string(), role_name.to_string());
        // Role policies live under the role-typed key, where put_policy
        // ("role") writes them — not the bare user-style key.
        Box::pin(async move {
            Ok(harden_policies(
                this.policy_documents(&Self::policy_key(&a, "role", &r))
                    .await?,
                None,
            ))
        })
    }

    fn fetch_role_boundary(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, OpError>> + Send>> {
        let (this, a, r) = (self.clone(), account_id.to_string(), role_name.to_string());
        Box::pin(async move {
            Ok(this
                .get_doc_auth_or_none("roles", &format!("{a}#{r}"))
                .await?
                .and_then(|d| {
                    d.get("boundary")
                        .filter(|b| !b.is_null())
                        .map(|b| b.to_string())
                })
                .map(|b| harden_policy(&b, None)))
        })
    }

    fn fetch_user_created_at(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, OpError>> + Send>> {
        let (this, a, u) = (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move {
            Ok(this
                .get_doc_auth_or_none("users", &format!("{a}#{u}"))
                .await?
                .and_then(|d| Self::created_at_rfc3339(&d)))
        })
    }

    fn fetch_role_created_at(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, OpError>> + Send>> {
        let (this, a, r) = (self.clone(), account_id.to_string(), role_name.to_string());
        Box::pin(async move {
            Ok(this
                .get_doc_auth_or_none("roles", &format!("{a}#{r}"))
                .await?
                .and_then(|d| Self::created_at_rfc3339(&d)))
        })
    }

    /// A role session's data by its access key ID: the session document is
    /// keyed by it, so this is one read of the document, whether or not the
    /// session has expired (authentication refuses an expired key before
    /// authorization reads its data).
    fn fetch_session_data(
        &self,
        access_key_id: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<SessionData>, OpError>> + Send>> {
        let (this, akid) = (self.clone(), access_key_id.to_string());
        Box::pin(async move {
            Ok(this
                .get_doc_or_none("sessions", &akid)
                .await?
                .map(|doc| session_data_of(&doc)))
        })
    }

    fn fetch_user_tags(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<(String, String)>, OpError>> + Send>> {
        let (this, key) = (self.clone(), format!("{account_id}#{user_name}"));
        Box::pin(async move { this.read_principal_tags("users", &key).await })
    }

    fn fetch_role_tags(
        &self,
        account_id: &str,
        role_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<(String, String)>, OpError>> + Send>> {
        let (this, key) = (self.clone(), format!("{account_id}#{role_name}"));
        Box::pin(async move { this.read_principal_tags("roles", &key).await })
    }

    fn fetch_resource_tags(
        &self,
        arn: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<(String, String)>, OpError>> + Send>> {
        // `dynamodb:ResourceTag/*` — a table's tags live as `XTags` on its
        // catalog doc (written by TagResource). Read them by ARN. A missing
        // table is "no tags", never an error, so a condition simply fails to
        // match rather than blowing up authorization.
        let (this, arn) = (self.clone(), arn.to_string());
        Box::pin(async move {
            let Some((account_id, table_name)) = parse_table_arn(&arn) else {
                return Ok(Vec::new());
            };
            // Must match the key create_table wrote under — table_key() hashes
            // names too long for a raw Couchbase key, so a long table name reads
            // back correctly instead of overflowing the KV key limit (which the
            // query service surfaces as a retryable error → a hang).
            let doc = this
                .get_doc_auth_or_none(
                    "tables",
                    &crate::engine::table_key(&account_id, &table_name),
                )
                .await?;
            Ok(doc
                .map(|d| Self::tags_from(d.get(crate::engine::resource_tag_field(&arn))))
                .unwrap_or_default())
        })
    }
}

/// `arn:aws:dynamodb:<region>:<account>:table/<name>` → `(account, name)`.
/// Returns `None` for anything that is not a table ARN.
/// The stored bcrypt hash a console login verifies against and binds its
/// session to. Both reads are key-value reads of the principal's document, so
/// they see every password change or deletion that has returned, on any server
/// of the catalog.
impl PasswordHashStore for CouchbaseCatalogStore {
    fn get_admin_password_hash(
        &self,
        admin_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, OpError>> + Send>> {
        let (this, name) = (self.clone(), admin_name.to_string());
        Box::pin(async move {
            Ok(this
                .get_doc_or_none("admins", &name)
                .await?
                .and_then(|d| password_hash_of(&d)))
        })
    }

    fn get_user_password_hash(
        &self,
        account_id: &str,
        user_name: &str,
    ) -> Pin<Box<dyn Future<Output = Result<Option<String>, OpError>> + Send>> {
        let (this, account_id, user_name) =
            (self.clone(), account_id.to_string(), user_name.to_string());
        Box::pin(async move {
            Ok(this
                .get_user_doc(&account_id, &user_name)
                .await?
                .and_then(|d| password_hash_of(&d)))
        })
    }
}

/// A document's `password_hash`, when it has one (an admin document from before
/// the bcrypt move has only a plaintext `password` until its first login
/// rewrites it, and has no hash to give).
fn password_hash_of(doc: &Value) -> Option<String> {
    doc.get("password_hash")
        .and_then(Value::as_str)
        .map(str::to_string)
}

fn parse_table_arn(arn: &str) -> Option<(String, String)> {
    let parts: Vec<&str> = arn.splitn(6, ':').collect();
    if parts.len() == 6
        && parts[2] == "dynamodb"
        && let Some(name) = parts[5].strip_prefix("table/")
    {
        return Some((parts[4].to_string(), name.to_string()));
    }
    None
}

// ---------------------------------------------------------------- CatalogStore (1)
impl extenddb_storage::CatalogStore for CouchbaseCatalogStore {
    fn secret_keys(&self) -> Option<&extenddb_storage::secret_keys::SecretKeys> {
        self.keys.as_deref()
    }
}

/// The result of deleting a principal's inline-policy document. A failure is
/// an error for the whole delete, never ignored: the document is keyed by name,
/// so a survivor would be inherited by a re-created principal (R1B-07).
fn policy_delete_outcome<E: std::fmt::Display>(r: Result<(), E>) -> Result<(), OpError> {
    r.map_err(|e| {
        OpError::Internal(format!(
            "could not delete the inline policies: {}",
            crate::conn::untagged(&e)
        ))
    })
}

#[cfg(test)]
mod policy_hardening_tests {
    use super::*;
    use extenddb_auth::policy::context::{RequestContext, RequestParams};
    use extenddb_auth::policy::document::PolicyDocument;
    use extenddb_auth::policy::evaluator::{AuthzDecision, evaluate_policies};

    const ARN: &str = "arn:aws:dynamodb:us-east-1:111122223333:table/t";

    fn decide(policy: &str, action: &str, keys: Option<&[&str]>) -> AuthzDecision {
        let doc = PolicyDocument::from_json(policy).expect("policy parses");
        let params = RequestParams {
            leading_keys: keys.map(|k| k.iter().map(|s| s.to_string()).collect()),
            ..Default::default()
        };
        let ctx = RequestContext::build(Default::default(), Default::default(), false, params);
        evaluate_policies(&[doc], None, None, &format!("dynamodb:{action}"), ARN, &ctx)
    }

    fn tenant_policy() -> String {
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["dynamodb:GetItem", "dynamodb:Query", "dynamodb:BatchGetItem", "dynamodb:TransactGetItems"],
                "Resource": ARN,
                "Condition": {"ForAllValues:StringEquals": {"dynamodb:LeadingKeys": ["${aws:username}"]}}
            }]
        })
        .to_string()
    }

    #[test]
    fn leading_keys_enforcement_is_left_to_upstream() {
        // dynamodb:LeadingKeys is extracted and enforced upstream (#418) for every
        // key-bearing operation, so harden_policy no longer compensates for it: it
        // must not inject a `Null` presence guard (which over-denied Scan under
        // ForAllValues and valid Query shapes) nor a LeadingKeys Deny companion.
        // Tenant isolation for these ops is covered by the upstream
        // test_fgac_leading_keys conformance suite. ${aws:username} is still
        // expanded here (the one LeadingKeys-adjacent transform that remains).
        let p = harden_policy(&tenant_policy(), Some("alice"));
        assert!(
            p.contains("alice") && !p.contains("${aws:username}"),
            "username still expanded: {p}"
        );
        assert!(
            !p.contains("\"Null\""),
            "no LeadingKeys presence guard is injected: {p}"
        );
        assert!(
            p.contains("dynamodb:LeadingKeys"),
            "the condition is passed through as written"
        );
    }

    #[test]
    fn unrelated_and_non_json_policies_are_untouched_semantically() {
        let plain = r#"{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"dynamodb:Query","Resource":"*"}}"#;
        let p = harden_policy(plain, Some("alice"));
        assert!(matches!(decide(&p, "Query", None), AuthzDecision::Allow));
        assert_eq!(harden_policy("not json", None), "not json");
        // Variables are literal text in pre-2012 policies, as in IAM.
        let old = r#"{"Version":"2008-10-17","Statement":[{"Effect":"Allow","Action":"dynamodb:Query","Resource":"arn:${aws:username}"}]}"#;
        assert!(harden_policy(old, Some("alice")).contains("${aws:username}"));
    }

    // ---- round 2 (AU-48/49/51/52/57/58/59)

    use serde_json::json;

    fn decide_in(
        policy: &str,
        action: &str,
        tags: &[(&str, &str)],
        resource_tags: &[(&str, &str)],
        params: RequestParams,
    ) -> AuthzDecision {
        let doc = PolicyDocument::from_json(policy).expect("policy parses");
        let map = |t: &[(&str, &str)]| -> std::collections::HashMap<String, String> {
            t.iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let ctx = RequestContext::build(map(tags), map(resource_tags), action == "Scan", params);
        evaluate_policies(&[doc], None, None, &format!("dynamodb:{action}"), ARN, &ctx)
    }

    fn allowed(d: AuthzDecision) -> bool {
        matches!(d, AuthzDecision::Allow)
    }

    fn attrs(names: &[&str]) -> RequestParams {
        RequestParams {
            attributes: Some(names.iter().map(|s| s.to_string()).collect()),
            ..Default::default()
        }
    }

    /// Allow everything, then Deny `action` under `condition`.
    fn allow_all_but(action: Value, condition: Value) -> String {
        json!({"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:*", "Resource": ARN},
            {"Sid": "D", "Effect": "Deny", "Action": action, "Resource": ARN, "Condition": condition}
        ]})
        .to_string()
    }

    fn statement_count(policy: &str) -> usize {
        serde_json::from_str::<Value>(policy).unwrap()["Statement"]
            .as_array()
            .unwrap()
            .len()
    }

    #[test]
    fn condition_key_names_are_case_insensitive() {
        let tag = allow_all_but(
            json!("dynamodb:GetItem"),
            json!({"StringEquals": {"AWS:PrincipalTag/team": "red"}}),
        );
        let get = |p: &str, team: &str| {
            allowed(decide_in(
                p,
                "GetItem",
                &[("team", team)],
                &[],
                Default::default(),
            ))
        };
        // Upstream #420 made condition key names case-insensitive, so the Deny
        // on the upper-cased `AWS:PrincipalTag/team` now applies at the evaluator
        // (it used to be silently skipped — the leak harden_policy also closes).
        assert!(
            !get(&tag, "red"),
            "#420: upper-cased condition key is matched, Deny applies"
        );
        let p = harden_policy(&tag, None);
        assert!(!get(&p, "red") && get(&p, "blue"));
        assert!(
            p.contains("aws:PrincipalTag/team"),
            "tag key kept as written: {p}"
        );

        let rv = allow_all_but(
            json!("dynamodb:PutItem"),
            json!({"StringEquals": {"dynamodb:returnvalues": "ALL_OLD"}}),
        );
        let put = |p: &str, v: &str| {
            let params = RequestParams {
                return_values: Some(v.into()),
                ..Default::default()
            };
            allowed(decide_in(p, "PutItem", &[], &[], params))
        };
        assert!(
            !put(&rv, "ALL_OLD"),
            "#420: lower-cased dynamodb:returnvalues is matched, Deny applies"
        );
        let p = harden_policy(&rv, None);
        assert!(!put(&p, "ALL_OLD") && put(&p, "NONE"));
    }

    #[test]
    fn lowercase_leading_keys_or_effect_cannot_bypass_tenant_isolation() {
        for (effect, key) in [
            ("Allow", "dynamodb:leadingkeys"),
            ("allow", "dynamodb:LeadingKeys"),
            ("ALLOW", "DynamoDB:LEADINGKEYS"),
        ] {
            let raw = json!({"Version": "2012-10-17", "Statement": [{
                "Effect": effect, "Action": ["dynamodb:GetItem", "dynamodb:Query"], "Resource": ARN,
                "Condition": {"ForAllValues:StringEquals": {key: ["${aws:username}"]}}}]})
            .to_string();
            let p = harden_policy(&raw, Some("alice"));
            assert!(
                allowed(decide(&p, "GetItem", Some(&["alice"]))),
                "{effect} {key}: own partition"
            );
            assert!(
                !allowed(decide(&p, "GetItem", Some(&["bob"]))),
                "{effect} {key}: other tenant"
            );
            // (Query/Scan LeadingKeys enforcement moved upstream in #418 — the
            // retired harden guard no longer denies here; see test_fgac_leading_keys.)
        }
        // Round 1 alone: Null guard added, lowercase key left for the evaluator.
        // Pre-#420 the evaluator ignored the lower-cased `dynamodb:leadingkeys`,
        // so bob slipped through (the bypass harden_policy closed). #420 made keys
        // case-insensitive, so the ForAllValues:StringEquals==[alice] now binds
        // and bob is denied at the evaluator too.
        let pr1 = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"dynamodb:GetItem","Resource":"*",
            "Condition":{"ForAllValues:StringEquals":{"dynamodb:leadingkeys":["alice"]},"Null":{"dynamodb:LeadingKeys":"false"}}}]}"#;
        assert!(
            !allowed(decide(pr1, "GetItem", Some(&["bob"]))),
            "#420: case-insensitive leadingkeys binds, bob denied"
        );
    }

    #[test]
    fn negated_operator_deny_applies_when_the_key_is_absent() {
        let get = |p: &str, tags: &[(&str, &str)]| {
            allowed(decide_in(p, "GetItem", tags, &[], Default::default()))
        };
        let raw = allow_all_but(
            json!("dynamodb:GetItem"),
            json!({"StringNotEquals": {"aws:PrincipalTag/team": "blue"}}),
        );
        // Upstream #420: a negated operator on an absent single-valued key now
        // evaluates true (AWS IAM semantics), so the Deny on StringNotEquals
        // team!=blue applies to an untagged caller — it no longer slips through.
        assert!(
            !get(&raw, &[]),
            "#420: negated-operator Deny applies to the untagged caller"
        );
        let p = harden_policy(&raw, None);
        assert!(get(&p, &[("team", "blue")]));
        assert!(!get(&p, &[("team", "red")]));
        assert!(!get(&p, &[]));

        // Two keys: IAM denies unless one clause is false on a present key.
        let two = harden_policy(
            &allow_all_but(
                json!("dynamodb:GetItem"),
                json!({
                "StringNotEquals": {"aws:PrincipalTag/team": "blue"},
                "StringNotLike": {"aws:PrincipalTag/dept": "eng*"}}),
            ),
            None,
        );
        assert_eq!(statement_count(&two), 2 + 3);
        let cases: [(&[(&str, &str)], bool); 8] = [
            (&[("team", "blue")], true),
            (&[("dept", "eng1")], true),
            (&[("team", "blue"), ("dept", "ops")], true),
            (&[("team", "red"), ("dept", "eng1")], true),
            (&[], false),
            (&[("team", "red")], false),
            (&[("dept", "ops")], false),
            (&[("team", "red"), ("dept", "ops")], false),
        ];
        for (tags, want) in cases {
            assert_eq!(get(&two, tags), want, "{tags:?}");
        }

        // Past MAX_NEGATED_KEYS one companion drops the negated clauses: it over-denies.
        let many = harden_policy(
            &allow_all_but(
                json!("dynamodb:GetItem"),
                json!({"StringNotEquals": {
                "aws:PrincipalTag/a": "1", "aws:PrincipalTag/b": "1", "aws:PrincipalTag/c": "1", "aws:PrincipalTag/d": "1"}}),
            ),
            None,
        );
        assert_eq!(statement_count(&many), 3);
        assert!(!get(&many, &[]));

        // Forms that already hold on an absent key, or a statement that needs the key
        // present, get no companion; an Allow is never widened.
        for cond in [
            json!({"StringNotEqualsIfExists": {"aws:PrincipalTag/team": "blue"}}),
            json!({"ForAllValues:StringNotEquals": {"aws:PrincipalTag/team": "blue"}}),
            json!({"StringNotEquals": {"aws:PrincipalTag/team": "blue"}, "Null": {"aws:PrincipalTag/team": "false"}}),
        ] {
            assert_eq!(
                statement_count(&harden_policy(
                    &allow_all_but(json!("dynamodb:GetItem"), cond),
                    None
                )),
                2
            );
        }
        // A *bare* Allow (no companion Deny) conditioned on a negated operator:
        // pre-#420 the upstream evaluator denied the untagged caller (negated-
        // absent -> false) and harden_policy left the statement as written,
        // relying on that. #420 matches IAM — a negated operator on an absent
        // single-valued key evaluates true — so the Allow now grants the untagged
        // caller, exactly as AWS does, and harden_policy does not over-harden it
        // (an Allow is never widened, but neither is it narrowed past IAM here).
        // Tenant isolation does not ride on this: a LeadingKeys-conditioned Allow
        // still carries its operator-agnostic `Null: false` presence guard.
        let allow_neg = json!({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "dynamodb:GetItem",
            "Resource": ARN, "Condition": {"StringNotEquals": {"aws:PrincipalTag/team": "red"}}}]})
        .to_string();
        assert!(
            get(&harden_policy(&allow_neg, None), &[]),
            "#420: bare negated Allow grants the untagged caller, as in IAM"
        );
    }

    #[test]
    fn attribute_deny_covers_nested_and_placeholder_paths() {
        for op in ["ForAnyValue:StringEquals", "ForAnyValue:StringLike"] {
            let raw = allow_all_but(
                json!(["dynamodb:GetItem", "dynamodb:Query", "dynamodb:Scan"]),
                json!({op: {"dynamodb:Attributes": ["secret"]}}),
            );
            let read = |p: &str, action: &str, a: &[&str]| {
                allowed(decide_in(p, action, &[], &[], attrs(a)))
            };
            assert!(read(&raw, "GetItem", &["secret.xq1"]), "the bug ({op})");
            let p = harden_policy(&raw, None);
            for a in [
                &["pk", "secret"][..],
                &["secret.xq1"],
                &["#s.xq1"],
                &["#s[0]"],
                &["secret[0]"],
                &["secret . xq1"],
                &["secret\t[1]"],
                &["pk", "secret.a.b"],
            ] {
                assert!(!read(&p, "GetItem", a), "{op}: {a:?} must be denied");
            }
            assert!(!read(&p, "Query", &["secret.xq1"]) && !read(&p, "Scan", &["secret.xq1"]));
            for a in [
                &["pk", "pubattr"][..],
                &["secretive"],
                &["pubattr.secret"],
                &["pubattr[0]"],
            ] {
                assert!(read(&p, "GetItem", a), "{op}: {a:?} must stay allowed");
            }
        }
    }

    #[test]
    fn attribute_allow_list_requires_a_projection() {
        // The AU-11 policy.
        let raw = json!({"Version": "2012-10-17", "Statement": [{
            "Effect": "Allow", "Action": ["dynamodb:GetItem", "dynamodb:Query", "dynamodb:Scan"], "Resource": ARN,
            "Condition": {"ForAllValues:StringEquals": {"dynamodb:Attributes": ["pk", "pubattr"]},
                          "StringEqualsIfExists": {"dynamodb:Select": "SPECIFIC_ATTRIBUTES"}}}]})
        .to_string();
        let read = |p: &str, action: &str, params: RequestParams| {
            allowed(decide_in(p, action, &[], &[], params))
        };
        assert!(
            read(&raw, "GetItem", Default::default()),
            "the bug: no projection passes vacuously"
        );
        let p = harden_policy(&raw, None);
        for action in ["GetItem", "Query", "Scan"] {
            assert!(
                !read(&p, action, Default::default()),
                "{action} without a projection"
            );
            assert!(
                read(&p, action, attrs(&["pk", "pubattr"])),
                "{action} listed attributes"
            );
            assert!(
                !read(&p, action, attrs(&["pk", "secret"])),
                "{action} unlisted attribute"
            );
        }
    }

    #[test]
    fn aws_resource_tag_condition_is_honored() {
        let raw = allow_all_but(
            json!("dynamodb:GetItem"),
            json!({"StringEquals": {"aws:ResourceTag/env": "prod"}}),
        );
        let get = |p: &str, env: &str| {
            allowed(decide_in(
                p,
                "GetItem",
                &[],
                &[("env", env)],
                Default::default(),
            ))
        };
        // Upstream #421 resolves resource tags only as aws:ResourceTag/<key>, so
        // the Deny on ResourceTag/env==prod is matched against the request's
        // resource tags directly — harden_policy keeps the key as written (no
        // longer rewritten to dynamodb:ResourceTag, which #421 leaves absent).
        assert!(
            !get(&raw, "prod"),
            "#421: aws:ResourceTag is matched, Deny applies"
        );
        let p = harden_policy(&raw, None);
        assert!(!get(&p, "prod") && get(&p, "dev"));
        // The key survives hardening as aws:ResourceTag, not dynamodb:ResourceTag.
        assert!(harden_policy(&raw, None).contains("aws:ResourceTag/env"));
    }

    #[test]
    fn colliding_key_spellings_never_widen_an_allow() {
        let cond = json!({"ForAllValues:StringEquals": {"aws:PrincipalTag/team": "a", "AWS:PRINCIPALTAG/team": "b"}});
        let allow = json!({"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": "dynamodb:GetItem", "Resource": ARN, "Condition": cond}]})
        .to_string();
        let get = |p: &str, team: &str| {
            allowed(decide_in(
                p,
                "GetItem",
                &[("team", team)],
                &[],
                Default::default(),
            ))
        };
        assert_eq!(statement_count(&harden_policy(&allow, None)), 0);
        let deny = harden_policy(
            &allow_all_but(
                json!("dynamodb:GetItem"),
                json!({"StringEquals": {
            "aws:PrincipalTag/team": "a", "AWS:PRINCIPALTAG/team": "b"}}),
            ),
            None,
        );
        assert!(!get(&deny, "a") && !get(&deny, "b") && get(&deny, "c"));
    }

    #[test]
    fn rewrites_compose() {
        // Attribute paths x an absent negated key: every combination is covered.
        let p = harden_policy(
            &allow_all_but(
                json!("dynamodb:GetItem"),
                json!({
                "ForAnyValue:StringEquals": {"DYNAMODB:attributes": ["secret"]},
                "StringNotEquals": {"aws:principaltag/team": "blue"}}),
            ),
            None,
        );
        let get = |tags: &[(&str, &str)], a: &[&str]| {
            allowed(decide_in(&p, "GetItem", tags, &[], attrs(a)))
        };
        assert!(!get(&[], &["secret.x"]) && !get(&[("team", "red")], &["secret"]));
        assert!(get(&[("team", "blue")], &["secret.x"]) && get(&[], &["pubattr"]));
        assert!(PolicyDocument::from_json(&p).is_ok());
    }

    #[test]
    fn condition_keys_are_accepted_and_deferred_to_the_evaluator() {
        let doc = |cond: Value| {
            serde_json::from_str::<Value>(&allow_all_but(json!("dynamodb:GetItem"), cond)).unwrap()
        };
        // Every syntactically-valid condition key is accepted now that the pinned
        // evaluator handles absent/unresolvable keys itself — the ones it resolves,
        // the global keys it treats as absent (aws:PrincipalOrgID, an unknown
        // aws:* key), sts:/tag-subkeys, and spellings it case-folds.
        for key in [
            "aws:PrincipalTag/team",
            "AWS:principaltag/Team",
            "aws:ResourceTag/env",
            "dynamodb:resourcetag/env",
            "dynamodb:leadingkeys",
            "dynamodb:Attributes",
            "dynamodb:Select",
            "aws:CurrentTime",
            "aws:SecureTransport",
            "aws:SourceIp",
            "aws:PrincipalAccount",
            "aws:username",
            "aws:userid",
            "aws:TokenIssueTime",
            "aws:MultiFactorAuthPresent",
            "aws:PrincipalType",
            // Previously refused; now deferred to the evaluator's absent-key path.
            "aws:PrincipalOrgID",
            "aws:TagKeys",
            "aws:RequestTag/env",
            "sts:ExternalId",
            "aws:NoSuchGlobalKey",
        ] {
            assert!(
                validate_policy_keys(&doc(json!({"StringEquals": {key: "x"}}))).is_ok(),
                "{key}"
            );
        }
        assert!(
            validate_policy_keys(&json!({"Version": "2012-10-17",
            "Statement": {"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"}}))
            .is_ok()
        );
        // Two spellings of one key under one operator.
        assert!(matches!(
            validate_policy_keys(&doc(json!({"StringEquals": {"aws:PrincipalTag/team": "a", "AWS:PrincipalTag/team": "b"}}))),
            Err(OpError::Validation(m)) if m.contains("'aws:PrincipalTag/team' more than once")
        ));
        // Fits the evaluator as written, not once hardened (2^3 - 1 companions).
        let resources: Vec<String> = (0..12)
            .map(|i| format!("{ARN}{i:03}/index/some-index-name"))
            .collect();
        let big = json!({"Version": "2012-10-17", "Statement": [{"Effect": "Deny", "Action": "dynamodb:GetItem",
            "Resource": resources, "Condition": {"StringNotEquals": {
                "aws:PrincipalTag/a": "1", "aws:PrincipalTag/b": "1", "aws:PrincipalTag/c": "1"}}}]});
        assert!(big.to_string().len() < POLICY_MAX_BYTES);
        assert!(
            matches!(validate_policy_keys(&big), Err(OpError::Validation(m)) if m.contains("once expanded"))
        );
    }
}

#[cfg(test)]
mod iam_store_tests {
    use super::*;
    use extenddb_auth::policy::context::{RequestContext, RequestParams};
    use extenddb_auth::policy::document::PolicyDocument;
    use extenddb_auth::policy::evaluator::{AuthzDecision, evaluate_policies};
    use serde_json::json;

    const ARN: &str = "arn:aws:dynamodb:us-east-1:111122223333:table/t";

    #[test]
    fn a_failed_policy_delete_fails_the_principal_delete() {
        // A failing store: the policy delete errors, so the delete must error
        // (the principal row is then never removed by the caller's `?`).
        let failing: Result<(), String> = Err("kv timeout".into());
        assert!(
            matches!(policy_delete_outcome(failing), Err(OpError::Internal(m)) if m.contains("kv timeout"))
        );
        assert!(policy_delete_outcome::<String>(Ok(())).is_ok());
    }

    #[test]
    fn account_cascade_deletes_every_owned_collection_account_doc_last() {
        let stmts = account_cascade(|c| format!("`b`.`catalog`.`{c}`"), "123456789012");
        let target = |s: &str| s.split('`').nth(5).unwrap_or_default().to_string();
        let order: Vec<String> = stmts.iter().map(|s| target(s)).collect();
        assert_eq!(
            order,
            [
                "access_keys",
                "sessions",
                "policies",
                "groups",
                "roles",
                "users",
                "accounts"
            ],
            "{stmts:#?}"
        );
        for s in &stmts {
            assert!(s.starts_with("DELETE FROM"), "{s}");
            assert!(s.contains("'123456789012"), "scoped to the account: {s}");
        }
        // Policy keys are prefix-matched as an exact range, no LIKE wildcards.
        assert!(
            stmts[2].contains("META(d).id >= '123456789012#' AND META(d).id < '123456789012$'")
        );
        assert!(stmts.iter().all(|s| !s.contains("LIKE")));
        // Escaped like every other literal.
        assert!(account_cascade(|c| c.to_string(), "a'b")[0].contains("'a''b'"));
    }

    #[test]
    fn policy_cas_steps_add_replace_and_remove() {
        let doc = |d: &CasStep| match d {
            CasStep::Put(v) => v.clone(),
            other => panic!("{other:?}"),
        };
        let a = json!({"Version": "2012-10-17", "Statement": []});
        let b = json!({"Version": "2012-10-17", "Statement": [{"Effect": "Deny", "Action": "*", "Resource": "*"}]});
        let one = doc(&CouchbaseCatalogStore::with_policy(None, "p1", &a, 10.0));
        let two = doc(&CouchbaseCatalogStore::with_policy(
            Some(one),
            "p2",
            &b,
            20.0,
        ));
        let replaced = doc(&CouchbaseCatalogStore::with_policy(
            Some(two.clone()),
            "p1",
            &b,
            30.0,
        ));
        let entries = CouchbaseCatalogStore::policy_entries(&replaced);
        assert_eq!(
            entries
                .iter()
                .map(|(n, _, c)| (n.as_str(), *c))
                .collect::<Vec<_>>(),
            [("p1", 10.0), ("p2", 20.0)]
        );
        assert_eq!(entries[0].1, b);
        // The evaluator's flat list stays in step with the named entries.
        assert_eq!(replaced["documents"].as_array().unwrap().len(), 2);

        let left = doc(&CouchbaseCatalogStore::without_policy(Some(two), "p1").unwrap());
        assert_eq!(CouchbaseCatalogStore::policy_entries(&left)[0].0, "p2");
        assert!(matches!(
            CouchbaseCatalogStore::without_policy(Some(left.clone()), "p2"),
            Ok(CasStep::Remove)
        ));
        assert!(matches!(
            CouchbaseCatalogStore::without_policy(Some(left), "p9"),
            Err(OpError::NotFound(_))
        ));
        assert!(matches!(
            CouchbaseCatalogStore::without_policy(None, "p1"),
            Err(OpError::NotFound(_))
        ));

        // A seeded legacy doc (`documents` only) keeps its policy when one is added.
        let legacy = json!({"documents": [a.to_string()]});
        let merged = doc(&CouchbaseCatalogStore::with_policy(
            Some(legacy),
            "p2",
            &b,
            1.0,
        ));
        assert_eq!(merged["documents"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn group_member_removal_reports_non_members() {
        let g = json!({"group_name": "g", "members": ["alice", "bob"]});
        assert_eq!(
            without_member(g.clone(), "alice").unwrap()["members"],
            json!(["bob"])
        );
        assert!(without_member(g, "carol").is_none(), "MG-08: not a member");
        assert!(without_member(json!({"group_name": "g"}), "alice").is_none());
    }

    #[test]
    fn group_members_are_read_from_the_members_list() {
        let g = json!({"group_name": "g", "members": ["alice", 3, "bob"]});
        assert_eq!(members_of(&g), ["alice", "bob"]);
        assert!(lists_member(&g, "bob"));
        assert!(!lists_member(&g, "carol"));
        assert!(!lists_member(&json!({"group_name": "g"}), "alice"));
        assert!(members_of(&json!({"members": "alice"})).is_empty());
    }

    #[test]
    fn a_listed_group_counts_only_when_its_group_doc_lists_the_user() {
        let group = |members: Value| Some(json!({"group_name": "x", "members": members}));
        let listed = vec![
            ("admins".to_string(), group(json!(["alice", "bob"]))),
            // A removal's leftover: listed, no longer a member.
            ("left".to_string(), group(json!(["bob"]))),
            // A deleted group, and one re-created under the name (empty).
            ("gone".to_string(), None),
            ("again".to_string(), group(json!([]))),
            ("odd".to_string(), Some(json!({"group_name": "odd"}))),
            ("admins".to_string(), group(json!(["alice"]))),
        ];
        assert_eq!(verified_groups("alice", listed), ["admins"]);
        // Only listed groups are consulted, so nothing is ever added.
        assert!(verified_groups("alice", Vec::new()).is_empty());
    }

    #[test]
    fn a_user_doc_without_a_group_list_falls_back_to_the_scan() {
        // Memberships recorded before the list existed are only in the group
        // docs: no list (or a malformed one) means "scan", never "no groups".
        assert_eq!(listed_groups(&json!({"user_name": "alice"})), None);
        assert_eq!(listed_groups(&json!({"groups": null})), None);
        assert_eq!(listed_groups(&json!({"groups": "admins"})), None);
        assert_eq!(listed_groups(&json!({"groups": ["admins", 7]})), None);
        assert_eq!(listed_groups(&json!({"groups": []})), Some(Vec::new()));
        assert_eq!(
            listed_groups(&json!({"groups": ["a", "b"]})).unwrap(),
            ["a", "b"]
        );
        // No user doc: no group can list the principal (add_group_member needs
        // the doc; delete_user empties the user's groups first), so no scan.
        assert_eq!(
            group_list_from("k", Ok(None)).unwrap(),
            Some(Vec::new()),
            "no user doc: no groups"
        );
        assert_eq!(
            group_list_from("k", Ok(Some(json!({"user_name": "alice"})))).unwrap(),
            None
        );
        assert_eq!(
            group_list_from("k", Ok(Some(json!({"groups": ["a"]})))).unwrap(),
            Some(vec!["a".to_string()])
        );
        let failed = group_list_from("acct#alice", Err(StorageError::Internal("timeout".into())));
        assert!(
            matches!(failed, Err(OpError::Internal(m)) if m.contains("acct#alice") && m.contains("timeout"))
        );
    }

    #[test]
    fn group_list_edits_are_idempotent_and_keep_the_other_fields() {
        let user = json!({
            "account_id": "1", "user_name": "alice", "password_hash": "h",
            "tags": {"t": "v"}, "boundary": {"Version": "2012-10-17"}, "groups": ["a"],
        });
        let kept = |doc: &Value| {
            for k in [
                "account_id",
                "user_name",
                "password_hash",
                "tags",
                "boundary",
            ] {
                assert_eq!(doc[k], user[k], "{k}");
            }
        };
        let (added, changed) = with_listed_group(user.clone(), "b");
        assert!(changed);
        assert_eq!(added["groups"], json!(["a", "b"]));
        kept(&added);
        assert_eq!(
            with_listed_group(added.clone(), "b"),
            (added.clone(), false)
        );
        let (removed, changed) = without_listed_group(added, "a");
        assert!(changed);
        assert_eq!(removed["groups"], json!(["b"]));
        kept(&removed);
        assert_eq!(without_listed_group(removed.clone(), "a"), (removed, false));
        // A doc without a list never gains a partial one (that would hide the
        // groups it is in from before the list), nor does a malformed one.
        for doc in [
            json!({"user_name": "alice"}),
            json!({"user_name": "alice", "groups": ["a", 1]}),
        ] {
            assert_eq!(with_listed_group(doc.clone(), "b"), (doc.clone(), false));
        }
        assert!(!without_listed_group(json!({"user_name": "alice"}), "b").1);
    }

    #[test]
    fn migrate_records_a_missing_group_list_and_completes_a_short_one() {
        let legacy = json!({"account_id": "1", "user_name": "alice", "tags": {"t": "v"}});
        let done =
            with_group_list(legacy.clone(), vec!["a".into(), "b".into(), "a".into()]).unwrap();
        assert_eq!(done["groups"], json!(["a", "b"]));
        assert_eq!(done["tags"], legacy["tags"]);
        assert!(
            with_group_list(done.clone(), vec!["b".into(), "a".into()]).is_none(),
            "complete: idempotent"
        );
        // A well-formed list missing a group that lists the user (an add served
        // by an older release during a rolling upgrade) gains it, and keeps
        // every group it has: a list only grows here.
        assert_eq!(
            with_group_list(done, vec!["c".into()]).unwrap()["groups"],
            json!(["a", "b", "c"])
        );
        assert_eq!(
            with_group_list(json!({"groups": []}), vec!["c".into()]).unwrap()["groups"],
            json!(["c"])
        );
        assert!(with_group_list(json!({"groups": []}), Vec::new()).is_none());
        assert_eq!(
            with_group_list(json!({"groups": "x"}), Vec::new()).unwrap()["groups"],
            json!([])
        );
        assert_eq!(
            with_group_list(json!({"groups": ["a", 7]}), vec!["b".into()]).unwrap()["groups"],
            json!(["b"])
        );
        assert!(with_group_list(json!("not an object"), Vec::new()).is_none());
    }

    #[test]
    fn migrate_finds_the_users_whose_list_is_missing_malformed_or_short() {
        let users = [
            json!({"id": "1#ok", "a": "1", "n": "ok", "g": ["g1"]}),
            json!({"id": "1#none", "a": "1", "n": "none"}),
            json!({"id": "1#odd", "a": "1", "n": "odd", "g": ["g1", 7]}),
            json!({"id": "1#short", "a": "1", "n": "short", "g": []}),
            json!({"id": "1#extra", "a": "1", "n": "extra", "g": ["g1", "gone"]}),
            json!({"id": "2#ok", "a": "2", "n": "ok", "g": []}),
        ];
        let groups = [
            json!({"a": "1", "n": "g1", "m": ["ok", "short", "extra"]}),
            json!({"a": "2", "n": "g9", "m": []}),
            json!({"a": "1", "n": "broken"}),
        ];
        assert_eq!(
            users_needing_group_list(&users, &groups),
            ["1#none", "1#odd", "1#short"]
        );
    }

    /// A user doc (with its CAS) and a group doc.
    #[derive(Clone)]
    struct Docs {
        user: Value,
        cas: u64,
        group: Value,
    }

    /// The clock of the interleaving model: every marker in it is fresh.
    const NOW: u64 = 1_000_000;

    /// The add protocol: this one (marker, members, finish), or the previous
    /// one (list, members, rewrite), kept as the control for an add that stops.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Protocol {
        Marker,
        Rewrite,
    }

    /// AddUserToGroup's three writes, each an atomic CAS read-modify-write.
    fn add_step(d: &mut Docs, step: u8, p: Protocol) {
        match (p, step) {
            (Protocol::Marker, 0) => {
                d.user = with_add_marker(d.user.clone(), "g", "op", NOW).unwrap();
                d.cas += 1;
            }
            (Protocol::Marker, 2) => {
                let (user, changed) = with_add_done(d.user.clone(), "g", "op", NOW);
                if changed {
                    d.user = user;
                    d.cas += 1;
                }
            }
            (Protocol::Rewrite, 0 | 2) => {
                let (user, changed) = with_listed_group(d.user.clone(), "g");
                if changed || step == 2 {
                    d.user = user;
                    d.cas += 1;
                }
            }
            (_, 1) => {
                if !lists_member(&d.group, "alice") {
                    d.group["members"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!("alice"));
                }
            }
            other => unreachable!("{other:?}"),
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Racer {
        /// RemoveUserFromGroup: off the members, then `unlist_group`.
        Remove,
        /// The `unlist_group` of a RemoveUserFromGroup (or DeleteGroup) whose
        /// member write already landed before the add started.
        Unlist,
        /// `backfill_group_lists` of a user doc without a list.
        Backfill,
    }

    #[derive(Clone)]
    struct Run {
        pc: u8,
        seen: Option<(Value, u64)>,
        tries: u8,
        done: bool,
    }

    fn racer_step(kind: Racer, d: &mut Docs, r: &mut Run) {
        match (kind, r.pc) {
            (Racer::Remove, 0) => match without_member(d.group.clone(), "alice") {
                Some(g) => {
                    d.group = g;
                    r.pc = 1;
                }
                None => r.done = true,
            },
            // unlist_group: read the user doc (an add in flight keeps the
            // listing), then the group doc, replace at the CAS read.
            (Racer::Remove | Racer::Unlist, 1) => {
                if adding_groups(&d.user, NOW).iter().any(|g| g == "g") {
                    r.done = true;
                    return;
                }
                match without_listed_group(d.user.clone(), "g") {
                    (user, true) => {
                        r.seen = Some((user, d.cas));
                        r.pc = 2;
                    }
                    _ => r.done = true,
                }
            }
            (Racer::Remove | Racer::Unlist, 2) => {
                if lists_member(&d.group, "alice") {
                    r.done = true;
                } else {
                    r.pc = 3;
                }
            }
            // The backfill: read the user doc, scan the groups (plus those of
            // an add in flight), replace at the CAS read when the list changes.
            (Racer::Backfill, 1) => {
                r.seen = Some((d.user.clone(), d.cas));
                r.pc = 2;
            }
            (Racer::Backfill, 2) => {
                let (user, cas) = r.seen.take().unwrap();
                let mut groups = if lists_member(&d.group, "alice") {
                    vec!["g".to_string()]
                } else {
                    Vec::new()
                };
                groups.extend(adding_groups(&user, NOW));
                match with_group_list(user, groups) {
                    Some(next) => {
                        r.seen = Some((next, cas));
                        r.pc = 3;
                    }
                    None => r.done = true,
                }
            }
            (_, 3) => {
                let (user, cas) = r.seen.take().unwrap();
                if cas == d.cas {
                    d.user = user;
                    d.cas += 1;
                    r.done = true;
                } else {
                    r.tries += 1;
                    r.pc = 1;
                }
            }
            other => unreachable!("{other:?}"),
        }
    }

    /// Runs the add's first `stop` writes (3: all of them; fewer: the add
    /// stopped, e.g. its process crashed) against the racer in every
    /// interleaving, and counts the ends where the group doc lists the user
    /// but the user doc's list (when it has one) does not list the group:
    /// authorization would drop that group's Deny.
    fn dropped_ends(d: Docs, add: u8, stop: u8, r: Run, kind: Racer, p: Protocol) -> usize {
        let racer_done = r.done || r.tries > 3;
        if add == stop && racer_done {
            let dropped = lists_member(&d.group, "alice")
                && listed_groups(&d.user).is_some_and(|l| !l.iter().any(|g| g == "g"));
            return usize::from(dropped);
        }
        let mut n = 0;
        if add < stop {
            let mut d = d.clone();
            add_step(&mut d, add, p);
            n += dropped_ends(d, add + 1, stop, r.clone(), kind, p);
        }
        if !racer_done {
            let (mut d, mut r) = (d, r);
            racer_step(kind, &mut d, &mut r);
            n += dropped_ends(d, add, stop, r, kind, p);
        }
        n
    }

    #[test]
    fn racing_membership_writes_never_leave_a_member_off_the_group_list() {
        let user = |groups: Option<Value>| {
            let mut u = json!({"account_id": "1", "user_name": "alice"});
            if let Some(g) = groups {
                u["groups"] = g;
            }
            u
        };
        let group = |members: Value| json!({"group_name": "g", "members": members});
        let starts = [
            (
                Racer::Remove,
                user(Some(json!(["g"]))),
                group(json!(["alice"])),
            ),
            (Racer::Remove, user(Some(json!([]))), group(json!([]))),
            (Racer::Remove, user(Some(json!(["g"]))), group(json!([]))),
            // A removal's unlisting still in flight, its member write done: the
            // group is empty and still listed, so the add's first write changes
            // no list (#272 review).
            (Racer::Unlist, user(Some(json!(["g"]))), group(json!([]))),
            (Racer::Backfill, user(None), group(json!([]))),
            (Racer::Backfill, user(None), group(json!(["alice"]))),
            // A list missing a group that lists the user: an add served by an
            // older release during a rolling upgrade (#272 review).
            (
                Racer::Backfill,
                user(Some(json!([]))),
                group(json!(["alice"])),
            ),
            (Racer::Backfill, user(Some(json!(["g"]))), group(json!([]))),
        ];
        let run = |kind: Racer| Run {
            pc: if kind == Racer::Remove { 0 } else { 1 },
            seen: None,
            tries: 0,
            done: false,
        };
        let ends = |i: usize, stop: u8, p: Protocol| {
            let (kind, u, g) = &starts[i];
            dropped_ends(
                Docs {
                    user: u.clone(),
                    cas: 0,
                    group: g.clone(),
                },
                0,
                stop,
                run(*kind),
                *kind,
                p,
            )
        };
        for (i, (kind, u, g)) in starts.iter().enumerate() {
            for stop in 1..=3 {
                assert_eq!(
                    ends(i, stop, Protocol::Marker),
                    0,
                    "{kind:?} from user {u} / group {g}, add stops after {stop} write(s)"
                );
            }
            assert_eq!(
                ends(i, 3, Protocol::Rewrite),
                0,
                "the previous protocol, completed: {kind:?} from {u} / {g}"
            );
        }
        // Control: the previous protocol relied on its final rewrite. An add
        // that stops after its member write leaves the group off the list
        // when a racing unlisting or backfill replaced at a CAS that its first
        // write never moved.
        assert!(
            ends(3, 2, Protocol::Rewrite) > 0,
            "an unlisting in flight, add stopped after its member write"
        );
        assert!(
            ends(4, 2, Protocol::Rewrite) > 0,
            "a backfill, add stopped after its member write"
        );
    }

    #[test]
    fn an_add_marker_holds_the_listing_until_it_finishes_or_expires() {
        let user = json!({"user_name": "alice", "groups": ["a"]});
        let marked = with_add_marker(user.clone(), "g", "op1", NOW).unwrap();
        assert_eq!(marked["groups"], json!(["a", "g"]));
        assert_eq!(adding_groups(&marked, NOW), ["g"]);
        assert_eq!(adding_groups(&marked, NOW + ADD_MARKER_TTL - 1), ["g"]);
        assert!(
            adding_groups(&marked, NOW + ADD_MARKER_TTL).is_empty(),
            "a crashed add's marker expires"
        );
        // A doc with no list gets the marker but never a partial list.
        let legacy = with_add_marker(json!({"user_name": "alice"}), "g", "op1", NOW).unwrap();
        assert!(legacy.get("groups").is_none());
        assert_eq!(adding_groups(&legacy, NOW), ["g"]);
        assert!(with_add_marker(json!("not an object"), "g", "op1", NOW).is_none());
        // A malformed marker field is replaced, never trusted.
        let odd =
            with_add_marker(json!({"groups": [], "groups_adding": 7}), "g", "op1", NOW).unwrap();
        assert_eq!(adding_groups(&odd, NOW), ["g"]);
        // Two adds of the same group: each finish drops only its own marker.
        let both = with_add_marker(marked.clone(), "g", "op2", NOW).unwrap();
        let (one, changed) = with_add_done(both, "g", "op1", NOW);
        assert!(changed);
        assert_eq!(adding_groups(&one, NOW), ["g"], "op2 is still in flight");
        let (none, _) = with_add_done(one, "g", "op2", NOW);
        assert!(
            none.get("groups_adding").is_none(),
            "the last finish removes the field"
        );
        assert_eq!(none["groups"], json!(["a", "g"]));
        // A finish re-lists the group and prunes expired markers of other adds.
        let stale = with_add_marker(json!({"groups": []}), "x", "old", NOW).unwrap();
        let fresh = with_add_marker(stale, "g", "op", NOW + ADD_MARKER_TTL).unwrap();
        let (unlisted, _) = without_listed_group(fresh, "g");
        let (done, _) = with_add_done(unlisted, "g", "op", NOW + ADD_MARKER_TTL);
        assert_eq!(done["groups"], json!(["x", "g"]));
        assert!(done.get("groups_adding").is_none());
    }

    /// #272 review: an add's member write abandoned at the end of its window
    /// (outcome unknown) may reach the server after DeleteUser's wait. The
    /// cascade rewrites every group the user lists or is marked for, member or
    /// not, so that late CAS replace fails instead of re-adding the user.
    #[test]
    fn delete_user_moves_the_cas_of_a_group_an_add_may_still_write() {
        // One group doc behind a CAS, as Couchbase keeps it.
        struct Doc {
            v: Value,
            cas: u64,
        }
        impl Doc {
            fn apply(&mut self, step: CasStep) {
                if let CasStep::Put(v) = step {
                    self.v = v;
                    self.cas += 1;
                }
            }
            fn replace(&mut self, v: Value, cas: u64) -> bool {
                if cas != self.cas {
                    return false;
                }
                self.v = v;
                self.cas += 1;
                true
            }
        }
        let empty = json!({"group_name": "g", "members": []});
        // The add read the group at CAS 0 and issued this write, then abandoned it.
        let late_add = json!({"group_name": "g", "members": ["alice"]});

        // The cascade, with g listed or marked on the user doc: rewritten anyway.
        let mut g = Doc {
            v: empty.clone(),
            cas: 0,
        };
        g.apply(cascade_group_step(Some(g.v.clone()), "alice", true));
        assert!(
            !g.replace(late_add.clone(), 0),
            "the late add write must fail"
        );
        assert_eq!(g.v["members"], json!([]));
        // Left as it was (a group neither listed nor marked), the late write lands.
        let mut h = Doc {
            v: empty.clone(),
            cas: 0,
        };
        h.apply(cascade_group_step(Some(h.v.clone()), "alice", false));
        assert!(h.replace(late_add, 0));

        // A member is taken off either way; a missing group doc is left alone.
        let both = json!({"group_name": "g", "members": ["alice", "bob"]});
        assert!(
            matches!(cascade_group_step(Some(both), "alice", false), CasStep::Put(v) if v["members"] == json!(["bob"]))
        );
        assert!(matches!(
            cascade_group_step(None, "alice", true),
            CasStep::Keep
        ));
    }

    /// #272 review: `delete_user`'s timeout can abandon the final user removal
    /// in flight, and clear the mark right after. The removal is a CAS remove of
    /// the doc carrying this call's mark, so a late one fails once the mark is
    /// cleared: the user stays whole, and an add after that is not undone.
    #[test]
    fn an_abandoned_user_removal_cannot_land_after_the_mark_is_cleared() {
        // The user doc behind a CAS, as Couchbase keeps it.
        struct Doc {
            v: Option<Value>,
            cas: u64,
        }
        impl Doc {
            /// A `cas_update` step applied to the doc read at `cas`: `false` on a CAS mismatch.
            fn apply(&mut self, step: CasStep, cas: u64) -> bool {
                if cas != self.cas || self.v.is_none() {
                    return false;
                }
                match step {
                    CasStep::Put(v) => self.v = Some(v),
                    CasStep::Remove => self.v = None,
                    CasStep::Keep => return true,
                }
                self.cas += 1;
                true
            }
        }
        let user = json!({"user_name": "alice", "groups": []});
        let marked = with_deleting_mark(user.clone(), NOW, "d1").unwrap();

        // d1 read its marked doc at CAS 0 and sent the remove; the timeout
        // abandoned it, and d1 cleared its mark before the remove arrived.
        let mut u = Doc {
            v: Some(marked.clone()),
            cas: 0,
        };
        let late = final_user_removal_step(u.v.clone(), "d1").unwrap();
        assert!(matches!(late, CasStep::Remove));
        let clear =
            u.v.clone()
                .and_then(|d| without_deleting_mark(d, "d1"))
                .map_or(CasStep::Keep, CasStep::Put);
        assert!(u.apply(clear, 0));
        assert!(!u.apply(late, 0), "the late remove must fail");
        assert_eq!(u.v.as_ref(), Some(&user), "the user stays, unfenced");
        assert!(!being_deleted(u.v.as_ref().unwrap(), NOW));

        // The remove arrived first: the user is gone, and the clearing finds nothing.
        let mut u = Doc {
            v: Some(marked.clone()),
            cas: 0,
        };
        assert!(u.apply(final_user_removal_step(u.v.clone(), "d1").unwrap(), 0));
        assert!(u.v.is_none());
        assert!(
            u.v.clone()
                .and_then(|d| without_deleting_mark(d, "d1"))
                .is_none()
        );

        // A re-read after the clearing does not remove: no mark, or another call's.
        assert!(final_user_removal_step(Some(user.clone()), "d1").is_err());
        let theirs = with_deleting_mark(user, NOW, "d2").unwrap();
        assert!(final_user_removal_step(Some(theirs), "d1").is_err());
        assert!(matches!(
            final_user_removal_step(None, "d1"),
            Ok(CasStep::Keep)
        ));
    }

    /// #272 review: every write of the DeleteUser cascade is a CAS write, so
    /// one that `delete_user`'s timeout abandoned fails against a write made
    /// after the call gave up: an add of a user who is still a member, a
    /// PutUserPolicy, an access key created later.
    #[test]
    fn an_abandoned_cascade_write_cannot_undo_a_later_one() {
        // A doc behind a CAS, as Couchbase keeps it.
        struct Doc {
            v: Option<Value>,
            cas: u64,
        }
        impl Doc {
            fn apply(&mut self, step: CasStep, cas: u64) -> bool {
                if cas != self.cas {
                    return false;
                }
                match step {
                    CasStep::Put(v) => self.v = Some(v),
                    CasStep::Remove => self.v = None,
                    CasStep::Keep => return true,
                }
                self.cas += 1;
                true
            }
        }
        // Group: the cascade read g (alice a member) at CAS 0 and sent the
        // write taking her off; the timeout abandoned it. A new add finds her
        // still listed and rewrites g anyway, so the late write fails.
        let mut g = Doc {
            v: Some(json!({"group_name": "g", "members": ["alice"]})),
            cas: 0,
        };
        let late = cascade_group_step(g.v.clone(), "alice", true);
        assert!(matches!(
            add_member_step(g.v.clone(), "alice"),
            Ok(CasStep::Put(_))
        ));
        let add = add_member_step(g.v.clone(), "alice").unwrap();
        assert!(g.apply(add, 0));
        assert!(!g.apply(late, 0), "the abandoned removal must fail");
        assert_eq!(g.v.as_ref().unwrap()["members"], json!(["alice"]));
        // An add of a non-member still appends, once.
        let Ok(CasStep::Put(v)) = add_member_step(Some(json!({"members": ["bob"]})), "alice")
        else {
            panic!()
        };
        assert_eq!(v["members"], json!(["bob", "alice"]));
        assert!(add_member_step(None, "alice").is_err());

        // Policy doc: a PutUserPolicy after the call gave up moves its CAS, so
        // the late remove cannot erase the Deny it installed.
        let mut pol = Doc {
            v: Some(json!({"documents": []})),
            cas: 0,
        };
        let deny = json!({"documents": [{"Statement": [{"Effect": "Deny"}]}]});
        assert!(pol.apply(CasStep::Put(deny.clone()), 0));
        assert!(!pol.apply(CasStep::Remove, 0));
        assert_eq!(pol.v, Some(deny));

        // Access keys: only a listed key the user still owns is removed; a key
        // created after the listing is not in it, and one re-owned is kept.
        let key = |a: &str, u: &str| {
            Some(json!({"account_id": a, "principal_name": u, "is_active": true}))
        };
        assert!(matches!(
            owned_key_removal_step(key("a1", "alice"), "a1", "alice"),
            CasStep::Remove
        ));
        assert!(matches!(
            owned_key_removal_step(key("a1", "bob"), "a1", "alice"),
            CasStep::Keep
        ));
        assert!(matches!(
            owned_key_removal_step(key("a2", "alice"), "a1", "alice"),
            CasStep::Keep
        ));
        assert!(matches!(
            owned_key_removal_step(None, "a1", "alice"),
            CasStep::Keep
        ));
    }

    /// #272 review: a key inserted after DeleteUser marked the user (so its
    /// key listing may miss it) is taken back by its creator, which re-reads
    /// the user doc after the insert; so is one whose user is gone.
    #[test]
    fn an_access_key_created_during_a_delete_user_is_taken_back() {
        let user = json!({"user_name": "alice", "groups": []});
        assert!(key_creation_refusal(Ok(Some(&user)), NOW).is_none());
        let marked = with_deleting_mark(user.clone(), NOW, "d1").unwrap();
        assert!(matches!(
            key_creation_refusal(Ok(Some(&marked)), NOW + 1),
            Some(OpError::HasDependents(_))
        ));
        // A mark left by a DeleteUser that stopped no longer refuses keys.
        assert!(key_creation_refusal(Ok(Some(&marked)), NOW + DELETE_HOLD).is_none());
        assert!(matches!(
            key_creation_refusal(Ok(None), NOW),
            Some(OpError::NotFound(_))
        ));
        let err = OpError::Internal("kv".into());
        assert!(matches!(
            key_creation_refusal(Err(&err), NOW),
            Some(OpError::Internal(_))
        ));
    }

    #[test]
    fn a_deleting_user_refuses_adds_and_waits_out_the_adds_in_flight() {
        let user = json!({"user_name": "alice", "groups": []});
        assert!(!being_deleted(&user, NOW));
        let deleting = with_deleting_mark(user.clone(), NOW, "d1").unwrap();
        assert!(being_deleted(&deleting, NOW + DELETE_HOLD - 1));
        assert!(
            !being_deleted(&deleting, NOW + DELETE_HOLD),
            "a DeleteUser that stopped releases the user"
        );
        // Only the mark's owner clears it: a second DeleteUser's failure cannot
        // lift the fence while the first is still cascading.
        assert!(without_deleting_mark(deleting.clone(), "d2").is_none());
        assert_eq!(without_deleting_mark(deleting, "d1").unwrap(), user);
        assert!(
            without_deleting_mark(user.clone(), "d1").is_none(),
            "nothing to clear"
        );
        let (a, b) = (new_delete_id().unwrap(), new_delete_id().unwrap());
        assert!(a.len() == 16 && a != b);

        // DeleteUser waits for a marker whose add may still write the members,
        // on the marking pod's clock or a skewed one, and not for an old one.
        let window = ADD_WRITE_WINDOW.as_secs() + ADD_CLOCK_MARGIN;
        let marked = with_add_marker(user.clone(), "g", "op", NOW).unwrap();
        assert!(!adds_in_flight(&user, NOW));
        assert!(adds_in_flight(&marked, NOW + window - 1));
        assert!(
            adds_in_flight(&marked, NOW - 5),
            "stamped by a clock ahead of this one"
        );
        assert!(!adds_in_flight(&marked, NOW + window));
        // Its cascade takes the user off every marked group, whatever the marker's age.
        let both = with_add_marker(marked, "h", "op2", NOW - ADD_MARKER_TTL).unwrap();
        let mut groups = marked_groups(&both);
        groups.sort();
        assert_eq!(groups, ["g", "h"]);
        assert!(
            marked_groups(&json!({"groups_adding": {"x": {"g": 1}}})).is_empty(),
            "malformed marker"
        );
    }

    #[tokio::test]
    async fn an_add_writes_its_members_only_inside_its_window() {
        use std::sync::atomic::{AtomicBool, Ordering};
        // Not started once the window has closed: nothing is written.
        let polled = AtomicBool::new(false);
        let closed = tokio::time::Instant::now();
        let r = member_write_within(closed, async {
            polled.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await;
        assert!(
            matches!(r, MemberWrite::NotWritten(_)) && !polled.load(Ordering::SeqCst),
            "{r:?}"
        );
        // Still pending at the window's end: abandoned, outcome unknown.
        let end = tokio::time::Instant::now() + Duration::from_millis(50);
        let r = member_write_within(end, async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            Ok(())
        })
        .await;
        assert!(matches!(r, MemberWrite::Unknown(_)), "{r:?}");
        // A gone group doc wrote nothing; any other failure may have.
        let open = tokio::time::Instant::now() + Duration::from_secs(5);
        assert!(matches!(
            member_write_within(open, async { Ok(()) }).await,
            MemberWrite::Done
        ));
        let r = member_write_within(open, async {
            Err(OpError::NotFound("group not found".into()))
        })
        .await;
        assert!(matches!(r, MemberWrite::NotWritten(_)), "{r:?}");
        let r = member_write_within(open, async { Err(OpError::Internal("timeout".into())) }).await;
        assert!(matches!(r, MemberWrite::Unknown(_)), "{r:?}");
        // So a marker outlives every member write of its add, by far.
        assert!(ADD_MARKER_TTL >= 10 * (ADD_WRITE_WINDOW.as_secs() + ADD_CLOCK_MARGIN));
    }

    #[test]
    fn a_failed_policy_read_is_an_error_not_an_empty_list() {
        let docs = json!({"documents": ["{\"a\":1}", {"b": 2}]});
        assert_eq!(
            policy_documents_from("k", Ok(Some(docs))).unwrap(),
            ["{\"a\":1}", "{\"b\":2}"]
        );
        assert!(policy_documents_from("k", Ok(None)).unwrap().is_empty());
        let failed =
            policy_documents_from("acct#alice", Err(StorageError::Internal("timeout".into())));
        assert!(
            matches!(failed, Err(OpError::Internal(m)) if m.contains("acct#alice") && m.contains("timeout"))
        );
    }

    #[test]
    fn generated_access_key_ids_are_aws_shaped_and_differ() {
        let ids: std::collections::HashSet<String> =
            (0..200).map(|_| new_access_key_id()).collect();
        assert!(ids.len() > 195, "200 draws gave {} distinct ids", ids.len());
        for id in &ids {
            assert!(is_aws_access_key_id(id), "{id}");
            assert!(id.starts_with("AKIAEXTENDDB"), "{id}");
        }
    }

    #[test]
    fn imported_access_key_ids_are_aws_shaped() {
        for id in [
            "AKIADEMO00000000DEMO",
            "AKIAIOSFODNN7EXAMPLE",
            "AKIAEXTENDDB0A1B2C3D",
        ] {
            assert!(is_aws_access_key_id(id), "{id}");
        }
        // SC-27: a quote passes upstream's length + prefix check.
        for id in [
            "AKIAQ'Q0123456789ABC",
            "AKIAQ<Q0123456789ABC",
            "AKIAabcdefghijklmnop",
            "ASIA0123456789ABCDEF",
            "AKIA0123456789ABCDE",
            "AKIA0123456789ABCDEFG",
            "AKIAÉ0123456789ABC",
        ] {
            assert!(!is_aws_access_key_id(id), "{id}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_missing_principal_still_costs_one_bcrypt() {
        assert!(dummy_password_hash().starts_with(&format!("$2b${:02}$", bcrypt::DEFAULT_COST)));
        let hash = bcrypt::hash("pw", bcrypt::DEFAULT_COST).unwrap();
        let t = std::time::Instant::now();
        assert!(
            bcrypt_verify("pw".into(), Some(hash.clone()))
                .await
                .unwrap()
        );
        let known = t.elapsed();
        assert!(!bcrypt_verify("nope".into(), Some(hash)).await.unwrap());
        let t = std::time::Instant::now();
        assert!(!bcrypt_verify("pw".into(), None).await.unwrap());
        let unknown = t.elapsed();
        // Same work either way (generous bound: CI timing noise).
        assert!(
            unknown * 3 > known && known * 3 > unknown,
            "known {known:?} unknown {unknown:?}"
        );
    }

    fn row(sum: f64, count: i64, min: f64, max: f64) -> MetricsRow {
        MetricsRow {
            account_id: None,
            bucket: time::OffsetDateTime::from_unix_timestamp(1_760_000_040).unwrap(),
            metric: "ConsumedWriteCapacityUnits".into(),
            table_name: Some("t".into()),
            index_name: None,
            operation: Some("PutItem".into()),
            sum,
            count,
            min,
            max,
        }
    }

    #[test]
    fn metrics_rows_add_into_their_minute_bucket() {
        // CP-41: one minute flushed in two parts; CP-38: two instances' shares.
        let first = merge_metrics(None, &row(43.0, 43, 1.0, 1.0));
        let both = merge_metrics(Some(&first), &row(61.0, 61, 0.5, 2.0));
        assert_eq!(
            (both["sum"].as_f64(), both["count"].as_i64()),
            (Some(104.0), Some(104))
        );
        assert_eq!(
            (both["min"].as_f64(), both["max"].as_f64()),
            (Some(0.5), Some(2.0))
        );
        assert_eq!(both["bucket"], json!(1_760_000_040));
        assert_eq!(
            (both["table_name"].as_str(), both["index_name"].clone()),
            (Some("t"), Value::Null)
        );
        // A doc written before this change (or with null min/max) merges too.
        let legacy = json!({"sum": 10.0, "count": 10, "min": null, "max": null});
        let merged = merge_metrics(Some(&legacy), &row(1.0, 1, 1.0, 1.0));
        assert_eq!(
            (
                merged["sum"].as_f64(),
                merged["count"].as_i64(),
                merged["min"].as_f64()
            ),
            (Some(11.0), Some(11), Some(1.0))
        );
    }

    #[test]
    fn two_accounts_never_share_a_metrics_row() {
        let whole = row(1.0, 1, 1.0, 1.0);
        let a = MetricsRow {
            account_id: Some("111111111111".into()),
            ..whole.clone()
        };
        let b = MetricsRow {
            account_id: Some("222222222222".into()),
            ..whole.clone()
        };
        assert_ne!(metrics_key(&a), metrics_key(&b));
        assert_ne!(metrics_key(&a), metrics_key(&whole));
        assert_eq!(merge_metrics(None, &a)["account_id"], "111111111111");
        assert!(merge_metrics(None, &whole)["account_id"].is_null());
    }

    #[test]
    fn metrics_keys_are_stable_and_fit_couchbase() {
        let r = row(1.0, 1, 1.0, 1.0);
        // Unchanged for existing rows, so they keep merging into the same doc.
        assert_eq!(
            metrics_key(&r),
            "ConsumedWriteCapacityUnits#1760000040#t#-#PutItem"
        );
        let long = MetricsRow {
            table_name: Some("t".repeat(255)),
            index_name: Some("i".repeat(255)),
            ..r.clone()
        };
        let k = metrics_key(&long);
        assert!(
            k.len() <= crate::engine::MAX_RAW_KEY_LEN && k.contains("#H#"),
            "{k}"
        );
        assert_eq!(k, metrics_key(&long.clone()));
        let other = MetricsRow {
            index_name: Some("j".repeat(255)),
            ..long
        };
        assert_ne!(metrics_key(&other), k);
    }

    #[test]
    fn mis_cased_elements_are_refused_when_stored() {
        // #121: upstream reads `Condition` by exact key, so this conditioned
        // Allow parses — and evaluates — as unconditional.
        let raw = json!({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "dynamodb:GetItem",
            "Resource": "*", "condition": {"StringEquals": {"aws:PrincipalTag/team": "nobody"}}}]});
        let doc = PolicyDocument::from_json(&raw.to_string()).expect("upstream accepts it");
        let ctx = RequestContext::build(
            Default::default(),
            Default::default(),
            false,
            RequestParams::default(),
        );
        assert!(
            matches!(
                evaluate_policies(&[doc], None, None, "dynamodb:GetItem", ARN, &ctx),
                AuthzDecision::Allow
            ),
            "the bug"
        );
        let refused = |d: Value| match validate_policy_document(&d) {
            Err(OpError::Validation(m)) => m,
            other => panic!("{d}: {other:?}"),
        };
        assert!(refused(raw).contains("unknown statement element 'condition'"));
        let st = |extra: Value| {
            let mut s = json!({"Effect": "Allow", "Action": "dynamodb:*", "Resource": "*"});
            s.as_object_mut()
                .unwrap()
                .extend(extra.as_object().unwrap().clone());
            json!({"Version": "2012-10-17", "Statement": [s]})
        };
        for bad in [
            st(json!({"Effect": "allow"})),
            st(json!({"resource": "*"})),
            st(json!({"Conditions": {}})),
            json!({"Version": "2099-01-01", "Statement": [{"Effect": "Allow", "Action": "*", "Resource": "*"}]}),
            json!({"version": "2012-10-17", "Version": "2012-10-17", "Statement": []}),
        ] {
            refused(bad);
        }
        // Every element IAM defines, spelled as IAM spells it, is accepted.
        let ok = json!({"Version": "2012-10-17", "Id": "x", "Statement": [
            {"Sid": "a", "Effect": "Allow", "NotAction": "dynamodb:DeleteTable", "NotResource": ARN},
            {"Effect": "Deny", "Action": "dynamodb:*", "Resource": "*", "Condition": {"Bool": {"dynamodb:FullTableScan": "true"}}}]});
        assert!(validate_policy_document(&ok).is_ok());
        assert!(validate_policy_document(&json!({"Version": "2008-10-17", "Statement": {"Effect": "Deny", "Action": "*", "Resource": "*"}})).is_ok());
    }

    #[test]
    fn malformed_or_oversize_boundaries_are_refused_when_stored() {
        // MG-12: the management handler checks only that the keys are present.
        for bad in [
            json!({"Version": "2012-10-17", "Statement": "garbage"}),
            json!({"Version": "2012-10-17", "Statement": 7}),
            json!({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Resource": "*"}]}),
        ] {
            assert!(
                matches!(validate_policy_document(&bad), Err(OpError::Validation(m)) if m.starts_with("Invalid policy document")),
                "{bad}"
            );
        }
        let big = json!({"Version": "2012-10-17", "Statement": (0..80).map(|i| json!({"Sid": format!("s{i}"),
            "Effect": "Allow", "Action": "dynamodb:*", "Resource": format!("{ARN}{i:04}")})).collect::<Vec<_>>()});
        assert!(big.to_string().len() > POLICY_MAX_BYTES);
        assert!(
            matches!(validate_policy_document(&big), Err(OpError::Validation(m)) if m.contains("maximum size"))
        );
        // A duplicate key spelling under one operator is still refused through
        // the same entry point (it could widen an Allow); unknown keys are not.
        let dup = json!({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": "*", "Resource": "*",
            "Condition": {"StringEquals": {"aws:PrincipalTag/team": "a", "AWS:PrincipalTag/team": "b"}}}]});
        assert!(
            matches!(validate_policy_document(&dup), Err(OpError::Validation(m)) if m.contains("more than once"))
        );
    }
}

#[cfg(test)]
mod replace_setting_tests {
    use super::replace_setting_statement;

    #[test]
    fn the_statement_tests_and_writes_one_document_with_escaped_literals() {
        let s = replace_setting_statement(
            "`b`.`catalog`.`settings`",
            "encryption_key_ring",
            r#"{"v":1,"k":"a'b"}"#,
            r#"{"v":1,"k":"\n"}"#,
        );
        assert!(
            s.starts_with("UPDATE `b`.`catalog`.`settings` AS d USE KEYS 'encryption_key_ring' ")
        );
        assert!(s.contains(r#"SET d.`value` = "{\"v\":1,\"k\":\"\\n\"}" "#));
        assert!(s.contains(r#"WHERE d.`value` = "{\"v\":1,\"k\":\"a'b\"}" RETURNING RAW 1"#));
    }
}

#[cfg(test)]
mod authz_replica_read_tests {
    /// H2: every document the per-request authorization reads (the user's group
    /// list, each group doc, a principal's tags) uses the replica-capable read, so
    /// authorization survives the loss of the active node when
    /// `EXTENDDB_AUTH_REPLICA_READ` is on. The reads that feed a write keep the CAS read.
    fn fn_body<'a>(src: &'a str, sig: &str) -> &'a str {
        let i = src.find(sig).unwrap_or_else(|| panic!("{sig} not found"));
        let rest = &src[i..];
        let end = rest[sig.len()..]
            .find("\n    async fn ")
            .or_else(|| rest[sig.len()..].find("\n    fn "))
            .map_or(rest.len(), |e| e + sig.len());
        &rest[..end]
    }

    #[test]
    fn the_group_membership_read_uses_the_replica_capable_get() {
        let src = include_str!("catalog.rs");
        let body = fn_body(src, "async fn listed_member_groups(");
        assert!(
            body.contains(r#".kv_get_auth(scope, "users", &user_key)"#),
            "{body}"
        );
        assert!(
            body.contains(r#".kv_get_auth(scope, "groups", &key)"#),
            "{body}"
        );
        assert!(!body.contains(".kv_get("), "{body}");
    }

    #[test]
    fn a_principals_tags_are_read_with_the_replica_capable_get() {
        let src = include_str!("catalog.rs");
        let body = fn_body(src, "async fn read_principal_tags(");
        assert!(body.contains("get_doc_auth_or_none"), "{body}");
        assert!(!body.contains("get_doc_or_none"), "{body}");
    }

    #[test]
    fn the_replica_capable_doc_read_keeps_the_query_fallback_rules() {
        let src = include_str!("catalog.rs");
        let body = fn_body(src, "async fn get_doc_auth_or_none(");
        assert!(body.contains(".kv_get_auth("), "{body}");
        assert!(body.contains("kv_error_falls_back_to_query"), "{body}");
    }
}

#[cfg(test)]
mod kv_fallback_class_tests {
    use super::kv_error_falls_back_to_query;
    use extenddb_storage::error::StorageError;

    #[test]
    fn a_kv_temporary_failure_still_falls_back_but_a_deadline_miss_does_not() {
        let deadline = crate::resilience::deadline_error(
            crate::resilience::CallKind::Read,
            "get",
            std::time::Duration::from_secs(12),
        );
        assert!(!kv_error_falls_back_to_query(&deadline));
        let tmpfail = StorageError::Transient("temporary failure".into());
        assert!(kv_error_falls_back_to_query(&tmpfail));
        assert!(kv_error_falls_back_to_query(&StorageError::Internal(
            "x".into()
        )));
    }
}

#[cfg(test)]
mod review_v3_authz_pins {
    fn body<'a>(src: &'a str, sig: &str) -> &'a str {
        let i = src.find(sig).unwrap_or_else(|| panic!("{sig} not found"));
        let rest = &src[i + sig.len()..];
        let end = rest.find("\n    fn ").unwrap_or(rest.len());
        &src[i..i + sig.len() + end]
    }

    /// H2 (review v3): the authorization reads that were still active-node only (a
    /// user's or role's boundary and creation time, a table's resource tags) use the
    /// replica-capable read, so one hung node does not fail every request of the users
    /// whose documents live on it. They feed no write.
    #[test]
    fn every_authorization_read_uses_the_replica_capable_get() {
        let src = include_str!("catalog.rs");
        let prod = &src[..src.find("#[cfg(test)]\nmod review_v3_authz_pins").unwrap()];
        for sig in [
            "fn fetch_user_boundary(",
            "fn fetch_role_boundary(",
            "fn fetch_user_created_at(",
            "fn fetch_role_created_at(",
            "fn fetch_resource_tags(",
        ] {
            let b = body(prod, sig);
            assert!(b.contains("get_doc_auth_or_none"), "{sig}: {b}");
            assert!(!b.contains("get_doc_or_none"), "{sig}: {b}");
        }
    }
}

#[cfg(test)]
mod self_service_policy_tests {
    use super::CouchbaseCatalogStore;

    /// Every new IAM user gets a policy named SelfServicePolicy that lets it manage its
    /// own access keys and password, and nothing else (as on the other backends).
    #[test]
    fn the_seeded_policy_lets_a_user_manage_only_its_own_keys_and_password() {
        let arn = "arn:aws:iam::123456789012:user/u1";
        let p = CouchbaseCatalogStore::self_service_policy(arn);
        let stmt = &p["Statement"][0];
        assert_eq!(stmt["Effect"], "Allow");
        assert_eq!(stmt["Resource"], arn);
        let actions: Vec<&str> = stmt["Action"]
            .as_array()
            .unwrap()
            .iter()
            .map(|a| a.as_str().unwrap())
            .collect();
        assert_eq!(
            actions,
            [
                "iam:CreateAccessKey",
                "iam:DeleteAccessKey",
                "iam:ListAccessKeys",
                "iam:ChangePassword"
            ]
        );
    }

    #[test]
    fn create_user_seeds_the_policy_under_the_users_policy_key() {
        let src = include_str!("catalog.rs");
        let prod = &src[..src
            .find("#[cfg(test)]\nmod self_service_policy_tests")
            .unwrap()];
        let at = prod.find("    fn create_user(").expect("create_user");
        let body = &prod[at..at + prod[at..].find("    fn delete_user(").unwrap()];
        assert!(body.contains("self_service_policy("), "{body}");
        assert!(body.contains("\"SelfServicePolicy\""), "{body}");
        assert!(body.contains("with_policy("), "{body}");
    }
}

#[cfg(test)]
mod login_failure_clearing_tests {
    use super::{LocalLoginFailures, login_failures_delete};

    /// A user deleted, created again, or whose account is deleted starts with no failed
    /// logins (the shared IAM leftovers check): the stored attempts and the in-memory
    /// ones both go, for that sign-in name only, and an account clears only its own.
    #[test]
    fn the_delete_names_one_signin_or_one_accounts_prefix_exactly() {
        let one = login_failures_delete("`b`.`catalog`.`login_attempts`", "1234/u'1", false);
        assert_eq!(
            one,
            "DELETE FROM `b`.`catalog`.`login_attempts` WHERE `principal` = '1234/u''1'"
        );
        let acct = login_failures_delete("`b`.`catalog`.`login_attempts`", "1234", true);
        assert_eq!(
            acct,
            "DELETE FROM `b`.`catalog`.`login_attempts` WHERE `principal` LIKE '1234/%'"
        );
    }

    #[test]
    fn forgetting_clears_the_in_memory_rows_of_a_name_or_an_accounts_prefix_only() {
        let l = LocalLoginFailures::default();
        l.record("1234/u1", None, 100.0);
        l.record("1234/u2", None, 100.0);
        l.record("12345/u1", None, 100.0);
        l.forget("1234/u1", false);
        assert_eq!(l.count("principal", "1234/u1", None, 0.0), 0);
        assert_eq!(l.count("principal", "1234/u2", None, 0.0), 1);
        l.forget("1234", true);
        assert_eq!(l.count("principal", "1234/u2", None, 0.0), 0);
        assert_eq!(
            l.count("principal", "12345/u1", None, 0.0),
            1,
            "an account whose id starts with the same digits keeps its failures"
        );
    }
}
