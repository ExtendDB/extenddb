// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Credential secrets in ExtendDB's format (CB-03, secret keys).
//!
//! ExtendDB main encrypts the secret of every access key and AssumeRole session
//! in the store, under a [`SecretKeys`] the server loads at start (the catalog
//! key in the `encryption_key` setting, or the data key of a key ring that a
//! key file opens). The AAD of a row binds the ciphertext to it; with the
//! catalog key it is the access key id, with a ring key the row's fields.
//!
//! This backend used its own format before: access keys bound to
//! `extenddb-access-key|id|account|principal` under a key from the
//! environment. [`bring_secrets_to_main_format`] is what migration 1 does to
//! a catalog of that kind: it re-encrypts every access key under the catalog
//! key and leaves sessions (already bound to the key id) as they are, except
//! where only the previous key opened them. After it, the catalog is in the
//! state every ExtendDB backend starts in, and `extenddb encryption-key
//! switch` can move the key out of the cluster.
//!
//! The row operations at the bottom serve those commands: they move
//! ciphertext by primary key and never see a plaintext.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use extenddb_storage::error::StorageError;
use extenddb_storage::management_store::{OpError, SecretPage, SecretWrite, StoredSecretRow};
use extenddb_storage::secret_keys::{SecretKeys, SecretRow, SecretTable};
use serde_json::Value;

use crate::conn::{CATALOG_SCOPE, CouchbaseConn, escape};

const ACCESS_KEYS: &str = "access_keys";
const SESSIONS: &str = "sessions";

fn collection_of(table: SecretTable) -> &'static str {
    match table {
        SecretTable::AccessKeys => ACCESS_KEYS,
        SecretTable::IamSessions => SESSIONS,
    }
}

/// The field that holds the base64 ciphertext in that table's documents.
fn field_of(table: SecretTable) -> &'static str {
    match table {
        SecretTable::AccessKeys => "secret_enc",
        SecretTable::IamSessions => "secret_b64",
    }
}

/// Whether a query error means only that the collection does not exist yet.
/// Any other "not found" (a missing index, a missing scope, a missing document)
/// is a real failure and must not read as an empty collection.
fn missing_collection(e: &StorageError) -> bool {
    crate::catalog::is_keyspace_not_found(e)
}

async fn ids(conn: &CouchbaseConn, collection: &str) -> Result<Vec<String>, String> {
    match conn
        .rows_consistent(&format!(
            "SELECT RAW META(d).id FROM {} d",
            conn.catalog(collection)
        ))
        .await
    {
        Ok(rows) => Ok(rows
            .iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect()),
        Err(e) if missing_collection(&e) => Ok(Vec::new()),
        Err(e) => Err(format!("list {collection}: {e}")),
    }
}

fn text<'a>(doc: &'a Value, k: &str) -> &'a str {
    doc.get(k).and_then(Value::as_str).unwrap_or_default()
}

/// What the with-secrets path does about the catalog key row, on what it read:
/// `Ok(true)` means go on to [`settle_key_row`] (which never overwrites), `Ok(false)`
/// that the row is settled or must not be written (a finished key ring). A key
/// that came from outside the cluster is written in only with the operator's
/// explicit opt-in, because the catalog-key mode stores it next to the secrets.
fn key_row_gate(
    st: &KeyRowState,
    key: &str,
    allow_insecure: bool,
    previous: Option<&str>,
) -> Result<bool, String> {
    if st.row.is_some() {
        // Same key: nothing to do. Another key: `plan_key_row` refuses, naming
        // fingerprints; the row is never overwritten.
        return Ok(true);
    }
    if st.ring {
        return Ok(false);
    }
    // A legacy `{key: k}` document is replaced by `{value: key}` before any secret
    // is re-encrypted, so a different `k` would be gone if the run stopped there.
    // It is replaced only when the operator still holds `k` (as the previous key).
    if let Some(k) = st.in_cluster.as_deref()
        && k != key
        && previous != Some(k)
    {
        return Err(format!(
            "the catalog holds an in-cluster encryption key (fingerprint {}) that differs \
                 from the key being written (fingerprint {}); replacing it would make the \
                 secrets under it unreadable. Set EXTENDDB_ENCRYPTION_KEY_PREVIOUS to the \
                 in-cluster key, or run with the in-cluster key as EXTENDDB_ENCRYPTION_KEY",
            key_fingerprint(k),
            key_fingerprint(key)
        ));
    }
    if st.in_cluster.as_deref() != Some(key) && !allow_insecure {
        return Err(
            "this catalog's secrets are under a key from the environment \
             (EXTENDDB_ENCRYPTION_KEY). ExtendDB main stores the catalog key in the catalog \
             until `extenddb encryption-key switch --key-file` moves it out. Set \
             EXTENDDB_ALLOW_INSECURE_ENCRYPTION_KEY=1 for this migration, then run `switch`"
                .to_owned(),
        );
    }
    Ok(true)
}

/// Make sure the catalog key row holds `key`: a KV read, then an insert-if-absent
/// (or a replace on the CAS read) through [`settle_key_row`]. A read that fails
/// is an error, never "absent", and an existing different row is never replaced.
async fn ensure_catalog_key_row<S: KeyRowStore>(
    store: &S,
    key: &str,
    allow_insecure: bool,
    previous: Option<&str>,
) -> Result<(), String> {
    let st = store.read().await?;
    if !key_row_gate(&st, key, allow_insecure, previous)? {
        return Ok(());
    }
    settle_key_row(store, Some(key), || {
        Err("no catalog key to write".to_owned())
    })
    .await
    .map(|_| ())
}

/// A new catalog id: a random (version 4) UUID in its text form, as the other
/// backends' migration 6 writes.
fn new_catalog_id() -> String {
    let mut b = [0u8; 16];
    getrandom::getrandom(&mut b).expect("OS randomness unavailable");
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h: String = b.iter().map(|x| format!("{x:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &h[0..8],
        &h[8..12],
        &h[12..16],
        &h[16..20],
        &h[20..32]
    )
}

/// Write the `catalog_id` setting when the catalog has none. The key commands
/// bind a key ring to it (it is part of each wrapped key's AAD), so it is
/// written once and never replaced: the insert fails on an existing row, which
/// makes two racing writers agree on the first. ExtendDB's migration 6 writes
/// the row on the other backends; here that migration is `NotApplicable`
/// (this backend keeps no backup catalog), so `init`, migration 1 and the key
/// commands' locked stores write it instead. Returns whether this call wrote it.
pub(crate) async fn ensure_catalog_id(conn: &CouchbaseConn) -> Result<bool, String> {
    let ks = conn.catalog("settings");
    if conn
        .get(&ks, "catalog_id")
        .await
        .map_err(|e| format!("read the catalog_id setting: {e}"))?
        .is_some()
    {
        return Ok(false);
    }
    conn.insert_new(
        &ks,
        "catalog_id",
        &serde_json::json!({ "value": new_catalog_id() }),
    )
    .await
    .map_err(|e| format!("write the catalog_id setting: {e}"))
}

/// What a catalog without stored secrets needs for its catalog key row.
#[derive(PartialEq, Eq)]
pub(crate) enum KeyRowPlan {
    /// The row is there (or a finished key ring replaces it): leave it alone.
    Keep,
    /// Write this key as the row.
    Write(String),
    /// No key was ever configured: there is nothing to preserve, so write a new one.
    Generate,
}

/// Prints fingerprints, never a key: a `{:?}` or an `unwrap()` on a result that
/// holds a plan must not put the key into a log.
impl std::fmt::Debug for KeyRowPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KeyRowPlan::Keep => f.write_str("Keep"),
            KeyRowPlan::Write(k) => write!(f, "Write(<key {}>)", key_fingerprint(k)),
            KeyRowPlan::Generate => f.write_str("Generate"),
        }
    }
}

/// The first eight hex characters of the SHA-256 of a key: enough to tell two
/// keys apart in a message, too little to help anyone find one.
fn key_fingerprint(key: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(key.as_bytes())
        .iter()
        .take(4)
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// The decision of [`ensure_key_row_without_secrets`], on what it read:
/// `row` is the catalog key row's value, `ring` whether `encryption_key_ring`
/// exists, `configured` the key from the environment (`EXTENDDB_ENCRYPTION_KEY`
/// or its file), `in_cluster` a key an earlier release kept in the catalog
/// (`encryption_key.key`). A key configured in the environment is adopted as
/// the row (with or without `EXTENDDB_ALLOW_INSECURE_ENCRYPTION_KEY`): the
/// operator already chose it, and no stored secret depends on another key. A row
/// that differs from the configured key is an error that names only the keys'
/// fingerprints.
fn plan_key_row(
    row: Option<&str>,
    ring: bool,
    configured: Option<&str>,
    in_cluster: Option<&str>,
) -> Result<KeyRowPlan, String> {
    if let Some(held) = row {
        return match configured {
            Some(c) if c != held => Err(format!(
                "the catalog's encryption key (settings.encryption_key, fingerprint {}) differs \
                 from the configured EXTENDDB_ENCRYPTION_KEY (fingerprint {}); it is not \
                 overwritten. Use `extenddb encryption-key switch` to change the key",
                key_fingerprint(held),
                key_fingerprint(c)
            )),
            _ => Ok(KeyRowPlan::Keep),
        };
    }
    // A catalog that `encryption-key switch` finished has no catalog key row on
    // purpose: one beside the ring makes `serve` refuse the catalog.
    if ring {
        return Ok(KeyRowPlan::Keep);
    }
    // The configured key is adopted; else the earlier release's in-cluster key;
    // else there is nothing to preserve.
    Ok(match (configured, in_cluster) {
        (Some(c), _) => KeyRowPlan::Write(c.to_owned()),
        (None, Some(k)) => KeyRowPlan::Write(k.to_owned()),
        _ => KeyRowPlan::Generate,
    })
}

/// What one KV read of the settings rows found.
#[derive(Default)]
pub(crate) struct KeyRowState {
    /// `encryption_key.value`, the catalog key row.
    row: Option<String>,
    /// `encryption_key.key`, a key an earlier release kept in the catalog.
    in_cluster: Option<String>,
    /// Whether `encryption_key_ring` exists.
    ring: bool,
    /// CAS of an `encryption_key` document that exists without a `value`
    /// (an earlier release's in-cluster form); `None` when no document exists.
    cas: Option<u64>,
}

impl std::fmt::Debug for KeyRowState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let fp = |k: &Option<String>| k.as_deref().map(key_fingerprint);
        f.debug_struct("KeyRowState")
            .field("row", &fp(&self.row))
            .field("in_cluster", &fp(&self.in_cluster))
            .field("ring", &self.ring)
            .field("cas", &self.cas)
            .finish()
    }
}

/// The reads and the one conditional write of the key row. A read error is an
/// error, never "absent"; the write never overwrites.
pub(crate) trait KeyRowStore {
    async fn read(&self) -> Result<KeyRowState, String>;
    /// Insert the row if no `encryption_key` document exists (`cas` is `None`),
    /// else replace the document only if it still carries `cas`. `Ok(false)`
    /// means another writer got there first.
    async fn write(&self, key: &str, cas: Option<u64>) -> Result<bool, String>;
}

impl KeyRowStore for CouchbaseConn {
    async fn read(&self) -> Result<KeyRowState, String> {
        // KV gets, not queries: an outage of the index or query node must be an
        // error here, not an empty result that reads as "no row".
        let held = self
            .kv_get_cas(CATALOG_SCOPE, "settings", "encryption_key")
            .await
            .map_err(|e| format!("read the encryption_key setting: {e}"))?;
        let ring = self
            .kv_get(CATALOG_SCOPE, "settings", "encryption_key_ring")
            .await
            .map_err(|e| format!("read the encryption_key_ring setting: {e}"))?
            .is_some();
        let doc = held.as_ref().map(|(d, _)| d);
        let row = doc
            .and_then(|d| d.get("value"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        let in_cluster = doc
            .and_then(|d| d.get("key"))
            .and_then(Value::as_str)
            .and_then(crate::conn::normalize_encryption_key);
        let cas = match (&row, &held) {
            (None, Some((_, cas))) => Some(*cas),
            _ => None,
        };
        Ok(KeyRowState {
            row,
            in_cluster,
            ring,
            cas,
        })
    }

    async fn write(&self, key: &str, cas: Option<u64>) -> Result<bool, String> {
        let doc = serde_json::json!({ "value": key });
        crate::conn::write_key_row_retrying("write the encryption_key setting", || async {
            match cas {
                None => {
                    self.kv_insert(CATALOG_SCOPE, "settings", "encryption_key", &doc)
                        .await
                }
                Some(cas) => {
                    self.kv_replace_cas(CATALOG_SCOPE, "settings", "encryption_key", &doc, cas)
                        .await
                }
            }
        })
        .await
    }
}

/// `msg` with every occurrence of `key` replaced by its fingerprint: the plain
/// text, the JSON-escaped text, and the key's hex and base64 / base64url forms
/// (of its text, and of its bytes when it is itself base64 or hex).
pub(crate) fn redact_key(msg: &str, key: &str) -> String {
    if key.is_empty() {
        return msg.to_owned();
    }
    let fp = format!("<key {}>", key_fingerprint(key));
    let mut forms: Vec<String> = vec![key.to_owned()];
    let escaped = serde_json::to_string(key).unwrap_or_default();
    forms.push(escaped.trim_matches('"').to_owned());
    let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
    let mut blobs: Vec<Vec<u8>> = vec![key.as_bytes().to_vec()];
    for engine in [&B64, &base64::engine::general_purpose::URL_SAFE_NO_PAD] {
        if let Ok(raw) = engine.decode(key.trim_end_matches('=')) {
            blobs.push(raw);
        }
    }
    for blob in &blobs {
        forms.push(hex(blob));
        forms.push(hex(blob).to_uppercase());
        forms.push(B64.encode(blob));
        forms.push(base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(blob));
        forms.push(base64::engine::general_purpose::URL_SAFE.encode(blob));
    }
    // Longest first, so a form that contains another is cut whole.
    forms.sort_by_key(|f| std::cmp::Reverse(f.len()));
    forms.dedup();
    let mut out = msg.to_owned();
    for f in forms.iter().filter(|f| f.len() >= 8) {
        out = out.replace(f.as_str(), &fp);
    }
    out
}

/// How many times a lost write race is re-read and re-planned.
const KEY_ROW_ATTEMPTS: usize = 3;

/// Read, plan, and write the key row without ever overwriting one. A lost race
/// re-reads and re-plans: the winner's row is then `Keep` (same key) or an error
/// naming fingerprints (another key). Returns the key and plan this call wrote,
/// or `None` when it wrote nothing.
pub(crate) async fn settle_key_row<S: KeyRowStore>(
    store: &S,
    configured: Option<&str>,
    generate: impl Fn() -> Result<String, String>,
) -> Result<Option<(String, KeyRowPlan)>, String> {
    for _ in 0..KEY_ROW_ATTEMPTS {
        let st = store.read().await?;
        let plan = plan_key_row(
            st.row.as_deref(),
            st.ring,
            configured,
            st.in_cluster.as_deref(),
        )?;
        let key = match &plan {
            KeyRowPlan::Keep => return Ok(None),
            KeyRowPlan::Write(k) => k.clone(),
            KeyRowPlan::Generate => generate()?,
        };
        // The error of a write never carries the key: whatever the store put in
        // it, the key is cut out before it can reach migrate output or a log.
        let wrote = store
            .write(&key, st.cas)
            .await
            .map_err(|e| redact_key(&e, &key))?;
        if wrote {
            return Ok(Some((key, plan)));
        }
    }
    Err(
        "the encryption_key setting kept changing while migration 1 wrote it; run migrate again"
            .to_owned(),
    )
}

/// Migration 1 on a catalog with no access keys and no sessions: it still gets
/// the catalog key row that ExtendDB main's `serve` loads, as `init` writes it
/// ([`plan_key_row`]). Returns a note when it wrote the row.
async fn ensure_key_row_without_secrets(conn: &CouchbaseConn) -> Result<Vec<String>, String> {
    let configured = crate::conn::external_encryption_key()?;
    let wrote = settle_key_row(conn, configured.as_deref(), || {
        extenddb_storage::bootstrapper::helpers::generate_encryption_key()
    })
    .await?;
    let Some((key, plan)) = wrote else {
        return Ok(Vec::new());
    };
    match plan {
        KeyRowPlan::Generate => tracing::warn!(
            "generated the credential-encryption key and stored it in the catalog \
             (catalog.settings.encryption_key); run `extenddb encryption-key switch \
             --key-file <file>` to move it out"
        ),
        _ if Some(key.as_str()) == configured.as_deref() => tracing::warn!(
            "adopted the EXTENDDB_ENCRYPTION_KEY from the environment as the catalog \
             key (catalog.settings.encryption_key, fingerprint {}); run `extenddb \
             encryption-key switch --key-file <file>` to move it out of the catalog",
            key_fingerprint(&key)
        ),
        _ => {}
    }
    Ok(vec!["wrote settings.encryption_key".to_owned()])
}

/// Where the key of a catalog that holds secrets comes from.
#[derive(PartialEq, Eq)]
enum KeySource {
    /// The catalog key row (ExtendDB's format): use it as it is.
    Row(String),
    /// A finished key ring and no row: already in main format, nothing to do.
    Ring,
    /// Neither: the earlier release's key (environment, or in-cluster with opt-in).
    Legacy,
}

impl std::fmt::Debug for KeySource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            KeySource::Row(k) => write!(f, "Row(<key {}>)", key_fingerprint(k)),
            KeySource::Ring => f.write_str("Ring"),
            KeySource::Legacy => f.write_str("Legacy"),
        }
    }
}

/// The decision of `bring_secrets_to_main_format` on what one KV read found. A row
/// wins over a ring (`serve` refuses both, the row is what the secrets are under).
fn key_source(st: &KeyRowState) -> KeySource {
    match (&st.row, st.ring) {
        (Some(k), _) => KeySource::Row(k.clone()),
        (None, true) => KeySource::Ring,
        (None, false) => KeySource::Legacy,
    }
}

/// Migration 1's step on a catalog of an earlier release. Convergent: a row
/// already in the new format is left alone, and a catalog without secrets only
/// gets its catalog key row.
pub(crate) async fn bring_secrets_to_main_format(
    conn: &CouchbaseConn,
) -> Result<Vec<String>, String> {
    let (access_keys, sessions) = (ids(conn, ACCESS_KEYS).await?, ids(conn, SESSIONS).await?);
    if access_keys.is_empty() && sessions.is_empty() {
        // Nothing to re-encrypt, but `serve` still needs the key row.
        return ensure_key_row_without_secrets(conn).await;
    }
    // A catalog already in ExtendDB's format holds its key in `encryption_key`
    // (`value`); use it as it is. Otherwise the key is the one the earlier release
    // used (the environment, or the in-cluster key with the operator's opt-in).
    // (KV read: a missed read through the query service must not send a catalog
    // that has a key row down the legacy-key path.)
    let st = KeyRowStore::read(conn).await?;
    let (current, previous) = match key_source(&st) {
        KeySource::Row(key) => (key, crate::conn::previous_encryption_key()?),
        // A catalog `encryption-key switch` finished keeps its key in a ring and
        // is already in ExtendDB's format: there is no legacy key to fall back
        // to, and no catalog key row to write beside the ring. Say so: rows an
        // old node wrote after the switch are not re-examined here.
        KeySource::Ring => {
            return Ok(vec![format!(
                "the catalog's secrets are under a key ring (encryption-key switch is \
                 finished): {} access key(s) and {} session(s) were not re-examined",
                access_keys.len(),
                sessions.len()
            )]);
        }
        KeySource::Legacy => crate::conn::fetch_encryption_keys(conn).await?,
    };
    ensure_catalog_key_row(
        conn,
        &current,
        crate::conn::allow_insecure_encryption_key(),
        previous.as_deref(),
    )
    .await?;
    let keys = SecretKeys::catalog_key(&current)?;
    let (mut converted, mut kept, mut unreadable) = (0usize, 0usize, 0usize);
    // Access keys that lost every one of five CAS races (CB-70).
    let mut unsettled: Vec<String> = Vec::new();

    for id in &access_keys {
        // Set on every way out of the loop but the last: five lost CAS races.
        let mut settled = false;
        for _ in 0..5 {
            let Some((mut doc, cas)) = conn
                .kv_get_cas(CATALOG_SCOPE, ACCESS_KEYS, id)
                .await
                .map_err(|e| e.to_string())?
            else {
                settled = true;
                break;
            };
            let (account, principal) = (text(&doc, "account_id"), text(&doc, "principal_name"));
            let row = SecretRow::access_key(id, account, principal);
            let sealed = doc
                .get("secret_enc")
                .and_then(Value::as_str)
                .and_then(|b| B64.decode(b).ok());
            let secret = match &sealed {
                Some(bytes) if keys.decrypt(&row, bytes).is_ok() => {
                    kept += 1;
                    settled = true;
                    break;
                }
                Some(bytes) => crate::conn::open_access_key_secret(
                    bytes,
                    &current,
                    previous.as_deref(),
                    id,
                    account,
                    principal,
                    true,
                )
                .map(|o| o.secret)
                .ok(),
                None => doc
                    .get("secret_key")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned),
            };
            let Some(secret) = secret else {
                unreadable += 1;
                settled = true;
                break;
            };
            let fresh = keys.encrypt(&row, &secret)?;
            fault_point!("migration_before_key_replace");
            doc["secret_enc"] = Value::String(B64.encode(fresh));
            doc.as_object_mut().map(|o| o.remove("secret_key"));
            if conn
                .kv_replace_cas(CATALOG_SCOPE, ACCESS_KEYS, id, &doc, cas)
                .await
                .map_err(|e| e.to_string())?
            {
                converted += 1;
                settled = true;
                break;
            }
        }
        if !settled {
            // The key changed under every attempt: neither converted nor
            // confirmed. It must not be dropped from the counts, and the
            // migration must not record itself done (see `settle_report`).
            tracing::warn!(
                "access key {} changed under five attempts to re-encrypt it and was left as it is",
                crate::credentials::key_prefix(id)
            );
            unsettled.push(crate::credentials::key_prefix(id).to_owned());
        }
    }

    for id in &sessions {
        let Some(doc) = conn
            .kv_get(CATALOG_SCOPE, SESSIONS, id)
            .await
            .map_err(|e| e.to_string())?
        else {
            continue;
        };
        let Some(bytes) = doc
            .get("secret_b64")
            .and_then(Value::as_str)
            .and_then(|b| B64.decode(b).ok())
        else {
            unreadable += 1;
            continue;
        };
        match crate::conn::open_with_keys(&bytes, id, &current, previous.as_deref()) {
            Ok((_, false)) => kept += 1,
            Ok((secret, true)) => {
                let row = SecretRow::session(
                    id,
                    text(&doc, "account_id"),
                    text(&doc, "role_name"),
                    text(&doc, "session_name"),
                    doc.get("expires_at").and_then(Value::as_f64).unwrap_or(0.0) as i64,
                );
                let fresh = keys.encrypt(&row, &secret)?;
                conn.exec(&format!(
                    "UPDATE {} d USE KEYS '{}' SET d.secret_b64 = '{}'",
                    conn.catalog(SESSIONS),
                    escape(id),
                    B64.encode(fresh)
                ))
                .await
                .map_err(|e| e.to_string())?;
                converted += 1;
            }
            Err(_) => unreadable += 1,
        }
    }

    if unreadable > 0 {
        tracing::warn!(
            "{unreadable} credential secret(s) open under no known key and were left as they are"
        );
    }
    settle_report(converted, kept, unreadable, &unsettled)
}

/// Migration 1's result from its counts. An access key that lost five
/// compare-and-set races is neither converted nor confirmed, so the migration
/// fails: the runner records migration 1 only when the body succeeds, so the
/// rerun this message asks for does retry the key (CB-70). A secret that opens
/// under no known key (`unreadable`) is reported, not an error: a rerun cannot
/// change it.
fn settle_report(
    converted: usize,
    kept: usize,
    unreadable: usize,
    unsettled: &[String],
) -> Result<Vec<String>, String> {
    if !unsettled.is_empty() {
        return Err(format!(
            "{} access key(s) ({}) were changed by another writer during every one of five \
             attempts to re-encrypt them and were left as they are; migration 1 is not recorded \
             as done. Rerun `extenddb migrate --yes` (the keys already converted are skipped). \
             So far: {converted} re-encrypted, {kept} already in the catalog-key format, \
             {unreadable} unreadable",
            unsettled.len(),
            unsettled.join(", ")
        ));
    }
    Ok(vec![format!(
        "credential secrets: {converted} re-encrypted under the catalog key, {kept} already in \
         that format, {unreadable} unreadable"
    )])
}

// ---- the row operations of the encryption-key commands --------------------

/// The cursor after a page: the last key the query returned (not the last row
/// that decoded), when the page was full.
fn next_cursor(last_key: Option<&str>, returned: usize, page_size: usize) -> Option<String> {
    if returned >= page_size.max(1) {
        last_key.map(str::to_owned)
    } else {
        None
    }
}

/// One page of a table's rows, in primary key order.
pub(crate) async fn read_secret_page(
    conn: &CouchbaseConn,
    table: SecretTable,
    page: Option<&str>,
    page_size: usize,
) -> Result<SecretPage, OpError> {
    let after = page.map_or_else(String::new, |p| format!("AND META(d).id > '{}'", escape(p)));
    let rows = match conn
        .rows_consistent(&format!(
            "SELECT META(d).id AS _k, d.* FROM {} d WHERE {} IS NOT MISSING {after} \
             ORDER BY META(d).id LIMIT {}",
            conn.catalog(collection_of(table)),
            format_args!("d.`{}`", field_of(table)),
            page_size.max(1)
        ))
        .await
    {
        Ok(rows) => rows,
        Err(e) if missing_collection(&e) => Vec::new(),
        Err(e) => return Err(OpError::Internal(crate::conn::untagged(&e))),
    };
    let mut out = Vec::with_capacity(rows.len());
    for d in &rows {
        let key = text(d, "_k").to_owned();
        let Some(sealed) = d
            .get(field_of(table))
            .and_then(Value::as_str)
            .and_then(|b| B64.decode(b).ok())
        else {
            continue;
        };
        out.push(StoredSecretRow {
            table,
            access_key_id: key.clone(),
            account_id: text(d, "account_id").to_owned(),
            principal_name: match table {
                SecretTable::AccessKeys => text(d, "principal_name"),
                SecretTable::IamSessions => text(d, "role_name"),
            }
            .to_owned(),
            session_name: (table == SecretTable::IamSessions)
                .then(|| text(d, "session_name").to_owned()),
            expires_at: (table == SecretTable::IamSessions)
                .then(|| d.get("expires_at").and_then(Value::as_f64).unwrap_or(0.0) as i64),
            created_at: d
                .get("created_at")
                .and_then(Value::as_f64)
                .and_then(|s| time::OffsetDateTime::from_unix_timestamp(s as i64).ok()),
            secret_key_encrypted: sealed,
            write_timestamp: None,
            key,
        });
    }
    let next = next_cursor(rows.last().map(|d| text(d, "_k")), rows.len(), page_size);
    Ok(SecretPage { rows: out, next })
}

/// Write each ciphertext into the row with that key; a row that is gone stays
/// gone.
pub(crate) async fn write_secrets(
    conn: &CouchbaseConn,
    table: SecretTable,
    rows: &[SecretWrite],
) -> Result<(), OpError> {
    for r in rows {
        conn.exec(&format!(
            "UPDATE {} d USE KEYS '{}' SET d.`{}` = '{}'",
            conn.catalog(collection_of(table)),
            escape(&r.key),
            field_of(table),
            B64.encode(&r.secret_key_encrypted)
        ))
        .await
        .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))?;
    }
    Ok(())
}

/// Delete the rows with these keys; a row that is gone is not an error.
pub(crate) async fn delete_secrets(
    conn: &CouchbaseConn,
    table: SecretTable,
    keys: &[String],
) -> Result<(), OpError> {
    if keys.is_empty() {
        return Ok(());
    }
    let list: Vec<String> = keys.iter().map(|k| format!("'{}'", escape(k))).collect();
    conn.exec_durable(&format!(
        "DELETE FROM {} d USE KEYS [{}]",
        conn.catalog(collection_of(table)),
        list.join(", ")
    ))
    .await
    .map_err(|e| OpError::Internal(crate::conn::untagged(&e)))
}

#[cfg(test)]
mod missing_collection_tests {
    use super::missing_collection;
    use couchbase::error::ErrorKind;
    use extenddb_storage::error::StorageError;

    fn query_err(kind: ErrorKind, display: &str) -> StorageError {
        StorageError::Internal(crate::conn::tag_query_error(&kind, display))
    }

    #[test]
    fn only_a_missing_keyspace_reads_as_a_missing_collection() {
        let missing = query_err(
            ErrorKind::CollectionNotFound,
            r#"collection not found: {"extended_context":{"statement":"SELECT 1","code":12003,"message":"Keyspace not found in CB datastore: default:b.c","descs":[]}}"#,
        );
        assert!(missing_collection(&missing));
        // These contain "not found" but are real failures.
        assert!(!missing_collection(&query_err(
            ErrorKind::ScopeNotFound,
            r#"scope not found: {"extended_context":{"code":12021,"message":"Scope not found in CB datastore: default:b._catalog","descs":[]}}"#,
        )));
        assert!(!missing_collection(&query_err(
            ErrorKind::IndexNotFound,
            r#"index not found: {"extended_context":{"code":12004,"descs":[]}}"#,
        )));
        assert!(!missing_collection(&StorageError::Internal(
            "document not found".into()
        )));
    }

    /// A key or name containing "12003" or "keyspace not found" is echoed in the
    /// query error's statement; that must not read as an empty collection.
    #[test]
    fn a_12003_in_the_echoed_statement_is_not_a_missing_collection() {
        let e = query_err(
            ErrorKind::IndexFailure,
            r#"index failure: {"extended_context":{"statement":"SELECT RAW d FROM `b`.`c`.`k` d WHERE d.x = '12003 keyspace not found'","code":12016,"message":"GSI error 12003","descs":[]}}"#,
        );
        assert!(!missing_collection(&e));
    }
}

#[cfg(test)]
mod key_row_tests {
    use super::*;
    use crate::conn::{KeyWriteError, classify_key_write_error};

    const A: &str = "QUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUFBQUE=";
    const B: &str = "QkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkJCQkI=";

    #[test]
    fn absent_row_adopts_the_configured_key() {
        assert_eq!(
            plan_key_row(None, false, Some(A), None),
            Ok(KeyRowPlan::Write(A.into()))
        );
        // It wins over a key an earlier release kept in the catalog.
        assert_eq!(
            plan_key_row(None, false, Some(A), Some(B)),
            Ok(KeyRowPlan::Write(A.into()))
        );
    }

    #[test]
    fn absent_row_writes_the_in_cluster_key_of_the_earlier_release() {
        assert_eq!(
            plan_key_row(None, false, None, Some(B)),
            Ok(KeyRowPlan::Write(B.into()))
        );
    }

    #[test]
    fn absent_row_without_any_key_generates_one() {
        assert_eq!(
            plan_key_row(None, false, None, None),
            Ok(KeyRowPlan::Generate)
        );
    }

    #[test]
    fn present_row_with_the_same_or_no_configured_key_is_left_alone() {
        assert_eq!(
            plan_key_row(Some(A), false, Some(A), None),
            Ok(KeyRowPlan::Keep)
        );
        assert_eq!(
            plan_key_row(Some(A), false, None, None),
            Ok(KeyRowPlan::Keep)
        );
    }

    #[test]
    fn a_lost_race_retry_finds_the_adopted_row_and_keeps_it() {
        // First attempt: no row, adopt A. A concurrent or repeated run then
        // reads the row it wrote: the same input is now `Keep`.
        assert_eq!(
            plan_key_row(None, false, Some(A), None),
            Ok(KeyRowPlan::Write(A.into()))
        );
        assert_eq!(
            plan_key_row(Some(A), false, Some(A), None),
            Ok(KeyRowPlan::Keep)
        );
        // If the winner wrote another key, the retry refuses rather than overwrite.
        assert!(plan_key_row(Some(B), false, Some(A), None).is_err());
    }

    #[test]
    fn present_row_that_differs_is_an_error_naming_fingerprints_only() {
        let e = plan_key_row(Some(A), false, Some(B), None).unwrap_err();
        assert!(e.contains(&key_fingerprint(A)) && e.contains(&key_fingerprint(B)));
        assert!(!e.contains(A) && !e.contains(B));
        assert_eq!(key_fingerprint(A).len(), 8);
    }

    use std::cell::{Cell, RefCell};

    /// A store that replays reads and records writes.
    struct Fake {
        reads: RefCell<Vec<Result<KeyRowState, String>>>,
        /// What each write returns, in order.
        writes: RefCell<Vec<bool>>,
        written: RefCell<Vec<String>>,
        read_count: Cell<usize>,
    }

    impl Fake {
        fn new(reads: Vec<Result<KeyRowState, String>>, writes: Vec<bool>) -> Self {
            Fake {
                reads: RefCell::new(reads),
                writes: RefCell::new(writes),
                written: RefCell::new(Vec::new()),
                read_count: Cell::new(0),
            }
        }
    }

    impl KeyRowStore for Fake {
        async fn read(&self) -> Result<KeyRowState, String> {
            self.read_count.set(self.read_count.get() + 1);
            self.reads.borrow_mut().remove(0)
        }
        async fn write(&self, key: &str, _cas: Option<u64>) -> Result<bool, String> {
            self.written.borrow_mut().push(key.to_owned());
            Ok(self.writes.borrow_mut().remove(0))
        }
    }

    fn absent() -> Result<KeyRowState, String> {
        Ok(KeyRowState::default())
    }

    fn held(k: &str) -> Result<KeyRowState, String> {
        Ok(KeyRowState {
            row: Some(k.to_owned()),
            ..Default::default()
        })
    }

    fn generated() -> Result<String, String> {
        Ok(B.to_owned())
    }

    fn block_on<T>(f: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(f)
    }

    #[test]
    fn a_read_error_is_an_error_and_nothing_is_written() {
        let f = Fake::new(vec![Err("query node down".into())], vec![]);
        let e = block_on(settle_key_row(&f, Some(A), generated)).unwrap_err();
        assert!(e.contains("query node down"));
        assert!(f.written.borrow().is_empty());
    }

    #[test]
    fn an_absent_row_is_inserted_once() {
        let f = Fake::new(vec![absent()], vec![true]);
        let r = block_on(settle_key_row(&f, Some(A), generated)).unwrap();
        assert_eq!(r, Some((A.to_owned(), KeyRowPlan::Write(A.into()))));
        assert_eq!(*f.written.borrow(), vec![A.to_owned()]);
    }

    #[test]
    fn a_lost_race_with_the_same_key_keeps_the_winners_row() {
        let f = Fake::new(vec![absent(), held(A)], vec![false]);
        assert_eq!(block_on(settle_key_row(&f, Some(A), generated)), Ok(None));
        assert_eq!(f.written.borrow().len(), 1, "no second write");
        assert_eq!(f.read_count.get(), 2);
    }

    #[test]
    fn a_lost_race_with_another_key_is_an_error_naming_fingerprints() {
        let f = Fake::new(vec![absent(), held(B)], vec![false]);
        let e = block_on(settle_key_row(&f, Some(A), generated)).unwrap_err();
        assert!(e.contains(&key_fingerprint(A)) && e.contains(&key_fingerprint(B)));
        assert!(!e.contains(A) && !e.contains(B));
        assert_eq!(f.written.borrow().len(), 1, "the winner is not overwritten");
    }

    #[test]
    fn a_read_error_while_replanning_a_lost_race_writes_nothing_more() {
        let f = Fake::new(vec![absent(), Err("timeout".into())], vec![false]);
        assert!(block_on(settle_key_row(&f, Some(A), generated)).is_err());
        assert_eq!(f.written.borrow().len(), 1);
    }

    /// A store whose write fails with a message that quotes the key, as a SQL++
    /// error echoing the statement would.
    struct EchoingWrite(KeyRowState);

    impl KeyRowStore for EchoingWrite {
        async fn read(&self) -> Result<KeyRowState, String> {
            Ok(KeyRowState {
                row: self.0.row.clone(),
                in_cluster: self.0.in_cluster.clone(),
                ring: self.0.ring,
                cas: self.0.cas,
            })
        }
        async fn write(&self, key: &str, _cas: Option<u64>) -> Result<bool, String> {
            Err(format!(
                "syntax error near UPSERT INTO x (KEY, VALUE) VALUES ('encryption_key', \
                 {{\"value\":\"{key}\"}}) and again {key}"
            ))
        }
    }

    #[test]
    fn km2_an_error_from_the_write_never_contains_the_key() {
        let f = EchoingWrite(KeyRowState::default());
        let e = block_on(settle_key_row(&f, Some(A), generated)).unwrap_err();
        assert!(!e.contains(A), "{e}");
        assert!(e.contains(&key_fingerprint(A)), "{e}");
        let e = block_on(ensure_catalog_key_row(&f, A, true, None)).unwrap_err();
        assert!(!e.contains(A), "{e}");
        // A generated key is cut out the same way.
        let e = block_on(settle_key_row(&f, None, generated)).unwrap_err();
        assert!(!e.contains(B), "{e}");
    }

    #[test]
    fn redact_key_cuts_the_json_escaped_form_too() {
        let k = "ab\"c/d-extra-material";
        let msg = format!("x {k} y {}", serde_json::to_string(k).unwrap());
        assert!(!redact_key(&msg, k).contains("extra-material"));
        assert_eq!(redact_key("no key here", ""), "no key here");
    }

    fn row_of(k: &str) -> KeyRowState {
        KeyRowState {
            row: Some(k.to_owned()),
            ..Default::default()
        }
    }

    #[test]
    fn b354b_a_different_existing_row_is_never_overwritten() {
        let f = Fake::new(vec![Ok(row_of(B)), Ok(row_of(B))], vec![]);
        let e = block_on(ensure_catalog_key_row(&f, A, true, None)).unwrap_err();
        assert!(e.contains(&key_fingerprint(A)) && e.contains(&key_fingerprint(B)));
        assert!(!e.contains(A) && !e.contains(B));
        assert!(f.written.borrow().is_empty(), "no write over another key");
    }

    #[test]
    fn b354b_the_same_row_is_left_alone_and_a_read_error_writes_nothing() {
        let f = Fake::new(vec![Ok(row_of(A)), Ok(row_of(A))], vec![]);
        block_on(ensure_catalog_key_row(&f, A, false, None)).unwrap();
        assert!(f.written.borrow().is_empty());
        let f = Fake::new(vec![Err("index node down".into())], vec![]);
        assert!(block_on(ensure_catalog_key_row(&f, A, true, None)).is_err());
        assert!(f.written.borrow().is_empty());
    }

    #[test]
    fn b354b_an_absent_row_is_written_by_the_conditional_write_with_the_cas() {
        let f = Fake::new(vec![absent(), absent()], vec![true]);
        block_on(ensure_catalog_key_row(&f, A, true, None)).unwrap();
        assert_eq!(*f.written.borrow(), vec![A.to_owned()]);
        // Two runners: the loser re-reads and finds the winner's same key.
        let f = Fake::new(vec![absent(), absent(), Ok(row_of(A))], vec![false]);
        block_on(ensure_catalog_key_row(&f, A, true, None)).unwrap();
        assert_eq!(f.written.borrow().len(), 1);
    }

    #[test]
    fn b3_a_finished_ring_gets_no_row_on_the_with_secrets_path() {
        let ring = || {
            Ok(KeyRowState {
                ring: true,
                ..Default::default()
            })
        };
        let f = Fake::new(vec![ring(), ring()], vec![]);
        block_on(ensure_catalog_key_row(&f, A, true, None)).unwrap();
        assert!(f.written.borrow().is_empty());
    }

    #[test]
    fn redact_key_cuts_hex_and_base64_forms_of_the_key() {
        let raw = B64.decode(A).unwrap();
        let hex: String = raw.iter().map(|x| format!("{x:02x}")).collect();
        let url = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&raw);
        let text_hex: String = A.bytes().map(|x| format!("{x:02x}")).collect();
        let text_b64 = B64.encode(A);
        for form in [
            A,
            hex.as_str(),
            url.as_str(),
            text_hex.as_str(),
            text_b64.as_str(),
        ] {
            let out = redact_key(&format!("failed near {form} here"), A);
            assert!(!out.contains(form), "{form} left in {out}");
            assert!(out.contains(&key_fingerprint(A)));
        }
    }

    #[test]
    fn debug_of_a_plan_or_state_never_prints_the_key() {
        let p = format!("{:?}", KeyRowPlan::Write(A.to_owned()));
        assert!(!p.contains(A) && p.contains(&key_fingerprint(A)), "{p}");
        let st = KeyRowState {
            row: Some(A.to_owned()),
            in_cluster: Some(B.to_owned()),
            ..Default::default()
        };
        let d = format!("{st:?}");
        assert!(!d.contains(A) && !d.contains(B), "{d}");
        let r = Some(KeyRowPlan::Write(A.to_owned()));
        assert!(!format!("{r:?}").contains(A));
        assert!(!format!("{:?}", KeySource::Row(A.to_owned())).contains(A));
    }

    #[test]
    fn a_different_in_cluster_key_is_replaced_only_when_it_is_the_previous_key() {
        let legacy = || KeyRowState {
            in_cluster: Some(B.to_owned()),
            cas: Some(7),
            ..Default::default()
        };
        // No row, no ring, in-cluster B, environment A, opt-in on, no previous:
        // B would be gone before any secret is re-encrypted.
        let e = key_row_gate(&legacy(), A, true, None).unwrap_err();
        assert!(e.contains(&key_fingerprint(A)) && e.contains(&key_fingerprint(B)));
        assert!(!e.contains(A) && !e.contains(B));
        assert!(key_row_gate(&legacy(), A, true, Some(A)).is_err());
        // With B kept as the previous key a rerun can still open the secrets.
        assert_eq!(key_row_gate(&legacy(), A, true, Some(B)), Ok(true));
        // And the full path writes nothing in the refused case.
        let f = Fake::new(vec![Ok(legacy())], vec![]);
        assert!(block_on(ensure_catalog_key_row(&f, A, true, None)).is_err());
        assert!(f.written.borrow().is_empty());
    }

    #[test]
    fn b3_the_key_source_is_the_row_then_the_ring_then_the_legacy_key() {
        let ring = KeyRowState {
            ring: true,
            ..Default::default()
        };
        assert_eq!(key_source(&ring), KeySource::Ring);
        assert_eq!(key_source(&KeyRowState::default()), KeySource::Legacy);
        assert_eq!(key_source(&row_of(A)), KeySource::Row(A.to_owned()));
        let both = KeyRowState {
            ring: true,
            row: Some(A.to_owned()),
            ..Default::default()
        };
        assert_eq!(key_source(&both), KeySource::Row(A.to_owned()));
    }

    #[test]
    fn the_page_cursor_is_the_last_key_returned_even_when_its_row_is_skipped() {
        assert_eq!(next_cursor(Some("k9"), 3, 3), Some("k9".to_owned()));
        assert_eq!(next_cursor(Some("k2"), 2, 3), None);
        assert_eq!(next_cursor(None, 0, 3), None);
    }

    #[test]
    fn kv_write_errors_are_classified() {
        assert_eq!(
            classify_key_write_error("kv error: collection not found"),
            KeyWriteError::CollectionNotReady
        );
        let d = classify_key_write_error("server error: Durability impossible");
        assert_eq!(d, KeyWriteError::DurabilityUnavailable);
        assert!(d.message("x").contains("EXTENDDB_DURABILITY=none"));
        assert_eq!(classify_key_write_error("timeout"), KeyWriteError::Other);
    }

    #[test]
    fn a_key_from_the_environment_needs_the_opt_in_unless_it_is_the_in_cluster_key() {
        let st = KeyRowState::default();
        assert!(key_row_gate(&st, A, false, None).is_err());
        assert_eq!(key_row_gate(&st, A, true, None), Ok(true));
        let kept = KeyRowState {
            in_cluster: Some(A.to_owned()),
            ..Default::default()
        };
        assert_eq!(key_row_gate(&kept, A, false, None), Ok(true));
        assert!(key_row_gate(&kept, B, false, None).is_err());
    }

    #[test]
    fn a_finished_key_ring_gets_no_row() {
        assert_eq!(
            plan_key_row(None, true, Some(A), None),
            Ok(KeyRowPlan::Keep)
        );
    }
}

#[cfg(test)]
mod catalog_id_tests {
    use super::new_catalog_id;

    #[test]
    fn a_catalog_id_is_a_version_4_uuid_and_differs_each_time() {
        let id = new_catalog_id();
        let parts: Vec<&str> = id.split('-').collect();
        assert_eq!(
            parts.iter().map(|p| p.len()).collect::<Vec<_>>(),
            [8, 4, 4, 4, 12]
        );
        assert!(id.chars().all(|c| c == '-' || c.is_ascii_hexdigit()));
        assert!(parts[2].starts_with('4'), "version nibble in {id}");
        assert!(
            matches!(parts[3].as_bytes()[0], b'8' | b'9' | b'a' | b'b'),
            "variant nibble in {id}"
        );
        assert_ne!(id, new_catalog_id());
    }
}

#[cfg(test)]
mod settle_tests {
    use super::settle_report;

    #[test]
    fn every_key_settled_reports_the_counts() {
        let notes = settle_report(3, 2, 1, &[]).unwrap();
        assert_eq!(notes.len(), 1);
        assert!(notes[0].contains("3 re-encrypted") && notes[0].contains("1 unreadable"));
    }

    #[test]
    fn an_unsettled_key_fails_the_migration_and_names_the_key() {
        // Before CB-70 this returned Ok with counts that left the key out, so
        // the runner recorded migration 1 and a rerun could never retry it.
        let err = settle_report(3, 2, 0, &["AKIA1234".to_owned()]).unwrap_err();
        assert!(err.contains("AKIA1234"), "{err}");
        assert!(err.contains("not recorded"), "{err}");
        assert!(err.contains("migrate --yes"), "{err}");
    }

    #[test]
    fn unreadable_secrets_alone_do_not_fail_the_migration() {
        assert!(settle_report(0, 0, 4, &[]).is_ok());
    }
}
