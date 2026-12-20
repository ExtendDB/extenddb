// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Vector indexes created and deleted by UpdateTable (CB-28).
//!
//! A vector index keeps its vectors in a derived `_xdb._v{slot}` array on each
//! item, and a Couchbase vector index `idx_{tid}_v{slot}` over that field. CreateTable
//! numbers the slots by position. UpdateTable can now delete an index from the middle
//! of the list, so a table that has had a vector index changed records its slots in
//! the catalog row (`XVectorSlots`, name -> slot, with `XVectorNext` the next unused
//! slot). A slot is never reused, so a stale write, a running build and a restored
//! copy can always tell one generation of an index from another. A table without
//! the key is positional, as before.
//!
//! The create follows the GSI path (CB-12): the catalog row lists the index
//! `CREATING` with `Backfilling: false` at once, and a detached task backfills the
//! field after the fence (the catalog freshness window, then the writes in flight on
//! this server), builds the Couchbase index and flips the index `ACTIVE`. A delayed
//! pass of the GSI worker covers the writes of other servers. Search refuses the
//! index until it is `ACTIVE`.

use super::*;

/// Catalog key: `{index name: slot}` of a table whose vector indexes were changed by
/// UpdateTable. Absent: the slot of an index is its position in the list.
pub(super) const VECTOR_SLOTS_KEY: &str = "XVectorSlots";
/// Catalog key: the next slot to give a new index.
const VECTOR_NEXT_KEY: &str = "XVectorNext";
/// Catalog key: `{index name: due epoch seconds}` of the final backfill pass of an
/// index created by UpdateTable, which the GSI worker runs once every server's cached
/// key info is bound to have the index (see [`GSI_RECONCILE_DELAY_SECS`]).
const VECTOR_BACKFILL_KEY: &str = "XVectorBackfill";

/// Settings (`catalog.settings`, as `extenddb settings set` writes them) that hold a
/// new index in a phase or slow its backfill, for tests: zero when unset.
const ALLOCATION_DELAY_SETTING: &str = "vector_allocation_phase_delay_ms";
const BATCH_DELAY_SETTING: &str = "vector_backfill_batch_delay_ms";

/// Items a vector backfill reads and rewrites per page.
const VECTOR_BACKFILL_BATCH: usize = 500;

type SlotRegistry = std::sync::RwLock<std::collections::HashMap<String, SlotMap>>;
type SlotMap = std::collections::HashMap<String, usize>;

/// The slots of the tables this process has read a non-positional catalog row of,
/// by table id. The write path derives `_v{slot}` from a `TableKeyInfo`, which has
/// no room for a slot, so [`CouchbaseEngine::key_info_from_doc`] records the slots
/// here from the same catalog read, and a lookup is by index NAME: a stale key
/// info that still lists a deleted index finds no slot and writes nothing for it.
fn slot_registry() -> &'static SlotRegistry {
    static REG: std::sync::OnceLock<SlotRegistry> = std::sync::OnceLock::new();
    REG.get_or_init(Default::default)
}

/// Record (or forget) the slots a catalog row carries. Called with every catalog row
/// a key info is built from.
pub(super) fn note_vector_slots(raw: &Value) {
    let Some(tid) = raw.get("TableId").and_then(Value::as_str) else {
        return;
    };
    let mut reg = slot_registry().write().unwrap();
    match slot_map(raw) {
        Some(m) => {
            reg.insert(tid.to_string(), m);
        }
        None => {
            reg.remove(tid);
        }
    }
}

fn slot_map(raw: &Value) -> Option<SlotMap> {
    let obj = raw.get(VECTOR_SLOTS_KEY)?.as_object()?;
    Some(
        obj.iter()
            .filter_map(|(k, v)| Some((k.clone(), usize::try_from(v.as_u64()?).ok()?)))
            .collect(),
    )
}

/// The slot of the vector index `name`, which is at `pos` in the key info's list: its
/// recorded slot, or `pos` for a table whose slots are positional. `None`: the table's
/// slots are recorded and this index has none (a deleted index in a stale key info).
pub(super) fn vector_slot_for(tid: &str, name: &str, pos: usize) -> Option<usize> {
    match slot_registry().read().unwrap().get(tid) {
        Some(m) => m.get(name).copied(),
        None => Some(pos),
    }
}

/// The slot of each of `d`'s vector indexes, in order. `raw` is the catalog row.
pub(super) fn vector_slots_of(raw: &Value, d: &TableDescription) -> Vec<usize> {
    let map = slot_map(raw);
    d.vector_indexes
        .iter()
        .flatten()
        .enumerate()
        .map(|(pos, v)| {
            map.as_ref()
                .and_then(|m| m.get(&v.index_name).copied())
                .unwrap_or(pos)
        })
        .collect()
}

/// The `_xdb` field and Couchbase index name of a vector index slot.
pub(super) fn vector_field(slot: usize) -> String {
    format!("_v{slot}")
}

pub(super) fn vector_cb_index(tid: &str, slot: usize) -> String {
    format!("idx_{tid}_v{slot}")
}

/// What an UpdateTable does to the table's vector indexes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum VectorChange {
    Create { name: String, slot: usize },
    Delete { name: String, slot: usize },
}

/// The planned vector change with the slot bookkeeping the catalog row records.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct VectorPlan {
    pub(super) change: VectorChange,
    slots: std::collections::BTreeMap<String, usize>,
    next: usize,
}

impl VectorPlan {
    /// A catalog-row fragment with this plan's slots, for [`note_vector_slots`].
    pub(super) fn slots_row(&self, tid: &str) -> Value {
        let slots: serde_json::Map<String, Value> = self
            .slots
            .iter()
            .map(|(k, v)| (k.clone(), serde_json::json!(v)))
            .collect();
        serde_json::json!({ "TableId": tid, VECTOR_SLOTS_KEY: slots })
    }
}

/// Billing rules of a request that touches vector indexes, checked before anything
/// else changes: a vector index needs PAY_PER_REQUEST, judged on the request's net
/// billing mode for a create, and a switch to PROVISIONED that also carries vector
/// updates has a message of its own (measured, not derived).
pub(super) fn check_vector_billing(
    current: &TableDescription,
    input: &UpdateTableInput,
) -> Result<(), StorageError> {
    let updates = input.vector_index_updates.as_deref().unwrap_or_default();
    if updates.is_empty() {
        return Ok(());
    }
    let has_vectors = current
        .vector_indexes
        .as_ref()
        .is_some_and(|v| !v.is_empty());
    if input.billing_mode == Some(BillingMode::Provisioned) && has_vectors {
        return Err(StorageError::Validation(
            VECTOR_TABLE_REQUIRES_PAY_PER_REQUEST_MODE.into(),
        ));
    }
    if updates.iter().any(|u| u.create.is_some()) {
        let current_billing = current
            .billing_mode_summary
            .as_ref()
            .map(|b| b.billing_mode)
            .unwrap_or(BillingMode::PayPerRequest);
        let net = input.billing_mode.unwrap_or(current_billing);
        if net != BillingMode::PayPerRequest {
            return Err(StorageError::Validation(
                VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST.into(),
            ));
        }
    }
    Ok(())
}

fn scalar_type_name(t: ScalarAttributeType) -> &'static str {
    match t {
        ScalarAttributeType::S => "S",
        ScalarAttributeType::N => "N",
        ScalarAttributeType::B => "B",
    }
}

/// Plan the vector part of an UpdateTable against `desc` (the description after the
/// rest of the request was applied) and apply it to `desc`. `raw` is the catalog row
/// the plan is made on. `Ok(None)`: the request carries no vector update.
///
/// The engine's own validation has refused a malformed index and a second online
/// index action; what is checked here needs the table's state.
pub(super) fn plan_vector_update(
    desc: &mut TableDescription,
    raw: &Value,
    input: &UpdateTableInput,
) -> Result<Option<VectorPlan>, StorageError> {
    let updates = input.vector_index_updates.as_deref().unwrap_or_default();
    if updates.is_empty() {
        return Ok(None);
    }
    let actions: usize = updates
        .iter()
        .map(|u| usize::from(u.create.is_some()) + usize::from(u.delete.is_some()))
        .sum();
    if actions > 1 {
        return Err(StorageError::LimitExceeded(
            "Subscriber limit exceeded: Only 1 online index can be created or deleted \
             simultaneously per table"
                .into(),
        ));
    }
    crate::capabilities::require_vector_support(
        crate::capabilities::capabilities(),
        updates.iter().any(|u| u.create.is_some()),
    )?;
    let existing_slots = vector_slots_of(raw, desc);
    let mut slots: std::collections::BTreeMap<String, usize> = desc
        .vector_indexes
        .iter()
        .flatten()
        .zip(&existing_slots)
        .map(|(v, s)| (v.index_name.clone(), *s))
        .collect();
    let next = raw
        .get(VECTOR_NEXT_KEY)
        .and_then(Value::as_u64)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(0)
        .max(existing_slots.iter().map(|s| s + 1).max().unwrap_or(0))
        .max(slots.len());

    let table = desc.table_name.clone();
    let list = desc.vector_indexes.get_or_insert_with(Vec::new);
    let change = if let Some(create) = updates.iter().find_map(|u| u.create.as_ref()) {
        if list.len() + 1 > MAX_VECTOR_INDEXES_PER_TABLE {
            return Err(StorageError::LimitExceeded(
                VECTOR_INDEX_COUNT_LIMIT_UPDATE.into(),
            ));
        }
        let attr = &create.vector_attribute.attribute_name;
        // The vector attribute cannot be a key attribute: CreateTable reports it as
        // a conflicting definition (the key must be declared there); here the key is
        // not declared again, so the service reports a redefinition of the key.
        if let Some(k) = desc.key_schema.iter().find(|k| &k.attribute_name == attr) {
            let ty = desc
                .attribute_definitions
                .iter()
                .find(|d| &d.attribute_name == attr)
                .map_or("S", |d| scalar_type_name(d.attribute_type));
            let key_type = match k.key_type {
                KeyType::Hash => "HASH",
                KeyType::Range => "RANGE",
            };
            return Err(StorageError::Validation(vector_attribute_redefines_key(
                attr,
                ty,
                key_type,
                create.dimensions,
            )));
        }
        // One attribute holds one vector: a sibling index over it must agree on size.
        if let Some(other) = list.iter().find(|v| {
            &v.vector_attribute.attribute_name == attr && v.dimensions != create.dimensions
        }) {
            return Err(StorageError::Validation(vector_attribute_redefines_vector(
                attr,
                other.dimensions,
                create.dimensions,
            )));
        }
        if let Some(taken) = list.iter().find(|v| v.index_name == create.index_name) {
            return Err(if taken.index_status == IndexStatus::Active {
                StorageError::Validation(format!(
                    "One or more parameter values were invalid: {VECTOR_INDEX_ALREADY_EXISTS}: {}",
                    create.index_name
                ))
            } else {
                StorageError::IndexesInUse(format!(
                    "{VECTOR_INDEX_CREATE_IN_USE_PREFIX}  Table: {table} Index: {}",
                    create.index_name
                ))
            });
        }
        if desc
            .global_secondary_indexes
            .iter()
            .flatten()
            .any(|g| g.index_name == create.index_name)
            || desc
                .local_secondary_indexes
                .iter()
                .flatten()
                .any(|l| l.index_name == create.index_name)
        {
            return Err(StorageError::Validation(format!(
                "One or more parameter values were invalid: {VECTOR_INDEX_ALREADY_EXISTS}: {}",
                create.index_name
            )));
        }
        let slot = next;
        list.push(VectorIndexDescription {
            index_arn: format!("{}/index/{}", desc.table_arn, create.index_name),
            index_name: create.index_name.clone(),
            vector_attribute: create.vector_attribute.clone(),
            dimensions: create.dimensions,
            search_schema: create.search_schema.clone().filter(|s| !s.is_empty()),
            distance_function: create.distance_function,
            // The service reports a new index CREATING with Backfilling false (the
            // resource-allocation phase), then true, then ACTIVE with the member gone.
            index_status: IndexStatus::Creating,
            backfilling: Some(false),
            index_size_bytes: 0,
            item_count: 0,
            projection: create.projection.clone(),
        });
        slots.insert(create.index_name.clone(), slot);
        VectorChange::Create {
            name: create.index_name.clone(),
            slot,
        }
    } else if let Some(del) = updates.iter().find_map(|u| u.delete.as_ref()) {
        let Some(pos) = list.iter().position(|v| v.index_name == del.index_name) else {
            return Err(StorageError::IndexNotFound(del.index_name.clone()));
        };
        // Deleting an index still allocating its resources is refused with advice to
        // retry; once its backfill runs, or it is ACTIVE, the delete is accepted.
        if list[pos].index_status == IndexStatus::Creating && list[pos].backfilling == Some(false) {
            return Err(StorageError::IndexesInUse(
                vector_index_delete_in_allocation_phase(&table, &del.index_name),
            ));
        }
        list.remove(pos);
        let slot = slots.remove(&del.index_name).unwrap_or(pos);
        VectorChange::Delete {
            name: del.index_name.clone(),
            slot,
        }
    } else {
        return Ok(None);
    };
    if list.is_empty() {
        desc.vector_indexes = None;
    }
    let next = match &change {
        VectorChange::Create { slot, .. } => slot + 1,
        VectorChange::Delete { .. } => next,
    };
    // As for a deleted GSI, the definitions only the index used go with it.
    let used = used_attribute_names(desc);
    desc.attribute_definitions
        .retain(|a| used.contains(&a.attribute_name));
    Ok(Some(VectorPlan {
        change,
        slots,
        next,
    }))
}

/// `doc` (an UpdateTable's catalog write) with the slot bookkeeping of `plan`, and the
/// final backfill mark of a created index (cleared for a deleted one).
pub(super) fn with_vector_change(mut doc: Value, plan: Option<&VectorPlan>, due: u64) -> Value {
    let (Some(plan), Some(obj)) = (plan, doc.as_object_mut()) else {
        return doc;
    };
    let slots: serde_json::Map<String, Value> = plan
        .slots
        .iter()
        .map(|(k, v)| (k.clone(), serde_json::json!(v)))
        .collect();
    obj.insert(VECTOR_SLOTS_KEY.into(), Value::Object(slots));
    obj.insert(VECTOR_NEXT_KEY.into(), serde_json::json!(plan.next));
    let mut marks = match obj.remove(VECTOR_BACKFILL_KEY) {
        Some(Value::Object(m)) => m,
        _ => serde_json::Map::new(),
    };
    match &plan.change {
        VectorChange::Create { name, .. } => {
            marks.insert(name.clone(), serde_json::json!(due));
        }
        VectorChange::Delete { name, .. } => {
            marks.remove(name);
        }
    }
    if !marks.is_empty() {
        obj.insert(VECTOR_BACKFILL_KEY.into(), Value::Object(marks));
    }
    doc
}

/// The `[(from, to)]` field renames that give a restored table's items the positional
/// fields its recreated indexes use: `slots` are the source indexes' slots in catalog
/// order. Empty when the slots already are the positions.
pub(super) fn restore_renames(slots: &[usize]) -> Vec<(String, String)> {
    if slots.iter().enumerate().all(|(pos, s)| pos == *s) {
        return Vec::new();
    }
    slots
        .iter()
        .enumerate()
        .map(|(pos, s)| (vector_field(*s), vector_field(pos)))
        .collect()
}

/// Rename the derived vector fields of an item document for a restore: every `_v*`
/// field is dropped, then each source slot's value is written under its new name.
pub(super) fn rename_vector_fields(doc: &mut Value, renames: &[(String, String)]) {
    if renames.is_empty() {
        return;
    }
    let Some(xdb) = doc.get_mut(cbitem::F_XDB).and_then(Value::as_object_mut) else {
        return;
    };
    let moved: Vec<(String, Value)> = renames
        .iter()
        .filter_map(|(from, to)| xdb.get(from).map(|v| (to.clone(), v.clone())))
        .collect();
    xdb.retain(|k, _| !is_vector_field(k));
    xdb.extend(moved);
}

fn is_vector_field(k: &str) -> bool {
    k.strip_prefix("_v")
        .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()))
}

/// Make an item document's `_v{slot}` hold exactly `want` (the vector the item
/// carries in the indexed attribute, if any). True if anything changed.
fn set_vector_field(doc: &mut Value, field: &str, want: Option<Value>) -> bool {
    let Some(xdb) = doc.get_mut(cbitem::F_XDB).and_then(Value::as_object_mut) else {
        return false;
    };
    match want {
        Some(v) if xdb.get(field) == Some(&v) => false,
        Some(v) => {
            xdb.insert(field.to_string(), v);
            true
        }
        None => xdb.remove(field).is_some(),
    }
}

/// How a vector build ended.
enum Built {
    /// The index is gone from the catalog (deleted, or the table was): nothing to do.
    Gone,
    /// Every item has its vector field and the Couchbase index is created.
    Done,
}

impl CouchbaseEngine {
    /// A millisecond setting (`catalog.settings`), `0` when unset or malformed.
    async fn setting_ms(&self, key: &str) -> u64 {
        use extenddb_storage::management_store::SettingsStore as _;
        crate::catalog::CouchbaseCatalogStore::new(self.conn.clone())
            .get_setting(key)
            .await
            .ok()
            .flatten()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0)
    }

    /// Drop the Couchbase index of a vector slot (best effort: DeleteTable drops every
    /// index of the table in the end). The derived fields stay on the items, as a
    /// deleted GSI's do: a write drops them, and a new index never reuses the slot.
    pub(super) async fn drop_vector_cb_index(&self, tid: &str, slot: usize) {
        let placement = self.placement_for(tid).await;
        let ks = self.items_ks(&placement);
        let name = vector_cb_index(tid, slot);
        if let Err(e) = self
            .conn
            .exec(&format!("DROP INDEX `{name}` ON {ks}"))
            .await
            && drop_failure_worth_logging(&e.to_string())
        {
            tracing::warn!("UpdateTable: could not drop deleted vector index {name}: {e}");
        }
    }

    /// Change index `name`'s entry in the catalog row at `key` with `f`, if the row is
    /// still the one of table `tid` and lists the index in `slot` (the generation
    /// the caller is building). `Ok(false)`: the index is gone or `f` changed nothing.
    async fn patch_vector_entry(
        &self,
        key: &str,
        tid: &str,
        name: &str,
        slot: usize,
        f: impl Fn(&mut serde_json::Map<String, Value>) -> bool,
    ) -> Result<bool, StorageError> {
        for attempt in 0..CATALOG_CAS_ATTEMPTS {
            let Some((mut doc, cas)) = self
                .conn
                .kv_get_cas(crate::conn::CATALOG_SCOPE, "tables", key)
                .await?
            else {
                return Ok(false);
            };
            if doc.get("TableId").and_then(Value::as_str) != Some(tid) {
                return Ok(false);
            }
            let listed_slot = slot_map(&doc).and_then(|m| m.get(name).copied());
            if listed_slot != Some(slot) {
                return Ok(false);
            }
            let Some(entry) = doc
                .get_mut("VectorIndexes")
                .and_then(Value::as_array_mut)
                .and_then(|l| {
                    l.iter_mut()
                        .find(|e| e.get("IndexName").and_then(Value::as_str) == Some(name))
                })
                .and_then(Value::as_object_mut)
            else {
                return Ok(false);
            };
            if !f(entry) {
                return Ok(false);
            }
            if self
                .conn
                .kv_replace_cas(crate::conn::CATALOG_SCOPE, "tables", key, &doc, cas)
                .await?
            {
                return Ok(true);
            }
            cas_backoff(attempt).await;
        }
        Err(StorageError::Internal(format!(
            "vector index {name}: catalog kept changing"
        )))
    }

    /// Remove index `name`'s final-backfill mark if it still reads `due`.
    async fn clear_vector_mark(
        &self,
        key: &str,
        name: &str,
        due: Option<&Value>,
    ) -> Result<(), StorageError> {
        for attempt in 0..CATALOG_CAS_ATTEMPTS {
            let Some((mut doc, cas)) = self
                .conn
                .kv_get_cas(crate::conn::CATALOG_SCOPE, "tables", key)
                .await?
            else {
                return Ok(());
            };
            let Some(obj) = doc.as_object_mut() else {
                return Ok(());
            };
            let Some(marks) = obj
                .get_mut(VECTOR_BACKFILL_KEY)
                .and_then(Value::as_object_mut)
            else {
                return Ok(());
            };
            if due.is_some_and(|d| marks.get(name).and_then(Value::as_f64) != d.as_f64()) {
                return Ok(());
            }
            marks.remove(name);
            if marks.is_empty() {
                obj.remove(VECTOR_BACKFILL_KEY);
            }
            if self
                .conn
                .kv_replace_cas(crate::conn::CATALOG_SCOPE, "tables", key, &doc, cas)
                .await?
            {
                return Ok(());
            }
            cas_backoff(attempt).await;
        }
        Err(StorageError::Internal(format!(
            "vector backfill mark {name}: catalog kept changing"
        )))
    }

    /// The detached build after an UpdateTable that created vector index `name`: the
    /// allocation phase, the fence, the one backfill, the Couchbase index, the flip to
    /// ACTIVE. Nothing of it runs on the request path. A failure leaves the index
    /// CREATING with its mark for the GSI worker, which runs the same build later.
    pub(super) fn spawn_vector_build(&self, key: &str, tid: &str, name: &str, slot: usize) {
        let this = self.clone();
        let (key, tid, name) = (key.to_string(), tid.to_string(), name.to_string());
        tokio::spawn(async move {
            // The resource-allocation phase: the index exists, Backfilling false. Zero
            // outside tests, which hold it open to observe the phase (the service
            // refuses a delete in it).
            let hold = this.setting_ms(ALLOCATION_DELAY_SETTING).await;
            if hold > 0 {
                tokio::time::sleep(Duration::from_millis(hold)).await;
            }
            match this
                .patch_vector_entry(&key, &tid, &name, slot, |e| {
                    if e.get("IndexStatus").and_then(Value::as_str) == Some("CREATING") {
                        e.insert("Backfilling".into(), Value::Bool(true));
                        true
                    } else {
                        false
                    }
                })
                .await
            {
                Ok(true) => {}
                Ok(false) => return, // deleted meanwhile, or already past this
                Err(e) => {
                    tracing::warn!("vector index {name} on {tid}: {e}; the worker will build it");
                    return;
                }
            }
            tokio::time::sleep(catalog_freshness() + GSI_FENCE_MARGIN).await;
            let drained = this.wait_inflight_drained(&tid, GSI_FENCE_DRAIN_MAX).await;
            if !drained {
                tracing::warn!(
                    "vector index {name} on {tid}: drain timed out, index stays CREATING (the worker builds it)"
                );
                return;
            }
            if let Err(e) = this
                .build_vector_index(&key, &tid, &name, slot, GSI_FENCE_HELD_MAX)
                .await
            {
                tracing::warn!(
                    "vector index {name} on {tid}: build failed, index stays CREATING (the worker retries): {e}"
                );
            }
        });
    }

    /// Backfill, build and activate vector index `name` (slot `slot`) of the table at
    /// catalog `key`. Idempotent: a repeat finds every field in place.
    async fn build_vector_index(
        &self,
        key: &str,
        tid: &str,
        name: &str,
        slot: usize,
        wait_held: Duration,
    ) -> Result<Built, StorageError> {
        let Some(doc) = self
            .conn
            .kv_get(crate::conn::CATALOG_SCOPE, "tables", key)
            .await?
        else {
            return Ok(Built::Gone);
        };
        let d = table_desc_from_doc(&doc)?;
        let listed = vector_slots_of(&doc, &d);
        let Some((vd, _)) = d
            .vector_indexes
            .iter()
            .flatten()
            .zip(&listed)
            .find(|(v, s)| v.index_name == name && **s == slot)
        else {
            return Ok(Built::Gone);
        };
        if d.table_id != tid {
            return Ok(Built::Gone);
        }
        let attr = vd.vector_attribute.attribute_name.clone();
        self.vector_backfill(tid, &d.key_schema, slot, &attr, key, name, wait_held)
            .await?;
        // The Couchbase index, over data that is there now so its centroids train on
        // it. An index still training, or one that exists, is as good as built; the
        // vector worker repairs one that stays stuck (VS-26).
        let placement = self.placement_for_strict(tid).await?;
        let ks = self.items_ks(&placement);
        let idx = vector_cb_index(tid, slot);
        let ddl = vector_index_ddl(
            &idx,
            &ks,
            tid,
            &vector_field(slot),
            vd.dimensions,
            couchbase_similarity(vd.distance_function),
        );
        match self.create_index(&placement, &idx, &ddl).await {
            Err(e)
                if e.to_string().contains("ErrTraining")
                    || e.to_string().contains("centroids")
                    || is_index_exists_error(&e.to_string()) => {}
            r => r?,
        }
        let still = self
            .patch_vector_entry(key, tid, name, slot, |e| {
                e.insert("IndexStatus".into(), Value::String("ACTIVE".into()));
                e.remove("Backfilling");
                true
            })
            .await?;
        if !still {
            // Deleted while it was being built: the delete dropped the index before
            // this one existed.
            self.drop_vector_cb_index(tid, slot).await;
            return Ok(Built::Gone);
        }
        Ok(Built::Done)
    }

    /// Give every item of table `tid` the `_v{slot}` field its vector attribute `attr`
    /// calls for, and take it from the items that carry no vector there (a value an
    /// earlier index left, or a writer that predates this one). An item is rewritten
    /// only when it differs, by a KV replace at the CAS it was read with, so a
    /// concurrent write is never overwritten. Paged by the table's key order so that
    /// removing a scanned row cannot make a page skip another; items a transaction
    /// holds are retried for up to `wait_held`.
    #[allow(clippy::too_many_arguments)]
    async fn vector_backfill(
        &self,
        tid: &str,
        key_schema: &[KeySchemaElement],
        slot: usize,
        attr: &str,
        catalog_key: &str,
        name: &str,
        wait_held: Duration,
    ) -> Result<(), StorageError> {
        use futures::StreamExt;
        // VK1: strict. A lenient lookup that fell back to the shared collection scanned
        // 0 items of a collection-per-table table and the index went ACTIVE over nothing.
        let placement = self.placement_for_strict(tid).await?;
        let ks = self.items_ks(&placement);
        let field = vector_field(slot);
        let has_sk = key_schema.iter().any(|e| e.key_type == KeyType::Range);
        let order = if has_sk {
            "t.`_xdb`.`tid`, t.`_xdb`.`pk`, t.`_xdb`.`sk`"
        } else {
            "t.`_xdb`.`tid`, t.`_xdb`.`pk`"
        };
        let mut skipped: Vec<String> = Vec::new();
        let mut after: Option<(String, String)> = None;
        loop {
            let mut preds = format!("t.`_xdb`.`tid` = '{}'", crate::conn::escape(tid));
            if let Some((pk, sk)) = &after {
                if has_sk {
                    preds.push_str(&format!(
                        " AND (t.`_xdb`.`pk` > '{p}' OR (t.`_xdb`.`pk` = '{p}' AND t.`_xdb`.`sk` > '{s}'))",
                        p = crate::conn::escape(pk),
                        s = crate::conn::escape(sk)
                    ));
                } else {
                    preds.push_str(&format!(
                        " AND t.`_xdb`.`pk` > '{}'",
                        crate::conn::escape(pk)
                    ));
                }
            }
            let rows = self
                .conn
                .rows_consistent(&format!(
                    "SELECT META(t).id AS id, META(t).cas AS cas, t AS doc FROM {ks} t \
                     WHERE {preds} ORDER BY {order} LIMIT {VECTOR_BACKFILL_BATCH}"
                ))
                .await?;
            if rows.is_empty() {
                break;
            }
            let n = rows.len();
            let last_pk = rows
                .last()
                .and_then(|r| r.get("doc"))
                .and_then(|d| d.get(cbitem::F_XDB))
                .and_then(|x| x.get("pk"))
                .and_then(Value::as_str)
                .map(str::to_string);
            let last_sk = rows
                .last()
                .and_then(|r| r.get("doc"))
                .and_then(|d| d.get(cbitem::F_XDB))
                .and_then(|x| x.get("sk"))
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string();
            let Some(last_pk) = last_pk else {
                return Err(StorageError::Internal(
                    "vector backfill: item is missing `_xdb.pk`; cannot page the scan".into(),
                ));
            };
            let items = rows.into_iter().filter_map(|mut r| {
                let id = r.get("id")?.as_str()?.to_string();
                let cas = r.get("cas").and_then(Value::as_u64);
                let doc = r.get_mut("doc").map(Value::take);
                Some((id, cas.zip(doc)))
            });
            let results: Vec<(String, Result<bool, StorageError>)> = futures::stream::iter(items)
                .map(|(id, snapshot)| {
                    let (placement, field) = (&placement, &field);
                    async move {
                        let r = self
                            .rewrite_vector_item(placement, &id, snapshot, field, attr)
                            .await;
                        (id, r)
                    }
                })
                .buffer_unordered(BACKFILL_CONCURRENCY)
                .collect()
                .await;
            let mut first_err = None;
            for (id, r) in results {
                match r {
                    Ok(true) => skipped.push(id),
                    Ok(false) => {}
                    Err(e) => first_err = first_err.or(Some(e)),
                }
            }
            if let Some(e) = first_err {
                return Err(e);
            }
            if n < VECTOR_BACKFILL_BATCH {
                break;
            }
            after = Some((last_pk, last_sk));
            // A test lever: hold a long backfill open between pages.
            let pause = self.setting_ms(BATCH_DELAY_SETTING).await;
            if pause > 0 {
                tokio::time::sleep(Duration::from_millis(pause)).await;
            }
            // A deleted index ends its own build.
            if !self
                .vector_still_listed(catalog_key, tid, name, slot)
                .await?
            {
                return Ok(());
            }
        }
        let deadline = std::time::Instant::now() + wait_held;
        let mut attempt = 0usize;
        while !skipped.is_empty() && std::time::Instant::now() < deadline {
            tokio::time::sleep(held_retry_delay(attempt)).await;
            attempt += 1;
            let mut still = Vec::new();
            for id in std::mem::take(&mut skipped) {
                if self
                    .rewrite_vector_item(&placement, &id, None, &field, attr)
                    .await?
                {
                    still.push(id);
                }
            }
            skipped = still;
        }
        if !skipped.is_empty() {
            // The index must not go ACTIVE while items a transaction still holds are
            // missing from it.
            return Err(StorageError::Internal(format!(
                "{} item(s) held by a transaction were not backfilled",
                skipped.len()
            )));
        }
        Ok(())
    }

    async fn vector_still_listed(
        &self,
        key: &str,
        tid: &str,
        name: &str,
        slot: usize,
    ) -> Result<bool, StorageError> {
        let Some(doc) = self
            .conn
            .kv_get(crate::conn::CATALOG_SCOPE, "tables", key)
            .await?
        else {
            return Ok(false);
        };
        Ok(doc.get("TableId").and_then(Value::as_str) == Some(tid)
            && slot_map(&doc).and_then(|m| m.get(name).copied()) == Some(slot))
    }

    /// One item of [`Self::vector_backfill`]: `Ok(true)` when it was skipped because a
    /// transaction holds it.
    async fn rewrite_vector_item(
        &self,
        placement: &Placement,
        id: &str,
        mut snapshot: Option<(u64, Value)>,
        field: &str,
        attr: &str,
    ) -> Result<bool, StorageError> {
        // A background rewrite is a plain write: it takes the item's lease so it never
        // meets a transaction at the document (see `backfill_item`).
        let Some(lease) = self
            .take_plain_lease_for_rewrite_as(placement, id, LeaseUse::Rewrite)
            .await?
        else {
            return Ok(true);
        };
        let out = async {
            for attempt in 0..CAS_MAX_ATTEMPTS {
                let (cas, mut doc) = match snapshot.take() {
                    Some(s) => s,
                    None => match self
                        .conn
                        .kv_get_cas(&placement.scope, &placement.collection, id)
                        .await?
                    {
                        Some((doc, cas)) => (cas, doc),
                        None => return Ok(()), // deleted meanwhile
                    },
                };
                let Ok(item) = cbitem::document_to_item(&doc) else {
                    return Ok(());
                };
                if !set_vector_field(&mut doc, field, CouchbaseEngine::vector_array(&item, attr)) {
                    return Ok(());
                }
                if self
                    .replace_at_cas(&lease, placement, id, &doc, cas)
                    .await?
                {
                    return Ok(());
                }
                cas_backoff(attempt).await;
            }
            Err(StorageError::Internal(format!(
                "vector backfill: item {id} kept changing"
            )))
        }
        .await;
        self.release_plain_lease(&lease).await;
        out.map(|()| false)
    }

    /// The GSI worker's pass over the final-backfill marks of vector indexes created by
    /// UpdateTable that are due: every server's cached key info has the index by now,
    /// so a backfill now leaves no item without its field. Builds and activates an
    /// index the fenced pass left CREATING, then clears the mark.
    pub(super) async fn reconcile_due_vector_backfills(&self) {
        let now = now_epoch_secs();
        let rows = match self
            .conn
            .rows(&format!(
                "SELECT META(t).id AS id, t.`TableId` AS tid, t.`{VECTOR_BACKFILL_KEY}` AS marks \
                 FROM {} t WHERE t.`{VECTOR_BACKFILL_KEY}` IS NOT MISSING LIMIT 100",
                self.tables()
            ))
            .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::debug!("vector backfill worker: catalog scan failed: {e}");
                return;
            }
        };
        for r in rows {
            let (Some(key), Some(tid), Some(marks)) = (
                r.get("id").and_then(Value::as_str),
                r.get("tid").and_then(Value::as_str),
                r.get("marks").and_then(Value::as_object),
            ) else {
                continue;
            };
            for (name, due) in marks {
                if due.as_f64().is_some_and(|d| d > now) {
                    continue;
                }
                let slot = match self
                    .conn
                    .kv_get(crate::conn::CATALOG_SCOPE, "tables", key)
                    .await
                {
                    Ok(Some(doc)) => slot_map(&doc).and_then(|m| m.get(name).copied()),
                    Ok(None) => None,
                    Err(_) => continue,
                };
                let Some(slot) = slot else {
                    // Gone from the catalog: drop the mark.
                    let _ = self.clear_vector_mark(key, name, Some(due)).await;
                    continue;
                };
                if !self.wait_inflight_drained(tid, GSI_FENCE_DRAIN_MAX).await {
                    tracing::warn!(
                        "vector backfill worker: drain of {tid} timed out before {name}; will retry"
                    );
                    continue;
                }
                match self
                    .build_vector_index(key, tid, name, slot, GSI_WORKER_HELD_MAX)
                    .await
                {
                    Ok(_) => {
                        if let Err(e) = self.clear_vector_mark(key, name, Some(due)).await {
                            tracing::debug!(
                                "vector backfill worker: clearing the {name} mark on {tid} failed: {e}"
                            );
                        }
                    }
                    Err(e) => tracing::warn!(
                        "vector backfill worker: build of {name} on {tid} failed, will retry: {e}"
                    ),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn table(vectors: Value) -> (TableDescription, Value) {
        let mut raw = json!({
            "TableName": "t",
            "TableId": "tid1",
            "TableArn": "arn:aws:dynamodb:us-east-1:1:table/t",
            "TableStatus": "ACTIVE",
            "CreationDateTime": 1.0,
            "TableSizeBytes": 0,
            "DeletionProtectionEnabled": false,
            "ItemCount": 0,
            "KeySchema": [{"AttributeName": "pk", "KeyType": "HASH"}],
            "AttributeDefinitions": [{"AttributeName": "pk", "AttributeType": "S"}],
            "BillingModeSummary": {"BillingMode": "PAY_PER_REQUEST"},
            "ProvisionedThroughput": {"NumberOfDecreasesToday": 0, "ReadCapacityUnits": 0, "WriteCapacityUnits": 0},
        });
        if !vectors.is_null() {
            raw["VectorIndexes"] = vectors;
        }
        (table_desc_from_doc(&raw).unwrap(), raw)
    }

    fn vi(name: &str, attr: &str, status: &str, backfilling: Option<bool>) -> Value {
        let mut v = json!({
            "IndexName": name,
            "VectorAttribute": {"AttributeName": attr},
            "Dimensions": 4,
            "DistanceFunction": "COSINE",
            "IndexStatus": status,
            "IndexSizeBytes": 0,
            "ItemCount": 0,
            "IndexArn": format!("arn:aws:dynamodb:us-east-1:1:table/t/index/{name}"),
            "Projection": {"ProjectionType": "ALL"},
        });
        if let Some(b) = backfilling {
            v["Backfilling"] = json!(b);
        }
        v
    }

    fn update(body: Value) -> UpdateTableInput {
        let mut b = json!({"TableName": "t"});
        b.as_object_mut()
            .unwrap()
            .extend(body.as_object().cloned().unwrap());
        serde_json::from_value(b).unwrap()
    }

    fn create_body(name: &str, attr: &str, dims: u32) -> Value {
        json!({"VectorIndexUpdates": [{"Create": {
            "IndexName": name,
            "VectorAttribute": {"AttributeName": attr},
            "Dimensions": dims,
            "DistanceFunction": "COSINE",
            "Projection": {"ProjectionType": "ALL"},
        }}]})
    }

    fn delete_body(name: &str) -> Value {
        json!({"VectorIndexUpdates": [{"Delete": {"IndexName": name}}]})
    }

    fn plan(
        vectors: Value,
        extra: Value,
        body: Value,
    ) -> (Result<Option<VectorPlan>, StorageError>, TableDescription) {
        let (mut d, mut raw) = table(vectors);
        if !extra.is_null() {
            raw.as_object_mut()
                .unwrap()
                .extend(extra.as_object().cloned().unwrap());
        }
        let r = plan_vector_update(&mut d, &raw, &update(body));
        (r, d)
    }

    #[test]
    fn a_create_lists_the_index_creating_in_the_allocation_phase() {
        let (r, d) = plan(Value::Null, Value::Null, create_body("v", "emb", 4));
        let p = r.unwrap().unwrap();
        assert_eq!(
            p.change,
            VectorChange::Create {
                name: "v".into(),
                slot: 0
            }
        );
        let v = &d.vector_indexes.unwrap()[0];
        assert_eq!(v.index_status, IndexStatus::Creating);
        assert_eq!(v.backfilling, Some(false));
        assert_eq!(v.index_arn, "arn:aws:dynamodb:us-east-1:1:table/t/index/v");
    }

    #[test]
    fn slots_are_never_reused() {
        // A positional table of two: v0 at 0, v1 at 1. Delete v0, then create.
        let two = json!([vi("v0", "a", "ACTIVE", None), vi("v1", "b", "ACTIVE", None)]);
        let (r, d) = plan(two.clone(), Value::Null, delete_body("v0"));
        let p = r.unwrap().unwrap();
        assert_eq!(
            p.change,
            VectorChange::Delete {
                name: "v0".into(),
                slot: 0
            }
        );
        assert_eq!(p.slots.get("v1"), Some(&1));
        assert_eq!(p.next, 2);
        assert_eq!(d.vector_indexes.as_ref().unwrap().len(), 1);
        // The row after that delete.
        let after = with_vector_change(json!({"TableId": "tid1"}), Some(&p), 7);
        assert_eq!(after[VECTOR_SLOTS_KEY], json!({"v1": 1}));
        assert_eq!(after[VECTOR_NEXT_KEY], json!(2));
        assert!(after.get(VECTOR_BACKFILL_KEY).is_none());
        // A new index gets slot 2, not the freed 0.
        let (r, _) = plan(
            json!([vi("v1", "b", "ACTIVE", None)]),
            json!({VECTOR_SLOTS_KEY: {"v1": 1}, VECTOR_NEXT_KEY: 2}),
            create_body("n", "c", 4),
        );
        let p = r.unwrap().unwrap();
        assert_eq!(
            p.change,
            VectorChange::Create {
                name: "n".into(),
                slot: 2
            }
        );
        let row = with_vector_change(json!({}), Some(&p), 99);
        assert_eq!(row[VECTOR_SLOTS_KEY], json!({"n": 2, "v1": 1}));
        assert_eq!(row[VECTOR_BACKFILL_KEY], json!({"n": 99}));
    }

    #[test]
    fn slots_of_a_positional_table_are_positions() {
        let (d, raw) = table(json!([
            vi("a", "x", "ACTIVE", None),
            vi("b", "y", "ACTIVE", None)
        ]));
        assert_eq!(vector_slots_of(&raw, &d), vec![0, 1]);
        let mut recorded = raw.clone();
        recorded[VECTOR_SLOTS_KEY] = json!({"a": 3, "b": 1});
        assert_eq!(vector_slots_of(&recorded, &d), vec![3, 1]);
    }

    #[test]
    fn the_write_path_finds_a_slot_by_name_once_slots_are_recorded() {
        // Positional (no entry for the table): the position.
        assert_eq!(vector_slot_for("positional-tid", "a", 4), Some(4));
        let raw = json!({"TableId": "recorded-tid", VECTOR_SLOTS_KEY: {"a": 3}});
        note_vector_slots(&raw);
        assert_eq!(vector_slot_for("recorded-tid", "a", 0), Some(3));
        // A deleted index in a stale key info has no slot, whatever its position.
        assert_eq!(vector_slot_for("recorded-tid", "gone", 0), None);
        note_vector_slots(&json!({"TableId": "recorded-tid"}));
        assert_eq!(vector_slot_for("recorded-tid", "gone", 2), Some(2));
    }

    #[test]
    fn the_count_limit_is_a_limit_exceeded_with_the_update_wording() {
        let five: Vec<Value> = (0..5)
            .map(|i| vi(&format!("v{i}"), &format!("e{i}"), "ACTIVE", None))
            .collect();
        let (r, _) = plan(json!(five), Value::Null, create_body("v6", "e9", 4));
        match r {
            Err(StorageError::LimitExceeded(m)) => {
                assert_eq!(m, VECTOR_INDEX_COUNT_LIMIT_UPDATE);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn two_actions_are_refused_as_one_online_index_at_a_time() {
        let (r, _) = plan(
            json!([vi("v0", "a", "ACTIVE", None)]),
            Value::Null,
            json!({"VectorIndexUpdates": [
                {"Delete": {"IndexName": "v0"}},
                {"Create": {"IndexName": "n", "VectorAttribute": {"AttributeName": "b"},
                    "Dimensions": 4, "DistanceFunction": "COSINE",
                    "Projection": {"ProjectionType": "ALL"}}}
            ]}),
        );
        assert!(
            matches!(r, Err(StorageError::LimitExceeded(m)) if m.contains("Only 1 online index"))
        );
    }

    #[test]
    fn the_partition_key_cannot_be_the_vector_attribute() {
        let (r, _) = plan(Value::Null, Value::Null, create_body("v", "pk", 4));
        match r {
            Err(StorageError::Validation(m)) => assert_eq!(
                m,
                "One or more parameter values were invalid: Attributes cannot be redefined. \
                 Please check that your attribute has the same type as previously defined. \
                 Existing schema: Schema:[SchemaElement: key{pk:S:HASH}] New schema: \
                 VectorIndexSchema:[VectorAttribute: key{pk:L:4}]"
            ),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_sibling_over_one_attribute_must_agree_on_dimensions() {
        let (r, _) = plan(
            json!([vi("a", "emb", "ACTIVE", None)]),
            Value::Null,
            create_body("b", "emb", 16),
        );
        assert!(
            matches!(r, Err(StorageError::Validation(m)) if m.contains("New schema: VectorIndexSchema:[VectorAttribute: key{emb:L:16}]"))
        );
        let (r, _) = plan(
            json!([vi("a", "emb", "ACTIVE", None)]),
            Value::Null,
            create_body("b", "emb", 4),
        );
        assert!(r.unwrap().is_some());
    }

    #[test]
    fn a_taken_name_is_refused_by_the_state_of_its_holder() {
        let (r, _) = plan(
            json!([vi("a", "x", "ACTIVE", None)]),
            Value::Null,
            create_body("a", "y", 4),
        );
        assert!(matches!(r, Err(StorageError::Validation(m)) if m.contains("already exists")));
        let (r, _) = plan(
            json!([vi("a", "x", "CREATING", Some(true))]),
            Value::Null,
            create_body("a", "y", 4),
        );
        match r {
            Err(StorageError::IndexesInUse(m)) => assert_eq!(
                m,
                "Attempt to change a resource which is still in use: Index is being created.  \
                 Table: t Index: a"
            ),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_delete_is_refused_only_while_the_index_allocates_resources() {
        let (r, _) = plan(
            json!([vi("a", "x", "CREATING", Some(false))]),
            Value::Null,
            delete_body("a"),
        );
        match r {
            Err(StorageError::IndexesInUse(m)) => assert_eq!(
                m,
                "Attempt to change a resource which is still in use: Index creation is in \
                 resource allocation phase. Retry deletion during backfilling phase or when the \
                 index is active. Table: t Index: a"
            ),
            other => panic!("{other:?}"),
        }
        for v in [
            vi("a", "x", "CREATING", Some(true)),
            vi("a", "x", "ACTIVE", None),
        ] {
            let (r, d) = plan(json!([v]), Value::Null, delete_body("a"));
            assert!(r.unwrap().is_some());
            assert!(d.vector_indexes.is_none());
        }
        let (r, _) = plan(Value::Null, Value::Null, delete_body("nosuch"));
        assert!(matches!(r, Err(StorageError::IndexNotFound(n)) if n == "nosuch"));
    }

    #[test]
    fn billing_rules_follow_the_measured_messages() {
        let (d, _) = table(json!([vi("a", "x", "ACTIVE", None)]));
        let carrying = update(json!({
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1},
            "VectorIndexUpdates": [{"Delete": {"IndexName": "a"}}]
        }));
        assert!(matches!(
            check_vector_billing(&d, &carrying),
            Err(StorageError::Validation(m)) if m == VECTOR_TABLE_REQUIRES_PAY_PER_REQUEST_MODE
        ));
        // A plain switch is left to the CB-29 rule in `plan_table_update`.
        let plain = update(json!({
            "BillingMode": "PROVISIONED",
            "ProvisionedThroughput": {"ReadCapacityUnits": 1, "WriteCapacityUnits": 1}
        }));
        assert!(check_vector_billing(&d, &plain).is_ok());
        // A create on a PROVISIONED table is refused on the net billing mode.
        let (mut prov, _) = table(Value::Null);
        prov.billing_mode_summary = Some(BillingModeSummary {
            billing_mode: BillingMode::Provisioned,
            last_update_to_pay_per_request_date_time: None,
        });
        let create = update(create_body("n", "e", 4));
        assert!(matches!(
            check_vector_billing(&prov, &create),
            Err(StorageError::Validation(m)) if m == VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST
        ));
        let mut with_switch = create_body("n", "e", 4);
        with_switch["BillingMode"] = json!("PAY_PER_REQUEST");
        assert!(check_vector_billing(&prov, &update(with_switch)).is_ok());
    }

    #[test]
    fn the_whole_plan_switches_billing_and_creates_in_one_call() {
        let (mut prov, raw) = table(Value::Null);
        prov.billing_mode_summary = Some(BillingModeSummary {
            billing_mode: BillingMode::Provisioned,
            last_update_to_pay_per_request_date_time: None,
        });
        prov.provisioned_throughput.read_capacity_units = 1;
        prov.provisioned_throughput.write_capacity_units = 1;
        // A create alone on a provisioned table is refused.
        let create = update(create_body("v", "emb", 4));
        assert!(matches!(
            plan_update(&raw, &prov, &create, 1.0),
            Err(StorageError::Validation(m)) if m == VECTOR_INDEX_REQUIRES_PAY_PER_REQUEST
        ));
        // With the switch to on-demand in the same call it is accepted.
        let mut body = create_body("v", "emb", 4);
        body["BillingMode"] = json!("PAY_PER_REQUEST");
        let (plan, extras) = plan_update(&raw, &prov, &update(body), 1.0).unwrap();
        assert_eq!(
            plan.desc.billing_mode_summary.unwrap().billing_mode,
            BillingMode::PayPerRequest
        );
        assert!(matches!(
            extras.vector.unwrap().change,
            VectorChange::Create { slot: 0, .. }
        ));
    }

    #[test]
    fn a_restore_renames_slot_fields_to_positions() {
        assert!(restore_renames(&[0, 1, 2]).is_empty());
        let r = restore_renames(&[3, 1]);
        assert_eq!(
            r,
            vec![("_v3".into(), "_v0".into()), ("_v1".into(), "_v1".into())]
        );
        let mut doc =
            json!({"_xdb": {"tid": "t", "_v3": [1.0], "_v1": [2.0], "_v7": [9.0], "_g0pk": "x"}});
        rename_vector_fields(&mut doc, &r);
        assert_eq!(
            doc["_xdb"],
            json!({"tid": "t", "_v0": [1.0], "_v1": [2.0], "_g0pk": "x"})
        );
    }

    #[test]
    fn the_vector_field_follows_the_item() {
        let mut doc = json!({"_xdb": {"tid": "t"}});
        assert!(!set_vector_field(&mut doc, "_v2", None));
        assert!(set_vector_field(&mut doc, "_v2", Some(json!([1.0, 0.5]))));
        assert!(!set_vector_field(&mut doc, "_v2", Some(json!([1.0, 0.5]))));
        assert!(set_vector_field(&mut doc, "_v2", Some(json!([0.0, 1.0]))));
        // An item that lost its vector loses the field (a value an earlier index left).
        assert!(set_vector_field(&mut doc, "_v2", None));
        assert!(doc["_xdb"].get("_v2").is_none());
    }
}
