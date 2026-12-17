// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The TTL sweep's candidate query for `MongoDB`.

use crate::data::stored::StoredDoc;
use std::collections::{HashMap, HashSet};
use std::sync::{LazyLock, Mutex};

use extenddb_core::types::Item;
use extenddb_core::validation::number::validate_and_normalize_number;
use extenddb_storage::error::StorageError;
use futures::TryStreamExt;
use mongodb::Collection;
use mongodb::bson::{Bson, Document, doc};

use crate::data::document_to_item;

/// Build the expression that reads a DynamoDB attribute from `item_data` as a
/// literal field name. MongoDB normally interprets dots in a query field path
/// as nested-document traversal, but DynamoDB permits dots in attribute names.
fn literal_ttl_value_expression(ttl_attribute: &str) -> Document {
    doc! {
        "$getField": {
            "field": "N",
            "input": {
                "$getField": {
                    "field": ttl_attribute,
                    "input": "$item_data",
                }
            }
        }
    }
}

fn literal_ttl_epoch_expression(ttl_attribute: &str) -> Document {
    doc! {
        "$convert": {
            "input": literal_ttl_value_expression(ttl_attribute),
            "to": "long",
            "onError": Bson::Null,
            "onNull": Bson::Null,
        }
    }
}

/// The TTL epoch in the stored text of a number, when the number is an
/// integer. The native `ADD` pipeline writes the `Decimal128` text of its sum,
/// which can end in `.0`, so the text is normalized before it is read. That
/// pipeline refuses an attribute name with a dot, so the dotted-name query
/// never meets such text.
pub(super) fn stored_ttl_epoch(n: &str) -> Option<i64> {
    validate_and_normalize_number(n).ok()?.parse().ok()
}

/// Return the candidate filter and sort for the TTL sweep.
///
/// Keep the normal dotted-path form for ordinary attribute names so MongoDB
/// can use the sparse TTL lookup index. For names containing a dot, use
/// `$getField` so the attribute name is treated literally; that path cannot be
/// represented by MongoDB's ordinary field-path query syntax. The dotted path
/// also performs the expiry comparison in MongoDB, so non-expired low-`_id`
/// documents cannot starve expired documents later in the collection.
///
/// The ordinary path sorts by the stored number text, so it compares the
/// value as a `Decimal128` in MongoDB too: a text that sorts ahead of an
/// expired one, such as `10000000000` or `-5`, is not a candidate. The `.0`
/// text the native `ADD` pipeline stores is integral and stays one. The
/// integral test follows the re-check in [`stored_ttl_epoch`], which refuses
/// a fraction such as `1000000000.5`; DynamoDB expires a past fraction within
/// five years (#2083), so a fix for that changes both.
pub(super) fn ttl_candidate_query(ttl_attribute: &str, now_epoch: i64) -> (Document, Document) {
    let ttl_field = format!("item_data.{ttl_attribute}.N");
    if ttl_attribute.contains('.') {
        let ttl_epoch = literal_ttl_epoch_expression(ttl_attribute);
        (
            doc! {
                "$expr": {
                    "$let": {
                        "vars": { "ttl": ttl_epoch },
                        "in": {
                            "$and": [
                                { "$ne": ["$$ttl", Bson::Null] },
                                { "$gte": ["$$ttl", 1] },
                                { "$lte": ["$$ttl", now_epoch] },
                            ]
                        }
                    }
                }
            },
            doc! { "_id": 1 },
        )
    } else {
        (
            doc! {
                &ttl_field: {
                    "$exists": true,
                    "$ne": Bson::Null,
                },
                "$expr": {
                    "$let": {
                        "vars": {
                            "ttl": {
                                "$convert": {
                                    "input": literal_ttl_value_expression(ttl_attribute),
                                    "to": "decimal",
                                    "onError": Bson::Null,
                                    "onNull": Bson::Null,
                                }
                            }
                        },
                        "in": {
                            "$and": [
                                { "$ne": ["$$ttl", Bson::Null] },
                                { "$gte": ["$$ttl", 1] },
                                { "$lte": ["$$ttl", now_epoch] },
                                { "$eq": ["$$ttl", { "$trunc": "$$ttl" }] },
                            ]
                        }
                    }
                }
            },
            doc! { &ttl_field: 1 },
        )
    }
}

/// Index keys one sweep of an ordinary name reads: `resume` keys after the
/// table's resume key, then the keys ahead of the `head`-th key of the index.
#[derive(Clone, Copy)]
pub(super) struct SweepWindows {
    pub(super) resume: u64,
    pub(super) head: u64,
}

/// The worker's windows. A sweep reads at most 10,999 documents plus the
/// documents that share the resume window's last text, so a sweep of a
/// table where nothing expires stays bounded.
///
/// A cycle of the resume key starts from the start of the index, records the
/// index's last text and counts its keys from the index alone. It ends when
/// a window reaches the recorded text, at the end of the index, or after
/// `2 * ceil(keys / 10,000) + 1` sweeps, whichever comes first, and the next
/// sweep starts a new cycle. TTL writes that sort after the recorded text do
/// not lengthen the cycle. Each sweep moves the key one window, less the
/// `W` TTL writes that land between the key and the recorded text, so a
/// cycle of `n` keys takes about `n / (10,000 - W)` sweeps, and the cap ends
/// it when `W` nears a window; a sweep whose resume window fills the batch
/// keeps the key and still counts against the cap. An expired item in the
/// index when a cycle starts, with no more than half a window of writes a
/// sweep between the key and it, is reached by the end of that cycle or the
/// next, as long as the process does not restart: a restart starts a new
/// cycle. The head window may reach it sooner.
pub(super) const SWEEP_WINDOWS: SweepWindows = SweepWindows {
    resume: 10_000,
    head: 1_000,
};

/// Where a table's sweep resumes: after the stored TTL text `after`, until a
/// window reaches `last`, the index's last text when the cycle started, or
/// for `sweeps_left` more sweeps.
#[derive(Clone)]
struct Cycle {
    after: String,
    last: String,
    sweeps_left: u64,
}

/// Each table's cycle, by collection namespace. It lives in memory only:
/// after the process restarts, the sweep starts again from the start of the
/// index.
static RESUME_AFTER: LazyLock<Mutex<HashMap<String, Cycle>>> = LazyLock::new(Mutex::default);

/// The resume key of the collection `namespace`, for tests.
#[cfg(test)]
pub(super) fn resume_after(namespace: &str) -> Option<String> {
    RESUME_AFTER
        .lock()
        .expect("resume map")
        .get(namespace)
        .map(|cycle| cycle.after.clone())
}

/// Forget the cycle of the collection `namespace`, when its TTL index is
/// dropped or its table is deleted.
pub(super) fn forget(namespace: &str) {
    RESUME_AFTER.lock().expect("resume map").remove(namespace);
}

fn internal(e: impl std::fmt::Display) -> StorageError {
    StorageError::Internal(e.to_string())
}

/// Find up to `limit` expired items. An ordinary name reads bounded windows
/// of the TTL index (see [`SweepWindows`]); a dotted name runs its `$expr`
/// query over the collection.
pub(super) async fn find_expired(
    coll: &Collection<StoredDoc>,
    ttl_attribute: &str,
    now_epoch: i64,
    limit: usize,
    windows: SweepWindows,
) -> Result<Vec<Item>, StorageError> {
    let (filter, sort) = ttl_candidate_query(ttl_attribute, now_epoch);
    let mut found = Found::default();
    if ttl_attribute.contains('.') {
        found
            .read(coll, filter, sort, ttl_attribute, now_epoch, limit)
            .await?;
        return Ok(found.items);
    }
    let ttl_field = format!("item_data.{ttl_attribute}.N");
    let key = coll.namespace().to_string();
    // A new cycle records the index's last text, so TTL writes that sort
    // after it cannot hold the key off the start forever.
    let cycle = RESUME_AFTER.lock().expect("resume map").get(&key).cloned();
    let (after, last, sweeps_left) = match cycle {
        Some(cycle) => (
            Some(cycle.after),
            Some(cycle.last),
            cycle.sweeps_left.saturating_sub(1),
        ),
        None => {
            let last = index_text(coll, &ttl_field, None, 0, -1).await?;
            // Counted from the index, which a restart after an unclean
            // shutdown leaves exact, unlike the collection's stored count.
            let keys = coll
                .count_documents(doc! { &ttl_field: { "$exists": true } })
                .await
                .map_err(internal)?;
            (None, last, 2 * keys.div_ceil(windows.resume.max(1)))
        }
    };

    // The window after the resume key, its last text included, so the
    // next window starts past every document that holds that text.
    let end = index_text(coll, &ttl_field, after.as_deref(), windows.resume, 1).await?;
    let mut window = filter.clone();
    bound(
        &mut window,
        &ttl_field,
        after.as_deref().map(|a| ("$gt", a)),
    );
    bound(&mut window, &ttl_field, end.as_deref().map(|e| ("$lte", e)));
    found
        .read(coll, window, sort.clone(), ttl_attribute, now_epoch, limit)
        .await?;
    // A window read to its end moves the key to its last text; a window
    // that filled the batch keeps the key, so the rest of it is read next
    // sweep. The cycle ends once a window reaches the recorded last text,
    // at the end of the index, or when its sweeps run out.
    let next = if found.items.len() < limit {
        end
    } else {
        after.clone()
    };
    {
        let mut map = RESUME_AFTER.lock().expect("resume map");
        match (next, last) {
            (Some(after), Some(last)) if after < last && sweeps_left > 0 => map.insert(
                key,
                Cycle {
                    after,
                    last,
                    sweeps_left,
                },
            ),
            _ => map.remove(&key),
        };
    }

    // The head of the index, where expired epochs sort ahead of future ones,
    // unless the window above started there.
    if after.is_some() && found.items.len() < limit {
        let end = index_text(coll, &ttl_field, None, windows.head, 1).await?;
        let mut head = filter;
        bound(&mut head, &ttl_field, end.as_deref().map(|e| ("$lt", e)));
        found
            .read(coll, head, sort, ttl_attribute, now_epoch, limit)
            .await?;
    }
    Ok(found.items)
}

/// Add the bound `op: text` to the ordinary name's field condition.
fn bound(filter: &mut Document, ttl_field: &str, bound: Option<(&str, &str)>) {
    if let Some((op, text)) = bound
        && let Ok(condition) = filter.get_document_mut(ttl_field)
    {
        condition.insert(op, text);
    }
}

/// The stored text of the `keys`-th index entry after `after` in the order
/// `direction` (1 ascending, -1 descending; `keys` 0 reads the first), read
/// from the index alone; `None` when fewer entries remain.
async fn index_text(
    coll: &Collection<StoredDoc>,
    ttl_field: &str,
    after: Option<&str>,
    keys: u64,
    direction: i32,
) -> Result<Option<String>, StorageError> {
    let mut condition = doc! { "$exists": true, "$ne": Bson::Null };
    if let Some(after) = after {
        condition.insert("$gt", after);
    }
    let last = coll
        .find_one(doc! { ttl_field: condition })
        .projection(doc! { ttl_field: 1, "_id": 0 })
        .sort(doc! { ttl_field: direction })
        .skip(keys.saturating_sub(1))
        .await
        .map_err(internal)?;
    let mut value = last.as_ref().map(|d| Bson::Document(d.0.clone()));
    for part in ttl_field.split('.') {
        value = value.and_then(|v| v.as_document().and_then(|d| d.get(part)).cloned());
    }
    Ok(value.and_then(|v| v.as_str().map(str::to_owned)))
}

/// The items a sweep found, with their `_id`s so a second window does not
/// return an item twice.
#[derive(Default)]
struct Found {
    items: Vec<Item>,
    ids: HashSet<String>,
}

impl Found {
    /// Read candidates in index order and keep, up to `limit` items in all,
    /// those whose stored text is an expiry time.
    async fn read(
        &mut self,
        coll: &Collection<StoredDoc>,
        filter: Document,
        sort: Document,
        ttl_attribute: &str,
        now_epoch: i64,
        limit: usize,
    ) -> Result<(), StorageError> {
        if self.items.len() >= limit {
            return Ok(());
        }
        // No fixed fetch cap: the loop stops at `limit` items, so a
        // candidate the re-check refuses cannot hide a later expired one.
        let mut cursor = coll
            .find(filter)
            .sort(sort)
            .batch_size(u32::try_from(limit).unwrap_or(u32::MAX))
            .await
            .map_err(internal)?;
        while self.items.len() < limit
            && let Some(doc) = cursor.try_next().await.map_err(internal)?
        {
            if let Ok(item_data) = doc.get_document("item_data")
                && let Ok(ttl_obj) = item_data.get_document(ttl_attribute)
                && let Ok(n_str) = ttl_obj.get_str("N")
                && let Some(ttl_val) = stored_ttl_epoch(n_str)
                && ttl_val >= 1
                && ttl_val <= now_epoch
                && self
                    .ids
                    .insert(doc.get("_id").map(Bson::to_string).unwrap_or_default())
            {
                self.items.push(document_to_item(&doc)?);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::ttl_candidate_query;
    use mongodb::bson::{Bson, doc};

    #[test]
    fn ttl_query_keeps_simple_attribute_on_indexed_path() {
        let (filter, sort) = ttl_candidate_query("expires_at", 1_700_000_000);

        assert_eq!(
            filter.get_document("item_data.expires_at.N").ok(),
            Some(&doc! {
                "$exists": true,
                "$ne": mongodb::bson::Bson::Null,
            })
        );
        let ttl_convert = filter
            .get_document("$expr")
            .and_then(|e| e.get_document("$let"))
            .and_then(|l| l.get_document("vars"))
            .and_then(|v| v.get_document("ttl"))
            .and_then(|t| t.get_document("$convert"))
            .expect("numeric TTL expression");
        assert_eq!(ttl_convert.get_str("to").ok(), Some("decimal"));
        assert_eq!(sort, doc! { "item_data.expires_at.N": 1 });
    }

    #[test]
    fn ttl_query_reads_dotted_attribute_as_literal_field() {
        let (filter, sort) = ttl_candidate_query("expires.at", 1_700_000_000);

        let expr = filter.get_document("$expr").expect("$expr filter");
        let let_expr = expr.get_document("$let").expect("$let expression");
        let vars = let_expr.get_document("vars").expect("$let variables");
        let ttl_convert = vars
            .get_document("ttl")
            .expect("converted TTL expression")
            .get_document("$convert")
            .expect("$convert expression");
        assert_eq!(ttl_convert.get_str("to").ok(), Some("long"));
        assert_eq!(ttl_convert.get("onError"), Some(&mongodb::bson::Bson::Null));
        assert_eq!(ttl_convert.get("onNull"), Some(&mongodb::bson::Bson::Null));

        let outer_get_field = ttl_convert
            .get_document("input")
            .expect("literal N value expression")
            .get_document("$getField")
            .expect("outer $getField");
        assert_eq!(outer_get_field.get_str("field").ok(), Some("N"));

        let attribute_value = outer_get_field
            .get_document("input")
            .expect("attribute value expression");
        let inner_get_field = attribute_value
            .get_document("$getField")
            .expect("inner $getField");
        assert_eq!(inner_get_field.get_str("field").ok(), Some("expires.at"));
        assert_eq!(inner_get_field.get_str("input").ok(), Some("$item_data"));

        let conditions = let_expr
            .get_document("in")
            .expect("$let body")
            .get_array("$and")
            .expect("expiry conditions");
        assert_eq!(conditions.len(), 3);
        assert_eq!(
            conditions[0],
            Bson::Document(doc! { "$ne": ["$$ttl", Bson::Null] })
        );
        assert_eq!(conditions[1], Bson::Document(doc! { "$gte": ["$$ttl", 1] }));
        assert_eq!(
            conditions[2],
            Bson::Document(doc! { "$lte": ["$$ttl", 1_700_000_000_i64] })
        );

        // There is no ordinary dotted field path for this case, so use a
        // stable sort that does not reinterpret the attribute name.
        assert_eq!(sort, doc! { "_id": 1 });
    }
}
