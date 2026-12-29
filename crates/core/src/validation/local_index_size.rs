//! The item size that the service holds to the item limit on a table with
//! local secondary indexes.
//!
//! The service counts each local index entry of an item toward the limit, as
//! well as the item itself (measured us-east-1, 2026-12-29, each boundary sent
//! twice). An entry exists only when the item holds every key attribute of the
//! index. An `ALL` entry is the whole item. A `KEYS_ONLY` entry is the index's
//! key attributes, the table's partition key and the index sort key, without
//! the table's sort key. An `INCLUDE` entry adds the projected attributes that
//! the item holds. A global secondary index adds nothing.
//!
//! An update counts only the entries it changes. A changed `KEYS_ONLY` or
//! `INCLUDE` entry holds the table's key, the index sort key and the projected
//! attributes, each once (measured us-east-1, 2026-12-29, each boundary sent
//! twice).

use std::collections::BTreeMap;

use crate::types::{
    AttributeValue, IndexInfo, Item, KeySchemaElement, ProjectionType, attribute_value_size,
    item_size_bytes,
};

/// The bytes of the item's entries in `local_indexes`.
pub(crate) fn local_index_entries_size(item: &Item, local_indexes: &[IndexInfo]) -> usize {
    local_indexes
        .iter()
        .filter(|index| {
            index
                .key_schema
                .iter()
                .all(|key| item.contains_key(&key.attribute_name))
        })
        .map(|index| match index.projection.projection_type {
            ProjectionType::All => item_size_bytes(item),
            ProjectionType::KeysOnly | ProjectionType::Include => {
                let keys = index
                    .key_schema
                    .iter()
                    .map(|key| key.attribute_name.as_str());
                let projected = index
                    .projection
                    .non_key_attributes
                    .iter()
                    .flatten()
                    .map(String::as_str);
                keys.chain(projected)
                    .filter_map(|name| item.get(name).map(|v| name.len() + attribute_value_size(v)))
                    .sum()
            }
        })
        .sum()
}

/// The size of `item` against the item limit: the item and its entries in
/// `local_indexes`.
pub(crate) fn sized_item_bytes(item: &Item, local_indexes: &[IndexInfo]) -> usize {
    item_size_bytes(item) + local_index_entries_size(item, local_indexes)
}

/// The bytes of the entries in `local_indexes` that an update from `old` to
/// `finished` changes. `table_key` is the table's key schema.
pub(crate) fn changed_entries_size(
    old: Option<&Item>,
    finished: &Item,
    table_key: &[KeySchemaElement],
    local_indexes: &[IndexInfo],
) -> usize {
    local_indexes
        .iter()
        .filter_map(|index| {
            let entry = update_entry(finished, table_key, index)?;
            let old_entry = old.and_then(|o| update_entry(o, table_key, index));
            (old_entry.as_ref() != Some(&entry)).then(|| {
                entry
                    .iter()
                    .map(|(name, v)| name.len() + attribute_value_size(v))
                    .sum::<usize>()
            })
        })
        .sum()
}

/// The entry of `item` in `index` as an update sizes it, or `None` when the
/// item has no entry.
fn update_entry<'a>(
    item: &'a Item,
    table_key: &'a [KeySchemaElement],
    index: &'a IndexInfo,
) -> Option<BTreeMap<&'a str, &'a AttributeValue>> {
    if !index
        .key_schema
        .iter()
        .all(|key| item.contains_key(&key.attribute_name))
    {
        return None;
    }
    if index.projection.projection_type == ProjectionType::All {
        return Some(item.iter().map(|(k, v)| (k.as_str(), v)).collect());
    }
    let projected = index.projection.non_key_attributes.iter().flatten();
    let names = table_key
        .iter()
        .chain(&index.key_schema)
        .map(|key| &key.attribute_name)
        .chain(projected);
    Some(
        names
            .filter_map(|name| item.get_key_value(name))
            .map(|(k, v)| (k.as_str(), v))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{AttributeValue, IndexType, KeySchemaElement, KeyType, Projection};

    fn s(v: &str) -> AttributeValue {
        AttributeValue::S(v.to_owned())
    }

    fn lsi(sort: &str, projection_type: ProjectionType, nka: Option<&[&str]>) -> IndexInfo {
        IndexInfo {
            index_name: format!("by{sort}"),
            index_id: String::new(),
            index_type: IndexType::Lsi,
            key_schema: vec![
                KeySchemaElement {
                    attribute_name: "pk".to_owned(),
                    key_type: KeyType::Hash,
                },
                KeySchemaElement {
                    attribute_name: sort.to_owned(),
                    key_type: KeyType::Range,
                },
            ],
            projection: Projection {
                projection_type,
                non_key_attributes: nka.map(|n| n.iter().map(|&a| a.to_owned()).collect()),
            },
        }
    }

    // The item of the live measurement: pk 42, sk 6, ls 22, w 2, v 1 + payload.
    fn item(ls: bool) -> Item {
        let mut it = Item::new();
        it.insert("pk".to_owned(), s(&"p".repeat(40)));
        it.insert("sk".to_owned(), s("sxxx"));
        it.insert("w".to_owned(), s("z"));
        it.insert("v".to_owned(), s("x"));
        if ls {
            it.insert("ls".to_owned(), s(&"l".repeat(20)));
        }
        it
    }

    #[test]
    fn each_projection_adds_its_entry() {
        let it = item(true);
        let whole = item_size_bytes(&it);
        assert_eq!(whole, 74);
        let all = [lsi("ls", ProjectionType::All, None)];
        assert_eq!(sized_item_bytes(&it, &all), 2 * whole);
        // pk and ls; the table's sort key is not in the entry.
        let keys = [lsi("ls", ProjectionType::KeysOnly, None)];
        assert_eq!(local_index_entries_size(&it, &keys), 64);
        let include = [lsi("ls", ProjectionType::Include, Some(&["w", "absent"]))];
        assert_eq!(local_index_entries_size(&it, &include), 66);
        let two = [
            lsi("w", ProjectionType::KeysOnly, None),
            lsi("ls", ProjectionType::All, None),
        ];
        assert_eq!(local_index_entries_size(&it, &two), 44 + whole);
    }

    fn table_key() -> Vec<KeySchemaElement> {
        lsi("sk", ProjectionType::KeysOnly, None).key_schema
    }

    #[test]
    fn an_update_counts_only_the_entries_it_changes() {
        let old = item(true);
        let keys = [lsi("ls", ProjectionType::KeysOnly, None)];
        let mut grown = old.clone();
        grown.insert("v".to_owned(), s("xy"));
        assert_eq!(
            changed_entries_size(Some(&old), &grown, &table_key(), &keys),
            0
        );
        // A changed entry holds the table sort key: pk 42 + sk 6 + ls 22.
        let mut moved = old.clone();
        moved.insert("ls".to_owned(), s(&"m".repeat(20)));
        assert_eq!(
            changed_entries_size(Some(&old), &moved, &table_key(), &keys),
            70
        );
        assert_eq!(changed_entries_size(None, &old, &table_key(), &keys), 70);
        let mut removed = old.clone();
        removed.remove("ls");
        assert_eq!(
            changed_entries_size(Some(&old), &removed, &table_key(), &keys),
            0
        );
        // Projected key attributes count once.
        let include = [lsi("ls", ProjectionType::Include, Some(&["pk", "ls", "w"]))];
        assert_eq!(
            changed_entries_size(Some(&removed), &old, &table_key(), &include),
            72
        );
        let all = [lsi("ls", ProjectionType::All, None)];
        assert_eq!(
            changed_entries_size(Some(&old), &grown, &table_key(), &all),
            item_size_bytes(&grown)
        );
    }

    #[test]
    fn an_item_without_the_index_sort_key_has_no_entry() {
        let it = item(false);
        let all = [lsi("ls", ProjectionType::All, None)];
        assert_eq!(sized_item_bytes(&it, &all), item_size_bytes(&it));
        assert_eq!(sized_item_bytes(&it, &[]), item_size_bytes(&it));
    }
}
