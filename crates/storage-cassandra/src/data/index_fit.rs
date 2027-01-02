// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Which items have a row in an index, and which index row an image of an
//! item addresses, for the backfill, the restore and the write paths.

use extenddb_core::types::{AttributeDefinition, Item, KeySchemaElement, KeyType};
use extenddb_storage::util::{composite_pk_to_text, parse_sk};

use super::ddl::all_sort_key_info;
use super::index::item_has_index_keys;

/// Whether `item` gets a row in an index: it holds every key attribute of the
/// index, each with a definition, of its declared type and not empty. The
/// service leaves any other item out of a GSI that it builds over existing
/// items or restores from a backup.
pub(crate) fn item_fits_index(
    item: &Item,
    index_ks: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> bool {
    use extenddb_core::validation::{IndexKeyRef, validate_index_keys};
    let index = IndexKeyRef {
        index_name: "",
        key_schema: index_ks,
    };
    let defined = index_ks.iter().all(|ks| {
        attr_defs
            .iter()
            .any(|ad| ad.attribute_name == ks.attribute_name)
    });
    defined
        && item_has_index_keys(item, index_ks)
        && validate_index_keys(item, &[index], attr_defs).is_ok()
}

/// Whether a write that replaces or removes `item` deletes its row in an
/// index. The row's key must be one Cassandra accepts: the partition key
/// encodes to text that is not empty, and each sort key is of its declared
/// type. An item that does not fit the index has no row in it, except in an
/// index built before [`item_fits_index`] applied, whose backfill indexed an
/// item with a number for a string key; that row is deleted as well.
pub(crate) fn index_row_addressable(
    item: &Item,
    index_ks: &[KeySchemaElement],
    attr_defs: &[AttributeDefinition],
) -> bool {
    composite_pk_to_text(item, index_ks).is_ok_and(|text| !text.is_empty())
        && all_sort_key_info(index_ks, attr_defs)
            .iter()
            .all(|&(name, sk_type)| item.get(name).is_some_and(|v| parse_sk(v, sk_type).is_ok()))
}

/// Whether two images of one base item map to the same index-table row.
///
/// The index row's primary key is the text of the index partition key, the
/// index sort keys and the base key attributes, so the rows coincide exactly
/// when the partition key text and every one of those attributes are the same
/// in both images. The text, not the value, is compared because an old image
/// whose key is the number 5 for a string key has the row of the string "5".
pub(crate) fn same_index_row(
    old: &Item,
    new: &Item,
    index_ks: &[KeySchemaElement],
    base_ks: &[KeySchemaElement],
) -> bool {
    let pk_text = |item| composite_pk_to_text(item, index_ks).ok();
    let old_text = pk_text(old);
    old_text.is_some()
        && old_text == pk_text(new)
        && index_ks
            .iter()
            .filter(|ks| ks.key_type != KeyType::Hash)
            .chain(base_ks.iter())
            .all(|ks| old.get(&ks.attribute_name) == new.get(&ks.attribute_name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::types::{AttributeValue, ScalarAttributeType};

    fn ks(name: &str, key_type: KeyType) -> KeySchemaElement {
        KeySchemaElement {
            attribute_name: name.to_owned(),
            key_type,
        }
    }

    fn ad(name: &str, attribute_type: ScalarAttributeType) -> AttributeDefinition {
        AttributeDefinition {
            attribute_name: name.to_owned(),
            attribute_type,
        }
    }

    fn item(attrs: &[(&str, AttributeValue)]) -> Item {
        let mut item = Item::new();
        item.insert("pk".to_owned(), AttributeValue::S("p".to_owned()));
        for (name, value) in attrs {
            item.insert((*name).to_owned(), value.clone());
        }
        item
    }

    fn s(v: &str) -> AttributeValue {
        AttributeValue::S(v.to_owned())
    }

    fn n(v: &str) -> AttributeValue {
        AttributeValue::N(v.to_owned())
    }

    fn b(v: &[u8]) -> AttributeValue {
        AttributeValue::B(v.to_vec())
    }

    #[test]
    fn item_fits_index_requires_every_key_of_the_declared_type_and_not_empty() {
        let index_ks = vec![ks("g", KeyType::Hash), ks("r", KeyType::Range)];
        let defs = vec![
            ad("g", ScalarAttributeType::S),
            ad("r", ScalarAttributeType::B),
        ];
        let fits =
            |attrs: &[(&str, AttributeValue)]| item_fits_index(&item(attrs), &index_ks, &defs);
        assert!(fits(&[("g", s("a")), ("r", b(b"x"))]));
        assert!(!fits(&[("g", s("a"))]), "missing range key");
        assert!(!fits(&[("r", b(b"x"))]), "missing hash key");
        assert!(!fits(&[("g", s("")), ("r", b(b"x"))]), "empty string");
        assert!(!fits(&[("g", s("a")), ("r", b(b""))]), "empty binary");
        assert!(!fits(&[("g", n("5")), ("r", b(b"x"))]), "number for S");
        assert!(
            !fits(&[("g", AttributeValue::Bool(true)), ("r", b(b"x"))]),
            "boolean for S"
        );
        assert!(!fits(&[("g", s("a")), ("r", s("x"))]), "string for B");
        assert!(
            !item_fits_index(
                &item(&[("g", s("a")), ("r", b(b"x"))]),
                &index_ks,
                &defs[..1]
            ),
            "a key without a definition"
        );
    }

    #[test]
    fn index_row_addressable_requires_a_row_key_cassandra_accepts() {
        let index_ks = vec![ks("g", KeyType::Hash), ks("r", KeyType::Range)];
        let defs = vec![
            ad("g", ScalarAttributeType::S),
            ad("r", ScalarAttributeType::S),
        ];
        let addr = |attrs: &[(&str, AttributeValue)]| {
            index_row_addressable(&item(attrs), &index_ks, &defs)
        };
        assert!(addr(&[("g", s("a")), ("r", s("x"))]));
        assert!(
            addr(&[("g", n("5")), ("r", s("x"))]),
            "a number for a string partition key has the text of the string"
        );
        assert!(
            addr(&[("g", s("a")), ("r", s(""))]),
            "empty clustering value"
        );
        assert!(!addr(&[("g", s("")), ("r", s("x"))]), "empty partition key");
        assert!(
            !addr(&[("g", b(b"")), ("r", s("x"))]),
            "empty binary partition key"
        );
        assert!(
            !addr(&[("g", AttributeValue::Bool(true)), ("r", s("x"))]),
            "boolean partition key"
        );
        assert!(
            !addr(&[("g", s("a")), ("r", n("1"))]),
            "number for a string sort key"
        );
        assert!(!addr(&[("g", s("a"))]), "missing sort key");
        assert!(!addr(&[("r", s("x"))]), "missing partition key");
    }

    #[test]
    fn same_index_row_compares_the_partition_key_text() {
        let index_ks = vec![ks("g", KeyType::Hash)];
        let base_ks = vec![ks("pk", KeyType::Hash)];
        let same = |old: AttributeValue, new: AttributeValue| {
            same_index_row(
                &item(&[("g", old)]),
                &item(&[("g", new)]),
                &index_ks,
                &base_ks,
            )
        };
        assert!(same(s("5"), s("5")));
        assert!(
            same(n("5"), s("5")),
            "the number 5 has the row of the string \"5\""
        );
        assert!(!same(s("5"), s("6")));
        assert!(
            !same(AttributeValue::Bool(true), AttributeValue::Bool(true)),
            "no row"
        );
        let other = item(&[("g", s("5"))]);
        let mut moved = other.clone();
        moved.insert("pk".to_owned(), s("q"));
        assert!(
            !same_index_row(&other, &moved, &index_ks, &base_ks),
            "another base key"
        );
    }
}
