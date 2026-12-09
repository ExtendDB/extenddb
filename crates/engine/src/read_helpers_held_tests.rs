// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! How a page counts the keys a transaction holds that storage read past
//! ([`ReadRow::Held`]). With a `Limit` the service counted such a key in
//! `ScannedCount` and against the `Limit`, without returning it and without
//! charging for it, and ended a page at it (measured 2026-12-09: Query
//! `Limit` 3 answered `Count` 0, `ScannedCount` 3 and the key of an in-flight
//! Put; Select COUNT `Limit` 7 answered `Count` 3, `ScannedCount` 7). Without a
//! `Limit` it counted none (`Count` = `ScannedCount` on every page), and a
//! page that ended at the end of the partition counted none either.

use extenddb_core::expression::ExpressionMaps;
use extenddb_core::types::{AttributeValue, Item, KeySchemaElement, KeyType, Select};
use extenddb_storage::{BoxedFuture, ReadRow, ReadRowsResult};

use super::{PageReadResult, PostRead, read_page};

fn schema() -> Vec<KeySchemaElement> {
    vec![KeySchemaElement {
        attribute_name: "pk".to_owned(),
        key_type: KeyType::Hash,
    }]
}

fn key(pk: &str) -> Item {
    Item::from([("pk".to_owned(), AttributeValue::S(pk.to_owned()))])
}

fn item(pk: &str) -> Item {
    let mut item = key(pk);
    item.insert("v".to_owned(), AttributeValue::S("x".repeat(100)));
    item
}

/// A store of `rows` in order: answers `count` rows after the cursor and a
/// key when more remain.
fn fetch(
    rows: Vec<ReadRow>,
    cursor: Option<&Item>,
    count: i64,
) -> BoxedFuture<'static, ReadRowsResult> {
    let pk = |row: &ReadRow| match row {
        ReadRow::Item(i) | ReadRow::Held(i) => match i.get("pk") {
            Some(AttributeValue::S(s)) => s.clone(),
            _ => String::new(),
        },
    };
    let start = cursor.map_or(0, |c| {
        let after = match c.get("pk") {
            Some(AttributeValue::S(s)) => s.clone(),
            _ => String::new(),
        };
        rows.iter()
            .position(|r| pk(r) > after)
            .unwrap_or(rows.len())
    });
    let want = usize::try_from(count).unwrap_or(0);
    let page: Vec<ReadRow> = rows[start..].iter().take(want).cloned().collect();
    let more = rows.len() > start + want;
    let last = more.then(|| page.last().map(|r| key(&pk(r)))).flatten();
    Box::pin(async move { Ok((page, last)) })
}

fn run(rows: &[ReadRow], limit: Option<i64>, select: Option<&Select>) -> PageReadResult {
    let schema = schema();
    let maps = ExpressionMaps::default();
    let post = PostRead {
        filter: None,
        projection: None,
        maps: &maps,
        lek_key_schema: &schema,
        select,
        index_proj: None,
        base_key_schema: &schema,
    };
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(read_page(limit, None, &post, |cursor, count| {
            fetch(rows.to_vec(), cursor, count)
        }))
        .unwrap()
}

fn pk_of(key: Option<&Item>) -> Option<&str> {
    match key?.get("pk") {
        Some(AttributeValue::S(s)) => Some(s),
        _ => None,
    }
}

fn rows() -> Vec<ReadRow> {
    vec![
        ReadRow::Held(key("a")),
        ReadRow::Held(key("b")),
        ReadRow::Held(key("c")),
        ReadRow::Item(item("d")),
        ReadRow::Held(key("e")),
        ReadRow::Item(item("f")),
    ]
}

#[test]
fn with_a_limit_a_held_key_counts_and_can_end_the_page() {
    let page = run(&rows(), Some(3), None);
    assert_eq!(page.post.count, 0);
    assert_eq!(page.post.scanned_count, 3);
    assert_eq!(pk_of(page.post.last_evaluated_key.as_ref()), Some("c"));
    assert_eq!(page.evaluated_bytes, 0, "a held key is not charged");

    let page = run(&rows(), Some(5), None);
    assert_eq!(page.post.count, 1);
    assert_eq!(page.post.scanned_count, 5);
    assert_eq!(pk_of(page.post.last_evaluated_key.as_ref()), Some("e"));
}

#[test]
fn select_count_with_a_limit_counts_held_keys_in_scanned_count() {
    let page = run(&rows(), Some(5), Some(&Select::Count));
    assert_eq!(page.post.count, 1);
    assert_eq!(page.post.scanned_count, 5);
}

#[test]
fn without_a_limit_held_keys_are_not_counted() {
    let page = run(&rows(), None, None);
    assert_eq!(page.post.count, 2);
    assert_eq!(page.post.scanned_count, 2);
    assert_eq!(page.post.last_evaluated_key, None);
}

#[test]
fn a_page_that_ends_without_a_key_does_not_count_held_keys() {
    let rows = vec![
        ReadRow::Item(item("a")),
        ReadRow::Held(key("b")),
        ReadRow::Held(key("c")),
    ];
    let page = run(&rows, Some(5), None);
    assert_eq!(page.post.count, 1);
    assert_eq!(page.post.scanned_count, 1);
    assert_eq!(page.post.last_evaluated_key, None);
}
