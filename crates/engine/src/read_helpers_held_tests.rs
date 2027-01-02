// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! A page passes over the keys a transaction holds that storage read past
//! ([`ReadRow::Held`]): they take no unit of `Count`, `ScannedCount` or the
//! `Limit`, carry no bytes, and do not end a page, with a `Limit` or
//! without one. The page reads on after them.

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
        key_at_budget: false,
        index_proj: None,
        base_key_schema: &schema,
        vector_indexes: &[],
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
        ReadRow::Item(item("g")),
    ]
}

#[test]
fn with_a_limit_held_keys_are_passed_over() {
    let page = run(&rows(), Some(2), None);
    assert_eq!(page.post.count, 2);
    assert_eq!(page.post.scanned_count, 2);
    assert_eq!(pk_of(page.post.last_evaluated_key.as_ref()), Some("f"));

    let page = run(&rows(), Some(1), None);
    assert_eq!(page.post.count, 1);
    assert_eq!(page.post.scanned_count, 1);
    assert_eq!(pk_of(page.post.last_evaluated_key.as_ref()), Some("d"));
}

#[test]
fn select_count_with_a_limit_passes_over_held_keys() {
    let page = run(&rows(), Some(5), Some(&Select::Count));
    assert_eq!(page.post.count, 3);
    assert_eq!(page.post.scanned_count, 3);
    assert_eq!(page.post.last_evaluated_key, None);
}

#[test]
fn without_a_limit_held_keys_are_passed_over() {
    let page = run(&rows(), None, None);
    assert_eq!(page.post.count, 3);
    assert_eq!(page.post.scanned_count, 3);
    assert_eq!(page.post.last_evaluated_key, None);
}

#[test]
fn a_read_of_only_held_keys_ends_without_a_key() {
    let held = vec![ReadRow::Held(key("a")), ReadRow::Held(key("b"))];
    let page = run(&held, Some(1), None);
    assert_eq!(page.post.count, 0);
    assert_eq!(page.post.scanned_count, 0);
    assert_eq!(page.post.last_evaluated_key, None);
}

/// Under Limit 1, a run of 99 held keys before the first item takes a few
/// fetches, not one per held key: each fetch also asks for the held rows
/// passed before it.
#[test]
fn a_run_of_held_keys_under_a_limit_takes_few_fetches() {
    let mut run: Vec<ReadRow> = (0..99)
        .map(|i| ReadRow::Held(key(&format!("h{i:03}"))))
        .collect();
    run.push(ReadRow::Item(item("z")));
    let schema = schema();
    let maps = ExpressionMaps::default();
    let post = PostRead {
        filter: None,
        projection: None,
        maps: &maps,
        lek_key_schema: &schema,
        select: None,
        key_at_budget: false,
        index_proj: None,
        base_key_schema: &schema,
        vector_indexes: &[],
    };
    let fetches = std::cell::Cell::new(0);
    let page = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(read_page(Some(1), None, &post, |cursor, count| {
            fetches.set(fetches.get() + 1);
            fetch(run.clone(), cursor, count)
        }))
        .unwrap();
    assert_eq!(page.post.count, 1);
    assert_eq!(page.post.scanned_count, 1);
    assert!(
        fetches.get() <= 10,
        "99 held keys under Limit 1 took {} fetches",
        fetches.get()
    );
}
