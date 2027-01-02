// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! [`read_page_fetching`] against a table double: the index rows say one
//! thing, the table items another, as when a writer runs between the read
//! of the index and the read of the table.

use std::sync::Mutex;

use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{AttributeValue, KeyType};

use super::*;
use crate::expression_helpers::{build_expression_maps, parse_optional_filter};
use crate::index_fetch::FetchedItems;

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(f)
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

/// The table key, then the index sort key.
fn lek_schema() -> Vec<KeySchemaElement> {
    vec![
        KeySchemaElement {
            attribute_name: "pk".to_owned(),
            key_type: KeyType::Hash,
        },
        KeySchemaElement {
            attribute_name: "lk".to_owned(),
            key_type: KeyType::Range,
        },
    ]
}

fn item(pk: &str, lk: &str, a: Option<&str>) -> Item {
    let mut it = Item::new();
    it.insert("pk".to_owned(), s(pk));
    it.insert("lk".to_owned(), s(lk));
    if let Some(a) = a {
        it.insert("a".to_owned(), s(a));
    }
    it
}

fn pk(it: &Item) -> String {
    match it.get("pk") {
        Some(AttributeValue::S(v)) => v.clone(),
        other => panic!("no pk in {other:?}"),
    }
}

/// The table: the item each index row's `pk` reads now. Records the
/// length of every window it was asked for.
struct Table {
    items: HashMap<String, Item>,
    windows: Mutex<Vec<usize>>,
}

impl Table {
    fn new(items: Vec<Item>) -> Self {
        Self {
            items: items.into_iter().map(|it| (pk(&it), it)).collect(),
            windows: Mutex::new(Vec::new()),
        }
    }
}

impl TableItems for Table {
    fn fetch<'a>(&'a self, rows: &'a [ReadRow]) -> BoxedFuture<'a, FetchedItems> {
        self.windows.lock().unwrap().push(rows.len());
        let found = rows
            .iter()
            .map(|row| match row {
                ReadRow::Item(entry) => self.items.get(&pk(entry)).cloned(),
                ReadRow::Held(_) => None,
            })
            .collect();
        Box::pin(async move { Ok(found) })
    }
}

/// One Query page over `index` (KEYS_ONLY rows, in index order), served
/// from `table` when it is given.
fn run(
    index: &[Item],
    table: Option<&Table>,
    limit: Option<i64>,
    filter: Option<(&str, &str)>,
) -> PageReadResult {
    run_page(index, table, limit, filter, false)
}

/// [`run`], for a Scan page when `scan` is set: a Scan page that ends at the
/// byte budget always carries a key.
fn run_page(
    index: &[Item],
    table: Option<&Table>,
    limit: Option<i64>,
    filter: Option<(&str, &str)>,
    scan: bool,
) -> PageReadResult {
    let schema = lek_schema();
    let base = vec![schema[0].clone()];
    let (expr, maps) = match filter {
        Some((text, value)) => {
            let expr = parse_optional_filter(Some(text), &LimitsConfig::default(), true).unwrap();
            let values = HashMap::from([(":v".to_owned(), s(value))]);
            (expr, build_expression_maps(None, Some(&values)))
        }
        None => (None, ExpressionMaps::default()),
    };
    let post = PostRead {
        filter: expr.as_ref(),
        projection: None,
        maps: &maps,
        lek_key_schema: &schema,
        select: None,
        key_at_budget: scan,
        index_proj: None,
        base_key_schema: &base,
    };
    let rows: Vec<ReadRow> = index.iter().cloned().map(ReadRow::Item).collect();
    let table = table.map(|t| t as &dyn TableItems);
    block_on(read_page_fetching(limit, None, &post, table, |_, _| {
        let rows = rows.clone();
        Box::pin(async move { Ok((rows, None)) })
    }))
    .unwrap()
}

fn pks(page: &PageReadResult) -> Vec<String> {
    page.post.items.as_ref().unwrap().iter().map(pk).collect()
}

/// p1 unchanged, p2 gone, p3 moved to another index key, p4 unchanged.
fn raced() -> (Vec<Item>, Table) {
    let index = vec![
        item("p1", "k1", None),
        item("p2", "k2", None),
        item("p3", "k3", None),
        item("p4", "k4", None),
    ];
    let table = Table::new(vec![
        item("p1", "k1", Some("x")),
        item("p3", "k9", Some("x")),
        item("p4", "k4", Some("y")),
    ]);
    (index, table)
}

#[test]
fn an_unchanged_entry_is_served_from_its_table_item() {
    let index = vec![item("p1", "k1", None)];
    let table = Table::new(vec![item("p1", "k1", Some("x"))]);
    let page = run(&index, Some(&table), None, None);
    assert_eq!(page.post.items.unwrap(), vec![item("p1", "k1", Some("x"))]);
    assert_eq!((page.post.count, page.post.scanned_count), (1, 1));
    assert_eq!(page.table_item_blocks, 1);
}

#[test]
fn a_gone_or_rewritten_entry_is_left_out() {
    let (index, table) = raced();
    let page = run(&index, Some(&table), None, None);
    assert_eq!(pks(&page), ["p1", "p4"]);
    assert_eq!((page.post.count, page.post.scanned_count), (2, 2));
    // Every row read is charged, and so is each item read (p3's included).
    let rows: usize = index.iter().map(item_size_bytes).sum();
    assert_eq!(page.evaluated_bytes, rows);
    assert_eq!(page.table_item_blocks, 3);
    // Each served item carries the index key of the row that named it.
    for it in page.post.items.as_ref().unwrap() {
        let row = index.iter().find(|r| pk(r) == pk(it)).unwrap();
        assert_eq!(it["lk"], row["lk"]);
    }
}

#[test]
fn a_dropped_entry_takes_no_unit_of_the_limit() {
    let (index, table) = raced();
    let page = run(&index, Some(&table), Some(2), None);
    assert_eq!(pks(&page), ["p1", "p4"]);
    let lek = page.post.last_evaluated_key.unwrap();
    assert_eq!(lek, extract_key(&index[3], &lek_schema()));
}

#[test]
fn a_page_whose_last_entries_are_dropped_carries_no_key() {
    let (index, table) = raced();
    let page = run(&index[..3], Some(&table), Some(5), None);
    assert_eq!(pks(&page), ["p1"]);
    assert_eq!(page.post.last_evaluated_key, None);
}

#[test]
fn the_filter_sees_the_fetched_item() {
    let (index, table) = raced();
    // `a` is on the table items only.
    let page = run(&index, Some(&table), None, Some(("a = :v", "y")));
    assert_eq!(pks(&page), ["p4"]);
    assert_eq!((page.post.count, page.post.scanned_count), (1, 2));
    let page = run(&index, None, None, Some(("a = :v", "y")));
    assert_eq!((page.post.count, page.post.scanned_count), (0, 4));
}

#[test]
fn the_items_are_read_a_bounded_window_at_a_time() {
    let index: Vec<Item> = (0..100)
        .map(|i| item(&format!("p{i:03}"), "k", None))
        .collect();
    let table = Table::new(
        index
            .iter()
            .map(|it| item(&pk(it), "k", Some("x")))
            .collect(),
    );
    let page = run(&index, Some(&table), None, None);
    assert_eq!(page.post.count, 100);
    let windows = table.windows.lock().unwrap();
    assert_eq!(windows[0], 1);
    assert!(windows.iter().all(|&w| w <= FETCH_WINDOW), "{windows:?}");
    assert_eq!(windows.iter().sum::<usize>(), 100);
}

#[test]
fn a_scan_page_leaves_out_a_gone_or_rewritten_entry() {
    let (index, table) = raced();
    let page = run_page(&index, Some(&table), None, None, true);
    assert_eq!(pks(&page), ["p1", "p4"]);
    assert_eq!((page.post.count, page.post.scanned_count), (2, 2));
    assert_eq!(page.post.last_evaluated_key, None);
    let page = run_page(&index, Some(&table), Some(2), None, true);
    assert_eq!(pks(&page), ["p1", "p4"]);
    assert_eq!(
        page.post.last_evaluated_key,
        Some(extract_key(&index[3], &lek_schema()))
    );
}

/// The item behind a dropped entry still counts toward the 1 MB: a Scan
/// page that reaches it there ends on that entry, with its key, and returns
/// the entries before it.
#[test]
fn a_scan_page_that_reaches_the_budget_on_a_dropped_entry_ends_there() {
    let (index, _) = raced();
    let mut moved = item("p3", "k9", Some("x"));
    moved.insert("pad".to_owned(), s(&"p".repeat(PAGE_BYTE_BUDGET)));
    let table = Table::new(vec![
        item("p1", "k1", Some("x")),
        moved,
        item("p4", "k4", Some("y")),
    ]);
    let page = run_page(&index, Some(&table), None, None, true);
    assert_eq!(pks(&page), ["p1"]);
    assert_eq!((page.post.count, page.post.scanned_count), (1, 1));
    assert_eq!(
        page.post.last_evaluated_key,
        Some(extract_key(&index[2], &lek_schema()))
    );
}
