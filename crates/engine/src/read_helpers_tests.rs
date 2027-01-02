// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use std::cell::RefCell;
use std::rc::Rc;

use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{AttributeValue, KeyType};

use super::*;
use crate::expression_helpers::parse_optional_filter;

fn block_on<F: std::future::Future>(f: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(f)
}

fn pk_schema() -> Vec<KeySchemaElement> {
    vec![KeySchemaElement {
        attribute_name: "pk".to_owned(),
        key_type: KeyType::Hash,
    }]
}

/// `items` as the rows a read returns.
pub(super) fn rows(items: Vec<Item>) -> Vec<ReadRow> {
    items.into_iter().map(ReadRow::Item).collect()
}

/// `n` items with zero-padded keys and a payload of `payload_bytes`.
fn items(n: usize, payload_bytes: usize) -> Vec<Item> {
    (0..n)
        .map(|i| {
            let mut item = Item::new();
            item.insert("pk".to_owned(), AttributeValue::S(format!("{i:08}")));
            item.insert(
                "payload".to_owned(),
                AttributeValue::S("x".repeat(payload_bytes)),
            );
            item
        })
        .collect()
}

/// An in-memory store that answers `limit + exclusive_start_key` reads
/// the way the backends do (fetch one past the limit to detect more) and
/// records every read it was asked for.
/// Every read the store answered: the cursor's pk and the count asked for.
type Reads = Rc<RefCell<Vec<(Option<String>, i64)>>>;

struct Store {
    items: Vec<Item>,
    reads: Reads,
}

impl Store {
    fn fetch(&self, cursor: Option<&Item>, count: i64) -> BoxedFuture<'static, ReadRowsResult> {
        let cursor_pk = cursor.and_then(|k| match k.get("pk") {
            Some(AttributeValue::S(s)) => Some(s.clone()),
            _ => None,
        });
        self.reads.borrow_mut().push((cursor_pk.clone(), count));
        let start = cursor_pk.map_or(0, |c| {
            self.items
                .iter()
                .position(|it| matches!(it.get("pk"), Some(AttributeValue::S(s)) if *s > c))
                .unwrap_or(self.items.len())
        });
        let want = usize::try_from(count).unwrap_or(0);
        let slice = &self.items[start..(start + want + 1).min(self.items.len())];
        let has_more = slice.len() > want;
        let page: Vec<Item> = slice.iter().take(want).cloned().collect();
        let lek = if has_more {
            page.last().map(|it| extract_key(it, &pk_schema()))
        } else {
            None
        };
        Box::pin(async move { Ok((rows(page), lek)) })
    }
}

fn run(
    store: &Store,
    limit: Option<i64>,
    start: Option<&Item>,
    filter: Option<&Expr>,
) -> PageReadResult {
    let schema = pk_schema();
    let maps = ExpressionMaps::default();
    let post = PostRead {
        filter,
        projection: None,
        maps: &maps,
        lek_key_schema: &schema,
        select: None,
        key_at_budget: false,
        index_proj: None,
        base_key_schema: &schema,
        vector_indexes: &[],
    };
    block_on(read_page(limit, start, &post, |cursor, count| {
        store.fetch(cursor, count)
    }))
    .unwrap()
}

fn store(n: usize, payload_bytes: usize) -> Store {
    Store {
        items: items(n, payload_bytes),
        reads: Rc::new(RefCell::new(Vec::new())),
    }
}

fn pk_of(key: &Item) -> &str {
    match key.get("pk") {
        Some(AttributeValue::S(s)) => s,
        other => panic!("unexpected key {other:?}"),
    }
}

#[test]
fn unlimited_read_of_a_large_table_fetches_only_what_the_page_needs() {
    // 100,000 items of ~4 KB: the page holds about 256 of them.
    let s = store(100_000, 4_000);
    let page = run(&s, None, None, None);
    let items = page.post.items.unwrap();
    // The last item evaluated is the one that brings the page to its end.
    assert!(page.evaluated_bytes >= PAGE_END_BYTES);
    assert!(page.evaluated_bytes < PAGE_END_BYTES + 4_100);
    assert!(items.len() >= 250 && items.len() <= 265, "{}", items.len());
    assert_eq!(
        pk_of(page.post.last_evaluated_key.as_ref().unwrap()),
        pk_of(items.last().unwrap())
    );
    let reads = s.reads.borrow();
    let fetched: i64 = reads.iter().map(|(_, n)| n).sum();
    assert!(reads.len() <= 3, "reads: {reads:?}");
    assert!(fetched < 1_000, "fetched {fetched} items for a 1 MB page");
}

#[test]
fn page_ends_at_the_budget_inside_a_chunk_and_names_the_last_evaluated_item() {
    // 300 KB items: the fourth takes the page past 1 MB and is kept.
    let s = store(10, 300_000);
    let page = run(&s, None, None, None);
    assert_eq!(page.post.scanned_count, 4);
    assert_eq!(page.post.count, 4);
    assert_eq!(
        pk_of(page.post.last_evaluated_key.as_ref().unwrap()),
        "00000003"
    );
    // Resuming from that key yields the next four.
    let next = run(&s, None, page.post.last_evaluated_key.as_ref(), None);
    let next_items = next.post.items.unwrap();
    assert_eq!(pk_of(&next_items[0]), "00000004");
    assert_eq!(next_items.len(), 4);
}

#[test]
fn the_item_that_crosses_the_budget_last_in_the_range_gives_a_key_to_a_scan_only() {
    // Measured 2026-12-18: a Query whose key condition closes the range on
    // the crossing item (sk <= k03) returns no key, a Scan returns one. A
    // Query of an open range that ends there varies on the service.
    let s = store(4, 300_000);
    let schema = pk_schema();
    let maps = ExpressionMaps::default();
    for scan in [false, true] {
        let post = PostRead {
            filter: None,
            projection: None,
            maps: &maps,
            lek_key_schema: &schema,
            select: None,
            key_at_budget: scan,
            index_proj: None,
            base_key_schema: &schema,
            vector_indexes: &[],
        };
        let page = block_on(read_page(None, None, &post, |c, n| s.fetch(c, n))).unwrap();
        assert_eq!(page.post.count, 4);
        assert_eq!(page.post.last_evaluated_key.is_some(), scan);
    }
}

#[test]
fn a_crossing_item_at_the_end_of_a_chunk_keeps_the_key_while_storage_has_more() {
    // 129 items of about 8.2 KB: the 128th, the last row of the first
    // chunk, takes the page past 1 MB and the 129th is still in storage.
    let s = store(129, 8_200);
    let page = run(&s, None, None, None);
    assert_eq!(page.post.scanned_count, 128);
    assert_eq!(
        pk_of(page.post.last_evaluated_key.as_ref().unwrap()),
        "00000127"
    );
    let next = run(&s, None, page.post.last_evaluated_key.as_ref(), None);
    assert_eq!(next.post.scanned_count, 1);
    assert!(next.post.last_evaluated_key.is_none());
}

#[test]
fn a_limit_reached_on_the_crossing_item_returns_a_key() {
    // Limit 4 over four items of 300 KB: the fourth is the crossing item
    // and the last row. The Limit rule gives the key, as for small items.
    let s = store(4, 300_000);
    let page = run(&s, Some(4), None, None);
    assert_eq!(page.post.scanned_count, 4);
    assert_eq!(
        pk_of(page.post.last_evaluated_key.as_ref().unwrap()),
        "00000003"
    );
    let more = run(&s, Some(5), None, None);
    assert!(more.post.last_evaluated_key.is_none());
}

#[test]
fn a_page_ends_on_the_item_that_brings_it_to_its_end_bytes() {
    for (total, scanned) in [(PAGE_END_BYTES, 2), (PAGE_END_BYTES - 1, 3)] {
        let two = items(2, 0);
        let first = item_size_bytes(&two[0]);
        let mut filler = items(1, total - first - item_size_bytes(&two[1]));
        filler[0].insert("pk".to_owned(), AttributeValue::S("00000001".to_owned()));
        let all = vec![two[0].clone(), filler.remove(0), items(3, 0)[2].clone()];
        assert_eq!(item_size_bytes(&all[0]) + item_size_bytes(&all[1]), total);
        let s = Store {
            items: all,
            reads: Rc::default(),
        };
        let page = run(&s, None, None, None);
        assert_eq!(page.post.scanned_count, scanned, "{total}");
    }
}

#[test]
fn a_page_whose_items_all_fail_the_filter_ends_at_the_budget_with_a_key() {
    let s = store(1_000, 4_000);
    let filter =
        parse_optional_filter(Some("payload = :nomatch"), &LimitsConfig::default(), true).unwrap();
    let mut values = HashMap::new();
    values.insert(":nomatch".to_owned(), AttributeValue::S("never".to_owned()));
    let maps = crate::expression_helpers::build_expression_maps(None, Some(&values));
    let schema = pk_schema();
    let post = PostRead {
        filter: filter.as_ref(),
        projection: None,
        maps: &maps,
        lek_key_schema: &schema,
        select: None,
        key_at_budget: false,
        index_proj: None,
        base_key_schema: &schema,
        vector_indexes: &[],
    };
    let page = block_on(read_page(None, None, &post, |c, n| s.fetch(c, n))).unwrap();
    assert_eq!(page.post.count, 0);
    assert!(page.post.items.unwrap().is_empty());
    assert!(page.evaluated_bytes >= PAGE_END_BYTES);
    assert!(page.post.scanned_count < 1_000, "scanned the whole table");
    assert!(page.post.last_evaluated_key.is_some());
}

#[test]
fn limit_pages_end_at_the_limit_with_a_key_and_the_tail_page_without() {
    let s = store(20, 10);
    let p1 = run(&s, Some(7), None, None);
    assert_eq!(p1.post.count, 7);
    assert_eq!(
        pk_of(p1.post.last_evaluated_key.as_ref().unwrap()),
        "00000006"
    );
    let p2 = run(&s, Some(7), p1.post.last_evaluated_key.as_ref(), None);
    assert_eq!(
        pk_of(p2.post.last_evaluated_key.as_ref().unwrap()),
        "00000013"
    );
    let p3 = run(&s, Some(7), p2.post.last_evaluated_key.as_ref(), None);
    assert_eq!(p3.post.count, 6);
    assert!(p3.post.last_evaluated_key.is_none());
    // Exactly the limit: the service returns a key here and an empty page
    // after it, because it stops at Limit without looking past it.
    let exact = run(&s, Some(20), None, None);
    assert_eq!(exact.post.count, 20);
    assert_eq!(
        pk_of(exact.post.last_evaluated_key.as_ref().unwrap()),
        "00000019"
    );
    let tail = run(&s, Some(20), exact.post.last_evaluated_key.as_ref(), None);
    assert_eq!(tail.post.count, 0);
    assert!(tail.post.last_evaluated_key.is_none());
    // Storage was never asked for more than the limit.
    assert!(s.reads.borrow().iter().all(|(_, n)| *n <= 20));
}

#[test]
fn small_items_are_read_in_growing_chunks_until_the_budget_fills() {
    // 100 byte items: about 9,000 fit in a page.
    let s = store(50_000, 80);
    let page = run(&s, None, None, None);
    assert!(page.evaluated_bytes >= PAGE_END_BYTES);
    assert!(page.evaluated_bytes < PAGE_END_BYTES + 200);
    let reads = s.reads.borrow();
    assert_eq!(reads[0].1, FIRST_CHUNK);
    assert!(
        reads[1..]
            .iter()
            .all(|(_, n)| (MIN_CHUNK..=MAX_CHUNK).contains(n))
    );
    assert!(reads.len() < 40, "{} reads for one page", reads.len());
    // Each read after the first starts where the previous one ended.
    assert!(reads[1].0.is_some());
}

#[test]
fn exhausting_storage_returns_no_key_and_evaluates_everything() {
    let s = store(300, 100);
    let page = run(&s, None, None, None);
    assert_eq!(page.post.count, 300);
    assert_eq!(page.post.scanned_count, 300);
    assert!(page.post.last_evaluated_key.is_none());
    assert_eq!(
        page.evaluated_bytes,
        items(300, 100).iter().map(item_size_bytes).sum::<usize>()
    );
}

#[test]
fn count_select_reports_matches_without_items() {
    let s = store(50, 100);
    let schema = pk_schema();
    let maps = ExpressionMaps::default();
    let select = Select::Count;
    let post = PostRead {
        filter: None,
        projection: None,
        maps: &maps,
        lek_key_schema: &schema,
        select: Some(&select),
        key_at_budget: false,
        index_proj: None,
        base_key_schema: &schema,
        vector_indexes: &[],
    };
    let page = block_on(read_page(None, None, &post, |c, n| s.fetch(c, n))).unwrap();
    assert!(page.post.items.is_none());
    assert_eq!(page.post.count, 50);
    assert_eq!(page.post.scanned_count, 50);
}

/// A storage page that does not move the cursor is an error, never a loop.
fn run_with_fetch<F>(fetch: F) -> Result<PageReadResult, DynamoDbError>
where
    F: FnMut(Option<&Item>, i64) -> BoxedFuture<'static, ReadRowsResult>,
{
    let schema = pk_schema();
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
    block_on(read_page(None, None, &post, fetch))
}

#[test]
fn empty_page_that_claims_more_is_an_error_not_a_loop() {
    let calls = Rc::new(RefCell::new(0));
    let c = calls.clone();
    let err = run_with_fetch(move |_, _| {
        *c.borrow_mut() += 1;
        let key = items(1, 1)[0].clone();
        Box::pin(async move { Ok((Vec::new(), Some(key))) })
    });
    assert!(matches!(err, Err(DynamoDbError::InternalServerError(_))));
    assert_eq!(*calls.borrow(), 1);
}

#[test]
fn repeated_page_is_an_error_not_a_loop() {
    let calls = Rc::new(RefCell::new(0));
    let c = calls.clone();
    let err = run_with_fetch(move |_, _| {
        *c.borrow_mut() += 1;
        let page = items(3, 10);
        let key = extract_key(&page[2], &pk_schema());
        Box::pin(async move { Ok((rows(page), Some(key))) })
    });
    assert!(matches!(err, Err(DynamoDbError::InternalServerError(_))));
    // The first page advances from None; the second repeats it and stops.
    assert_eq!(*calls.borrow(), 2);
}

/// A backend that ignores the requested count cannot push a page past Limit.
#[test]
fn over_returning_backend_cannot_exceed_limit() {
    let schema = pk_schema();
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
    let page = block_on(read_page(Some(3), None, &post, |_, _| {
        let page = items(10, 10);
        let key = extract_key(&page[9], &pk_schema());
        Box::pin(async move { Ok((rows(page), Some(key))) })
    }))
    .unwrap();
    assert_eq!(page.post.count, 3);
    assert_eq!(page.post.scanned_count, 3);
    assert_eq!(
        pk_of(page.post.last_evaluated_key.as_ref().unwrap()),
        "00000002"
    );
}
