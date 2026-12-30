// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What a request body costs in memory before the caller is authenticated
//! (#1416).
//!
//! The crate's test binary counts, per thread, the bytes the thread has
//! allocated and not freed, so a test reads the peak of its own work whatever
//! the other tests do. It counts requested bytes, not resident memory.
//!
//! The count is per thread, so the tests see a tree built on the calling
//! thread and do not see one built on another thread. A tree built in
//! `std::thread::scope` inside the check, or with `spawn_blocking` in the
//! handler above the check, passes every test here. The handler test runs on a
//! `current_thread` runtime so that the handler's own work stays on the test
//! thread.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{ConnectInfo, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, Uri};
use extenddb_core::error::DynamoDbError;
use extenddb_storage::server_components::ServerComponentsOptions;

use crate::request_parse::{check_before_authentication, nesting_depth, parse_request_value};
use crate::{AppState, CachedAuthzStore, CachedTableKeyInfoStore};

/// The system allocator, counting per thread.
struct Counting;

thread_local! {
    static LIVE: Cell<isize> = const { Cell::new(0) };
    static PEAK: Cell<isize> = const { Cell::new(0) };
}

fn add(bytes: isize) {
    // `try_with`: the counters may be gone while a thread exits.
    let _ = LIVE.try_with(|live| {
        let now = live.get() + bytes;
        live.set(now);
        let _ = PEAK.try_with(|peak| peak.set(peak.get().max(now)));
    });
}

// SAFETY: every call is forwarded to `System` unchanged; the counters are
// thread-local cells that allocate nothing.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        add(layout.size() as isize);
        // SAFETY: forwarded with the caller's layout.
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        add(-(layout.size() as isize));
        // SAFETY: `ptr` came from `System` with this layout.
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        add(new_size as isize - layout.size() as isize);
        // SAFETY: forwarded with the caller's pointer and layout.
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static COUNTING: Counting = Counting;

/// Peak heap growth of `work` on this thread, in bytes.
fn peak_of<T>(work: impl FnOnce() -> T) -> (T, usize) {
    let base = LIVE.get();
    PEAK.set(base);
    let out = work();
    let peak = usize::try_from(PEAK.get() - base).unwrap_or(0);
    (out, peak)
}

/// `[1,1,...,1]` of about `bytes` bytes.
fn wide_array(bytes: usize) -> Vec<u8> {
    let mut body = b"[1".to_vec();
    while body.len() + 2 < bytes {
        body.extend_from_slice(b",1");
    }
    body.push(b']');
    body
}

/// `{"k0":1,"k1":"v",...}` of about `bytes` bytes.
fn wide_object(bytes: usize) -> Vec<u8> {
    let mut body = b"{\"k0\":1".to_vec();
    let mut i = 1_usize;
    while body.len() < bytes {
        body.extend_from_slice(format!(",\"k{i}\":\"v\"").as_bytes());
        i += 1;
    }
    body.push(b'}');
    body
}

/// `leaf` as the text of `levels` raw values, one inside the other:
/// `{"$serde_json::private::RawValue":"<text>"}`, where `<text>` is the level
/// below as a JSON string. Each level escapes the quotes and backslashes of
/// every level below it, so the wrappers double in size at each level and the
/// leaf is written once, as it is.
pub(crate) fn raw_wrapped(levels: usize, leaf: &[u8]) -> Vec<u8> {
    let mut text = leaf.to_vec();
    for _ in 0..levels {
        let mut escaped = Vec::with_capacity(text.len() + 64);
        for &b in &text {
            if b == b'"' || b == b'\\' {
                escaped.push(b'\\');
            }
            escaped.push(b);
        }
        text = [
            br#"{"$serde_json::private::RawValue":""#.as_slice(),
            &escaped,
            br#""}"#,
        ]
        .concat();
    }
    text
}

/// The check holds under 1% of the body. Measured: 0 bytes for both bodies
/// below.
const CHECK_BOUND_DIVISOR: usize = 100;

/// The tree of the same body holds at least this many times the body, so the
/// test fails if the bodies stop being what it guards against. Measured: the
/// array's tree is 16 times its body (`Vec` doubles to a power of two, so the
/// figure is exact for this size and moves with it) and the object's tree is
/// 8 times its body. The floor is half of the smaller figure.
const TREE_FLOOR_FACTOR: usize = 4;

/// Check that the pre-authentication check of `body` holds no tree, and that
/// the parse of the same body does.
fn assert_no_tree_before_authentication(label: &str, body: &[u8]) {
    let depth = nesting_depth(body);
    let (answer, check_peak) = peak_of(|| check_before_authentication(body, depth));
    answer.expect("a valid body passes");

    let (tree, parse_peak) = peak_of(|| parse_request_value(body, depth).unwrap());
    drop(tree);

    println!(
        "{label}, {} bytes: check peak {check_peak} bytes, parse peak {parse_peak} bytes",
        body.len()
    );
    assert!(
        parse_peak >= TREE_FLOOR_FACTOR * body.len(),
        "the tree is the cost this test guards against: {parse_peak}"
    );
    assert!(
        check_peak < body.len() / CHECK_BOUND_DIVISOR,
        "the pre-authentication check held {check_peak} bytes for a {} byte body",
        body.len()
    );
}

#[test]
fn a_wide_array_costs_no_tree_before_authentication() {
    let body = wide_array(4 * 1024 * 1024);
    assert_eq!(nesting_depth(&body), 1);
    assert_no_tree_before_authentication("wide array", &body);
}

#[test]
fn a_wide_object_costs_no_tree_before_authentication() {
    assert_no_tree_before_authentication("wide object", &wide_object(2 * 1024 * 1024));
}

/// The most the check holds for a body that has raw values, as a multiple of
/// the body, when no retry runs. The caller holds the body and it is not
/// counted. A string with escapes fills the parser's scratch buffer, which
/// grows by doubling and so can hold up to twice the string, and the text of a
/// raw value is copied out of the buffer. That is about three copies, and the
/// factor leaves room for the buffer's spare room. It does not grow with the
/// levels of raw values.
const RAW_TEXT_FACTOR: usize = 4;

/// The most the check holds, as a multiple of the body, when the retry of
/// `rewrite_numbers` runs on a text that also fills the scratch buffer. The
/// retry copies the text and the scratch buffer holds a string with escapes,
/// and the copy and the buffer each grow by doubling, so this is about six
/// copies. Measured: 5.00 times the body at 1 level, 6.00 at 2 and 3 levels,
/// and 5.43 for 16 levels around an array with a body that needs the retry.
/// It does not grow with the levels of raw values.
const RETRY_FACTOR: usize = 7;

/// Check that the check holds at most `factor` copies of `body`.
fn assert_copies_within(label: &str, body: &[u8], factor: usize) -> usize {
    let depth = nesting_depth(body);
    let (answer, peak) = peak_of(|| check_before_authentication(body, depth));
    answer.expect("a valid body passes");
    println!(
        "{label}, {} bytes: check peak {peak} bytes ({:.2} times the body)",
        body.len(),
        peak as f64 / body.len() as f64
    );
    assert!(
        peak <= factor * body.len(),
        "the check held {peak} bytes for a {} byte body",
        body.len()
    );
    peak
}

/// Check that the check holds at most [`RAW_TEXT_FACTOR`] copies of `body`.
fn assert_bounded_copies(label: &str, body: &[u8]) {
    assert_copies_within(label, body, RAW_TEXT_FACTOR);
}

#[test]
fn an_escaped_raw_value_text_costs_no_tree() {
    // One level: the text of a raw value that is a 2 MiB array of numbers and
    // ends in a string, so the quotes of the string are escapes in the body.
    // The scratch buffer holds the text once and the owned text is a second
    // copy. A tree of this array is 16 times its text, so a check that builds
    // one fails the bound.
    let mut leaf = wide_array(2 * 1024 * 1024);
    leaf.truncate(leaf.len() - 1);
    leaf.extend_from_slice(b",\"a\"]");
    let body = raw_wrapped(1, &leaf);
    assert_bounded_copies("one raw value", &body);
}

#[test]
fn raw_values_inside_raw_values_cost_no_copy_for_each_level() {
    // 16 levels around a 1 MiB array. The wrappers double in size at each
    // level, so the body is about 3.4 MiB. Each level used to hold the text
    // of the level below while it read it, so the peak grew with the levels.
    let body = raw_wrapped(16, &wide_array(1024 * 1024));
    assert_bounded_copies("16 raw values in each other", &body);
}

#[test]
fn many_raw_values_in_one_array_cost_no_more_than_the_body() {
    // The texts wait for their turn, so 1 MiB of small raw values holds the
    // texts and the list that holds them, each a small allocation. Each text
    // is an array of 16 numbers, so a check that builds a tree holds several
    // times the body and fails the bound.
    let mut body = b"[".to_vec();
    while body.len() < 1024 * 1024 {
        body.extend_from_slice(
            br#"{"$serde_json::private::RawValue":"[1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1]"},"#,
        );
    }
    body.extend_from_slice(b"1]");
    assert_bounded_copies("a raw value in an array, many times", &body);
}

/// An array of `levels` raw values around a 2 MiB string that ends in an
/// escape, followed by the number `01`. The body needs the retry of
/// `rewrite_numbers`, and the string fills the scratch buffer.
fn retry_raw_text(levels: usize) -> Vec<u8> {
    let mut leaf = b"[\"".to_vec();
    while leaf.len() < 2 * 1024 * 1024 {
        leaf.extend_from_slice(b"aaaaaaaa");
    }
    leaf.extend_from_slice(b"\\n\"]");
    let mut body = b"[".to_vec();
    body.extend_from_slice(&raw_wrapped(levels, &leaf));
    body.extend_from_slice(b",01]");
    body
}

#[test]
fn the_retry_of_a_raw_value_text_holds_at_most_six_copies() {
    // The body has a leading zero, so it is read twice: the retry copies it,
    // and the raw value's string has an escape near the end, so the scratch
    // buffer holds the whole string. The copy and the buffer each grow by
    // doubling.
    for levels in [1, 2, 3] {
        let body = retry_raw_text(levels);
        let peak =
            assert_copies_within(&format!("{levels} raw values, retry"), &body, RETRY_FACTOR);
        // The case must stay one that goes past the four copies of
        // `RAW_TEXT_FACTOR`, or the sentences would not need six.
        assert!(
            peak > RAW_TEXT_FACTOR * body.len(),
            "the retry case held {peak} bytes for a {} byte body",
            body.len()
        );
    }
}

#[test]
fn the_retry_of_a_body_around_raw_values_holds_at_most_six_copies() {
    // 16 levels around a 1 MiB array, and a second member `01` in the outer
    // array, so the whole body is read, refused and read again after the
    // rewrite.
    let mut body = raw_wrapped(16, &wide_array(1024 * 1024));
    body.insert(0, b'[');
    body.extend_from_slice(b",01]");
    assert_copies_within("16 raw values, retry of the body", &body, RETRY_FACTOR);
}

/// The most the check holds, as a multiple of the body, for a body whose
/// retry rewrites both a leading zero and every capacity figure in it. The
/// copy of `rewrite_numbers` and the copy of the capacity rewrite, at most
/// about 1.8 times the body, are alive together, and each grows by doubling.
const CAPACITY_RETRY_FACTOR: usize = 6;

/// The most the check holds, as a multiple of the body, for one object of
/// the shortest distinct names. Measured: 3.00 times the body. Whole names
/// in the repeat set instead of hashes held 4.93 times.
const WIDE_OBJECT_FACTOR: usize = 4;

#[test]
fn the_retry_of_capacity_figures_holds_a_bounded_copy() {
    // The shortest figure the rewrite writes longer, `1e309`, after the
    // shortest key, in 2 MiB of members, and a `01` that needs the first
    // rewrite too.
    let mut body = b"[".to_vec();
    while body.len() < 2 * 1024 * 1024 {
        body.extend_from_slice(b"{\"ReadCapacityUnits\":1e309},");
    }
    body.extend_from_slice(b"01]");
    assert_copies_within("capacity figures, retry", &body, CAPACITY_RETRY_FACTOR);
}

#[test]
fn the_retry_of_capacity_figures_in_one_wide_object_holds_a_bounded_copy() {
    // The names of an open object are kept as hashes to find a repeat: the
    // shortest distinct names, one after another in one object.
    let mut body = b"{\"ReadCapacityUnits\":1e309".to_vec();
    let mut n = 0u32;
    while body.len() < 2 * 1024 * 1024 {
        body.extend_from_slice(format!(",\"{n:x}\":0").as_bytes());
        n += 1;
    }
    body.extend_from_slice(b",\"z\":01}");
    assert_copies_within(
        "capacity figure in a wide object, retry",
        &body,
        WIDE_OBJECT_FACTOR,
    );
}

/// An authentication provider that knows no caller.
pub(crate) struct NoCaller;

#[async_trait::async_trait]
impl extenddb_auth::AuthProvider for NoCaller {
    async fn authenticate(
        &self,
        _headers: &HeaderMap,
        _body: &[u8],
    ) -> Result<extenddb_auth::AuthIdentity, DynamoDbError> {
        Err(DynamoDbError::missing_authentication_token())
    }
}

/// A server on an in-memory SQLite catalog whose callers are all refused.
async fn refusing_server() -> Arc<AppState> {
    server_with(Arc::new(NoCaller)).await
}

/// A server on an in-memory SQLite catalog that authenticates with `auth`.
pub(crate) async fn server_with(auth: Arc<dyn extenddb_auth::AuthProvider>) -> Arc<AppState> {
    let config = extenddb_storage_sqlite::SqliteConfig {
        path: ":memory:".to_owned(),
        pool_size: 1,
    };
    let components = (extenddb_storage_sqlite::backend().server_components)(
        &config,
        "us-east-1",
        ServerComponentsOptions::default(),
    )
    .await
    .expect("an in-memory catalog opens");
    let storage = components.engine;
    let catalog = components.catalog_store;
    let table_key_info_cache = Arc::new(CachedTableKeyInfoStore::new(
        storage.clone(),
        extenddb_cache::SwrCacheConfig {
            name: "table_key_info",
            ..extenddb_cache::SwrCacheConfig::default()
        },
    ));
    let authz: Arc<dyn extenddb_storage::authorization_store::AuthorizationStore> = catalog.clone();
    Arc::new(AppState {
        storage,
        backup_runtime: Arc::new(extenddb_engine::BackupRuntime::new(1)),
        auth,
        limits: Arc::default(),
        region: Arc::from("us-east-1"),
        server_addr: "localhost:8000".to_owned(),
        catalog_store: Some(catalog),
        version_info: Arc::from("test"),
        metrics: Arc::default(),
        tls_enabled: false,
        request_timeout: Duration::from_secs(30),
        dev_mode: false,
        dev_allowed_hosts: Arc::from(Vec::new()),
        import_paths: Arc::from(Vec::new()),
        export_paths: Arc::from(Vec::new()),
        throttle: Arc::default(),
        auth_cache: extenddb_auth::AuthCacheRegistry::empty()
            .with_table_key_info_invalidator(table_key_info_cache.clone()),
        authz_cache: Arc::new(CachedAuthzStore::pass_through(authz, Default::default())),
        table_key_info_cache,
        config_entries: Vec::new(),
        docs_store: None,
        request_observer: None,
        admission: crate::registration::Admission::default(),
    })
}

/// The handler on `body`: the status, the answer's error type and the peak
/// heap growth of the call on this thread. The handler runs on this thread
/// because the test runtime is `current_thread`.
async fn handler_peak(state: &Arc<AppState>, body: &[u8]) -> (StatusCode, String, usize) {
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-amz-target",
        HeaderValue::from_static("DynamoDB_20120810.PutItem"),
    );
    let body = Bytes::copy_from_slice(body);
    let base = LIVE.get();
    PEAK.set(base);
    let response = crate::handler::handle_request(
        State(state.clone()),
        Uri::from_static("/"),
        ConnectInfo("127.0.0.1:1".parse().unwrap()),
        headers,
        Ok(body),
    )
    .await;
    let peak = usize::try_from(PEAK.get() - base).unwrap_or(0);
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let answer: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let error = answer["__type"].as_str().unwrap_or_default().to_owned();
    (status, error, peak)
}

/// An unauthenticated wide array that reaches the handler is refused at
/// authentication without a tree, with and without a request observer. This
/// test fails when `handle_request` parses the body before `authenticate`
/// again on either path.
#[tokio::test]
async fn the_handler_builds_no_tree_before_authenticating() {
    struct Nop;
    impl crate::extensions::RequestObserver for Nop {
        fn on_response(&self, _: crate::extensions::RequestRecord) {}
    }
    let body = wide_array(4 * 1024 * 1024);
    for observed in [false, true] {
        let mut state = refusing_server().await;
        if observed {
            Arc::get_mut(&mut state)
                .expect("only reference")
                .request_observer = Some(Arc::new(Nop));
        }
        let (status, error, peak) = handler_peak(&state, &body).await;
        println!(
            "handler, observer {observed}, wide array, {} bytes: {status} {error}, peak {peak} bytes",
            body.len()
        );
        assert_eq!(status, StatusCode::BAD_REQUEST, "observer {observed}");
        assert!(
            error.ends_with("MissingAuthenticationTokenException"),
            "observer {observed}: {error}"
        );
        // The body is copied into `Bytes` before the counter starts, so the
        // handler holds almost nothing of its own. A tree of this body is
        // 64 MiB.
        assert!(
            peak < body.len() / 4,
            "observer {observed}: the handler held {peak} bytes for a {} byte body before it refused the caller",
            body.len()
        );
    }
}
