// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! What a request body costs in memory before the caller is authenticated
//! (#1416).
//!
//! The crate's test binary counts, per thread, the bytes the thread has
//! allocated and not freed, so a test reads the peak of its own work whatever
//! the other tests do. It counts requested bytes, not resident memory.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use crate::request_parse::{check_before_authentication, nesting_depth, parse_request_value};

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

#[test]
fn a_wide_array_costs_no_tree_before_authentication() {
    let body = wide_array(4 * 1024 * 1024);
    let depth = nesting_depth(&body);
    assert_eq!(depth, 1);

    // The check the handler makes must not hold memory in proportion to the
    // body.
    let (answer, check_peak) = peak_of(|| check_before_authentication(&body, depth));
    answer.expect("a valid body passes");

    // The parse after authentication builds the tree: the same body, for
    // comparison, so the bound is tied to what a tree costs here.
    let (tree, parse_peak) = peak_of(|| parse_request_value(&body, depth).unwrap());
    drop(tree);

    println!(
        "wide array, {} bytes: check peak {check_peak} bytes, parse peak {parse_peak} bytes",
        body.len()
    );
    assert!(
        parse_peak > 8 * body.len(),
        "the tree is the cost this test guards against: {parse_peak}"
    );
    assert!(
        check_peak < body.len() / 100,
        "the pre-authentication check held {check_peak} bytes for a {} byte body",
        body.len()
    );
}

#[test]
fn a_wide_object_costs_no_tree_before_authentication() {
    let mut body = b"{\"k0\":1".to_vec();
    let mut i = 1_usize;
    while body.len() < 2 * 1024 * 1024 {
        body.extend_from_slice(format!(",\"k{i}\":\"v\"").as_bytes());
        i += 1;
    }
    body.push(b'}');
    let depth = nesting_depth(&body);
    let (answer, peak) = peak_of(|| check_before_authentication(&body, depth));
    answer.expect("a valid body passes");
    assert!(
        peak < body.len() / 100,
        "the check held {peak} bytes for a {} byte body",
        body.len()
    );
}
