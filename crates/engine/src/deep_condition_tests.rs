// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Conditions of many terms keep the stack shallow: a legacy `Expected` map
//! and a legacy `ScanFilter` or `QueryFilter` map are desugared, and a
//! `ConditionExpression` joined by AND or OR is parsed and run through the
//! parser's validation walks; each is then evaluated and dropped on a thread
//! with a 256 KiB stack.
//!
//! The service answers an `Expected` map of 130,000 entries and a
//! `ScanFilter` or `QueryFilter` map of 200,000 entries (measured 2026-12-10,
//! us-east-1, twice each). A chain nested once per term overflowed a 32 MiB
//! request thread at 100,000 entries and aborted the server. A stack overflow
//! aborts the whole process, so each case runs in a child process of this
//! test binary, and the parent fails when the child dies, runs past its
//! deadline or does not run exactly one test, instead of losing the test
//! runner.

use std::collections::{BTreeMap, HashMap};
use std::io::{Read, Write};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use extenddb_core::expression::{Expr, evaluate_condition};
use extenddb_core::limits::LimitsConfig;
use extenddb_core::types::{
    AttributeValue, Condition, ConditionalOperator, ExpectedAttributeValue,
};

use crate::expression_helpers::resolve_condition;
use crate::legacy_filter::desugar_filter;

const CHILD: &str = "EXTENDDB_TEST_DEEP_CONDITION_CHILD";

/// Far below a request thread's stack: a tree nested once per term
/// overflows it within a few thousand terms.
const SMALL_STACK: usize = 256 * 1024;

/// How long the parent waits for a child before it kills it.
const CHILD_DEADLINE: Duration = Duration::from_secs(120);

/// How long a child runs before it ends itself, inside [`CHILD_DEADLINE`],
/// so a child whose parent was killed does not run on. The variable
/// [`CHILD_SELF_DEADLINE_VAR`] sets it in seconds, for a check of the
/// watchdog itself.
const CHILD_SELF_DEADLINE: Duration = Duration::from_secs(100);
const CHILD_SELF_DEADLINE_VAR: &str = "EXTENDDB_TEST_DEEP_CONDITION_CHILD_DEADLINE_S";

/// Read `pipe` to the end on a thread of its own, so a child that writes
/// more than a pipe buffer does not block.
fn drain(pipe: impl std::io::Read + Send + 'static) -> std::thread::JoinHandle<String> {
    std::thread::spawn(move || {
        let mut text = String::new();
        let _ = std::io::BufReader::new(pipe).read_to_string(&mut text);
        text
    })
}

/// Run the test `name` of this module in a child process and fail unless it
/// exits successfully within [`CHILD_DEADLINE`] after running exactly one
/// test. The path comes from `module_path!()`, so a moved or renamed module
/// still selects the test, and a `name` that selects nothing runs no test
/// and fails here.
fn run_in_child(name: &str) {
    let module = module_path!()
        .split_once("::")
        .map_or(module_path!(), |(_, rest)| rest);
    let path = format!("{module}::{name}");
    let mut child = Command::new(std::env::current_exe().expect("test binary"))
        .args(["--exact", &path, "--nocapture", "--test-threads=1"])
        .env(CHILD, name)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn the child test");
    let stdout = drain(child.stdout.take().expect("child stdout"));
    let stderr = drain(child.stderr.take().expect("child stderr"));
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait for the child") {
            break status;
        }
        if started.elapsed() > CHILD_DEADLINE {
            let _ = child.kill();
            let _ = child.wait();
            panic!("{name}: the child ran past {CHILD_DEADLINE:?}");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let stdout = stdout.join().expect("child stdout reader");
    let stderr = stderr.join().expect("child stderr reader");
    assert!(status.success(), "{name}: the child {status}\n{stderr}");
    assert!(
        stdout.contains("test result: ok. 1 passed"),
        "{name}: the child ran no test as {path}\n{stdout}"
    );
}

/// Whether this process is the child for `name`; the work runs only there.
/// In the child, a watchdog ends the process after [`CHILD_SELF_DEADLINE`].
fn is_child(name: &str) -> bool {
    let child = std::env::var(CHILD).is_ok_and(|v| v == name);
    if child {
        let deadline = std::env::var(CHILD_SELF_DEADLINE_VAR)
            .ok()
            .and_then(|s| s.parse().ok())
            .map_or(CHILD_SELF_DEADLINE, Duration::from_secs);
        std::thread::spawn(move || {
            std::thread::sleep(deadline);
            // The parent may be gone and its pipe closed: a failed write must
            // not stop the exit, as `eprintln!` would by panicking.
            let _ = writeln!(std::io::stderr(), "the child ran past {deadline:?}");
            std::process::exit(124);
        });
    }
    child
}

/// Run `work` on a thread with [`SMALL_STACK`] of stack.
fn on_small_stack(work: impl FnOnce() + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(SMALL_STACK)
        .spawn(work)
        .expect("spawn the small-stack thread")
        .join()
        .expect("the small-stack thread");
}

/// The number of levels below `expr`, counted without recursion.
fn depth(expr: &Expr) -> usize {
    let mut deepest = 0;
    let mut stack = vec![(expr, 1)];
    while let Some((node, level)) = stack.pop() {
        deepest = deepest.max(level);
        if let Expr::And(l, r) | Expr::Or(l, r) = node {
            stack.push((l, level + 1));
            stack.push((r, level + 1));
        }
    }
    deepest
}

/// `expr` joins `count` terms in a balanced tree: one level per halving.
fn assert_balanced(expr: &Expr, count: usize) {
    let bound = 1 + count.next_power_of_two().trailing_zeros() as usize;
    assert_eq!(depth(expr), bound, "{count} terms");
}

fn s(v: &str) -> AttributeValue {
    AttributeValue::S(v.to_owned())
}

fn item() -> BTreeMap<String, AttributeValue> {
    BTreeMap::from([("pk".to_owned(), s("p")), ("a000000".to_owned(), s("v"))])
}

/// `count` entries `aNNNNNN EQ "x"`, except `a000000 EQ "v"`, which the item
/// holds.
fn expected_map(count: usize) -> HashMap<String, ExpectedAttributeValue> {
    (0..count)
        .map(|i| {
            let value = if i == 0 { "v" } else { "x" };
            let entry = ExpectedAttributeValue {
                value: Some(s(value)),
                exists: None,
                comparison_operator: Some("EQ".to_owned()),
                attribute_value_list: None,
            };
            (format!("a{i:06}"), entry)
        })
        .collect()
}

fn filter_map(count: usize) -> HashMap<String, Condition> {
    (0..count)
        .map(|i| {
            let value = if i == 0 { "v" } else { "x" };
            let condition = Condition {
                comparison_operator: "EQ".to_owned(),
                attribute_value_list: vec![s(value)],
            };
            (format!("a{i:06}"), condition)
        })
        .collect()
}

/// Desugar an `Expected` map of `count` entries joined by `op`, evaluate it
/// against an item holding only the first entry's value, and drop it.
fn expected_case(count: usize, op: ConditionalOperator, holds: bool) {
    on_small_stack(move || {
        let expected = expected_map(count);
        let (condition, maps) = resolve_condition(
            None,
            None,
            None,
            Some(&expected),
            Some(op),
            &LimitsConfig::default(),
        )
        .expect("the Expected map desugars");
        let condition = condition.expect("a condition");
        assert_eq!(
            evaluate_condition(&condition, &item(), &maps).unwrap(),
            holds
        );
        assert_balanced(&condition, count);
    });
}

#[test]
fn expected_map_of_130000_entries_or_keeps_the_stack_shallow() {
    const NAME: &str = "expected_map_of_130000_entries_or_keeps_the_stack_shallow";
    if !is_child(NAME) {
        return run_in_child(NAME);
    }
    expected_case(130_000, ConditionalOperator::Or, true);
}

#[test]
fn expected_map_of_130000_entries_and_keeps_the_stack_shallow() {
    const NAME: &str = "expected_map_of_130000_entries_and_keeps_the_stack_shallow";
    if !is_child(NAME) {
        return run_in_child(NAME);
    }
    expected_case(130_000, ConditionalOperator::And, false);
}

#[test]
fn filter_map_of_200000_entries_keeps_the_stack_shallow() {
    const NAME: &str = "filter_map_of_200000_entries_keeps_the_stack_shallow";
    if !is_child(NAME) {
        return run_in_child(NAME);
    }
    on_small_stack(|| {
        let filter = filter_map(200_000);
        for (op, holds) in [
            (ConditionalOperator::Or, true),
            (ConditionalOperator::And, false),
        ] {
            let (condition, maps) =
                desugar_filter(&filter, op, "scanFilter").expect("the filter desugars");
            assert_eq!(
                evaluate_condition(&condition, &item(), &maps).unwrap(),
                holds
            );
            assert_balanced(&condition, 200_000);
        }
    });
}

/// A `ConditionExpression` of 100,000 terms, under size, token, operator and
/// resolved size limits an operator raised to admit it; the default 4096 bytes admit about 500.
#[test]
fn condition_expression_of_100000_terms_keeps_the_stack_shallow() {
    const NAME: &str = "condition_expression_of_100000_terms_keeps_the_stack_shallow";
    if !is_child(NAME) {
        return run_in_child(NAME);
    }
    on_small_stack(|| {
        let limits = LimitsConfig {
            max_expression_length_bytes: 8 << 20,
            max_expression_tokens: 1 << 22,
            max_expression_operators: 1 << 20,
            max_resolved_expression_bytes: 8 << 20,
            ..LimitsConfig::default()
        };
        let values = HashMap::from([(":v".to_owned(), s("v")), (":x".to_owned(), s("x"))]);
        for (joiner, holds) in [(" OR ", true), (" AND ", false)] {
            let mut terms = vec!["a000000 = :v"];
            terms.extend(std::iter::repeat_n("a000000 = :x", 99_999));
            let text = terms.join(joiner);
            let (condition, maps) =
                resolve_condition(Some(&text), None, Some(&values), None, None, &limits)
                    .expect("the expression parses");
            let condition = condition.expect("a condition");
            assert_eq!(
                evaluate_condition(&condition, &item(), &maps).unwrap(),
                holds
            );
            assert_balanced(&condition, 100_000);
        }
    });
}
