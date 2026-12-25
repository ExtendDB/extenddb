// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Request body JSON parsing with a bounded nesting depth.
//!
//! `serde_json`'s deserializer refuses any document nested 128 levels deep or
//! deeper with a recursion error, which the server turned into a
//! `SerializationException`.
//! Amazon DynamoDB instead parses requests nested far past that and answers
//! with the validation that applies (the 32 level document limit, or whichever
//! check runs first), so the parser has to reach those checks rather than
//! refuse the request (measured 2026-11-02: a stored attribute nested 63 levels
//! is a `ValidationException` about the nesting limit, not a serialization
//! error).
//!
//! The recursion limit is therefore disabled, and a byte scan ([`nesting_depth`])
//! bounds the structural nesting first so a hostile body (a 16 MiB request can
//! nest to millions of levels) cannot overflow the worker stack. The service
//! checks a body's JSON syntax before authentication at every depth but refuses
//! an over deep body only after it (measured 2026-11-19, us-east-1: unsigned, a
//! 20000 wrapper PutItem is a `MissingAuthenticationTokenException`, and the
//! same body without its last byte a `SerializationException`). The handler
//! follows that order, except for `SearchVectors`: the service authenticates
//! before it reads that operation's body (measured 2026-12-19, us-east-1:
//! unsigned `{"TableName":` is a `MissingAuthenticationTokenException`). Before
//! authentication it builds no tree. It reads a
//! body within [`UNAUTHENTICATED_PARSE_DEPTH`] with [`check_request_value`],
//! unless the body is empty, and a deeper body with [`check_request_syntax`],
//! which does not recurse. It builds the tree with [`parse_request_value`]
//! once the caller is authenticated. So an unauthenticated request builds no
//! tree. Besides the body, which the caller holds, it holds at most about six
//! copies of it, however many raw values are nested in each other. The retry
//! on a body whose numbers [`rewrite_numbers`] rewrites copies the body
//! ([`read_json`]), a string with escapes fills the parser's scratch buffer
//! up to the length of the string, and the text of a raw value key is copied
//! out of that buffer. The retry's copy and the scratch buffer each grow by
//! doubling, so each can hold up to twice its length. That text is read after
//! the text that holds it has been read and dropped, so a raw value inside a
//! raw value adds no copy for each level (#1416). The texts wait in a list
//! until then, so a body with many raw values holds all of their texts at
//! once. None recurses past `serde_json`'s default depth.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::marker::PhantomData;

use serde::Deserialize;
use serde::de::{DeserializeSeed, IgnoredAny};
use serde_json::Value;

use extenddb_core::error::DynamoDbError;

use crate::request_syntax::number_byte;

/// Largest structural nesting (`{`/`[` openers on one path) the request parser
/// accepts; `serde_json`'s own default is 128.
///
/// Amazon DynamoDB has no fixed ceiling. A PutItem whose attribute is up to
/// 1500 single-key wrappers (about 3000 structural levels) gets the nesting
/// `ValidationException` on every send that is a 400; from 1700 wrappers the
/// answer varies from request to request between that and a message-less
/// `SerializationException`; 5000 wrappers and deeper are refused on every
/// send. At 1500 wrappers and deeper a few sends are a 500 `InternalFailure`
/// instead (measured 2026-11-12 and 2026-11-13, us-east-1, 24 or more sends
/// per depth across several windows).
/// The service ignores an unknown top-level member: one nested 5201, 6001 or
/// 20000 levels is a 200 on PutItem, DescribeTable and ListTables (measured
/// 2026-11-19, us-east-1). The ceiling, 5200 structural levels or about 2598
/// wrappers, sits inside the band where the service itself varies. An
/// attribute shallow enough for the service to validate it on every send is
/// parsed here, and a body nested past the ceiling gets the message-less
/// refusal the service gives for an attribute in that band. A body with an
/// unknown top-level member nested past the ceiling is refused here, where
/// the service ignores the member.
///
/// A body this deep recurses the same number of levels three times over: the
/// `serde_json` parse, the conversion to typed `AttributeValue`s (which has no
/// recursion limit of its own), and the recursive drop of both. Measured
/// 2026-11-02 (debug): an 8 MiB stack handles about 1500 wrappers and overflows
/// past that, while a 32 MiB stack handles a body at this ceiling and well
/// beyond it (a 5500 wrapper body still completes). The thread that handles an
/// authenticated request therefore needs [`REQUEST_WORKER_STACK_SIZE`] of
/// stack. A body nested past the ceiling is refused by the byte scan before any
/// recursive work, so the stack is bounded whatever the depth.
const MAX_REQUEST_JSON_DEPTH: usize = 5200;

/// Deepest structural nesting the handler reads with [`check_request_value`]
/// before the caller is authenticated: the 127 levels `serde_json`'s default
/// recursion limit of 128 accepts (it refuses the 128th), which the server
/// parsed on a default 2 MiB worker stack before the limit was lifted. A deeper
/// body only goes through [`check_request_syntax`] until authentication
/// succeeds, so an unauthenticated request can never make the handler recurse
/// past this depth.
pub(crate) const UNAUTHENTICATED_PARSE_DEPTH: usize = 127;

/// Stack each thread that handles requests needs, in bytes.
///
/// An authenticated body at [`MAX_REQUEST_JSON_DEPTH`] is parsed, converted to
/// typed attribute values and dropped on the handling thread, each step
/// recursing to the body's depth. In a debug build that takes about 13 MiB of
/// stack (measured 2026-11-02), so 32 MiB is about twice the need. On Tokio's
/// default 2 MiB the parse alone overflows well inside the ceiling (measured
/// 2026-11-12, debug: 700 wrappers abort the process). `extenddb-app`'s
/// `cmd_serve` sizes its runtime's threads with this; any other host of
/// [`crate::serve`] or [`crate::start_server`] must do the same.
pub const REQUEST_WORKER_STACK_SIZE: usize = 32 * 1024 * 1024;

/// Whether each byte of a JSON text, read in order, is outside every string
/// literal. An escaped quote does not end a literal.
#[derive(Default)]
struct StringScan {
    in_string: bool,
    escaped: bool,
}

impl StringScan {
    /// Whether `b`, the next byte, is outside every string literal. The quotes
    /// that open and close a literal count as inside it.
    #[inline]
    fn outside(&mut self, b: u8) -> bool {
        if self.in_string {
            if self.escaped {
                self.escaped = false;
            } else if b == b'\\' {
                self.escaped = true;
            } else if b == b'"' {
                self.in_string = false;
            }
            return false;
        }
        self.in_string = b == b'"';
        !self.in_string
    }
}

/// The deepest structural nesting in `body`: `{` and `[` openers on one path,
/// counted outside string literals (an escaped quote does not end a literal).
/// Counting stops one level past [`MAX_REQUEST_JSON_DEPTH`], so the result
/// saturates at `MAX_REQUEST_JSON_DEPTH + 1` for a deeper body. The scan never
/// recurses, so it is safe at any depth.
pub(crate) fn nesting_depth(body: &[u8]) -> usize {
    let mut depth: usize = 0;
    let mut deepest: usize = 0;
    let mut strings = StringScan::default();
    for &b in body {
        if !strings.outside(b) {
            continue;
        }
        match b {
            b'{' | b'[' => {
                depth += 1;
                if depth > MAX_REQUEST_JSON_DEPTH {
                    return depth;
                }
                deepest = deepest.max(depth);
            }
            b'}' | b']' => depth = depth.saturating_sub(1),
            _ => {}
        }
    }
    deepest
}

/// Parse a request body whose [`nesting_depth`] is `depth` into a JSON
/// [`Value`], matching `serde_json::from_slice` for everything within the depth
/// ceiling except a number [`rewrite_numbers`] rewrites (leading zeros, a lone
/// `-`, digits that end in a `.`), and refusing a body nested past the
/// ceiling.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn parse_request_value(body: &[u8], depth: usize) -> Result<Value, DynamoDbError> {
    parse_request_value_for_operation(body, depth, "PutItem")
}

/// Parse a request body for `operation`, as [`parse_request_value`] does. A
/// body whose `X-Amz-Target` names `SearchVectors` answers an EOF fault with
/// the parser's own text as a `ValidationException`; every other fault and
/// every other operation keeps the message-less `SerializationException`. A
/// body nested past the ceiling gets the message-less refusal for every
/// operation, as main does.
pub(crate) fn parse_request_value_for_operation(
    body: &[u8],
    depth: usize,
    operation: &str,
) -> Result<Value, DynamoDbError> {
    if depth > MAX_REQUEST_JSON_DEPTH {
        return Err(serialization_refusal());
    }
    // The depth ceiling above keeps the disabled recursion limit from letting a
    // deep body overflow the stack. It bounds the body with its numbers
    // rewritten too, whose nesting is the same.
    read_json(body, operation == "SearchVectors", parse_json_value)
}

/// The typed `SearchVectors` request shape, used only to classify a parse
/// failure the same way the service's typed deserializer does. Required
/// members stay required so a wrong-typed member fails before a later EOF.
#[allow(dead_code)]
#[derive(Deserialize)]
struct SearchVectorsPayload {
    #[serde(rename = "IndexName")]
    index_name: String,
    #[serde(rename = "SearchVector")]
    search_vector: Vec<MirrorValue>,
    #[serde(rename = "TableName")]
    table_name: String,
    #[serde(rename = "TopK")]
    top_k: i32,
    #[serde(rename = "SearchConditionExpression")]
    search_condition_expression: Option<String>,
    #[serde(rename = "ProjectionExpression")]
    projection_expression: Option<String>,
    #[serde(rename = "ExpressionAttributeNames")]
    expression_attribute_names: Option<UniqueKeyMap<String>>,
    #[serde(rename = "ExpressionAttributeValues")]
    expression_attribute_values: Option<UniqueKeyMap<MirrorValue>>,
    #[serde(rename = "ReturnConsumedCapacity")]
    return_consumed_capacity: Option<String>,
}

/// The typed request read from a JSON object only: a top-level array is a type
/// fault, where a derived struct would read it as a sequence.
struct MirrorRequest;

impl<'de> Deserialize<'de> for MirrorRequest {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct RequestVisitor;
        impl<'de> serde::de::Visitor<'de> for RequestVisitor {
            type Value = MirrorRequest;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<MirrorRequest, A::Error> {
                SearchVectorsPayload::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    .map(|_| MirrorRequest)
            }
        }
        deserializer.deserialize_map(RequestVisitor)
    }
}

/// A map that refuses a repeated key at its own level, as the service does for
/// `ExpressionAttributeNames` and `ExpressionAttributeValues`.
struct UniqueKeyMap<V>(PhantomData<V>);

impl<'de, V: Deserialize<'de>> Deserialize<'de> for UniqueKeyMap<V> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct UniqueVisitor<V>(PhantomData<V>);
        impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for UniqueVisitor<V> {
            type Value = UniqueKeyMap<V>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<UniqueKeyMap<V>, A::Error> {
                let mut seen = HashSet::new();
                while let Some(key) = map.next_key::<String>()? {
                    if !seen.insert(key) {
                        return Err(serde::de::Error::custom("Duplicate key found in payload"));
                    }
                    map.next_value::<V>()?;
                }
                Ok(UniqueKeyMap(PhantomData))
            }
        }
        deserializer.deserialize_map(UniqueVisitor(PhantomData))
    }
}

/// An attribute value read by descriptor name and payload JSON type only. The
/// service checks nothing more at this stage: `{"NULL":false}`, `{"SS":[]}`
/// and `{"B":"Y"}` all read cleanly, and only an unknown descriptor is a
/// fault of its own.
struct MirrorValue;

impl<'de> Deserialize<'de> for MirrorValue {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        const DESCRIPTORS: &[&str] = &["S", "N", "B", "SS", "NS", "BS", "M", "L", "NULL", "BOOL"];
        struct ValueVisitor;
        impl<'de> serde::de::Visitor<'de> for ValueVisitor {
            type Value = MirrorValue;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a map")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<MirrorValue, A::Error> {
                let Some(name) = map.next_key::<String>()? else {
                    return Err(serde::de::Error::invalid_length(0, &"one descriptor"));
                };
                match name.as_str() {
                    "S" | "N" | "B" => {
                        map.next_value::<String>()?;
                    }
                    "SS" | "NS" | "BS" => {
                        map.next_value::<Vec<String>>()?;
                    }
                    "M" => {
                        map.next_value::<HashMap<String, MirrorValue>>()?;
                    }
                    "L" => {
                        map.next_value::<Vec<MirrorValue>>()?;
                    }
                    "NULL" | "BOOL" => {
                        map.next_value::<bool>()?;
                    }
                    _ => {
                        let _ = DESCRIPTORS;
                        return Err(serde::de::Error::custom(format!(
                            "unsupported attribute descriptor {name}"
                        )));
                    }
                }
                if map.next_key::<IgnoredAny>()?.is_some() {
                    return Err(serde::de::Error::custom(
                        "attribute value has more than one descriptor",
                    ));
                }
                Ok(MirrorValue)
            }
        }
        deserializer.deserialize_map(ValueVisitor)
    }
}

/// The parser text the typed `SearchVectors` parse answers as a
/// `ValidationException`, or `None` when that parse reaches a type fault (or
/// any other fault) first. The text is an EOF fault or a `Data` fault that
/// starts `invalid value`, `duplicate field` or `unknown variant`. The parse
/// keeps `serde_json`'s default recursion limit, as the service does. Unknown
/// members are skipped as `IgnoredAny`.
fn search_vectors_typed_message(body: &[u8]) -> Option<String> {
    let mut de = serde_json::Deserializer::from_slice(body);
    let error = MirrorRequest::deserialize(&mut de).err()?;
    let text = error.to_string();
    let validation = match error.classify() {
        serde_json::error::Category::Eof => true,
        serde_json::error::Category::Data => {
            ["invalid value", "duplicate field", "unknown variant"]
                .iter()
                .any(|prefix| text.starts_with(prefix))
        }
        _ => false,
    };
    validation.then_some(text)
}

fn parse_json_value(body: &[u8]) -> serde_json::Result<Value> {
    let mut de = serde_json::Deserializer::from_slice(body);
    de.disable_recursion_limit();
    let value = Value::deserialize(&mut de)?;
    de.end()?;
    Ok(value)
}

/// The `EOF while parsing ...` text for a body cut short before its JSON value
/// is complete, or `None` when the body is complete, has trailing bytes or has
/// a syntax fault. The scan is linear and never recurses; its kinds and
/// positions match `serde_json`'s EOF faults. Bytes in a string are not
/// validated as UTF-8: the service answers a cut body with an invalid UTF-8
/// byte in a string by its EOF text.
#[cfg_attr(not(test), allow(dead_code))]
fn eof_message(body: &[u8]) -> Option<String> {
    let kind = eof_kind(body)?;
    let mut line = 1_usize;
    let mut line_start = 0_usize;
    for (i, &b) in body.iter().enumerate() {
        if b == b'\n' {
            line += 1;
            line_start = i + 1;
        }
    }
    Some(format!(
        "EOF while parsing {kind} at line {line} column {}",
        body.len() - line_start
    ))
}

/// The next byte at or after `at` that is not JSON whitespace; `at` moves past
/// the whitespace. The byte itself is not consumed.
fn token(body: &[u8], at: &mut usize) -> Option<u8> {
    while let Some(&b) = body.get(*at) {
        if matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
            *at += 1;
        } else {
            return Some(b);
        }
    }
    None
}

/// What a token scan found.
enum Step {
    /// The token is complete.
    Done,
    /// The body ends inside the token, which is this EOF kind.
    Eof(&'static str),
    /// The token has a syntax fault.
    Bad,
}

/// The kind in `serde_json`'s EOF text for a body cut short, or `None` when
/// the body is complete, has trailing bytes or a syntax fault.
fn eof_kind(body: &[u8]) -> Option<&'static str> {
    #[derive(Clone, Copy)]
    enum State {
        Value,
        ListFirst,
        ListComma,
        ListValue,
        ObjFirst,
        ObjKey,
        ObjColon,
        ObjValue,
        ObjComma,
        AfterValue,
    }

    let mut stack: Vec<u8> = Vec::new();
    let mut state = State::Value;
    let mut at = 0_usize;
    loop {
        match state {
            State::Value | State::ListValue | State::ObjValue => {
                let Some(b) = token(body, &mut at) else {
                    return Some("a value");
                };
                match b {
                    b'{' => {
                        at += 1;
                        stack.push(b'{');
                        state = State::ObjFirst;
                    }
                    b'[' => {
                        at += 1;
                        stack.push(b'[');
                        state = State::ListFirst;
                    }
                    b'"' => {
                        at += 1;
                        match scan_string(body, &mut at) {
                            Step::Done => state = State::AfterValue,
                            Step::Eof(kind) => return Some(kind),
                            Step::Bad => return None,
                        }
                    }
                    b'-' | b'0'..=b'9' => match scan_number(body, &mut at) {
                        Step::Done => state = State::AfterValue,
                        Step::Eof(kind) => return Some(kind),
                        Step::Bad => return None,
                    },
                    b't' | b'f' | b'n' => {
                        let word = match b {
                            b't' => b"true".as_slice(),
                            b'f' => b"false".as_slice(),
                            _ => b"null".as_slice(),
                        };
                        match scan_literal(body, &mut at, word) {
                            Step::Done => state = State::AfterValue,
                            Step::Eof(kind) => return Some(kind),
                            Step::Bad => return None,
                        }
                    }
                    _ => return None,
                }
            }
            State::ListFirst => match token(body, &mut at) {
                None => return Some("a list"),
                Some(b']') => {
                    at += 1;
                    stack.pop();
                    state = State::AfterValue;
                }
                Some(_) => state = State::Value,
            },
            State::ListComma => match token(body, &mut at) {
                None => return Some("a list"),
                Some(b',') => {
                    at += 1;
                    state = State::ListValue;
                }
                Some(b']') => {
                    at += 1;
                    stack.pop();
                    state = State::AfterValue;
                }
                Some(_) => return None,
            },
            State::ObjFirst => match token(body, &mut at) {
                None => return Some("an object"),
                Some(b'}') => {
                    at += 1;
                    stack.pop();
                    state = State::AfterValue;
                }
                Some(b'"') => {
                    at += 1;
                    match scan_string(body, &mut at) {
                        Step::Done => state = State::ObjColon,
                        Step::Eof(kind) => return Some(kind),
                        Step::Bad => return None,
                    }
                }
                Some(_) => return None,
            },
            State::ObjKey => match token(body, &mut at) {
                None => return Some("a value"),
                Some(b'"') => {
                    at += 1;
                    match scan_string(body, &mut at) {
                        Step::Done => state = State::ObjColon,
                        Step::Eof(kind) => return Some(kind),
                        Step::Bad => return None,
                    }
                }
                Some(_) => return None,
            },
            State::ObjColon => match token(body, &mut at) {
                None => return Some("an object"),
                Some(b':') => {
                    at += 1;
                    state = State::ObjValue;
                }
                Some(_) => return None,
            },
            State::ObjComma => match token(body, &mut at) {
                None => return Some("an object"),
                Some(b',') => {
                    at += 1;
                    state = State::ObjKey;
                }
                Some(b'}') => {
                    at += 1;
                    stack.pop();
                    state = State::AfterValue;
                }
                Some(_) => return None,
            },
            State::AfterValue => {
                let &open = stack.last()?;
                state = if open == b'[' {
                    State::ListComma
                } else {
                    State::ObjComma
                };
            }
        }
    }
}

/// Scan a string from after its opening quote to after its closing quote.
fn scan_string(body: &[u8], at: &mut usize) -> Step {
    loop {
        match body.get(*at) {
            None => return Step::Eof("a string"),
            Some(b'"') => {
                *at += 1;
                return Step::Done;
            }
            Some(b'\\') => {
                *at += 1;
                match body.get(*at) {
                    None => return Step::Eof("a string"),
                    Some(b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't') => *at += 1,
                    Some(b'u') => {
                        *at += 1;
                        for _ in 0..4 {
                            match body.get(*at) {
                                None => return Step::Eof("a string"),
                                Some(b) if b.is_ascii_hexdigit() => *at += 1,
                                Some(_) => return Step::Bad,
                            }
                        }
                    }
                    Some(_) => return Step::Bad,
                }
            }
            Some(0x00..=0x1f) => return Step::Bad,
            Some(_) => *at += 1,
        }
    }
}

/// Scan a literal (`true`, `false` or `null`) at the cursor.
fn scan_literal(body: &[u8], at: &mut usize, word: &[u8]) -> Step {
    for &wanted in word {
        match body.get(*at) {
            None => return Step::Eof("a value"),
            Some(&b) if b == wanted => *at += 1,
            Some(_) => return Step::Bad,
        }
    }
    Step::Done
}

/// Scan a number at the cursor with `serde_json`'s grammar.
fn scan_number(body: &[u8], at: &mut usize) -> Step {
    if body.get(*at) == Some(&b'-') {
        *at += 1;
        if *at == body.len() {
            return Step::Eof("a value");
        }
    }
    match body.get(*at) {
        Some(b'0') => {
            *at += 1;
            if body.get(*at).is_some_and(u8::is_ascii_digit) {
                return Step::Bad;
            }
        }
        Some(b'1'..=b'9') => {
            *at += 1;
            while body.get(*at).is_some_and(u8::is_ascii_digit) {
                *at += 1;
            }
        }
        _ => return Step::Bad,
    }
    if body.get(*at) == Some(&b'.') {
        *at += 1;
        match body.get(*at) {
            None => return Step::Eof("a value"),
            Some(b) if b.is_ascii_digit() => {
                *at += 1;
                while body.get(*at).is_some_and(u8::is_ascii_digit) {
                    *at += 1;
                }
            }
            Some(_) => return Step::Bad,
        }
    }
    if matches!(body.get(*at), Some(b'e' | b'E')) {
        *at += 1;
        if matches!(body.get(*at), Some(b'+' | b'-')) {
            *at += 1;
        }
        match body.get(*at) {
            None => return Step::Eof("a value"),
            Some(b) if b.is_ascii_digit() => {
                *at += 1;
                while body.get(*at).is_some_and(u8::is_ascii_digit) {
                    *at += 1;
                }
            }
            Some(_) => return Step::Bad,
        }
    }
    Step::Done
}

/// The members of an `ExecuteStatement` whose JSON type the engine checks in
/// written order (see `extenddb_engine`'s `check_member_types`) and that a
/// number can be written for.
const NUMBER_CHECKED_MEMBERS: [&str; 5] = [
    "Statement",
    "NextToken",
    "ConsistentRead",
    "ReturnConsumedCapacity",
    "ReturnValuesOnConditionCheckFailure",
];

/// Write as the integer `0` each number of `NUMBER_CHECKED_MEMBERS` in the
/// parsed `ExecuteStatement` `value` that `serde_json` reads as an `f64` but
/// the service reads as an integer: `-0` and an integer past `u64` or below
/// `i64`. The service names the token's kind in its refusal (`NUMBER_VALUE` or
/// `DECIMAL_VALUE`, see `extenddb_core::serde_helpers::is_decimal_token`), and
/// a parsed `Number` has lost it: `-0` and `-0.0` are the same `f64`, as are
/// `100000000000000000000` and `1e20`. A number left an `f64` is a decimal, so
/// the engine reads the kind from `Number::is_f64`. The value of such a member
/// is never used, since a number is refused for its type.
///
/// `body` is the request body `value` was parsed from. A number [`rewrite_numbers`]
/// rewrites is read as `value` was (`-` is the integer `0`), except that digits
/// ending in a `.` (`1.`) are a decimal, as the service reads their token
/// (measured 2026-12-17 for `NextToken` and `ConsistentRead`); such a member is
/// written as an `f64`. Its value is never used.
pub(crate) fn mark_integer_members(body: &[u8], value: &mut Value) {
    let Some(members) = value.as_object_mut() else {
        return;
    };
    let is_number = Value::is_number;
    if !NUMBER_CHECKED_MEMBERS
        .iter()
        .any(|name| members.get(*name).is_some_and(is_number))
    {
        return;
    }
    // A body that does not parse as sent is read with its numbers rewritten
    // and each dropped `.` kept as `.0`, so the text still names a decimal.
    let texts = member_texts(body).or_else(|| member_texts(&rewrite_numbers(body, true)?));
    let Some(texts) = texts else { return };
    for name in NUMBER_CHECKED_MEMBERS {
        if let (Some(member), Some(text)) = (members.get_mut(name), texts.get(name))
            && let Value::Number(n) = member
        {
            let decimal = extenddb_core::serde_helpers::is_decimal_token(text.get());
            if decimal != n.is_f64() {
                *member = if decimal {
                    Value::from(0.5)
                } else {
                    Value::from(0)
                };
            }
        }
    }
}

/// The text of each member of the object `body`, without reading the members.
/// A duplicate member keeps its last text, as `Value` does.
fn member_texts(body: &[u8]) -> Option<HashMap<String, Box<serde_json::value::RawValue>>> {
    let mut de = serde_json::Deserializer::from_slice(body);
    de.disable_recursion_limit();
    HashMap::deserialize(&mut de).ok()
}

/// The check the handler makes of a request body before it authenticates the
/// caller, for a body whose [`nesting_depth`] is `depth`. An empty body passes
/// (the service checks it after authentication). A body within
/// [`UNAUTHENTICATED_PARSE_DEPTH`] is read by [`check_request_value`], a deeper
/// one by [`check_request_syntax`]. Neither builds a tree.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) fn check_before_authentication(body: &[u8], depth: usize) -> Result<(), DynamoDbError> {
    check_before_authentication_for_operation(body, depth, "PutItem")
}

/// The check of [`check_before_authentication`] for `operation`. The service
/// authenticates `SearchVectors` before it reads the body, so that operation
/// skips the pre-authentication check.
pub(crate) fn check_before_authentication_for_operation(
    body: &[u8],
    depth: usize,
    operation: &str,
) -> Result<(), DynamoDbError> {
    if operation == "SearchVectors" {
        return Ok(());
    }
    if body.is_empty() {
        Ok(())
    } else if depth <= UNAUTHENTICATED_PARSE_DEPTH {
        check_request_value(body, depth)
    } else {
        check_request_syntax(body)
    }
}

/// Read a request body whose [`nesting_depth`] is `depth` as
/// [`parse_request_value`] does, and build nothing. It accepts and refuses the
/// same bodies as `parse_request_value`, with the same refusal: a body nested
/// past the ceiling, the retry of a body whose numbers [`rewrite_numbers`] rewrites and an object
/// whose first key is [`RAW_VALUE_KEY`] included. The handler calls it for a
/// body within [`UNAUTHENTICATED_PARSE_DEPTH`] before authentication. It
/// builds no tree. Besides the body, which the caller holds, it holds at most
/// about six copies of it, however many raw values are nested in each other:
/// the retry for a body whose numbers [`rewrite_numbers`] rewrites copies the
/// body, a string with escapes fills the scratch buffer up to its length, and
/// the text of a raw value key is copied out of that buffer. The retry's copy
/// and the scratch buffer each grow by doubling, so each can hold up to twice
/// its length. That text is read after the text that holds it has been read
/// and dropped, and the texts wait in a list until then, so a body with many
/// raw values holds all of their texts at once. A 16 MiB array of
/// numbers builds a tree of about 300 MB in [`parse_request_value`] (release
/// build, #1416).
///
/// It drives the same deserializer through `deserialize_any`, as
/// `Value::deserialize` does, so every syntax fault, string check and number
/// range check is the parser's own. The one rule of `Value::deserialize`
/// that is not the parser's is the raw value key, which `Skip` repeats. A test
/// compares the two over mutated bodies; it is not a proof that no other body
/// differs.
pub(crate) fn check_request_value(body: &[u8], depth: usize) -> Result<(), DynamoDbError> {
    if depth > MAX_REQUEST_JSON_DEPTH {
        return Err(serialization_refusal());
    }
    read_json(body, false, |body| {
        let texts = RefCell::new(Vec::new());
        let mut de = serde_json::Deserializer::from_slice(body);
        de.disable_recursion_limit();
        Skip(&texts).deserialize(&mut de)?;
        de.end()?;
        // `de` is dropped here, with its scratch buffer. Each raw text found
        // is read after the text that holds it has been read and dropped, so
        // nesting raw values adds no copy of the body per level.
        drop(de);
        loop {
            let Some(text) = texts.borrow_mut().pop() else {
                return Ok(());
            };
            let mut de = serde_json::Deserializer::from_str(&text);
            Skip(&texts).deserialize(&mut de)?;
            de.end()?;
        }
    })
}

/// The raw value texts found while a JSON text is read, each still to be read
/// as a JSON text of its own.
type RawTexts = RefCell<Vec<String>>;

/// A JSON value read and dropped, element by element. The text of a raw value
/// is not read here: it goes to the list for the caller to read.
struct Skip<'a>(&'a RawTexts);

impl<'de> serde::de::DeserializeSeed<'de> for Skip<'_> {
    type Value = ();

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<(), D::Error> {
        deserializer.deserialize_any(SkipVisitor(self.0))
    }
}

struct SkipVisitor<'a>(&'a RawTexts);

impl<'de> serde::de::Visitor<'de> for SkipVisitor<'_> {
    type Value = ();

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("any valid JSON value")
    }

    fn visit_bool<E>(self, _: bool) -> Result<(), E> {
        Ok(())
    }

    fn visit_i64<E>(self, _: i64) -> Result<(), E> {
        Ok(())
    }

    fn visit_u64<E>(self, _: u64) -> Result<(), E> {
        Ok(())
    }

    fn visit_f64<E>(self, _: f64) -> Result<(), E> {
        Ok(())
    }

    fn visit_str<E>(self, _: &str) -> Result<(), E> {
        Ok(())
    }

    fn visit_unit<E>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        while seq.next_element_seed(Skip(self.0))?.is_some() {}
        Ok(())
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        // `Value::deserialize` classifies the first key of an object, and
        // this does the same: see [`RAW_VALUE_KEY`].
        match map.next_key_seed(FirstKey)? {
            None => {}
            Some(KeyClass::RawValue) => {
                let text = map.next_value_seed(RawText)?;
                self.0.borrow_mut().push(text);
            }
            Some(KeyClass::Member) => {
                map.next_value_seed(Skip(self.0))?;
                while map.next_key_seed(Skip(self.0))?.is_some() {
                    map.next_value_seed(Skip(self.0))?;
                }
            }
        }
        Ok(())
    }
}

/// The key `serde_json` reserves for a raw value. `serde_json`'s `raw_value`
/// feature is on in this crate (the `Cargo.toml` names it), and with it
/// `Value::deserialize` reads an object whose first key is this one as the
/// JSON text its string value holds: `{"$serde_json::private::RawValue":"[1]"}`
/// is the array `[1]`, and a value that is not a string, or a string that is
/// not one JSON value, is a fault. [`check_request_value`] has to read the key
/// the same way, or it would accept a body the parse refuses. The text is read
/// with a fresh deserializer, as `serde_json` does, so it has `serde_json`'s
/// default recursion limit. The server reads such a body this way after
/// authentication too; this module does not change that.
const RAW_VALUE_KEY: &str = "$serde_json::private::RawValue";

/// What the first key of an object is.
enum KeyClass {
    RawValue,
    Member,
}

/// Reads the first key of an object as `serde_json`'s `Value` does.
struct FirstKey;

impl<'de> serde::de::DeserializeSeed<'de> for FirstKey {
    type Value = KeyClass;

    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<KeyClass, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl serde::de::Visitor<'_> for FirstKey {
    type Value = KeyClass;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a string key")
    }

    fn visit_str<E>(self, key: &str) -> Result<KeyClass, E> {
        Ok(if key == RAW_VALUE_KEY {
            KeyClass::RawValue
        } else {
            KeyClass::Member
        })
    }
}

/// The string value of a raw value key, as `serde_json` reads it: a string,
/// and nothing else.
struct RawText;

impl<'de> serde::de::DeserializeSeed<'de> for RawText {
    type Value = String;

    fn deserialize<D: serde::Deserializer<'de>>(self, deserializer: D) -> Result<String, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl serde::de::Visitor<'_> for RawText {
    type Value = String;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("raw value")
    }

    fn visit_str<E>(self, text: &str) -> Result<String, E> {
        Ok(text.to_owned())
    }
}

/// Run `read` on `body`. When it fails and [`rewrite_numbers`] rewrites a
/// number in `body` (leading zeros, a lone `-`, digits that end in a `.`), run
/// it again on the rewritten body. A body that `read` accepts takes one pass,
/// as before.
fn read_json<T>(
    body: &[u8],
    search_vectors: bool,
    read: impl Fn(&[u8]) -> serde_json::Result<T>,
) -> Result<T, DynamoDbError> {
    if let Ok(value) = read(body) {
        return Ok(value);
    }
    let first_message = if search_vectors {
        search_vectors_typed_message(body)
    } else {
        None
    };
    if let Some(rewritten) = rewrite_numbers(body, false)
        && let Ok(value) = read(&rewritten)
    {
        return Ok(value);
    }
    if let Some(message) = first_message {
        Err(DynamoDbError::ValidationException(message))
    } else {
        Err(serialization_refusal())
    }
}

/// What the bytes of a number read so far spell, for [`rewrite_numbers`].
#[derive(Clone, Copy)]
enum Token {
    /// Nothing: the byte before is not part of a number.
    Outside,
    /// The number's `-` alone.
    Minus,
    /// An optional `-` and the digits of the integer part.
    Digits,
    /// Any other run of number bytes.
    Other,
}

/// `body` with each number outside a string in one of the three forms below
/// written as the JSON number the service reads, or `None` when `body` has
/// none. The service reads a number written with
/// leading zeros as the decimal number its digits spell (measured 2026-11-21,
/// us-east-1: `00`, `-01`, `-010` and `01000001` are read as 0, -1, -10 and
/// 1000001, and `00.5` and `0001` are accepted), a `-` on its own as 0, and
/// digits that end in a `.` as the digits (measured 2026-11-21: a Scan `Limit`
/// of `-`, `1.`, `0.` and `-1.` is read as 0, 1, 0 and -1, and a
/// `TotalSegments` of `1000001.` as 1000001). The pass removes those zeros and
/// that `.`, and writes `0` for that `-`. Every other number stays as sent,
/// so `-.`, `1e`, `1.e`, `1e5.`, `1-`, `1.5.5` and `-.5` are still refused.
/// Only bytes outside strings change, so the bytes of every string and the
/// structural nesting are unchanged. The pass never recurses. With `keep_dot`
/// the `.` that ends digits is written as `.0` instead of removed, so a reader
/// of the text can tell the token was a decimal ([`mark_integer_members`]).
fn rewrite_numbers(body: &[u8], keep_dot: bool) -> Option<Vec<u8>> {
    let mut out: Option<Vec<u8>> = None;
    let mut strings = StringScan::default();
    let mut token = Token::Outside;
    for (i, &b) in body.iter().enumerate() {
        let outside = strings.outside(b);
        let next = body.get(i + 1).copied();
        let last = !next.is_some_and(number_byte);
        let dropped_dot = outside && matches!(token, Token::Digits) && b == b'.' && last;
        // The byte written for `b`, or `None` when `b` is removed.
        let write = match (token, b) {
            _ if !outside => Some(b),
            (Token::Outside | Token::Minus, b'0') if next.is_some_and(|n| n.is_ascii_digit()) => {
                None
            }
            (Token::Outside, b'-') if last => Some(b'0'),
            _ if dropped_dot && !keep_dot => None,
            _ => Some(b),
        };
        if write != Some(b) || dropped_dot {
            out.get_or_insert_with(|| body[..i].to_vec());
        }
        // A removed zero leaves the number before its digits; a removed `.`
        // ends it, since no number byte follows.
        let Some(write) = write else { continue };
        if let Some(out) = out.as_mut() {
            out.push(write);
            if dropped_dot {
                out.push(b'0');
            }
        }
        token = match (token, b) {
            _ if !outside || !number_byte(b) => Token::Outside,
            (Token::Outside, b'-') => Token::Minus,
            (Token::Outside | Token::Minus | Token::Digits, b'0'..=b'9') => Token::Digits,
            _ => Token::Other,
        };
    }
    out
}

/// Check the JSON syntax of a request body without building it, so the handler
/// can refuse a malformed body nested past [`UNAUTHENTICATED_PARSE_DEPTH`]
/// before authentication, as the service does.
/// [`crate::request_syntax::skip_value`] reads the body's first value in one
/// loop that keeps the closers of the open containers on a heap stack, so the
/// check does not recurse at any depth.
///
/// The check reads one JSON value with the grammar
/// [`crate::request_syntax::skip_value`] describes.
/// Bytes after a complete body, an invalid UTF-8 byte in a string and a lone
/// surrogate escape pass it (measured 2026-11-19, us-east-1: unsigned, each is
/// a `MissingAuthenticationTokenException`). So do the numbers `01`, `1.`,
/// `1e` and `-`, the escape `\u12G4`, and NUL, VT and FF between tokens
/// (measured 2026-11-24, us-east-1, at 63 and 20000 wrappers: unsigned, each
/// is a `MissingAuthenticationTokenException`, and badly signed an
/// `InvalidSignatureException`). A body that fails it gets the message-less
/// `SerializationException` of [`serialization_refusal`], as from
/// [`parse_request_value`].
pub(crate) fn check_request_syntax(body: &[u8]) -> Result<(), DynamoDbError> {
    crate::request_syntax::skip_value(body).map_err(|_| serialization_refusal())
}

/// The refusal for a body with a JSON syntax fault or nested past
/// [`MAX_REQUEST_JSON_DEPTH`]. The service answers a signed body with a syntax
/// fault, and a signed body nested past what it parses, with HTTP 400 and
/// `{"__type":"com.amazon.coral.service#SerializationException"}` and no
/// message field at all (measured in us-east-1: 24 of 24 sends at 5000 and at
/// 20000 wrappers on 2026-11-12, and every signed send of an empty body, a body
/// cut short, a trailing comma, a bad literal or escape, or a raw control byte
/// in a string on 2026-11-19 and 2026-11-20). An empty message makes
/// `error_response` omit the field.
fn serialization_refusal() -> DynamoDbError {
    DynamoDbError::SerializationException(String::new())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The kind of each number member of `body` after [`mark_integer_members`]:
    /// `true` for a decimal (an `f64`).
    fn marked_kinds(body: &str) -> Vec<(String, bool)> {
        let mut value: Value = serde_json::from_str(body).unwrap();
        mark_integer_members(body.as_bytes(), &mut value);
        value
            .as_object()
            .unwrap()
            .iter()
            .filter_map(|(k, v)| v.as_number().map(|n| (k.clone(), n.is_f64())))
            .collect()
    }

    #[test]
    fn an_integer_token_read_as_an_f64_is_marked_as_an_integer() {
        for token in [
            "-0",
            "18446744073709551616",
            "100000000000000000000",
            "-9223372036854775809",
        ] {
            let body = format!(r#"{{"NextToken": {token}}}"#);
            assert_eq!(
                marked_kinds(&body),
                [("NextToken".to_owned(), false)],
                "{token}"
            );
        }
        for token in [
            "-0.0",
            "-0e0",
            "-1e19",
            "-1.5e19",
            "2e19",
            "18446744073709551616.5",
            "1e20",
            "5.5",
            "1E2",
            "1e-5",
        ] {
            let body = format!(r#"{{"NextToken": {token}}}"#);
            assert_eq!(
                marked_kinds(&body),
                [("NextToken".to_owned(), true)],
                "{token}"
            );
        }
        // Each of the five checked members is marked, so removing one from
        // `NUMBER_CHECKED_MEMBERS` fails here.
        for member in [
            "Statement",
            "NextToken",
            "ConsistentRead",
            "ReturnConsumedCapacity",
            "ReturnValuesOnConditionCheckFailure",
        ] {
            for token in ["-0", "100000000000000000000"] {
                let body = format!(r#"{{"{member}": {token}}}"#);
                assert_eq!(marked_kinds(&body), [(member.to_owned(), false)], "{body}");
            }
        }
        // Each checked member is marked; a member that is not checked, and a
        // number inside another member, is left as parsed.
        assert_eq!(
            marked_kinds(
                r#"{"Statement": -0, "ConsistentRead": 1e20, "Limit": -0, "X": {"NextToken": -0}}"#
            ),
            [
                ("Statement".to_owned(), false),
                ("ConsistentRead".to_owned(), true),
                ("Limit".to_owned(), true),
            ]
        );
        // A number the body rewrites is read as rewritten: `-` is the integer 0.
        let mut value = serde_json::json!({"NextToken": 0.5});
        mark_integer_members(br#"{"NextToken": -}"#, &mut value);
        assert!(value["NextToken"].is_u64());
        // A duplicate member is read as `Value` reads it, the last text.
        assert_eq!(
            marked_kinds(r#"{"NextToken": 1e20, "NextToken": 100000000000000000000}"#),
            [("NextToken".to_owned(), false)]
        );
    }

    /// Digits that end in a `.` parse only once the `.` is dropped, and are a
    /// decimal for the service (measured 2026-12-17: `NextToken: 1.` and
    /// `ConsistentRead: 1.` answer `DECIMAL_VALUE`). `05`, `-` and `-05` are
    /// rewritten too and stay integers.
    #[test]
    fn digits_ending_in_a_dot_are_marked_as_a_decimal() {
        let kinds = |body: &str| {
            let depth = nesting_depth(body.as_bytes());
            let mut value = parse_request_value(body.as_bytes(), depth).unwrap();
            mark_integer_members(body.as_bytes(), &mut value);
            value
                .as_object()
                .unwrap()
                .iter()
                .filter_map(|(k, v)| v.as_number().map(|n| (k.clone(), n.is_f64())))
                .collect::<Vec<_>>()
        };
        for member in ["NextToken", "ConsistentRead", "Statement"] {
            for (token, decimal) in [
                ("1.", true),
                ("-1.", true),
                ("0.", true),
                ("05", false),
                ("-", false),
                ("-05", false),
            ] {
                let body = format!(r#"{{"{member}": {token}, "Limit": 1.}}"#);
                assert_eq!(
                    kinds(&body),
                    [(member.to_owned(), decimal), ("Limit".to_owned(), false)],
                    "{body}"
                );
            }
        }
    }

    /// A PutItem-shaped body whose `data` attribute is `wrappers` single-key
    /// maps around a string leaf: `{"M":{"n": ... {"S":"leaf"} ... }}`. Its
    /// structural depth is `3 + 2 * wrappers`.
    fn deep_body(wrappers: usize) -> Vec<u8> {
        deep_body_with_leaf(wrappers, br#"{"S":"leaf"}"#)
    }

    /// [`deep_body`] with `leaf` in place of `{"S":"leaf"}`.
    fn deep_body_with_leaf(wrappers: usize, leaf: &[u8]) -> Vec<u8> {
        let mut body = br#"{"TableName":"t","Item":{"data":"#.to_vec();
        for _ in 0..wrappers {
            body.extend_from_slice(br#"{"M":{"n":"#);
        }
        body.extend_from_slice(leaf);
        for _ in 0..wrappers {
            body.extend_from_slice(b"}}");
        }
        body.extend_from_slice(b"}}");
        body
    }

    /// The leaves the service's check before authentication passes (measured
    /// in us-east-1 at 63 and 20000 wrappers: unsigned, each is a
    /// `MissingAuthenticationTokenException`, and badly signed an
    /// `InvalidSignatureException`). On 2026-11-24: the numbers `01`, `1.`,
    /// `1e` and `-`, the escape `\u12G4`, and FF, NUL and VT before a value,
    /// which `serde_json`'s grammar refuses. On 2026-11-25, at the edges of the
    /// looser rules: the numbers `1+`, `1e+5` and `1.eE-+`, whose `+` is a
    /// number byte, and the escape `\ugggg`, whose `g` is the highest byte the
    /// service takes after `\u`.
    const LOOSE_LEAVES: [&[u8]; 12] = [
        br#"{"S":01}"#,
        br#"{"S":1.}"#,
        br#"{"S":1e}"#,
        br#"{"S":-}"#,
        br#"{"S":"le\u12G4af"}"#,
        b"{\"S\":\x0c\"leaf\"}",
        b"{\"S\":\x00\"leaf\"}",
        b"{\"S\":\x0b\"leaf\"}",
        br#"{"S":1+}"#,
        br#"{"S":1e+5}"#,
        br#"{"S":1.eE-+}"#,
        br#"{"S":"le\uggggaf"}"#,
    ];

    fn parse(body: &[u8]) -> Result<Value, DynamoDbError> {
        parse_request_value(body, nesting_depth(body))
    }

    #[test]
    fn parses_a_body_nested_past_serde_default() {
        // 200 wrappers is ~400 structural levels, well past serde_json's 128
        // limit and under the ceiling, so it must parse rather than refuse.
        let body = deep_body(200);
        let value = parse(&body).expect("200 wrappers must parse");
        assert!(value.get("Item").is_some());
    }

    #[test]
    fn refuses_a_body_past_the_ceiling_with_an_empty_message() {
        // Past the ceiling. The byte scan refuses it before any recursion, so
        // this is safe on the default test-thread stack. The refusal is a
        // SerializationException with no message, so `error_response` omits the
        // message field and matches the service's answer for such a body.
        let body = deep_body(MAX_REQUEST_JSON_DEPTH + 50);
        let err = parse(&body).unwrap_err();
        assert!(matches!(err, DynamoDbError::SerializationException(_)));
        assert!(
            err.message().is_empty(),
            "an over-ceiling body must carry no message, got {:?}",
            err.message()
        );
    }

    #[test]
    fn the_depth_scan_brackets_the_ceiling_exactly() {
        // Scan only (no parse), so this is safe at any depth on the test stack.
        // Rows: body, the depth the scan must report, whether that depth is
        // within the ceiling. The depths are literals, so a ceiling other than
        // 5200 fails a row. The scan saturates one past the ceiling for a
        // deeper body.
        let rows: [(Vec<u8>, usize, bool); 5] = [
            (deep_body(100), 203, true),
            (deep_body(2000), 4003, true),
            (b"[".repeat(5200), 5200, true),
            (b"[".repeat(5201), 5201, false),
            (deep_body(5200), 5201, false),
        ];
        for (body, depth, within) in &rows {
            let scanned = nesting_depth(body);
            assert_eq!(scanned, *depth, "{} bytes", body.len());
            assert_eq!(
                scanned <= MAX_REQUEST_JSON_DEPTH,
                *within,
                "{} bytes",
                body.len()
            );
        }
    }

    #[test]
    fn matches_serde_for_a_shallow_body() {
        let body = br#"{"TableName":"t","Item":{"pk":{"S":"a"}}}"#;
        let value = parse(body).expect("shallow body must parse");
        assert_eq!(value["TableName"], "t");
    }

    #[test]
    fn braces_inside_a_string_do_not_count_as_nesting() {
        let inner = "{".repeat(MAX_REQUEST_JSON_DEPTH + 100);
        let body = format!(r#"{{"TableName":"{inner}"}}"#).into_bytes();
        let value = parse(&body).expect("braces in a string are not nesting");
        assert!(value.get("TableName").is_some());
    }

    #[test]
    fn an_escaped_quote_does_not_end_the_string_scan() {
        // The escaped quote keeps the scan inside the string, so the braces that
        // follow it are string content and are not counted.
        let body = br#"{"k":"a\"{{{{{","x":1}"#;
        let value = parse(body).expect("must parse");
        assert_eq!(value["x"], 1);
        // Read the other way (the escaped quote taken as the end of the
        // string), every later quote flips the scan's notion of being inside a
        // string, and the over-ceiling attribute that follows is miscounted as
        // string content. The scan must count it and refuse the body; a
        // disabled-limit parse of it would overflow the handling thread.
        let openers = "[".repeat(MAX_REQUEST_JSON_DEPTH + 1);
        let closers = "]".repeat(MAX_REQUEST_JSON_DEPTH + 1);
        let body = format!(r#"{{"k":"a\"b","x":{openers}{closers}}}"#).into_bytes();
        assert!(
            nesting_depth(&body) > MAX_REQUEST_JSON_DEPTH,
            "the over-ceiling attribute behind an escaped quote must be counted"
        );
        assert!(parse(&body).unwrap_err().message().is_empty());
    }

    #[test]
    fn many_shallow_siblings_are_not_nesting() {
        // 3000 single-map attributes at depth 5 open more braces in total than
        // the ceiling; the scan must count depth, not openers, and the body
        // must parse. The service stores such an item (measured 2026-11-12).
        let mut s = String::from(r#"{"TableName":"t","Item":{"pk":{"S":"k"}"#);
        for i in 0..3000 {
            s.push_str(&format!(r#","a{i}":{{"M":{{"x":{{"S":"v"}}}}}}"#));
        }
        s.push_str("}}");
        let body = s.into_bytes();
        assert_eq!(nesting_depth(&body), 5);
        let value = parse(&body).expect("3000 shallow siblings must parse");
        assert_eq!(
            value["Item"].as_object().map(serde_json::Map::len),
            Some(3001)
        );
    }

    #[test]
    fn the_unauthenticated_depth_is_serde_json_default() {
        // The handler reads a body within this depth with the deserializer's
        // default limit on a default stack, as the server did when it parsed
        // it; a deeper one only has its syntax checked until authentication.
        // Checked against serde_json itself: with its default limit, a body at
        // this depth parses and a body one level deeper is the recursion error.
        let nested = |levels: usize| [b"[".repeat(levels), b"]".repeat(levels)].concat();
        serde_json::from_slice::<Value>(&nested(UNAUTHENTICATED_PARSE_DEPTH))
            .expect("serde_json's default limit must parse a body at the depth");
        let err =
            serde_json::from_slice::<Value>(&nested(UNAUTHENTICATED_PARSE_DEPTH + 1)).unwrap_err();
        assert!(
            err.to_string().contains("recursion limit exceeded"),
            "{err}"
        );
        assert!(nesting_depth(&deep_body(62)) <= UNAUTHENTICATED_PARSE_DEPTH);
        assert!(nesting_depth(&deep_body(63)) > UNAUTHENTICATED_PARSE_DEPTH);
    }

    #[test]
    fn parses_the_required_depth_on_a_worker_sized_stack() {
        // 2000 wrappers (~4003 structural) is within the ceiling and must parse
        // into a Value. Parsing this deep recurses past the default test-thread
        // stack, so run it on the stack a request handling thread must have.
        let body = deep_body(2000);
        std::thread::Builder::new()
            .stack_size(REQUEST_WORKER_STACK_SIZE)
            .spawn(move || {
                let value = parse(&body).expect("2000 wrappers must parse");
                assert!(value.get("Item").is_some());
            })
            .unwrap()
            .join()
            .unwrap();
    }

    /// `deep_body(wrappers)` without its last byte.
    fn truncated_body(wrappers: usize) -> Vec<u8> {
        let mut body = deep_body(wrappers);
        body.pop();
        body
    }

    #[test]
    fn a_body_with_a_syntax_fault_is_refused_with_no_message() {
        // Rows: a body that parses, a fault the parse meets, a fault within
        // the ceiling that only the check meets before authentication, a
        // fault past the ceiling, bodies with numbers written with leading
        // zeros, a trailing `.` or a `-` on its own, seven faults in the leaf
        // of a 200 wrapper body, and four in the leaf at 63 and at 20000
        // wrappers, each with the body that spells the value the server
        // reads, or `None` when it refuses the body. The service sends no
        // message field for a signed body with a syntax fault (measured
        // 2026-11-19 and 2026-11-20, us-east-1) and refuses each leaf fault
        // before authentication (measured in us-east-1: the control byte and
        // the unknown escape in a string on 2026-11-20, unsigned, badly
        // signed and signed; the `\u` before the closing quote, SOH before a
        // value, `tru`, the missing colon and the missing comma on 2026-11-24,
        // unsigned and badly signed; a number that starts with `+` or `.`,
        // and `/` and `h`, the bytes on either side of the range the service
        // takes after `\u`, on 2026-11-25, unsigned and badly signed). It
        // reads a number written with leading zeros as the decimal number it
        // spells, a `-` on its own as 0 and digits that end in a `.` as the
        // digits (measured 2026-11-21, us-east-1), so such a body is read at
        // every depth, with the bytes of its strings as sent. The parse and
        // the check give each row the same answer. The parse recurses, so the
        // rows run on a worker-sized stack.
        let nested = |leaf: &[u8]| {
            let levels = UNAUTHENTICATED_PARSE_DEPTH + 1000;
            [b"[".repeat(levels), leaf.to_vec(), b"]".repeat(levels)].concat()
        };
        let named = br#"{"TableName": "t"}"#.to_vec();
        let rows = [
            (named.clone(), Some(named)),
            (b"".to_vec(), None),
            (truncated_body(200), None),
            (truncated_body(20000), None),
            (
                br#"{"x": 01, "a": [00, -01, 01.5, 00.5, 01e1, 0001, -00, -010], "m": {"y": 01}}"#
                    .to_vec(),
                Some(
                    br#"{"x": 1, "a": [0, -1, 1.5, 0.5, 10.0, 1, -0.0, -10], "m": {"y": 1}}"#
                        .to_vec(),
                ),
            ),
            (
                br#"{"k\"01": "a\"01", "N": "007", "x": [01, 0, 0.05, 1e-05, 100]}"#.to_vec(),
                Some(br#"{"k\"01": "a\"01", "N": "007", "x": [1, 0, 0.05, 1e-05, 100]}"#.to_vec()),
            ),
            (nested(b"01"), Some(nested(b"1"))),
            (br#"{"x": 01,}"#.to_vec(), None),
            (
                br#"{"x": 1., "a": [0., -1., 1000001., -, 01., -0., 1.0], "m": {"y": -}}"#.to_vec(),
                Some(
                    br#"{"x": 1, "a": [0, -1, 1000001, 0, 1, -0.0, 1.0], "m": {"y": 0}}"#.to_vec(),
                ),
            ),
            (
                br#"{"k.": "1.", "N": "-", "x": [1., 1.5, 1e5, 1E+5, -1, 0]}"#.to_vec(),
                Some(br#"{"k.": "1.", "N": "-", "x": [1, 1.5, 1e5, 1E+5, -1, 0]}"#.to_vec()),
            ),
            (nested(b"-"), Some(nested(b"0"))),
            (deep_body_with_leaf(200, br#"{"S":"le\u"}"#), None),
            (deep_body_with_leaf(200, b"{\"S\":\x01\"leaf\"}"), None),
            (deep_body_with_leaf(200, br#"{"S":tru}"#), None),
            (deep_body_with_leaf(200, br#"{"S" "leaf"}"#), None),
            (deep_body_with_leaf(200, br#"{"S":"leaf" "T":"x"}"#), None),
            (deep_body_with_leaf(200, b"{\"S\":\"le\x01af\"}"), None),
            (deep_body_with_leaf(200, br#"{"S":"le\qaf"}"#), None),
            (deep_body_with_leaf(63, br#"{"S":+1}"#), None),
            (deep_body_with_leaf(20000, br#"{"S":+1}"#), None),
            (deep_body_with_leaf(63, br#"{"S":.5}"#), None),
            (deep_body_with_leaf(20000, br#"{"S":.5}"#), None),
            (deep_body_with_leaf(63, br#"{"S":"le\u000/af"}"#), None),
            (deep_body_with_leaf(20000, br#"{"S":"le\u000/af"}"#), None),
            (deep_body_with_leaf(63, br#"{"S":"le\u000haf"}"#), None),
            (deep_body_with_leaf(20000, br#"{"S":"le\u000haf"}"#), None),
        ];
        // Numbers the service refuses in an integer member with "Bad number
        // format" and skips outside its model, the fractions `-.5` and `1.e7`
        // it reads (#720), and `+1`, `.5` and `0x10`, which it refuses with no
        // message (measured 2026-11-21 and 2026-11-22, us-east-1): each stays
        // as sent, so the parse refuses the body. The check before
        // authentication is not run on these rows: it reads a number as `-`
        // or a digit and then any run of number bytes, as the service does
        // with `1e` and `-` (the pass test below), so it passes every row
        // that starts that way.
        let refused = [
            "-.", "1e", "1E", "1e+", "1.e", "1.5e", "1e5.", "--1", "1-", "1.5.5", "1+1", "-e",
            "-.5", "1.e7", "+1", ".5", "0x10",
        ]
        .map(|number| format!(r#"{{"x": {number}}}"#).into_bytes());
        std::thread::Builder::new()
            .stack_size(REQUEST_WORKER_STACK_SIZE)
            .spawn(move || {
                for (row, (body, reads_as)) in rows.iter().enumerate() {
                    let parsed = parse(body);
                    if let (Ok(value), Some(spelled)) = (&parsed, reads_as) {
                        assert_eq!(*value, parse(spelled).unwrap(), "row {row}");
                    }
                    for answer in [
                        parsed.map(drop),
                        check_request_syntax(body),
                        check_request_value(body, nesting_depth(body)),
                    ] {
                        match answer {
                            Ok(()) => assert!(reads_as.is_some(), "row {row} must be refused"),
                            Err(DynamoDbError::SerializationException(m)) => {
                                assert!(reads_as.is_none() && m.is_empty(), "row {row}: {m:?}");
                            }
                            Err(e) => panic!("row {row}: {e:?}"),
                        }
                    }
                }
                for (row, body) in refused.iter().enumerate() {
                    match parse(body) {
                        Err(DynamoDbError::SerializationException(m)) if m.is_empty() => {}
                        answer => panic!("refused row {row}: {answer:?}"),
                    }
                }
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn the_syntax_check_passes_what_the_service_authenticates_first() {
        // Rows: bodies the service's check before authentication passes.
        // Complete bodies far past the ceiling, bytes after a complete body,
        // an invalid UTF-8 byte in a string and a lone surrogate escape
        // (measured 2026-11-19, us-east-1: unsigned, each is a
        // MissingAuthenticationTokenException), and each leaf of
        // `LOOSE_LEAVES` at 63 and at 20000 wrappers (measured 2026-11-24 and
        // 2026-11-25).
        // This runs on the default test-thread stack, where a parse that
        // recursed a million levels would overflow, so it also shows that the
        // check does not recurse.
        let mut rows = vec![
            [b"[".repeat(1_000_000), b"]".repeat(1_000_000)].concat(),
            deep_body(20000),
            [deep_body(2000), b"x".to_vec()].concat(),
            deep_body_with_leaf(200, b"{\"S\":\"le\xffaf\"}"),
            deep_body_with_leaf(200, br#"{"S":"le\ud800af"}"#),
        ];
        for wrappers in [63, 20000] {
            rows.extend(LOOSE_LEAVES.map(|leaf| deep_body_with_leaf(wrappers, leaf)));
        }
        for body in &rows {
            let depth = nesting_depth(body);
            assert!(depth > UNAUTHENTICATED_PARSE_DEPTH, "{} bytes", body.len());
            assert!(check_request_syntax(body).is_ok(), "{} bytes", body.len());
        }
    }
    #[test]
    fn search_vectors_eof_faults_are_validation_errors_with_the_parser_text() {
        let rows: [(&[u8], &str); 7] = [
            (b"", "EOF while parsing a value at line 1 column 0"),
            (b"  ", "EOF while parsing a value at line 1 column 2"),
            (b"\t", "EOF while parsing a value at line 1 column 1"),
            (b"\n", "EOF while parsing a value at line 2 column 0"),
            (b" \n  ", "EOF while parsing a value at line 2 column 2"),
            (
                br#"{"TableName":"#,
                "EOF while parsing a value at line 1 column 13",
            ),
            (
                br#"{"TableName":"x","#,
                "EOF while parsing a value at line 1 column 17",
            ),
        ];
        for (body, expected) in rows {
            let depth = nesting_depth(body);
            let parsed =
                parse_request_value_for_operation(body, depth, "SearchVectors").unwrap_err();
            assert!(
                matches!(parsed, DynamoDbError::ValidationException(_)),
                "{parsed:?}"
            );
            assert_eq!(parsed.message(), expected);
            let put = parse_request_value(body, depth).unwrap_err();
            assert!(matches!(put, DynamoDbError::SerializationException(_)));
            assert!(put.message().is_empty());
            assert!(
                check_before_authentication_for_operation(body, depth, "SearchVectors").is_ok()
            );
            if !body.is_empty() {
                let pre =
                    check_before_authentication_for_operation(body, depth, "PutItem").unwrap_err();
                assert!(matches!(pre, DynamoDbError::SerializationException(_)));
                assert!(pre.message().is_empty());
            }
        }
        let deep_body = format!("{{\"x\":{}", "[".repeat(MAX_REQUEST_JSON_DEPTH));
        let deep_depth = nesting_depth(deep_body.as_bytes());
        assert!(deep_depth > MAX_REQUEST_JSON_DEPTH);
        let deep =
            parse_request_value_for_operation(deep_body.as_bytes(), deep_depth, "SearchVectors")
                .unwrap_err();
        assert!(matches!(deep, DynamoDbError::SerializationException(_)));
        assert!(deep.message().is_empty());
        let deep_put = parse_request_value(deep_body.as_bytes(), deep_depth).unwrap_err();
        assert!(matches!(deep_put, DynamoDbError::SerializationException(_)));
        assert!(deep_put.message().is_empty());
        let other_faults: [&[u8]; 5] = [
            b"}".as_slice(),
            br#"{"TopK":01,"#.as_slice(),
            br#"{"TableName":123,"IndexName":"i","#.as_slice(),
            br#"{"TableName":"t","IndexName":"i","SearchVector":[{"N":1}],"#.as_slice(),
            br#"{"Unknown":1."#.as_slice(),
        ];
        for body in other_faults {
            let depth = nesting_depth(body);
            let parsed =
                parse_request_value_for_operation(body, depth, "SearchVectors").unwrap_err();
            assert!(matches!(parsed, DynamoDbError::SerializationException(_)));
            assert!(parsed.message().is_empty());
            assert!(
                check_before_authentication_for_operation(body, depth, "SearchVectors").is_ok()
            );
        }
    }

    #[test]
    fn eof_messages_match_serde_for_cut_bodies() {
        // Every prefix of these documents, cut anywhere: the linear scan gives
        // the parser's EOF text when the parser fails at EOF, and none when
        // the prefix parses or fails with a different fault.
        let documents: [&[u8]; 4] = [
            br#"{"a":[1,{"b":"x\ny"},true,null,false,1.5e2,-3,{"c":[]}]}"#,
            b"  [ \"a\\\"b\\\\c\\u00e9\", -0.5e+10 , {} ]\n",
            b"{\n  \"k\" : [\n    true,\n    false\n  ]\n}",
            b"\"x\" ",
        ];
        for document in documents {
            for cut in 0..=document.len() {
                let body = &document[..cut];
                let expected = match serde_json::from_slice::<Value>(body) {
                    Ok(_) => None,
                    Err(error) if error.classify() == serde_json::error::Category::Eof => {
                        Some(error.to_string())
                    }
                    Err(_) => None,
                };
                assert_eq!(
                    eof_message(body),
                    expected,
                    "cut {cut}: {:?}",
                    String::from_utf8_lossy(body)
                );
            }
        }
    }

    #[test]
    fn search_vectors_past_the_ceiling_gets_the_serialization_refusal() {
        // Bodies past MAX_REQUEST_JSON_DEPTH get the message-less refusal for
        // every operation, as main does, without recursing or parsing the tree.
        for wrappers in [
            MAX_REQUEST_JSON_DEPTH + 1,
            6_000,
            16_000,
            16_001,
            20_000,
            100_000,
            1_000_000,
        ] {
            let rows = [
                format!("{{\"x\":{}", "[".repeat(wrappers)).into_bytes(),
                format!("{{\"x\":{}{{", "{\"a\":".repeat(wrappers)).into_bytes(),
                format!("{{\"x\":{}{{\"a\":", "[".repeat(wrappers)).into_bytes(),
            ];
            for body in rows {
                let depth = nesting_depth(&body);
                assert!(depth > MAX_REQUEST_JSON_DEPTH, "depth {depth}");
                let answer =
                    parse_request_value_for_operation(&body, depth, "SearchVectors").unwrap_err();
                assert!(
                    matches!(answer, DynamoDbError::SerializationException(_)),
                    "{answer:?}"
                );
                assert!(answer.message().is_empty());
                let put = parse_request_value(&body, depth).unwrap_err();
                assert!(matches!(put, DynamoDbError::SerializationException(_)));
                assert!(put.message().is_empty());
            }
        }
        let complete = format!("{{\"x\":{}{}}}", "[".repeat(6_000), "]".repeat(6_000));
        let wrong_closer = format!("{{\"x\":{}}}", "[".repeat(6_000));
        for body in [complete, wrong_closer] {
            let depth = nesting_depth(body.as_bytes());
            assert!(depth > MAX_REQUEST_JSON_DEPTH);
            let answer = parse_request_value_for_operation(body.as_bytes(), depth, "SearchVectors")
                .unwrap_err();
            assert!(matches!(answer, DynamoDbError::SerializationException(_)));
            assert!(answer.message().is_empty());
        }
        let big = format!("{{\"x\":{}", "[".repeat(16_777_211));
        let depth = nesting_depth(big.as_bytes());
        let answer =
            parse_request_value_for_operation(big.as_bytes(), depth, "SearchVectors").unwrap_err();
        assert!(matches!(answer, DynamoDbError::SerializationException(_)));
        assert!(answer.message().is_empty());
    }
}
