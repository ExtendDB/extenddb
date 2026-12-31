// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Mapping DynamoDB items to Couchbase documents.
//!
//! # Storage shape
//!
//! A DynamoDB item becomes one Couchbase document whose `item` field holds the
//! attributes in **native Couchbase JSON** — numbers are numbers, booleans are
//! booleans, maps are objects — so the data is directly usable by SQL++, FTS,
//! Analytics and any Couchbase tooling without an envelope in the way:
//!
//! ```json
//! {
//!   "_pk": "S#alice", "_sk": "N21003123", "_skraw": "123", "_fmt": 2,
//!   "item": { "pk": "alice", "sk": 123, "bal": 10.5,
//!             "tags": ["a","b"], "raw": "SGk=" },
//!   "_ddb": { "ss": ["/tags"], "b": ["/raw"] }
//! }
//! ```
//!
//! Plain JSON cannot express DynamoDB's full type system on its own — string
//! sets look like lists, binary looks like a string, 38-digit numbers overflow
//! an IEEE-754 double. The **`_ddb` sidecar** records only those non-inferable
//! bits as [JSON Pointer](https://www.rfc-editor.org/rfc/rfc6901) paths, grouped
//! by type, so [`document_to_item`] reconstructs the exact DynamoDB item. Values
//! JSON *can* express (S, small N, BOOL, NULL, M, L) need no hint.
//!
//! Numbers are stored native when they round-trip through an f64 losslessly and
//! as a string (flagged in `_ddb.n`) when they don't, so precision is never
//! lost while the common case stays idiomatic.
//!
//! `_pk`/`_sk` are derived, order-preserving key encodings used for lookups and
//! range scans (see [`crate::number`]); `_skraw` keeps the raw sort-key text.
//! Documents written before format 3 — the format-1 DynamoDB-JSON envelope and the
//! format-2 native body (`_fmt: 2`), both wrapped under `item` beside a top-level
//! `_tid` and other `_`-prefixed machinery — are still read (see
//! [`document_to_item`]), so old and new data can coexist during migration.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use extenddb_core::types::{AttributeValue, Item, KeySchemaElement, KeyType, ScalarAttributeType};
use serde_json::{Map, Number, Value, json};

use crate::number;

/// Document field holding the encoded partition key.
pub const F_PK: &str = "_pk";
/// Document field holding the encoded sort key.
pub const F_SK: &str = "_sk";
/// Document field holding the raw (unencoded) sort key text.
pub const F_SK_RAW: &str = "_skraw";
/// Document field holding the native attribute map (format 2 only — v3 lifts
/// attributes to the top level).
pub const F_ITEM: &str = "item";
/// Document field holding the DynamoDB type sidecar in format 2 (v3 nests it at
/// `_xdb.ddb`).
pub const F_META: &str = "_ddb";
/// Document field marking the format-2 storage version.
pub const F_FMT: &str = "_fmt";
/// Format 2: native attributes wrapped under `item`, machinery in `_`-siblings.
pub const FMT_NATIVE: i64 = 2;

/// Format 3: business attributes at the **top level**, all machinery consolidated
/// into one `_xdb` object in the body — so the document reads like idiomatic
/// Couchbase JSON. `_xdb` holds `pk`/`sk`/`skraw` (encoded keys), `ddb` (the type
/// sidecar), and — added by the engine — `tid` plus the `g<slot>pk`/`sk` GSI
/// keys. A body field (not an xattr) so transactional writes and N1QL DML
/// maintain it atomically. It carries no version marker: the read shim
/// discriminates on `_xdb` presence, so the value would never be inspected.
pub const F_XDB: &str = "_xdb";
/// Top-level partition-discriminator field. In the items collection the engine
/// writes it *inside* `_xdb` (see [`XK_TID`]) so the body carries exactly one
/// reserved key. The name is still used verbatim as a top-level field by the
/// stream_records / idempotency collections, which have their own code paths.
pub const F_TID: &str = "_tid";
// Sub-keys within the `_xdb` object.
const XK_PK: &str = "pk";
const XK_SK: &str = "sk";
const XK_SKRAW: &str = "skraw";
pub(crate) const XK_DDB: &str = "ddb";
/// The partition-discriminator (table id) inside `_xdb` — the engine sets it via
/// `attach_derived`, so the items body has `_xdb` as its only reserved key.
pub const XK_TID: &str = "tid";
/// A business attribute literally named `_xdb` can't sit at the top level beside
/// the machinery, so it is shadowed here (native value + its own type sidecar)
/// and restored on read. Vanishingly rare; keeps the round trip lossless.
const XK_SHADOW: &str = "shadow";
pub(crate) const XK_SHADOW_DDB: &str = "shadow_ddb";
/// For a deeply-nested item, the business attribute map serialized to a JSON
/// STRING and stowed here, so the stored document nests only ~2 levels and can be
/// staged through a query transaction's sub-document ops (#180). Present only on a
/// deep-wrapped document; the derived key fields (`pk`/`sk`/`tid`/`g<slot>…`) and
/// the type sidecar stay as normal shallow `_xdb` members beside it, so GSI/Scan
/// and point-ops are unaffected.
const XK_BODY: &str = "body";

/// Attribute bodies at or beyond this JSON nesting depth are stored deep-wrapped
/// (see [`XK_BODY`]). Couchbase's transaction staging uses the KV sub-document
/// API, whose nesting limit sits in the high-20s; this threshold leaves the
/// unwrapped document (depth ≈ attribute-body + 1) comfortable headroom below it
/// while still letting DynamoDB's full 32-level items through transactions.
const DEEP_WRAP_DEPTH: usize = 24;

/// Maximum JSON nesting depth of a value (a scalar is depth 1; each object/array
/// level adds one).
fn json_depth(v: &Value) -> usize {
    match v {
        Value::Object(m) => 1 + m.values().map(json_depth).max().unwrap_or(0),
        Value::Array(a) => 1 + a.iter().map(json_depth).max().unwrap_or(0),
        _ => 1,
    }
}

/// SQL++ path to the stored value of top-level attribute `attr` in a format-3
/// document, prefixed by `alias` (empty in index DDL). An attribute named
/// `_xdb` lives in the shadow, not at `alias._xdb` (that is the machinery).
pub fn user_attr_expr(alias: &str, attr: &str) -> String {
    let p = if alias.is_empty() {
        String::new()
    } else {
        format!("{alias}.")
    };
    let name = crate::conn::quote_ident(attr);
    if attr == F_XDB {
        format!("{p}`{F_XDB}`.`{XK_SHADOW}`.{name}")
    } else {
        format!("{p}{name}")
    }
}

/// SQL++ predicate: top-level attribute `attr` holds a DynamoDB Number — a
/// native JSON number, or a number too wide for a double that is stored as its
/// exact string and flagged in the `n` list of the type sidecar. Strings,
/// booleans, sets and lists are excluded.
pub fn number_attr_pred(alias: &str, attr: &str) -> String {
    let p = if alias.is_empty() {
        String::new()
    } else {
        format!("{alias}.")
    };
    // `flags` is the legacy v3.1 `n` ARRAY path (for `ARRAY_CONTAINS`); `sidecar` is
    // the sidecar MAP object itself, into which the v3.2 form puts `{ptr: "n"}`; `ptr`
    // is the attribute's JSON-pointer key in that map.
    let (flags, sidecar, ptr) = if attr == F_XDB {
        (
            format!("{p}`{F_XDB}`.`{XK_SHADOW_DDB}`.`{F_XDB}`.`n`"),
            format!("{p}`{F_XDB}`.`{XK_SHADOW_DDB}`.`{F_XDB}`"),
            String::new(),
        )
    } else {
        (
            format!("{p}`{F_XDB}`.`{XK_DDB}`.`n`"),
            format!("{p}`{F_XDB}`.`{XK_DDB}`"),
            format!("/{}", esc(attr)),
        )
    };
    let esc_ptr = crate::conn::escape(&ptr);
    // The v3.2 map arm accesses the sidecar entry for this attribute. Use a STATIC
    // quoted-identifier field access (`sidecar`.`/ptr`) for a non-empty pointer: it
    // renders canonically, so the TTL staleness check (`ttl_index_is_current`, which
    // normalizes and requires a containment match) reliably recognizes a current index
    // and rebuilds a stale one. The empty-pointer case (a shadowed attribute named
    // `_xdb`) can't be an empty identifier, so it uses dynamic field access.
    let map_access = if ptr.is_empty() {
        format!("({sidecar}).['']")
    } else {
        format!("({sidecar}).{}", crate::conn::quote_ident(&ptr))
    };
    // A Number is: a native JSON number; OR a wide number stored as a string and
    // flagged in the sidecar — the legacy ARRAY form (`n` holds this pointer), OR the
    // v3.2 MAP form (the sidecar maps this pointer to `"n"`). Matching both keeps the
    // TTL index + sweep correct across a mixed-format table during the lazy migration.
    format!(
        "(IS_NUMBER({v}) OR ARRAY_CONTAINS({flags}, '{esc_ptr}') OR {map_access} = 'n')",
        v = user_attr_expr(alias, attr),
    )
}

/// Separator between a key's type tag and its payload.
///
/// Printable on purpose: these encodings appear in N1QL literals, log lines and
/// document keys, and a control character makes all three awkward to work with.
/// Correctness does not depend on the character — the type tag is a fixed-width
/// prefix, so no value can be confused for another type — it only has to be
/// stable.
const TAG_SEP: char = '#';

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ItemError {
    #[error("item is missing key attribute `{0}`")]
    MissingKey(String),
    #[error("key attribute `{name}` must be of type {expected:?}")]
    KeyTypeMismatch {
        name: String,
        expected: ScalarAttributeType,
    },
    #[error("key attribute `{name}`: {source}")]
    Number {
        name: String,
        #[source]
        source: number::NumberError,
    },
    #[error("stored document is malformed: {0}")]
    Malformed(String),
}

/// Encode one key attribute into a string whose lexicographic order matches
/// DynamoDB's ordering for that attribute type.
///
/// * `S` — the string itself. DynamoDB orders strings by UTF-8 bytes, which is
///   what Rust `str` comparison and N1QL string comparison both do.
/// * `N` — the order-preserving numeric encoding. **This is the whole point:**
///   it keeps all 38 significant digits orderable without a native numeric type.
/// * `B` — lowercase hex. DynamoDB orders binary as unsigned bytes, and hex
///   preserves that order while staying printable.
pub fn encode_key(
    name: &str,
    expected: ScalarAttributeType,
    value: &AttributeValue,
) -> Result<String, ItemError> {
    let encoded = match (expected, value) {
        (ScalarAttributeType::S, AttributeValue::S(s)) => format!("S{TAG_SEP}{s}"),
        (ScalarAttributeType::N, AttributeValue::N(n)) => {
            let enc = number::encode(n).map_err(|source| ItemError::Number {
                name: name.to_string(),
                source,
            })?;
            format!("N{TAG_SEP}{enc}")
        }
        (ScalarAttributeType::B, AttributeValue::B(b)) => {
            let hex: String = b.iter().map(|byte| format!("{byte:02x}")).collect();
            format!("B{TAG_SEP}{hex}")
        }
        _ => {
            return Err(ItemError::KeyTypeMismatch {
                name: name.to_string(),
                expected,
            });
        }
    };
    Ok(encoded)
}

/// Look up a key attribute's declared scalar type from the table's attribute
/// definitions.
fn key_type(
    name: &str,
    attr_types: &[(String, ScalarAttributeType)],
) -> Option<ScalarAttributeType> {
    attr_types.iter().find(|(n, _)| n == name).map(|(_, t)| *t)
}

/// The (partition, sort) key names from a key schema, in schema order.
///
/// This returns the first element as the partition key and the LAST as the sort
/// key, which is correct only for a simple one-HASH + optional-one-RANGE schema.
/// Callers that must honor every part of a composite key ("(a,b | x,y)") — index
/// Scan ordering, the write-path derived columns — must use [`index_key_parts`],
/// which splits by `KeyType`.
pub fn key_names(key_schema: &[KeySchemaElement]) -> (Option<&str>, Option<&str>) {
    let mut pk = None;
    let mut sk = None;
    for (i, el) in key_schema.iter().enumerate() {
        if i == 0 {
            pk = Some(el.attribute_name.as_str());
        } else {
            sk = Some(el.attribute_name.as_str());
        }
    }
    (pk, sk)
}

/// Split a key schema into (hash parts, range parts) by `KeyType`, in schema order.
/// A DynamoDB key is one HASH + optional RANGE, but ExtendDB composite index keys
/// can carry several of each; every part matters for ordering and for the derived
/// Couchbase columns, so correctness-sensitive callers use this rather than the
/// first/last shortcut of [`key_names`].
pub fn index_key_parts(key_schema: &[KeySchemaElement]) -> (Vec<&str>, Vec<&str>) {
    let mut hash = Vec::new();
    let mut range = Vec::new();
    for el in key_schema {
        match el.key_type {
            KeyType::Hash => hash.push(el.attribute_name.as_str()),
            KeyType::Range => range.push(el.attribute_name.as_str()),
        }
    }
    (hash, range)
}

// --------------------------------------------------------------------------- //
// Native-JSON conversion (the `item` body) + `_ddb` type sidecar
// --------------------------------------------------------------------------- //

/// Escape one path segment for an RFC 6901 JSON Pointer (`~`→`~0`, `/`→`~1`).
fn esc(seg: &str) -> String {
    seg.replace('~', "~0").replace('/', "~1")
}

/// Collector for the non-inferable DynamoDB types, as JSON Pointer paths.
#[derive(Default)]
struct Meta {
    b: Vec<String>,
    ss: Vec<String>,
    ns: Vec<String>,
    bs: Vec<String>,
    n: Vec<String>,
}

impl Meta {
    /// The v3.2 sidecar: a MAP from each non-inferable attribute's JSON-pointer path
    /// to its type tag — `{"/tags":"ss","/raw":"b","/big":"n"}`. One entry per path
    /// (an attribute has exactly one type), so a single sub-document op can clear the
    /// entry for one attribute. (v3.1 wrote arrays of pointers grouped by tag; the
    /// reader accepts both — see [`MetaSets::from_ddb`].)
    fn into_value(self) -> Option<Value> {
        let mut m = Map::new();
        for (tag, ptrs) in [
            ("b", self.b),
            ("ss", self.ss),
            ("ns", self.ns),
            ("bs", self.bs),
            ("n", self.n),
        ] {
            for ptr in ptrs {
                m.insert(ptr, Value::String(tag.to_string()));
            }
        }
        if m.is_empty() {
            None
        } else {
            Some(Value::Object(m))
        }
    }
}

/// The sidecar as fast-lookup sets, for reconstruction.
struct MetaSets {
    b: HashSet<String>,
    ss: HashSet<String>,
    ns: HashSet<String>,
    bs: HashSet<String>,
    n: HashSet<String>,
}

impl MetaSets {
    fn empty() -> Self {
        Self {
            b: HashSet::new(),
            ss: HashSet::new(),
            ns: HashSet::new(),
            bs: HashSet::new(),
            n: HashSet::new(),
        }
    }

    /// The pointer set for a type tag, or `None` for an unknown tag.
    fn set_mut(&mut self, tag: &str) -> Option<&mut HashSet<String>> {
        match tag {
            "b" => Some(&mut self.b),
            "ss" => Some(&mut self.ss),
            "ns" => Some(&mut self.ns),
            "bs" => Some(&mut self.bs),
            "n" => Some(&mut self.n),
            _ => None,
        }
    }

    /// Build from a `ddb` sidecar object (format 2's top-level `_ddb`, or v3's
    /// `_xdb.ddb`, or a shadow's `shadow_ddb`). A **dual reader**: it accepts both
    /// the v3.2 MAP form (`{pointer: tag}`, values are strings) and the legacy v3.1
    /// ARRAY form (`{tag: [pointer, …]}`, values are arrays), so a document written
    /// by either release decodes identically — so existing data needs no hard
    /// cutover to be READ. (Existing docs are nonetheless converted to the map form
    /// eagerly by the reconcile worker, plus on their next write — see
    /// `bootstrap::CATALOG_VERSION`.) The two forms are told apart by each entry's
    /// value type.
    fn from_ddb(ddb: Option<&Value>) -> Self {
        let mut sets = Self::empty();
        let Some(Value::Object(m)) = ddb else {
            return sets;
        };
        for (key, val) in m {
            match val {
                // v3.2: key is the JSON-pointer path, value is the type tag.
                Value::String(tag) => {
                    if let Some(set) = sets.set_mut(tag) {
                        set.insert(key.clone());
                    }
                }
                // v3.1 (legacy): key is the type tag, value is the pointer array.
                Value::Array(ptrs) => {
                    if let Some(set) = sets.set_mut(key) {
                        for p in ptrs {
                            if let Some(s) = p.as_str() {
                                set.insert(s.to_string());
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        sets
    }

    fn from_doc(doc: &Value) -> Self {
        Self::from_ddb(doc.get(F_META))
    }
}

/// Move the shallow attributes of a round 1 deep-wrapped document out of `_xdb.body`
/// to the top level, which is where the current encoder keeps them (CB-14). Round 1
/// serialized ALL of a deep item's attributes into the body string; the TTL index,
/// the TTL sweep and the vector pre-filter read top-level fields only, so such an
/// item never expired. Exactly the attributes the encoder would leave unwrapped
/// (`1 + depth < DEEP_WRAP_DEPTH`) move; the deep ones stay in the body (which is
/// dropped when nothing deep is left). A top-level attribute of the same name wins,
/// as it does in [`decode`], so the stale body copy is dropped. Returns `true` if
/// the document changed; a document already in the current shape returns `false`
/// (idempotent), and the type sidecar needs no change (its pointers name the
/// attribute, not its location).
pub(crate) fn lift_shallow_body_attrs(doc: &mut Value) -> bool {
    let Some(obj) = doc.as_object_mut() else {
        return false;
    };
    let Some(Value::Object(xdb)) = obj.get_mut(F_XDB) else {
        return false;
    };
    let Some(Value::String(s)) = xdb.get(XK_BODY) else {
        return false;
    };
    let Ok(Value::Object(attrs)) = serde_json::from_str::<Value>(s) else {
        return false; // unreadable body: leave it for decode to report
    };
    let mut lift = Vec::new();
    let mut keep = Map::new();
    for (k, v) in attrs {
        if k != F_XDB && 1 + json_depth(&v) < DEEP_WRAP_DEPTH {
            lift.push((k, v));
        } else {
            keep.insert(k, v);
        }
    }
    if lift.is_empty() {
        return false;
    }
    if keep.is_empty() {
        xdb.remove(XK_BODY);
    } else if let Ok(s) = serde_json::to_string(&Value::Object(keep)) {
        xdb.insert(XK_BODY.to_string(), json!(s));
    } else {
        return false;
    }
    for (k, v) in lift {
        obj.entry(k).or_insert(v);
    }
    true
}

/// What the CB-14 lift did with one document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LiftDoc {
    /// Rewritten to the current layout.
    Converted,
    /// Gone, or already current (a concurrent write got there first).
    Settled,
    /// The scan matched it but the lift cannot convert it (unreadable body, or a body
    /// without the key): skipped for good, never blocking the rest.
    Poison,
    /// Could not be leased or kept losing the CAS: try again on a later pass.
    Busy,
}

/// Why a document the lift left unchanged was left: still in the round 1 shape
/// (`Poison`, the lift cannot convert it) or not (`Settled`).
pub(crate) fn classify_unlifted(doc: &Value, hash_key_attr: &str) -> LiftDoc {
    let wrapped = doc
        .get(F_XDB)
        .and_then(|x| x.get(XK_BODY))
        .is_some_and(|b| !b.is_null());
    let key_on_top = if hash_key_attr == F_XDB {
        doc.get(F_XDB)
            .and_then(|x| x.get(XK_SHADOW))
            .and_then(|s| s.get(hash_key_attr))
            .is_some()
    } else {
        doc.get(hash_key_attr).is_some()
    };
    if wrapped && !key_on_top {
        LiftDoc::Poison
    } else {
        LiftDoc::Settled
    }
}

/// N1QL predicate (for an aliased `items` row) selecting documents still in the
/// round 1 deep-wrapped shape: they carry `_xdb.body` and lack the table's hash key
/// attribute at the top level (the current encoder always keeps keys there, so the
/// absence is what tells the two shapes apart without decoding the body). Shared by
/// the migration's scan and its tests.
pub(crate) fn legacy_body_predicate(alias: &str, hash_key_attr: &str) -> String {
    format!(
        "({alias}.{} AND {} IS MISSING)",
        legacy_body_index_cond(),
        user_attr_expr(alias, hash_key_attr)
    )
}

/// The part of [`legacy_body_predicate`] that a partial index can hold: the document
/// carries `_xdb.body`. The index `WHERE` and the scan repeat it verbatim, so the
/// planner serves the scan from the index (a round 1 item has a body; so does a
/// current deep item, but nothing else does).
pub(crate) fn legacy_body_index_cond() -> String {
    format!("`{F_XDB}`.`{XK_BODY}` IS NOT MISSING")
}

/// The largest integer magnitude (2^53) that survives the query-transaction path
/// intact. Writes default to the Couchbase query service, which numericizes a JSON
/// number as an IEEE-754 double — so an integer literal beyond 2^53, although
/// serde_json holds it exactly on the KV path, is rounded when it round-trips
/// through N1QL (the #99 drift QE found). Keep only integers within this range
/// native; wider ones (and i64::MIN, whose magnitude exceeds it) fall back to the
/// exact string form, which never loses a digit — the same treatment integers wider
/// than u64 already get.
const MAX_SAFE_NATIVE_INT: i64 = 1 << 53; // 9_007_199_254_740_992

/// A DynamoDB number canonical string that round-trips through an f64 becomes a
/// native JSON number; otherwise `None` (caller stores it as a string).
fn native_number(n: &str) -> Option<Number> {
    // Integers with no fractional part: native only within the f64-safe range, so the
    // value survives the query-transaction (N1QL double) path. Wider integers — and
    // i64::MIN — fall through to the exact string form below (#99).
    if !n.contains('.') && !n.contains('e') && !n.contains('E') {
        if let Ok(i) = n.parse::<i64>()
            && (-MAX_SAFE_NATIVE_INT..=MAX_SAFE_NATIVE_INT).contains(&i)
        {
            return Some(Number::from(i));
        }
        // Out of the safe range, or too wide for i64 → store the exact string.
        return None;
    }
    let f: f64 = n.parse().ok()?;
    if !f.is_finite() {
        return None;
    }
    let num = Number::from_f64(f)?;
    // "Lossless" has to mean lossless through the *actual* storage path, not just
    // std's format/parse. The document is serialized to the wire by serde_json and
    // parsed back on read (both parses are correctly rounded: serde_json is built
    // with `float_roundtrip`, so the spelling of a double cannot change it), and
    // std's formatter prints the shortest string that parses back to the same
    // double. We still keep a decimal native only when a full
    // serialize → parse → canonicalize reproduces the input exactly (a token
    // like "0.10000000000000001" is the same double as 0.1 but not the same
    // number); otherwise it falls back to the exact string form (flagged in
    // `_ddb.n`), which never loses precision.
    let reparsed: Number = serde_json::from_str(&num.to_string()).ok()?;
    if number_to_canonical(&reparsed) == n {
        Some(num)
    } else {
        None
    }
}

/// A JSON number back to its DynamoDB canonical decimal string. Rust's `f64`
/// `Display` is shortest-round-trip and positional (never scientific), which is
/// exactly DynamoDB's canonical form.
fn number_to_canonical(num: &Number) -> String {
    if let Some(i) = num.as_i64() {
        return i.to_string();
    }
    if let Some(u) = num.as_u64() {
        return u.to_string();
    }
    match num.as_f64() {
        Some(f) => format!("{f}"),
        None => num.to_string(),
    }
}

/// One AttributeValue to native JSON, recording non-inferable types in `meta`.
fn av_to_native(av: &AttributeValue, ptr: &str, meta: &mut Meta) -> Value {
    match av {
        AttributeValue::S(s) => Value::String(s.clone()),
        AttributeValue::N(n) => {
            // CB-49: what is stored is the folded text, so what is stored equals
            // what is compared and encoded (identity on the default build).
            let n = number::fold_decimal_digits(n);
            match native_number(&n) {
                Some(num) => Value::Number(num),
                None => {
                    meta.n.push(ptr.to_string());
                    Value::String(n.into_owned())
                }
            }
        }
        AttributeValue::B(b) => {
            meta.b.push(ptr.to_string());
            Value::String(B64.encode(b))
        }
        AttributeValue::Bool(x) => Value::Bool(*x),
        AttributeValue::Null => Value::Null,
        AttributeValue::L(list) => Value::Array(
            list.iter()
                .enumerate()
                .map(|(i, e)| av_to_native(e, &format!("{ptr}/{i}"), meta))
                .collect(),
        ),
        AttributeValue::M(map) => Value::Object(
            map.iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        av_to_native(v, &format!("{ptr}/{}", esc(k)), meta),
                    )
                })
                .collect(),
        ),
        AttributeValue::SS(set) => {
            meta.ss.push(ptr.to_string());
            Value::Array(set.iter().map(|s| Value::String(s.clone())).collect())
        }
        AttributeValue::NS(set) => {
            meta.ns.push(ptr.to_string());
            // Per element: native number when lossless, else the exact string.
            Value::Array(
                set.iter()
                    .map(|n| {
                        let n = number::fold_decimal_digits(n);
                        match native_number(&n) {
                            Some(num) => Value::Number(num),
                            None => Value::String(n.into_owned()),
                        }
                    })
                    .collect(),
            )
        }
        AttributeValue::BS(set) => {
            meta.bs.push(ptr.to_string());
            Value::Array(set.iter().map(|b| Value::String(B64.encode(b))).collect())
        }
    }
}

/// A single AttributeValue to its native JSON value — for building SQL++
/// literals that compare against the stored native body. Type hints don't affect
/// a value comparison, so they're discarded.
pub fn to_native_json(av: &AttributeValue) -> Value {
    let mut meta = Meta::default();
    av_to_native(av, "", &mut meta)
}

fn b64_decode(s: &str) -> Result<Vec<u8>, ItemError> {
    B64.decode(s)
        .map_err(|e| ItemError::Malformed(format!("invalid base64 in stored binary: {e}")))
}

/// Whether a stored string is a valid DynamoDB number — how tolerant decode checks a
/// string the sidecar flags as a number (or that sits in an NS) before trusting it.
fn is_number(s: &str) -> bool {
    number::encode(s).is_ok()
}

/// One native JSON value back to an AttributeValue, using the sidecar.
///
/// `tol` selects the decode discipline. Strict (`false`, the write-read-current and
/// backup paths) rejects a value that contradicts its sidecar hint — a corrupt
/// document must not read back as a silently-different item. Tolerant (`true`, the
/// Query/Scan/GetItem read paths via [`document_to_item_lenient`]) never errors: a
/// value that contradicts its hint is decoded as its plain inferred type, so one
/// natively-edited doc that disagrees with the sidecar degrades to its JSON shape
/// instead of 500-ing a whole Scan page (#102).
fn native_to_av(
    v: &Value,
    ptr: &str,
    m: &MetaSets,
    tol: bool,
) -> Result<AttributeValue, ItemError> {
    Ok(match v {
        Value::Null => AttributeValue::Null,
        Value::Bool(b) => AttributeValue::Bool(*b),
        Value::Number(num) => AttributeValue::N(number_to_canonical(num)),
        Value::String(s) => {
            if m.b.contains(ptr) {
                match b64_decode(s) {
                    Ok(bytes) => AttributeValue::B(bytes),
                    // Tolerant: a non-base64 string flagged binary reads back as the
                    // string it is, rather than failing the read.
                    Err(e) if tol => {
                        warn_decode(ptr, "binary field is not valid base64; reading as string");
                        let _ = e;
                        AttributeValue::S(s.clone())
                    }
                    Err(e) => return Err(e),
                }
            } else if m.n.contains(ptr) && (!tol || is_number(s)) {
                AttributeValue::N(s.clone())
            } else {
                // Tolerant: a flagged string that is not a number (an out-of-band
                // edit) reads back as the string it is — never an N that is not one.
                if m.n.contains(ptr) {
                    warn_decode(ptr, "number field is not a valid number; reading as string");
                }
                AttributeValue::S(s.clone())
            }
        }
        Value::Array(a) => {
            // A set hint is honored only when every member fits it; a contradicting
            // member (tolerant) makes the whole value decode as a plain List so no
            // data is dropped or rejected.
            if m.ss.contains(ptr) && (!tol || a.iter().all(Value::is_string)) {
                AttributeValue::SS(
                    a.iter()
                        .filter_map(|e| e.as_str().map(String::from))
                        .collect(),
                )
            } else if m.ns.contains(ptr)
                && (!tol
                    || a.iter()
                        .all(|e| e.is_number() || e.as_str().is_some_and(is_number)))
            {
                // A string member is a number too wide for a double (stored exact);
                // tolerant decode accepts it only if it IS a number — an NS never
                // holds a non-number (#102), so `[1, "two"]` falls through to a List.
                let mut set = BTreeSet::new();
                for e in a {
                    match e {
                        Value::Number(num) => set.insert(number_to_canonical(num)),
                        Value::String(s) => set.insert(s.clone()),
                        _ => {
                            return Err(ItemError::Malformed("number set has a non-number".into()));
                        }
                    };
                }
                AttributeValue::NS(set)
            } else if m.bs.contains(ptr)
                && (!tol
                    || a.iter()
                        .all(|e| e.as_str().is_some_and(|s| B64.decode(s).is_ok())))
            {
                let mut set = BTreeSet::new();
                for e in a {
                    let s = e.as_str().ok_or_else(|| {
                        ItemError::Malformed("binary set has a non-string".into())
                    })?;
                    set.insert(b64_decode(s)?);
                }
                AttributeValue::BS(set)
            } else {
                if tol && (m.ss.contains(ptr) || m.ns.contains(ptr) || m.bs.contains(ptr)) {
                    warn_decode(ptr, "set field contradicts its sidecar; reading as a list");
                }
                let mut list = Vec::with_capacity(a.len());
                for (i, e) in a.iter().enumerate() {
                    list.push(native_to_av(e, &format!("{ptr}/{i}"), m, tol)?);
                }
                AttributeValue::L(list)
            }
        }
        Value::Object(o) => {
            let mut map = BTreeMap::new();
            for (k, val) in o {
                map.insert(
                    k.clone(),
                    native_to_av(val, &format!("{ptr}/{}", esc(k)), m, tol)?,
                );
            }
            AttributeValue::M(map)
        }
    })
}

/// Rate-limited WARN for a tolerant decode degradation (#102): the first handful,
/// then suppressed, so a page full of the same corruption can't flood the log.
fn warn_decode(ptr: &str, what: &str) {
    use std::sync::atomic::{AtomicU64, Ordering};
    static N: AtomicU64 = AtomicU64::new(0);
    let seen = N.fetch_add(1, Ordering::Relaxed);
    if seen < 20 {
        tracing::warn!(path = %ptr, "tolerant decode: {what}");
    }
}

/// Build the Couchbase document for an item.
///
/// Returns the document and the document key to store it under.
pub fn item_to_document(
    item: &Item,
    key_schema: &[KeySchemaElement],
    attr_types: &[(String, ScalarAttributeType)],
) -> Result<(String, Value), ItemError> {
    let (pk_name, sk_name) = key_names(key_schema);
    let pk_name = pk_name.ok_or_else(|| ItemError::Malformed("empty key schema".into()))?;

    let pk_value = item
        .get(pk_name)
        .ok_or_else(|| ItemError::MissingKey(pk_name.to_string()))?;
    let pk_type = key_type(pk_name, attr_types).ok_or_else(|| {
        ItemError::Malformed(format!("no attribute definition for key `{pk_name}`"))
    })?;
    let pk_enc = encode_key(pk_name, pk_type, pk_value)?;

    let (sk_enc, sk_raw) = match sk_name {
        Some(sk_name) => {
            let sk_value = item
                .get(sk_name)
                .ok_or_else(|| ItemError::MissingKey(sk_name.to_string()))?;
            let sk_type = key_type(sk_name, attr_types).ok_or_else(|| {
                ItemError::Malformed(format!("no attribute definition for key `{sk_name}`"))
            })?;
            let raw = match sk_value {
                AttributeValue::S(s) => s.clone(),
                AttributeValue::N(n) => number::fold_decimal_digits(n).into_owned(),
                AttributeValue::B(b) => b.iter().map(|byte| format!("{byte:02x}")).collect(),
                _ => {
                    return Err(ItemError::KeyTypeMismatch {
                        name: sk_name.to_string(),
                        expected: sk_type,
                    });
                }
            };
            (Some(encode_key(sk_name, sk_type, sk_value)?), Some(raw))
        }
        None => (None, None),
    };

    // Format 3: attributes go in as native Couchbase JSON at the TOP LEVEL, and
    // the type sidecar lives inside the single `_xdb` machinery object — so the
    // document body reads like idiomatic Couchbase JSON.
    let mut meta = Meta::default();
    let mut body = Map::new();
    // The one top-level machinery key is `_xdb` (the table id lives inside it, so
    // an attribute named `_tid` is fine at the top level). An attribute literally
    // named `_xdb` can't sit beside the machinery; shadow it (native value + its
    // own sidecar), keyed by name, and restore it on read. Vanishingly rare.
    let mut shadow = Map::new();
    let mut shadow_ddb = Map::new();
    for (k, av) in item {
        if k == F_XDB {
            let mut sm = Meta::default();
            shadow.insert(k.clone(), av_to_native(av, "", &mut sm));
            if let Some(d) = sm.into_value() {
                shadow_ddb.insert(k.clone(), d);
            }
            continue;
        }
        let ptr = format!("/{}", esc(k));
        body.insert(k.clone(), av_to_native(av, &ptr, &mut meta));
    }

    // Assemble the `_xdb` machinery object. The `tid` partition key and the GSI
    // `g<slot>` keys are added into it by the engine after this returns.
    let mut xdb = Map::new();
    xdb.insert(XK_PK.to_string(), json!(pk_enc));
    if let Some(sk) = &sk_enc {
        xdb.insert(XK_SK.to_string(), json!(sk));
    }
    if let Some(raw) = &sk_raw {
        xdb.insert(XK_SKRAW.to_string(), json!(raw));
    }
    if let Some(m) = meta.into_value() {
        xdb.insert(XK_DDB.to_string(), m);
    }
    if !shadow.is_empty() {
        xdb.insert(XK_SHADOW.to_string(), Value::Object(shadow));
    }
    if !shadow_ddb.is_empty() {
        xdb.insert(XK_SHADOW_DDB.to_string(), Value::Object(shadow_ddb));
    }
    // Deep-wrap (#180): a query transaction stages the document through Couchbase's
    // KV sub-document API, whose nesting limit (high-20s) is below DynamoDB's 32.
    // An attribute whose value nests that deep is serialized, together with the other
    // deep attributes, to a JSON string under `_xdb.body`, leaving the stored document
    // shallow (the derived keys and type sidecar stay as normal `_xdb` members, so
    // GSI/Scan/point-ops are unaffected). Only the deep attributes are wrapped: every
    // other attribute stays at the top level, so the TTL attribute, the key attributes
    // and the vector-search filter attributes of a deeply nested item remain readable
    // by the TTL index/sweep and the SQL++ pre-filter (CB-14). A shallow item is
    // stored exactly as before (no wrapper).
    let deep: Vec<String> = body
        .iter()
        .filter(|(_, v)| 1 + json_depth(v) >= DEEP_WRAP_DEPTH)
        .map(|(k, _)| k.clone())
        .collect();
    if !deep.is_empty() {
        let attrs: Map<String, Value> = deep
            .into_iter()
            .filter_map(|k| body.remove(&k).map(|v| (k, v)))
            .collect();
        let wrapped = serde_json::to_string(&Value::Object(attrs))
            .map_err(|e| ItemError::Malformed(format!("deep item body: {e}")))?;
        xdb.insert(XK_BODY.to_string(), json!(wrapped));
    }
    body.insert(F_XDB.to_string(), Value::Object(xdb));

    // Compose the two-part key. The `|` between pk and sk must be unambiguous:
    // a string key value that itself contains `|` (or `\`) would otherwise forge
    // the boundary and collide with a different (pk, sk) pair — silently
    // overwriting it. Escaping each component makes the join injective. A
    // single-part key has no separator, so it is left byte-for-byte unchanged
    // (values without `|`/`\` also encode identically, so normal keys don't move).
    let doc_key = match &sk_enc {
        Some(sk) => format!(
            "{}|{}",
            escape_key_component(&pk_enc),
            escape_key_component(sk)
        ),
        None => pk_enc.clone(),
    };

    Ok((doc_key, Value::Object(body)))
}

/// Escape `\` (first, so it stays reversible) then the `|` separator, so a key
/// value containing them cannot forge the pk/sk boundary in the composite doc key.
fn escape_key_component(s: &str) -> String {
    s.replace('\\', "\\\\").replace('|', "\\|")
}

/// The encoded keys a stored document carries (`_xdb.pk`, and `_xdb.sk` when
/// the table has a sort key), or `None` for a document without them (a pre-v3
/// format, or one edited out of band). A hashed-key read compares these with
/// the keys the request encodes to (`engine::stored_keys_match`).
pub(crate) fn stored_key_parts(doc: &Value) -> Option<(&str, Option<&str>)> {
    let xdb = doc.get(F_XDB)?.as_object()?;
    let pk = xdb.get(XK_PK)?.as_str()?;
    Some((pk, xdb.get(XK_SK).and_then(Value::as_str)))
}

/// Recover the DynamoDB item from a stored Couchbase document, across all three
/// storage formats:
///
/// * **format 3** — a top-level `_xdb` object present: attributes are the other
///   top-level fields (a field named `_tid` among them is a genuine attribute —
///   the partition key lives at `_xdb.tid`); the type sidecar is `_xdb.ddb`; an
///   attribute named `_xdb` is restored from `_xdb.shadow`.
/// * **format 2** — a legacy envelope (see [`is_legacy_envelope`]) with `_fmt` >= 2:
///   native body under `item` + top-level `_ddb` sidecar.
/// * **format 1** — a legacy envelope with no/`_fmt` < 2: `item` is the
///   DynamoDB-JSON envelope, deserialized directly.
pub fn document_to_item(doc: &Value) -> Result<Item, ItemError> {
    decode(doc, false)
}

/// Shared decoder for [`document_to_item`] (strict, `tol=false`) and the read-path
/// [`document_to_item_lenient`] (tolerant, `tol=true`). See [`native_to_av`].
fn decode(doc: &Value, tol: bool) -> Result<Item, ItemError> {
    // Format 3: machinery consolidated in a top-level `_xdb` object.
    if let Some(xdb) = doc.get(F_XDB).filter(|v| v.is_object()) {
        let obj = doc
            .as_object()
            .ok_or_else(|| ItemError::Malformed("format-3 document is not an object".into()))?;
        let meta = MetaSets::from_ddb(xdb.get(XK_DDB));
        // A pre-3.1 document carried the table id as a top-level `_tid`; v3.1 moved
        // it inside `_xdb` (XK_TID). When `_xdb.tid` is absent, a top-level `_tid`
        // STRING is that stale machinery key, not a user attribute — drop it so it is
        // neither surfaced nor persisted (#104). A genuine user `_tid` on a v3.1 doc
        // (which always has `_xdb.tid`) is preserved.
        let drop_legacy_tid = xdb.get(XK_TID).is_none();
        let mut item = Item::new();
        // Deep-wrapped (#180): the deep attributes are a JSON string under
        // `_xdb.body`; the others are the top-level fields beside `_xdb`. Either
        // way the type sidecar (`_xdb.ddb`) and its `/attr` pointers apply unchanged.
        let wrapped_body: Option<Map<String, Value>> = match xdb.get(XK_BODY) {
            Some(Value::String(s)) => Some(
                serde_json::from_str(s)
                    .map_err(|e| ItemError::Malformed(format!("deep item body: {e}")))?,
            ),
            _ => None,
        };
        // A document stored before CB-14 holds ALL attributes in the body and only
        // `_xdb` at the top level; a current one holds just its deep attributes there.
        // Reading both covers each shape. A top-level attribute wins over a body one
        // of the same name (a blind sub-document SET writes the top level).
        let attrs: Box<dyn Iterator<Item = (&String, &Value)>> = match &wrapped_body {
            Some(m) => Box::new(
                m.iter()
                    .filter(|(k, _)| !obj.contains_key(k.as_str()))
                    .chain(obj.iter()),
            ),
            None => Box::new(obj.iter()),
        };
        for (k, v) in attrs {
            if k == F_XDB {
                continue; // the only machinery key; the table id lives inside it
            }
            if drop_legacy_tid && k == F_TID && v.is_string() {
                continue;
            }
            item.insert(
                k.clone(),
                native_to_av(v, &format!("/{}", esc(k)), &meta, tol)?,
            );
        }
        // Restore any attribute whose name collided with a machinery key.
        if let Some(sh) = xdb.get(XK_SHADOW).and_then(|s| s.as_object()) {
            let sddb = xdb.get(XK_SHADOW_DDB);
            for (name, sv) in sh {
                let smeta = MetaSets::from_ddb(sddb.and_then(|d| d.get(name)));
                item.insert(name.clone(), native_to_av(sv, "", &smeta, tol)?);
            }
        }
        return Ok(item);
    }

    let obj = doc
        .as_object()
        .ok_or_else(|| ItemError::Malformed("document is not an object".into()))?;

    // Formats 1 & 2 — attributes wrapped under `item` — but ONLY for a genuine
    // legacy envelope. A native document stripped of `_xdb` (e.g. a Couchbase Lite
    // edit) that merely carries a user attribute named `item` must NOT be read as a
    // legacy envelope (that returned the wrong item, or 500'd on a non-object
    // `item`); it is inferred below like any stripped doc. (#100 / FM-10 / FM-11)
    if is_legacy_envelope(obj) {
        let body = &obj[F_ITEM];
        let fmt = doc.get(F_FMT).and_then(|v| v.as_i64()).unwrap_or(1);
        if fmt < FMT_NATIVE {
            // Format 1: `item` is the DynamoDB-JSON envelope, deserialized directly.
            return serde_json::from_value(body.clone()).map_err(|e| {
                ItemError::Malformed(format!("`{F_ITEM}` is not a DynamoDB item map: {e}"))
            });
        }
        // Format 2: native body + top-level `_ddb`.
        let body_obj = body
            .as_object()
            .ok_or_else(|| ItemError::Malformed(format!("`{F_ITEM}` is not an object")))?;
        let meta = MetaSets::from_doc(doc);
        let mut item = Item::new();
        for (k, v) in body_obj {
            item.insert(
                k.clone(),
                native_to_av(v, &format!("/{}", esc(k)), &meta, tol)?,
            );
        }
        return Ok(item);
    }

    // Neither format-3 nor a genuine legacy envelope. Strict decoding REJECTS this
    // (a native body stripped of `_xdb`, possibly with a user `item` attribute, is
    // inferred only by `document_to_item_lenient`, which the read paths use).
    Err(ItemError::Malformed(format!(
        "document has neither `{F_XDB}` nor a legacy `{F_ITEM}` envelope"
    )))
}

/// A document is a legacy (format 1/2) envelope only when `item` is an object, `_pk`
/// is a type-tagged encoded key (`S#…`/`N#…`/`B#…`, what [`encode_key`] has always
/// written), and every other top-level key is `_`-prefixed machinery. Every real
/// attribute lives wrapped under `item`; beside it that era's engine wrote `_tid` on
/// every document, plus `_sk`, `_skraw`, `_fmt`, `_ddb`, the `_g<slot>pk`/`sk` GSI keys
/// and the `_v<i>` vector fields — an open set, so it is matched by prefix, not
/// listed. A native document stripped of `_xdb` that happens to carry a user
/// attribute named `item` — even a DynamoDB-JSON-shaped map, or a non-object value —
/// keeps its real attributes (`pk`, …) at the top level, so it does NOT match and is
/// inferred, not mis-decoded (#100).
fn is_legacy_envelope(obj: &Map<String, Value>) -> bool {
    let tagged_key = |s: &str| {
        s.strip_prefix(['S', 'N', 'B'])
            .is_some_and(|r| r.starts_with(TAG_SEP))
    };
    obj.get(F_ITEM).is_some_and(Value::is_object)
        && obj
            .get(F_PK)
            .and_then(Value::as_str)
            .is_some_and(tagged_key)
        && obj.keys().all(|k| k == F_ITEM || k.starts_with('_'))
}

/// Like [`document_to_item`], but a document carrying **neither** the `_xdb`
/// machinery **nor** the legacy `item` wrapper — a native body written out of band
/// that lost its machinery, most commonly a **Couchbase Lite edit** (the LiteCore
/// replicator strips the top-level `_xdb`) — is **inferred** from its top-level
/// fields rather than rejected as malformed.
///
/// This lets a point read (`GetItem`/`BatchGetItem`, and the read-current step of a
/// conditional write) return a phone-edited item in the brief window **before** the
/// reindex reconciler adopts it, closing the `InternalServerError` gap. The
/// inference is identical to what adoption does: every top-level field becomes an
/// attribute with its type read from the native JSON (so sets/binary/wide-numbers
/// degrade to their JSON form — all a native writer could express anyway). For a
/// normal `_xdb`/`item` document this is byte-for-byte [`document_to_item`]; the
/// inference cost is paid only on the rare stripped-document read.
pub fn document_to_item_lenient(doc: &Value) -> Result<Item, ItemError> {
    // Infer when the document is an object that is neither format-3 (an `_xdb`
    // OBJECT present) nor a genuine legacy envelope — i.e. a native body that lost
    // its machinery, INCLUDING one that carries a user attribute named `item` (which
    // strict decoding and the old `!contains(item)` check mis-read as a legacy
    // envelope — #100), and one whose `_xdb` is null / a scalar / an array, which
    // carries no machinery either (FM-11).
    let native = doc
        .as_object()
        .is_some_and(|o| !o.get(F_XDB).is_some_and(Value::is_object) && !is_legacy_envelope(o));
    if native {
        // Give the format-3 reader an empty `_xdb` (in place of a non-object one) so
        // it reads every other top-level field as an attribute, inferring each type
        // (the adoption path).
        let mut inferred = doc.clone();
        if let Some(o) = inferred.as_object_mut() {
            o.insert(F_XDB.to_string(), Value::Object(Default::default()));
        }
        return decode(&inferred, true);
    }
    // Tolerant decode: a stored value that contradicts its sidecar degrades to its
    // inferred type rather than failing the read (#102).
    decode(doc, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use extenddb_core::types::KeyType;

    fn schema() -> (Vec<KeySchemaElement>, Vec<(String, ScalarAttributeType)>) {
        (
            vec![
                KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                },
                KeySchemaElement {
                    attribute_name: "sk".into(),
                    key_type: KeyType::Range,
                },
            ],
            vec![
                ("pk".to_string(), ScalarAttributeType::S),
                ("sk".to_string(), ScalarAttributeType::N),
            ],
        )
    }

    fn item_with_sk(sk: &str) -> Item {
        let mut item = Item::new();
        item.insert("pk".into(), AttributeValue::S("alice".into()));
        item.insert("sk".into(), AttributeValue::N(sk.into()));
        item
    }

    fn ks(name: &str, kt: KeyType) -> KeySchemaElement {
        KeySchemaElement {
            attribute_name: name.into(),
            key_type: kt,
        }
    }

    #[test]
    fn index_key_parts_splits_by_keytype() {
        // (a,b | x,y): composite hash + composite range.
        let s = vec![
            ks("a", KeyType::Hash),
            ks("b", KeyType::Hash),
            ks("x", KeyType::Range),
            ks("y", KeyType::Range),
        ];
        assert_eq!(index_key_parts(&s), (vec!["a", "b"], vec!["x", "y"]));
        // Hash-only composite (the Scan 0/60 case): no range part, so no sort column.
        assert_eq!(
            index_key_parts(&[ks("a", KeyType::Hash), ks("b", KeyType::Hash)]),
            (vec!["a", "b"], vec![])
        );
        // Simple one-hash + one-range stays (pk, sk) — the single-part path.
        assert_eq!(
            index_key_parts(&[ks("pk", KeyType::Hash), ks("sk", KeyType::Range)]),
            (vec!["pk"], vec!["sk"])
        );
    }

    // #180 — an item nested near/at DynamoDB's 32-level limit must store as a shallow
    // document (so a query transaction can stage it) yet round-trip byte-identically.
    fn nested_m(levels: usize) -> AttributeValue {
        if levels == 0 {
            AttributeValue::S("leaf".into())
        } else {
            AttributeValue::M(BTreeMap::from([(
                "child".to_string(),
                nested_m(levels - 1),
            )]))
        }
    }

    /// CB-49: on `upstream-main` a number written in Unicode digits is stored
    /// as the ASCII digits, key and non-key, flat and deep-wrapped, so the
    /// stored text equals what is compared and any build decodes it. (The
    /// default build refuses such a number before storage, so this has no
    /// default-build form.)
    #[test]
    fn unicode_digits_are_stored_as_ascii_and_round_trip() {
        let (schema, types) = schema();
        let mut item = item_with_sk("\u{ff11}\u{ff12}");
        item.insert("n".into(), AttributeValue::N("\u{967}.\u{968}".into()));
        item.insert(
            "ns".into(),
            AttributeValue::NS(BTreeSet::from(["\u{ff15}".to_string(), "7".to_string()])),
        );
        let mut deep = item.clone();
        deep.insert("payload".into(), nested_m(30));
        for it in [item, deep] {
            let (key, doc) = item_to_document(&it, &schema, &types).unwrap();
            let ascii = item_with_sk("12");
            let (ascii_key, _) = item_to_document(&ascii, &schema, &types).unwrap();
            assert_eq!(
                key, ascii_key,
                "the key encodes the same as the ASCII number"
            );
            assert!(doc.to_string().is_ascii(), "{doc}");
            let back = document_to_item(&doc).unwrap();
            assert_eq!(back["sk"], AttributeValue::N("12".into()));
            assert_eq!(back["n"], AttributeValue::N("1.2".into()));
            match &back["ns"] {
                AttributeValue::NS(v) => {
                    let want: BTreeSet<String> = ["5", "7"].map(String::from).into();
                    assert_eq!(v, &want);
                }
                other => panic!("{other:?}"),
            }
        }
    }

    #[test]
    fn deep_item_is_wrapped_shallow_and_round_trips() {
        let (schema, types) = schema();
        let mut item = item_with_sk("1");
        // payload nests 30 M-levels + the leaf → ~31-level attribute body (DynamoDB's max).
        item.insert("payload".into(), nested_m(30));
        let (_k, doc) = item_to_document(&item, &schema, &types).unwrap();

        // The stored document is shallow: business attrs live in the `_xdb.body` string,
        // so nothing nests past `_xdb` itself (depth ~3), well under DEEP_WRAP_DEPTH.
        let xdb = doc.get(F_XDB).unwrap().as_object().unwrap();
        assert!(
            xdb.get(XK_BODY).is_some_and(Value::is_string),
            "deep body is wrapped to a string"
        );
        assert!(
            json_depth(&doc) < DEEP_WRAP_DEPTH,
            "stored doc stays shallow (got {})",
            json_depth(&doc)
        );
        // The derived key fields stay as normal top-level `_xdb` members (indexable).
        assert!(
            xdb.contains_key(XK_PK) && xdb.contains_key(XK_SK),
            "key fields stay in _xdb"
        );
        // The deep attribute did not leak to the top level; the shallow key
        // attributes stay there (CB-14), beside `_xdb`.
        let top = doc.as_object().unwrap();
        assert!(!top.contains_key("payload"));
        assert!(top.contains_key("pk") && top.contains_key("sk"));

        // Round-trips byte-identically (strict and lenient).
        assert_eq!(document_to_item(&doc).unwrap(), item);
        assert_eq!(document_to_item_lenient(&doc).unwrap(), item);
    }

    /// CB-14: only the deep attribute is wrapped; the TTL attribute, a vector
    /// filter attribute and the keys of a deeply nested item stay top-level, where
    /// the TTL index/sweep and the SQL++ pre-filter read them.
    #[test]
    fn deep_item_keeps_shallow_attributes_top_level() {
        let (schema, types) = schema();
        for levels in [21usize, 22, 25, 30] {
            let mut item = item_with_sk("1");
            item.insert("payload".into(), nested_m(levels));
            item.insert("exp".into(), AttributeValue::N("1700000000".into()));
            item.insert("category".into(), AttributeValue::S("c".into()));
            let (_k, doc) = item_to_document(&item, &schema, &types).unwrap();
            let xdb = doc.get(F_XDB).unwrap().as_object().unwrap();
            let wrapped = xdb.contains_key(XK_BODY);
            // nested_m(n) is an attribute of depth n+1; wrapped from body depth 24.
            assert_eq!(wrapped, levels + 2 >= DEEP_WRAP_DEPTH, "levels {levels}");
            assert!(
                doc.get("exp").is_some_and(Value::is_number),
                "levels {levels}"
            );
            assert!(doc.get("category").is_some(), "levels {levels}");
            assert_eq!(doc.get("payload").is_some(), !wrapped, "levels {levels}");
            assert!(json_depth(&doc) < DEEP_WRAP_DEPTH, "levels {levels}");
            assert_eq!(document_to_item(&doc).unwrap(), item);
            assert_eq!(document_to_item_lenient(&doc).unwrap(), item);
        }
    }

    /// A document stored before CB-14 holds every attribute inside `_xdb.body`
    /// and only `_xdb` at the top level; it must still decode, and a blind
    /// sub-document SET of a top-level attribute beside it wins over the body.
    #[test]
    fn pre_cb14_fully_wrapped_document_still_decodes() {
        let (schema, types) = schema();
        let mut item = item_with_sk("1");
        item.insert("payload".into(), nested_m(30));
        item.insert("exp".into(), AttributeValue::N("5".into()));
        let (_k, doc) = item_to_document(&item, &schema, &types).unwrap();
        // Rebuild the old shape: all non-`_xdb` attributes in the body string.
        let mut top = doc.as_object().unwrap().clone();
        let mut xdb = top.remove(F_XDB).unwrap();
        let mut all: Map<String, Value> = top;
        if let Some(Value::String(s)) = xdb.get(XK_BODY) {
            let deep: Map<String, Value> = serde_json::from_str(s).unwrap();
            all.extend(deep);
        }
        xdb[XK_BODY] = json!(serde_json::to_string(&Value::Object(all)).unwrap());
        let old = json!({ F_XDB: xdb });
        assert_eq!(document_to_item(&old).unwrap(), item);
        // A top-level write beside the old body wins.
        let mut patched = old.clone();
        patched["exp"] = json!(9);
        let got = document_to_item_lenient(&patched).unwrap();
        assert_eq!(got.get("exp"), Some(&AttributeValue::N("9".into())));
    }

    /// The round 1 shape: every attribute of a deep item inside `_xdb.body`.
    fn round1_doc(item: &Item) -> Value {
        let (schema, types) = schema();
        let (_k, doc) = item_to_document(item, &schema, &types).unwrap();
        let mut top = doc.as_object().unwrap().clone();
        let mut xdb = top.remove(F_XDB).unwrap();
        let mut all: Map<String, Value> = top;
        if let Some(Value::String(s)) = xdb.get(XK_BODY) {
            all.extend(serde_json::from_str::<Map<String, Value>>(s).unwrap());
        }
        xdb[XK_BODY] = json!(serde_json::to_string(&Value::Object(all)).unwrap());
        json!({ F_XDB: xdb })
    }

    /// CB-14 migration: the TTL attribute and the keys of a round 1 item move to the
    /// top level (where the TTL index and sweep read them), the deep attribute stays
    /// in the body, and the item reads back unchanged. Fails without the lift: the
    /// TTL attribute stays invisible at the top level.
    #[test]
    fn round1_item_gets_its_ttl_attribute_and_keys_at_the_top_level() {
        let mut item = item_with_sk("1");
        item.insert("payload".into(), nested_m(30));
        item.insert("exp".into(), AttributeValue::N("5".into()));
        let mut doc = round1_doc(&item);
        assert!(doc.get("exp").is_none() && doc.get("pk").is_none());
        assert!(lift_shallow_body_attrs(&mut doc));
        assert_eq!(doc.get("exp"), Some(&json!(5)));
        assert!(doc.get("pk").is_some(), "the hash key is top level too");
        let Some(Value::String(body)) = doc[F_XDB].get(XK_BODY) else {
            panic!("the deep attribute stays wrapped");
        };
        let rest: Map<String, Value> = serde_json::from_str(body).unwrap();
        assert_eq!(rest.keys().collect::<Vec<_>>(), vec!["payload"]);
        assert_eq!(document_to_item(&doc).unwrap(), item);
        // The shape is the encoder's own.
        let (schema, types) = schema();
        let (_k, fresh) = item_to_document(&item, &schema, &types).unwrap();
        assert_eq!(doc, fresh);
        // Idempotent.
        let again = doc.clone();
        assert!(!lift_shallow_body_attrs(&mut doc));
        assert_eq!(doc, again);
    }

    #[test]
    fn lift_drops_a_stale_body_copy_beside_a_top_level_write_and_an_empty_body() {
        let mut item = item_with_sk("1");
        item.insert("payload".into(), nested_m(30));
        item.insert("exp".into(), AttributeValue::N("5".into()));
        let mut doc = round1_doc(&item);
        doc["exp"] = json!(9); // a sub-document SET that landed beside the old body
        assert!(lift_shallow_body_attrs(&mut doc));
        assert_eq!(doc["exp"], json!(9), "the top-level value wins");
        // Only shallow attributes in the body: the body goes away entirely.
        let mut small = round1_doc(&item_with_sk("2"));
        let mut xdb = small[F_XDB].clone();
        xdb[XK_BODY] = json!(r#"{"exp":3}"#);
        small[F_XDB] = xdb;
        assert!(lift_shallow_body_attrs(&mut small));
        assert!(small[F_XDB].get(XK_BODY).is_none());
        assert_eq!(small["exp"], json!(3));
        // Not a wrapped document, or an unreadable body: untouched.
        let mut plain = json!({ F_XDB: { "tid": "t" }, "exp": 1 });
        assert!(!lift_shallow_body_attrs(&mut plain));
        let mut bad = json!({ F_XDB: { XK_BODY: "not json" } });
        assert!(!lift_shallow_body_attrs(&mut bad));
    }

    /// Review round: every type, a user attribute named `_xdb`, a deep attribute
    /// inside a list, a wide number and a number sort key survive the lift unchanged,
    /// and the lifted document is exactly what the encoder writes.
    #[test]
    fn lift_is_lossless_for_every_attribute_type() {
        let mut item = item_with_sk("7");
        item.insert("payload".into(), nested_m(30));
        item.insert("exp".into(), AttributeValue::N("1700000000".into()));
        item.insert(
            "wide".into(),
            AttributeValue::N("123456789012345678901234567890".into()),
        );
        item.insert("bin".into(), AttributeValue::B(vec![0, 1, 2, 255]));
        item.insert(
            "ss".into(),
            AttributeValue::SS(["a".to_string(), "b".to_string()].into()),
        );
        item.insert(
            "ns".into(),
            AttributeValue::NS(["1".to_string(), "2.5".to_string()].into()),
        );
        item.insert(
            "bs".into(),
            AttributeValue::BS([vec![1u8], vec![2, 3]].into()),
        );
        item.insert(
            "mixed".into(),
            AttributeValue::L(vec![
                AttributeValue::N("1".into()),
                AttributeValue::Null,
                AttributeValue::Bool(true),
                AttributeValue::B(vec![9]),
            ]),
        );
        let mut inner = std::collections::HashMap::new();
        inner.insert("set".into(), AttributeValue::NS(["3".to_string()].into()));
        item.insert(
            "nested".into(),
            AttributeValue::M(inner.into_iter().collect()),
        );
        item.insert("_xdb".into(), AttributeValue::S("shadowed".into()));
        item.insert("deep_in_list".into(), AttributeValue::L(vec![nested_m(30)]));
        let mut doc = round1_doc(&item);
        assert!(lift_shallow_body_attrs(&mut doc));
        assert_eq!(document_to_item(&doc).unwrap(), item);
        let (schema, types) = schema();
        let (_k, fresh) = item_to_document(&item, &schema, &types).unwrap();
        assert_eq!(doc, fresh);
        assert!(!lift_shallow_body_attrs(&mut doc), "second pass is a no-op");
    }

    #[test]
    fn an_unconvertible_document_is_poison_and_a_current_one_is_settled() {
        let mut item = item_with_sk("1");
        item.insert("payload".into(), nested_m(30));
        let old = round1_doc(&item);
        // Still round 1 after a failed lift (here: an unreadable body): poison.
        let mut bad = old.clone();
        bad[F_XDB][XK_BODY] = json!("not json");
        assert!(!lift_shallow_body_attrs(&mut bad));
        assert_eq!(classify_unlifted(&bad, "pk"), LiftDoc::Poison);
        // A body that holds nothing to lift: poison too.
        let mut keyless2 = json!({ F_XDB: { XK_BODY: "{}" } });
        assert!(!lift_shallow_body_attrs(&mut keyless2));
        assert_eq!(classify_unlifted(&keyless2, "pk"), LiftDoc::Poison);
        // Already current: settled.
        let mut cur = old;
        lift_shallow_body_attrs(&mut cur);
        assert_eq!(classify_unlifted(&cur, "pk"), LiftDoc::Settled);
        assert_eq!(classify_unlifted(&json!({}), "pk"), LiftDoc::Settled);
    }

    #[test]
    fn legacy_body_predicate_names_the_body_and_the_hash_key() {
        let p = legacy_body_predicate("t", "pk");
        assert!(p.contains("`_xdb`.`body` IS NOT MISSING"));
        assert!(p.contains("t.`pk` IS MISSING"));
    }

    #[test]
    fn shallow_item_is_stored_unwrapped() {
        let (schema, types) = schema();
        let mut item = item_with_sk("1");
        item.insert("small".into(), nested_m(5)); // ~6-level body, below the threshold
        item.insert("name".into(), AttributeValue::S("x".into()));
        let (_k, doc) = item_to_document(&item, &schema, &types).unwrap();

        // No wrapper; attributes stay at the top level exactly as before.
        let xdb = doc.get(F_XDB).unwrap().as_object().unwrap();
        assert!(xdb.get(XK_BODY).is_none(), "shallow item is not wrapped");
        assert!(
            doc.get("small").is_some() && doc.get("name").is_some(),
            "attrs stay top-level"
        );
        assert_eq!(document_to_item(&doc).unwrap(), item);
    }

    // #102 — a stored value that contradicts its type sidecar must fail STRICT decode
    // (write-read-current must not read back a silently-different item) but degrade to
    // its inferred type under TOLERANT decode (a Scan page is never 500'd by one doc).
    #[test]
    fn tolerant_decode_bad_base64_binary_reads_as_string() {
        let doc = json!({"_xdb": {"ddb": {"b": ["/bin"]}}, "bin": "@@not-base64@@"});
        assert!(
            document_to_item(&doc).is_err(),
            "strict rejects non-base64 binary"
        );
        let it = document_to_item_lenient(&doc).unwrap();
        assert_eq!(
            it.get("bin").unwrap(),
            &AttributeValue::S("@@not-base64@@".into())
        );
    }

    #[test]
    fn tolerant_decode_number_set_with_non_number_reads_as_list() {
        let doc = json!({"_xdb": {"ddb": {"ns": ["/nums"]}}, "nums": ["1", true]});
        assert!(
            document_to_item(&doc).is_err(),
            "strict rejects a non-number in an NS"
        );
        let it = document_to_item_lenient(&doc).unwrap();
        // The contradicting set degrades to a plain list (no data dropped, no 500).
        assert!(matches!(it.get("nums").unwrap(), AttributeValue::L(l) if l.len() == 2));
    }

    #[test]
    fn tolerant_decode_binary_set_with_non_base64_reads_as_list() {
        let doc = json!({"_xdb": {"ddb": {"bs": ["/bins"]}}, "bins": ["Zm9v", "@@@"]});
        assert!(
            document_to_item(&doc).is_err(),
            "strict rejects a non-base64 in a BS"
        );
        let it = document_to_item_lenient(&doc).unwrap();
        assert!(matches!(it.get("bins").unwrap(), AttributeValue::L(_)));
    }

    #[test]
    fn tolerant_decode_leaves_a_well_formed_doc_identical() {
        // Tolerance must not change a correct item: strict and lenient agree.
        let doc = json!({"_xdb": {"ddb": {"b": ["/bin"], "ns": ["/nums"]}},
                         "bin": "Zm9v", "nums": [1, 2, 3], "name": "ok"});
        assert_eq!(
            document_to_item(&doc).unwrap(),
            document_to_item_lenient(&doc).unwrap()
        );
    }

    // #104 — a pre-3.1 doc (no `_xdb.tid`) carried the table id as a top-level `_tid`;
    // it must be dropped, but a genuine user `_tid` on a v3.1 doc is preserved.
    #[test]
    fn legacy_top_level_tid_is_dropped_when_xdb_tid_absent() {
        let doc = json!({"_xdb": {}, "_tid": "0d6fcd82tbl", "name": "x"});
        let it = document_to_item(&doc).unwrap();
        assert!(
            !it.contains_key("_tid"),
            "stale pre-3.1 _tid machinery must be dropped"
        );
        assert_eq!(it.get("name").unwrap(), &AttributeValue::S("x".into()));
    }

    #[test]
    fn user_tid_is_kept_when_xdb_tid_present() {
        let doc = json!({"_xdb": {"tid": "the-table-id"}, "_tid": "user-value", "name": "x"});
        let it = document_to_item(&doc).unwrap();
        assert_eq!(
            it.get("_tid").unwrap(),
            &AttributeValue::S("user-value".into())
        );
    }

    #[test]
    fn user_attribute_named_item_is_not_a_legacy_envelope() {
        // Stripped native doc (no _xdb) with a user attribute `item` (a plain map).
        // The read paths (GetItem/BatchGet/TGI) use lenient, which must INFER it —
        // not read it as a legacy envelope (which 500'd / dropped pk/sk). Strict
        // decoding rejects it, per the strict/lenient contract.
        let doc = json!({"pk": "p1", "sk": 5, "item": {"qty": 3}});
        assert!(
            document_to_item(&doc).is_err(),
            "strict rejects a stripped native doc"
        );
        let it = document_to_item_lenient(&doc).unwrap();
        assert_eq!(it.get("pk").unwrap(), &AttributeValue::S("p1".into()));
        assert!(it.contains_key("sk"));
        assert!(matches!(it.get("item").unwrap(), AttributeValue::M(_)));
    }

    #[test]
    fn ddb_shaped_item_attribute_is_not_a_legacy_envelope() {
        // A user attribute `item` shaped like DynamoDB JSON, with `_fmt` also a user
        // attribute: lenient must infer, not return {sku:"abc"} with pk gone (#100/FM-10).
        let doc = json!({"pk": "p1", "item": {"sku": {"S": "abc"}}, "_fmt": 2});
        let it = document_to_item_lenient(&doc).unwrap();
        assert_eq!(it.get("pk").unwrap(), &AttributeValue::S("p1".into()));
        assert!(it.contains_key("item"));
        assert!(it.contains_key("_fmt"));
    }

    #[test]
    fn non_object_item_attribute_infers_not_500() {
        // FM-11: `item` as a non-object value — lenient must infer it, not error.
        let doc = json!({"pk": "p1", "item": "hello"});
        let it = document_to_item_lenient(&doc).unwrap();
        assert_eq!(it.get("item").unwrap(), &AttributeValue::S("hello".into()));
    }

    #[test]
    fn genuine_legacy_envelope_still_decodes() {
        // A real format-1 envelope (only machinery keys; `item` is the DDB-JSON map)
        // must still decode as legacy — the predicate must not over-reject. The
        // pre-v3 engine wrote a top-level `_tid` on EVERY document, so a genuine
        // envelope always carries it (#156's version of this test omitted it).
        let doc = json!({"_tid": "0d6fcd82tbl", "item": {"pk": {"S": "p1"}, "n": {"N": "5"}},
                         "_pk": "S#p1", "_sk": "N#5", "_skraw": "5"});
        for it in [
            document_to_item(&doc).unwrap(),
            document_to_item_lenient(&doc).unwrap(),
        ] {
            assert_eq!(it.get("pk").unwrap(), &AttributeValue::S("p1".into()));
            assert_eq!(it.get("n").unwrap(), &AttributeValue::N("5".into()));
            assert_eq!(
                it.len(),
                2,
                "the wrapper and the machinery are not attributes: {it:?}"
            );
        }
    }

    #[test]
    fn genuine_format2_envelope_with_tid_gsi_and_vector_fields_decodes() {
        // A real format-2 document: native body under `item`, top-level `_ddb`, plus
        // the machinery that era wrote beside it — `_tid`, a GSI key pair and a vector
        // field. All of it is `_`-prefixed, so it is still a legacy envelope.
        let doc = json!({"_tid": "0d6fcd82tbl", "_pk": "S#p1", "_sk": "S#1", "_skraw": "1", "_fmt": 2,
                         "_g0pk": "S#OPEN", "_v0": [0.5, 0.25],
                         "item": {"pk": "p1", "sk": "1", "status": "OPEN", "raw": "SGk=", "n": 7},
                         "_ddb": {"b": ["/raw"]}});
        for it in [
            document_to_item(&doc).unwrap(),
            document_to_item_lenient(&doc).unwrap(),
        ] {
            assert_eq!(it.get("pk").unwrap(), &AttributeValue::S("p1".into()));
            assert_eq!(it.get("raw").unwrap(), &AttributeValue::B(b"Hi".to_vec()));
            assert_eq!(it.get("n").unwrap(), &AttributeValue::N("7".into()));
            assert_eq!(it.len(), 5, "only the wrapped attributes are read: {it:?}");
        }
    }

    #[test]
    fn stripped_native_doc_with_underscore_attributes_is_not_a_legacy_envelope() {
        // The other direction (#100): a stripped native doc whose attributes happen to
        // include `item` (an object), `_pk` and `_fmt` is inferred — a real attribute
        // (`pk`) at the top level, or a `_pk` that is not a type-tagged key, rules the
        // envelope out.
        for doc in [
            json!({"pk": "p1", "_pk": "S#p1", "_tid": "t", "item": {"qty": 3}, "_fmt": 2}),
            json!({"_pk": "user-key", "_tid": "t", "item": {"qty": 3}}),
            json!({"_pk": 5, "item": {"qty": {"N": "3"}}}),
        ] {
            assert!(
                document_to_item(&doc).is_err(),
                "strict rejects a stripped native doc: {doc}"
            );
            let it = document_to_item_lenient(&doc).unwrap();
            assert!(
                matches!(it.get("item"), Some(AttributeValue::M(_))),
                "inferred, `item` kept: {doc}"
            );
            assert!(it.contains_key("_pk"), "inferred, `_pk` kept: {doc}");
        }
    }

    #[test]
    fn non_object_xdb_is_inferred_like_a_missing_one() {
        // FM-11: `_xdb` that is null / a string / a number / an array carries no
        // machinery; lenient decode infers the body as for a missing `_xdb` (was a
        // Malformed → GetItem 500). Strict decoding still rejects it.
        for xdb in [Value::Null, json!("garbage"), json!(42), json!([])] {
            let doc = json!({"pk": "p1", "sk": "1", "a": 1, "_xdb": xdb});
            assert!(document_to_item(&doc).is_err(), "strict rejects _xdb={xdb}");
            let it = document_to_item_lenient(&doc).unwrap();
            assert_eq!(
                it.get("pk").unwrap(),
                &AttributeValue::S("p1".into()),
                "_xdb={xdb}"
            );
            assert_eq!(
                it.get("a").unwrap(),
                &AttributeValue::N("1".into()),
                "_xdb={xdb}"
            );
            assert!(
                !it.contains_key("_xdb"),
                "the bogus machinery is not an attribute: _xdb={xdb}"
            );
            assert_eq!(it.len(), 3, "_xdb={xdb}: {it:?}");
        }
    }

    #[test]
    fn tolerant_decode_number_set_with_non_number_string_reads_as_list() {
        // DT-33 (#102): an NS edited to `[1, "two"]` — "two" is a string, but not a
        // number — must not come back as an NS member; tolerant decode reads a List.
        let doc = json!({"_xdb": {"ddb": {"ns": ["/ns"]}}, "ns": [1, "two"]});
        let it = document_to_item_lenient(&doc).unwrap();
        assert_eq!(
            it.get("ns").unwrap(),
            &AttributeValue::L(vec![
                AttributeValue::N("1".into()),
                AttributeValue::S("two".into())
            ])
        );
        // A string member that IS a number (a value too wide for a double) stays in the NS.
        let wide = "1".to_owned() + &"2".repeat(37);
        let doc = json!({"_xdb": {"ddb": {"ns": ["/ns"]}}, "ns": [1, wide]});
        assert_eq!(
            document_to_item_lenient(&doc).unwrap().get("ns").unwrap(),
            &AttributeValue::NS(BTreeSet::from(["1".to_string(), wide.clone()]))
        );
        assert_eq!(
            document_to_item(&doc).unwrap(),
            document_to_item_lenient(&doc).unwrap()
        );
    }

    #[test]
    fn tolerant_decode_flagged_number_that_is_not_a_number_reads_as_string() {
        // Same contract for a scalar: a string flagged in `ddb.n` that an out-of-band
        // edit replaced with text reads back as S under tolerant decode, never as an N
        // holding a non-number; a genuine wide number still reads as N.
        let doc = json!({"_xdb": {"ddb": {"n": ["/n", "/w"]}}, "n": "hello", "w": "12345678901234567890"});
        let it = document_to_item_lenient(&doc).unwrap();
        assert_eq!(it.get("n").unwrap(), &AttributeValue::S("hello".into()));
        assert_eq!(
            it.get("w").unwrap(),
            &AttributeValue::N("12345678901234567890".into())
        );
    }

    #[test]
    fn lenient_infers_a_native_only_document() {
        // A doc that lost its `_xdb` out of band (a Couchbase Lite edit strips it)
        // has neither `_xdb` nor the legacy `item` wrapper: strict decoding rejects
        // it, lenient decoding infers the item from the native body.
        let stripped = json!({"pk": "alice", "sk": 42, "name": "Alice", "active": true});
        assert!(
            document_to_item(&stripped).is_err(),
            "strict decode must reject a native-only doc"
        );
        let item = document_to_item_lenient(&stripped).expect("lenient decode should infer");
        assert_eq!(item.get("pk"), Some(&AttributeValue::S("alice".into())));
        assert_eq!(item.get("name"), Some(&AttributeValue::S("Alice".into())));
        assert_eq!(item.get("active"), Some(&AttributeValue::Bool(true)));
        assert_eq!(
            item.get("sk"),
            Some(&AttributeValue::N("42".into())),
            "number inferred"
        );

        // A normal `_xdb` document is decoded identically by both paths.
        let (ks, at) = schema();
        let mut orig = item_with_sk("7");
        orig.insert("name".into(), AttributeValue::S("Bob".into()));
        let (_k, doc) = item_to_document(&orig, &ks, &at).unwrap();
        assert_eq!(
            document_to_item_lenient(&doc).unwrap(),
            document_to_item(&doc).unwrap(),
            "lenient must match strict on a well-formed document"
        );
    }

    #[test]
    fn item_round_trips_losslessly() {
        let (ks, at) = schema();
        let mut item = item_with_sk("42");
        item.insert("name".into(), AttributeValue::S("Alice".into()));
        item.insert("active".into(), AttributeValue::Bool(true));
        item.insert("score".into(), AttributeValue::N("99.5".into()));
        item.insert(
            "tags".into(),
            AttributeValue::L(vec![
                AttributeValue::S("a".into()),
                AttributeValue::N("1".into()),
            ]),
        );
        item.insert("nothing".into(), AttributeValue::Null);

        let (_key, doc) = item_to_document(&item, &ks, &at).unwrap();
        let back = document_to_item(&doc).unwrap();

        assert_eq!(item, back, "item did not survive the round trip");
    }

    /// The whole DynamoDB type system in one item — this is the acceptance test
    /// for the native-JSON + sidecar mapping.
    #[test]
    fn all_ten_types_round_trip() {
        let (ks, at) = schema();
        let mut item = item_with_sk("7");
        item.insert("s".into(), AttributeValue::S("hello".into()));
        item.insert("n".into(), AttributeValue::N("42".into()));
        item.insert("b".into(), AttributeValue::B(b"Hello World".to_vec()));
        item.insert("flag".into(), AttributeValue::Bool(true));
        item.insert("nul".into(), AttributeValue::Null);
        item.insert(
            "m".into(),
            AttributeValue::M(BTreeMap::from([(
                "author".to_string(),
                AttributeValue::S("Alice".into()),
            )])),
        );
        item.insert(
            "l".into(),
            AttributeValue::L(vec![
                AttributeValue::S("featured".into()),
                AttributeValue::N("1".into()),
            ]),
        );
        item.insert(
            "ss".into(),
            AttributeValue::SS(BTreeSet::from([
                "electronics".to_string(),
                "gadgets".to_string(),
            ])),
        );
        item.insert(
            "ns".into(),
            AttributeValue::NS(BTreeSet::from([
                "98.5".to_string(),
                "100".to_string(),
                "87.2".to_string(),
            ])),
        );
        item.insert(
            "bs".into(),
            AttributeValue::BS(BTreeSet::from([b"binary1".to_vec(), b"binary2".to_vec()])),
        );

        let (_key, doc) = item_to_document(&item, &ks, &at).unwrap();

        // The stored body is idiomatic native JSON at the top level (format 3).
        let body = &doc;
        assert_eq!(
            body.get("n"),
            Some(&json!(42)),
            "small N stored as a native number"
        );
        assert_eq!(body.get("flag"), Some(&json!(true)), "BOOL stored native");
        assert_eq!(
            body.get("m").unwrap().get("author"),
            Some(&json!("Alice")),
            "M stored native"
        );
        assert!(body.get("ss").unwrap().is_array(), "SS stored as an array");
        // The sidecar (inside _xdb) maps each non-inferable path to its type tag (v3.2).
        let meta = doc.get(F_XDB).unwrap().get(XK_DDB).unwrap();
        assert_eq!(meta.get("/b").unwrap(), &json!("b"));
        assert_eq!(meta.get("/bs").unwrap(), &json!("bs"));

        let back = document_to_item(&doc).unwrap();
        assert_eq!(item, back, "all ten types must survive the round trip");
    }

    /// The v3.2 reader is dual: a document whose sidecar is the legacy v3.1 ARRAY form
    /// decodes to the SAME item as one in the new MAP form. This is what lets an old
    /// deployment's data read correctly with no forced migration.
    #[test]
    fn v31_array_and_v32_map_sidecars_decode_identically() {
        // Same payload, two sidecar encodings. Body: a wide number (string, flag "n"),
        // a binary (flag "b"), a string-set (flag "ss").
        let body = json!({
            "pk": "S#k", "sk": "S#s",
            "big": "99999999999999999999999999999999999999",
            "raw": B64.encode([0xDE, 0xAD]),
            "tags": ["a", "b"],
        });
        let with = |ddb: Value| {
            let mut d = body.clone();
            d.as_object_mut().unwrap().insert(
                F_XDB.to_string(),
                json!({ "pk": "S#k", "sk": "S#s", XK_DDB: ddb }),
            );
            d
        };
        // v3.1: tag -> [pointers]. v3.2: pointer -> tag.
        let legacy = with(json!({ "n": ["/big"], "b": ["/raw"], "ss": ["/tags"] }));
        let v32 = with(json!({ "/big": "n", "/raw": "b", "/tags": "ss" }));

        let from_legacy = document_to_item(&legacy).unwrap();
        let from_v32 = document_to_item(&v32).unwrap();
        assert_eq!(
            from_legacy, from_v32,
            "both sidecar forms must decode identically"
        );
        // And they reconstruct the real DynamoDB types (not the inferred native ones).
        assert_eq!(
            from_v32.get("big"),
            Some(&AttributeValue::N(
                "99999999999999999999999999999999999999".into()
            ))
        );
        assert_eq!(
            from_v32.get("raw"),
            Some(&AttributeValue::B(vec![0xDE, 0xAD]))
        );
        assert!(matches!(from_v32.get("tags"), Some(AttributeValue::SS(_))));
    }

    #[test]
    fn wide_number_stays_a_string_but_round_trips() {
        let (ks, at) = schema();
        let wide = "1".to_owned() + &"2".repeat(37); // 38 significant digits
        let mut item = item_with_sk("1");
        item.insert("big".into(), AttributeValue::N(wide.clone()));

        let (_key, doc) = item_to_document(&item, &ks, &at).unwrap();
        // Too wide for a double: stored as a string, flagged in the sidecar.
        assert_eq!(doc.get("big"), Some(&json!(wide)));
        assert_eq!(
            doc.get(F_XDB)
                .unwrap()
                .get(XK_DDB)
                .unwrap()
                .get("/big")
                .unwrap(),
            &json!("n")
        );

        let back = document_to_item(&doc).unwrap();
        assert_eq!(back.get("big"), Some(&AttributeValue::N(wide)));
    }

    #[test]
    fn attribute_named_like_a_type_code_round_trips() {
        // An attribute literally named "S" or "N" must not be confused for a type.
        let (ks, at) = schema();
        let mut item = item_with_sk("1");
        item.insert("S".into(), AttributeValue::S("not-a-type".into()));
        item.insert("N".into(), AttributeValue::N("5".into()));
        let (_key, doc) = item_to_document(&item, &ks, &at).unwrap();
        let back = document_to_item(&doc).unwrap();
        assert_eq!(item, back);
    }

    /// The case MongoDB's Decimal128-based backend rejects.
    #[test]
    fn accepts_and_round_trips_35_digit_sort_key() {
        let (ks, at) = schema();
        let wide = "1".to_owned() + &"2".repeat(34); // 35 significant digits
        let item = item_with_sk(&wide);

        let (_key, doc) =
            item_to_document(&item, &ks, &at).expect("35-digit sort key must be accepted");
        let back = document_to_item(&doc).unwrap();

        assert_eq!(
            back.get("sk"),
            Some(&AttributeValue::N(wide)),
            "wide numeric sort key must survive exactly"
        );
    }

    #[test]
    fn document_keys_are_unique_per_sort_key() {
        let (ks, at) = schema();
        let (k1, _) = item_to_document(&item_with_sk("1"), &ks, &at).unwrap();
        let (k2, _) = item_to_document(&item_with_sk("2"), &ks, &at).unwrap();
        assert_ne!(k1, k2);
    }

    /// Document keys must sort in DynamoDB's within-partition order, since a
    /// Query on a partition is a range scan over them.
    #[test]
    fn document_keys_sort_numerically_within_a_partition() {
        let (ks, at) = schema();
        let mut keys: Vec<String> = ["10", "9", "100", "-5", "0", "2.5"]
            .iter()
            .map(|sk| item_to_document(&item_with_sk(sk), &ks, &at).unwrap().0)
            .collect();
        keys.sort();

        let expected: Vec<String> = ["-5", "0", "2.5", "9", "10", "100"]
            .iter()
            .map(|sk| item_to_document(&item_with_sk(sk), &ks, &at).unwrap().0)
            .collect();

        assert_eq!(keys, expected);
    }

    #[test]
    fn missing_key_attribute_is_an_error() {
        let (ks, at) = schema();
        let mut item = Item::new();
        item.insert("pk".into(), AttributeValue::S("alice".into()));
        assert!(matches!(
            item_to_document(&item, &ks, &at),
            Err(ItemError::MissingKey(_))
        ));
    }

    #[test]
    fn wrong_key_type_is_an_error() {
        let (ks, at) = schema();
        let mut item = Item::new();
        item.insert("pk".into(), AttributeValue::S("alice".into()));
        item.insert("sk".into(), AttributeValue::S("not-a-number".into()));
        assert!(matches!(
            item_to_document(&item, &ks, &at),
            Err(ItemError::KeyTypeMismatch { .. })
        ));
    }

    #[test]
    fn binary_keys_use_unsigned_byte_order() {
        let ks = vec![KeySchemaElement {
            attribute_name: "pk".into(),
            key_type: KeyType::Hash,
        }];
        let at = vec![("pk".to_string(), ScalarAttributeType::B)];

        let mk = |bytes: Vec<u8>| {
            let mut item = Item::new();
            item.insert("pk".into(), AttributeValue::B(bytes));
            item_to_document(&item, &ks, &at).unwrap().0
        };

        // 0x02 > 0x01 as unsigned bytes, and the encoding must agree.
        assert!(mk(vec![0x01, 0xff]) < mk(vec![0x02, 0x00]));
        // A prefix sorts before its extension.
        assert!(mk(vec![0x01]) < mk(vec![0x01, 0x00]));
    }

    #[test]
    fn legacy_envelope_documents_still_read() {
        // A document written in the old format (no `_fmt`, `item` is DynamoDB-JSON).
        let doc = json!({
            "_pk": "S#alice", "_sk": "N#…",
            "item": { "pk": {"S": "alice"}, "n": {"N": "42"}, "tags": {"SS": ["a", "b"]} }
        });
        let back = document_to_item(&doc).unwrap();
        assert_eq!(back.get("pk"), Some(&AttributeValue::S("alice".into())));
        assert_eq!(back.get("n"), Some(&AttributeValue::N("42".into())));
        assert_eq!(
            back.get("tags"),
            Some(&AttributeValue::SS(BTreeSet::from([
                "a".to_string(),
                "b".to_string()
            ])))
        );
    }

    /// The doc travels to Couchbase as a JSON *string* and returns parsed, so the
    /// mapping must survive serialize → parse — not merely an in-memory clone. A
    /// float-serializer divergence (ours vs serde's) would only show up here.
    #[test]
    fn document_survives_a_json_string_round_trip() {
        let (ks, at) = schema();
        let mut item = item_with_sk("7");
        item.insert("s".into(), AttributeValue::S("hello".into()));
        item.insert("small".into(), AttributeValue::N("42".into()));
        item.insert("frac".into(), AttributeValue::N("3.14159".into()));
        item.insert(
            "big".into(),
            AttributeValue::N("1".to_owned() + &"2".repeat(37)),
        );
        item.insert("bin".into(), AttributeValue::B(vec![0x00, 0x01, 0xff]));
        item.insert(
            "ns".into(),
            AttributeValue::NS(BTreeSet::from(["1".to_string(), "2.5".to_string()])),
        );

        let (_key, doc) = item_to_document(&item, &ks, &at).unwrap();
        let wire = serde_json::to_string(&doc).unwrap();
        let parsed: Value = serde_json::from_str(&wire).unwrap();
        let back = document_to_item(&parsed).unwrap();
        assert_eq!(item, back, "item must survive a serialize → parse cycle");
    }

    /// Integers beyond the f64-safe range (|n| > 2^53) must NOT be stored as a native
    /// JSON number. Although serde_json holds an integer literal exactly on the KV
    /// path, writes default to the query service (N1QL), which numericizes a JSON
    /// number as a double — so a native literal past 2^53 is rounded when it
    /// round-trips through a query-transaction (#99). They are kept as the exact
    /// string form (flagged in `_ddb.n`) and round-trip losslessly.
    #[test]
    fn integers_beyond_f64_precision_are_stored_as_exact_strings() {
        let (ks, at) = schema();
        for v in [
            "9007199254740993", // 2^53 + 1
            "-9007199254740993",
            "9223372036854775807",  // i64::MAX
            "-9223372036854775808", // i64::MIN (magnitude > 2^53)
        ] {
            let mut item = item_with_sk("1");
            item.insert("n".into(), AttributeValue::N(v.into()));
            let (_k, doc) = item_to_document(&item, &ks, &at).unwrap();
            assert_eq!(
                doc.get("n"),
                Some(&json!(v)),
                "{v} stored as the exact string"
            );
            assert_eq!(
                doc.get(F_XDB)
                    .unwrap()
                    .get(XK_DDB)
                    .unwrap()
                    .get("/n")
                    .unwrap(),
                &json!("n"),
                "{v} flagged as a string-number in the sidecar"
            );
            let back = document_to_item(&doc).unwrap();
            assert_eq!(
                back.get("n"),
                Some(&AttributeValue::N(v.into())),
                "{v} exact round-trip"
            );
        }
    }

    /// The f64-safe boundary: |n| ≤ 2^53 stays a native number (exact AND safe through
    /// the query-transaction path); 2^53 + 1 crosses into exact-string storage.
    #[test]
    fn f64_safe_integer_boundary() {
        let (ks, at) = schema();
        for v in [
            "9007199254740992",
            "-9007199254740992",
            "0",
            "42",
            "-1000000",
        ] {
            let mut item = item_with_sk("1");
            item.insert("n".into(), AttributeValue::N(v.into()));
            let (_k, doc) = item_to_document(&item, &ks, &at).unwrap();
            assert!(
                doc.get("n").unwrap().is_number(),
                "{v} (|n| ≤ 2^53) stays native"
            );
            assert!(
                doc.get(F_XDB)
                    .unwrap()
                    .get(XK_DDB)
                    .and_then(|m| m.get("/n"))
                    .is_none(),
                "{v} is not flagged as a string-number"
            );
            let back = document_to_item(&doc).unwrap();
            assert_eq!(
                back.get("n"),
                Some(&AttributeValue::N(v.into())),
                "{v} round-trip"
            );
        }
        for v in ["9007199254740993", "-9007199254740993"] {
            let mut item = item_with_sk("1");
            item.insert("n".into(), AttributeValue::N(v.into()));
            let (_k, doc) = item_to_document(&item, &ks, &at).unwrap();
            assert!(
                doc.get("n").unwrap().is_string(),
                "{v} (|n| > 2^53) is an exact string"
            );
        }
    }

    /// Signed, zero, and fractional numbers all round-trip. The assertion is on the
    /// *invariant* (N in == N out), which holds whether a value is stored native or
    /// falls back to a string, so it can never flap on a float-classification edge.
    #[test]
    fn signed_and_fractional_numbers_round_trip() {
        let (ks, at) = schema();
        for v in ["-5", "0", "-0.25", "3.14159", "-1000000", "0.1", "123.456"] {
            let mut item = item_with_sk("1");
            item.insert("n".into(), AttributeValue::N(v.into()));
            let (_k, doc) = item_to_document(&item, &ks, &at).unwrap();
            let back = document_to_item(&doc).unwrap();
            assert_eq!(
                back.get("n"),
                Some(&AttributeValue::N(v.into())),
                "N {v} round-trip"
            );
        }
    }

    /// A negative integer too wide for i64 can't be native; it must fall back to a
    /// flagged string and still round-trip exactly.
    /// Regression: "-956812.3544249871" used to parse back one ULP off under
    /// serde_json's default fast float parser, so `native_number` kept it as the
    /// exact string. The build now enables serde_json `float_roundtrip` (correctly
    /// rounded parse, which the takeover settle's exact compare needs), the same
    /// value round-trips, and it is stored native. Either way it must survive the
    /// real serialize -> parse -> reconstruct path exactly, which is what the
    /// `native_number` rule (native only if serialize/parse/canonicalize
    /// reproduces it) guarantees.
    #[test]
    fn decimal_that_serde_reparsed_off_by_a_ulp_now_roundtrips_native() {
        let (ks, at) = schema();
        let v = "-956812.3544249871";
        let mut item = item_with_sk("1");
        item.insert("n".into(), AttributeValue::N(v.into()));

        let (_k, doc) = item_to_document(&item, &ks, &at).unwrap();
        let n: f64 = v.parse().unwrap();
        assert_eq!(doc.get("n"), Some(&json!(n)));

        let wire = serde_json::to_string(&doc).unwrap();
        let parsed: Value = serde_json::from_str(&wire).unwrap();
        assert_eq!(
            parsed.get("n").and_then(Value::as_f64).map(f64::to_bits),
            Some(n.to_bits())
        );
        let back = document_to_item(&parsed).unwrap();
        assert_eq!(back.get("n"), Some(&AttributeValue::N(v.into())));
    }

    #[test]
    fn wide_negative_integer_stays_a_string_but_round_trips() {
        let (ks, at) = schema();
        let wide = "-".to_owned() + &"9".repeat(30);
        let mut item = item_with_sk("1");
        item.insert("n".into(), AttributeValue::N(wide.clone()));
        let (_k, doc) = item_to_document(&item, &ks, &at).unwrap();
        assert_eq!(doc.get("n"), Some(&json!(wide)));
        assert_eq!(
            doc.get(F_XDB)
                .unwrap()
                .get(XK_DDB)
                .unwrap()
                .get("/n")
                .unwrap(),
            &json!("n")
        );
        let back = document_to_item(&doc).unwrap();
        assert_eq!(back.get("n"), Some(&AttributeValue::N(wide)));
    }

    /// Map keys containing '/' or '~' must escape consistently on write and read,
    /// or the sidecar pointer resolves to the wrong nested value (or nowhere).
    #[test]
    fn map_keys_needing_pointer_escaping_round_trip() {
        let (ks, at) = schema();
        let wide = "1".to_owned() + &"2".repeat(37);
        let inner = BTreeMap::from([
            ("a/b".to_string(), AttributeValue::B(b"xyz".to_vec())),
            ("c~d".to_string(), AttributeValue::N(wide)),
        ]);
        let mut item = item_with_sk("1");
        item.insert("weird".into(), AttributeValue::M(inner));
        let (_k, doc) = item_to_document(&item, &ks, &at).unwrap();
        let back = document_to_item(&doc).unwrap();
        assert_eq!(
            item, back,
            "escaped map keys with sidecar-flagged values must round-trip"
        );
    }

    /// Empty maps and lists (and a nested empty list) survive; the sidecar's
    /// absence for these paths must not turn an empty list into something else.
    #[test]
    fn empty_map_and_list_round_trip() {
        let (ks, at) = schema();
        let mut item = item_with_sk("1");
        item.insert("emptymap".into(), AttributeValue::M(BTreeMap::new()));
        item.insert("emptylist".into(), AttributeValue::L(vec![]));
        item.insert(
            "nested".into(),
            AttributeValue::M(BTreeMap::from([(
                "inner".to_string(),
                AttributeValue::L(vec![]),
            )])),
        );
        let (_k, doc) = item_to_document(&item, &ks, &at).unwrap();
        let back = document_to_item(&doc).unwrap();
        assert_eq!(item, back);
    }

    /// Deep array nesting (mirrors the documented `grid_01` sample): a list of
    /// lists of maps, plus a list of scalars and a list of lists of scalars, with
    /// sidecar-flagged leaves (binary, wide number) buried inside the arrays. This
    /// pins the JSON-Pointer paths that run through *numeric array indices*
    /// (`/grid/1/0/big`), a different path than map-key escaping — deterministically,
    /// not just probabilistically via the property test.
    #[test]
    fn nested_arrays_with_flagged_leaves_round_trip() {
        let (ks, at) = schema();
        let wide = "1".to_owned() + &"2".repeat(37);
        let cell0 = AttributeValue::M(BTreeMap::from([
            ("x".to_string(), AttributeValue::N("1".into())),
            ("blob".to_string(), AttributeValue::B(b"deep".to_vec())),
        ]));
        let cell1 = AttributeValue::M(BTreeMap::from([(
            "big".to_string(),
            AttributeValue::N(wide),
        )]));
        let mut item = item_with_sk("1");
        // grid: list [ list [ map(x,blob) ], list [ map(big) ] ]
        item.insert(
            "grid".into(),
            AttributeValue::L(vec![
                AttributeValue::L(vec![cell0]),
                AttributeValue::L(vec![cell1]),
            ]),
        );
        item.insert(
            "nums".into(),
            AttributeValue::L(vec![
                AttributeValue::N("10".into()),
                AttributeValue::N("20".into()),
            ]),
        );
        item.insert(
            "matrix".into(),
            AttributeValue::L(vec![
                AttributeValue::L(vec![
                    AttributeValue::S("a".into()),
                    AttributeValue::S("b".into()),
                ]),
                AttributeValue::L(vec![AttributeValue::S("c".into())]),
            ]),
        );

        let (_k, doc) = item_to_document(&item, &ks, &at).unwrap();
        // Flagged leaves carry their full array-index pointer paths (map key → tag).
        let meta = doc.get(F_XDB).unwrap().get(XK_DDB).unwrap();
        assert_eq!(meta.get("/grid/0/0/blob").unwrap(), &json!("b"));
        assert_eq!(meta.get("/grid/1/0/big").unwrap(), &json!("n"));
        // The stored body is idiomatic nested arrays at the top level.
        assert!(doc.get("grid").unwrap().is_array());
        assert!(doc.get("matrix").unwrap()[0].is_array());

        // Survives the real serialize → parse → reconstruct path.
        let wire = serde_json::to_string(&doc).unwrap();
        let parsed: Value = serde_json::from_str(&wire).unwrap();
        let back = document_to_item(&parsed).unwrap();
        assert_eq!(item, back);
    }

    /// In format 3 the attributes sit at the top level, so the only name that can
    /// collide with the machinery is the reserved `_xdb` key itself. Ordinary
    /// attributes (`item`, `_pk`, `_ddb`, `_fmt`, and even `_tid`) are just
    /// top-level fields — the partition key lives at `_xdb.tid`, so a `_tid`
    /// attribute does not clash. An attribute literally named `_xdb` is shadowed
    /// into `_xdb.shadow` and restored on read; here it is itself a set,
    /// exercising the shadow's own sidecar.
    #[test]
    fn attributes_named_like_reserved_fields_round_trip() {
        let (ks, at) = schema();
        let mut item = item_with_sk("1"); // pk = "alice", sk = 1
        item.insert("item".into(), AttributeValue::S("i-value".into()));
        item.insert("_pk".into(), AttributeValue::N("99".into()));
        item.insert("_fmt".into(), AttributeValue::N("7".into()));
        // `_tid` is now a perfectly ordinary attribute (the table id is at
        // `_xdb.tid`); the only real collision left is an attribute named `_xdb`.
        item.insert("_tid".into(), AttributeValue::S("tid-attr".into()));
        item.insert(
            "_xdb".into(),
            AttributeValue::SS(BTreeSet::from(["a".to_string(), "b".into()])),
        );

        let (_k, mut doc) = item_to_document(&item, &ks, &at).unwrap();
        // Every real write stamps `_xdb.tid` (engine `attach_derived`); a stored v3.1
        // document therefore always carries it. Model that here so the `_tid` attribute
        // reads back as the user value rather than being mistaken for stale pre-3.1
        // machinery (#104 only drops a top-level `_tid` when `_xdb.tid` is ABSENT).
        doc.get_mut(F_XDB)
            .unwrap()
            .as_object_mut()
            .unwrap()
            .insert(XK_TID.into(), json!("the-table-id"));
        let xdb = doc.get(F_XDB).unwrap();
        // The machinery is authoritative: the encoded pk lives under `_xdb`,
        // which carries no version marker.
        assert_eq!(xdb.get(XK_PK).unwrap(), &json!("S#alice"));
        assert!(xdb.get("fmt").is_none());
        // Ordinary reserved-looking attributes are plain top-level fields now —
        // including `_tid`, which sits untouched beside the machinery.
        assert_eq!(doc.get("_pk").unwrap(), &json!(99));
        assert_eq!(doc.get("item").unwrap(), &json!("i-value"));
        assert_eq!(doc.get("_tid").unwrap(), &json!("tid-attr"));
        // Only the `_xdb` attribute was shadowed, keyed by name.
        let shadow = xdb.get(XK_SHADOW).unwrap();
        assert!(shadow.get("_tid").is_none()); // not shadowed — it is a real field
        assert!(shadow.get("_xdb").unwrap().is_array()); // the set → an array
        // Map form: the shadowed `_xdb` attribute's sidecar maps the empty pointer → "ss".
        assert_eq!(
            xdb.get(XK_SHADOW_DDB)
                .unwrap()
                .get("_xdb")
                .unwrap()
                .get("")
                .unwrap(),
            &json!("ss")
        );

        let back = document_to_item(&doc).unwrap();
        assert_eq!(
            item, back,
            "reserved-named attributes and the _xdb collision must round-trip"
        );
    }

    /// Regression: a string key value containing the `|` pk/sk separator (or `\`)
    /// must not forge the boundary and collide with a *different* (pk, sk) pair.
    /// Before escaping, `(pk="a", sk="b|S#c")` and `(pk="a|S#b", sk="c")` both
    /// encoded to `S#a|S#b|S#c`, so the second write silently overwrote the first.
    #[test]
    fn separator_in_string_key_cannot_forge_the_pk_sk_boundary() {
        let ks = vec![
            KeySchemaElement {
                attribute_name: "pk".into(),
                key_type: KeyType::Hash,
            },
            KeySchemaElement {
                attribute_name: "sk".into(),
                key_type: KeyType::Range,
            },
        ];
        let at = vec![
            ("pk".to_string(), ScalarAttributeType::S),
            ("sk".to_string(), ScalarAttributeType::S),
        ];
        let key_of = |pk: &str, sk: &str| {
            let mut it = Item::new();
            it.insert("pk".into(), AttributeValue::S(pk.into()));
            it.insert("sk".into(), AttributeValue::S(sk.into()));
            item_to_document(&it, &ks, &at).unwrap().0
        };
        let a = key_of("a", "b|S#c");
        let b = key_of("a|S#b", "c");
        assert_ne!(
            a, b,
            "distinct (pk, sk) pairs must map to distinct document keys"
        );
        // Deterministic: the same item always maps to the same key (so GetItem finds it).
        assert_eq!(a, key_of("a", "b|S#c"));
        // A backslash in a value is also handled (it is the escape character).
        assert_ne!(key_of("a\\", "b"), key_of("a", "\\b"));
    }

    /// A malformed or foreign stored document must yield an `ItemError`, never a
    /// panic — read-direction robustness for anything that isn't an ExtendDB-written
    /// doc. A type hint that points at a wrong-typed value is ignored gracefully.
    #[test]
    fn malformed_documents_error_not_panic() {
        let must_err = [
            json!({"_fmt": 2, "_pk": "S#x"}), // no `item`
            json!({"_fmt": 2, "_pk": "S#x", "item": "not-an-object"}), // item not object
            json!({"_fmt": 2, "_pk": "S#x", "item": {"x": "!!not-base64!!"}, "_ddb": {"b": ["/x"]}}), // bad base64
            json!({"_fmt": 2, "_pk": "S#x", "item": {"x": [true]}, "_ddb": {"ns": ["/x"]}}), // NS w/ non-number
            json!({"_fmt": 2, "_pk": "S#x", "item": {"x": [123]},  "_ddb": {"bs": ["/x"]}}), // BS w/ non-string
        ];
        for (i, d) in must_err.iter().enumerate() {
            assert!(
                document_to_item(d).is_err(),
                "case {i} must be an error, not Ok or a panic"
            );
        }
        // A flag on a wrong-typed value (ss on a plain string) is ignored, not fatal.
        let graceful =
            json!({"_fmt": 2, "_pk": "S#x", "item": {"x": "plain"}, "_ddb": {"ss": ["/x"]}});
        let back = document_to_item(&graceful).expect("a mismatched flag is ignored, not fatal");
        assert_eq!(back.get("x"), Some(&AttributeValue::S("plain".into())));
    }
}

/// Property-based coverage for the native-JSON mapping: generate arbitrary,
/// deeply-nested DynamoDB items and assert `item_to_document` →
/// (serialize → parse) → `document_to_item` is the identity. Where the
/// hand-written cases test the shapes we thought of, this tests the ones we
/// didn't — mixed sets, escaped keys buried in nesting, wide numbers beside
/// native ones — and runs each case through the JSON *wire* form the way
/// Couchbase stores it.
#[cfg(test)]
mod prop_tests {
    use super::*;
    use extenddb_core::types::KeyType;
    use proptest::prelude::*;

    fn schema() -> (Vec<KeySchemaElement>, Vec<(String, ScalarAttributeType)>) {
        (
            vec![
                KeySchemaElement {
                    attribute_name: "pk".into(),
                    key_type: KeyType::Hash,
                },
                KeySchemaElement {
                    attribute_name: "sk".into(),
                    key_type: KeyType::Range,
                },
            ],
            vec![
                ("pk".to_string(), ScalarAttributeType::S),
                ("sk".to_string(), ScalarAttributeType::N),
            ],
        )
    }

    /// DynamoDB delivers numbers already in canonical form, so we generate only
    /// canonical strings — each 1:1 with its value. (A non-canonical string like
    /// "01" could never reach the storage layer, and would spuriously collide in a
    /// number set.) The fractional arm is canonicalized exactly as `item.rs` will
    /// canonicalize it back: Rust's shortest-round-trip, positional `Display`.
    fn arb_canonical_number() -> impl Strategy<Value = String> {
        // Any finite f64, formatted the way item.rs canonicalizes — Rust's
        // shortest-round-trip, positional Display. Spanning the full magnitude
        // range (not just ±1e6) is what lets this catch a std/serde float-parser
        // disagreement at any scale, the class of bug behind the ULP fix.
        let f64_canonical = any::<f64>()
            .prop_filter("finite", |f| f.is_finite())
            .prop_map(|f| {
                if f == 0.0 {
                    "0".to_string()
                } else {
                    format!("{f}")
                }
            });
        prop_oneof![
            any::<i64>().prop_map(|i| i.to_string()),
            any::<u64>().prop_map(|u| u.to_string()),
            f64_canonical,
            // wider than u64: exercises the string-fallback path (flagged in `_ddb.n`)
            "[1-9][0-9]{20,37}",
        ]
    }

    /// Attribute / map-key names, deliberately including the two RFC-6901 escape
    /// characters so the sidecar pointer round-trip is exercised at every depth.
    fn arb_key() -> impl Strategy<Value = String> {
        proptest::string::string_regex("[a-zA-Z0-9/~._-]{1,6}").expect("valid regex")
    }

    fn arb_av() -> impl Strategy<Value = AttributeValue> {
        let leaf = prop_oneof![
            any::<String>().prop_map(AttributeValue::S),
            arb_canonical_number().prop_map(AttributeValue::N),
            prop::collection::vec(any::<u8>(), 0..8).prop_map(AttributeValue::B),
            any::<bool>().prop_map(AttributeValue::Bool),
            Just(AttributeValue::Null),
            // Sets are non-empty (DynamoDB rejects empty sets) with unique elements.
            prop::collection::btree_set("[a-zA-Z0-9]{1,8}", 1..4).prop_map(AttributeValue::SS),
            prop::collection::btree_set(arb_canonical_number(), 1..4).prop_map(AttributeValue::NS),
            prop::collection::btree_set(prop::collection::vec(any::<u8>(), 1..8), 1..4)
                .prop_map(AttributeValue::BS),
        ];
        // Up to 3 levels of L/M nesting.
        leaf.prop_recursive(3, 32, 4, |inner| {
            prop_oneof![
                prop::collection::vec(inner.clone(), 0..4).prop_map(AttributeValue::L),
                prop::collection::btree_map(arb_key(), inner, 0..4).prop_map(AttributeValue::M),
            ]
        })
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        #[test]
        fn arbitrary_items_round_trip_through_the_wire(
            mut attrs in prop::collection::btree_map(arb_key(), arb_av(), 0..6),
            pk in "[a-zA-Z0-9]{1,12}",
            sk in any::<i64>().prop_map(|i| i.to_string()),
        ) {
            // Ensure valid, correctly-typed key attributes regardless of what the
            // arbitrary map generated for these names.
            attrs.insert("pk".to_string(), AttributeValue::S(pk));
            attrs.insert("sk".to_string(), AttributeValue::N(sk));
            let item: Item = attrs;

            let (_key, doc) = item_to_document(&item, &schema().0, &schema().1)
                .map_err(|e| TestCaseError::fail(format!("item_to_document: {e}")))?;
            // Round-trip through the exact JSON wire form Couchbase persists.
            let wire = serde_json::to_string(&doc).expect("doc serializes");
            let parsed: Value = serde_json::from_str(&wire).expect("doc parses");
            let back = document_to_item(&parsed)
                .map_err(|e| TestCaseError::fail(format!("document_to_item: {e}")))?;

            prop_assert_eq!(&item, &back);
        }
    }
}
