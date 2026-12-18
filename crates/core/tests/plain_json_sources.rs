// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! No source outside the listed sites reads JSON into a `serde_json::Value`
//! through `Value`'s own `Deserialize`.
//!
//! Every server build has `serde_json`'s `raw_value` feature on, and with it
//! `Value`'s own `Deserialize` reads an object whose first key is
//! `$serde_json::private::RawValue` as the JSON text of that key's string
//! (`extenddb_core::plain_json`). Request and item JSON is read through
//! `plain_json` instead. Clippy cannot tell `from_str::<Value>` from
//! `from_str::<Item>`, so this test reads the sources: it scans every `.rs`
//! file under `crates/*/src` that is not a test file or in a test directory,
//! up to the first `#[cfg(test)]` or `#[cfg(all(test, ...))]` line, and
//! finds
//!
//! - a call that names `Value` as what it reads: `from_str`, `from_slice`,
//!   `from_value` or `from_reader` with `::<Value>`, a `let` of type `Value`
//!   or `Map<String, Value>` bound to a `serde_json::from_` call,
//!   `Value::deserialize`, and `next_entry::<` or `next_value::<Value>` in a
//!   map visitor;
//! - a field of a struct that derives `Deserialize` whose type names `Value`,
//!   in a file that imports or names `serde_json::Value`, with no
//!   `deserialize_with` among its attributes.
//!
//! Each finding must be one of [`ALLOWED`], and each entry of [`ALLOWED`] must
//! still be found. A new site fails the test until it reads through
//! `plain_json` or is added to the list with its reason.

use std::fs;
use std::path::{Path, PathBuf};

/// The sites that read JSON into a `Value` through `Value`'s `Deserialize`:
/// the file under `crates/`, the trimmed line, and why the site is not a
/// request or item path of the DynamoDB API.
const ALLOWED: &[(&str, &str, &str)] = &[
    (
        "app/src/cmd_manage.rs",
        "if let Ok(json) = serde_json::from_str::<serde_json::Value>(&body) {",
        "the CLI reads a management API response",
    ),
    (
        "app/src/manage_http.rs",
        "if let Ok(resp) = serde_json::from_str::<serde_json::Value>(&r.1)",
        "the CLI reads a management API response",
    ),
    (
        "auth/src/policy/document.rs",
        "let raw: Value = serde_json::from_str(json).map_err(|e| PolicyParseError(e.to_string()))?;",
        "an IAM policy document",
    ),
    (
        "auth/src/policy/variable_syntax.rs",
        "let Ok(raw) = serde_json::from_str::<Value>(json) else {",
        "an IAM policy document",
    ),
    (
        "auth/src/policy/variables.rs",
        "let raw: Value = serde_json::from_str(json).map_err(|e| PolicyParseError(e.to_string()))?;",
        "an IAM policy document",
    ),
    (
        "core/src/types/table.rs",
        "pub table_class_summary: Option<serde_json::Value>,",
        "TableDescription, a response type",
    ),
    (
        "engine/src/backup/reconciler.rs",
        "match serde_json::from_slice::<serde_json::Value>(&bytes) {",
        "a backup manifest the server wrote",
    ),
    (
        "server/src/management/assume_role.rs",
        "session_tags: Option<Value>,",
        "a management API request",
    ),
    (
        "server/src/management/assume_role.rs",
        "session_policy: Option<Value>,",
        "a management API request",
    ),
    (
        "server/src/management/iam_role.rs",
        "trust_policy: Value,",
        "a management API request",
    ),
    (
        "storage-cassandra/src/authorization_store.rs",
        "&& let Ok(tags_val) = serde_json::from_str::<serde_json::Value>(&tags_text)",
        "IAM tags in the catalog",
    ),
    (
        "storage-cassandra/src/backup_engine.rs",
        ".map(serde_json::from_str::<serde_json::Value>)",
        "a throughput the server wrote to the catalog",
    ),
    (
        "storage-cassandra/src/management_store/access_keys.rs",
        "match serde_json::from_str::<serde_json::Value>(&text) {",
        "IAM data in the catalog",
    ),
    (
        "storage-cassandra/src/management_store/roles.rs",
        "let trust_policy: serde_json::Value = serde_json::from_str(&trust_policy_str)",
        "an IAM trust policy in the catalog",
    ),
    (
        "storage-cassandra/src/update_table.rs",
        ".and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())",
        "a throughput the server wrote to the catalog",
    ),
    (
        "storage-mongodb/src/migrations/postcheck.rs",
        "pub options: Value,",
        "a collection definition read from MongoDB",
    ),
    (
        "storage-mongodb/src/migrations/postcheck.rs",
        "pub key: Vec<(String, Value)>,",
        "an index definition read from MongoDB",
    ),
    (
        "storage-mongodb/src/migrations/postcheck.rs",
        "pub options: BTreeMap<String, Value>,",
        "an index definition read from MongoDB",
    ),
    (
        "server/src/console/pages/policy_pages.rs",
        "let doc: serde_json::Value = if let Ok(v) = serde_json::from_str(&form.policy_document) {",
        "an IAM policy document from the web console",
    ),
    (
        "storage-sqlite/src/migrations/m0003_sort_key_definitions.rs",
        "let value: serde_json::Value = serde_json::from_str(&item).unwrap_or_default();",
        "a one-time catalog migration of backups taken before it",
    ),
    (
        "storage-sqlite/src/authorization_store.rs",
        ".and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())",
        "IAM tags in the catalog",
    ),
    (
        "storage-sqlite/src/management_store/mod.rs",
        "match serde_json::from_str::<serde_json::Value>(&text) {",
        "IAM data in the catalog",
    ),
];

/// Whether `line` reads JSON into a `Value` by a call that names it.
fn reads_a_value(line: &str) -> bool {
    let compact: String = line.chars().filter(|c| !c.is_whitespace()).collect();
    let turbofish = ["from_str", "from_slice", "from_value", "from_reader"]
        .iter()
        .any(|f| {
            compact.contains(&format!("{f}::<Value>"))
                || compact.contains(&format!("{f}::<serde_json::Value>"))
        });
    let typed_let = [":Value=", ":serde_json::Value=", ":Map<String,Value>="]
        .iter()
        .any(|t| compact.contains(t))
        && compact.contains("serde_json::from_");
    let deserialize = compact.match_indices("Value::deserialize").any(|(i, _)| {
        let before = &compact[..i];
        before.ends_with("serde_json::")
            || !before.ends_with(|c: char| c.is_alphanumeric() || c == '_' || c == ':')
    });
    let visitor = compact.contains("next_entry::<")
        || compact.contains("next_value::<Value>")
        || compact.contains("next_value::<serde_json::Value>");
    turbofish || typed_let || deserialize || visitor
}

/// Whether the type text `ty` names `serde_json`'s `Value` in a file whose
/// `Value` is it (`imports`).
fn names_value(ty: &str, imports: bool) -> bool {
    let words = ty.split(|c: char| !(c.is_alphanumeric() || c == '_' || c == ':'));
    words
        .into_iter()
        .any(|w| w == "serde_json::Value" || (imports && w == "Value") || (imports && w == "Map"))
}

/// The findings of one source file, as (trimmed line) strings.
fn scan(text: &str) -> Vec<String> {
    let lines: Vec<&str> = text
        .lines()
        .take_while(|l| {
            let l = l.trim();
            l != "#[cfg(test)]" && !l.starts_with("#[cfg(all(test,")
        })
        .collect();
    let imports = lines.iter().any(|l| {
        let l = l.trim();
        l.starts_with("use serde_json::") && l.contains("Value")
    });
    let mut found = Vec::new();
    let mut derives = false;
    let mut in_struct = false;
    let mut attrs = String::new();
    for raw in &lines {
        let line = raw.trim();
        if line.starts_with("//") {
            continue;
        }
        if reads_a_value(line) {
            found.push(line.to_owned());
        }
        if line.starts_with("#[derive") && line.contains("Deserialize") {
            derives = true;
        }
        let head = line
            .strip_prefix("pub ")
            .or_else(|| line.strip_prefix("pub(crate) "))
            .unwrap_or(line);
        if head.starts_with("enum ") {
            derives = false;
        }
        if head.starts_with("struct ") {
            in_struct = derives && line.ends_with('{');
            derives = false;
            attrs.clear();
            continue;
        }
        if !in_struct {
            continue;
        }
        if line == "}" {
            in_struct = false;
            continue;
        }
        let field = head
            .split_once(':')
            .filter(|(name, _)| {
                !name.is_empty()
                    && name
                        .chars()
                        .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
            })
            .map(|(_, ty)| ty);
        match field {
            Some(ty) if !line.starts_with('#') => {
                if names_value(ty, imports) && !attrs.contains("deserialize_with") {
                    found.push(line.to_owned());
                }
                attrs.clear();
            }
            _ => attrs.push_str(line),
        }
    }
    found
}

fn sources(dir: &Path, out: &mut Vec<PathBuf>) {
    let mut entries: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap_or_else(|e| panic!("read {}: {e}", dir.display()))
        .map(|e| e.unwrap().path())
        .collect();
    entries.sort();
    for path in entries {
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if path.is_dir() {
            if name != "tests" && !name.ends_with("_tests") {
                sources(&path, out);
            }
        } else if name.ends_with(".rs")
            && name != "tests.rs"
            && !name.ends_with("_tests.rs")
            && !name.starts_with("tests_")
        {
            out.push(path);
        }
    }
}

#[test]
fn no_source_reads_json_into_a_value_outside_the_listed_sites() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let mut files = Vec::new();
    for krate in fs::read_dir(&crates).unwrap() {
        let src = krate.unwrap().path().join("src");
        if src.is_dir() {
            sources(&src, &mut files);
        }
    }
    files.sort();
    assert!(files.len() > 100, "found only {} source files", files.len());
    let mut found = Vec::new();
    for path in &files {
        let rel = path
            .strip_prefix(&crates)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let text = fs::read_to_string(path).unwrap();
        for line in scan(&text) {
            found.push((rel.clone(), line));
        }
    }
    let unlisted: Vec<_> = found
        .iter()
        .filter(|(f, l)| !ALLOWED.iter().any(|(af, al, _)| af == f && al == l))
        .collect();
    assert!(
        unlisted.is_empty(),
        "read through extenddb_core::plain_json, or list with a reason: {unlisted:#?}"
    );
    let stale: Vec<_> = ALLOWED
        .iter()
        .filter(|(af, al, _)| !found.iter().any(|(f, l)| af == f && al == l))
        .collect();
    assert!(stale.is_empty(), "listed but no longer found: {stale:#?}");
}

#[test]
fn the_scan_finds_each_form() {
    let found = |text: &str| scan(text);
    assert_eq!(
        found("let v = serde_json::from_slice::<Value>(b);"),
        ["let v = serde_json::from_slice::<Value>(b);"]
    );
    assert_eq!(found("let v: Value = serde_json::from_str(s)?;").len(), 1);
    assert_eq!(
        found("let v = serde_json::Value::deserialize(d)?;").len(),
        1
    );
    assert_eq!(
        found("while let Some((k, v)) = map.next_entry::<String, Value>()? {").len(),
        1
    );
    assert_eq!(found("let v = map.next_value::<Value>()?;").len(), 1);
    let field = "use serde_json::Value;\n#[derive(Deserialize)]\npub struct A {\n    #[serde(rename = \"B\")]\n    pub b: Option<Value>,\n}\n";
    assert_eq!(found(field), ["pub b: Option<Value>,"]);
    let guarded = "use serde_json::Value;\n#[derive(Deserialize)]\npub struct A {\n    #[serde(\n        rename = \"B\",\n        deserialize_with = \"x\"\n    )]\n    pub b: Option<Value>,\n}\n";
    assert!(found(guarded).is_empty());
    assert!(found("let v = AttributeValue::deserialize(d)?;").is_empty());
    assert!(found("let v = toml::Value::deserialize(d)?;").is_empty());
    assert!(found("let v = serde_json::from_str::<Item>(s)?;").is_empty());
    assert!(
        found("#[derive(Serialize)]\npub struct A {\n    pub b: serde_json::Value,\n}\n")
            .is_empty()
    );
    assert!(found("#[cfg(test)]\nlet v = serde_json::from_str::<Value>(s);").is_empty());
}
