// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The sample configuration in section 3 of
//! `docs/design/08-component-config.md` loads (issue #585).
//!
//! Every section the loader reads refuses a key it does not have, so a sample
//! that names a key no configuration struct has stops `serve` at startup with
//! an unknown field error. The test takes the one `toml` block of the section,
//! writes it to a file and loads that file with the `PostgreSQL` backend the
//! sample names, with no `EXTENDDB__` variable set. The loader reads only the
//! installed backend's table under `[storage]`, so the test also refuses any
//! other key or table there. No server is needed. The test removes variables
//! of the process, so it is the only test in this binary.

#![cfg(feature = "postgres")]

use std::path::Path;

const DOC: &str = "docs/design/08-component-config.md";
const SECTION: &str = "## 3. TOML Configuration File";

/// The `toml` block of section 3, which must be the only one in the section.
fn sample(doc: &str) -> String {
    let section = doc
        .split_once(SECTION)
        .unwrap_or_else(|| panic!("{DOC} has no {SECTION:?} heading"))
        .1;
    let section = section.split("\n## ").next().unwrap_or_default();
    let blocks: Vec<&str> = section.split("```toml\n").skip(1).collect();
    assert_eq!(
        blocks.len(),
        1,
        "section 3 of {DOC} must hold exactly one toml block"
    );
    blocks[0]
        .split_once("```")
        .unwrap_or_else(|| panic!("the toml block in section 3 of {DOC} is not closed"))
        .0
        .to_owned()
}

#[test]
fn design_08_sample_config_loads() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .and_then(Path::parent)
        .expect("workspace root above crates/bin");
    let doc = std::fs::read_to_string(root.join(DOC)).expect("read the design document");
    let sample = sample(&doc);

    let backend = extenddb_storage_postgres::backend();
    let parsed: toml::Table = sample.parse().expect("the sample is TOML");
    let storage = parsed
        .get("storage")
        .and_then(toml::Value::as_table)
        .expect("the sample has a [storage] table");
    let mut keys: Vec<&str> = storage.keys().map(String::as_str).collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        ["backend", backend.name],
        "[storage] in section 3 of {DOC} may set only `backend` and [storage.{}]",
        backend.name
    );

    let file = Path::new(env!("CARGO_TARGET_TMPDIR")).join("design_08_sample.toml");
    std::fs::write(&file, &sample).expect("write the sample");
    for (name, _) in std::env::vars_os() {
        if name.to_string_lossy().starts_with("EXTENDDB__") {
            // SAFETY: this is the only test in the binary, and no other thread
            // of the process reads or writes the environment while it runs.
            unsafe { std::env::remove_var(&name) };
        }
    }
    extenddb_storage::set_backend(backend).expect("the only backend this binary installs");
    let config = extenddb_config::load(file.to_str().expect("a UTF-8 path"))
        .unwrap_or_else(|e| panic!("the sample in section 3 of {DOC} does not load: {e:#}"));

    // Values the sample sets away from their defaults, so a load that fell
    // back to the defaults fails here.
    assert_eq!(config.server.bind_addr, "0.0.0.0");
    assert_eq!(config.server.tls.cert_path, "/etc/extenddb/tls/cert.pem");
    assert_eq!(
        config.storage.connection_config(),
        "postgresql://extenddb@localhost:5432/extenddb_catalog"
    );
    assert_eq!(config.logging.format, "json");

    // Settings `serve` checks after the load, so a sample that loads but
    // would not start fails here.
    assert_eq!(
        config.auth.provider, "builtin",
        "`serve` accepts only the builtin provider"
    );
    assert!(
        config.server.tls.enabled,
        "`serve` refuses to start with [server.tls] enabled = false"
    );
}
