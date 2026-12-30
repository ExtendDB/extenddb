// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Pins the `[storage.cassandra]` section of `extenddb.sample.toml` to
//! [`CassandraStorageConfig`](crate::config::CassandraStorageConfig). The other sections are pinned by
//! `extenddb-config`; `docs/configuration.md` is generated from the sample.

use crate::config::{CassandraStorageConfig, CassandraTlsConfig};
use crate::sample_toml_support as support;

#[test]
fn storage_cassandra_section_matches_the_struct() {
    let root = support::sample();
    // `contact_points` is required and the sample shows an example, so its
    // value is not compared. `username` and `password` are `Option<String>`
    // shown as examples.
    support::pin::<CassandraStorageConfig>(
        &root,
        "storage.cassandra",
        &["contact_points", "username", "password"],
    );
    // Every key but `enabled` is an `Option<String>` shown as an example.
    support::pin_with_default::<CassandraTlsConfig>(
        &root,
        "storage.cassandra.tls",
        &[
            "ca_path",
            "server_name",
            "client_cert_path",
            "client_key_path",
        ],
    );
}
