// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The `[storage.couchbase]` config section.
use extenddb_storage::config::*;
use std::any::Any;

use serde::Deserialize;

/// Couchbase storage backend configuration.
///
/// Deliberately does not derive `Serialize`: the connection string may carry
/// credentials, and a `Serialize` impl would let them leave the process on any
/// serialize path. Matches the postgres and mongodb backends.
///
/// Built through [`CouchbaseStorageConfig::from_table`], which refuses unknown
/// keys and values that contradict the connection string: every one of them
/// used to be accepted and ignored.
#[derive(Debug, Clone, Deserialize)]
pub struct CouchbaseStorageConfig {
    /// `couchbase[s]://user:pass@hosts/bucket[?options]` — the single source of
    /// the endpoint, credentials and bucket (every shared factory receives only
    /// this string).
    pub connection_string: String,
    /// Optional, and only as a cross-check: when set it must equal the bucket
    /// the connection string names.
    #[serde(default)]
    pub bucket: Option<String>,
    /// Optional cross-check of the connection string's user.
    #[serde(default)]
    pub username: Option<String>,
    /// Optional cross-check of the connection string's password.
    #[serde(default)]
    pub password: Option<String>,
    #[serde(
        default = "default_max_connections",
        deserialize_with = "string_coerce::u32"
    )]
    pub max_connections: u32,
    #[serde(
        default = "default_max_catalog_connections",
        deserialize_with = "string_coerce::u32"
    )]
    pub max_catalog_connections: u32,
}

fn default_max_connections() -> u32 {
    50
}
fn default_max_catalog_connections() -> u32 {
    20
}

/// Every key the section accepts.
const KNOWN_KEYS: &[&str] = &[
    "connection_string",
    "bucket",
    "username",
    "password",
    "max_connections",
    "max_catalog_connections",
];

impl CouchbaseStorageConfig {
    /// Parse and validate `[storage.couchbase]` (file values with any
    /// `EXTENDDB__STORAGE__COUCHBASE__*` overrides already applied).
    pub fn from_table(table: &toml::Table) -> Result<Self, String> {
        let unknown: Vec<String> = table
            .keys()
            .filter(|k| !KNOWN_KEYS.contains(&k.as_str()))
            .map(|k| format!("`{k}`"))
            .collect();
        let config: Self = match table.clone().try_into() {
            Ok(c) => c,
            Err(e) if unknown.is_empty() => {
                return Err(format!("failed to parse [storage.couchbase]: {e}"));
            }
            Err(e) => {
                return Err(format!(
                    "failed to parse [storage.couchbase]: {e} (unknown field {} — misspelled?)",
                    unknown.join(", ")
                ));
            }
        };
        if !unknown.is_empty() {
            return Err(format!(
                "[storage.couchbase]: unknown field {} (expected one of {})",
                unknown.join(", "),
                KNOWN_KEYS.join(", ")
            ));
        }
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), String> {
        let url = crate::conn::parse_url(&self.connection_string)
            .map_err(|e| format!("[storage.couchbase] connection_string: {e}"))?;
        for (field, given, actual) in [
            ("bucket", &self.bucket, &url.bucket),
            ("username", &self.username, &url.username),
        ] {
            if let Some(g) = given.as_ref().filter(|g| *g != actual) {
                return Err(format!(
                    "[storage.couchbase] {field} = \"{g}\" contradicts the connection string's \
                     {field} \"{actual}\"; the connection string is what is used — remove `{field}` \
                     or make it match"
                ));
            }
        }
        if self.password.as_ref().is_some_and(|p| *p != url.password) {
            return Err(
                "[storage.couchbase] password contradicts the connection string's password; \
                        the connection string is what is used — remove `password` or make it match"
                    .to_string(),
            );
        }
        for (field, v) in [
            ("max_connections", self.max_connections),
            ("max_catalog_connections", self.max_catalog_connections),
        ] {
            if v == 0 {
                return Err(format!("[storage.couchbase] {field} must be at least 1"));
            }
        }
        Ok(())
    }
}

impl StorageConfig for CouchbaseStorageConfig {
    fn connection_config(&self) -> &str {
        &self.connection_string
    }

    fn max_connections(&self) -> u32 {
        self.max_connections
    }

    fn max_catalog_connections(&self) -> u32 {
        self.max_catalog_connections
    }

    fn clone_box(&self) -> Box<dyn StorageConfig + 'static> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &(dyn Any + 'static) {
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn section(body: &str) -> toml::Table {
        body.parse::<toml::Table>().expect("toml")
    }

    const CONN: &str = r#"connection_string = "couchbase://app:pw@h1,h2/b1""#;

    #[test]
    fn plain_section_parses() {
        let c = CouchbaseStorageConfig::from_table(&section(CONN)).unwrap();
        assert_eq!(c.connection_config(), "couchbase://app:pw@h1,h2/b1");
        assert_eq!((c.max_connections, c.max_catalog_connections), (50, 20));
        // Cross-checks that agree with the URL are fine.
        let ok = format!("{CONN}\nbucket = \"b1\"\nusername = \"app\"\npassword = \"pw\"");
        assert!(CouchbaseStorageConfig::from_table(&section(&ok)).is_ok());
    }

    #[test]
    fn unknown_keys_are_refused_and_named() {
        let err =
            CouchbaseStorageConfig::from_table(&section(&format!("{CONN}\ndurability = \"none\"")))
                .unwrap_err();
        assert!(err.contains("unknown field `durability`"), "{err}");
        // A misspelled required key keeps serde's "missing field" message and
        // names the stray key next to it.
        let err = CouchbaseStorageConfig::from_table(&section(
            r#"conection_string = "couchbase://a:b@h/x""#,
        ))
        .unwrap_err();
        assert!(err.contains("missing field `connection_string`"), "{err}");
        assert!(err.contains("`conection_string`"), "{err}");
    }

    #[test]
    fn values_that_contradict_the_url_are_refused() {
        for (line, what) in [
            ("bucket = \"other\"", "bucket"),
            ("username = \"nobody\"", "username"),
            ("password = \"wrong\"", "password"),
            ("max_connections = 0", "max_connections"),
        ] {
            let err = CouchbaseStorageConfig::from_table(&section(&format!("{CONN}\n{line}")))
                .unwrap_err();
            assert!(err.contains(what), "{line}: {err}");
            assert!(
                !err.contains("wrong") && !err.contains("pw\""),
                "never echo a password: {err}"
            );
        }
    }

    #[test]
    fn numeric_env_overrides_arrive_as_strings() {
        // EXTENDDB__STORAGE__COUCHBASE__MAX_CONNECTIONS=10 reaches the section as "10".
        let c = CouchbaseStorageConfig::from_table(&section(&format!(
            "{CONN}\nmax_connections = \"10\""
        )))
        .unwrap();
        assert_eq!(c.max_connections, 10);
    }

    #[test]
    fn connection_string_is_checked_before_any_network_io() {
        let err =
            CouchbaseStorageConfig::from_table(&section(r#"connection_string = "http://a:b@h/x""#))
                .unwrap_err();
        assert!(err.contains("couchbase://"), "{err}");
        let err = CouchbaseStorageConfig::from_table(&section(
            r#"connection_string = "couchbase://h/x""#,
        ))
        .unwrap_err();
        assert!(err.contains("no credentials"), "{err}");
    }
}
