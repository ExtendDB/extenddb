// Copyright 2026 ExtendDB Contributors
// SPDX-License-Identifier: Apache-2.0

//! Cassandra storage backend configuration.

use serde::{Deserialize, Deserializer};

/// Cassandra storage backend configuration.
///
/// Unknown keys are refused like every other section (issue #540), so a
/// misspelled key fails at startup instead of silently taking the default.
/// Environment overrides (`EXTENDDB__STORAGE__CASSANDRA__<KEY>`) reach this
/// deserializer as strings, so the numeric fields accept their string form and
/// `contact_points` accepts one comma-delimited string (issue #539).
///
/// `Debug` is written by hand below so that the password is never printed.
#[derive(Clone, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(deny_unknown_fields)]
pub struct CassandraStorageConfig {
    /// Cassandra contact points (host:port)
    #[serde(deserialize_with = "extenddb_storage::config::string_coerce::string_list")]
    pub contact_points: Vec<String>,

    /// Username for authentication
    pub username: Option<String>,

    /// Password for authentication
    #[serde(
        default,
        deserialize_with = "extenddb_storage::config::redact::secret_string::opt_string"
    )]
    pub password: Option<String>,

    /// Keyspace prefix (default: "extenddb"), in lower case. A prefix with an
    /// upper-case letter is lower-cased when the config is read: see
    /// [`fold_keyspace_prefix`].
    #[serde(
        default = "default_keyspace_prefix",
        deserialize_with = "deserialize_keyspace_prefix"
    )]
    pub keyspace_prefix: String,

    /// Replication factor for keyspaces (default: 3, for a section with no
    /// `replication_factor` line; `init` always writes the line)
    #[serde(
        default = "default_replication_factor",
        deserialize_with = "extenddb_storage::config::string_coerce::u32"
    )]
    pub replication_factor: u32,

    /// Datacenter name for `NetworkTopologyStrategy` (default: "datacenter1"),
    /// and the datacenter whose nodes coordinate the statements (#594). The
    /// nodes of other datacenters coordinate none, but the schema agreement
    /// wait reads `system.local` on every live node, and the driver's control
    /// connection starts on the first contact point.
    #[serde(default = "default_datacenter")]
    pub datacenter: String,

    /// Maximum connections per host (default: 10)
    #[serde(
        default = "default_max_connections",
        deserialize_with = "extenddb_storage::config::string_coerce::u32"
    )]
    pub max_connections: u32,

    /// TLS to the nodes (`[storage.cassandra.tls]`, issue #472). Absent:
    /// plaintext, as before the section existed.
    #[serde(default)]
    pub tls: Option<CassandraTlsConfig>,

    /// Cached connection string (JDBC-style: `host1,host2/keyspace_prefix`)
    /// This is computed after deserialization and cached for `connection_config()`
    #[serde(skip)]
    pub cached_connection_string: Option<String>,

    /// Stable identifier for this server instance, set by the server before
    /// constructing the engine. Used to derive the HLC node ID.
    #[serde(skip)]
    pub instance_id: Option<String>,
}

/// `[storage.cassandra.tls]`: TLS between the server and the Cassandra nodes
/// (issue #472). The node certificate is always checked, against `ca_path`
/// or the platform's roots, and always for the server name; the lowest
/// version is TLS 1.2, rustls's own floor. There is no key that turns a
/// check off. The environment forms are
/// `EXTENDDB__STORAGE__CASSANDRA__TLS__<KEY>`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(deny_unknown_fields)]
pub struct CassandraTlsConfig {
    /// Connect over TLS (default: true when the section is present). `false`
    /// keeps the section and connects in plaintext.
    #[serde(
        default = "default_tls_enabled",
        deserialize_with = "extenddb_storage::config::string_coerce::bool"
    )]
    pub enabled: bool,

    /// PEM bundle of the certificate authorities that signed the node
    /// certificates. Absent: the platform's root certificates.
    pub ca_path: Option<String>,

    /// The name the node certificates are checked against, a DNS name or an
    /// IP address, for every node of the cluster. Absent: the host name of a
    /// contact point given as one, for the nodes reached through it, and each
    /// other node's IP address, the address the driver connects to it at.
    pub server_name: Option<String>,

    /// PEM client certificate for mutual TLS (`require_client_auth` on the
    /// nodes), with `client_key_path`.
    pub client_cert_path: Option<String>,

    /// PEM private key of `client_cert_path`, read under the owner, mode and
    /// ACL checks of the KEK file's rule: owned by root or the server's user,
    /// no access for others, and group access only on a file root owns whose
    /// group is the server's.
    pub client_key_path: Option<String>,
}

fn default_tls_enabled() -> bool {
    true
}

/// A section with every key at its default: TLS on, against the platform's
/// roots, with no `server_name` and no client certificate.
impl Default for CassandraTlsConfig {
    fn default() -> Self {
        Self {
            enabled: default_tls_enabled(),
            ca_path: None,
            server_name: None,
            client_cert_path: None,
            client_key_path: None,
        }
    }
}

impl CassandraTlsConfig {
    /// `ca_path`, `client_cert_path` and `client_key_path` made absolute
    /// against `cwd` ([`extenddb_storage::config::absolute_path`]), as the
    /// backup paths are. An empty path stays empty, for the read to refuse.
    fn make_paths_absolute(&mut self, cwd: &std::path::Path) {
        let paths = [
            &mut self.ca_path,
            &mut self.client_cert_path,
            &mut self.client_key_path,
        ];
        for path in paths.into_iter().flatten().filter(|path| !path.is_empty()) {
            *path = extenddb_storage::config::absolute_path(path, cwd)
                .to_string_lossy()
                .into_owned();
        }
    }

    /// The keys other than `enabled` that are set, with their values, in
    /// the order the section declares them: the connection string's query
    /// and the section `init` writes carry these.
    pub(crate) fn set_keys(&self) -> impl Iterator<Item = (&'static str, &str)> {
        [
            ("ca_path", &self.ca_path),
            ("server_name", &self.server_name),
            ("client_cert_path", &self.client_cert_path),
            ("client_key_path", &self.client_key_path),
        ]
        .into_iter()
        .filter_map(|(key, value)| value.as_deref().map(|value| (key, value)))
    }
}

/// The password and the cached connection string (which holds it) are hidden,
/// as in [`ConnectionParts`].
impl std::fmt::Debug for CassandraStorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CassandraStorageConfig")
            .field("contact_points", &self.contact_points)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("keyspace_prefix", &self.keyspace_prefix)
            .field("replication_factor", &self.replication_factor)
            .field("datacenter", &self.datacenter)
            .field("max_connections", &self.max_connections)
            .field("tls", &self.tls)
            .field(
                "cached_connection_string",
                &self.cached_connection_string.as_ref().map(|_| "<redacted>"),
            )
            .field("instance_id", &self.instance_id)
            .finish()
    }
}

fn default_keyspace_prefix() -> String {
    "extenddb".to_string()
}

/// The keyspace prefix in the form Cassandra stores it.
///
/// ExtendDB writes keyspace names into CQL without quotes, and Cassandra
/// stores an unquoted name in lower case: `CREATE KEYSPACE Acme_catalog`
/// makes `acme_catalog`. The code compares the names it builds with the
/// names in `system_schema`, which are lower case, so a prefix with an
/// upper-case letter would match none of them. The three places that read a
/// prefix from outside (the config file, the connection string and `init
/// --keyspace-prefix`) call this function, so the rest of the crate sees the
/// lower-case form. Code that builds a [`CassandraStorageConfig`] itself must
/// pass a lower-case prefix: `CassandraEngine::new` asserts it in debug
/// builds.
#[must_use]
pub(crate) fn fold_keyspace_prefix(prefix: &str) -> String {
    prefix.to_ascii_lowercase()
}

fn deserialize_keyspace_prefix<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<String, D::Error> {
    String::deserialize(deserializer).map(|prefix| fold_keyspace_prefix(&prefix))
}

fn default_replication_factor() -> u32 {
    3
}

fn default_datacenter() -> String {
    "datacenter1".to_string()
}

fn default_max_connections() -> u32 {
    10
}

/// The parts of a Cassandra connection string.
#[derive(Clone, PartialEq, Eq)]
pub struct ConnectionParts {
    pub contact_points: Vec<String>,
    pub keyspace_prefix: String,
    pub username: Option<String>,
    pub password: Option<String>,
    /// `[storage.cassandra.tls]`, from the string's `?tls=` query.
    pub tls: Option<CassandraTlsConfig>,
    /// `datacenter`, from the string's `datacenter=` query; `datacenter1`
    /// when the query has none.
    pub datacenter: String,
}

impl std::fmt::Debug for ConnectionParts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionParts")
            .field("contact_points", &self.contact_points)
            .field("keyspace_prefix", &self.keyspace_prefix)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("tls", &self.tls)
            .field("datacenter", &self.datacenter)
            .finish()
    }
}

/// The section a connection string's query carries, as
/// [`CassandraStorageConfig::connection_string_without_credentials`] writes
/// it. A `tls` value other than `false` connects over TLS, so a damaged
/// query does not fall back to plaintext.
fn tls_from_query(query: &str) -> CassandraTlsConfig {
    let mut tls = CassandraTlsConfig::default();
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let value = percent_decode(value);
        match key {
            "tls" => tls.enabled = value != "false",
            "ca_path" => tls.ca_path = Some(value),
            "server_name" => tls.server_name = Some(value),
            "client_cert_path" => tls.client_cert_path = Some(value),
            "client_key_path" => tls.client_key_path = Some(value),
            _ => {}
        }
    }
    tls
}

/// Every byte outside ASCII letters, digits and `-._~` as `%XX`, so a role or
/// password holding `@`, `:`, `/` or `,` cannot be read as another part.
fn percent_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for byte in s.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            out.push(char::from(byte));
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

/// The inverse of [`percent_encode`]; a `%` not followed by two hex digits
/// stays as it is.
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = bytes
            .get(i + 1..i + 3)
            .and_then(|h| std::str::from_utf8(h).ok())
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match (bytes[i], hex) {
            (b'%', Some(byte)) => {
                out.push(byte);
                i += 3;
            }
            (byte, _) => {
                out.push(byte);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

impl CassandraStorageConfig {
    /// Build the connection string:
    /// `[user[:password]@]host1,host2/keyspace_prefix[?tls=...][&datacenter=...]`.
    ///
    /// The role and password are the config's, percent-encoded, so a command
    /// that receives only the connection string (`verify`, `settings`,
    /// `migrate`) connects with the role the server uses, over TLS when the
    /// server does, and to the nodes of the server's datacenter
    /// ([`Self::connection_string_without_credentials`]).
    /// [`Self::redact_connection_string`] hides the password wherever the
    /// string is shown.
    fn build_connection_string(&self) -> String {
        let userinfo = match (&self.username, &self.password) {
            (Some(user), Some(password)) => {
                format!("{}:{}@", percent_encode(user), percent_encode(password))
            }
            (Some(user), None) => format!("{}@", percent_encode(user)),
            (None, _) => String::new(),
        };
        format!("{userinfo}{}", self.connection_string_without_credentials())
    }

    /// `host1,host2/keyspace_prefix`, then `[storage.cassandra.tls]` as a
    /// query when the config has the section: `?tls=<enabled>` and each key
    /// that is set, percent-encoded (`&ca_path=%2Fetc%2Fca.pem`). Then
    /// `datacenter=<name>`, percent-encoded, when `datacenter` is not
    /// `datacenter1`. Every session built from a connection string
    /// ([`Self::connection_parts`]) then connects as the config says.
    pub(crate) fn connection_string_without_credentials(&self) -> String {
        let hosts = self.contact_points.join(",");
        let mut location = format!("{hosts}/{}", self.keyspace_prefix);
        if let Some(tls) = &self.tls {
            location.push_str(&format!("?tls={}", tls.enabled));
            for (key, value) in tls.set_keys() {
                location.push_str(&format!("&{key}={}", percent_encode(value)));
            }
        }
        if self.datacenter != default_datacenter() {
            let separator = if self.tls.is_some() { '&' } else { '?' };
            location.push_str(&format!(
                "{separator}datacenter={}",
                percent_encode(&self.datacenter)
            ));
        }
        location
    }

    /// Refuse a `?` in a contact point or in the keyspace prefix. The
    /// connection string writes both as they are, and its first `?` starts
    /// the query that carries `[storage.cassandra.tls]`, so a `?` in either
    /// would move the query, and a command built from the string could
    /// connect in plaintext. No host name, address or keyspace name holds a
    /// `?`.
    ///
    /// # Errors
    ///
    /// The key and the value that holds the `?`.
    pub(crate) fn refuse_query_mark(&self) -> Result<(), String> {
        let refused = |key: &str, value: &str| {
            Err(format!(
                "{key}: {value:?} holds a `?`, which no host or keyspace name holds; the \
                 connection string reads its TLS settings from the first `?`"
            ))
        };
        if let Some(point) = self.contact_points.iter().find(|p| p.contains('?')) {
            return refused("contact_points", point);
        }
        if self.keyspace_prefix.contains('?') {
            return refused("keyspace_prefix", &self.keyspace_prefix);
        }
        Ok(())
    }

    /// Ensure the cached connection string is populated.
    /// Call this after deserialization or construction.
    pub fn ensure_cached_connection_string(&mut self) {
        if self.cached_connection_string.is_none() {
            self.cached_connection_string = Some(self.build_connection_string());
        }
    }

    /// Rebuild the cached connection string.
    /// Use this after modifying `contact_points` or `keyspace_prefix`.
    pub fn rebuild_cached_connection_string(&mut self) {
        self.cached_connection_string = Some(self.build_connection_string());
    }

    /// Parse a JDBC-style connection string into contact points and keyspace prefix.
    /// Format: "`[user[:password]@]host1:port1,host2:port2/keyspace_prefix`"
    /// Returns (`contact_points`, `keyspace_prefix`)
    #[must_use]
    pub fn parse_connection_string(conn_str: &str) -> (Vec<String>, String) {
        let parts = Self::connection_parts(conn_str);
        (parts.contact_points, parts.keyspace_prefix)
    }

    /// Every part of a connection string [`Self::build_connection_string`]
    /// wrote, the role, the password, the TLS keys and the datacenter
    /// decoded.
    #[must_use]
    pub fn connection_parts(conn_str: &str) -> ConnectionParts {
        let (userinfo, rest) = match conn_str.rsplit_once('@') {
            Some((userinfo, rest)) => (Some(userinfo), rest),
            None => (None, conn_str),
        };
        let (rest, query) = match rest.split_once('?') {
            Some((rest, query)) => (rest, Some(query)),
            None => (rest, None),
        };
        let pairs = || query.into_iter().flat_map(|query| query.split('&'));
        let datacenter = pairs()
            .find_map(|pair| pair.strip_prefix("datacenter="))
            .map_or_else(default_datacenter, percent_decode);
        // A query with any pair besides the datacenter's carries the TLS
        // section.
        let tls = query
            .filter(|_| pairs().any(|pair| !pair.starts_with("datacenter=")))
            .map(tls_from_query);
        let (username, password) = match userinfo {
            Some(info) => match info.split_once(':') {
                Some((user, password)) => {
                    (Some(percent_decode(user)), Some(percent_decode(password)))
                }
                None => (Some(percent_decode(info)), None),
            },
            None => (None, None),
        };
        let (hosts, keyspace_prefix) = match rest.split_once('/') {
            Some((hosts, keyspace)) => (hosts, fold_keyspace_prefix(keyspace.trim())),
            None => (rest, default_keyspace_prefix()),
        };
        ConnectionParts {
            contact_points: hosts.split(',').map(|s| s.trim().to_string()).collect(),
            keyspace_prefix,
            username,
            password,
            tls,
            datacenter,
        }
    }

    /// The connection string with its password replaced by `***`.
    #[must_use]
    pub fn redact_connection_string(conn_str: &str) -> String {
        match conn_str.rsplit_once('@') {
            Some((userinfo, rest)) => match userinfo.split_once(':') {
                Some((user, _)) => format!("{user}:***@{rest}"),
                None => conn_str.to_owned(),
            },
            None => conn_str.to_owned(),
        }
    }

    /// Create default config programmatically
    #[must_use]
    pub fn new(contact_points: Vec<String>) -> Self {
        let mut config = Self {
            contact_points,
            username: None,
            password: None,
            keyspace_prefix: default_keyspace_prefix(),
            replication_factor: default_replication_factor(),
            datacenter: default_datacenter(),
            max_connections: default_max_connections(),
            tls: None,
            cached_connection_string: None,
            instance_id: None,
        };
        config.ensure_cached_connection_string();
        config
    }
}

impl extenddb_storage::config::StorageConfig for CassandraStorageConfig {
    fn connection_config(&self) -> &str {
        // Return JDBC-style connection string: host1,host2/keyspace_prefix
        // This allows factories to parse both contact points and keyspace
        self.cached_connection_string
            .as_deref()
            .unwrap_or("(no connection string)")
    }

    fn max_connections(&self) -> u32 {
        self.max_connections
    }

    fn max_catalog_connections(&self) -> u32 {
        // Cassandra uses same connection pool for catalog and data
        self.max_connections
    }

    /// The TLS section's paths, and the connection string rebuilt, since its
    /// query carries them.
    fn make_paths_absolute(&mut self, cwd: &std::path::Path) {
        if let Some(tls) = self.tls.as_mut() {
            tls.make_paths_absolute(cwd);
            self.rebuild_cached_connection_string();
        }
    }

    fn clone_box(&self) -> Box<dyn extenddb_storage::config::StorageConfig> {
        Box::new(self.clone())
    }

    fn set_instance_id(&mut self, instance_id: &str) {
        self.instance_id = Some(instance_id.to_string());
    }

    fn instance_id(&self) -> Option<&str> {
        self.instance_id.as_deref()
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

/// Deserialize a `[storage.cassandra]` TOML table into a boxed `StorageConfig`.
///
/// This is the entry point the installed backend hands to `extenddb-config`,
/// so what it accepts is what `extenddb serve` accepts.
///
/// # Errors
///
/// Returns the deserialization error as text: an unknown key, a value of the
/// wrong type, or a missing `contact_points`.
pub fn deserialize_config(
    table: &toml::Table,
) -> Result<Box<dyn extenddb_storage::config::StorageConfig>, String> {
    let mut config: CassandraStorageConfig =
        extenddb_storage::config::parse_table(table, "cassandra")?;
    config
        .refuse_query_mark()
        .map_err(|e| format!("Failed to parse cassandra config: {e}"))?;
    config.ensure_cached_connection_string();
    Ok(Box::new(config))
}

#[cfg(test)]
mod tests;
