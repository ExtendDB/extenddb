// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! `PostgreSQL` connection configuration.

use serde::Deserialize;

#[derive(Clone, Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
#[serde(deny_unknown_fields)]
pub struct PostgresStorageConfig {
    #[serde(
        default = "default_connection_string",
        deserialize_with = "extenddb_storage::config::redact::secret_string::string"
    )]
    pub connection_string: String,
    // string_coerce: environment-variable overrides
    // (EXTENDDB__STORAGE__POSTGRES__POOL_SIZE=10) arrive as strings; accept
    // both forms (issue #222).
    #[serde(
        default = "default_pool_size",
        deserialize_with = "extenddb_storage::config::string_coerce::u32"
    )]
    pub pool_size: u32,
    /// Maximum connections for the management/catalog pool (authz, IAM, console).
    /// Defaults to `pool_size` if not set.
    #[serde(
        default,
        deserialize_with = "extenddb_storage::config::string_coerce::opt_u32"
    )]
    pub catalog_pool_size: Option<u32>,
}

/// The connection string carries the password, so it is not printed.
impl std::fmt::Debug for PostgresStorageConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresStorageConfig")
            .field("connection_string", &"<redacted>")
            .field("pool_size", &self.pool_size)
            .field("catalog_pool_size", &self.catalog_pool_size)
            .finish()
    }
}

impl Default for PostgresStorageConfig {
    fn default() -> Self {
        Self {
            connection_string: default_connection_string(),
            pool_size: default_pool_size(),
            catalog_pool_size: None,
        }
    }
}

fn default_connection_string() -> String {
    "postgresql://extenddb:extenddb-local-dev@localhost:5432/extenddb_catalog".to_owned()
}

fn default_pool_size() -> u32 {
    20
}

/// Parsed components of a `PostgreSQL` connection string.
pub struct ConnParts {
    pub user: String,
    pub password: String,
    pub host: String,
    pub port: u16,
    pub database: String,
}

/// Parse host, port, user, password, and database from a `PostgreSQL` connection string.
///
/// Reads the string as sqlx does on the `serve` path: sqlx hands it to the
/// `url` crate, so this does too. The user information ends at the last `@`
/// before the first `/`, `?` or `#`, the database is the path, and the query
/// parameters `host`, `port`, `dbname`, `user` and `password` replace the
/// parts of the same name, the last one given winning. Every other query
/// parameter is ignored. sqlx reads no `key=value` form (it stops with
/// `relative URL without a base`), so this parser refuses it too.
///
/// Percent-decodes every component, mirroring the encoding applied by
/// `extenddb init` when it writes the connection string. Without the decode,
/// a Unix socket host such as `/run/postgresql`, written as
/// `%2Frun%2Fpostgresql`, is treated as a DNS hostname and fails resolution,
/// so a config that `serve` accepts is rejected by `migrate` and `verify`
/// (issue #223). Decoding is lenient: a literal `%` that does not form a
/// valid escape passes through unchanged, as in sqlx.
///
/// An error never quotes any part of the connection string: the text may
/// hold the password, and the message reaches the terminal and the logs.
///
/// # Errors
///
/// Returns an error if the connection string is not a `postgresql://` or
/// `postgres://` URL, lacks a user, host, port or database, has a component
/// that decodes to invalid UTF-8, or gives `user`, `dbname`, `options` or
/// `options[...]` after a `password` or `sslpassword` key (see
/// `connect_options::after_password`).
pub fn parse_connection_string(conn: &str) -> anyhow::Result<ConnParts> {
    const SCHEME_ERROR: &str = "Connection string must start with postgresql:// or postgres://";
    let url = url::Url::parse(conn).map_err(|e| match e {
        url::ParseError::RelativeUrlWithoutBase => anyhow::anyhow!(SCHEME_ERROR),
        // `ParseError` names the fault and holds no text of the input.
        other => anyhow::anyhow!("Connection string is not a valid URL: {other}"),
    })?;
    if !matches!(url.scheme(), "postgresql" | "postgres") {
        anyhow::bail!(SCHEME_ERROR);
    }
    if let Some(key) = crate::connect_options::after_password(&url) {
        let refused = crate::connect_options::Refused::AfterPassword(key);
        anyhow::bail!("Connection string cannot be read: {refused}");
    }

    let decode = |component: &str, what: &str| -> anyhow::Result<String> {
        urlencoding::decode(component)
            .map(std::borrow::Cow::into_owned)
            .map_err(|_| anyhow::anyhow!("{what} decodes to invalid UTF-8"))
    };

    // The parts of the authority and the path, as sqlx reads them.
    let mut host = match url.host_str() {
        Some(h) if h.starts_with("%2F") || h.starts_with("%2f") => Some(decode(h, "host")?),
        Some(h) if !h.is_empty() => Some(h.to_owned()),
        _ => None,
    };
    let mut port = url.port();
    let mut user = match url.username() {
        "" => None,
        u => Some(decode(u, "user")?),
    };
    let mut password = url.password().map(|p| decode(p, "password")).transpose()?;
    let mut database = match url.path().trim_start_matches('/') {
        "" => None,
        d => Some(decode(d, "database")?),
    };

    // The query parameters replace them, in order, as sqlx applies them.
    for (key, value) in url.query_pairs() {
        match &*key {
            "host" => host = Some(value.into_owned()),
            "port" => {
                port = Some(
                    value
                        .parse()
                        .map_err(|_| anyhow::anyhow!("Invalid port in the 'port' parameter"))?,
                );
            }
            "dbname" => database = Some(value.into_owned()),
            "user" => user = Some(value.into_owned()),
            "password" => password = Some(value.into_owned()),
            _ => {}
        }
    }

    // An empty value from the query is as missing as an empty authority part.
    let host = host.filter(|h| !h.is_empty());
    let user = user.filter(|u| !u.is_empty());
    let database = database.filter(|d| !d.is_empty());

    Ok(ConnParts {
        user: user.ok_or_else(|| anyhow::anyhow!("Connection string missing user"))?,
        password: password.unwrap_or_default(),
        host: host.ok_or_else(|| anyhow::anyhow!("Connection string missing host"))?,
        port: port.ok_or_else(|| anyhow::anyhow!("Connection string missing :port"))?,
        database: database.ok_or_else(|| anyhow::anyhow!("Connection string missing /database"))?,
    })
}

/// The query options sqlx reads that [`ConnParts`] cannot carry. Naming one
/// is safe: it is a fixed word, never text of the connection string.
const UNCARRIED_OPTIONS: [&str; 13] = [
    "sslmode",
    "ssl-mode",
    "sslrootcert",
    "ssl-root-cert",
    "ssl-ca",
    "sslcert",
    "ssl-cert",
    "sslkey",
    "ssl-key",
    "statement-cache-capacity",
    "hostaddr",
    "application_name",
    "options",
];

/// Refuse a connection string whose query holds an option that
/// [`ConnParts`] does not carry, for a command that opens its own connections
/// from the parts or writes a connection string back (`init`, `destroy`).
///
/// Such a command would drop the option without a word: `sslmode=verify-full`
/// would not apply to its connections, and `init` would write the string back
/// without it, so `serve` would then connect without TLS verification. Only
/// `host`, `port`, `dbname`, `user` and `password` are carried.
///
/// The message names the options from [`UNCARRIED_OPTIONS`] (and
/// `options[...]`) and only counts any other key, since a password with a raw
/// `&` in the query puts the end of the password in a key. It never quotes a
/// value.
///
/// # Errors
///
/// Returns an error if the query holds a key other than the five carried ones.
pub fn refuse_uncarried_options(conn: &str) -> anyhow::Result<()> {
    let Ok(url) = url::Url::parse(conn) else {
        return Ok(());
    };
    let mut named: Vec<&str> = Vec::new();
    let mut other = 0usize;
    for (key, _) in url.query_pairs() {
        let key = &*key;
        if matches!(key, "host" | "port" | "dbname" | "user" | "password") {
            continue;
        }
        let known = if key.starts_with("options[") {
            Some("options[...]")
        } else {
            UNCARRIED_OPTIONS.iter().copied().find(|k| *k == key)
        };
        match known {
            Some(name) if !named.contains(&name) => named.push(name),
            Some(_) => {}
            None => other += 1,
        }
    }
    if named.is_empty() && other == 0 {
        return Ok(());
    }
    let mut what = named.join(", ");
    if other > 0 {
        if !what.is_empty() {
            what.push_str(" and ");
        }
        what.push_str(&other.to_string());
        what.push_str(" other option(s)");
    }
    anyhow::bail!(
        "The connection string has query options this command cannot carry into the \
         connections it opens or the configuration it writes: {what}. Remove them, run \
         the command, then add them back."
    )
}

// ── StorageConfig trait implementation ────────────────────────────────

impl extenddb_storage::config::StorageConfig for PostgresStorageConfig {
    fn connection_config(&self) -> &str {
        &self.connection_string
    }

    fn max_connections(&self) -> u32 {
        self.pool_size
    }

    fn max_catalog_connections(&self) -> u32 {
        self.catalog_pool_size.unwrap_or(self.pool_size)
    }

    fn startup_warnings(&self) -> Vec<extenddb_storage::config::StartupWarning> {
        crate::unread_parameters::startup_warning(&self.connection_string)
            .into_iter()
            .collect()
    }

    fn clone_box(&self) -> Box<dyn extenddb_storage::config::StorageConfig> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[cfg(test)]
mod env_override_tests {
    use super::PostgresStorageConfig;

    /// Issue #222: `EXTENDDB__STORAGE__POSTGRES__CATALOG_POOL_SIZE=10` reaches
    /// this deserializer as the string "10". The typed fields must accept it.
    #[test]
    fn string_valued_numeric_fields_deserialize() {
        let cfg: PostgresStorageConfig = toml::from_str(
            r#"connection_string = "postgresql://u:p@localhost:5432/db"
pool_size = "25"
catalog_pool_size = "10""#,
        )
        .expect("string-valued numeric fields must deserialize");
        assert_eq!(cfg.pool_size, 25);
        assert_eq!(cfg.catalog_pool_size, Some(10));
    }

    #[test]
    fn native_numeric_fields_still_deserialize() {
        let cfg: PostgresStorageConfig = toml::from_str(
            r#"connection_string = "postgresql://u:p@localhost:5432/db"
pool_size = 25
catalog_pool_size = 10"#,
        )
        .expect("native numeric fields must deserialize");
        assert_eq!(cfg.pool_size, 25);
        assert_eq!(cfg.catalog_pool_size, Some(10));
    }
}

#[cfg(test)]
mod tests {
    use super::parse_connection_string;

    #[test]
    fn parses_a_plain_tcp_connection_string() {
        let parts =
            parse_connection_string("postgresql://extenddb:secret@localhost:5432/extenddb_catalog")
                .expect("plain connection string must parse");
        assert_eq!(parts.user, "extenddb");
        assert_eq!(parts.password, "secret");
        assert_eq!(parts.host, "localhost");
        assert_eq!(parts.port, 5432);
        assert_eq!(parts.database, "extenddb_catalog");
    }

    /// Issue #223: `init --pg-host /run/postgresql` writes the host
    /// percent-encoded. The parser must decode it back to the socket path
    /// instead of handing `%2Frun%2Fpostgresql` to DNS resolution.
    #[test]
    fn decodes_a_percent_encoded_unix_socket_host() {
        let parts = parse_connection_string(
            "postgresql://extenddb:secret@%2Frun%2Fpostgresql:5432/extenddb_catalog",
        )
        .expect("socket connection string must parse");
        assert_eq!(parts.host, "/run/postgresql");
    }

    /// Round trip: whatever `init`'s encoder writes, this parser must read.
    #[test]
    fn round_trips_the_encoding_init_uses() {
        let host = "/var/run/postgresql";
        let user = "app user";
        let pass = "p@ss:w/rd%100";
        let conn = format!(
            "postgresql://{}:{}@{}:5432/extenddb_catalog",
            urlencoding::encode(user),
            urlencoding::encode(pass),
            urlencoding::encode(host),
        );
        let parts = parse_connection_string(&conn).expect("encoded connection string must parse");
        assert_eq!(parts.user, user);
        assert_eq!(parts.password, pass);
        assert_eq!(parts.host, host);
    }

    /// A hand-written config with a literal `%` not forming a valid escape
    /// must keep working: the decoder is lenient and passes malformed escapes
    /// through unchanged, matching sqlx's parser on the `serve` path (libpq is
    /// stricter, but sqlx is what the rest of the product uses), so
    /// pre-existing configs with raw `%` in a password are not broken by the
    /// decode step.
    #[test]
    fn passes_through_a_literal_percent_that_is_not_an_escape() {
        let parts = parse_connection_string("postgresql://extenddb:se%ZZcret@localhost:5432/db")
            .expect("literal % must not break parsing");
        assert_eq!(parts.password, "se%ZZcret");
    }

    /// `%20` decodes to a space in any component.
    #[test]
    fn decodes_a_percent_encoded_space() {
        let parts = parse_connection_string("postgresql://app%20user:secret@localhost:5432/db")
            .expect("encoded space must parse");
        assert_eq!(parts.user, "app user");
    }

    /// A literal `+` stays a `+`. Plus-as-space is form encoding
    /// (application/x-www-form-urlencoded), not URI percent-encoding; neither
    /// libpq nor `urlencoding::encode` treats `+` as a space in connection
    /// URIs, so a password containing `+` must survive unchanged.
    #[test]
    fn keeps_a_literal_plus_as_a_plus() {
        let parts = parse_connection_string("postgresql://extenddb:a+b@localhost:5432/db")
            .expect("literal plus must parse");
        assert_eq!(parts.password, "a+b");
    }

    #[test]
    fn missing_scheme_is_rejected() {
        assert!(parse_connection_string("mysql://u:p@h:5432/db").is_err());
    }

    /// Issue #1620: an `@` in the password, not percent-encoded, with a `:`
    /// after it. The parser used to split at the first `@` and read the end of
    /// the password as the port.
    #[test]
    fn reads_a_password_with_a_raw_at_sign_and_a_colon() {
        let parts = parse_connection_string("postgresql://u:pa@ss:Zq7word@h:5432/d")
            .expect("sqlx reads the user information up to the last @");
        assert_eq!(parts.user, "u");
        assert_eq!(parts.password, "pa@ss:Zq7word");
        assert_eq!(parts.host, "h");
        assert_eq!(parts.port, 5432);
        assert_eq!(parts.database, "d");
    }

    /// Issue #1786, `check_conflict`: the host must not hold the end of a
    /// password that has a raw `@`.
    #[test]
    fn a_raw_at_sign_in_the_password_does_not_reach_the_host() {
        let parts = parse_connection_string("postgresql://ext:Zq7@Xq@127.0.0.1:5432/cat")
            .expect("must parse");
        assert_eq!(parts.password, "Zq7@Xq");
        assert_eq!(parts.host, "127.0.0.1");
    }

    /// Issue #1786, `init`: a password given as the `password` query
    /// parameter is not part of the database name.
    #[test]
    fn a_query_password_is_not_part_of_the_database_name() {
        let parts = parse_connection_string("postgresql://ext@127.0.0.1:5432/cat?password=Zq7pw")
            .expect("must parse");
        assert_eq!(parts.database, "cat");
        assert_eq!(parts.password, "Zq7pw");
    }

    /// Every character that can end a part of a URL, once written in its
    /// percent-encoded form, belongs to the password.
    #[test]
    fn reads_percent_encoded_delimiters_in_the_password() {
        let parts = parse_connection_string("postgresql://u:a%40b%3Ac%2Fd%3Fe%23f%25g@h:5432/db")
            .expect("must parse");
        assert_eq!(parts.password, "a@b:c/d?e#f%g");
        assert_eq!(parts.host, "h");
        assert_eq!(parts.database, "db");
    }

    /// A query password is form decoded, as sqlx does: `%40` is `@`, `+` is a
    /// space.
    #[test]
    fn decodes_a_query_password_like_sqlx() {
        let parts =
            parse_connection_string("postgresql://u@h:5432/db?password=a%40b%3Ac%2Fd%3Fe+f")
                .expect("must parse");
        assert_eq!(parts.password, "a@b:c/d?e f");
        assert_eq!(parts.database, "db");
    }

    /// The query parameters replace the parts of the same name and the last
    /// one wins, as in `PgConnectOptions::parse_from_url`.
    #[test]
    fn query_parameters_replace_the_parts_and_the_last_wins() {
        let parts = parse_connection_string(
            "postgresql://u:from-userinfo@h:5432/db?host=h2&port=6543&dbname=other\
             &user=u2&password=first&password=second&sslmode=disable&unknown=x",
        )
        .expect("must parse");
        assert_eq!(parts.host, "h2");
        assert_eq!(parts.port, 6543);
        assert_eq!(parts.database, "other");
        assert_eq!(parts.user, "u2");
        assert_eq!(parts.password, "second");
    }

    /// With the user, host, port and database in the query only.
    #[test]
    fn reads_every_part_from_the_query() {
        let parts = parse_connection_string(
            "postgresql:///?host=%2Frun%2Fpostgresql&port=5433&dbname=d&user=u&password=Zq7",
        )
        .expect("must parse");
        assert_eq!(parts.host, "/run/postgresql");
        assert_eq!(parts.port, 5433);
        assert_eq!(parts.database, "d");
        assert_eq!(parts.password, "Zq7");
    }

    /// The `key=value` form: sqlx stops with `relative URL without a base`,
    /// so the parser refuses it, and the message holds none of the text.
    #[test]
    fn refuses_the_key_value_form_as_sqlx_does() {
        let conn = "host=127.0.0.1 port=5432 user=u password=Zq7key dbname=d";
        assert!(conn.parse::<sqlx::postgres::PgConnectOptions>().is_err());
        let err = parse_connection_string(conn)
            .err()
            .expect("must be refused");
        let text = format!("{err:#}");
        assert!(!text.contains("Zq7key"), "{text}");
        assert!(text.contains("must start with postgresql://"), "{text}");
    }

    /// No error quotes any part of the connection string, whichever way the
    /// string is wrong. Each string holds the marker `Zq7sec` in the password.
    #[test]
    fn no_error_quotes_any_part_of_the_password() {
        let bad = [
            // An `@` and a `:` in the password, then a bad port.
            "postgresql://u:Zq7sec@x:Zq7sec@h:notaport/d",
            "postgresql://u:Zq7sec@h:99999/d",
            // A raw `?` or `/` in the password ends the authority.
            "postgresql://u:Zq7sec?x@h:5432/d",
            "postgresql://u:Zq7sec/x@h:5432/d",
            "postgresql://u@h:5432/d?password=Zq7sec&port=notaport",
            "postgresql://u@h:5432/d?password=Zq7sec&port=99999",
            "postgresql://u:Zq7sec@h:5432",
            "postgresql://u:Zq7sec@:5432/d",
            "postgresql://u:Zq7sec@[::1/d",
            "mysql://u:Zq7sec@h:5432/d",
            "http://u:Zq7sec@h:5432/d",
            "Zq7sec@h:5432/d",
            "host=h password=Zq7sec",
            "postgresql://u:%FFZq7sec@h:5432/d",
            "postgresql://u@h:5432/%FFZq7sec",
            "postgresql://u@h:5432/d?port=%FFZq7sec",
            "postgresql://%FFZq7sec@h:5432/d",
        ];
        for conn in bad {
            if let Err(err) = parse_connection_string(conn) {
                let text = format!("{err:#}");
                assert!(!text.contains("Zq7sec"), "{conn}: {text}");
                assert!(!text.contains("Zq7"), "{conn}: {text}");
            }
        }
        // The strings that must be errors.
        for conn in [
            "postgresql://u:Zq7sec@h:99999/d",
            "postgresql://u:Zq7sec@h:5432",
            "mysql://u:Zq7sec@h:5432/d",
            "host=h password=Zq7sec",
            "postgresql://u:%FFZq7sec@h:5432/d",
            "postgresql://u@h:5432/%FFZq7sec",
            "postgresql://u@h:5432/d?port=%FFZq7sec",
            "postgresql://%FFZq7sec@h:5432/d",
            "postgresql://u@h:5432/d?password=Zq7sec&port=notaport",
        ] {
            assert!(parse_connection_string(conn).is_err(), "{conn}");
        }
    }

    /// The host, port, user and database agree with `PgConnectOptions`, for
    /// strings that sqlx and this parser both accept.
    #[test]
    fn agrees_with_sqlx_on_the_parts_it_exposes() {
        for conn in [
            "postgresql://u:pw@h:5432/d",
            "postgres://u:pa@ss:Zq7@h:5433/d",
            "postgresql://u@h:5432/d?password=Zq7pw",
            "postgresql://u:p@h:5432/d?host=h2&port=6000&dbname=e&user=v",
            "postgresql://a%40b:pw@h:5432/d%20e",
            "postgresql://u:pw@h:5432/d?sslmode=disable",
        ] {
            let ours = parse_connection_string(conn).expect("must parse");
            let theirs: sqlx::postgres::PgConnectOptions = conn.parse().expect("sqlx must parse");
            assert_eq!(ours.host, theirs.get_host(), "{conn}");
            assert_eq!(ours.port, theirs.get_port(), "{conn}");
            assert_eq!(ours.user, theirs.get_username(), "{conn}");
            assert_eq!(
                Some(ours.database.as_str()),
                theirs.get_database(),
                "{conn}"
            );
        }
    }

    /// `init` and `destroy` open their own connections from the parts, and
    /// `init` writes the string back, so a query option the parts cannot
    /// carry is refused, by name and never with a value.
    #[test]
    fn refuses_a_query_option_the_parts_cannot_carry() {
        let err = super::refuse_uncarried_options(
            "postgresql://u:Zq7pw@h:5432/d?sslmode=require&application_name=ZqVal&Zq7tail",
        )
        .expect_err("sslmode must be refused");
        let text = format!("{err:#}");
        assert!(
            text.contains("sslmode, application_name and 1 other option(s)"),
            "{text}"
        );
        assert!(!text.contains("Zq"), "{text}");
        let err = super::refuse_uncarried_options("postgresql://u@h:5432/d?options[x]=ZqVal")
            .expect_err("options[...] must be refused");
        assert!(format!("{err:#}").contains("options[...]"));
    }

    /// The five carried keys, with any values, are not refused.
    #[test]
    fn allows_the_carried_query_keys() {
        super::refuse_uncarried_options(
            "postgresql://u@h:5432/d?host=h2&port=5432&dbname=e&user=v&password=Zq7pw",
        )
        .expect("carried keys pass");
        super::refuse_uncarried_options("postgresql://u:pw@h:5432/d").expect("no query passes");
    }

    /// An empty `host`, `dbname` or `user` in the query is missing, as an empty
    /// part of the authority is.
    #[test]
    fn an_empty_query_value_counts_as_missing() {
        for conn in [
            "postgresql://u@h:5432/d?host=",
            "postgresql://u@h:5432/d?dbname=",
            "postgresql://u@h:5432/d?user=",
        ] {
            assert!(parse_connection_string(conn).is_err(), "{conn}");
        }
    }
}
