// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The warning for query parameters of a connection string that the driver
//! does not read.
//!
//! The driver logs such a parameter with its value, and the binary drops
//! that line (the value can be a secret: an `sslpassword`, a `Password`, or
//! the part of a query password after a raw `&`, which the driver reads as
//! the next key). This module gives the warning back without any value. A
//! key is named only when it is a parameter name from [`KNOWN_PARAMETERS`]
//! written in any case and with or without `-` and `_`, such as `ssl_mode`
//! or `SSLMode`, and it has a non-empty value. Any other key is only
//! counted, because after a raw `&` the key itself is part of the password,
//! and such a part has no `=` unless the password holds one.

use std::collections::BTreeSet;
use std::sync::Mutex;

/// The keys the driver reads, as it matches them (case-sensitive). Every
/// key that starts with `options[` is read too.
const READ_BY_DRIVER: [&str; 18] = [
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
    "host",
    "hostaddr",
    "port",
    "dbname",
    "user",
    "password",
    "application_name",
    "options",
];

/// Parameter names that a warning may show, in the form compared: lower
/// case, without `-` and `_`. They are the libpq connection parameter names
/// and the driver's own names. A key matches when it is one of them once
/// lowered and stripped of `-` and `_`.
const KNOWN_PARAMETERS: [&str; 47] = [
    "host",
    "hostaddr",
    "port",
    "dbname",
    "user",
    "password",
    "passfile",
    "requireauth",
    "channelbinding",
    "connecttimeout",
    "clientencoding",
    "options",
    "applicationname",
    "fallbackapplicationname",
    "keepalives",
    "keepalivesidle",
    "keepalivesinterval",
    "keepalivescount",
    "tcpusertimeout",
    "replication",
    "gssencmode",
    "sslmode",
    "requiressl",
    "sslnegotiation",
    "sslcompression",
    "sslcert",
    "sslkey",
    "sslkeylogfile",
    "sslpassword",
    "sslcertmode",
    "sslrootcert",
    "sslcrl",
    "sslcrldir",
    "sslsni",
    "sslca",
    "requirepeer",
    "sslminprotocolversion",
    "sslmaxprotocolversion",
    "minprotocolversion",
    "maxprotocolversion",
    "krbsrvname",
    "gsslib",
    "gssdelegation",
    "service",
    "targetsessionattrs",
    "loadbalancehosts",
    "statementcachecapacity",
];

/// The warning for the query parameters of `conn` that the driver does not
/// read, or `None` when it reads every one (or `conn` is not a URL). It
/// names the keys that match [`KNOWN_PARAMETERS`] and have a non-empty
/// value, and counts the others. It never holds a value. `what` names the
/// string, such as `PostgreSQL connection string`.
pub(crate) fn unread_parameters_warning(conn: &str, what: &str) -> Option<String> {
    let url = url::Url::parse(conn.trim()).ok()?;
    let mut named: Vec<String> = Vec::new();
    let mut other = 0usize;
    for (key, value) in url.query_pairs() {
        if READ_BY_DRIVER.contains(&&*key) || key.starts_with("options[") {
            continue;
        }
        let folded: String = key
            .chars()
            .filter(|c| *c != '-' && *c != '_')
            .map(|c| c.to_ascii_lowercase())
            .collect();
        if !value.is_empty() && KNOWN_PARAMETERS.contains(&folded.as_str()) {
            if !named.iter().any(|k| *k == *key) {
                named.push(key.into_owned());
            }
        } else {
            other += 1;
        }
    }
    let mut keys = named.join(", ");
    match (keys.is_empty(), other) {
        (true, 0) => return None,
        (_, 0) => {}
        (empty, n) => {
            if !empty {
                keys.push_str(" and ");
            }
            keys.push_str(&format!("{n} other parameter(s)"));
        }
    }
    Some(format!(
        "The {what} has query parameters the driver does not read, so they have no \
         effect: {keys}. Check their spelling, for example sslmode."
    ))
}

/// [`unread_parameters_warning`] as the warning `serve` prints in its
/// banner and logs once its subscriber is set, since it loads its
/// configuration before that.
pub(crate) fn startup_warning(conn: &str) -> Option<extenddb_storage::config::StartupWarning> {
    unread_parameters_warning(conn, CONFIGURED).map(|message| {
        extenddb_storage::config::StartupWarning {
            title: "Query parameters of the PostgreSQL connection string are ignored".to_owned(),
            details: vec![message],
        }
    })
}

/// The name of the connection string of the configuration.
pub(crate) const CONFIGURED: &str = "PostgreSQL connection string";

/// The name of the data database connection string the catalog holds.
pub(crate) const STORED_DATA: &str = "data database connection string the catalog holds";

/// Log [`unread_parameters_warning`] for `conn` at WARN, once per process
/// for each distinct message. With no subscriber set yet the message is
/// not counted as logged, so a later call logs it.
pub(crate) fn warn_once(conn: &str, what: &str) {
    static SEEN: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());
    let Some(message) = unread_parameters_warning(conn, what) else {
        return;
    };
    if tracing::dispatcher::get_default(|d| d.is::<tracing::subscriber::NoSubscriber>()) {
        return;
    }
    let first = SEEN
        .lock()
        .map(|mut seen| seen.insert(message.clone()))
        .unwrap_or(true);
    if first {
        tracing::warn!("{message}");
    }
}

#[cfg(test)]
mod tests {
    use super::{CONFIGURED, unread_parameters_warning};

    fn warning(conn: &str) -> Option<String> {
        unread_parameters_warning(conn, CONFIGURED)
    }

    /// Records the target of each event it is given.
    struct Targets(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

    impl tracing::Subscriber for Targets {
        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            let target = event.metadata().target().to_owned();
            self.0.lock().unwrap().push(target);
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// The warning is logged under the target that
    /// `extenddb_server::log_filter::UNREAD_PARAMETER_TARGET` names, so the
    /// commands write it to stderr.
    #[test]
    fn the_warning_is_logged_under_the_target_the_stderr_writer_matches() {
        let targets = std::sync::Arc::default();
        let subscriber = Targets(std::sync::Arc::clone(&targets));
        tracing::subscriber::with_default(subscriber, || {
            super::warn_once("postgresql://u@h/d?connect_timeout=5", "target test string");
        });
        assert_eq!(
            *targets.lock().unwrap(),
            ["extenddb_storage_postgres::unread_parameters"]
        );
    }

    #[test]
    fn a_misspelled_known_parameter_is_named() {
        for key in [
            "ssl_mode",
            "SSLMode",
            "ssl-Mode",
            "connect_timeout",
            "sslpassword",
        ] {
            let w = warning(&format!("postgresql://u@h/d?{key}=Zq7value"))
                .unwrap_or_else(|| panic!("{key}: no warning"));
            assert!(w.contains(&format!(": {key}.")), "{key}: {w}");
            assert!(!w.contains("Zq7value"), "{key}: {w}");
        }
    }

    /// A key after a raw `&` in a query password is part of the password:
    /// it is counted, never shown.
    #[test]
    fn an_unknown_key_is_only_counted() {
        let w = warning("postgresql://u@h/d?password=SE&Zq7secret&ssl_mode=require&Zq7more=x")
            .expect("a warning");
        assert!(!w.contains("Zq7"), "{w}");
        assert!(w.contains(": ssl_mode and 2 other parameter(s)."), "{w}");
        let w = warning("postgresql://u@h/d?password=SE&Zq7secret").expect("a warning");
        assert!(w.contains(": 1 other parameter(s)."), "{w}");
    }

    /// A part of a password after a raw `&` has no `=`, so it has no value:
    /// it is counted even when it folds to a known name. A known name with
    /// an empty value is counted too.
    #[test]
    fn a_known_name_without_a_value_is_only_counted() {
        let w = warning("postgresql://u@h/d?password=Zq7pw&SSL_Mode&HOST_X").expect("a warning");
        assert!(w.contains(": 2 other parameter(s)."), "{w}");
        assert!(!w.contains("SSL_Mode"), "{w}");
        let w = warning("postgresql://u@h/d?Host&ssl_mode=&connect_timeout=5").expect("a warning");
        assert!(
            w.contains(": connect_timeout and 2 other parameter(s)."),
            "{w}"
        );
    }

    /// The warning names the string it is about.
    #[test]
    fn the_warning_names_the_string() {
        let conn = "postgresql://u@h/d?ssl_mode=require";
        assert!(
            warning(conn)
                .unwrap()
                .starts_with("The PostgreSQL connection string has ")
        );
        let stored = super::unread_parameters_warning(conn, super::STORED_DATA).unwrap();
        assert!(
            stored.starts_with("The data database connection string the catalog holds has "),
            "{stored}"
        );
    }

    #[test]
    fn keys_the_driver_reads_give_no_warning() {
        for conn in [
            "postgresql://u:p@h:5432/d",
            "postgresql://u@h/d?sslmode=require&password=p&application_name=a&options[x]=y",
            "postgresql://u@h/d?ssl-mode=require&ssl-ca=/c&statement-cache-capacity=1",
            "host=h user=u",
        ] {
            assert_eq!(warning(conn), None, "{conn}");
        }
    }

    /// The driver matches keys case-sensitively, so `Password` is unread.
    #[test]
    fn a_read_key_in_another_case_is_named() {
        let w = warning("postgresql://u@h/d?Password=Zq7pw").expect("a warning");
        assert!(w.contains(": Password."), "{w}");
        assert!(!w.contains("Zq7pw"), "{w}");
    }
}
