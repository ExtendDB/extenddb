// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Hide the password of a PostgreSQL connection string before it is shown.
//!
//! A connection string reaches the startup banner, logs and error messages
//! as the operator wrote it. sqlx reads it with the `url` crate, which first
//! removes every ASCII tab, line feed and carriage return and the leading C0
//! controls and spaces, so the rules read the string after the same removal,
//! and it is shown that way. They hide more than sqlx reads rather than less:
//!
//! - In a `postgres://` or `postgresql://` URL, everything between the user
//!   name and the last `@` is the password, whatever characters it holds, so
//!   a password with a raw `/`, `?`, `#`, `:` or `@` is hidden whole. A
//!   `password` or `sslpassword` query parameter is hidden from its `=` to
//!   the end of the string, since an unencoded value may hold `&`.
//! - Any other string is not shown at all. sqlx refuses it, libpq's
//!   `key=value` form included, and nothing tells which part of it is secret.

/// What replaces a hidden password, and a string that cannot be read.
pub(crate) const HIDDEN: &str = "***";

/// The query keys whose values are secret.
const SECRET_KEYS: [&str; 2] = ["password", "sslpassword"];

/// `s` with every password it holds replaced by [`HIDDEN`].
pub(crate) fn redact(s: &str) -> String {
    let s: String = s
        .chars()
        .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
        .collect();
    let lead = s.len() - s.trim_start_matches(|c: char| c <= ' ').len();
    let lower = s[lead..].to_ascii_lowercase();
    for scheme in ["postgresql://", "postgres://"] {
        if lower.starts_with(scheme) {
            return redact_url(&s, lead + scheme.len());
        }
    }
    HIDDEN.to_owned()
}

/// A URL read as text, hiding every byte that could belong to a secret:
///
/// - the password: from the first `:` before the last `@` to that `@`, the
///   widest span the user information can have;
/// - a secret query key's value: from its `=` to the end, since the value
///   may hold `&`.
///
/// When a secret key starts before the last `@`, the two spans cannot be told
/// apart (`u:SEC&password=X@h` and `u:P@h?password=SE@C` are both possible),
/// so everything from the earlier of the two starts is hidden. That can hide
/// the host as well; it never shows a secret.
fn redact_url(s: &str, scheme_end: usize) -> String {
    let rest = &s[scheme_end..];
    let at = rest.rfind('@');
    let colon = at.and_then(|at| rest[..at].find(':'));
    let key = secret_key_end(rest);
    let mut out = String::with_capacity(s.len());
    out.push_str(&s[..scheme_end]);
    match (at, colon, key) {
        (Some(at), _, Some(key)) if key < at => {
            let start = colon.map_or(key, |colon| colon.min(key));
            out.push_str(&rest[..start]);
            out.push_str(if start == key { "=" } else { ":" });
            out.push_str(HIDDEN);
        }
        (Some(at), Some(colon), _) => {
            out.push_str(&rest[..colon]);
            out.push(':');
            out.push_str(HIDDEN);
            out.push('@');
            out.push_str(&hide_from_secret_key(&rest[at + 1..]));
        }
        _ => out.push_str(&hide_from_secret_key(rest)),
    }
    out
}

/// `text` with the value of its first secret query key, and everything
/// after it, replaced by [`HIDDEN`].
fn hide_from_secret_key(text: &str) -> String {
    match secret_key_end(text) {
        Some(end) => format!("{}={HIDDEN}", &text[..end]),
        None => text.to_owned(),
    }
}

/// The end of the first secret query key in `rest`: a `?` or `&` followed by
/// `password` or `sslpassword` (percent-encoding and case aside), up to its
/// `=` or the next `&`. A secret key anywhere wins over the user
/// information, since a raw `@` can stand in a query value as well as in
/// the password.
fn secret_key_end(rest: &str) -> Option<usize> {
    let bytes = rest.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if b != b'?' && b != b'&' {
            continue;
        }
        let start = i + 1;
        let end = rest[start..]
            .find(['=', '&'])
            .map_or(rest.len(), |j| start + j);
        let raw_key = &rest[start..end];
        let key =
            urlencoding::decode(raw_key).map_or_else(|_| raw_key.to_owned(), |k| k.into_owned());
        if SECRET_KEYS.iter().any(|k| key.eq_ignore_ascii_case(k)) {
            return Some(end);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::redact;

    #[test]
    fn a_url_password_is_hidden_whole() {
        assert_eq!(
            redact("postgresql://edb:SENTINEL@127.0.0.1:5432/extenddb"),
            "postgresql://edb:***@127.0.0.1:5432/extenddb"
        );
        let shown = redact("postgresql://u:pa@ss:SENTINEL@h:5432/d");
        assert!(!shown.contains("SENTINEL"), "{shown}");
        assert!(!shown.contains("pa"), "{shown}");
        assert_eq!(shown, "postgresql://u:***@h:5432/d");
    }

    #[test]
    fn a_url_without_a_password_is_unchanged() {
        assert_eq!(
            redact("postgresql://edb@127.0.0.1:5432/extenddb"),
            "postgresql://edb@127.0.0.1:5432/extenddb"
        );
    }

    #[test]
    fn a_password_query_parameter_is_hidden() {
        // The value may hold `&`, so everything after the key is hidden.
        assert_eq!(
            redact("postgresql://h/d?user=edb&password=SENTINEL&sslmode=require"),
            "postgresql://h/d?user=edb&password=***"
        );
    }

    #[test]
    fn a_query_password_after_a_url_password_is_hidden() {
        assert_eq!(
            redact("postgresql://u:PW@h/d?sslmode=require&password=SECRET"),
            "postgresql://u:***@h/d?sslmode=require&password=***"
        );
    }

    #[test]
    fn a_secret_key_split_by_a_tab_or_line_break_is_hidden() {
        // sqlx drops every tab, LF and CR before it reads the key.
        for (input, shown) in [
            (
                "postgresql://u@h/d?pass\tword=SECRET",
                "postgresql://u@h/d?password=***",
            ),
            (
                "postgresql://u@h/d?pass\nword=SECRET",
                "postgresql://u@h/d?password=***",
            ),
            (
                "postgresql://u@h/d?password\r=SECRET",
                "postgresql://u@h/d?password=***",
            ),
            (
                "postgresql://u@h/d?sslmode=require&\tpassword=SECRET",
                "postgresql://u@h/d?sslmode=require&password=***",
            ),
            (
                "postgresql://u@h/d?ssl\r\npass\tword=SECRET",
                "postgresql://u@h/d?sslpassword=***",
            ),
            ("post\tgresql://u:SECRET@h/d", "postgresql://u:***@h/d"),
            ("\n postgresql://u:SEC\tRET@h/d", " postgresql://u:***@h/d"),
        ] {
            assert_eq!(redact(input), shown, "{input:?}");
        }
    }

    #[test]
    fn a_url_that_no_url_parser_accepts_is_still_redacted() {
        // A raw `/` in the password, multiple hosts, an out of range port.
        assert_eq!(
            redact("postgresql://u:SEC/RETPW@h/d?sslmode=disable"),
            "postgresql://u:***@h/d?sslmode=disable"
        );
        assert_eq!(
            redact("postgresql://u:5432/SECRETPW@h/d"),
            "postgresql://u:***@h/d"
        );
        assert_eq!(
            redact("postgresql://u:a?b#cSECRET@h/d"),
            "postgresql://u:***@h/d"
        );
        assert_eq!(
            redact("postgresql://u:SECRET@h1:5432,h2:5432/d?sslmode=require"),
            "postgresql://u:***@h1:5432,h2:5432/d?sslmode=require"
        );
        assert_eq!(
            redact("POSTGRES://u:SECRET@h:99999/d"),
            "POSTGRES://u:***@h:99999/d"
        );
    }

    #[test]
    fn a_url_without_a_host_hides_its_password_parameter() {
        assert_eq!(
            redact("postgres:///d?host=/tmp&password=SECRET"),
            "postgres:///d?host=/tmp&password=***"
        );
        assert_eq!(
            redact("postgres://?host=h&Password=SEC&RET&x=1"),
            "postgres://?host=h&Password=***"
        );
        assert_eq!(redact("postgres:///d"), "postgres:///d");
        assert_eq!(
            redact("postgresql://u@h/d?sslpassword=SECRET&sslmode=require"),
            "postgresql://u@h/d?sslpassword=***"
        );
        assert_eq!(
            redact("postgresql://u@h/d?pass%77ord=SECRET"),
            "postgresql://u@h/d?pass%77ord=***"
        );
    }

    #[test]
    fn a_raw_at_sign_in_a_password_parameter_is_hidden() {
        assert_eq!(
            redact("postgresql://h/d?password=SECRET@PWQ"),
            "postgresql://h/d?password=***"
        );
        assert_eq!(
            redact("postgresql://u@h/d?password=SECRET@PWQ"),
            "postgresql://u@h/d?password=***"
        );
        assert_eq!(
            redact("postgres:///d?host=/tmp&password=SECRET@PWQ"),
            "postgres:///d?host=/tmp&password=***"
        );
        // The secret key starts before the last `@`, so everything from the
        // first `:` before that `@` is hidden, the host with it.
        assert_eq!(
            redact("postgresql://u:PW@h/d?password=SECRET@PWQ"),
            "postgresql://u:***"
        );
        assert_eq!(
            redact("postgresql://h/d?password=SECRET:PW@Q"),
            "postgresql://h/d?password=***"
        );
        assert_eq!(
            redact("postgres:///d?host=/tmp&sslpassword=SECRET:PW@Q"),
            "postgres:///d?host=/tmp&sslpassword=***"
        );
    }

    #[test]
    fn a_secret_key_inside_the_password_stays_hidden() {
        // A secret key before the last `@` hides everything from the `:`.
        assert_eq!(
            redact("postgresql://u:SECRETPW&sslpassword=x@h/d"),
            "postgresql://u:***"
        );
        assert_eq!(
            redact("postgresql://u:SEC&password=RETPW@h/d"),
            "postgresql://u:***"
        );
        assert_eq!(
            redact("postgresql://u:SEC?password=RETPW@h/d"),
            "postgresql://u:***"
        );
    }

    #[test]
    fn a_url_after_leading_spaces_is_redacted() {
        assert_eq!(
            redact(" postgresql://u:SECRET@h/d?sslmode=require"),
            " postgresql://u:***@h/d?sslmode=require"
        );
    }

    #[test]
    fn a_string_that_is_no_url_is_not_shown() {
        // sqlx refuses each of these, the libpq keyword form included.
        for input in [
            "SENTINEL7771441",
            "",
            "SECRET=",
            "U05UTHBsYWluOQ==",
            "host=h SECRET=x",
            "host=127.0.0.1 user=edb password=SENTINELPW",
            "host=h password=SEC\\ host=x",
            "\u{a0}postgresql://u:SECRET@h/d",
        ] {
            assert_eq!(redact(input), "***", "{input:?}");
        }
        // Nor is a URL of another scheme.
        assert_eq!(redact("mysql://u:SECRET@h/d"), "***");
    }
}

#[cfg(test)]
#[path = "redact_sqlx_tests.rs"]
mod sqlx_tests;
