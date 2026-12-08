// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Hide the password of a PostgreSQL connection string before it is shown.
//!
//! A connection string reaches the startup banner, logs and error messages
//! in whatever form the operator wrote it: a `postgres://` or
//! `postgresql://` URL, libpq's `key=value` form, or a value that is
//! neither. The rules hide more than the parsers read rather than less:
//!
//! - In a URL, everything between the user name and the last `@` is the
//!   password, whatever characters it holds, so a password with a raw `/`,
//!   `?`, `#`, `:` or `@` is hidden whole. A `password` or `sslpassword`
//!   query parameter is hidden from its `=` to the end of the string, since
//!   an unencoded value may hold `&`.
//! - In the `key=value` form the values of `password` and `sslpassword` are
//!   hidden.
//! - A string that is neither is not shown at all, since nothing tells which
//!   part of it is secret.

/// What replaces a hidden password, and a string that cannot be read.
pub(crate) const HIDDEN: &str = "***";

/// The keys whose values are secret, in the URL query and the keyword form.
const SECRET_KEYS: [&str; 2] = ["password", "sslpassword"];

/// `s` with every password it holds replaced by [`HIDDEN`].
pub(crate) fn redact(s: &str) -> String {
    let lead = s.len() - s.trim_start().len();
    let lower = s.to_ascii_lowercase();
    for scheme in ["postgresql://", "postgres://"] {
        if lower[lead..].starts_with(scheme) {
            return redact_url(s, lead + scheme.len());
        }
    }
    if s.contains('=') {
        return redact_keywords(s);
    }
    HIDDEN.to_owned()
}

/// The keywords libpq reads in the `key=value` form. A string with any other
/// key is not that form, and is not shown.
const LIBPQ_KEYWORDS: [&str; 44] = [
    "host",
    "hostaddr",
    "port",
    "dbname",
    "user",
    "password",
    "passfile",
    "require_auth",
    "channel_binding",
    "connect_timeout",
    "client_encoding",
    "options",
    "application_name",
    "fallback_application_name",
    "keepalives",
    "keepalives_idle",
    "keepalives_interval",
    "keepalives_count",
    "tcp_user_timeout",
    "replication",
    "gssencmode",
    "sslmode",
    "sslnegotiation",
    "requiressl",
    "sslcompression",
    "sslcert",
    "sslkey",
    "sslpassword",
    "sslcertmode",
    "sslrootcert",
    "sslcrl",
    "sslcrldir",
    "sslsni",
    "requirepeer",
    "ssl_min_protocol_version",
    "ssl_max_protocol_version",
    "krbsrvname",
    "gsslib",
    "gssdelegation",
    "service",
    "target_session_attrs",
    "load_balance_hosts",
    "min_protocol_version",
    "max_protocol_version",
];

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

/// A separator in the keyword form: the bytes C `isspace` accepts.
fn is_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\n' | 0x0b | 0x0c | b'\r')
}

/// The libpq `key = value` form: keys and values separated by `=` with
/// optional spaces, values bare or in single quotes with `\` escapes.
fn redact_keywords(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < bytes.len() {
        // Copy the whitespace before a key.
        let start = i;
        while i < bytes.len() && is_space(bytes[i]) {
            i += 1;
        }
        out.push_str(&s[start..i]);
        if i >= bytes.len() {
            break;
        }
        // The key, up to `=` or whitespace.
        let key_start = i;
        while i < bytes.len() && bytes[i] != b'=' && !is_space(bytes[i]) {
            i += 1;
        }
        let key = &s[key_start..i];
        if !LIBPQ_KEYWORDS.iter().any(|k| key.eq_ignore_ascii_case(k)) {
            return HIDDEN.to_owned();
        }
        out.push_str(key);
        // Spaces, `=`, spaces.
        let sep_start = i;
        while i < bytes.len() && is_space(bytes[i]) {
            i += 1;
        }
        if i >= bytes.len() || bytes[i] != b'=' {
            // Not a `key=value` pair: hide it and the rest rather than guess.
            out.truncate(out.len() - key.len());
            out.push_str(HIDDEN);
            return out;
        }
        i += 1;
        while i < bytes.len() && is_space(bytes[i]) {
            i += 1;
        }
        out.push_str(&s[sep_start..i]);
        // The value, quoted or bare.
        let value_start = i;
        if i < bytes.len() && bytes[i] == b'\'' {
            i += 1;
            while i < bytes.len() && bytes[i] != b'\'' {
                if bytes[i] == b'\\' {
                    i += 1;
                }
                i += 1;
            }
            i = (i + 1).min(bytes.len());
        } else {
            while i < bytes.len() && !is_space(bytes[i]) {
                if bytes[i] == b'\\' {
                    i += 1;
                }
                i += 1;
            }
            i = i.min(bytes.len());
        }
        if SECRET_KEYS.iter().any(|k| key.eq_ignore_ascii_case(k)) {
            out.push_str(HIDDEN);
        } else {
            out.push_str(&s[value_start..i]);
        }
    }
    out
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
    fn a_keyword_password_is_hidden() {
        assert_eq!(
            redact("host=127.0.0.1 user=edb password=SENTINELPW"),
            "host=127.0.0.1 user=edb password=***"
        );
        assert_eq!(
            redact("host=h password = 'SEN TI\\'NEL' dbname=d"),
            "host=h password = *** dbname=d"
        );
        assert_eq!(redact("PASSWORD=SENTINEL host=h"), "PASSWORD=*** host=h");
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
    fn every_c_space_separates_keywords() {
        for sep in [" ", "\t", "\n", "\u{0b}", "\u{0c}", "\r"] {
            let shown = redact(&format!(
                "host=h{sep}password=SECRET{sep}sslpassword=SECRET2"
            ));
            assert!(!shown.contains("SECRET"), "{sep:?}: {shown}");
        }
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
    fn a_value_with_an_equals_sign_that_is_no_keyword_string_is_not_shown() {
        assert_eq!(redact("SECRET="), "***");
        assert_eq!(redact("U05UTHBsYWluOQ=="), "***");
        assert_eq!(redact("host=h SECRET=x"), "***");
        let shown = redact("host=h password SENTINEL");
        assert!(!shown.contains("SENTINEL"), "{shown}");
    }

    #[test]
    fn a_string_that_is_neither_form_is_not_shown() {
        assert_eq!(redact("SENTINEL7771441"), "***");
        assert_eq!(redact(""), "***");
        let shown = redact("host=h SENTINEL");
        assert!(!shown.contains("SENTINEL"), "{shown}");
    }
}
