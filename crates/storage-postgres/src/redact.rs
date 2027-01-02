// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Hide the password of a PostgreSQL connection string before it is shown.
//!
//! A connection string reaches the startup banner, logs and error messages
//! as the operator wrote it. sqlx reads it with the `url` crate, which first
//! removes every ASCII tab, line feed and carriage return and the C0
//! controls and spaces at both ends. [`redact`] makes the same removal and
//! returns that string with its secrets replaced by [`HIDDEN`]. sqlx accepts
//! a URL of any scheme, so any `scheme://` string is read as a URL:
//!
//! - The user information ends at the last `@` before the first `/`, `?` or
//!   `#` after `//` (or `\` for a special scheme such as `http`), as the
//!   `url` crate reads it, and the password runs from its first `:` to that
//!   `@`. When no `@` stands there, a `:` in that part outside an IPv6
//!   literal, or the last `:` before the first `@`, may start a password
//!   that holds a raw `/`, `?` or `#`, which the `url` crate reads as the
//!   path or the query, so everything from the earlier of the two to the
//!   last `@` is hidden.
//! - A `password` or `sslpassword` query parameter, in any case and with or
//!   without `-` and `_` (`connect_options::is_password_key`), is hidden from
//!   its `=` to the end of the string, since an unencoded value may hold `&`.
//! - A string that is not a `scheme://` URL is not shown at all: nothing
//!   tells which part of it is secret. sqlx refuses most such strings,
//!   libpq's `key=value` form included.

/// What replaces a hidden password, and a string that cannot be read.
pub(crate) const HIDDEN: &str = "***";

/// The most bytes a raw secret key holds besides `-`, `_` and their
/// percent-encoded forms: `sslpassword` with every byte percent-encoded.
const LONGEST_SECRET_KEY: usize = 3 * "sslpassword".len();

/// Whether `raw` holds at most [`LONGEST_SECRET_KEY`] bytes other than `-`,
/// `_`, `%2D` and `%5F`. It stops at the first byte over the bound, so a key
/// with many `?` in it costs a bounded scan at each of them.
fn may_be_secret_key(raw: &[u8]) -> bool {
    let mut counted = 0;
    let mut i = 0;
    while i < raw.len() {
        let encoded_separator = raw[i] == b'%'
            && raw.get(i + 1..i + 3).is_some_and(|hex| {
                hex.eq_ignore_ascii_case(b"2d") || hex.eq_ignore_ascii_case(b"5f")
            });
        if encoded_separator {
            i += 3;
            continue;
        }
        if !matches!(raw[i], b'-' | b'_') {
            counted += 1;
            if counted > LONGEST_SECRET_KEY {
                return false;
            }
        }
        i += 1;
    }
    true
}

/// The schemes for which the `url` crate also ends the authority at `\`.
const SPECIAL_SCHEMES: [&str; 6] = ["http", "https", "ws", "wss", "ftp", "file"];

/// `s` with every password it holds replaced by [`HIDDEN`].
pub(crate) fn redact(s: &str) -> String {
    // A `://` that only the removal below joins was no `://` to the parser
    // of earlier releases, which hid from the scheme's `:`.
    let split_scheme = !s.contains("://");
    let s: String = s
        .chars()
        .filter(|c| !matches!(c, '\t' | '\n' | '\r'))
        .collect();
    let s = s.trim_matches(|c: char| c <= ' ');
    let Some(colon) = s.find(':') else {
        return HIDDEN.to_owned();
    };
    let scheme = &s[..colon];
    let is_scheme = scheme.starts_with(|c: char| c.is_ascii_alphabetic())
        && scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'));
    if !is_scheme || !s[colon..].starts_with("://") {
        return HIDDEN.to_owned();
    }
    let special = SPECIAL_SCHEMES
        .iter()
        .any(|k| scheme.eq_ignore_ascii_case(k));
    redact_url(s, colon + 3, special, split_scheme)
}

/// A URL read as text from `scheme_end`, the byte after `//`, hiding every
/// byte that could belong to a secret (see the module documentation).
///
/// When the password is read up to the last `@` and a secret key starts
/// before that `@`, the two spans cannot be told apart (`u:SEC&password=X@h`
/// and `u:P?password=SE@C` are both possible), so everything from the
/// earlier of the two starts is hidden. That can hide the host as well; it
/// never shows a secret.
fn redact_url(s: &str, scheme_end: usize, special: bool, split_scheme: bool) -> String {
    // After `//` a special scheme skips any further `/` and `\`.
    let scheme_end = if special {
        s.len() - s[scheme_end..].trim_start_matches(['/', '\\']).len()
    } else {
        scheme_end
    };
    let rest = &s[scheme_end..];
    let authority_end = rest
        .find(|c: char| matches!(c, '/' | '?' | '#') || (special && c == '\\'))
        .unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let mut out = String::with_capacity(s.len());
    out.push_str(&s[..scheme_end]);
    if let Some(at) = authority.rfind('@') {
        // The user information as the `url` crate reads it. A secret key in
        // the user name hides the rest of the user information too.
        let colon = authority[..at].find(':');
        let user_end = colon.unwrap_or(at);
        match (secret_key_end(&rest[..user_end]), colon) {
            (Some(key), _) => {
                out.push_str(&rest[..key]);
                out.push('=');
                out.push_str(HIDDEN);
            }
            (None, Some(colon)) => {
                out.push_str(&rest[..colon]);
                out.push(':');
                out.push_str(HIDDEN);
            }
            (None, None) if split_scheme => out.push_str(HIDDEN),
            (None, None) => out.push_str(&rest[..at]),
        }
        out.push('@');
        out.push_str(&hide_from_secret_key(&rest[at + 1..]));
        return out;
    }
    // No user information in the authority. A `:` there, outside an IPv6
    // literal, followed by a later `@` may start a password that holds a raw
    // `/`, `?` or `#`. So may the last `:` before the first `@`, wherever it
    // stands (`postgresql:///u:SEC@h/d`); the earlier of the two is taken.
    let literal_end = match authority.strip_prefix('[') {
        Some(inner) => inner.find(']').map_or(0, |end| end + 2),
        None => 0,
    };
    let authority_colon = authority[literal_end..]
        .find(':')
        .map(|colon| literal_end + colon);
    let before_first_at = rest
        .find('@')
        .and_then(|at| rest[..at].rfind(':').or(split_scheme.then_some(0)));
    let colon = match (authority_colon, before_first_at) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    let (Some(at), Some(colon)) = (rest.rfind('@'), colon) else {
        out.push_str(&hide_from_secret_key(rest));
        return out;
    };
    let key_before_at = secret_key_end(rest).filter(|&key| key < at);
    match key_before_at {
        Some(key) if key < colon => {
            out.push_str(&rest[..key]);
            out.push('=');
            out.push_str(HIDDEN);
        }
        _ => {
            out.push_str(&rest[..colon]);
            if rest[colon..].starts_with(':') {
                out.push(':');
            }
            out.push_str(HIDDEN);
            if key_before_at.is_none() {
                out.push('@');
                out.push_str(&hide_from_secret_key(&rest[at + 1..]));
            }
        }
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
/// `password` or `sslpassword` (percent-encoding, case, `-` and `_` aside),
/// up to its `=` or the next `&`. A secret key anywhere wins over the user
/// information, since a raw `@` can stand in a query value as well as in
/// the password. Each byte is scanned once: the end of a key is the first
/// `=` or `&` after its start, so that position only moves forward, and a
/// key with more than [`LONGEST_SECRET_KEY`] bytes besides separators is not
/// decoded.
fn secret_key_end(rest: &str) -> Option<usize> {
    let bytes = rest.as_bytes();
    let mut stop = 0;
    for (i, &b) in bytes.iter().enumerate() {
        if b != b'?' && b != b'&' {
            continue;
        }
        let start = i + 1;
        if stop < start {
            stop = rest[start..]
                .find(['=', '&'])
                .map_or(rest.len(), |j| start + j);
        }
        let raw_key = &rest[start..stop];
        if !may_be_secret_key(raw_key.as_bytes()) {
            continue;
        }
        let key =
            urlencoding::decode(raw_key).map_or_else(|_| raw_key.to_owned(), |k| k.into_owned());
        if crate::connect_options::is_password_key(&key) {
            return Some(stop);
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
    fn a_fully_percent_encoded_secret_key_is_hidden() {
        // sqlx decodes the key before it matches it, so a key with every byte
        // percent-encoded is still `password` or `sslpassword`. The longest
        // such key, `sslpassword` encoded, is 33 bytes.
        assert_eq!(
            redact("postgresql://u@h/d?%70%61%73%73%77%6F%72%64=SECRET"),
            "postgresql://u@h/d?%70%61%73%73%77%6F%72%64=***"
        );
        assert_eq!(
            redact("postgresql://u@h/d?%73%73%6C%70%61%73%73%77%6F%72%64=SECRET"),
            "postgresql://u@h/d?%73%73%6C%70%61%73%73%77%6F%72%64=***"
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
            ("\n postgresql://u:SEC\tRET@h/d", "postgresql://u:***@h/d"),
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
            redact("postgresql://u@h/d?ssl_password=SEC&options=RET"),
            "postgresql://u@h/d?ssl_password=***"
        );
        assert_eq!(
            redact("postgresql://u@h/d?SSL-Pass%77ord=SEC&options=RET"),
            "postgresql://u@h/d?SSL-Pass%77ord=***"
        );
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
        // The user information ends at the `@` before the path, as sqlx
        // reads it.
        assert_eq!(
            redact("postgresql://u:PW@h/d?password=SECRET@PWQ"),
            "postgresql://u:***@h/d?password=***"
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
        assert_eq!(
            redact("postgresql://u:SECRETPW&sslpassword=x@h/d"),
            "postgresql://u:***@h/d"
        );
        assert_eq!(
            redact("postgresql://u:SEC&password=RETPW@h/d"),
            "postgresql://u:***@h/d"
        );
        // The `?` ends the authority before any `@`, so the password may
        // hold the `?`: everything from the `:` is hidden.
        assert_eq!(
            redact("postgresql://u:SEC?password=RETPW@h/d"),
            "postgresql://u:***"
        );
        // A secret key in the user name hides the rest of it.
        assert_eq!(
            redact("postgresql://u&password=SEC:RET@h/d"),
            "postgresql://u&password=***@h/d"
        );
    }

    #[test]
    fn the_c0_controls_and_spaces_at_both_ends_are_removed() {
        // The `url` crate removes them before sqlx reads the string.
        for input in [
            " postgresql://u:SECRET@h/d?sslmode=require",
            "\u{1}postgresql://u:SECRET@h/d?sslmode=require",
            "\u{0}\u{1f} postgresql://u:SECRET@h/d?sslmode=require\u{1} \u{0}",
        ] {
            assert_eq!(
                redact(input),
                "postgresql://u:***@h/d?sslmode=require",
                "{input:?}"
            );
        }
    }

    #[test]
    fn an_at_sign_in_a_query_value_leaves_the_host_shown() {
        assert_eq!(
            redact(
                "postgresql://postgres:devpass@127.0.0.1:18693/postgres?application_name=svc@node1"
            ),
            "postgresql://postgres:***@127.0.0.1:18693/postgres?application_name=svc@node1"
        );
        assert_eq!(
            redact("postgresql://edb@db.invalid:5432/extenddb?application_name=a@b"),
            "postgresql://edb@db.invalid:5432/extenddb?application_name=a@b"
        );
        assert_eq!(
            redact("postgresql://db.invalid/extenddb?application_name=a@b"),
            "postgresql://db.invalid/extenddb?application_name=a@b"
        );
        // With a `:` in an authority that has no `@`, the `:` may start a
        // password that holds a raw `/`: everything from it to the last `@`
        // is hidden.
        assert_eq!(
            redact("postgresql://db.invalid:5432/extenddb?application_name=a@b"),
            "postgresql://db.invalid:***@b"
        );
    }

    #[test]
    fn a_password_the_url_crate_reads_as_the_path_stays_hidden() {
        // The `url` crate reads `user:password@` after a third `/`, or after
        // the host, as the path, but the text is hidden all the same.
        for (input, shown) in [
            (
                "postgresql:///extenddb:SNTL7731Xq@127.0.0.1:18690/extenddb_catalog",
                "postgresql:///extenddb:***@127.0.0.1:18690/extenddb_catalog",
            ),
            ("postgresql://h/u:Z1Q@x", "postgresql://h/u:***@x"),
            ("pg://u?:Z1Q@h", "pg://u?:***@h"),
            ("postgresql:///u:Z1Q@h/d", "postgresql:///u:***@h/d"),
            // A tab or line break inside `://` hid, in earlier releases,
            // everything from the scheme's `:` to the first `@`.
            ("postgresql:/\t/edb@h/d", "postgresql://***@h/d"),
            ("http:\n///Z1Q]@x", "http:///***@x"),
            ("postgresql:/\t/h/Z1Q@x", "postgresql://***@x"),
        ] {
            assert_eq!(redact(input), shown, "{input:?}");
        }
    }

    #[test]
    fn a_url_of_any_scheme_is_redacted() {
        assert_eq!(
            redact("pg://postgres:devpass@127.0.0.1:18693/postgres"),
            "pg://postgres:***@127.0.0.1:18693/postgres"
        );
        assert_eq!(redact("mysql://u:SECRET@h/d"), "mysql://u:***@h/d");
        assert_eq!(
            redact("x+y.z-1://u:SECRET@h/d?password=SEC2"),
            "x+y.z-1://u:***@h/d?password=***"
        );
        // A special scheme ends the authority at `\` as well.
        assert_eq!(redact("http://u:SEC@h\\x@y/d"), "http://u:***@h\\x@y/d");
        assert_eq!(redact("pg://u:SEC@h\\x@y/d"), "pg://u:***@y/d");
        // The special scheme is found in any case.
        assert_eq!(redact("HTTP://u:SEC@h\\x@y/d"), "HTTP://u:***@h\\x@y/d");
    }

    #[test]
    fn a_string_that_is_no_url_is_not_shown() {
        // sqlx refuses each of these, the libpq keyword form included, or
        // reads no password from it.
        for input in [
            "SENTINEL7771441",
            "",
            "SECRET=",
            "U05UTHBsYWluOQ==",
            "host=h SECRET=x",
            "host=127.0.0.1 user=edb password=SENTINELPW",
            "host=h password=SEC\\ host=x",
            "\u{a0}postgresql://u:SECRET@h/d",
            "postgresql:/u:SECRET@h/d",
            "1pg://u:SECRET@h/d",
            "p g://u:SECRET@h/d",
        ] {
            assert_eq!(redact(input), "***", "{input:?}");
        }
    }

    /// A query key made of many `?` starts a key at each of them; each is
    /// looked at up to the bound, so the work grows with the length, not
    /// its square. With no bound, 60 000 of them take minutes in a debug
    /// build; with it, well under a second.
    #[test]
    fn a_long_key_of_question_marks_is_read_in_bounded_work() {
        let many = "?".repeat(60_000);
        let s = format!("postgresql://u@h/d?x{many}=1&password=SEC&RET");
        let started = std::time::Instant::now();
        let shown = redact(&s);
        let took = started.elapsed();
        assert!(
            shown.ends_with("&password=***"),
            "{}",
            &shown[shown.len() - 40..]
        );
        assert!(took < std::time::Duration::from_secs(10), "{took:?}");
    }

    /// The bound leaves out `-`, `_` and their percent-encoded forms, so a
    /// password key with many of them is still hidden.
    #[test]
    fn a_password_key_with_many_separators_is_hidden() {
        let dashes = "-".repeat(500);
        let encoded = "%2D%5f".repeat(100);
        for key in [
            format!("ssl{dashes}password"),
            format!("Pass{encoded}word"),
            format!("_{dashes}PASSWORD_"),
        ] {
            let shown = redact(&format!("postgresql://u@h/d?{key}=SEC&options=RET"));
            assert_eq!(shown, format!("postgresql://u@h/d?{key}=***"));
        }
    }
}

#[cfg(test)]
#[path = "redact_sqlx_tests.rs"]
mod sqlx_tests;
