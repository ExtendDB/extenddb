// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Read a PostgreSQL connection string with an error that quotes none of it.
//!
//! sqlx names the refused value when its `sslmode` parameter is not one it
//! knows (`unknown value "..." for ssl_mode`). A password that holds a raw
//! `&` is split by the query parser, so the part after the `&` can be that
//! value. [`parse`] reads the string with sqlx and, when sqlx refuses it,
//! answers with [`Refused`], which names the part of the string that sqlx
//! refused and never its text.
//!
//! sqlx also accepts a split password when the part after the `&` reads as
//! `user`, `dbname`, `options` or `options[...]`. The server then quotes
//! that part in its error (`password authentication failed for user "..."`),
//! and ExtendDB prints a database name it read. So [`parse`] refuses a string
//! whose query gives one of those keys after a password key, which is the
//! only place a split password can put it. A password key is `password` or
//! `sslpassword` in any case and with or without `-` and `_`, as the
//! warning for unread parameters folds keys, so a password that sqlx does
//! not read (`Password`, `ssl_password`) counts too.

use std::fmt;
use std::net::IpAddr;

use sqlx::postgres::{PgConnectOptions, PgSslMode};

/// The part of a connection string that sqlx refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Refused {
    /// The `url` crate cannot read the string; its error holds no text of
    /// the input.
    NotAUrl(url::ParseError),
    /// A part of the authority or the path is not UTF-8 once decoded.
    NotUtf8(&'static str),
    /// A query parameter with a value sqlx does not accept, by its key.
    Parameter(&'static str),
    /// A key that the server or ExtendDB quotes the value of, after a
    /// password key (see [`after_password`]).
    AfterPassword(&'static str),
    /// sqlx refused the string for a reason not listed above.
    Other,
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotAUrl(e) => write!(f, "it is not a URL ({e})"),
            Self::NotUtf8(part) => write!(f, "the {part} decodes to invalid UTF-8"),
            Self::Parameter(key @ ("sslmode" | "ssl-mode")) => write!(
                f,
                "the value of the {key} parameter is not one of disable, allow, prefer, \
                 require, verify-ca or verify-full"
            ),
            Self::Parameter(key @ "hostaddr") => {
                write!(f, "the value of the {key} parameter is not an IP address")
            }
            Self::Parameter(key @ "port") => {
                write!(
                    f,
                    "the value of the {key} parameter is not a number from 0 to 65535"
                )
            }
            Self::Parameter(key) => write!(
                f,
                "the value of the {key} parameter is not a whole number from 0 to {}",
                usize::MAX
            ),
            Self::AfterPassword(key) => {
                let place = match *key {
                    "user" => " or as the user name of the URL",
                    "dbname" => " or as the path of the URL",
                    _ => "",
                };
                write!(
                    f,
                    "the {key} parameter comes after the password parameter, where it can be \
                     the end of a password that holds a raw &; give it before the password \
                     parameter{place}, and write each & in a password as %26"
                )
            }
            Self::Other => f.write_str("the PostgreSQL driver cannot read it"),
        }
    }
}

impl std::error::Error for Refused {}

/// The message for a connection string that sqlx refuses to read, for a
/// caller with no message of its own.
pub(crate) fn not_a_url(refused: Refused) -> String {
    format!("the connection string cannot be read: {refused}")
}

/// `s` read as sqlx reads it, or the part of `s` that sqlx refused, or the
/// key that [`after_password`] finds.
pub(crate) fn parse(s: &str) -> Result<PgConnectOptions, Refused> {
    let options = s.parse::<PgConnectOptions>().map_err(|_| refused_part(s))?;
    match url::Url::parse(s).ok().as_ref().and_then(after_password) {
        Some(key) => Err(Refused::AfterPassword(key)),
        None => Ok(options),
    }
}

/// Whether a query key names a password: `password` or `sslpassword` once
/// lowered and stripped of `-` and `_`. `redact` hides the same keys.
pub(crate) fn is_password_key(key: &str) -> bool {
    let folded: String = key
        .chars()
        .filter(|c| !matches!(c, '-' | '_'))
        .flat_map(char::to_lowercase)
        .collect();
    matches!(folded.as_str(), "password" | "sslpassword")
}

/// The query keys of `url` (percent-decoded) after its first password key.
fn keys_after_password(url: &url::Url) -> impl Iterator<Item = String> + '_ {
    url.query_pairs()
        .map(|(key, _)| key.into_owned())
        .skip_while(|key| !is_password_key(key))
        .skip(1)
}

/// The first query key of `url` after a password key that sqlx reads into a
/// user name, database name or server option, as a fixed word. A password
/// with a raw `&` ends at that `&`, and the rest becomes the next key and
/// value; the server quotes a user name, database name or option it
/// refuses. These keys are matched as sqlx matches them: percent-decoded,
/// case-sensitive, and `options[...]` only with its closing `]`.
pub(crate) fn after_password(url: &url::Url) -> Option<&'static str> {
    keys_after_password(url).find_map(|key| match key.as_str() {
        "user" => Some("user"),
        "dbname" => Some("dbname"),
        "options" => Some("options"),
        k if k.starts_with("options[") && k.ends_with(']') => Some("options[...]"),
        _ => None,
    })
}

/// Which of the host and port `s` gives in a query parameter after a
/// password key. Such a value can be the end of a password, so a message
/// that would show the host or port read from `s` names it without its
/// value. The last `host` and `port` win, so one after the password key is
/// the one read.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct AfterPassword {
    pub(crate) host: bool,
    pub(crate) port: bool,
}

/// [`AfterPassword`] for `s`; neither for a string that is not a URL.
pub(crate) fn endpoint_after_password(s: &str) -> AfterPassword {
    let mut found = AfterPassword::default();
    if let Ok(url) = url::Url::parse(s) {
        for key in keys_after_password(&url) {
            found.host |= key == "host";
            found.port |= key == "port";
        }
    }
    found
}

/// The first part of `s` that sqlx refuses, found by making sqlx's checks
/// in sqlx's order (`PgConnectOptions::parse_from_url`). Every name it
/// answers with is a fixed word, never text of `s`.
fn refused_part(s: &str) -> Refused {
    let url = match url::Url::parse(s) {
        Ok(url) => url,
        Err(e) => return Refused::NotAUrl(e),
    };
    let not_utf8 = |part: &str| urlencoding::decode(part).is_err();
    if url
        .host_str()
        .is_some_and(|h| h.starts_with("%2F") || h.starts_with("%2f") || h.starts_with('/'))
        && url.host_str().is_some_and(not_utf8)
    {
        return Refused::NotUtf8("host");
    }
    if not_utf8(url.username()) {
        return Refused::NotUtf8("user name");
    }
    if url.password().is_some_and(not_utf8) {
        return Refused::NotUtf8("password");
    }
    if not_utf8(url.path().trim_start_matches('/')) {
        return Refused::NotUtf8("database name");
    }
    for (key, value) in url.query_pairs() {
        let refused = match &*key {
            "sslmode" => value.parse::<PgSslMode>().err().map(|_| "sslmode"),
            "ssl-mode" => value.parse::<PgSslMode>().err().map(|_| "ssl-mode"),
            "statement-cache-capacity" => value
                .parse::<usize>()
                .err()
                .map(|_| "statement-cache-capacity"),
            "hostaddr" => value.parse::<IpAddr>().err().map(|_| "hostaddr"),
            "port" => value.parse::<u16>().err().map(|_| "port"),
            _ => None,
        };
        if let Some(key) = refused {
            return Refused::Parameter(key);
        }
    }
    Refused::Other
}

#[cfg(test)]
#[path = "connect_options_tests.rs"]
mod tests;
