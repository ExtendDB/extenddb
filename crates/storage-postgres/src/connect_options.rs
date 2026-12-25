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

/// `s` read as sqlx reads it, or the part of `s` that sqlx refused.
pub(crate) fn parse(s: &str) -> Result<PgConnectOptions, Refused> {
    s.parse::<PgConnectOptions>().map_err(|_| refused_part(s))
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
