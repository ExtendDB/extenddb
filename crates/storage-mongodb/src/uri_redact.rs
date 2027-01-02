// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Hide the secrets of a `MongoDB` connection string before it is shown.
//!
//! `verify`, `catalog-check`, `migrate` and `serve` print the connection
//! string, and the driver's error for a string it cannot read can quote part
//! of it. [`redact`] returns the string with its password and every option
//! value that may hold a secret replaced by [`HIDDEN`];
//! [`hide_secrets_in`] removes the same values from an error message.
//!
//! The driver reads the string as `scheme://[userinfo@]hosts[/db][?options]`:
//! the options start at the first `?`, the user information ends at the last
//! `@` before it, and the options are `key=value` pairs split at `&`, read
//! with the key in any case and the value percent-decoded.
//!
//! - The password runs from the first `:` of the user information to its end.
//! - An option in [`SHOWN_OPTIONS`] is shown as written. The first option
//!   in [`SECRET_OPTIONS`] is hidden from its `=`, and the first other pair
//!   (a key the driver does not know, which may be a token pasted without
//!   its key, or a pair with no `=`) is hidden whole. Either hides the rest
//!   of the string, since an unencoded value may hold `&`.
//! - When the text after the first `?` holds an `@`, which may stand in a
//!   password that holds an unencoded `?` or `@` or in an option value,
//!   nothing tells where the hosts start, and everything after the user
//!   name is hidden: `user:***@***`, or `***@***` when no user name stands
//!   before a `:`.

use extenddb_storage::error::StorageError;

/// What replaces a hidden password or option value.
pub(crate) const HIDDEN: &str = "***";

/// The options, by lowercase key, whose values hold no secret.
const SHOWN_OPTIONS: [&str; 42] = [
    "appname",
    "authmechanism",
    "authsource",
    "compressors",
    "connecttimeoutms",
    "directconnection",
    "enableoverloadretargeting",
    "heartbeatfrequencyms",
    "journal",
    "loadbalanced",
    "localthresholdms",
    "maxadaptiveretries",
    "maxconnecting",
    "maxidletimems",
    "maxpoolsize",
    "maxstalenessseconds",
    "minpoolsize",
    "proxyhost",
    "proxyport",
    "readconcernlevel",
    "readpreference",
    "readpreferencetags",
    "replicaset",
    "retryreads",
    "retrywrites",
    "servermonitoringmode",
    "serverselectiontimeoutms",
    "sockettimeoutms",
    "srvmaxhosts",
    "srvservicename",
    "ssl",
    "tls",
    "tlsallowinvalidcertificates",
    "tlsallowinvalidhostnames",
    "tlscafile",
    "tlscertificatekeyfile",
    "tlsinsecure",
    "uuidrepresentation",
    "w",
    "waitqueuetimeoutms",
    "wtimeoutms",
    "zlibcompressionlevel",
];

/// The options, by lowercase key, whose values may hold a secret: an AWS
/// session token in `authMechanismProperties`, a key file password, the
/// proxy's credentials.
const SECRET_OPTIONS: [&str; 4] = [
    "authmechanismproperties",
    "proxypassword",
    "proxyusername",
    "tlscertificatekeyfilepassword",
];

/// The `authMechanismProperties` keys the driver names, which its messages
/// quote as names, not as values.
const PROPERTY_NAMES: [&str; 10] = [
    "ALLOWED_HOSTS",
    "AWS_SESSION_TOKEN",
    "CANONICALIZE_HOST_NAME",
    "ENVIRONMENT",
    "OIDC_CALLBACK",
    "OIDC_HUMAN_CALLBACK",
    "SERVICE_HOST",
    "SERVICE_NAME",
    "SERVICE_REALM",
    "TOKEN_RESOURCE",
];

/// A hidden value shorter than this is not replaced inside a message, where
/// it may also stand inside the driver's own words.
const SHORTEST_REPLACED: usize = 4;

/// What [`hide_secrets_in`] returns for a message that quotes a hidden value
/// it cannot replace in place.
pub(crate) const MESSAGE_NOT_SHOWN: &str = "the MongoDB driver cannot read the connection \
     string; its message is not shown because it may quote the password or a hidden option \
     value";

/// The parts of a connection string, as the driver splits it.
struct Parts<'a> {
    /// `scheme://`, or empty when the string has no scheme.
    scheme: &'a str,
    /// The user name, `None` when there is no user information.
    user: Option<&'a str>,
    /// The password, `None` when the user information has no `:`.
    password: Option<&'a str>,
    /// The hosts and the database, after any user information.
    hosts: &'a str,
    /// The options after the first `?`, `None` when there is no `?`.
    query: Option<&'a str>,
    /// The user information read to the last `@` of the string, when the
    /// text before the first `?` holds no `@` and the text after it holds
    /// one: a password with an unencoded `?`. The driver reads the text
    /// before that `?` as hosts and the text after it as options.
    stray: Option<&'a str>,
}

fn split(s: &str) -> Option<Parts<'_>> {
    // The scheme starts the string: a letter, then letters, digits, `+`,
    // `-` or `.`, as the driver's `mongodb` and `mongodb+srv` are.
    let scheme = &s[..s.find("://")?];
    let mut chars = scheme.chars();
    if !chars.next().is_some_and(|c| c.is_ascii_alphabetic())
        || !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.'))
    {
        return None;
    }
    let scheme_end = scheme.len() + 3;
    let rest = &s[scheme_end..];
    let (pre, query) = match rest.split_once('?') {
        Some((pre, query)) => (pre, Some(query)),
        None => (rest, None),
    };
    // An `@` after the `?` with none before it may end a password that
    // holds the `?`: the user information is then read to the last `@`.
    // A shown option value with an `@` is hidden by this as well.
    let stray = match (pre.contains('@'), query) {
        (false, Some(query)) if query.contains('@') => rest.rfind('@').map(|at| &rest[..at]),
        _ => None,
    };
    let (pre, query) = match stray {
        Some(userinfo) => {
            let after = &rest[userinfo.len()..];
            match after.split_once('?') {
                Some((pre, query)) => (pre, Some(query)),
                None => (after, None),
            }
        }
        None => (pre, query),
    };
    let (user, password, hosts) = match stray {
        // The user name ends at the first `:`, when that `:` stands before
        // any `/` or `?`; otherwise the user information is hidden whole.
        Some(userinfo) => match userinfo.split_once(':') {
            Some((user, password)) if !user.contains(['/', '?']) => {
                (Some(user), Some(password), pre)
            }
            _ => (Some(""), Some(userinfo), pre),
        },
        None => match pre.rfind('@') {
            Some(at) => {
                let userinfo = &pre[..at];
                let (user, password) = match userinfo.split_once(':') {
                    Some((user, password)) => (user, Some(password)),
                    None => (userinfo, None),
                };
                (Some(user), password, &pre[at..])
            }
            None => (None, None, pre),
        },
    };
    Some(Parts {
        scheme: &s[..scheme_end],
        user,
        password,
        hosts,
        query,
        stray,
    })
}

/// Where the hidden part of `query` starts: the `=` of the first option in
/// [`SECRET_OPTIONS`], with `true`, or the start of the first other pair not
/// in [`SHOWN_OPTIONS`] (an unknown key, a pair with no `=`), with `false`.
/// `None` when every option is shown or there is none.
fn hidden_from(query: &str) -> Option<(usize, bool)> {
    // The driver reads an empty query as no options.
    if query.is_empty() {
        return None;
    }
    let mut start = 0;
    for pair in query.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            return Some((start, false));
        };
        // The driver lowercases a key with `to_lowercase`.
        let lower = key.to_lowercase();
        if SECRET_OPTIONS.contains(&lower.as_str()) {
            return Some((start + key.len() + 1, true));
        }
        if !SHOWN_OPTIONS.contains(&lower.as_str()) || holds_another_option(value) {
            return Some((start, false));
        }
        start += pair.len() + 1;
    }
    None
}

/// Whether a shown option's raw `value` may hold another option: decoded
/// once, as the driver decodes it, it holds a `;`, `&` or `=`, or still
/// holds one of them percent-encoded (`%3B`, `%26`, `%3D`, any case). The
/// driver keeps such text in the option and prints it whole in later errors
/// (a replica set name in a server selection error, a file name in a TLS
/// error), and a reader of the string may take it as an option.
fn holds_another_option(value: &str) -> bool {
    let decoded = percent_decode(value);
    let folded = decoded.to_ascii_lowercase();
    decoded.contains([';', '&', '='])
        || ["%3b", "%26", "%3d"]
            .iter()
            .any(|encoded| folded.contains(encoded))
}

/// The key of the first shown option whose value [`holds_another_option`].
/// `None` when there is none.
pub(crate) fn embedded_option(s: &str) -> Option<&str> {
    let query = split(s)?.query?;
    query.split('&').find_map(|pair| {
        let (key, value) = pair.split_once('=')?;
        (SHOWN_OPTIONS.contains(&key.to_lowercase().as_str()) && holds_another_option(value))
            .then_some(key)
    })
}

/// Refuse, before the driver reads it, a string whose text the driver would
/// keep and print in later errors, naming no value:
///
/// - a shown option whose value [`holds_another_option`];
/// - an `@` only after the first `?`, which [`redact`] reads as the end of a
///   password that holds the `?`; the driver reads the text before the `?`
///   as hosts and the text after it as options, and prints them in a server
///   selection error or the write concern refusal;
/// - an `@` both before and after the first `?`, which [`redact`] reads as
///   the end of user information that holds an `@` and the `?`. An option
///   value that holds an `@` reads the same. The driver ends the user
///   information at the last `@` before the `?`, so in the first reading it
///   takes the rest of the password as hosts and options and prints them in
///   its option messages, a TLS file error, a server selection error (the
///   hosts too) or the write concern refusal. Any host or option the driver
///   reads may be such text, so no narrower rule keeps the second reading
///   and hides the first.
pub(crate) fn refuse_embedded_option(s: &str) -> Result<(), StorageError> {
    if split(s).is_some_and(|parts| parts.stray.is_some()) {
        return Err(StorageError::Connection(
            "the MongoDB connection string holds an `@` only after its first `?`, which reads \
             as a password that holds an unencoded `?`; the string is not shown. Write a `?` \
             in the password as `%3F`, and an `@` in an option value as `%40`"
                .to_owned(),
        ));
    }
    if split(s).is_some_and(|parts| last_at_after_query(&s[parts.scheme.len()..]).is_some()) {
        return Err(StorageError::Connection(
            "the MongoDB connection string holds an `@` both before and after its first `?`; \
             an option value that holds an `@` reads the same as user information that holds \
             an `@` and a `?`, so the string is not shown. Write an `@` in an option value or \
             in the user information as `%40`, and a `?` in the user information as `%3F`"
                .to_owned(),
        ));
    }
    match embedded_option(s) {
        Some(key) => Err(StorageError::Connection(format!(
            "the MongoDB connection string option `{key}` holds a `;`, `&` or `=`, or one of \
             them percent-encoded, in its value, which may hold another option; the value is \
             not shown. Write each option as its own `&`-separated pair, or remove the \
             character from the value"
        ))),
        None => Ok(()),
    }
}

/// The offset of the last `@` of `rest` (a string after its `scheme://`)
/// when the text after its first `?` holds an `@`. `None` otherwise.
fn last_at_after_query(rest: &str) -> Option<usize> {
    rest.split_once('?')
        .filter(|(_, query)| query.contains('@'))
        .and_then(|_| rest.rfind('@'))
}

/// `s` with its password and every option value that may hold a secret
/// replaced by [`HIDDEN`]. A string with no `://` is not shown at all, as
/// nothing tells which part of it is secret.
pub(crate) fn redact(s: &str) -> String {
    let Some(parts) = split(s) else {
        return HIDDEN.to_owned();
    };
    let mut out = String::with_capacity(s.len());
    out.push_str(parts.scheme);
    let rest = &s[parts.scheme.len()..];
    // An `@` after the first `?`: the user information is read to the last
    // `@`, and the text after it is hidden whole.
    if let Some(at) = last_at_after_query(rest) {
        match rest[..at].split_once(':') {
            Some((user, _)) if !user.contains(['/', '?', '@']) => {
                out.push_str(user);
                out.push(':');
                out.push_str(HIDDEN);
            }
            _ => out.push_str(HIDDEN),
        }
        out.push('@');
        out.push_str(HIDDEN);
        return out;
    }
    match (parts.user, parts.password) {
        (Some(user), Some(_)) => {
            out.push_str(user);
            out.push(':');
            out.push_str(HIDDEN);
        }
        (Some(user), None) => out.push_str(user),
        (None, _) => {}
    }
    out.push_str(parts.hosts);
    if let Some(query) = parts.query {
        out.push('?');
        match hidden_from(query) {
            Some((at, _)) => {
                out.push_str(&query[..at]);
                out.push_str(HIDDEN);
            }
            None => out.push_str(query),
        }
    }
    out
}

/// `message` with every value [`redact`] hides from `connection_string`
/// removed.
///
/// Each text through which the driver quotes such a value (see
/// [`secret_candidates`]) is looked for as written, lowercased, and escaped
/// as the driver's `{:?}` escapes it, lowercased or not. A form of 4 or more
/// characters is replaced by [`HIDDEN`] wherever it stands, in any ASCII
/// case (a password `KIND` also replaces the driver's `Kind`). Then, compared
/// without regard to case, a form still found becomes [`MESSAGE_NOT_SHOWN`]:
/// a form of 4 or more characters anywhere, a shorter one only where no
/// letter or digit stands on either side of it, as the driver quotes a value
/// (`got ab,`, `'ab'`, `: ab,`), so a short password such as `on` inside the
/// driver's own words keeps the message.
pub(crate) fn hide_secrets_in(message: &str, connection_string: &str) -> String {
    let mut forms: Vec<String> = secret_candidates(connection_string)
        .iter()
        .flat_map(|c| quoted_forms(c))
        .filter(|f| !f.is_empty())
        .collect();
    // A longer form first, so a shorter one inside it leaves none of it.
    forms.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    forms.dedup();
    let mut shown = message.to_owned();
    for form in forms
        .iter()
        .filter(|f| f.chars().count() >= SHORTEST_REPLACED)
    {
        shown = replace_ignoring_ascii_case(&shown, form);
    }
    let lower = shown.to_lowercase();
    if forms
        .iter()
        .any(|f| still_quoted(&lower, &f.to_lowercase()))
    {
        return MESSAGE_NOT_SHOWN.to_owned();
    }
    shown
}

/// `message` with every occurrence of `form`, compared without regard to
/// ASCII case, replaced by [`HIDDEN`]. ASCII case folding keeps byte
/// offsets, so the matches found in the folded text stand at the same
/// offsets in `message`.
fn replace_ignoring_ascii_case(message: &str, form: &str) -> String {
    let folded = message.to_ascii_lowercase();
    let needle = form.to_ascii_lowercase();
    let mut out = String::with_capacity(message.len());
    let mut last = 0;
    for (at, _) in folded.match_indices(needle.as_str()) {
        out.push_str(&message[last..at]);
        out.push_str(HIDDEN);
        last = at + needle.len();
    }
    out.push_str(&message[last..]);
    out
}

/// `error` with [`hide_secrets_in`] applied to its message.
pub(crate) fn hide_secrets_in_error(error: StorageError, connection_string: &str) -> StorageError {
    match error {
        StorageError::Connection(message) => {
            StorageError::Connection(hide_secrets_in(&message, connection_string))
        }
        other => other,
    }
}

/// `c` as written, lowercased, and inside the quotes of the `{:?}` form of
/// each.
fn quoted_forms(c: &str) -> [String; 4] {
    let lower = c.to_lowercase();
    let escaped = |s: &str| {
        let debug = format!("{s:?}");
        debug[1..debug.len() - 1].to_owned()
    };
    [escaped(c), escaped(&lower), c.to_owned(), lower]
}

/// Whether the lowercased `form` stands in the lowercased `message`: anywhere
/// when it has [`SHORTEST_REPLACED`] characters or more, else with no letter
/// or digit next to it.
fn still_quoted(message: &str, form: &str) -> bool {
    if form.chars().count() >= SHORTEST_REPLACED {
        return message.contains(form);
    }
    message.match_indices(form).any(|(at, _)| {
        let before = message[..at].chars().next_back();
        let after = message[at + form.len()..].chars().next();
        !before.is_some_and(char::is_alphanumeric) && !after.is_some_and(char::is_alphanumeric)
    })
}

/// The texts through which the 3.8.0 driver quotes a value [`redact`]
/// hides, each with the driver messages that quote it (from its option
/// parser and the credential checks the parse runs):
///
/// - the password, as written and decoded (no message of the driver quotes
///   it; kept so that a later one cannot);
/// - a hidden pair with no `=`, whole (`not a 'key=value' pair: <pair>`);
/// - a hidden unknown key, lowercased (`<key> is an invalid option`);
/// - a hidden value, decoded (`'<value>' is not a valid read preference`,
///   `'<value>' is not a valid read preference tag`, `"<value>" is not a
///   valid server monitoring mode`, `invalid mechanism string: <value>`,
///   `Received invalid `<value>``, `invalid proxy port: <value>`), and, when
///   it parses as an integer, that number as Rust prints it
///   (`maxStalenessSeconds must be -1 or positive, instead got <number>`);
/// - each comma-separated entry of it (`each entry in
///   authMechanismProperties must be a colon-separated key-value pair, got
///   <entry>`);
/// - the text before the first `:` of an entry, unless it is one of the
///   [`PROPERTY_NAMES`] (`'<key>' is not a valid property for MONGODB-OIDC
///   authentication`), and the text after it
///   (`Invalid CANONICALIZE_HOST_NAME value: <value>.`, `unsupported
///   environment for MONGODB-OIDC authentication: <value>`).
fn secret_candidates(s: &str) -> Vec<String> {
    let Some(parts) = split(s) else {
        // A string that does not start with a scheme is not shown; the
        // driver quotes the text before its first `://` as the scheme
        // (`unsupported connection string scheme: <text>`).
        return s
            .split_once("://")
            .map(|(scheme, _)| vec![scheme.to_owned()])
            .unwrap_or_default();
    };
    let mut out = Vec::new();
    if let Some(password) = parts.password {
        out.push(password.to_owned());
        out.push(percent_decode(password));
    }
    // The driver reads user information that holds a `?` as hosts before
    // the `?` and options after it, and quotes them (`invalid server
    // address <host>: ... got <port>`, the option messages below).
    if let Some(userinfo) = parts.stray {
        let (hosts, options) = userinfo.split_once('?').unwrap_or((userinfo, ""));
        let after_user = hosts.split_once(':').map_or(hosts, |(_, rest)| rest);
        out.push(after_user.to_owned());
        out.extend(
            after_user
                .split([',', ':', '/', '[', ']'])
                .map(str::to_owned),
        );
        push_pair_candidates(&mut out, options, false);
    }
    let Some(query) = parts.query else {
        return out;
    };
    let Some((at, keyed)) = hidden_from(query) else {
        return out;
    };
    push_pair_candidates(&mut out, &query[at..], keyed);
    out
}

/// The candidates of the `&`-separated `pairs` the driver reads as options
/// (see [`secret_candidates`]); with `keyed`, the first pair is the value of
/// a secret key that stands before it.
fn push_pair_candidates(out: &mut Vec<String>, pairs: &str, keyed: bool) {
    if pairs.is_empty() {
        return;
    }
    for (i, pair) in pairs.split('&').enumerate() {
        let value = if i == 0 && keyed {
            // The secret key stands before `at`; the pair is its value.
            pair
        } else {
            let Some((key, value)) = pair.split_once('=') else {
                out.push(pair.to_owned());
                continue;
            };
            let lower = key.to_lowercase();
            if !SHOWN_OPTIONS.contains(&lower.as_str()) && !SECRET_OPTIONS.contains(&lower.as_str())
            {
                out.push(lower);
            }
            value
        };
        let decoded = percent_decode(value);
        for entry in decoded.split(',') {
            if let Some((key, value)) = entry.split_once(':') {
                if !PROPERTY_NAMES.contains(&key) {
                    out.push(key.to_owned());
                }
                out.push(value.to_owned());
            }
            out.push(entry.to_owned());
        }
        // The driver prints a `maxStalenessSeconds` value as the number it
        // parsed, without its leading zeros or `+`.
        if let Ok(number) = decoded.parse::<i64>() {
            out.push(number.to_string());
        }
        out.push(decoded);
    }
}

/// `s` percent-decoded as the driver decodes an option value: a `%` not
/// followed by two hex digits is kept, and invalid UTF-8 is replaced.
fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = |b: u8| char::from(b).to_digit(16);
        if bytes[i] == b'%'
            && let (Some(hi), Some(lo)) = (
                bytes.get(i + 1).copied().and_then(hex),
                bytes.get(i + 2).copied().and_then(hex),
            )
        {
            // Two hex digits make at most 0xFF.
            out.push(u8::try_from(hi * 16 + lo).unwrap_or(u8::MAX));
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
#[path = "uri_redact_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "uri_redact_query_tests.rs"]
mod query_tests;
