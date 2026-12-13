// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! Extension points a thin binary hands to the server at startup.
//!
//! A backend crate's `main` calls `extenddb_app::run_with(build, extensions)`
//! with an [`Extensions`] value. Its HTTP routers are mounted under their
//! prefixes after the built-in routes and before the response security layer,
//! so an extension response carries the same security headers as a built-in
//! one. Its [`RequestObserver`], when set, receives one [`RequestRecord`] per
//! request that reached authentication: the operation, the status, the error
//! type, the latency, a hash of the request body and the two SDK correlation
//! headers. The record is built only when an observer is installed; with none,
//! the request path hashes no body and builds no record. Its [`ConsoleTab`]s
//! are pages nested under `/console/<slug>` behind the console's session
//! check and listed in the console's navigation bar.

use std::hash::{BuildHasher, Hasher, RandomState};
use std::sync::{Arc, OnceLock};

use axum::Router;

/// What a thin binary adds to the server. Build it from
/// [`Extensions::default`] with [`with_router`](Self::with_router) and
/// [`with_request_observer`](Self::with_request_observer); the struct may gain
/// fields in a minor release.
#[derive(Default)]
#[non_exhaustive]
pub struct Extensions {
    /// Routers to mount, each under an absolute prefix that is not `/`, is not
    /// at or under a built-in route, and is not at, under or above another
    /// extension's prefix. Each segment of the prefix is a literal segment
    /// that clients send as written: not empty, not `.` or `..`, not starting
    /// with `:`, and only letters, digits and `-._~!$&'()+,;=:@`. A violation
    /// is a startup error. The server applies its response security headers
    /// to these routes, and the layers in front of every route: the run of
    /// each request to its end on a task of its own, with a
    /// `ServiceUnavailable` answer for a request that finds none of the
    /// server's request slots free within the request timeout, a
    /// `ServiceUnavailable` answer while the serving registration is lost,
    /// the developer-mode refusal of a browser request for a host the server
    /// does not allow, the refusal of a repeated `host` or `authorization`
    /// header, and the request body timeout. Nothing else applies: no
    /// authentication, no request rate limit, and axum's default 2 MB body
    /// limit for the limited extractors (none for a raw `Body`). A route that
    /// changes state or reads data authenticates in its own handler or layer.
    pub http: Vec<(String, Router)>,
    /// Receives one record per request that reached authentication.
    pub request_observer: Option<Arc<dyn RequestObserver>>,
    /// Pages added to the console: each is a link in the console's navigation
    /// bar and a router nested at `/console/<slug>` behind the console's
    /// session check, so an extension page is reachable only by a logged-in
    /// console user and renders inside the console's layout.
    pub console_tabs: Vec<ConsoleTab>,
}

impl Extensions {
    /// Add a router to mount under `prefix`.
    #[must_use]
    pub fn with_router(mut self, prefix: impl Into<String>, router: Router) -> Self {
        self.http.push((prefix.into(), router));
        self
    }

    /// Install the per-request observer.
    #[must_use]
    pub fn with_request_observer(mut self, observer: Arc<dyn RequestObserver>) -> Self {
        self.request_observer = Some(observer);
        self
    }

    /// Add a console tab: `label` is the link text, `slug` one path segment
    /// of `[a-z0-9-]`, `router` the page at `/console/<slug>`.
    #[must_use]
    pub fn with_console_tab(
        mut self,
        label: impl Into<String>,
        slug: impl Into<String>,
        router: Router,
    ) -> Self {
        self.console_tabs.push(ConsoleTab {
            label: label.into(),
            slug: slug.into(),
            router,
        });
        self
    }
}

/// A page a thin binary adds to the console.
///
/// The router is nested at `/console/<slug>` inside the console and wrapped in
/// the console's session check: a request without a live session is redirected
/// to the login page before it reaches the router, a request that may change
/// state needs the session's CSRF token in its `_csrf` form field (see
/// [`crate::console::require_console_session`]), and one that passes carries
/// a [`crate::console::ConsoleIdentity`] request extension, so the
/// page can render the console's navigation bar and layout through
/// [`crate::console::html`]. Its HTML responses get the console's
/// Content-Security-Policy, so a page runs no inline script and applies no
/// inline style. Every path under the slug meets the session
/// check, including paths the router has no route for: the server installs a
/// plain 404 fallback on the tab router inside the check, and a fallback the
/// extension set on its router is replaced by it. `/console/<slug>/` redirects
/// to `/console/<slug>`, behind the same check. `slug` is one path segment of
/// `[a-z0-9-]` that is not the first segment of a built-in console route and
/// not another tab's; `label` is the link text, and may not be empty. Build it
/// through [`Extensions::with_console_tab`]; the struct may gain fields in a
/// minor release.
#[non_exhaustive]
pub struct ConsoleTab {
    /// The link text in the navigation bar.
    pub label: String,
    /// The path segment under `/console/`.
    pub slug: String,
    /// The page.
    pub router: Router,
}

/// The first path segments of the console router
/// ([`crate::console::router`]), each the first segment of one or more
/// built-in routes under `/console/`. A tab may not take one. A test reads the router's routes and checks that
/// this list is their first segments.
const CONSOLE_RESERVED_SLUGS: &[&str] = &[
    "login",
    "logout",
    "docs",
    "metrics",
    "metrics-data",
    "settings",
    "cache",
    "accounts",
    "assets",
];

/// Check one tab slug against the rule and the slugs already taken.
pub(crate) fn validate_console_slug(
    slug: &str,
    already_taken: &[String],
) -> Result<(), ExtensionMountError> {
    let well_formed = !slug.is_empty()
        && slug
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
    if !well_formed {
        return Err(ExtensionMountError::BadSlug(slug.to_owned()));
    }
    if CONSOLE_RESERVED_SLUGS.contains(&slug) {
        return Err(ExtensionMountError::ReservedSlug(slug.to_owned()));
    }
    if already_taken.iter().any(|t| t == slug) {
        return Err(ExtensionMountError::RepeatedSlug(slug.to_owned()));
    }
    Ok(())
}

/// Check every tab in `tabs` as the server will at startup, without mounting:
/// its slug against the rule and the earlier tabs' slugs, and its label for
/// link text.
pub fn validate_console_slugs(tabs: &[ConsoleTab]) -> Result<(), ExtensionMountError> {
    let mut taken: Vec<String> = Vec::with_capacity(tabs.len());
    for tab in tabs {
        validate_console_slug(&tab.slug, &taken)?;
        if tab.label.trim().is_empty() {
            return Err(ExtensionMountError::EmptyLabel(tab.slug.clone()));
        }
        taken.push(tab.slug.clone());
    }
    Ok(())
}

/// A per-request hook. The server calls [`on_response`](Self::on_response)
/// once per request after the response is built, on the request's own task,
/// outside the request scope and holding no lock. The call runs before the
/// response is written to the socket, so a slow observer delays the response;
/// an observer that does more than record should hand the record to its own
/// task. The method must not block: it runs on a worker thread of the
/// server's tokio runtime, and a blocking call holds that worker from every
/// route. Calls for different requests arrive concurrently from the request
/// tasks, in no defined order.
///
/// `main` builds the observer before `extenddb_app::run_with` starts the
/// server, and in daemon mode the server forks after that. The daemon keeps
/// only the thread that called `fork`, so a thread or runtime that `main`
/// started is not in the daemon, and records sent to it are lost. An observer
/// that hands records to a task of its own starts that task on its first
/// call: `on_response` runs inside the server's tokio runtime, so it can call
/// `tokio::spawn` there, or keep the `tokio::runtime::Handle::current()` it
/// reads there.
///
/// The server catches a panic in `on_response`, logs it at error level with
/// the request id, and sends the response as usual: the request may have
/// applied a write, and a connection closed without a response makes an SDK
/// send that write again. For a request that ends without a response
/// (status 0) the call comes from a destructor, when the server drops the
/// request's future before it completes, and a panic there is caught the
/// same way. That call comes while the runtime shuts down, when a task that
/// `tokio::spawn` starts does not run, so an observer that hands records to a
/// task of its own loses a status 0 record. The server does not call the observer while the thread unwinds
/// from a panic in the handler, so a request whose handler panics gets no
/// record.
/// Under `panic = "abort"`, a panic in `on_response` ends the process.
pub trait RequestObserver: Send + Sync {
    /// One request's outcome.
    fn on_response(&self, record: RequestRecord);
}

/// What the server reports about one request.
///
/// Three fields hold text the client sent: `table_name`, `sdk_invocation_id`
/// and `sdk_request`. The server keeps each only when it passes a shape
/// check, and does not check that it is true: a request that authentication
/// refuses carries the two SDK headers too. It carries no table name,
/// because the server parses the body only after authentication.
///
/// Built through the server only; the struct may gain fields in a minor
/// release.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct RequestRecord {
    /// The request id the client received in `x-amzn-RequestId`.
    pub request_id: String,
    /// The operation name from `X-Amz-Target`.
    pub operation: String,
    /// The table the request acts on, from the client's top-level
    /// `TableName`: the name, or the table name a table ARN carries. `None`
    /// when that name fails the table name rules (3 to 255 characters of
    /// `[a-zA-Z0-9_.-]` under the default limits), for `ListBackups` and
    /// `ListStreams`, whose `TableName` is a filter, and for the batch,
    /// transaction, PartiQL and stream operations, whose tables are inside
    /// the request body. Also `None` on an authentication refusal, on a body
    /// that does not parse after authentication, and on a record with
    /// status 0.
    pub table_name: Option<String>,
    /// The authenticated account: `Some` on every recorded request that got a
    /// response after authentication, `None` on an authentication refusal and
    /// on a record with status 0.
    pub account_id: Option<String>,
    /// The HTTP status of the response the server built, or 0 when it built
    /// none: a server stop drops a request that is still running when the
    /// server's runtime ends, which is after the request drain of
    /// `REQUEST_DRAIN_TIMEOUT`. A request whose client goes away runs to its
    /// end on a task of its own, so its record has the status of the
    /// response the client did not read.
    pub status: u16,
    /// The `__type` of the error the client received, without its namespace,
    /// or `None` on success.
    pub error_type: Option<String>,
    /// Handler wall time in microseconds, from the handler's entry (the body
    /// has been read by then) to the record.
    pub latency_us: u64,
    /// A 64-bit hash of the raw request body, so an observer can tell retries
    /// of one request from distinct requests without holding the body. The
    /// hash is keyed with a random key that is fixed for the life of the
    /// process, so a holder of records cannot hash a guessed body to compare.
    /// Compare values within one process only.
    pub body_hash: u64,
    /// `amz-sdk-invocation-id` as the client sent it, when it is at most 256
    /// characters of printable ASCII or tab.
    pub sdk_invocation_id: Option<String>,
    /// `amz-sdk-request` as the client sent it, when it is at most 256
    /// characters of printable ASCII or tab.
    pub sdk_request: Option<String>,
}

/// Hash of the raw request body for [`RequestRecord::body_hash`], with the
/// key of one `RandomState` the process makes on the first call.
pub(crate) fn body_hash(bytes: &[u8]) -> u64 {
    static KEY: OnceLock<RandomState> = OnceLock::new();
    let mut hasher = KEY.get_or_init(RandomState::new).build_hasher();
    hasher.write(bytes);
    hasher.finish()
}

/// Prefixes the server owns; an extension may not mount at or under them.
pub(crate) const RESERVED_PREFIXES: &[&str] = &["/health", "/metrics", "/management", "/console"];

/// Why an extension router could not be mounted. The server does not start.
#[derive(Debug)]
pub enum ExtensionMountError {
    /// The prefix does not start with `/`.
    NotAbsolute(String),
    /// The prefix is `/`, which would shadow the request handler.
    Root,
    /// A console tab slug is not one segment of `[a-z0-9-]`.
    BadSlug(String),
    /// A console tab slug is one of the console's own first segments.
    ReservedSlug(String),
    /// A console tab slug repeats an earlier tab's.
    RepeatedSlug(String),
    /// A console tab's label, the link text, is empty or only white space.
    /// Holds the tab's slug.
    EmptyLabel(String),
    /// A segment of the prefix is not a literal segment that clients send as
    /// written: it is empty (the prefix ends with `/` or has `//`), it is `.`
    /// or `..`, it starts with `:`, or it has a character other than letters,
    /// digits and `-._~!$&'()+,;=:@`. `Router::nest` panics on a segment
    /// that starts with `:` or `*`, and an extension at `/{id}` would take
    /// every top-level path the server does not register. hyper refuses a
    /// request path with `<`, `>`, a backtick, a space or a control byte.
    /// Some clients send `"`, `\`, `^`, `|`, `[`, `]` and bytes at or above
    /// 0x80 percent-encoded, and some rewrite a `%` escape (Python's requests
    /// sends `%41` as `A`). Clients remove dot segments. A router under such
    /// a prefix mounts, but those clients do not reach it.
    BadShape {
        /// The prefix that was refused.
        prefix: String,
        /// Its first segment that breaks the rule.
        segment: String,
        /// Why that segment is refused.
        reason: &'static str,
    },
    /// The prefix is a reserved prefix, is at or under one, or is at, under
    /// or above an earlier extension's prefix.
    Collision {
        /// The prefix that was refused.
        prefix: String,
        /// The route it collides with.
        conflicts_with: String,
    },
}

impl std::fmt::Display for ExtensionMountError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotAbsolute(prefix) => {
                write!(f, "extension router prefix '{prefix}' must start with '/'")
            }
            Self::Root => write!(
                f,
                "extension router prefix '/' is not allowed: it would shadow the \
                 request handler at the root path"
            ),
            Self::BadSlug(slug) => write!(
                f,
                "console tab slug '{slug}' must be one segment of [a-z0-9-]"
            ),
            Self::ReservedSlug(slug) => {
                write!(f, "console tab slug '{slug}' is a built-in console route")
            }
            Self::RepeatedSlug(slug) => {
                write!(f, "console tab slug '{slug}' is used by an earlier tab")
            }
            Self::EmptyLabel(slug) => write!(
                f,
                "console tab '{slug}' has an empty label, which would show as an empty \
                 link in the navigation bar"
            ),
            Self::BadShape {
                prefix,
                segment,
                reason,
            } => write!(
                f,
                "extension router prefix '{prefix}' is refused: its segment '{segment}' {reason}"
            ),
            Self::Collision {
                prefix,
                conflicts_with,
            } => write!(
                f,
                "extension router prefix '{prefix}' collides with '{conflicts_with}'"
            ),
        }
    }
}

impl std::error::Error for ExtensionMountError {}

/// `a` is `b`, or is under `b` (`b` followed by `/`).
fn at_or_under(a: &str, b: &str) -> bool {
    a == b || (a.len() > b.len() && a.starts_with(b) && a.as_bytes()[b.len()] == b'/')
}

/// Why one segment of an extension prefix is refused, or `None` for a
/// literal segment that clients send as written. The characters allowed are
/// RFC 3986's unreserved and sub-delims with `:` and `@`, less `*`, which is
/// part of axum's route syntax.
fn bad_segment(segment: &str) -> Option<&'static str> {
    if segment.is_empty() {
        return Some("is empty: the prefix ends with '/' or has '//'");
    }
    if segment == "." || segment == ".." {
        return Some("is a dot segment, which clients remove from a path before they send it");
    }
    if segment.starts_with(':') {
        return Some("starts with ':', which axum's Router::nest refuses with a panic");
    }
    if !segment
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"-._~!$&'()+,;=:@".contains(&b))
    {
        return Some(
            "has a character other than letters, digits and -._~!$&'()+,;=:@, which some \
             clients rewrite, hyper refuses in a request path or axum's route syntax uses",
        );
    }
    None
}

/// Check one prefix against the rules and the prefixes already taken.
pub(crate) fn validate_extension_prefix(
    prefix: &str,
    already_taken: &[String],
) -> Result<(), ExtensionMountError> {
    if !prefix.starts_with('/') {
        return Err(ExtensionMountError::NotAbsolute(prefix.to_owned()));
    }
    if prefix == "/" {
        return Err(ExtensionMountError::Root);
    }
    if let Some((segment, reason)) = prefix[1..]
        .split('/')
        .find_map(|segment| bad_segment(segment).map(|reason| (segment, reason)))
    {
        return Err(ExtensionMountError::BadShape {
            prefix: prefix.to_owned(),
            segment: segment.to_owned(),
            reason,
        });
    }
    if let Some(reserved) = RESERVED_PREFIXES.iter().find(|r| at_or_under(prefix, r)) {
        return Err(ExtensionMountError::Collision {
            prefix: prefix.to_owned(),
            conflicts_with: (*reserved).to_owned(),
        });
    }
    if let Some(taken) = already_taken
        .iter()
        .find(|t| at_or_under(prefix, t) || at_or_under(t, prefix))
    {
        return Err(ExtensionMountError::Collision {
            prefix: prefix.to_owned(),
            conflicts_with: taken.clone(),
        });
    }
    Ok(())
}

/// Check every prefix in `http` as [`mount_extensions`] will, without
/// mounting. The server calls this before it connects to the backend or
/// forks, so a refused prefix reaches stderr instead of a daemon's log.
pub fn validate_extension_prefixes(http: &[(String, Router)]) -> Result<(), ExtensionMountError> {
    let mut taken: Vec<String> = Vec::with_capacity(http.len());
    for (prefix, _) in http {
        validate_extension_prefix(prefix, &taken)?;
        taken.push(prefix.clone());
    }
    Ok(())
}

/// Nest each router under its prefix, in order, after checking it.
pub(crate) fn mount_extensions(
    mut app: Router,
    http: Vec<(String, Router)>,
) -> Result<Router, ExtensionMountError> {
    let mut taken: Vec<String> = Vec::with_capacity(http.len());
    for (prefix, router) in http {
        validate_extension_prefix(&prefix, &taken)?;
        app = app.nest(&prefix, router);
        taken.push(prefix);
    }
    Ok(app)
}

#[cfg(test)]
mod tests;
