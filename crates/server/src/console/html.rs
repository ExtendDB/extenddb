// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! HTML rendering helpers for the management console.
//!
//! All HTML is generated with Rust string formatting. No template engine
//! dependency. The console is a convenience tool, not a product — simple
//! server-rendered HTML with minimal CSS is sufficient.

use std::fmt::Write;

/// Escape HTML special characters to prevent XSS.
pub fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#x27;"),
            _ => out.push(c),
        }
    }
    out
}

/// Wrap page content with CSRF token injection.
pub fn layout_csrf(title: &str, nav: &str, content: &str, csrf_token: &str) -> String {
    layout_full(title, nav, content, None, Some(csrf_token))
}

/// Wrap page content with version footer, CSRF token, and listen URL.
pub fn layout_with_version_csrf(
    title: &str,
    nav: &str,
    content: &str,
    version_info: Option<&str>,
    csrf_token: &str,
) -> String {
    layout_full_with_url(title, nav, content, version_info, Some(csrf_token), None)
}

/// Full layout with optional CSRF token injection.
pub fn layout_full(
    title: &str,
    nav: &str,
    content: &str,
    version_info: Option<&str>,
    csrf_token: Option<&str>,
) -> String {
    layout_full_with_url(title, nav, content, version_info, csrf_token, None)
}

/// Full layout with optional CSRF token, version footer, and listen URL.
pub fn layout_full_with_url(
    title: &str,
    nav: &str,
    content: &str,
    version_info: Option<&str>,
    csrf_token: Option<&str>,
    listen_url: Option<&str>,
) -> String {
    let csrf_meta = match csrf_token {
        Some(t) => format!(r#"<meta name="csrf-token" content="{}">"#, escape(t)),
        None => String::new(),
    };
    let tls_line = match listen_url {
        Some(url) => format!(
            r"Self-signed TLS certificate bound to <strong>{}</strong>",
            escape(url),
        ),
        None => String::new(),
    };
    let footer = match (version_info, listen_url) {
        (Some(v), Some(_)) => format!(
            r#"<footer class="con-page-footer">{}<br>{tls_line}<br><a href="/console/docs" class="con-muted">Documentation</a></footer>"#,
            escape(v),
        ),
        (Some(v), None) => format!(
            r#"<footer class="con-page-footer">{}<br><a href="/console/docs" class="con-muted">Documentation</a></footer>"#,
            escape(v),
        ),
        (None, Some(_)) => format!(
            r#"<footer class="con-page-footer">{tls_line}<br><a href="/console/docs" class="con-muted">Documentation</a></footer>"#,
        ),
        (None, None) => r#"<footer class="con-page-footer"><a href="/console/docs" class="con-muted">Documentation</a></footer>"#.to_owned(),
    };
    format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
{csrf_meta}
<title>{title} — extenddb Console</title>
<link rel="stylesheet" href="/console/assets/console.css">
</head>
<body>
{nav}
<main>
{content}
</main>
{footer}
<script src="/console/assets/console.js"></script>
</body>
</html>"#,
        title = escape(title),
        nav = nav,
        content = content,
        footer = footer,
        csrf_meta = csrf_meta,
    )
}

/// The caller a navigation bar is built for: the label shown at its right,
/// and whether the caller is an admin.
pub struct NavIdentity {
    pub label: String,
    pub is_admin: bool,
}

/// The navigation links to the admin-only pages. Each of these pages
/// redirects an IAM-user session to the console dashboard.
const ADMIN_LINKS: &str = concat!(
    "\n<a href=\"/console/accounts\">Accounts</a>",
    "\n<a href=\"/console/metrics\">Metrics</a>",
    "\n<a href=\"/console/settings\">Settings</a>",
    "\n<a href=\"/console/cache\">Cache</a>",
);

/// Build the navigation bar for an authenticated session. The Accounts,
/// Metrics, Settings and Cache links are left out for IAM users, because
/// those pages are admin only. An IAM-user session reaches its own user page
/// from the console dashboard. `tabs` are the extension links shown after
/// the built-in ones, as `(label, href)`.
pub fn nav_bar(identity: &NavIdentity, tabs: &[(String, String)]) -> String {
    let admin_links = if identity.is_admin { ADMIN_LINKS } else { "" };
    let mut extra = String::new();
    for (label, href) in tabs {
        let _ = writeln!(extra, r#"<a href="{}">{}</a>"#, escape(href), escape(label));
    }
    format!(
        r#"<nav>
<span class="brand">extenddb Console</span>
<a href="/console">Dashboard</a>{admin_links}
{extra}<span class="spacer"></span>
<span>{identity}</span>
<form class="inline" method="post" action="/console/logout">
<button class="btn btn-sm" type="submit">Logout</button>
</form>
</nav>"#,
        identity = escape(&identity.label),
    )
}

/// Build a breadcrumb trail from (label, url) pairs. Last item has no link.
pub fn breadcrumb(items: &[(&str, Option<&str>)]) -> String {
    let mut out = String::from(r#"<div class="breadcrumb">"#);
    for (i, (label, url)) in items.iter().enumerate() {
        if i > 0 {
            out.push_str(" &rsaquo; ");
        }
        if let Some(href) = url {
            let _ = write!(out, r#"<a href="{}">{}</a>"#, escape(href), escape(label));
        } else {
            out.push_str(&escape(label));
        }
    }
    out.push_str("</div>");
    out
}

/// Render a success alert.
pub fn alert_success(msg: &str) -> String {
    format!(r#"<div class="alert alert-success">{}</div>"#, escape(msg))
}

/// Render an error alert.
pub fn alert_error(msg: &str) -> String {
    format!(r#"<div class="alert alert-error">{}</div>"#, escape(msg))
}
