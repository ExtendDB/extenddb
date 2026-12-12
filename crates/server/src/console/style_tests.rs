// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

//! The console's pages hold no inline style, so the Content-Security-Policy
//! can leave `'unsafe-inline'` out of `style-src`.
//!
//! A page may not carry a `style` attribute or a style element, and the HTML
//! that `assets/metrics.js` builds may not either. A script may set a style
//! through `element.style`, because the policy does not govern that. The
//! rendered pages of a running server are checked by
//! `tests/test_console_csp.py`.

use std::fs;
use std::path::{Path, PathBuf};

use super::html;

/// What a page may not hold: a style element, or an attribute named `style`
/// (any case, after a blank, a quote, a backslash or a slash, with blanks
/// before the `=`), or a script that sets one with `setAttribute` or makes
/// a style element with `createElement`. Returns each hit with a little
/// context.
pub(crate) fn inline_styles(text: &str) -> Vec<String> {
    let lower = text.to_ascii_lowercase();
    let bytes = lower.as_bytes();
    let mut found = Vec::new();
    let mut from = 0;
    while let Some(i) = lower[from..].find("style") {
        let at = from + i;
        from = at + 5;
        let before = lower[..at].chars().next_back();
        let after = lower[at + 5..].trim_start_matches([' ', '\t', '\n', '\r']);
        let is_attribute = after.starts_with('=')
            && before
                .is_some_and(|c| c.is_ascii_whitespace() || matches!(c, '"' | '\'' | '\\' | '/'));
        let is_element = before == Some('<');
        let is_set = ["setattribute", "createelement"].iter().any(|call| {
            lower[..at].ends_with(&format!("{call}('"))
                || lower[..at].ends_with(&format!("{call}(\""))
        });
        if is_attribute || is_element || is_set {
            let end = (at + 40).min(bytes.len());
            found.push(text[at.saturating_sub(10)..end].to_owned());
        }
    }
    found
}

/// The files under `src/console` that hold page code or scripts, without
/// this file.
fn console_files() -> Vec<PathBuf> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for entry in fs::read_dir(dir).expect("read dir") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                walk(&path, out);
            } else if matches!(path.extension().and_then(|e| e.to_str()), Some("rs" | "js"))
                && path.file_name().and_then(|n| n.to_str()) != Some("style_tests.rs")
            {
                out.push(path);
            }
        }
    }
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/console");
    let mut out = Vec::new();
    walk(&root, &mut out);
    out.sort();
    assert!(out.len() > 20, "found only {} console files", out.len());
    out
}

#[test]
fn the_finder_sees_each_shape() {
    for text in [
        r#"<p style="margin:0">"#,
        "<P STYLE = 'x'>",
        r#"<td{c} style=\"color:#999\">"#,
        "<style>a{}</style>",
        "<STYLE>",
        "el.setAttribute('style', 'x')",
        "el.setAttribute(\"style\",x)",
        r#"<p/style="margin:0">"#,
        "<a/ STYLE ='x'>",
        "document.createElement('style')",
        "document.createElement(\"STYLE\")",
    ] {
        assert!(!inline_styles(text).is_empty(), "{text}");
    }
    for text in [
        "style-src 'self'",
        "el.style.width = '3%'",
        "a.dataset.style",
        "restyle=1",
        r#"<link rel="stylesheet" href="x.css">"#,
        "document.createElement('div')",
        "el.setAttribute('class', 'x')",
        "a/styles=1",
    ] {
        assert!(inline_styles(text).is_empty(), "{text}");
    }
}

/// The page sources and the two scripts hold no style attribute, no style
/// element and no `setAttribute` of a style. This covers the pages that need
/// a catalog to render.
#[test]
fn the_console_sources_hold_no_inline_style() {
    let mut hits = Vec::new();
    for file in console_files() {
        let text = fs::read_to_string(&file).expect("read file");
        for hit in inline_styles(&text) {
            hits.push(format!("{}: {hit}", file.display()));
        }
    }
    assert!(hits.is_empty(), "inline styles: {hits:#?}");
}

/// Every `con-` class that a page or a script names is a rule in
/// `console.css`, so a typo in a class name fails here.
#[test]
fn every_class_the_pages_name_is_in_the_stylesheet() {
    let css = include_str!("assets/console.css");
    let mut missing = Vec::new();
    for file in console_files() {
        let text = fs::read_to_string(&file).expect("read file");
        let mut rest = text.as_str();
        while let Some(i) = rest.find("con-") {
            let tail = &rest[i..];
            let len = tail
                .find(|c: char| !(c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'))
                .unwrap_or(tail.len());
            let name = tail[..len].trim_end_matches('-');
            // `con-` also ends words such as "icon-"; a class starts after a
            // quote, a blank or a quote-and-plus in a script string.
            let boundary = rest[..i]
                .chars()
                .next_back()
                .is_none_or(|c| matches!(c, '"' | ' ' | '\'' | '\\'));
            // The part classes of metrics.js end in a name the script adds.
            let built = name == "con-seg";
            if boundary && !built && !css.contains(&format!(".{name}{{")) {
                missing.push(format!("{}: {name}", file.display()));
            }
            rest = &tail[len.max(4)..];
        }
    }
    assert!(missing.is_empty(), "classes without a rule: {missing:#?}");
}

/// The parts of the latency bar take their colour from `con-seg-<name>`, so
/// each name the script lists has a rule.
#[test]
fn each_latency_part_has_a_colour_class() {
    let css = include_str!("assets/console.css");
    for name in ["auth", "authz", "throttle", "dispatch", "response"] {
        assert!(
            css.contains(&format!(".con-seg-{name}{{background:#")),
            "{name}"
        );
    }
    let script = include_str!("assets/metrics.js");
    assert!(script.contains("const SEG_NAMES=['auth','authz','throttle','dispatch','response'];"));
}

/// The layout links the stylesheet, in each footer form, and carries no
/// inline style.
#[test]
fn the_layout_links_the_stylesheet_and_holds_no_inline_style() {
    for (version, url) in [
        (None, None),
        (Some("1.2.3 · catalog 4"), None),
        (None, Some("https://127.0.0.1:8443")),
        (Some("1.2.3 · catalog 4"), Some("https://127.0.0.1:8443")),
    ] {
        let page =
            html::layout_full_with_url("T", "<nav></nav>", "<p>x</p>", version, Some("t"), url);
        assert!(
            page.contains(r#"<link rel="stylesheet" href="/console/assets/console.css">"#),
            "{page}"
        );
        assert_eq!(inline_styles(&page), Vec::<String>::new(), "{page}");
    }
}

/// The pages that need no catalog hold no inline style when rendered: the
/// refused-host page, the navigation bar, and the alerts. The metrics page is checked in `pages/metrics_pages_tests.rs`.
#[test]
fn static_pages_hold_no_inline_style() {
    let nav = |is_admin| {
        html::nav_bar(&html::NavIdentity {
            label: "admin".to_owned(),
            is_admin,
        })
    };
    for page in [
        super::host_refused_page("Host is not allowed"),
        nav(true),
        nav(false),
        html::alert_success("done"),
        html::alert_error("failed"),
        html::breadcrumb(&[("A", Some("/a")), ("B", None)]),
    ] {
        assert_eq!(inline_styles(&page), Vec::<String>::new(), "{page}");
    }
}

/// The width of each latency part is data, so the script sets it with
/// `element.style.width` after the HTML is in the page, from the `data-w`
/// the HTML carries. A page with no such line draws every part at its 2 px
/// minimum.
#[test]
fn the_script_sets_the_width_of_each_latency_part() {
    let script = include_str!("assets/metrics.js");
    assert!(
        script.contains(r#"data-w="'+pct+'""#),
        "the part does not carry its width as data-w"
    );
    let set = "el.querySelectorAll('.con-seg-part').forEach(d=>{d.style.width=d.dataset.w+'%';});";
    let html_in = script.find("el.innerHTML=h;").expect("the HTML is put in");
    let width = script.find(set).expect("the width is set from data-w");
    assert!(html_in < width, "the width is set before the HTML is in");
}

/// The window link that is active gets `con-win-link-on` from the script,
/// and the metrics page starts with it on the first link. A script with no
/// toggle leaves the first link marked whatever the user picks.
#[test]
fn the_script_marks_the_active_window_link() {
    let script = include_str!("assets/metrics.js");
    let update = script
        .lines()
        .find(|l| l.starts_with("function updateWindowLinks()"))
        .expect("updateWindowLinks");
    assert!(
        update.contains(
            "a.classList.toggle('con-win-link-on',a.dataset.window===currentWindow&&!customStart)"
        ),
        "{update}"
    );
    assert!(
        update.contains("querySelectorAll('.window-link')"),
        "{update}"
    );
    let css = include_str!("assets/console.css");
    assert!(css.contains(".con-win-link-on{"));
}

/// The stylesheet route is part of the console router: a request with no
/// session cookie gets the file, as CSS.
#[tokio::test]
async fn the_router_serves_the_stylesheet_without_a_session() {
    use std::sync::Arc;

    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode, header};
    use extenddb_core::metrics::MetricsCollector;
    use tower::ServiceExt;

    use super::ConsoleState;
    use super::session::SessionStore;
    use crate::management::create_cached_created_at_tests::Fixture;

    let f = Fixture::new().await;
    let state = Arc::new(ConsoleState {
        sessions: SessionStore::new(),
        version_info: Arc::from("test-version"),
        listen_url: "https://127.0.0.1:8000".to_owned(),
        config_entries: Vec::new(),
        catalog_store: f.catalog.clone(),
        docs_store: None,
        auth_cache: f.auth_cache.clone(),
        metrics: Arc::new(MetricsCollector::new()),
        max_policy_document_bytes: extenddb_core::limits::DEFAULT_MAX_POLICY_DOCUMENT_BYTES,
        secure_cookies: false,
    });
    let app = Router::new().nest("/console", super::router().with_state(state));
    let request = |path: &str| Request::get(path).body(Body::empty()).expect("request");

    let response = app
        .clone()
        .oneshot(request("/console/assets/console.css"))
        .await
        .expect("answer");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "text/css; charset=utf-8"
    );
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("body");
    assert_eq!(body, include_str!("assets/console.css").as_bytes());

    let missing = app
        .oneshot(request("/console/assets/other.css"))
        .await
        .expect("answer");
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
}
