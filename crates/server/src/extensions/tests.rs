// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0
//! Mounting rules for thin-bin extension routers: a mounted router answers
//! under its prefix and behind the security layer; a reserved, nested,
//! duplicate, relative or root prefix is refused with the colliding route
//! named; a segment clients do not send as written is refused by name, and
//! every accepted prefix mounts and answers; the empty default mounts
//! nothing.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::routing::get;
use tower::ServiceExt;

use super::{
    ExtensionMountError, Extensions, body_hash, mount_extensions, validate_extension_prefix,
    validate_extension_prefixes,
};

fn probe_router() -> Router {
    Router::new().route("/", get(|| async { StatusCode::OK }))
}

async fn send(app: Router, path: &str) -> axum::response::Response {
    app.oneshot(
        Request::builder()
            .uri(path)
            .body(Body::empty())
            .expect("request builds"),
    )
    .await
    .expect("router responds")
}

#[tokio::test]
async fn a_mounted_extension_answers_under_its_prefix_behind_the_security_layer() {
    let app = mount_extensions(
        Router::new(),
        vec![("/_extenddb/probe".to_owned(), probe_router())],
    )
    .expect("prefix mounts");
    let app = crate::apply_security_headers(app);

    let resp = send(app, "/_extenddb/probe").await;

    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get("x-content-type-options")
            .expect("security layer applied to the extension"),
        "nosniff"
    );
    assert_eq!(
        resp.headers().get("x-frame-options").expect("frame header"),
        "DENY"
    );
}

#[tokio::test]
async fn the_default_extensions_mount_nothing() {
    let app = mount_extensions(Router::new(), Extensions::default().http).expect("empty mounts");
    let app = crate::apply_security_headers(app);

    let resp = send(app, "/_extenddb/probe").await;

    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[test]
fn a_reserved_prefix_is_refused_naming_the_conflict() {
    let err = validate_extension_prefix("/management", &[]).expect_err("must reject");
    let msg = err.to_string();
    assert!(
        msg.contains("/management"),
        "message names the prefix: {msg}"
    );
}

#[test]
fn a_prefix_must_be_absolute_and_not_root() {
    assert!(matches!(
        validate_extension_prefix("relative", &[]),
        Err(ExtensionMountError::NotAbsolute(p)) if p == "relative"
    ));
    assert!(matches!(
        validate_extension_prefix("/", &[]),
        Err(ExtensionMountError::Root)
    ));
    assert!(validate_extension_prefix("/_extenddb/probe", &[]).is_ok());
}

#[test]
fn a_prefix_under_a_reserved_one_is_refused_naming_the_reserved_prefix() {
    for (under, reserved) in [
        ("/console/probe", "/console"),
        ("/console/login/x", "/console"),
        ("/management/accounts", "/management"),
        ("/health/live", "/health"),
        ("/metrics", "/metrics"),
    ] {
        match validate_extension_prefix(under, &[]) {
            Err(ExtensionMountError::Collision {
                prefix,
                conflicts_with,
            }) => {
                assert_eq!(prefix, under);
                assert_eq!(conflicts_with, reserved);
            }
            other => panic!("{under} must collide with {reserved}, got {other:?}"),
        }
    }
    // A prefix that shares the first characters only is not under it.
    assert!(validate_extension_prefix("/consoles", &[]).is_ok());
    assert!(validate_extension_prefix("/healthz", &[]).is_ok());
}

#[test]
fn a_duplicate_extension_prefix_is_refused() {
    let taken = vec!["/_extenddb/a".to_owned()];
    let err = validate_extension_prefix("/_extenddb/a", &taken).expect_err("must reject");
    assert!(matches!(
        err,
        ExtensionMountError::Collision { ref prefix, ref conflicts_with }
            if prefix == "/_extenddb/a" && conflicts_with == "/_extenddb/a"
    ));
}

#[tokio::test]
async fn a_refused_prefix_stops_the_mount_at_that_router() {
    let err = mount_extensions(
        Router::new(),
        vec![
            ("/_extenddb/a".to_owned(), probe_router()),
            ("/console/x".to_owned(), probe_router()),
        ],
    )
    .expect_err("the second prefix is refused");
    assert!(err.to_string().contains("/console/x"));
}

/// Two calls in one process agree, and the value is not the unkeyed
/// `DefaultHasher` value that every process gives for the same body.
#[test]
fn body_hash_tells_bodies_apart_and_is_keyed_once_per_process() {
    use std::hash::Hasher;
    let body = br#"{"TableName":"t","Key":{"pk":{"S":"1"}}}"#;
    let a = body_hash(body);
    let b = body_hash(br#"{"TableName":"t","Key":{"pk":{"S":"2"}}}"#);
    assert_ne!(a, b);
    assert_eq!(a, body_hash(body));
    let mut unkeyed = std::hash::DefaultHasher::new();
    unkeyed.write(body);
    assert_ne!(a, unkeyed.finish());
}

#[test]
fn a_prefix_at_under_or_above_an_earlier_extension_is_refused_naming_it() {
    let taken = vec!["/_a/b".to_owned()];
    for prefix in ["/_a/b", "/_a/b/c", "/_a"] {
        match validate_extension_prefix(prefix, &taken) {
            Err(ExtensionMountError::Collision {
                prefix: p,
                conflicts_with,
            }) => {
                assert_eq!(p, prefix);
                assert_eq!(conflicts_with, "/_a/b");
            }
            other => panic!("{prefix} must collide with /_a/b, got {other:?}"),
        }
    }
    // A sibling and a prefix sharing only the first characters are fine.
    assert!(validate_extension_prefix("/_a/c", &taken).is_ok());
    assert!(validate_extension_prefix("/_a/bc", &taken).is_ok());
}

/// Each refused prefix with the segment the refusal names: an empty segment;
/// a parameter or wildcard in the axum 0.7 and 0.8 forms (`Router::nest`
/// panics on a segment that starts with `:` or `*`); the bytes hyper refuses
/// in a request path; characters some clients send percent-encoded; `%`
/// escapes, which some clients rewrite; dot segments.
#[test]
fn a_prefix_segment_that_clients_do_not_send_as_written_is_refused_by_name() {
    let rows = [
        ("/_x/", ""),
        ("/_x//y", ""),
        ("/{id}", "{id}"),
        ("/_x/{id}", "{id}"),
        ("/{*rest}", "{*rest}"),
        ("/:id", ":id"),
        ("/_x/:id", ":id"),
        ("/*rest", "*rest"),
        ("/_x/*", "*"),
        ("/_x/a*b", "a*b"),
        ("/a<b", "a<b"),
        ("/_t`b", "_t`b"),
        ("/a>b", "a>b"),
        ("/é", "é"),
        ("/_x/a|b", "a|b"),
        ("/_x/a\"b", "a\"b"),
        ("/_x/a^b", "a^b"),
        ("/_x/a\\b", "a\\b"),
        ("/_x/[]", "[]"),
        ("/_x/%41", "%41"),
        ("/_x/%2E%2E", "%2E%2E"),
        ("/..", ".."),
        ("/.", "."),
        ("/_x/../y", ".."),
        ("/_x?y", "_x?y"),
        ("/_x#y", "_x#y"),
        ("/_x y", "_x y"),
        ("/_x\ty", "_x\ty"),
    ];
    for (prefix, segment) in rows {
        let err = validate_extension_prefix(prefix, &[]).expect_err(prefix);
        let msg = err.to_string();
        match err {
            ExtensionMountError::BadShape {
                prefix: p,
                segment: s,
                ..
            } => {
                assert_eq!((p.as_str(), s.as_str()), (prefix, segment));
                assert!(msg.contains(&format!("segment '{segment}'")), "{msg}");
            }
            other => panic!("{prefix} must be refused at {segment:?}, got {other:?}"),
        }
    }
}

/// Accepted prefixes that hold every allowed character between them mount,
/// and a request to each as written is answered by the extension.
#[tokio::test]
async fn an_accepted_prefix_mounts_and_answers() {
    for prefix in [
        "/_x/y-z_1.v2",
        "/_x/a:b",
        "/_x/~a!$&'()+,;=@",
        "/_x/...",
        "/_x/.well",
    ] {
        assert!(validate_extension_prefix(prefix, &[]).is_ok(), "{prefix}");
        let app = mount_extensions(Router::new(), vec![(prefix.to_owned(), probe_router())])
            .expect("prefix mounts");
        assert_eq!(send(app, prefix).await.status(), StatusCode::OK, "{prefix}");
    }
}

#[test]
fn validate_extension_prefixes_checks_the_list_as_the_mount_would() {
    let http = vec![
        ("/_a".to_owned(), probe_router()),
        ("/_a/b".to_owned(), probe_router()),
    ];
    let err = validate_extension_prefixes(&http).expect_err("the second prefix is under the first");
    assert!(err.to_string().contains("/_a/b"));
    assert!(err.to_string().contains("'/_a'"));
    assert!(validate_extension_prefixes(&[]).is_ok());
    assert!(
        validate_extension_prefixes(&[
            ("/_a".to_owned(), probe_router()),
            ("/_b".to_owned(), probe_router())
        ])
        .is_ok()
    );
}

#[test]
fn the_builders_fill_the_fields() {
    #[derive(Default)]
    struct Nop;
    impl super::RequestObserver for Nop {
        fn on_response(&self, _: super::RequestRecord) {}
    }
    let ext = Extensions::default()
        .with_router("/_a", probe_router())
        .with_router("/_b", probe_router())
        .with_request_observer(std::sync::Arc::new(Nop));
    assert_eq!(ext.http.len(), 2);
    assert_eq!(ext.http[0].0, "/_a");
    assert_eq!(ext.http[1].0, "/_b");
    assert!(ext.request_observer.is_some());
}
