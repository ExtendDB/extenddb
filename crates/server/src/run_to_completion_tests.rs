// Copyright 2026 ExtendDB contributors
// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::Router;
use axum::routing::post;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, Semaphore};

use super::Requests;
use crate::registration::Admission;

/// What a handler went through: started, ended, or dropped before its end.
struct Trace {
    started: AtomicUsize,
    ended: AtomicUsize,
    dropped: AtomicUsize,
    /// Each permit lets one handler reach its end.
    release: Semaphore,
    started_signal: Notify,
}

impl Default for Trace {
    fn default() -> Self {
        Self {
            started: AtomicUsize::new(0),
            ended: AtomicUsize::new(0),
            dropped: AtomicUsize::new(0),
            release: Semaphore::new(0),
            started_signal: Notify::new(),
        }
    }
}

/// Counts a drop of the handler before it reached its end.
struct DropGuard(Arc<Trace>, bool);

impl Drop for DropGuard {
    fn drop(&mut self) {
        if !self.1 {
            self.0.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// A router whose one route waits for a release permit. With `layered`, it
/// carries the server's own layer stack.
fn app(trace: Arc<Trace>, requests: Requests, layered: bool) -> Router {
    let router = Router::new().route(
        "/",
        post(move || {
            let trace = trace.clone();
            async move {
                let mut guard = DropGuard(trace.clone(), false);
                trace.started.fetch_add(1, Ordering::SeqCst);
                trace.started_signal.notify_one();
                trace.release.acquire().await.unwrap().forget();
                trace.ended.fetch_add(1, Ordering::SeqCst);
                guard.1 = true;
                "done"
            }
        }),
    );
    if layered {
        crate::with_request_layers(
            router,
            Admission::default(),
            requests,
            Duration::from_secs(30),
            false,
            false,
            Vec::new().into(),
        )
    } else {
        router
    }
}

/// Serve `app` through `axum::serve`. Its HTTP/1 connection ends when the
/// client closes it, as a connection of the server's listener ends on an
/// HTTP/2 reset or at the drain bound. The listener's own HTTP/1 connection
/// does not end at a close (`half_close`).
async fn serve(app: Router) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (addr, server)
}

async fn send(addr: std::net::SocketAddr) -> tokio::net::TcpStream {
    let mut client = tokio::net::TcpStream::connect(addr).await.unwrap();
    client
        .write_all(b"POST / HTTP/1.1\r\nhost: x\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    client
}

async fn until(what: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !what() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("condition not reached within 10 s");
}

/// Send a request, wait until its handler started, close the connection,
/// then let the handler go on.
async fn client_leaves(layered: bool) -> Arc<Trace> {
    let trace = Arc::new(Trace::default());
    let (addr, server) = serve(app(
        trace.clone(),
        Requests::new(8, Duration::from_secs(30)),
        layered,
    ))
    .await;
    let client = send(addr).await;
    trace.started_signal.notified().await;
    drop(client);
    // Give the server time to see the closed connection, then release.
    tokio::time::sleep(Duration::from_millis(100)).await;
    trace.release.add_permits(1);
    let t = trace.clone();
    if layered {
        until(move || t.ended.load(Ordering::SeqCst) == 1).await;
    } else {
        until(move || t.dropped.load(Ordering::SeqCst) == 1).await;
    }
    server.abort();
    trace
}

#[tokio::test]
async fn a_request_whose_client_leaves_runs_to_its_end() {
    let trace = client_leaves(true).await;
    assert_eq!(trace.started.load(Ordering::SeqCst), 1);
    assert_eq!(trace.ended.load(Ordering::SeqCst), 1);
    assert_eq!(trace.dropped.load(Ordering::SeqCst), 0);
}

/// The control: without the server's layers, the closed connection drops
/// the handler before its end.
#[tokio::test]
async fn without_the_layers_the_closed_connection_drops_the_handler() {
    let trace = client_leaves(false).await;
    assert_eq!(trace.started.load(Ordering::SeqCst), 1);
    assert_eq!(trace.ended.load(Ordering::SeqCst), 0);
    assert_eq!(trace.dropped.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_client_that_waits_gets_the_answer() {
    let trace = Arc::new(Trace::default());
    trace.release.add_permits(1);
    let (addr, server) = serve(app(
        trace.clone(),
        Requests::new(8, Duration::from_secs(30)),
        true,
    ))
    .await;
    let mut client = send(addr).await;
    let mut answer = String::new();
    client.read_to_string(&mut answer).await.unwrap();
    server.abort();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert!(
        answer.contains("x-content-type-options: nosniff"),
        "{answer}"
    );
    assert!(answer.ends_with("done"), "{answer}");
}

#[tokio::test]
async fn the_wait_for_requests_ends_when_the_last_one_does() {
    let trace = Arc::new(Trace::default());
    let requests = Requests::new(8, Duration::from_secs(30));
    let (addr, server) = serve(app(trace.clone(), requests.clone(), true)).await;
    let client = send(addr).await;
    trace.started_signal.notified().await;
    drop(client);
    server.abort();
    assert!(!requests.ended_within(Duration::from_millis(200)).await);
    trace.release.add_permits(1);
    assert!(requests.ended_within(Duration::from_secs(10)).await);
    assert_eq!(trace.ended.load(Ordering::SeqCst), 1);
}

/// What the server returns once its listener stopped: the listener's error
/// as it is, true when no request is running, and false while one still
/// runs at the bound.
#[tokio::test]
async fn after_the_listener_the_server_returns_whether_the_requests_ended() {
    let requests = Requests::new(2, Duration::from_secs(30));
    let bound = Duration::from_millis(100);
    let failed = requests
        .after_listener(Err(anyhow::anyhow!("TLS PEM load failed")), bound)
        .await;
    assert_eq!(failed.unwrap_err().to_string(), "TLS PEM load failed");
    assert!(
        requests.after_listener(Ok(()), bound).await.unwrap(),
        "no request running"
    );
    let running = requests.permits.clone().acquire_owned().await.unwrap();
    assert!(
        !requests.after_listener(Ok(()), bound).await.unwrap(),
        "a request still running"
    );
    drop(running);
    assert!(
        requests.after_listener(Ok(()), bound).await.unwrap(),
        "the request ended"
    );
}

/// With one slot, a second request waits for it, and a second request whose
/// connection ends while it waits never starts.
#[tokio::test]
async fn requests_beyond_the_bound_wait_and_a_waiting_one_whose_client_leaves_never_starts() {
    let trace = Arc::new(Trace::default());
    let requests = Requests::new(1, Duration::from_secs(30));
    let (addr, server) = serve(app(trace.clone(), requests.clone(), true)).await;
    let first = send(addr).await;
    trace.started_signal.notified().await;
    let second = send(addr).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(trace.started.load(Ordering::SeqCst), 1);
    drop(second);
    drop(first);
    tokio::time::sleep(Duration::from_millis(200)).await;
    trace.release.add_permits(1);
    assert!(requests.ended_within(Duration::from_secs(10)).await);
    tokio::time::sleep(Duration::from_millis(200)).await;
    server.abort();
    assert_eq!(trace.started.load(Ordering::SeqCst), 1);
    assert_eq!(trace.ended.load(Ordering::SeqCst), 1);
}

/// Through the server's listener, with the one slot held, a second request
/// whose client closes while it waits keeps its connection and starts once
/// the slot frees within the wait (`half_close` in
/// `listener::with_request_timeouts`).
#[tokio::test]
async fn through_the_listener_a_waiting_request_whose_client_leaves_starts_when_the_slot_frees() {
    let trace = Arc::new(Trace::default());
    let requests = Requests::new(1, Duration::from_secs(30));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(crate::listener::serve_app(
        listener,
        app(trace.clone(), requests, true),
        Duration::from_secs(30),
        None,
        None,
        Admission::default(),
    ));
    let first = send(addr).await;
    trace.started_signal.notified().await;
    let second = send(addr).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(trace.started.load(Ordering::SeqCst), 1);
    drop(second);
    drop(first);
    tokio::time::sleep(Duration::from_millis(200)).await;
    trace.release.add_permits(2);
    let t = trace.clone();
    until(move || t.ended.load(Ordering::SeqCst) == 2).await;
    server.abort();
    assert_eq!(trace.started.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_panic_closes_the_connection_and_the_server_goes_on() {
    let requests = Requests::new(8, Duration::from_secs(30));
    let router = Router::new().route(
        "/",
        post(|| async {
            if true {
                panic!("handler panic");
            }
            "unreachable"
        }),
    );
    let app = crate::with_request_layers(
        router,
        Admission::default(),
        requests.clone(),
        Duration::from_secs(30),
        false,
        false,
        Vec::new().into(),
    );
    let (addr, server) = serve(app).await;
    for _ in 0..2 {
        let mut client = send(addr).await;
        let mut answer = Vec::new();
        let read = client.read_to_end(&mut answer).await;
        assert!(
            read.is_err() || answer.is_empty(),
            "{:?}",
            String::from_utf8_lossy(&answer)
        );
    }
    assert!(requests.ended_within(Duration::from_secs(10)).await);
    server.abort();
}

/// With every slot held, a request answers `ServiceUnavailable` once its
/// wait for a slot ends.
#[tokio::test]
async fn a_request_that_finds_no_slot_answers_service_unavailable() {
    let trace = Arc::new(Trace::default());
    let requests = Requests::new(1, Duration::from_millis(200));
    let (addr, server) = serve(app(trace.clone(), requests.clone(), true)).await;
    let _first = send(addr).await;
    trace.started_signal.notified().await;
    let mut second = send(addr).await;
    let mut answer = String::new();
    tokio::time::timeout(Duration::from_secs(10), second.read_to_string(&mut answer))
        .await
        .expect("no answer within 10 s")
        .unwrap();
    assert!(answer.starts_with("HTTP/1.1 503"), "{answer}");
    assert!(answer.contains("ServiceUnavailable"), "{answer}");
    assert!(
        answer.contains("The server is busy. Retry the request."),
        "{answer}"
    );
    trace.release.add_permits(1);
    assert!(requests.ended_within(Duration::from_secs(10)).await);
    server.abort();
    assert_eq!(trace.started.load(Ordering::SeqCst), 1);
}

/// `/health` answers while every slot is held.
#[tokio::test]
async fn health_answers_while_every_slot_is_held() {
    let trace = Arc::new(Trace::default());
    let requests = Requests::new(1, Duration::from_secs(30));
    let router = app(trace.clone(), requests.clone(), false)
        .route("/health", axum::routing::get(|| async { "ok" }));
    let app = crate::with_request_layers(
        router,
        Admission::default(),
        requests.clone(),
        Duration::from_secs(30),
        false,
        false,
        Vec::new().into(),
    );
    let (addr, server) = serve(app).await;
    let _first = send(addr).await;
    trace.started_signal.notified().await;
    let mut health = tokio::net::TcpStream::connect(addr).await.unwrap();
    health
        .write_all(b"GET /health HTTP/1.1\r\nhost: x\r\nconnection: close\r\n\r\n")
        .await
        .unwrap();
    let mut answer = String::new();
    tokio::time::timeout(Duration::from_secs(2), health.read_to_string(&mut answer))
        .await
        .expect("health waited for a slot")
        .unwrap();
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    trace.release.add_permits(1);
    assert!(requests.ended_within(Duration::from_secs(10)).await);
    server.abort();
}
