use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    body::{Body, to_bytes},
    http::{
        Method, Request, StatusCode,
        header::{self, AUTHORIZATION},
    },
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use nacs_backend::{
    api::{ApiState, build_router, build_router_with_web},
    db::{Database, EventEnvelope, EventKind},
    p2p::{P2pQuery, P2pStatus, P2pTransferInfo, PeerInfo},
};
use serde_json::Value;
use tokio::sync::mpsc;
use tower::ServiceExt;

fn temp_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system time should be after unix epoch")
        .as_nanos();
    std::env::temp_dir().join(format!("nacs-api-{name}-{nanos}"))
}

async fn database(name: &str) -> (Database, PathBuf) {
    let dir = temp_dir(name);
    fs::create_dir_all(&dir).expect("temporary directory should be created");
    let db = Database::open(&dir, &dir)
        .await
        .expect("database should open");
    (db, dir)
}

fn auth_header() -> String {
    format!("Basic {}", STANDARD.encode("test-user:test-pass"))
}

fn state(database: Database, p2p_query_tx: mpsc::Sender<P2pQuery>) -> ApiState {
    ApiState {
        database,
        p2p_query_tx,
        auth_user: "test-user".to_string(),
        auth_pass: "test-pass".to_string(),
    }
}

async fn json_body(response: axum::response::Response) -> Value {
    let body = to_bytes(response.into_body(), 1024 * 1024)
        .await
        .expect("response body should be readable");
    serde_json::from_slice(&body).expect("response should contain JSON")
}

#[tokio::test]
async fn health_is_public_and_returns_status() {
    let (database, dir) = database("health").await;
    let (p2p_query_tx, _p2p_query_rx) = mpsc::channel(1);
    let app = build_router(state(database, p2p_query_tx));

    let response = app
        .oneshot(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["status"], "ok");
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
    assert!(body["uptime_seconds"].is_number());
    fs::remove_dir_all(dir).expect("temporary directory should be removed");
}

#[tokio::test]
async fn protected_endpoints_require_basic_authentication() {
    let (database, dir) = database("auth").await;
    let (p2p_query_tx, _p2p_query_rx) = mpsc::channel(1);
    let app = build_router(state(database, p2p_query_tx));

    for uri in ["/api/v1/status", "/api/v1/peers", "/api/v1/files"] {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{uri}");
    }

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/files")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    fs::remove_dir_all(dir).expect("temporary directory should be removed");
}

#[tokio::test]
async fn status_returns_sync_and_transfer_information() {
    let (database, dir) = database("status").await;
    let (p2p_query_tx, mut p2p_query_rx) = mpsc::channel(1);
    let responder = tokio::spawn(async move {
        if let Some(P2pQuery::GetStatus(reply)) = p2p_query_rx.recv().await {
            reply
                .send(P2pStatus {
                    is_syncing: true,
                    current_transfer: Some(P2pTransferInfo {
                        path: "/note.txt".to_string(),
                        peer_id: "peer-1".to_string(),
                        event_kind: "created".to_string(),
                        progress_bytes: 5,
                        total_bytes: 10,
                        username: "alice".to_string(),
                        pending_chunks: 1,
                        pipeline_depth: 2,
                        retry_count: 0,
                        throughput_bytes_per_sec: 5,
                    }),
                    queue_length: 2,
                    peers_connected: 3,
                })
                .unwrap();
        }
    });
    let app = build_router(state(database, p2p_query_tx));

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/status")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["sync"]["is_active"], true);
    assert_eq!(body["sync"]["queue_length"], 2);
    assert_eq!(body["peers_connected"], 3);
    assert_eq!(body["sync"]["current_transfer"]["path"], "/note.txt");
    assert_eq!(body["sync"]["current_transfer"]["progress_bytes"], 5);
    assert_eq!(body["sync"]["current_transfer"]["pending_chunks"], 1);
    assert_eq!(body["sync"]["current_transfer"]["pipeline_depth"], 2);
    assert_eq!(body["sync"]["current_transfer"]["retry_count"], 0);
    assert_eq!(
        body["sync"]["current_transfer"]["throughput_bytes_per_sec"],
        5
    );
    responder.await.unwrap();
    fs::remove_dir_all(dir).expect("temporary directory should be removed");
}

#[tokio::test]
async fn peers_are_paginated() {
    let (database, dir) = database("peers").await;
    let (p2p_query_tx, mut p2p_query_rx) = mpsc::channel(1);
    let responder = tokio::spawn(async move {
        if let Some(P2pQuery::GetPeers(reply)) = p2p_query_rx.recv().await {
            let now = SystemTime::now();
            reply
                .send(vec![
                    PeerInfo {
                        peer_id: "peer-1".to_string(),
                        connected_since: now,
                        addresses: vec!["/ip4/127.0.0.1/tcp/4001".to_string()],
                        last_heartbeat: now,
                        is_synced: true,
                    },
                    PeerInfo {
                        peer_id: "peer-2".to_string(),
                        connected_since: now,
                        addresses: vec![],
                        last_heartbeat: now,
                        is_synced: false,
                    },
                ])
                .unwrap();
        }
    });
    let app = build_router(state(database, p2p_query_tx));

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/peers?limit=1&offset=1")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["peers"].as_array().unwrap().len(), 1);
    assert_eq!(body["peers"][0]["peer_id"], "peer-2");
    assert_eq!(body["pagination"]["total"], 2);
    assert_eq!(body["pagination"]["has_more"], false);
    responder.await.unwrap();
    fs::remove_dir_all(dir).expect("temporary directory should be removed");
}

#[tokio::test]
async fn files_returns_resources_tombstones_and_filters() {
    let (database, dir) = database("files").await;
    let note_path = dir.join("note.txt");
    fs::write(&note_path, b"hello").expect("test file should be written");
    database.record(EventEnvelope {
        event_kind: EventKind::Created,
        source_path: "/note.txt".to_string(),
        destination_path: None,
        checksum: None,
        method: "PUT".to_string(),
        status_code: 201,
        username: "alice".to_string(),
    });
    fs::remove_file(note_path).expect("test file should be removed");
    database.record(EventEnvelope {
        event_kind: EventKind::Deleted,
        source_path: "/note.txt".to_string(),
        destination_path: None,
        checksum: None,
        method: "DELETE".to_string(),
        status_code: 204,
        username: "alice".to_string(),
    });

    let (p2p_query_tx, _p2p_query_rx) = mpsc::channel(1);
    let app = build_router(state(database, p2p_query_tx));
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/files?path_prefix=/note")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["resources"].as_array().unwrap().len(), 0);
    assert_eq!(body["tombstones"][0]["path"], "/note.txt");
    assert_eq!(body["pagination"]["total"], 1);
    fs::remove_dir_all(dir).expect("temporary directory should be removed");
}

#[tokio::test]
async fn files_page_across_resources_and_tombstones_with_literal_filters() {
    let dir = temp_dir("files-pagination");
    let data = dir.join("data");
    fs::create_dir_all(&data).unwrap();
    for name in [
        "p-live1",
        "p-live2",
        "p-gone1",
        "p-gone2",
        "p%_literal",
        "xÄ",
    ] {
        fs::write(data.join(name), name).unwrap();
    }
    let database = Database::open(dir.join("sqlite"), &data).await.unwrap();
    for name in ["p-gone1", "p-gone2"] {
        database.record(EventEnvelope {
            event_kind: EventKind::Created,
            source_path: format!("/{name}"),
            destination_path: None,
            checksum: None,
            method: "PUT".to_string(),
            status_code: 201,
            username: "alice".to_string(),
        });
    }
    database.manifest().await.unwrap();
    for name in ["p-gone1", "p-gone2"] {
        fs::remove_file(data.join(name)).unwrap();
        database.record(EventEnvelope {
            event_kind: EventKind::Deleted,
            source_path: format!("/{name}"),
            destination_path: None,
            checksum: None,
            method: "DELETE".to_string(),
            status_code: 204,
            username: "alice".to_string(),
        });
    }
    let (p2p_query_tx, _rx) = mpsc::channel(1);
    let app = build_router(state(database.clone(), p2p_query_tx));
    for (uri, resources, tombstones, total, more) in [
        (
            "/api/v1/files?path_prefix=/p-&limit=2&offset=1",
            vec!["/p-live2"],
            vec!["/p-gone1"],
            4,
            true,
        ),
        (
            "/api/v1/files?path_prefix=/p-&limit=2&offset=3",
            vec![],
            vec!["/p-gone2"],
            4,
            false,
        ),
        (
            "/api/v1/files?path_prefix=/p-&kind=folder",
            vec![],
            vec!["/p-gone1", "/p-gone2"],
            2,
            false,
        ),
        (
            "/api/v1/files?path_prefix=/p%25_",
            vec!["/p%_literal"],
            vec![],
            1,
            false,
        ),
        ("/api/v1/files?path_prefix=/P", vec![], vec![], 0, false),
        (
            "/api/v1/files?path_prefix=/x%C3%84",
            vec!["/xÄ"],
            vec![],
            1,
            false,
        ),
        (
            "/api/v1/files?path_prefix=/p-&limit=0",
            vec![],
            vec![],
            4,
            true,
        ),
        (
            "/api/v1/files?path_prefix=/p-&limit=2&offset=99999",
            vec![],
            vec![],
            4,
            false,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header(AUTHORIZATION, auth_header())
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
        let body = json_body(response).await;
        let paths = |key: &str| {
            body[key]
                .as_array()
                .unwrap()
                .iter()
                .map(|entry| entry["path"].as_str().unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(paths("resources"), resources, "{uri}");
        assert_eq!(paths("tombstones"), tombstones, "{uri}");
        assert_eq!(body["pagination"]["total"], total, "{uri}");
        assert_eq!(body["pagination"]["has_more"], more, "{uri}");
    }

    fs::write(data.join("p-new"), b"new").unwrap();
    database.record(EventEnvelope {
        event_kind: EventKind::Created,
        source_path: "/p-new".to_string(),
        destination_path: None,
        checksum: None,
        method: "PUT".to_string(),
        status_code: 201,
        username: "alice".to_string(),
    });
    database.manifest().await.unwrap();
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/files?path_prefix=/p-new")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let body = json_body(response).await;
    assert_eq!(body["resources"][0]["path"], "/p-new");
    assert_eq!(body["resources"][0]["size"], 3);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn files_reports_initial_index_failure() {
    let dir = temp_dir("files-index-failure");
    let data = dir.join("data");
    fs::create_dir_all(&dir).unwrap();
    fs::write(&data, b"not a directory").unwrap();
    let database = Database::open(dir.join("sqlite"), &data).await.unwrap();
    let (p2p_query_tx, _rx) = mpsc::channel(1);
    let response = build_router(state(database, p2p_query_tx))
        .oneshot(
            Request::builder()
                .uri("/api/v1/files")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
#[ignore = "creates 100,000 files for a manual performance measurement"]
async fn benchmark_large_file_listing() {
    use std::time::Instant;

    let dir = temp_dir("files-benchmark");
    let data = dir.join("data");
    fs::create_dir_all(&data).unwrap();
    for i in 0..100_000 {
        fs::write(data.join(format!("file-{i:06}")), b"").unwrap();
    }
    let database = Database::open(dir.join("sqlite"), &data).await.unwrap();
    let (p2p_query_tx, _rx) = mpsc::channel(1);
    let app = build_router(state(database, p2p_query_tx));
    let first = Instant::now();
    let request = |uri: &str| {
        Request::builder()
            .uri(uri)
            .header(AUTHORIZATION, auth_header())
            .body(Body::empty())
            .unwrap()
    };
    let initial = app.clone().oneshot(request("/api/v1/files")).await.unwrap();
    assert_eq!(json_body(initial).await["pagination"]["total"], 100_001);
    eprintln!("Initial scan and first request: {:?}", first.elapsed());
    for uri in [
        "/api/v1/files?limit=100&offset=0",
        "/api/v1/files?limit=100&offset=50000",
        "/api/v1/files?limit=100&path_prefix=/file-09&kind=file",
    ] {
        let mut durations = Vec::new();
        for _ in 0..30 {
            let started = Instant::now();
            let response = app.clone().oneshot(request(uri)).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                json_body(response).await["resources"]
                    .as_array()
                    .unwrap()
                    .len(),
                100
            );
            durations.push(started.elapsed());
        }
        durations.sort();
        eprintln!("{uri}: p50={:?}, p95={:?}", durations[14], durations[28]);
    }
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn p2p_channel_failure_returns_internal_server_error() {
    let (database, dir) = database("p2p-error").await;
    let (p2p_query_tx, p2p_query_rx) = mpsc::channel(1);
    drop(p2p_query_rx);
    let app = build_router(state(database, p2p_query_tx));

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/status")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    fs::remove_dir_all(dir).expect("temporary directory should be removed");
}

#[tokio::test]
async fn serves_static_web_with_spa_fallback_and_api_404() {
    let (database, dir) = database("web").await;
    let web = dir.join("web");
    fs::create_dir_all(web.join("assets")).unwrap();
    fs::write(web.join("index.html"), "<html>app</html>").unwrap();
    fs::write(web.join("assets/app.js"), "console.log(1)").unwrap();
    let (p2p_query_tx, _p2p_query_rx) = mpsc::channel(1);
    let app = build_router_with_web(state(database, p2p_query_tx), Some(web));

    let get = |uri: &'static str| {
        let app = app.clone();
        async move {
            let response = app
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            let status = response.status();
            let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
            (status, String::from_utf8_lossy(&body).to_string())
        }
    };

    assert_eq!(get("/").await, (StatusCode::OK, "<html>app</html>".into()));
    assert_eq!(
        get("/assets/app.js").await,
        (StatusCode::OK, "console.log(1)".into())
    );
    assert_eq!(
        get("/some/spa/route").await,
        (StatusCode::OK, "<html>app</html>".into())
    );
    assert_eq!(get("/api/v1/unknown").await.0, StatusCode::NOT_FOUND);
    assert_eq!(get("/health").await.0, StatusCode::OK);
    fs::remove_dir_all(dir).expect("temporary directory should be removed");
}

#[tokio::test]
async fn serves_embedded_web_without_a_directory() {
    let (database, dir) = database("embedded-web").await;
    let (p2p_query_tx, _p2p_query_rx) = mpsc::channel(1);
    let app = build_router_with_web(state(database, p2p_query_tx), None);
    let web = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("web");

    let mut directories = vec![web.clone()];
    while let Some(directory) = directories.pop() {
        for entry in fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                directories.push(path);
                continue;
            }

            let relative = path.strip_prefix(&web).unwrap();
            let uri = format!(
                "/{}",
                relative
                    .components()
                    .map(|part| percent_encoding::utf8_percent_encode(
                        part.as_os_str().to_str().unwrap(),
                        percent_encoding::NON_ALPHANUMERIC,
                    )
                    .to_string())
                    .collect::<Vec<_>>()
                    .join("/")
            );
            let response = app
                .clone()
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::OK, "{}", relative.display());
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                mime_guess::from_path(&path)
                    .first_or_octet_stream()
                    .as_ref()
            );
            let body = to_bytes(response.into_body(), 1024 * 1024).await.unwrap();
            assert_eq!(body.as_ref(), fs::read(&path).unwrap());
        }
    }

    for uri in ["/", "/some/spa/route"] {
        let response = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            to_bytes(response.into_body(), 1024 * 1024)
                .await
                .unwrap()
                .as_ref(),
            fs::read(web.join("index.html")).unwrap()
        );
    }

    for (method, uri, expected) in [
        (Method::GET, "/api/v1/unknown", StatusCode::NOT_FOUND),
        (Method::POST, "/", StatusCode::METHOD_NOT_ALLOWED),
        (Method::GET, "/%2e%2e/index.html", StatusCode::BAD_REQUEST),
        (Method::GET, "/%ff", StatusCode::BAD_REQUEST),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected, "{uri}");
    }

    let response = app
        .oneshot(
            Request::builder()
                .method(Method::HEAD)
                .uri("/")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        to_bytes(response.into_body(), 1024)
            .await
            .unwrap()
            .is_empty()
    );

    fs::remove_dir_all(dir).expect("temporary directory should be removed");
}
