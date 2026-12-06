use std::{
    fs,
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header::AUTHORIZATION},
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use nacs_backend::{
    api::{ApiState, build_router, build_router_dynamic, build_router_with_web},
    config::RuntimeConfig,
    db::{Database, EventEnvelope, EventKind},
    p2p::{P2pQuery, P2pStatus, P2pTransferInfo, PeerInfo},
    sync::SyncConfig,
};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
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

fn config_request(auth: &str, body: &str) -> Request<Body> {
    Request::builder()
        .method("PATCH")
        .uri("/api/v1/config")
        .header(AUTHORIZATION, auth)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap()
}

#[tokio::test]
async fn webdav_keepalive_observes_rotated_api_credentials() {
    let (database, dir) = database("runtime-webdav").await;
    fs::write(dir.join("item.txt"), "test").unwrap();
    let (p2p_tx, _rx) = mpsc::channel(1);
    let state = state(database.clone(), p2p_tx).await;
    let config = state.config.clone();
    let app = build_router_dynamic(state);
    let (p2p, _announcements) = nacs_backend::sync::P2pHandle::channel();
    let reservation = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = reservation.local_addr().unwrap();
    drop(reservation);
    let server_dir = dir.clone();
    let server = tokio::spawn(async move {
        nacs_backend::webdav::run_server_with_config(addr, server_dir, database, p2p, config).await
    });
    let stream = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Ok(stream) = tokio::net::TcpStream::connect(addr).await {
                break stream;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let mut stream = BufReader::new(stream);

    async fn request(stream: &mut BufReader<tokio::net::TcpStream>, auth: &str) -> u16 {
        stream
            .get_mut()
            .write_all(
                format!(
                    "GET /item.txt HTTP/1.1\r\nHost: localhost\r\nAuthorization: {auth}\r\n\r\n"
                )
                .as_bytes(),
            )
            .await
            .unwrap();
        let mut status = String::new();
        stream.read_line(&mut status).await.unwrap();
        let code = status.split_whitespace().nth(1).unwrap().parse().unwrap();
        let mut length = 0;
        loop {
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            if line == "\r\n" {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().unwrap();
            }
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await.unwrap();
        code
    }

    assert_eq!(request(&mut stream, &auth_header()).await, 200);
    let response = app
        .oneshot(config_request(
            &auth_header(),
            r#"{"revision":1,"changes":{"WEBDAV_USER":"new-user","WEBDAV_PASS":"new-pass"}}"#,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(request(&mut stream, &auth_header()).await, 401);
    let new_auth = format!("Basic {}", STANDARD.encode("new-user:new-pass"));
    assert_eq!(request(&mut stream, &new_auth).await, 200);
    drop(stream);
    server.abort();
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn runtime_config_is_atomic_authenticated_and_updates_ui_and_credentials() {
    let (database, dir) = database("runtime-config").await;
    let (p2p_tx, _rx) = mpsc::channel(1);
    let api_state = state(database.clone(), p2p_tx).await;
    let config = api_state.config.clone();
    let app = build_router_dynamic(api_state);
    let web = dir.join("new-web");
    fs::create_dir_all(&web).unwrap();
    fs::write(web.join("index.html"), "new web").unwrap();

    let unauthorized = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/config")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauthorized.status(), StatusCode::UNAUTHORIZED);
    let get = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/config")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let initial = json_body(get).await;
    assert_eq!(initial["revision"], 1);
    assert!(initial.get("WEBDAV_PASS").is_none());
    assert_eq!(initial["read_only"]["P2P_PORT"], 4001);

    for body in [
        r#"{"revision":1,"changes":{"WEBDAV_HOST":"0.0.0.0"}}"#,
        r#"{"revision":1,"changes":{"WEBDAV_PORT":1234}}"#,
        r#"{"revision":1,"changes":{"API_HOST":"0.0.0.0"}}"#,
        r#"{"revision":1,"changes":{"API_PORT":1234}}"#,
        r#"{"revision":1,"changes":{"P2P_PORT":1234,"P2P_SYNC_PIPELINE_DEPTH":4}}"#,
        r#"{"revision":1,"changes":{"P2P_SYNC_PIPELINE_DEPTH":0}}"#,
        r#"{"revision":1,"changes":{"WEBDAV_PASS":null}}"#,
        r#"{"revision":1,"changes":{"WEB_DIR":"/definitely/missing/nacs-web","WEBDAV_USER":"other"}}"#,
    ] {
        let response = app
            .clone()
            .oneshot(config_request(&auth_header(), body))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(config.view().revision, 1);
        assert_eq!(config.sync_config().pipeline_depth, 2);
    }

    let foreign = Request::builder()
        .method("PATCH")
        .uri("/api/v1/config")
        .header(AUTHORIZATION, auth_header())
        .header("content-type", "application/json")
        .header("origin", "https://evil.example")
        .header("host", "localhost:3000")
        .header("sec-fetch-site", "cross-site")
        .body(Body::from(
            r#"{"revision":1,"changes":{"P2P_SYNC_PIPELINE_DEPTH":3}}"#,
        ))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(foreign).await.unwrap().status(),
        StatusCode::FORBIDDEN
    );
    let wrong_type = Request::builder()
        .method("PATCH")
        .uri("/api/v1/config")
        .header(AUTHORIZATION, auth_header())
        .header("content-type", "text/plain")
        .body(Body::from(
            r#"{"revision":1,"changes":{"P2P_SYNC_PIPELINE_DEPTH":3}}"#,
        ))
        .unwrap();
    assert_eq!(
        app.clone().oneshot(wrong_type).await.unwrap().status(),
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
    let oversized = app
        .clone()
        .oneshot(config_request(&auth_header(), &"x".repeat(16 * 1024 + 1)))
        .await
        .unwrap();
    assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let update = serde_json::json!({"revision": 1, "changes": {
        "WEBDAV_USER": "new-user", "WEBDAV_PASS": "new-pass",
        "WEB_DIR": web, "P2P_SYNC_PIPELINE_DEPTH": 4,
        "P2P_SYNC_MAX_INBOUND_CHUNKS": 3
    }});
    let response = app
        .clone()
        .oneshot(config_request(&auth_header(), &update.to_string()))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let output = json_body(response).await;
    assert_eq!(output["revision"], 2);
    assert!(output.get("WEBDAV_PASS").is_none());
    assert_eq!(config.sync_config().pipeline_depth, 4);
    assert_eq!(config.sync_config().max_inbound_chunks, 3);

    let old = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/config")
                .header(AUTHORIZATION, auth_header())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(old.status(), StatusCode::UNAUTHORIZED);
    let new_auth = format!("Basic {}", STANDARD.encode("new-user:new-pass"));
    let stale = app
        .clone()
        .oneshot(config_request(
            &new_auth,
            r#"{"revision":1,"changes":{"WEBDAV_USER":"other"}}"#,
        ))
        .await
        .unwrap();
    assert_eq!(stale.status(), StatusCode::CONFLICT);
    let page = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(to_bytes(page.into_body(), 1024).await.unwrap(), "new web");
    let db = rusqlite::Connection::open(dir.join("webdav.db")).unwrap();
    for table in ["resources", "resource_archive", "events"] {
        let count: i64 = db
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }
    let config_tables: i64 = db.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name NOT IN ('resources', 'resource_archive', 'events', 'sqlite_sequence')",
        [],
        |row| row.get(0),
    ).unwrap();
    assert_eq!(config_tables, 0);
    let (fresh_tx, _fresh_rx) = mpsc::channel(1);
    let fresh = state(database, fresh_tx).await;
    assert_eq!(fresh.config.view().revision, 1);
    let headers = Request::builder()
        .header(AUTHORIZATION, auth_header())
        .body(())
        .unwrap();
    assert!(
        fresh
            .config
            .authorize(headers.headers(), &axum::http::Method::GET)
            .await
            .unwrap()
            .is_some()
    );
    drop(db);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn sync_update_fails_when_p2p_worker_is_stopped() {
    let (database, dir) = database("stopped-config-worker").await;
    let (p2p_tx, p2p_rx) = mpsc::channel(1);
    drop(p2p_rx);
    let state = state(database, p2p_tx).await;
    let config = state.config.clone();
    let app = build_router_dynamic(state);
    let response = app
        .oneshot(config_request(
            &auth_header(),
            r#"{"revision":1,"changes":{"P2P_SYNC_PIPELINE_DEPTH":3,"WEBDAV_USER":"other"}}"#,
        ))
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(config.view().revision, 1);
    assert_eq!(config.sync_config().pipeline_depth, 2);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn concurrent_updates_with_same_revision_do_not_overwrite_each_other() {
    let (database, dir) = database("concurrent-config").await;
    let (p2p_tx, _rx) = mpsc::channel(1);
    let app = build_router_dynamic(state(database, p2p_tx).await);
    let first = app.clone().oneshot(config_request(
        &auth_header(),
        r#"{"revision":1,"changes":{"P2P_SYNC_PIPELINE_DEPTH":3}}"#,
    ));
    let second = app.clone().oneshot(config_request(
        &auth_header(),
        r#"{"revision":1,"changes":{"P2P_SYNC_MAX_INBOUND_CHUNKS":4}}"#,
    ));
    let (first, second) = tokio::join!(first, second);
    let statuses = [first.unwrap().status(), second.unwrap().status()];
    assert!(statuses.contains(&StatusCode::OK));
    assert!(statuses.contains(&StatusCode::CONFLICT));
    fs::remove_dir_all(dir).unwrap();
}

async fn state(database: Database, p2p_query_tx: mpsc::Sender<P2pQuery>) -> ApiState {
    ApiState {
        database,
        p2p_query_tx,
        config: RuntimeConfig::new(
            "test-user".into(),
            "test-pass".into(),
            "./web".into(),
            SyncConfig::default(),
            "127.0.0.1".into(),
            4918,
            "127.0.0.1".into(),
            3000,
            4001,
        )
        .await
        .unwrap(),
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
    let app = build_router(state(database, p2p_query_tx).await);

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
    let app = build_router(state(database, p2p_query_tx).await);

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
    let app = build_router(state(database, p2p_query_tx).await);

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
    let app = build_router(state(database, p2p_query_tx).await);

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
    let app = build_router(state(database, p2p_query_tx).await);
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
async fn p2p_channel_failure_returns_internal_server_error() {
    let (database, dir) = database("p2p-error").await;
    let (p2p_query_tx, p2p_query_rx) = mpsc::channel(1);
    drop(p2p_query_rx);
    let app = build_router(state(database, p2p_query_tx).await);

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
    let app = build_router_with_web(state(database, p2p_query_tx).await, Some(web));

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
async fn without_web_dir_root_is_not_found() {
    let (database, dir) = database("noweb").await;
    let (p2p_query_tx, _p2p_query_rx) = mpsc::channel(1);
    let app = build_router_with_web(state(database, p2p_query_tx).await, None);

    let response = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    fs::remove_dir_all(dir).expect("temporary directory should be removed");
}
