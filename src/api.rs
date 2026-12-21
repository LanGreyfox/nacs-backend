use std::net::SocketAddr;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::{
    Router,
    extract::{Query, State},
    http::{HeaderMap, StatusCode, Uri, header},
    response::{IntoResponse, Json},
    routing::get,
};
use chrono::{DateTime, Utc};
use include_dir::{Dir, include_dir};
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use tower_http::cors::{Any, CorsLayer};
use tower_http::services::{ServeDir, ServeFile};
use tower_http::trace::TraceLayer;
use tracing::info;

use crate::auth::is_authorized;
use crate::db::Database;
use crate::p2p::{P2pQuery, P2pTransferInfo, PeerInfo};

#[derive(Clone)]
pub struct ApiState {
    pub database: Database,
    pub p2p_query_tx: tokio::sync::mpsc::Sender<P2pQuery>,
    pub auth_user: String,
    pub auth_pass: String,
}

#[derive(Serialize)]
struct HealthResponse {
    status: String,
    version: String,
    uptime_seconds: u64,
}

static START_TIME: std::sync::OnceLock<SystemTime> = std::sync::OnceLock::new();
static WEB_ASSETS: Dir<'_> = include_dir!("$CARGO_MANIFEST_DIR/web");

fn get_uptime() -> u64 {
    let start = START_TIME.get_or_init(SystemTime::now);
    start.elapsed().unwrap_or(Duration::from_secs(0)).as_secs()
}

async fn health_handler() -> impl IntoResponse {
    Json(HealthResponse {
        status: "ok".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        uptime_seconds: get_uptime(),
    })
}

fn check_auth(
    headers: &HeaderMap,
    state: &ApiState,
    method: &axum::http::Method,
) -> Result<(), StatusCode> {
    if is_authorized(headers, &state.auth_user, &state.auth_pass, method) {
        Ok(())
    } else {
        Err(StatusCode::UNAUTHORIZED)
    }
}

#[derive(Serialize)]
struct StatusResponse {
    sync: SyncStatus,
    peers_connected: usize,
}

#[derive(Serialize)]
struct SyncStatus {
    is_active: bool,
    current_transfer: Option<TransferInfoResponse>,
    queue_length: usize,
}

#[derive(Serialize)]
struct TransferInfoResponse {
    path: String,
    peer_id: String,
    event_kind: String,
    progress_bytes: u64,
    total_bytes: u64,
    username: String,
    pending_chunks: usize,
    pipeline_depth: usize,
    retry_count: u32,
    throughput_bytes_per_sec: u64,
}

impl From<P2pTransferInfo> for TransferInfoResponse {
    fn from(t: P2pTransferInfo) -> Self {
        Self {
            path: t.path,
            peer_id: t.peer_id,
            event_kind: t.event_kind,
            progress_bytes: t.progress_bytes,
            total_bytes: t.total_bytes,
            username: t.username,
            pending_chunks: t.pending_chunks,
            pipeline_depth: t.pipeline_depth,
            retry_count: t.retry_count,
            throughput_bytes_per_sec: t.throughput_bytes_per_sec,
        }
    }
}

async fn status_handler(
    State(state): State<Arc<ApiState>>,
    method: axum::http::Method,
    headers: HeaderMap,
) -> Result<Json<StatusResponse>, StatusCode> {
    check_auth(&headers, &state, &method)?;

    let (tx, rx) = tokio::sync::oneshot::channel();
    state
        .p2p_query_tx
        .send(P2pQuery::GetStatus(tx))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let status = rx.await.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let current_transfer = status.current_transfer.map(Into::into);
    Ok(Json(StatusResponse {
        sync: SyncStatus {
            is_active: status.is_syncing,
            current_transfer,
            queue_length: status.queue_length,
        },
        peers_connected: status.peers_connected,
    }))
}

#[derive(Serialize)]
struct PeersResponse {
    peers: Vec<PeerInfoResponse>,
    pagination: PaginationResponse,
}

#[derive(Serialize)]
struct PeerInfoResponse {
    peer_id: String,
    connected_since: DateTime<Utc>,
    addresses: Vec<String>,
    last_heartbeat: DateTime<Utc>,
    is_synced: bool,
}

impl From<PeerInfo> for PeerInfoResponse {
    fn from(p: PeerInfo) -> Self {
        Self {
            peer_id: p.peer_id,
            connected_since: DateTime::from(p.connected_since),
            addresses: p.addresses,
            last_heartbeat: DateTime::from(p.last_heartbeat),
            is_synced: p.is_synced,
        }
    }
}

#[derive(Deserialize)]
struct PeersQuery {
    limit: Option<usize>,
    offset: Option<usize>,
}

#[derive(Serialize)]
struct PaginationResponse {
    limit: usize,
    offset: usize,
    total: usize,
    has_more: bool,
}

async fn peers_handler(
    State(state): State<Arc<ApiState>>,
    method: axum::http::Method,
    headers: HeaderMap,
    Query(params): Query<PeersQuery>,
) -> Result<Json<PeersResponse>, StatusCode> {
    check_auth(&headers, &state, &method)?;

    let (tx, rx) = tokio::sync::oneshot::channel();
    state
        .p2p_query_tx
        .send(P2pQuery::GetPeers(tx))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let peers = rx.await.map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let limit = params.limit.unwrap_or(100).min(1000);
    let offset = params.offset.unwrap_or(0);
    let total = peers.len();
    let has_more = offset + limit < total;

    let paginated_peers = peers
        .into_iter()
        .skip(offset)
        .take(limit)
        .map(Into::into)
        .collect();

    Ok(Json(PeersResponse {
        peers: paginated_peers,
        pagination: PaginationResponse {
            limit,
            offset,
            total,
            has_more,
        },
    }))
}

#[derive(Serialize)]
struct FilesResponse {
    resources: Vec<FileEntryResponse>,
    tombstones: Vec<TombstoneResponse>,
    pagination: PaginationResponse,
}

#[derive(Serialize)]
struct FileEntryResponse {
    path: String,
    kind: String,
    size: u64,
    checksum: Option<String>,
    updated_at: DateTime<Utc>,
}

#[derive(Serialize)]
struct TombstoneResponse {
    path: String,
    deleted_at: DateTime<Utc>,
}

#[derive(Deserialize)]
struct FilesQuery {
    limit: Option<usize>,
    offset: Option<usize>,
    kind: Option<String>,
    path_prefix: Option<String>,
}

async fn files_handler(
    State(state): State<Arc<ApiState>>,
    method: axum::http::Method,
    headers: HeaderMap,
    Query(params): Query<FilesQuery>,
) -> Result<Json<FilesResponse>, StatusCode> {
    check_auth(&headers, &state, &method)?;

    let limit = params.limit.unwrap_or(100).min(1000);
    let offset = params.offset.unwrap_or(0);
    let page = state
        .database
        .files(
            limit,
            offset,
            params.kind.unwrap_or_else(|| "all".to_string()),
            params.path_prefix.unwrap_or_default(),
        )
        .await
        .map_err(|err| {
            eprintln!("failed to query file index: {err}");
            StatusCode::INTERNAL_SERVER_ERROR
        })?;

    let resources = page
        .resources
        .into_iter()
        .map(|r| FileEntryResponse {
            path: r.resource_path,
            kind: r.resource_kind,
            size: r.size,
            checksum: r.checksum,
            updated_at: parse_timestamp(&r.updated_at),
        })
        .collect();

    let tombstones = page
        .tombstones
        .into_iter()
        .map(|t| TombstoneResponse {
            path: t.resource_path,
            deleted_at: parse_timestamp(&t.deleted_at),
        })
        .collect();

    let total = page.total;
    let has_more = offset.saturating_add(limit) < total;

    Ok(Json(FilesResponse {
        resources,
        tombstones,
        pagination: PaginationResponse {
            limit,
            offset,
            total,
            has_more,
        },
    }))
}

fn parse_timestamp(ts: &str) -> DateTime<Utc> {
    // 1) Nanoseconds since epoch (written by db::updated_at_for_path).
    if let Ok(nanos) = ts.parse::<u128>() {
        let secs = (nanos / 1_000_000_000) as i64;
        let nsecs = (nanos % 1_000_000_000) as u32;
        if let Some(dt) = DateTime::from_timestamp(secs, nsecs) {
            return dt;
        }
    }
    // 2) SQLite CURRENT_TIMESTAMP used for archived_at/deleted_at: "YYYY-MM-DD HH:MM:SS" (UTC).
    if let Ok(naive) = chrono::NaiveDateTime::parse_from_str(ts, "%Y-%m-%d %H:%M:%S") {
        return naive.and_utc();
    }
    // 3) RFC 3339 / ISO 8601 fallback.
    if let Ok(dt) = ts.parse::<DateTime<Utc>>() {
        return dt;
    }
    // Never return `now()` here: that would silently mask corrupt timestamps.
    DateTime::UNIX_EPOCH
}

pub async fn run_server(
    addr: SocketAddr,
    state: ApiState,
    web_dir: Option<PathBuf>,
    tls_config: Option<Arc<rustls::ServerConfig>>,
) {
    let app = build_router_with_web(state, web_dir);

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    match tls_config {
        Some(config) => {
            info!("REST API listening on https://{}", addr);
            let listener =
                crate::tls::TlsListener::new(listener, tokio_rustls::TlsAcceptor::from(config));
            axum::serve(listener, app).await.unwrap();
        }
        None => {
            info!("REST API listening on http://{}", addr);
            axum::serve(listener, app).await.unwrap();
        }
    }
}

pub fn build_router_with_web(state: ApiState, web_dir: Option<PathBuf>) -> Router {
    let router = build_router(state);
    match web_dir {
        Some(dir) => {
            let index = dir.join("index.html");
            router.fallback_service(ServeDir::new(dir).fallback(ServeFile::new(index)))
        }
        None => router.fallback(get(embedded_web)),
    }
}

async fn embedded_web(uri: Uri) -> impl IntoResponse {
    let path = percent_decode_str(uri.path().trim_start_matches('/')).decode_utf8();
    let Ok(path) = path else {
        return StatusCode::BAD_REQUEST.into_response();
    };
    if !Path::new(path.as_ref())
        .components()
        .all(|component| matches!(component, Component::Normal(_)))
    {
        return StatusCode::BAD_REQUEST.into_response();
    }

    let file = WEB_ASSETS.get_file(path.as_ref()).unwrap_or_else(|| {
        WEB_ASSETS
            .get_file("index.html")
            .expect("embedded index.html")
    });
    let content_type = mime_guess::from_path(file.path()).first_or_octet_stream();
    (
        [(header::CONTENT_TYPE, content_type.as_ref())],
        axum::body::Bytes::from_static(file.contents()),
    )
        .into_response()
}

async fn api_not_found() -> StatusCode {
    StatusCode::NOT_FOUND
}

pub fn build_router(state: ApiState) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    Router::new()
        .route("/health", get(health_handler))
        .route("/api/v1/status", get(status_handler))
        .route("/api/v1/peers", get(peers_handler))
        .route("/api/v1/files", get(files_handler))
        .route("/api/{*rest}", get(api_not_found))
        .layer(TraceLayer::new_for_http())
        .layer(cors)
        .with_state(Arc::new(state))
}
