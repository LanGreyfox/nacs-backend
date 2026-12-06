use std::error::Error;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use axum::{
    Router,
    body::Body,
    extract::{Query, Request, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Json},
    routing::get,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tower::ServiceExt;
use tower_http::cors::{Any, CorsLayer};
use tower_http::services::{ServeDir, ServeFile};
use tower_http::trace::TraceLayer;
use tracing::info;

use crate::config::{ConfigError, ConfigUpdate, RuntimeConfig};
use crate::db::Database;
use crate::p2p::{P2pQuery, P2pTransferInfo, PeerInfo};

#[derive(Clone)]
pub struct ApiState {
    pub database: Database,
    pub p2p_query_tx: tokio::sync::mpsc::Sender<P2pQuery>,
    pub config: RuntimeConfig,
}

#[derive(Serialize)]
struct HealthResponse {
    status: String,
    version: String,
    uptime_seconds: u64,
}

static START_TIME: std::sync::OnceLock<SystemTime> = std::sync::OnceLock::new();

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

async fn check_auth(
    headers: &HeaderMap,
    state: &ApiState,
    method: &axum::http::Method,
) -> Result<(), StatusCode> {
    match state.config.authorize(headers, method).await {
        Ok(Some(_)) => Ok(()),
        Ok(None) => Err(StatusCode::UNAUTHORIZED),
        Err(err) => {
            tracing::error!("API authentication unavailable: {err:?}");
            Err(StatusCode::SERVICE_UNAVAILABLE)
        }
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
    check_auth(&headers, &state, &method).await?;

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
    check_auth(&headers, &state, &method).await?;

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
    check_auth(&headers, &state, &method).await?;

    let manifest = state
        .database
        .manifest()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let kind_filter = params.kind.as_deref().unwrap_or("all");
    let path_prefix = params.path_prefix.as_deref().unwrap_or("");

    let mut resources: Vec<FileEntryResponse> = manifest
        .resources
        .into_iter()
        .filter(|r| {
            if kind_filter != "all" && r.resource_kind != kind_filter {
                return false;
            }
            if !path_prefix.is_empty() && !r.resource_path.starts_with(path_prefix) {
                return false;
            }
            true
        })
        .map(|r| FileEntryResponse {
            path: r.resource_path,
            kind: r.resource_kind,
            size: r.size,
            checksum: r.checksum,
            updated_at: parse_timestamp(&r.updated_at),
        })
        .collect();

    let mut tombstones: Vec<TombstoneResponse> = manifest
        .tombstones
        .into_iter()
        .filter(|t| t.resource_path.starts_with(path_prefix))
        .map(|t| TombstoneResponse {
            path: t.resource_path,
            deleted_at: parse_timestamp(&t.deleted_at),
        })
        .collect();

    resources.sort_by(|a, b| a.path.cmp(&b.path));
    tombstones.sort_by(|a, b| a.path.cmp(&b.path));

    let limit = params.limit.unwrap_or(100).min(1000);
    let offset = params.offset.unwrap_or(0);

    let total_resources = resources.len();
    let total_tombstones = tombstones.len();
    let total = total_resources + total_tombstones;

    let resources_paginated: Vec<_> = resources.into_iter().skip(offset).take(limit).collect();
    let remaining_limit = limit.saturating_sub(resources_paginated.len());
    // Global offset applies across resources + tombstones (resources first).
    // Without this, an offset beyond all resources would still return the first tombstones.
    let tombstone_offset = offset.saturating_sub(total_resources);
    let tombstones_paginated: Vec<_> = tombstones
        .into_iter()
        .skip(tombstone_offset)
        .take(remaining_limit)
        .collect();

    let has_more = offset + limit < total;

    Ok(Json(FilesResponse {
        resources: resources_paginated,
        tombstones: tombstones_paginated,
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

pub async fn run_server(addr: SocketAddr, state: ApiState, web_dir: Option<PathBuf>) {
    let app = build_router_with_web(state, web_dir);

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    info!("REST API listening on http://{}", addr);
    axum::serve(listener, app).await.unwrap();
}

pub async fn run_server_dynamic(addr: SocketAddr, state: ApiState) -> std::io::Result<()> {
    let app = build_router_dynamic(state);
    let listener = tokio::net::TcpListener::bind(addr).await?;
    info!("REST API listening on http://{}", addr);
    axum::serve(listener, app).await
}

pub fn build_router_dynamic(state: ApiState) -> Router {
    let fallback_state = state.clone();
    build_router(state).fallback(move |request: Request| async move {
        let Some(dir) = fallback_state.config.web_dir() else {
            return StatusCode::NOT_FOUND.into_response();
        };
        let index = dir.join("index.html");
        match ServeDir::new(dir)
            .fallback(ServeFile::new(index))
            .oneshot(request)
            .await
        {
            Ok(response) => response.into_response(),
            Err(err) => {
                tracing::error!("failed serving web UI: {err}");
                StatusCode::INTERNAL_SERVER_ERROR.into_response()
            }
        }
    })
}

pub fn build_router_with_web(state: ApiState, web_dir: Option<PathBuf>) -> Router {
    let router = build_router(state);
    let Some(dir) = web_dir else {
        return router;
    };
    // SPA fallback: unknown paths get index.html so client-side routing works.
    let index = dir.join("index.html");
    router.fallback_service(ServeDir::new(dir).fallback(ServeFile::new(index)))
}

async fn api_not_found() -> StatusCode {
    StatusCode::NOT_FOUND
}

fn config_error(status: StatusCode, message: &'static str) -> axum::response::Response {
    (status, Json(serde_json::json!({ "error": message }))).into_response()
}

fn same_origin(headers: &HeaderMap) -> bool {
    if let Some(site) = headers.get("sec-fetch-site")
        && site != "same-origin"
        && site != "none"
    {
        return false;
    }
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    if headers
        .get("sec-fetch-site")
        .is_none_or(|site| site != "same-origin")
    {
        return false;
    }
    let Some(host) = headers.get(header::HOST).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    origin
        .to_str()
        .ok()
        .and_then(|value| value.parse::<axum::http::Uri>().ok())
        .is_some_and(|uri| {
            matches!(uri.scheme_str(), Some("http" | "https"))
                && uri
                    .authority()
                    .is_some_and(|authority| authority.as_str().eq_ignore_ascii_case(host))
        })
}

async fn get_config(
    State(state): State<Arc<ApiState>>,
    headers: HeaderMap,
) -> axum::response::Response {
    if let Err(status) = check_auth(&headers, &state, &axum::http::Method::GET).await {
        return config_error(status, "authentication required or unavailable");
    }
    if !same_origin(&headers) {
        return config_error(StatusCode::FORBIDDEN, "origin not allowed");
    }
    Json(state.config.view()).into_response()
}

async fn patch_config(
    State(state): State<Arc<ApiState>>,
    headers: HeaderMap,
    body: Body,
) -> axum::response::Response {
    if let Err(status) = check_auth(&headers, &state, &axum::http::Method::PATCH).await {
        return config_error(status, "authentication required or unavailable");
    }
    if !same_origin(&headers) {
        return config_error(StatusCode::FORBIDDEN, "origin not allowed");
    }
    if !headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .is_some_and(|t| t.trim().eq_ignore_ascii_case("application/json"))
        })
    {
        return config_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "application/json required",
        );
    }
    let bytes = match axum::body::to_bytes(body, 16 * 1024).await {
        Ok(bytes) => bytes,
        Err(err)
            if err
                .source()
                .is_some_and(|source| source.is::<http_body_util::LengthLimitError>()) =>
        {
            return config_error(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
        }
        Err(err) => {
            tracing::warn!("failed to read configuration request body: {err}");
            return config_error(StatusCode::BAD_REQUEST, "failed to read request body");
        }
    };
    let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return config_error(StatusCode::BAD_REQUEST, "invalid JSON");
    };
    if value
        .get("changes")
        .and_then(|v| v.as_object())
        .is_some_and(|changes| changes.is_empty() || changes.values().any(|v| v.is_null()))
    {
        return config_error(
            StatusCode::BAD_REQUEST,
            "changes must contain non-null values",
        );
    }
    drop(value);
    let Ok(update) = serde_json::from_slice::<ConfigUpdate>(&bytes) else {
        return config_error(StatusCode::BAD_REQUEST, "invalid configuration payload");
    };
    if update.changes_sync() && state.p2p_query_tx.is_closed() {
        tracing::error!("configuration update rejected: P2P worker unavailable");
        return config_error(StatusCode::SERVICE_UNAVAILABLE, "P2P worker unavailable");
    }
    match state.config.update(update).await {
        Ok(view) => Json(view).into_response(),
        Err(ConfigError::Invalid(message)) => config_error(StatusCode::BAD_REQUEST, message),
        Err(ConfigError::Conflict) => config_error(StatusCode::CONFLICT, "revision conflict"),
        Err(ConfigError::Unavailable) => {
            tracing::error!("configuration update unavailable");
            config_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "configuration update unavailable",
            )
        }
    }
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
        .route("/api/v1/config", get(get_config).patch(patch_config))
        .route("/api/{*rest}", get(api_not_found))
        .layer(TraceLayer::new_for_http())
        .layer(cors)
        .with_state(Arc::new(state))
}
