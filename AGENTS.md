# NACS-BACKEND WebDAV Server - Project Information for Agents 🦀

## 📌 Overview
| Attribute | Value |
|-----------|-------|
| **Language** | Rust |
| **Version** | 0.1.6 (see Cargo.toml and CHANGELOG.md) |
| **Primary Function** | WebDAV server with P2P discovery, file sync, and a monitoring REST API based on `dav-server`, `libp2p`, and `axum` |

---

## 🗂️ File Structure
```text
├── src/
│   ├── main.rs              # Binary entry point and startup wiring
│   ├── api.rs               # REST monitoring API: health, sync status, peers, and file manifest endpoints
│   ├── auth.rs              # Shared HTTP Basic Auth parsing/validation (WebDAV + REST API)
│   ├── db.rs                # SQLite persistence layer and background worker
│   ├── file_index.rs        # Indexed REST file listing and background reconciliation
│   ├── webdav.rs            # WebDAV server implementation and semantic FileEvent classification
│   ├── p2p.rs               # P2P peer discovery with libp2p and mDNS
│   ├── sync.rs              # P2P file replication protocol (serial chunked transfers)
│   ├── tls.rs               # Self-signed TLS certificate generation and TLS listener
│   └── lib.rs               # Library exports and shared functionality
├── web/                     # Static Vue build embedded in the binary
├── build.rs                 # Track web assets and validate the embedded index
├── tests/
│   ├── webdav_tests.rs      # WebDAV helper tests
│   ├── db_tests.rs          # SQLite persistence integration tests
│   ├── api_tests.rs         # REST API endpoint tests (axum router tests)
│   ├── p2p_tests.rs         # P2P discovery and peer tests
│   ├── tls_tests.rs         # Self-signed certificate and TLS handshake tests
│   └── sync_tests.rs        # P2P sync protocol tests
├── Cargo.toml               # Dependencies & package configuration
├── Cargo.lock               # Pinned dependency lockfile
├── AGENTS.md                # Agent project information ✅
├── README.md                # User-facing project documentation
├── CHANGELOG.md             # Keep a Changelog history
├── .github/workflows/ci.yml # CI: fmt check, clippy -D warnings, release build, cargo test --all
├── .github/workflows/release.yml # Linux release binaries and checksums
├── data/                    # WebDAV storage directory (auto-created)
├── sqlite/                  # SQLite storage directory (auto-created)
├── .gitignore               # Git ignore rules
└── target/                  # Rust build artifacts (ignore in future)
```

---

## 📦 Important Dependencies
| Package | Version | Purpose |
|---------|---------|---------|
| `dav-server` | 0.11.0 | WebDAV Server implementation (LocalFs, FakeLs, DavHandler) |
| `tokio` | 1.54.1 | Async runtime (full features) |
| `hyper` / `hyper-util` | 1.12.0 / 0.1.21 | HTTP/1.1 server layer for the WebDAV listener |
| `axum` | 0.8.9 | REST API routing (path syntax `/api/{*rest}`) |
| `tower-http` | 0.7.1 | API middleware: auth, CORS, static file serving (`ServeDir`/`ServeFile`), tracing |
| `tower` (dev-dep) | 0.5.3 | `Oneshot` stack used by REST API tests |
| `libp2p` | 0.57.1 | P2P networking (mdns, ping, request-response CBOR, noise, yamux, tcp, tokio) |
| `rusqlite` | 0.41.1 | SQLite database support (bundled SQLite, no system library required) |
| `crc32fast` | 1.5.4 | CRC32 checksum calculation (faster on ARM/Raspberry PI) |
| `base64` | 0.23.1 | Basic Auth credential decoding |
| `serde` / `serde_json` | 1.0.229 / 1.0.154 | Serialization (web UI status payloads, JSON handling) |
| `chrono` | 0.4.45 | Timestamp parsing/formatting (RFC 3339) |
| `tracing` | 0.1.44 | Structured logging (API layer) |
| `include_dir` | 0.7.4 | Compile-time embedding of the `web/` directory |
| `mime_guess` | 2.0.5 | MIME types for embedded web assets |
| `percent-encoding` | 2.3.2 | Percent-decoding embedded asset request paths |
| `rcgen` | 0.13.2 | Self-signed certificate generation |
| `rustls` / `tokio-rustls` | 0.23.46 / 0.26.6 | TLS server configuration and async TLS streams |

---

## ⚙️ Configuration Summary
```
✅ Default WebDAV Port: https://127.0.0.1:4918 (override via WEBDAV_HOST / WEBDAV_PORT)
✅ Default REST API Port: https://127.0.0.1:3000 (override via API_HOST / API_PORT)
✅ Default P2P Port: 4001 (override via P2P_PORT)
✅ Data Directory: ./data (auto-created)
✅ SQLite Directory: ./sqlite (auto-created)
✅ SQLite File: ./sqlite/webdav.db
✅ TLS Certificates: ./sqlite/tls_cert.pem (local CA, CA:TRUE, 10 years; import into trusted roots) and ./sqlite/tls_server_cert.pem (server leaf, 825 days, SANs) signed by ./sqlite/tls_key.pem (CA key) / ./sqlite/tls_server_key.pem (leaf key, both mode 0600); auto-generated if missing/legacy
✅ TLS Env: TLS_ENABLED (default true), TLS_CERT / TLS_KEY (custom PEM pair), TLS_HOSTNAMES (extra SANs)
✅ P2P Identity File: ./sqlite/p2p_identity.key for port 4001; ./sqlite/p2p_identity-<port>.key for other P2P ports (auto-created)
✅ Required Environment Variables: WEBDAV_USER / WEBDAV_PASS (startup aborts if either is missing)
✅ Lock System: FakeLs (for simple tests)
✅ WebDAV Auth: HTTP Basic Auth with WEBDAV_USER / WEBDAV_PASS, shared auth helpers in src/auth.rs; OPTIONS is unauthenticated
✅ REST API Auth: same Basic Auth credentials as WebDAV, with /health publicly readable; CORS allows any origin/method
✅ REST API Endpoints: /health, /api/v1/status, /api/v1/peers (paginated query), /api/v1/files
✅ REST file listing: SQLite pagination, incremental event updates, and background reconciliation every 60s after the previous scan; first request waits for the initial scan
✅ Web UI: embedded Vue build served on the REST API port; WEB_DIR (default ./web) overrides it when index.html exists, with SPA fallback
✅ P2P Discovery: mDNS-based peer discovery (query interval ~15s, advertisement TTL 60s)
✅ P2P Transport: TCP with Noise encryption & Yamux multiplexing
✅ P2P Security: encrypted transport, but no mutual peer authentication yet
✅ P2P Sync Protocol: request-response CBOR under /nacs-backend/sync/1 (wire format unchanged and backwards compatible)
✅ P2P Sync: Serial chunked transfers - one file at a time globally, FIFO queue, 1 MiB chunks; bounded pipelining for large files; CRC32 checksum verification
✅ Large-file pipeline: default depth 2 and at most 2 inbound chunks prepared (configurable via `P2P_SYNC_PIPELINE_DEPTH` / `P2P_SYNC_MAX_INBOUND_CHUNKS`)
✅ Sync Request Timeout: 30 minutes (1800s) for large file transfers
✅ Idle Connection Timeout: 5 minutes (300s) to allow slow chunk transfers
✅ Max Response Size: 200 MB
✅ Swarm Idle Timeout: 300 seconds
✅ Heartbeat: Ping every 10s, timeout 8s
✅ Keepalive: custom behaviour keeps connections open despite ping stream keepalive opt-out
```

---

## 🎯 Core Features Checklist
- [x] WebDAV HTTP Server
- [x] REST monitoring API with axum
- [x] Local filesystem support (`LocalFs`)
- [x] Async event loop with Tokio
- [x] Auto-creation of data directories
- [x] SQLite persistence with background worker
- [x] WebDAV Basic Auth enforcement
- [x] REST API Basic Auth enforcement for protected routes with public /health endpoint
- [x] P2P peer discovery with libp2p (mDNS)
- [x] Encrypted P2P transport (Noise + Yamux)
- [x] P2P identity management and persistence
- [x] P2P file replication and manifest reconciliation
- [x] 300s idle timeout with explicit keepalive behaviour
- [x] Heartbeat-based peer reachability checks
- [x] Integration tests in `tests/db_tests.rs`
- [x] P2P discovery tests in `tests/p2p_tests.rs`
- [x] P2P sync protocol tests in `tests/sync_tests.rs`
- [x] REST API tests in `tests/api_tests.rs` (router tests via `tower::Oneshot`)
- [x] HTTPS for REST API and WebDAV with automatic local CA and server certificate generation
- [x] TLS tests in `tests/tls_tests.rs`
- [ ] Prepared SQL statements in `src/main.rs` (DB worker currently re-prepares in `build_manifest`)

---

## 🔍 Typical Optimizations (Priority Order)
1. ~~P2P Content Replication~~ ✅ Done – file sync across peers via P2P network (0.1.0)
2. **Connection Pooling / prepared statements** – SQLite worker currently re-prepares statements in `build_manifest`
3. **Error Handling** – Improve error logging with context (`tracing` is set up for the API layer only)
4. **Authentication** – Add mutual P2P authentication (shared secret or certificates) and stronger access control
5. **Configuration Externalization** – With `.env` file for ports and paths
6. ~~Health Checks~~ ✅ Done – public `/health` endpoint on the REST API
7. ~~P2P Event Broadcasting~~ ✅ Done – WebDAV events are broadcast to connected peers via the `P2pHandle`

---

## 📚 Key Code Structures

### WebDAV Handler Setup
```rust
// Core WebDAV Handler setup:
let dav_server = DavHandler::builder()
    .filesystem(LocalFs::new(dir, false, false, false))
    .locksystem(FakeLs::new())
    .build_handler();
```

### Binary Entry Point (`main.rs`)
```rust
let database = db::Database::open(sqlite_dir, dir).await?;
let (p2p_handle, p2p_rx) = sync::P2pHandle::channel();
let (p2p_query_tx, p2p_query_rx) = tokio::sync::mpsc::channel(32);

// P2P worker: owns the swarm, consumes WebDAV events and API queries
tokio::spawn(p2p::run_discovery(sqlite_dir, dir, database, p2p_rx, p2p_query_rx));

// REST API + web UI (runs concurrently with the WebDAV server)
let api_state = api::ApiState { database, p2p_query_tx, auth_user, auth_pass };
tokio::spawn(api::run_server(api_addr, api_state, web_dir));

// WebDAV server runs in the foreground and returns on shutdown
webdav::run_server(addr, dir, database, p2p_handle).await
```

### REST API Bootstrapping
```rust
let api_host = std::env::var("API_HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
let api_port: u16 = std::env::var("API_PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(3000);
let api_addr: SocketAddr = format!("{api_host}:{api_port}").parse().expect("Invalid API_HOST/API_PORT combination");

let web_dir = std::path::PathBuf::from(
    std::env::var("WEB_DIR").unwrap_or_else(|_| "./web".to_string()),
);
let web_dir = web_dir.join("index.html").is_file().then_some(web_dir);
tokio::spawn(api::run_server(api_addr, api_state, web_dir));
```

The API exposes `/health`, `/api/v1/status`, `/api/v1/peers`, and `/api/v1/files` and reuses the same WebDAV credentials for protected routes. The embedded public web UI is served on this listener unless an external directory with `index.html` overrides it; unknown client-side routes fall back to `index.html`, while unknown `/api/...` GET routes return 404.

### SQLite Event Persistence
```rust
let database = db::Database::open("./sqlite", "./data").await?;
let (p2p_handle, p2p_rx) = sync::P2pHandle::channel();
webdav::run_server(addr, "./data", database, p2p_handle).await?;
```

The WebDAV layer sends events to a background SQLite worker via `mpsc`.
The worker stores current resources, archived resources, and the event history.
The REST file index is maintained separately, uses a dedicated SQLite read
connection, and replays events recorded during a background scan before
publishing it. A failed refresh is logged and preserves the last complete view.
External filesystem changes and directory descendants can appear after the
next reconciliation; the P2P manifest path remains unchanged.
`webdav::run_server` classifies each request method + response status into a semantic `FileEvent`
(Created, Edited, Deleted, Renamed, Moved, Copied, DirCreated, PropPatched, Locked, Unlocked, Read, Listed, Options)
and additionally announces it to the P2P layer via the `P2pHandle`.

### P2P Peer Discovery
```rust
// mDNS-based peer discovery with libp2p
pub async fn run_discovery(
    base_dir: impl AsRef<Path>,
    data_dir: impl AsRef<Path>,
    database: Database,
    announce_rx: mpsc::UnboundedReceiver<FileChangeEvent>,
    query_rx: mpsc::Receiver<P2pQuery>,
) -> io::Result<()> {
    let local_key = load_or_create_identity(&key_path).await?;
    let local_peer_id = PeerId::from(local_key.public());
    let mut swarm = SwarmBuilder::with_existing_identity(local_key)
        .with_tokio()
        .with_tcp(tcp::Config::default(), noise::Config::new, yamux::Config::default)
        .with_behaviour(|key| DiscoveryBehaviour { keep_alive, mdns, ping, sync })
        .with_swarm_config(|cfg| cfg.with_idle_connection_timeout(Duration::from_secs(300)))
        .build();
    // Event loop: `tokio::select!` { 5s reconnect tick ..., swarm.select_next_some() => match event }
}
```

**P2P Features:**
- **Transport:** TCP with Noise encryption + Yamux multiplexing
- **Authentication:** encrypted transport is enabled, but mutual peer authentication is not implemented yet
- **Discovery:** mDNS for automatic peer detection on LAN
- **Identity:** Persistent peer identity stored in `./sqlite/p2p_identity.key`
- **Port:** Configurable via `P2P_PORT` env var, defaults to 4001
- **Sync mode:** Serial chunked - one file at a time globally, FIFO queue; files larger than 2 MiB use bounded pipelining with 1 MiB chunks; CRC32 checksum verification
- **Request timeout:** 30 minutes (1800s) for large file transfers
- **Idle connection timeout:** 5 minutes (300s) to allow slow chunk transfers
- **Max response size:** 200 MB
- **Heartbeat policy:** Ping interval 10s, timeout 8s
- **Idle policy:** Swarm idle timeout 300s with custom keepalive behaviour
- **Reconnect policy:** New discoveries are dialed immediately; every 5 seconds, peers with at least one valid mDNS address that are neither connected nor already dialing are retried. mDNS queries run approximately every 15 seconds, and local advertisements use a 60-second record TTL. Heartbeat failures close the affected connection; a peer is disconnected only when its last connection closes.
- **Retry logic:** Up to 3 retries per transfer on checksum mismatch or failure before moving to next queued file

---

## 🛠️ Common Actions for Agents

| Action | Command |
|--------|---------|
| **Build** | `cargo build --release` |
| **Run** | `cargo run` or `target/release/nacs-backend` |
| **API port override** | `API_PORT=3100 cargo run` |
| **Tests** | `cargo test` |
| **DB tests** | `cargo test --test db_tests` |
| **API tests** | `cargo test --test api_tests` |
| **P2P tests** | `cargo test --test p2p_tests` |
| **Sync tests** | `cargo test --test sync_tests` |
| **WebDAV tests** | `cargo test --test webdav_tests` |
| **All tests** | `cargo test --all` |
| **Format check** | `cargo fmt --all -- --check` (part of CI) |
| **Lint (as in CI)** | `cargo clippy --all-targets --all-features -- -D warnings` |
| **Set P2P Port** | `P2P_PORT=5001 cargo run` |
| **Set WebDAV host/port** | `WEBDAV_HOST=0.0.0.0 WEBDAV_PORT=4918 cargo run` |
| **Set Web UI directory** | `WEB_DIR=/path/to/web cargo run` |

The release workflow runs on pushes to `main` and publishes an absent
`v<Cargo.toml version>` release with changelog notes. It uses `cross` to build
GNU and musl binaries for x86_64, aarch64, and armv7, alongside `SHA256SUMS`.
Each binary embeds the web UI. Existing releases are skipped; a leftover draft
requires manual review or removal before rerunning.

---

## ⚠️ Ignore in Future Reads
- [x] `target/` – Build artifacts
- [x] `.git/` – Version control  
- [x] `.env` – Environment variable files (if exist)
- [x] `sqlite/` – SQLite storage directory and database file

---

## 📅 Metadata
| Field | Value |
|-------|-------|
| **Created** | Automatically for agent project context |
| **Last Updated** | 2026-12-20 (v0.1.6: Linux release workflow) |
| **Status** | ✅ Active project info for future interactions |
| **P2P Status** | ✅ Peer discovery, keepalive, heartbeat, dial guards, reconnect sweep, serial chunked file sync, and REST monitoring API implemented |

---

> **Note:** All source code should be implemented and commented in English.  
> This document ensures future agents can work without re-reading the entire project. 🚀