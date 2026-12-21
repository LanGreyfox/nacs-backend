# Network Attached Client Storage Backend — NACS

<p align="center">
  <img src="icon.svg" alt="NACS networked storage" width="128">
</p>

[![CI](https://github.com/LanGreyfox/nacs-backend/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/LanGreyfox/nacs-backend/actions/workflows/ci.yml)

This repository contains a WebDAV server built with dav-server and Tokio.

The server also persists WebDAV file events to SQLite through a background worker.
Its P2P layer lets multiple NACS nodes discover one another on the local network
and replicate file and folder changes between them. Nodes exchange manifests
and pull file contents on demand using **serial chunked requests** (one file at
a time globally, FIFO queue, streamed in 1 MiB chunks).

## Requirements

- For building from source: Rust (cargo) toolchain.
- For release binaries: a compatible Linux system (see below).

## Linux releases

[GitHub Releases](https://github.com/LanGreyfox/nacs-backend/releases) provides
binaries for x86_64, aarch64 (64-bit ARM), and armv7 (32-bit ARM hard-float).
Choose a `gnu` binary for a compatible glibc-based distribution or a `musl`
binary for static linking. GNU builds require a sufficiently recent glibc.

Download the binary for your target and `SHA256SUMS` from the same release.
For example, for x86_64 GNU on version 0.1.6:

```bash
grep '  nacs-backend-0.1.6-x86_64-linux-gnu$' SHA256SUMS | sha256sum -c
chmod +x nacs-backend-0.1.6-x86_64-linux-gnu
WEBDAV_USER="youruser" WEBDAV_PASS="yourpassword" ./nacs-backend-0.1.6-x86_64-linux-gnu
```

The web UI is embedded in each binary; no separate download is required.
An external `./web` directory or `WEB_DIR` can override the embedded UI.

The release workflow runs on pushes to `main`. If no release exists for the
version in `Cargo.toml`, it builds all six binaries and publishes them with
checksums and notes from `CHANGELOG.md`. An existing release is
left unchanged. If a failed publication leaves a draft release, review or
remove the draft before rerunning the workflow. The workflow needs Actions
permission to write repository contents and create release tags.

## Project layout

- `src/main.rs` — binary entry point and startup wiring
- `src/api.rs` — REST monitoring API for health, sync status, peers, and file manifests
- `src/webdav.rs` — WebDAV request handling, auth, and event mapping
- `src/tls.rs` — TLS configuration, self-signed certificate generation, and TLS listener
- `src/db.rs` — SQLite persistence layer and background worker
- `src/file_index.rs` — indexed REST file listing and background reconciliation
- `src/p2p.rs` — libp2p discovery, heartbeat, and peer connection lifecycle
- `src/sync.rs` — P2P file replication protocol, manifest diffing, and **serial chunked transfers**
- `build.rs` — validates `web/index.html` and tracks changes to the embedded web UI
- `tests/webdav_tests.rs` — WebDAV helper tests
- `tests/db_tests.rs` — SQLite persistence integration tests
- `tests/p2p_tests.rs` — P2P identity/discovery helper tests
- `tests/sync_tests.rs` — P2P sync protocol and chunk transfer tests
- `tests/tls_tests.rs` — self-signed certificate generation and TLS handshake tests

## Default configuration

- Default WebDAV listening address: `https://127.0.0.1:4918`
- Default REST API listening address: `https://127.0.0.1:3000`
- Default P2P listening port: `4001`
- Data directory: `./data` (created automatically)
- SQLite directory: `./sqlite` (created automatically)

The SQLite database file is stored as `./sqlite/webdav.db`.
The automatically generated local TLS CA certificate is stored as `./sqlite/tls_cert.pem`; the signed server certificate and key are stored as `./sqlite/tls_server_cert.pem` and `./sqlite/tls_server_key.pem`, and the CA key as `./sqlite/tls_key.pem`.
The persistent P2P identity key is stored in `./sqlite/`.
By default port `4001` uses `./sqlite/p2p_identity.key`; other P2P ports use `./sqlite/p2p_identity-<port>.key` so multiple local nodes do not share the same PeerId.

You can override host and port with environment variables:

- `WEBDAV_HOST` — bind host/IP for the WebDAV server (default: `127.0.0.1`)
- `WEBDAV_PORT` — WebDAV bind port (default: `4918`)
- `API_HOST` — bind host/IP for the REST API (default: `127.0.0.1`)
- `API_PORT` — REST API bind port (default: `3000`)
- `P2P_PORT` — libp2p listen port (default: `4001`)
- `P2P_SYNC_PIPELINE_DEPTH` — chunk requests in flight for large files
  (default: `2`, allowed: `1..=4`)
- `P2P_SYNC_MAX_INBOUND_CHUNKS` — globally prepared inbound chunk responses
  (default: `2`, allowed: `1..=4`)
- `WEB_DIR` — optional directory overriding the embedded web UI (default: `./web`)
- `TLS_ENABLED` — enable HTTPS on both listeners (default: `true`; set to `false`, `0`, `no`, or `off` for plain HTTP)
- `TLS_CERT` / `TLS_KEY` — optional PEM certificate and private key paths; both must be set together and disable automatic self-signed generation
- `TLS_HOSTNAMES` — comma-separated additional hostnames/IPs to include in the SAN list when generating a self-signed certificate

**Sync configuration:**
- Chunk size: **1 MiB** (1048576 bytes) — hardcoded in `sync.rs`, not configurable via env var
- Serial mode: **always enabled** — one file transfer at a time globally, FIFO queue
- Pipelining: enabled only for files larger than 2 MiB, with bounded chunk requests
- Maximum prepared inbound chunk payload with defaults: **2 MiB**
- Sync request timeout: **30 minutes** (for large file transfers)
- Idle connection timeout: **5 minutes** (to allow slow chunk transfers)
- Max response size: **200 MB**

## Authentication

This server enforces HTTP Basic Authentication for WebDAV requests. Credentials are read from environment variables at startup:

- `WEBDAV_USER` — username
- `WEBDAV_PASS` — password

The server expects these variables to be set; it exits with an error if either is missing.

The server allows unauthenticated `OPTIONS` requests, while all other WebDAV methods require Basic Authentication.

## TLS / transport encryption

Both the REST API and WebDAV listeners use HTTPS by default. On first startup,
when no `TLS_CERT`/`TLS_KEY` pair is configured, the server generates a local
CA certificate and a server certificate signed by that CA:

- `./sqlite/tls_cert.pem` — local CA certificate (`CA:TRUE`, valid 10 years);
  **import this file into the trusted root certificate store**
- `./sqlite/tls_key.pem` — CA private key (mode `0600`)
- `./sqlite/tls_server_cert.pem` — server certificate signed by the local CA
  (valid 825 days, signed with the SANs below)
- `./sqlite/tls_server_key.pem` — server private key (mode `0600`)

The server certificate includes `localhost`, `127.0.0.1`, `::1`, the configured
bind hosts (`WEBDAV_HOST` / `API_HOST`), the system hostname, and any entries
from `TLS_HOSTNAMES` in its subject alternative names. Because it is signed by
the local CA, importing `./sqlite/tls_cert.pem` into the operating system or
browser trust store makes HTTPS connections valid without warnings, provided
the accessed hostname or IP address is present in the SAN list (add LAN IPs via
`TLS_HOSTNAMES` if you do not bind to them directly). Clients can alternatively
trust the CA explicitly (`curl --cacert ./sqlite/tls_cert.pem ...`) or accept
the certificate warning. The private keys are never served by the API or
WebDAV listeners.

Existing certificate files are reused across restarts. Certificates from
earlier builds (without a separate CA/server pair) are detected and replaced
automatically on startup. To rotate all certificates, delete the four files
above and restart; clients must then trust the new `tls_cert.pem` again.

To use an existing certificate and key instead, set `TLS_CERT` and `TLS_KEY`.
Setting `TLS_ENABLED=false` disables TLS and restores plain HTTP on both
listeners for backwards compatibility.

## REST API

The service starts a second HTTPS listener for monitoring and inspection. This REST API is independent from the WebDAV endpoint and is used to check peer state, sync status, and the current manifest.

### Authentication

The REST API uses the same Basic Auth credentials as the WebDAV backend:

- `WEBDAV_USER`
- `WEBDAV_PASS`

The `/health` route is public. All other API routes require Basic Auth.

### Endpoints

- `GET /health` — returns service health, version, and uptime.
- `GET /api/v1/status` — exposes current sync status and active transfer details.
- `GET /api/v1/peers` — lists connected peers with pagination support (`limit`, `offset`).
- `GET /api/v1/files` — lists the current manifest and tombstones with optional filters (`limit`, `offset`, `kind`, `path_prefix`).

The files endpoint retains its existing response format and pagination rules:
resources come first, followed by tombstones; `kind` filters only resources.
It reads an indexed SQLite view instead of scanning the file tree per request.
The first request after startup waits for a complete initial scan. WebDAV and
P2P events update affected entries as they are recorded; a background scan
reconciles external filesystem changes every 60 seconds after the preceding
scan finishes. Directory-level changes may therefore take until reconciliation
to appear in full. Checksums for externally discovered files are reused when
their size and modification time are unchanged.

An initial scan failure is logged and returns HTTP 500; a later failure is
logged and leaves the last complete view available until a retry succeeds.
The P2P manifest still uses its existing scan and reconciliation path.

For a manual baseline, `cargo test --release --test api_tests
benchmark_large_file_listing -- --ignored --nocapture` creates 100,000 empty
files in the system temporary directory and reports initial scan and warm page
latencies. Run representative additional tests on the target Pi and storage:
the benchmark does not include network, concurrent writes, large file contents,
or a persistent SD-card workload.

Example responses:

```json
{
  "status": "ok",
  "version": "0.1.7",
  "uptime_seconds": 123
}
```

```json
{
  "sync": {
    "is_active": true,
    "current_transfer": {
      "path": "example.bin",
      "peer_id": "12D3KooW...",
      "event_kind": "create",
      "progress_bytes": 524288,
      "total_bytes": 1048576,
      "username": "alice",
      "pending_chunks": 2,
      "pipeline_depth": 2,
      "retry_count": 0,
      "throughput_bytes_per_sec": 8388608
    },
    "queue_length": 2
  },
  "peers_connected": 3
}
```

The API is started from `main.rs` alongside the WebDAV server, and it queries the P2P worker to surface the active status without exposing direct P2P internals to the WebDAV layer.

### Web UI

The REST API listener serves the Vue web application embedded in the binary.
If `WEB_DIR` (default: `./web`) contains `index.html`, its files override the
embedded UI; otherwise the embedded UI is used and the missing file is logged.
The web UI is served without authentication; API endpoints retain their
authentication rules. Client-side routes fall back to `index.html`, while
unknown `/api/...` GET routes return 404. Building from source requires the
complete built frontend in `web/`, including `index.html`.

With the default API settings, open `https://127.0.0.1:3000/` to access the UI.

## Persistence

WebDAV file events are written to SQLite in the background after a request has been handled.

The database stores:

- the current resource state in `resources`
- deleted or replaced resources in `resource_archive`
- the append-only event history in `events`

Each stored record includes the current folder, whether the resource is a file or folder, and a checksum for files.

## P2P behavior

- Discovery uses mDNS on the local network.
- Transport uses TCP with Noise encryption and Yamux multiplexing.
- The transport is encrypted, but peers are not yet mutually authenticated.
- Swarm idle timeout is set to 300 seconds.
- Ping heartbeat runs every 10 seconds with an 8-second timeout.
- mDNS queries run approximately every 15 seconds; local advertisements use a 60-second record TTL. Remote peers can advertise a different TTL.
- A custom keepalive behaviour is enabled so established connections stay open even though ping streams are excluded from keepalive in this libp2p version.

## P2P sync

- Nodes exchange a manifest that includes live resources and tombstones.
- Sync decisions are made with last-write-wins timestamp comparison.
- File contents are pulled on demand through `FetchFile` requests and `FetchFileChunk`/`FileChunk` responses (chunked streaming).
- Transfers use **1 MiB chunks** (hardcoded) and are verified with CRC32 before the file is materialized locally.
- **Serial mode is always enabled**: only one file transfer at a time globally, FIFO queue.
- Files larger than 2 MiB use a bounded sliding window of chunk requests. The
  default window is two chunks, reducing request/response roundtrips on large
  files without starting another file transfer.
- Out-of-order chunk responses are buffered only inside that small window and
  are written to the temporary file in offset order.
- Incoming chunk reads are prepared outside the P2P event loop. A separate
  global limit bounds pending chunk tasks and payload memory, while WebDAV,
  heartbeats, discovery, and status queries remain responsive.
- Invalid chunks, checksum failures, timeouts, and I/O errors discard the active
  window and retry the transfer from the beginning. The temporary file is never
  published before successful CRC32 verification.
- The wire protocol uses libp2p request-response with CBOR encoding under `/nacs-backend/sync/1`.

This keeps the sync path bounded in memory and avoids eager pushes of file bytes.

File and manifest preparation runs separately from the P2P event loop, so
heartbeat and status requests can continue while preparation is in progress.
CRC32 calculations are limited to one at a time across WebDAV announcements,
file requests, and database scans. WebDAV change notifications are processed
in order through a bounded queue; when the queue is full, further WebDAV
changes wait for space. The sender still reads a file again when a peer
requests it: a stored checksum cannot safely prove that an externally
modifiable file has not changed. Checksum operations taking at least one
second log their total and worker durations.

Current failure/reconnect semantics:

- On heartbeat failure, the affected connection is closed. A peer remains active while another connection to it is open; transfers are canceled only when its last connection closes.
- Discovered peers remain eligible for reconnect attempts while at least one of their mDNS addresses remains valid, even if discovery happened while they were already connected.
- Every 5 seconds, the node retries peers that are discovered but neither connected nor already being dialed. A new mDNS discovery also starts an immediate dial attempt.
- When all mDNS addresses for a peer expire, it is removed from the reconnect candidates; it can be dialed again if it is discovered later.
- Active transfers retry up to 3 times on checksum mismatch or failure before moving to the next queued file.

## Build & Run

Set your credentials and start the server:

```bash
export WEBDAV_USER="youruser"
export WEBDAV_PASS="yourpassword"
export WEBDAV_HOST="127.0.0.1"
export WEBDAV_PORT="4918"
export API_HOST="127.0.0.1"
export API_PORT="3000"
export P2P_PORT="4001"
cargo run
```

If `P2P_PORT` is not set, the application listens on `4001`.

Chunk size, serial mode, and timeouts remain fixed defaults. The large-file
pipeline depth and inbound chunk limit are configurable — see "Default
configuration" above.

## Multi-instance example (3 nodes)

Start three instances in separate terminals so each node has unique WebDAV and P2P ports:

Terminal 1:

```bash
WEBDAV_USER="youruser" WEBDAV_PASS="yourpassword" WEBDAV_HOST="127.0.0.1" WEBDAV_PORT="4918" P2P_PORT="4001" cargo run
```

Terminal 2:

```bash
WEBDAV_USER="youruser" WEBDAV_PASS="yourpassword" WEBDAV_HOST="127.0.0.1" WEBDAV_PORT="4919" P2P_PORT="4002" cargo run
```

Terminal 3:

```bash
WEBDAV_USER="youruser" WEBDAV_PASS="yourpassword" WEBDAV_HOST="127.0.0.1" WEBDAV_PORT="4920" P2P_PORT="4003" cargo run
```

For Raspberry Pi 2 or other low-memory devices, the conservative pipeline
profile is the default (1 MiB chunks, one file at a time, two requests in
flight, at most two inbound chunks prepared):

```bash
cargo run
```

Expected behavior:

- Every instance logs its own peer ID (`p2p node started: ...`).
- Every instance logs discovered peers (`new node discovered: <peer_id>`).
- With one single instance running, discovery stays idle without errors (0 neighbors).
- Make sure each node uses a different `P2P_PORT`; the identity key path is derived from that port so peers do not collide on the same checkout.

On first start the application creates `./sqlite/webdav.db` automatically.
On later starts, the existing database is reused.

You can also build first and run the binary:

```bash
cargo build --release
./target/release/nacs-backend
```

Linux Dolphin example URL:

- `webdav://127.0.0.1:4918/`
- If `localhost` resolves to IPv6 first in your environment, prefer `127.0.0.1` unless you bind `WEBDAV_HOST` to an IPv6 address.

## Notes

- The Basic Auth header is parsed as standard HTTP Basic Auth (`Authorization: Basic <base64(user:pass)>`) and then compared to `WEBDAV_USER`/`WEBDAV_PASS`.
- SQLite writes are handled by a dedicated background worker, so the WebDAV request path stays responsive.
- Checksum values are computed for files and stored in the database.
- P2P sync currently replicates file and folder state by exchanging manifests and pulling content only when needed, using **serial chunked transfers (1 MiB chunks, one file at a time)**.
- Large-file transfers use bounded pipelining while retaining one active file
  and the existing `/nacs-backend/sync/1` wire protocol.
- `/api/v1/status` reports the active pipeline depth, pending chunks, retry
  count, and current average throughput in addition to transfer progress.
- For P2P, encryption is enabled at the transport layer, but mutual peer authentication is still a planned enhancement.
- If you prefer a different behavior (for example: allow missing credentials, read from a config file, or support multiple users), I can update the implementation accordingly.

## License

No license specified in this repository.
