# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.2.0] - 2026-12-27

### Added

- Added an NACS SVG application icon and referenced it in the web interface.

### Changed

- Updated the web interface with a redesigned UI.
- Bumped the project version to 0.2.0.

## [0.1.7] - 2026-12-21

### Added

- Automatic TLS certificate generation on startup, with HTTPS enabled for the
  REST API and WebDAV listeners. A local CA certificate (`./sqlite/tls_cert.pem`,
  `CA:TRUE`, valid 10 years) signs a server certificate
  (`./sqlite/tls_server_cert.pem`, valid 825 days) stored alongside their
  private keys (`./sqlite/tls_key.pem`, `./sqlite/tls_server_key.pem`, mode
  `0600`). Import the CA certificate into the trusted root certificate store to
  validate connections. `TLS_CERT`/`TLS_KEY`, `TLS_HOSTNAMES`, and
  `TLS_ENABLED` environment variables allow custom certificates, extra SANs, or
  disabling TLS. Legacy single self-signed certificates are regenerated
  automatically and IP addresses are no longer split into bogus DNS SANs.

### Changed

- Bumped the project version to 0.1.7.

## [0.1.6] - 2026-12-20

### Added

- Automated GitHub Releases with Linux binaries for x86_64, aarch64, and
  armv7 using GNU and musl targets, and SHA-256 checksums.
- Embedded the web UI in the binary, with optional external directory override.
- Release notes extracted from the corresponding changelog section.

### Changed

- Release asset names omit the Rust target's `unknown` vendor segment (for
  example `nacs-backend-0.1.6-x86_64-linux-gnu`).
- Bumped the project version to 0.1.6.

### Fixed

- Bundle SQLite in the binary so Linux release builds do not require a system
  `libsqlite3` development package.

## [0.1.5] - 2026-12-10

### Fixed

- Remove the descendants of a deleted collection from the resource index and the
  REST file listing, so folders deleted over WebDAV no longer stay visible.
  Deleted descendants are archived and become tombstones for P2P reconciliation.
- Skip indexed folders that no longer exist on disk when building the manifest
  instead of publishing them as live resources.

## [0.1.4] - 2026-12-06

### Changed

- Serve paginated file listings from an indexed SQLite view, with background
  filesystem reconciliation and incremental event updates. The REST response
  format and pagination rules remain unchanged.
- Wait for the first complete file index before serving file listings; external
  filesystem changes are reflected after background reconciliation.

## [0.1.3] - 2026-12-05

### Added

- Logout button in frontend

### Changed

- Added bounded chunk pipelining for files larger than 2 MiB while retaining
  the global one-file-at-a-time FIFO transfer model.
- Moved inbound chunk preparation out of the P2P event loop and bounded active
  chunk jobs and payload memory for low-powered devices. Chunk requests that
  exceed active capacity are held in a bounded queue instead of being reported
  as missing files.
- Added configurable large-file pipeline depth and inbound chunk limits, plus
  pending-chunk, retry, and throughput diagnostics in the status API.

### Fixed

- Track outbound transfer requests so delayed responses and request failures
  cannot affect a later retry or another queued file.
- Apply the existing bounded retry behavior when temporary-file initialization
  or chunk I/O fails.

## [0.1.2] - 2026-11-16

### Changed

- Moved file and manifest preparation out of the P2P event loop so it can continue processing heartbeats and status queries during long-running operations.
- Limited concurrent checksum calculations and pending P2P preparation requests to reduce resource pressure on low-powered devices.
- Processed WebDAV change notifications in order through a bounded queue and added timing logs for slow checksum operations.

### Fixed

- Reject invalid or incomplete file chunks and retry the transfer instead of publishing an incomplete file.
- Cancel pending file preparation when a peer disconnects and avoid sending an empty manifest when preparation fails.

## [0.1.1] - 2026-11-07

### Changed

- Updated dependencies:
  - `axum` 0.7 → 0.8.9
  - `tower-http` 0.5 → 0.7.1
  - `libp2p` 0.56.0 → 0.57.1
  - `rusqlite` 0.40.1 → 0.41.1
  - `tokio` 1.52.3 → 1.54.1
  - `hyper` 1.10.1 → 1.12.0
  - `hyper-util` 0.1 → 0.1.21
  - `base64` 0.21 → 0.23.1
  - `crc32fast` 1.4 → 1.5.4
  - `serde` 1 → 1.0.229
  - `serde_json` 1 → 1.0.154
  - `chrono` 0.4 → 0.4.45
  - `tracing` 0.1 → 0.1.44
  - `tower` (dev-dependency) 0.5 → 0.5.3
- Migrated the REST API 404 fallback route to the axum 0.8 path syntax (`/api/{*rest}` instead of `/api/*rest`).
- Reduced the mDNS query interval to approximately 15 seconds and the local advertisement TTL to 60 seconds for faster peer rediscovery.

### Fixed

- Corrected reconnect handling for peers discovered while connected and peers with multiple mDNS addresses.
- Close the affected connection on heartbeat failure and keep peers active until their last connection closes.
- Resume the next queued file transfer for its correct peer when a disconnected peer's transfers are canceled.

### Removed

- Unused `sha2` dependency (checksums have been based on CRC32 since #3).

## [0.1.0] - 2026-10-30

### Added

- WebDAV server built on `dav-server` with local filesystem storage, HTTP Basic Auth (`WEBDAV_USER` / `WEBDAV_PASS`), and unauthenticated `OPTIONS` support.
- SQLite persistence layer with a background worker storing current resources, archived resources, and the WebDAV event history.
- P2P peer discovery via libp2p (mDNS) with encrypted TCP transport (Noise + Yamux), persistent peer identity, heartbeat pings, keepalive behaviour, and automatic reconnects.
- P2P file replication protocol (`/nacs-backend/sync/1`): manifest reconciliation and serial chunked pull transfers (FIFO queue, 1 MiB chunks, CRC32 verification, up to 3 retries).
- REST monitoring API with Basic Auth: `/health` (public), `/api/v1/status`, `/api/v1/peers`, and `/api/v1/files`.
- Optional public web UI (static Vue build) served from `WEB_DIR` on the REST API port with SPA fallback.
- CI workflow for building and testing the project.
