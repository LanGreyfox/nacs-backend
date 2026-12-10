use std::{
    collections::{HashMap, HashSet},
    fs,
    io::{self, Read},
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crc32fast::Hasher;
use rusqlite::{Connection, OptionalExtension, params};
use tokio::sync::{Semaphore, mpsc, oneshot};

const DB_FILENAME: &str = "webdav.db";
pub(crate) static CHECKSUM_LOCK: Mutex<()> = Mutex::new(());
pub(crate) static ASYNC_CHECKSUM_LIMIT: Semaphore = Semaphore::const_new(1);
#[cfg(test)]
pub(crate) static CHECKSUM_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum EventKind {
    Created,
    Edited,
    Deleted,
    Renamed,
    Moved,
    Copied,
    DirCreated,
}

impl EventKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Created => "created",
            Self::Edited => "edited",
            Self::Deleted => "deleted",
            Self::Renamed => "renamed",
            Self::Moved => "moved",
            Self::Copied => "copied",
            Self::DirCreated => "dir_created",
        }
    }

    pub(crate) fn from_storage(value: &str) -> Option<Self> {
        match value {
            "created" => Some(Self::Created),
            "edited" => Some(Self::Edited),
            "deleted" => Some(Self::Deleted),
            "renamed" => Some(Self::Renamed),
            "moved" => Some(Self::Moved),
            "copied" => Some(Self::Copied),
            "dir_created" => Some(Self::DirCreated),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct EventEnvelope {
    pub event_kind: EventKind,
    pub source_path: String,
    pub destination_path: Option<String>,
    pub checksum: Option<String>,
    pub method: String,
    pub status_code: u16,
    pub username: String,
}

/// A single currently-live resource, as reported to peers during manifest exchange.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ManifestEntry {
    pub resource_path: String,
    pub resource_kind: String,
    pub checksum: Option<String>,
    pub size: u64,
    pub updated_at: String,
}

/// A tombstone for a path that used to exist but was deleted and has not
/// been recreated since. Derived from `resource_archive` rows whose path is
/// no longer present in `resources`.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TombstoneEntry {
    pub resource_path: String,
    pub deleted_at: String,
}

/// Full snapshot of a node's known resource state, exchanged with peers to
/// drive initial reconciliation.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct Manifest {
    pub resources: Vec<ManifestEntry>,
    pub tombstones: Vec<TombstoneEntry>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ResourceKind {
    File,
    Folder,
}

impl ResourceKind {
    fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Folder => "folder",
        }
    }
}

#[derive(Debug, Clone)]
struct ResourceRow {
    id: i64,
    resource_path: String,
    current_folder: String,
    resource_kind: ResourceKind,
    checksum: Option<String>,
    checksum_algorithm: String,
}

#[derive(Clone, Debug)]
pub struct Database {
    tx: mpsc::UnboundedSender<Command>,
    index: Arc<OnceLock<crate::file_index::FileIndex>>,
    db_path: PathBuf,
    data_dir: PathBuf,
}

enum Command {
    Record(EventEnvelope),
    Manifest(oneshot::Sender<Result<Manifest, String>>),
    Barrier(oneshot::Sender<()>),
}

impl Database {
    pub async fn open(base_dir: impl AsRef<Path>, data_dir: impl AsRef<Path>) -> io::Result<Self> {
        let base_dir = base_dir.as_ref().to_path_buf();
        let data_dir = data_dir.as_ref().to_path_buf();
        tokio::fs::create_dir_all(&base_dir).await?;

        let db_path = base_dir.join(DB_FILENAME);
        let (tx, rx) = mpsc::unbounded_channel();
        let (ready_tx, ready_rx) = oneshot::channel();

        let worker_db_path = db_path.clone();
        let worker_data_dir = data_dir.clone();
        thread::spawn(move || run_worker(worker_db_path, worker_data_dir, rx, ready_tx));

        match ready_rx.await {
            Ok(Ok(())) => Ok(Self {
                tx,
                index: Arc::new(OnceLock::new()),
                db_path,
                data_dir,
            }),
            Ok(Err(err)) => Err(io::Error::other(err)),
            Err(_) => Err(io::Error::other("sqlite worker failed to initialize")),
        }
    }

    pub fn record(&self, event: EventEnvelope) {
        let _ = self.tx.send(Command::Record(event));
    }

    /// Fetches a full snapshot of currently-live resources plus tombstones
    /// for paths that were deleted and not recreated since. Used to drive
    /// initial reconciliation with a newly discovered peer.
    pub async fn manifest(&self) -> io::Result<Manifest> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(Command::Manifest(reply_tx))
            .map_err(|_| io::Error::other("sqlite worker has shut down"))?;

        match reply_rx.await {
            Ok(Ok(manifest)) => Ok(manifest),
            Ok(Err(err)) => Err(io::Error::other(err)),
            Err(_) => Err(io::Error::other("sqlite worker dropped manifest request")),
        }
    }

    pub(crate) async fn files(
        &self,
        limit: usize,
        offset: usize,
        kind: String,
        prefix: String,
    ) -> io::Result<crate::file_index::FilePage> {
        if self.index.get().is_none() {
            let (tx, rx) = oneshot::channel();
            self.tx
                .send(Command::Barrier(tx))
                .map_err(|_| io::Error::other("sqlite worker has shut down"))?;
            rx.await
                .map_err(|_| io::Error::other("sqlite worker dropped index barrier"))?;
        }
        let index = self.index.get_or_init(|| {
            crate::file_index::FileIndex::start(self.db_path.clone(), self.data_dir.clone())
        });
        index.page(limit, offset, kind, prefix).await
    }
}

fn run_worker(
    db_path: PathBuf,
    data_dir: PathBuf,
    mut rx: mpsc::UnboundedReceiver<Command>,
    ready_tx: oneshot::Sender<Result<(), String>>,
) {
    let mut conn = match Connection::open(&db_path) {
        Ok(conn) => conn,
        Err(err) => {
            let _ = ready_tx.send(Err(err.to_string()));
            return;
        }
    };

    if let Err(err) = init_schema(&mut conn) {
        let _ = ready_tx.send(Err(err.to_string()));
        return;
    }

    let _ = ready_tx.send(Ok(()));

    while let Some(command) = rx.blocking_recv() {
        match command {
            Command::Record(event) => {
                if let Err(err) = apply_event(&mut conn, &data_dir, event) {
                    eprintln!("failed to persist webdav event: {err}");
                }
            }
            Command::Manifest(reply_tx) => {
                if reply_tx.is_closed() {
                    continue;
                }
                let result = build_manifest(&conn, &data_dir).map_err(|err| err.to_string());
                let _ = reply_tx.send(result);
            }
            Command::Barrier(reply_tx) => {
                let _ = reply_tx.send(());
            }
        }
    }
}

fn init_schema(conn: &mut Connection) -> rusqlite::Result<()> {
    conn.busy_timeout(Duration::from_secs(5))?;
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "foreign_keys", "ON")?;

    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS resources (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            resource_path TEXT NOT NULL UNIQUE,
            current_folder TEXT NOT NULL,
            resource_kind TEXT NOT NULL CHECK (resource_kind IN ('file', 'folder')),
            checksum TEXT NULL,
            checksum_algorithm TEXT NOT NULL DEFAULT 'crc32',
            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            last_event_type TEXT NOT NULL,
            last_method TEXT NOT NULL,
            last_status_code INTEGER NOT NULL,
            username TEXT NULL
        );

        CREATE TABLE IF NOT EXISTS resource_archive (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            resource_path TEXT NOT NULL,
            current_folder TEXT NOT NULL,
            resource_kind TEXT NOT NULL CHECK (resource_kind IN ('file', 'folder')),
            checksum TEXT NULL,
            checksum_algorithm TEXT NOT NULL DEFAULT 'crc32',
            archived_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            archived_reason TEXT NOT NULL CHECK (archived_reason IN ('delete', 'move', 'copy_replace')),
            deleted_by_event_type TEXT NOT NULL,
            deleted_method TEXT NOT NULL,
            deleted_status_code INTEGER NOT NULL,
            username TEXT NULL,
            source_resource_id INTEGER NULL,
            replacement_resource_id INTEGER NULL
        );

        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            occurred_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
            event_type TEXT NOT NULL CHECK (event_type IN ('created', 'edited', 'deleted', 'renamed', 'moved', 'copied', 'dir_created')),
            source_path TEXT NOT NULL,
            destination_path TEXT NULL,
            current_folder TEXT NOT NULL,
            resource_kind TEXT NOT NULL CHECK (resource_kind IN ('file', 'folder')),
            checksum TEXT NULL,
            checksum_algorithm TEXT NOT NULL DEFAULT 'crc32',
            method TEXT NOT NULL,
            status_code INTEGER NOT NULL,
            username TEXT NULL,
            source_resource_id INTEGER NULL,
            archive_resource_id INTEGER NULL
        );

        CREATE INDEX IF NOT EXISTS idx_resources_current_folder ON resources(current_folder);
        CREATE INDEX IF NOT EXISTS idx_resources_kind ON resources(resource_kind);
        CREATE INDEX IF NOT EXISTS idx_resources_last_event_type ON resources(last_event_type);
        CREATE INDEX IF NOT EXISTS idx_resource_archive_path ON resource_archive(resource_path);
        CREATE INDEX IF NOT EXISTS idx_resource_archive_archived_at ON resource_archive(archived_at);
        CREATE INDEX IF NOT EXISTS idx_resource_archive_reason ON resource_archive(archived_reason);
        CREATE INDEX IF NOT EXISTS idx_events_source_path ON events(source_path);
        CREATE INDEX IF NOT EXISTS idx_events_destination_path ON events(destination_path);
        CREATE INDEX IF NOT EXISTS idx_events_current_folder ON events(current_folder);
        CREATE INDEX IF NOT EXISTS idx_events_occurred_at ON events(occurred_at);
        CREATE INDEX IF NOT EXISTS idx_events_event_type ON events(event_type);
        CREATE TABLE IF NOT EXISTS api_resources (
            resource_path TEXT PRIMARY KEY,
            resource_kind TEXT NOT NULL,
            checksum TEXT,
            size INTEGER NOT NULL,
            updated_at TEXT NOT NULL
        ) WITHOUT ROWID;
        CREATE INDEX IF NOT EXISTS idx_api_resources_kind_path
            ON api_resources(resource_kind, resource_path);
        CREATE TABLE IF NOT EXISTS api_tombstones (
            resource_path TEXT PRIMARY KEY,
            deleted_at TEXT NOT NULL
        ) WITHOUT ROWID;
        "#,
    )
}

fn build_manifest(conn: &Connection, data_dir: &Path) -> rusqlite::Result<Manifest> {
    build_manifest_inner(conn, data_dir, None).map_err(|err| match err {
        ManifestError::Sql(err) => err,
        ManifestError::Io(err) => rusqlite::Error::ToSqlConversionFailure(Box::new(err)),
    })
}

#[derive(Debug)]
pub(crate) enum ManifestError {
    Sql(rusqlite::Error),
    Io(io::Error),
}

impl From<rusqlite::Error> for ManifestError {
    fn from(err: rusqlite::Error) -> Self {
        Self::Sql(err)
    }
}

impl std::fmt::Display for ManifestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Sql(err) => err.fmt(f),
            Self::Io(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for ManifestError {}

pub(crate) fn build_index_manifest(
    conn: &Connection,
    data_dir: &Path,
    cache: &HashMap<String, ManifestEntry>,
) -> Result<Manifest, ManifestError> {
    build_manifest_inner(conn, data_dir, Some(cache))
}

fn build_manifest_inner(
    conn: &Connection,
    data_dir: &Path,
    cache: Option<&HashMap<String, ManifestEntry>>,
) -> Result<Manifest, ManifestError> {
    let mut resources_stmt = conn.prepare(
        r#"
        SELECT resource_path, resource_kind, checksum, updated_at
        FROM resources
        "#,
    )?;
    let rows = resources_stmt.query_map([], |row| {
        let resource_path: String = row.get(0)?;
        let resource_kind: String = row.get(1)?;
        let checksum: Option<String> = row.get(2)?;
        let updated_at: String = row.get(3)?;
        Ok((resource_path, resource_kind, checksum, updated_at))
    })?;
    let mut resources = Vec::new();
    for row in rows {
        let (resource_path, resource_kind, checksum, updated_at) = row?;
        let size = if resource_kind == "folder" {
            match fs::metadata(resource_fs_path(data_dir, &resource_path)) {
                Ok(metadata) if metadata.is_dir() => 0,
                Ok(_) => continue,
                Err(err) if err.kind() == io::ErrorKind::NotFound => continue,
                Err(err) if cache.is_some() => return Err(ManifestError::Io(err)),
                Err(err) => {
                    eprintln!("failed to inspect folder {resource_path} for manifest: {err}");
                    continue;
                }
            }
        } else {
            match file_size(data_dir, &resource_path) {
                Ok(size) => size,
                Err(err) if cache.is_some() && err.kind() != io::ErrorKind::NotFound => {
                    return Err(ManifestError::Io(err));
                }
                Err(_) => continue,
            }
        };
        resources.push(ManifestEntry {
            resource_path,
            resource_kind,
            checksum,
            size,
            updated_at,
        });
    }

    let mut seen_paths = resources
        .iter()
        .map(|entry| entry.resource_path.clone())
        .collect::<HashSet<_>>();
    if let Err(err) = scan_data_dir(data_dir, data_dir, &mut resources, &mut seen_paths, cache) {
        if cache.is_some() {
            return Err(ManifestError::Io(err));
        }
        eprintln!("failed to scan data directory for manifest reconciliation: {err}");
    }

    let mut tombstones_stmt = conn.prepare(
        r#"
        SELECT resource_path, MAX(archived_at)
        FROM resource_archive
        WHERE archived_reason = 'delete'
          AND resource_path NOT IN (SELECT resource_path FROM resources)
        GROUP BY resource_path
        "#,
    )?;
    let tombstones = tombstones_stmt
        .query_map([], |row| {
            Ok(TombstoneEntry {
                resource_path: row.get(0)?,
                deleted_at: row.get(1)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;

    Ok(Manifest {
        resources,
        tombstones,
    })
}

pub(crate) fn file_size(data_dir: &Path, webdav_path: &str) -> io::Result<u64> {
    let metadata = fs::metadata(resource_fs_path(data_dir, webdav_path))?;
    Ok(metadata.len())
}

fn resource_fs_path(data_dir: &Path, webdav_path: &str) -> PathBuf {
    let decoded = percent_decode_lossy(webdav_path);
    data_dir.join(decoded.trim_start_matches('/'))
}

fn percent_decode_lossy(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hi = hex_value(bytes[i + 1]);
            let lo = hex_value(bytes[i + 2]);
            if let (Some(hi), Some(lo)) = (hi, lo) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn is_sync_temp_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.contains(".p2p-tmp"))
}

fn scan_data_dir(
    data_dir: &Path,
    current_dir: &Path,
    resources: &mut Vec<ManifestEntry>,
    seen_paths: &mut HashSet<String>,
    cache: Option<&HashMap<String, ManifestEntry>>,
) -> io::Result<()> {
    if is_sync_temp_path(current_dir) {
        return Ok(());
    }

    let metadata = fs::metadata(current_dir)?;
    let relative_path = current_dir
        .strip_prefix(data_dir)
        .unwrap_or_else(|_| Path::new(""));
    let resource_path = webdav_path(relative_path);

    if metadata.is_dir() {
        if seen_paths.insert(resource_path.clone()) {
            resources.push(ManifestEntry {
                resource_path: resource_path.clone(),
                resource_kind: "folder".to_string(),
                checksum: None,
                size: 0,
                updated_at: updated_at_for_path(current_dir),
            });
        }

        for entry in fs::read_dir(current_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path == current_dir {
                continue;
            }
            scan_data_dir(data_dir, &path, resources, seen_paths, cache)?;
        }
    } else if metadata.is_file() && seen_paths.insert(resource_path.clone()) {
        let updated_at = updated_at_for_path(current_dir);
        let cached = cache
            .and_then(|entries| entries.get(&resource_path))
            .filter(|entry| {
                entry.updated_at == updated_at
                    && entry.size == metadata.len()
                    && entry.checksum.is_some()
            });
        let (checksum, size) = if let Some(entry) = cached {
            (entry.checksum.clone().unwrap_or_default(), entry.size)
        } else {
            file_checksum_and_size(data_dir, &resource_path)?.unwrap_or_default()
        };
        resources.push(ManifestEntry {
            resource_path: resource_path.clone(),
            resource_kind: "file".to_string(),
            checksum: Some(checksum),
            size,
            updated_at,
        });
    }

    Ok(())
}

fn webdav_path(path: &Path) -> String {
    let mut components = Vec::new();
    for component in path.components() {
        match component {
            Component::Normal(value) => components.push(value.to_string_lossy().into_owned()),
            Component::RootDir | Component::CurDir => {}
            Component::ParentDir | Component::Prefix(_) => {}
        }
    }

    if components.is_empty() {
        "/".to_string()
    } else {
        format!("/{}", components.join("/"))
    }
}

fn updated_at_for_path(path: &Path) -> String {
    let modified = fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .unwrap_or(SystemTime::UNIX_EPOCH);

    match modified.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_nanos().to_string(),
        Err(err) => err.duration().as_nanos().to_string(),
    }
}

fn apply_event(
    conn: &mut Connection,
    data_dir: &Path,
    event: EventEnvelope,
) -> rusqlite::Result<()> {
    let tx = conn.transaction()?;
    let source_path = normalize_path(&event.source_path);
    let destination_path = event.destination_path.as_deref().map(normalize_path);
    let final_path = destination_path
        .as_deref()
        .unwrap_or(&source_path)
        .to_string();

    let source_row = load_resource(&tx, &source_path)?;
    let resource_kind = resolve_resource_kind(event.event_kind, source_row.as_ref());
    let mut checksum = if resource_kind == ResourceKind::Folder {
        None
    } else {
        event
            .checksum
            .clone()
            .or_else(|| compute_checksum(data_dir, &final_path).ok().flatten())
    };

    let mut archive_resource_id = None;
    let source_resource_id = source_row.as_ref().map(|row| row.id);

    match event.event_kind {
        EventKind::Deleted => {
            let descendants = load_descendant_resources(&tx, &source_path)?;
            if let Some(row) = source_row.as_ref() {
                archive_resource_id = Some(archive_resource(&tx, row, "delete", &event, None)?);
                tx.execute("DELETE FROM resources WHERE id = ?1", params![row.id])?;
                checksum = row.checksum.clone();
            }
            for row in descendants {
                archive_resource(&tx, &row, "delete", &event, None)?;
                tx.execute("DELETE FROM resources WHERE id = ?1", params![row.id])?;
            }
        }
        EventKind::Renamed | EventKind::Moved => {
            if let Some(path) = destination_path.as_deref()
                && let Some(destination_row) = load_resource(&tx, path)?
                && source_row.as_ref().map(|row| row.id) != Some(destination_row.id)
            {
                archive_resource_id = Some(archive_resource(
                    &tx,
                    &destination_row,
                    "move",
                    &event,
                    None,
                )?);
                tx.execute(
                    "DELETE FROM resources WHERE id = ?1",
                    params![destination_row.id],
                )?;
            }

            if let Some(row) = source_row.as_ref() {
                tx.execute(
                    r#"
                    UPDATE resources
                    SET resource_path = ?1,
                        current_folder = ?2,
                        resource_kind = ?3,
                        checksum = ?4,
                        checksum_algorithm = 'crc32',
                        updated_at = CURRENT_TIMESTAMP,
                        last_event_type = ?5,
                        last_method = ?6,
                        last_status_code = ?7,
                        username = ?8
                    WHERE id = ?9
                    "#,
                    params![
                        final_path,
                        current_folder(&final_path),
                        resource_kind.as_str(),
                        checksum,
                        event.event_kind.as_str(),
                        event.method,
                        i64::from(event.status_code),
                        event.username,
                        row.id,
                    ],
                )?;
            } else {
                insert_or_replace_resource(
                    &tx,
                    &final_path,
                    resource_kind,
                    checksum.clone(),
                    &event,
                )?;
            }
        }
        EventKind::Copied => {
            if let Some(path) = destination_path.as_deref()
                && let Some(destination_row) = load_resource(&tx, path)?
            {
                archive_resource_id = Some(archive_resource(
                    &tx,
                    &destination_row,
                    "copy_replace",
                    &event,
                    None,
                )?);
                tx.execute(
                    "DELETE FROM resources WHERE id = ?1",
                    params![destination_row.id],
                )?;
            }

            insert_or_replace_resource(&tx, &final_path, resource_kind, checksum.clone(), &event)?;
        }
        EventKind::Created | EventKind::Edited | EventKind::DirCreated => {
            insert_or_replace_resource(&tx, &source_path, resource_kind, checksum.clone(), &event)?;
        }
    }

    let final_kind = match event.event_kind {
        EventKind::Deleted => source_row
            .as_ref()
            .map(|row| row.resource_kind)
            .unwrap_or(resource_kind),
        _ => resource_kind,
    };

    tx.execute(
        r#"
        INSERT INTO events (
            event_type,
            source_path,
            destination_path,
            current_folder,
            resource_kind,
            checksum,
            checksum_algorithm,
            method,
            status_code,
            username,
            source_resource_id,
            archive_resource_id
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'crc32', ?7, ?8, ?9, ?10, ?11)
        "#,
        params![
            event.event_kind.as_str(),
            source_path,
            destination_path,
            current_folder(&final_path),
            final_kind.as_str(),
            checksum.clone(),
            event.method,
            i64::from(event.status_code),
            event.username,
            source_resource_id,
            archive_resource_id,
        ],
    )?;

    crate::file_index::apply_event(
        &tx,
        data_dir,
        event.event_kind,
        &source_path,
        destination_path.as_deref(),
    )?;
    tx.commit()
}

fn insert_or_replace_resource(
    tx: &rusqlite::Transaction<'_>,
    resource_path: &str,
    resource_kind: ResourceKind,
    checksum: Option<String>,
    event: &EventEnvelope,
) -> rusqlite::Result<()> {
    tx.execute(
        r#"
        INSERT INTO resources (
            resource_path,
            current_folder,
            resource_kind,
            checksum,
            checksum_algorithm,
            created_at,
            updated_at,
            last_event_type,
            last_method,
            last_status_code,
            username
        ) VALUES (?1, ?2, ?3, ?4, 'crc32', CURRENT_TIMESTAMP, CURRENT_TIMESTAMP, ?5, ?6, ?7, ?8)
        ON CONFLICT(resource_path) DO UPDATE SET
            current_folder = excluded.current_folder,
            resource_kind = excluded.resource_kind,
            checksum = excluded.checksum,
            checksum_algorithm = excluded.checksum_algorithm,
            updated_at = CURRENT_TIMESTAMP,
            last_event_type = excluded.last_event_type,
            last_method = excluded.last_method,
            last_status_code = excluded.last_status_code,
            username = excluded.username
        "#,
        params![
            resource_path,
            current_folder(resource_path),
            resource_kind.as_str(),
            checksum,
            event.event_kind.as_str(),
            event.method,
            i64::from(event.status_code),
            event.username,
        ],
    )?;

    Ok(())
}

fn archive_resource(
    tx: &rusqlite::Transaction<'_>,
    row: &ResourceRow,
    reason: &str,
    event: &EventEnvelope,
    replacement_resource_id: Option<i64>,
) -> rusqlite::Result<i64> {
    tx.execute(
        r#"
        INSERT INTO resource_archive (
            resource_path,
            current_folder,
            resource_kind,
            checksum,
            checksum_algorithm,
            archived_at,
            archived_reason,
            deleted_by_event_type,
            deleted_method,
            deleted_status_code,
            username,
            source_resource_id,
            replacement_resource_id
        ) VALUES (?1, ?2, ?3, ?4, ?5, CURRENT_TIMESTAMP, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
        "#,
        params![
            row.resource_path,
            row.current_folder,
            row.resource_kind.as_str(),
            row.checksum,
            row.checksum_algorithm,
            reason,
            event.event_kind.as_str(),
            event.method,
            i64::from(event.status_code),
            event.username,
            row.id,
            replacement_resource_id,
        ],
    )?;

    Ok(tx.last_insert_rowid())
}

fn load_resource(
    tx: &rusqlite::Transaction<'_>,
    resource_path: &str,
) -> rusqlite::Result<Option<ResourceRow>> {
    tx.query_row(
        r#"
        SELECT
            id,
            resource_path,
            current_folder,
            resource_kind,
            checksum,
            checksum_algorithm
        FROM resources
        WHERE resource_path = ?1
        "#,
        params![resource_path],
        resource_row_from_sql,
    )
    .optional()
}

/// Loads all indexed resources nested below `resource_path`. Used to remove
/// descendants when a collection is deleted as a whole.
fn load_descendant_resources(
    tx: &rusqlite::Transaction<'_>,
    resource_path: &str,
) -> rusqlite::Result<Vec<ResourceRow>> {
    let mut stmt = tx.prepare(
        r#"
        SELECT
            id,
            resource_path,
            current_folder,
            resource_kind,
            checksum,
            checksum_algorithm
        FROM resources
        WHERE resource_path <> ?1
          AND substr(resource_path, 1, length(?1) + 1) = ?1 || '/'
        "#,
    )?;
    stmt.query_map(params![resource_path], resource_row_from_sql)?
        .collect()
}

fn resource_row_from_sql(row: &rusqlite::Row<'_>) -> rusqlite::Result<ResourceRow> {
    let resource_kind = match row.get::<_, String>(3)?.as_str() {
        "folder" => ResourceKind::Folder,
        _ => ResourceKind::File,
    };

    Ok(ResourceRow {
        id: row.get(0)?,
        resource_path: row.get(1)?,
        current_folder: row.get(2)?,
        resource_kind,
        checksum: row.get(4)?,
        checksum_algorithm: row.get(5)?,
    })
}

fn resolve_resource_kind(event_kind: EventKind, existing: Option<&ResourceRow>) -> ResourceKind {
    existing
        .map(|row| row.resource_kind)
        .unwrap_or(match event_kind {
            EventKind::DirCreated => ResourceKind::Folder,
            _ => ResourceKind::File,
        })
}

fn compute_checksum(data_dir: &Path, webdav_path: &str) -> io::Result<Option<String>> {
    Ok(file_checksum_and_size(data_dir, webdav_path)?.map(|(checksum, _size)| checksum))
}

/// Computes the CRC32 checksum and byte size of a resource on disk. Shared
/// by the local event-recording path and the WebDAV layer, which needs the
/// same values to announce changes to p2p peers.
pub(crate) fn file_checksum_and_size(
    data_dir: &Path,
    webdav_path: &str,
) -> io::Result<Option<(String, u64)>> {
    checksum_and_size(data_dir, webdav_path, None)
}

fn checksum_and_size(
    data_dir: &Path,
    webdav_path: &str,
    cancelled: Option<&AtomicBool>,
) -> io::Result<Option<(String, u64)>> {
    let _guard = CHECKSUM_LOCK
        .lock()
        .map_err(|_| io::Error::other("checksum worker lock poisoned"))?;
    let check_cancelled = || {
        if cancelled.is_some_and(|flag| flag.load(Ordering::Relaxed)) {
            Err(io::Error::new(
                io::ErrorKind::Interrupted,
                "checksum cancelled",
            ))
        } else {
            Ok(())
        }
    };
    check_cancelled()?;
    let decoded = percent_decode_lossy(webdav_path);
    let rel = decoded.trim_start_matches('/');
    let fs_path = data_dir.join(rel);
    let mut file = fs::File::open(&fs_path)?;
    let mut hasher = Hasher::new();
    let mut buffer = [0_u8; 8192];
    let mut size: u64 = 0;

    loop {
        check_cancelled()?;
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        size += read as u64;
    }

    Ok(Some((format!("{:08x}", hasher.finalize()), size)))
}

struct CancelChecksum(Arc<AtomicBool>);

impl Drop for CancelChecksum {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

pub(crate) async fn async_file_checksum_and_size(
    data_dir: PathBuf,
    webdav_path: String,
) -> io::Result<Option<(String, u64)>> {
    let queued_at = Instant::now();
    let permit = ASYNC_CHECKSUM_LIMIT
        .acquire()
        .await
        .map_err(|_| io::Error::other("checksum worker unavailable"))?;
    let cancellation = CancelChecksum(Arc::new(AtomicBool::new(false)));
    let cancelled = cancellation.0.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        let started_at = Instant::now();
        let result = checksum_and_size(&data_dir, &webdav_path, Some(&cancelled));
        if queued_at.elapsed() >= Duration::from_secs(1) {
            eprintln!(
                "checksum: {webdav_path}: total {:?}, worker {:?}",
                queued_at.elapsed(),
                started_at.elapsed()
            );
        }
        result
    })
    .await
    .map_err(|err| io::Error::other(format!("checksum worker failed: {err}")))?
}

fn normalize_path(path: &str) -> String {
    if path.is_empty() || path == "/" {
        return "/".to_string();
    }

    let trimmed = path.trim_end_matches('/');
    if trimmed.is_empty() {
        "/".to_string()
    } else {
        trimmed.to_string()
    }
}

fn current_folder(path: &str) -> String {
    let path = normalize_path(path);

    match path.rsplit_once('/') {
        Some(("", _)) | None => "/".to_string(),
        Some((parent, _)) => parent.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn current_folder_handles_nested_paths() {
        assert_eq!(current_folder("/docs/file.txt"), "/docs");
        assert_eq!(current_folder("/file.txt"), "/");
        assert_eq!(current_folder("/"), "/");
    }

    #[test]
    fn normalize_path_trims_trailing_slash() {
        assert_eq!(normalize_path("/docs/"), "/docs");
        assert_eq!(normalize_path("/"), "/");
    }
}
