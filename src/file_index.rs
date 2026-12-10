use std::{
    collections::HashMap,
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, mpsc},
    thread,
    time::Duration,
};

use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use tokio::sync::{Semaphore, watch};

use crate::db::{EventKind, ManifestEntry, TombstoneEntry, build_index_manifest};

const REFRESH_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub(crate) struct FileIndex {
    db_path: PathBuf,
    ready: watch::Receiver<IndexStatus>,
    query_limit: Arc<Semaphore>,
    _shutdown: mpsc::Sender<()>,
}

#[derive(Clone, Debug)]
enum IndexStatus {
    Building,
    Ready,
    Failed(String),
}

pub(crate) struct FilePage {
    pub resources: Vec<ManifestEntry>,
    pub tombstones: Vec<TombstoneEntry>,
    pub total: usize,
}

impl FileIndex {
    pub fn start(db_path: PathBuf, data_dir: PathBuf) -> Self {
        let (ready_tx, ready) = watch::channel(IndexStatus::Building);
        let (shutdown, shutdown_rx) = mpsc::channel();
        let index_db_path = db_path.clone();
        thread::spawn(move || {
            let mut cache = HashMap::new();
            loop {
                match refresh(&index_db_path, &data_dir, &mut cache) {
                    Ok(()) => {
                        ready_tx.send_replace(IndexStatus::Ready);
                    }
                    Err(err) => {
                        eprintln!("file index refresh failed: {err}");
                        if !matches!(*ready_tx.borrow(), IndexStatus::Ready) {
                            ready_tx.send_replace(IndexStatus::Failed(err.to_string()));
                        }
                    }
                }
                match shutdown_rx.recv_timeout(REFRESH_INTERVAL) {
                    Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                }
            }
        });
        Self {
            db_path,
            ready,
            query_limit: Arc::new(Semaphore::new(4)),
            _shutdown: shutdown,
        }
    }

    pub async fn page(
        &self,
        limit: usize,
        offset: usize,
        kind: String,
        prefix: String,
    ) -> io::Result<FilePage> {
        let mut ready = self.ready.clone();
        loop {
            let status = ready.borrow_and_update().clone();
            match status {
                IndexStatus::Ready => break,
                IndexStatus::Failed(err) => return Err(io::Error::other(err)),
                IndexStatus::Building => ready
                    .changed()
                    .await
                    .map_err(|_| io::Error::other("file index worker stopped"))?,
            }
        }
        let permit = self
            .query_limit
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| io::Error::other("file index query limit closed"))?;
        let db_path = self.db_path.clone();
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            query_page(&db_path, limit, offset, &kind, &prefix)
        })
        .await
        .map_err(|err| io::Error::other(format!("file index query failed: {err}")))?
        .map_err(io::Error::other)
    }
}

fn open_connection(path: &Path) -> rusqlite::Result<Connection> {
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;
    Ok(conn)
}

fn refresh(
    db_path: &Path,
    data_dir: &Path,
    cache: &mut HashMap<String, ManifestEntry>,
) -> io::Result<()> {
    if !fs::metadata(data_dir)?.is_dir() {
        return Err(io::Error::other(format!(
            "file index data path is not a directory: {}",
            data_dir.display()
        )));
    }
    let mut conn = open_connection(db_path).map_err(io::Error::other)?;
    let last_event: i64 = conn
        .query_row("SELECT COALESCE(MAX(id), 0) FROM events", [], |row| {
            row.get(0)
        })
        .map_err(io::Error::other)?;
    let manifest = build_index_manifest(&conn, data_dir, cache).map_err(io::Error::other)?;
    publish(&mut conn, data_dir, last_event, &manifest)?;
    *cache = manifest
        .resources
        .into_iter()
        .map(|entry| (entry.resource_path.clone(), entry))
        .collect();
    Ok(())
}

fn publish(
    conn: &mut Connection,
    data_dir: &Path,
    last_event: i64,
    manifest: &crate::db::Manifest,
) -> io::Result<()> {
    conn.execute_batch(
        "CREATE TEMP TABLE staged_resources (
            resource_path TEXT PRIMARY KEY, resource_kind TEXT NOT NULL,
            checksum TEXT, size INTEGER NOT NULL, updated_at TEXT NOT NULL
         ) WITHOUT ROWID;
         CREATE TEMP TABLE staged_tombstones (
            resource_path TEXT PRIMARY KEY, deleted_at TEXT NOT NULL
         ) WITHOUT ROWID;",
    )
    .map_err(io::Error::other)?;
    let staging = conn.transaction().map_err(io::Error::other)?;
    {
        let mut resource = staging
            .prepare_cached("INSERT INTO staged_resources VALUES (?1, ?2, ?3, ?4, ?5)")
            .map_err(io::Error::other)?;
        for entry in &manifest.resources {
            resource
                .execute(params![
                    entry.resource_path,
                    entry.resource_kind,
                    entry.checksum,
                    i64::try_from(entry.size).map_err(io::Error::other)?,
                    entry.updated_at
                ])
                .map_err(io::Error::other)?;
        }
        let mut tombstone = staging
            .prepare_cached("INSERT INTO staged_tombstones VALUES (?1, ?2)")
            .map_err(io::Error::other)?;
        for entry in &manifest.tombstones {
            tombstone
                .execute(params![entry.resource_path, entry.deleted_at])
                .map_err(io::Error::other)?;
        }
    }
    staging.commit().map_err(io::Error::other)?;
    let tx = conn
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(io::Error::other)?;
    tx.execute_batch(
        "DELETE FROM api_resources WHERE NOT EXISTS
            (SELECT 1 FROM staged_resources s WHERE s.resource_path = api_resources.resource_path);
         INSERT INTO api_resources SELECT * FROM staged_resources WHERE true
         ON CONFLICT(resource_path) DO UPDATE SET
            resource_kind = excluded.resource_kind, checksum = excluded.checksum,
            size = excluded.size, updated_at = excluded.updated_at
         WHERE api_resources.resource_kind IS NOT excluded.resource_kind
            OR api_resources.checksum IS NOT excluded.checksum
            OR api_resources.size IS NOT excluded.size
            OR api_resources.updated_at IS NOT excluded.updated_at;
         DELETE FROM api_tombstones WHERE NOT EXISTS
            (SELECT 1 FROM staged_tombstones s WHERE s.resource_path = api_tombstones.resource_path);
         INSERT INTO api_tombstones SELECT * FROM staged_tombstones WHERE true
         ON CONFLICT(resource_path) DO UPDATE SET deleted_at = excluded.deleted_at
         WHERE api_tombstones.deleted_at IS NOT excluded.deleted_at;",
    )
    .map_err(io::Error::other)?;
    {
        let mut events = tx
            .prepare(
                "SELECT event_type, source_path, destination_path
                 FROM events WHERE id > ?1 ORDER BY id",
            )
            .map_err(io::Error::other)?;
        let changed = events
            .query_map([last_event], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })
            .map_err(io::Error::other)?;
        for event in changed {
            let (kind, source, destination) = event.map_err(io::Error::other)?;
            // Unknown kinds only need the unchanged exact-path update.
            let event_kind = EventKind::from_storage(&kind).unwrap_or(EventKind::Created);
            apply_event(&tx, data_dir, event_kind, &source, destination.as_deref())
                .map_err(io::Error::other)?;
        }
    }
    tx.commit().map_err(io::Error::other)?;
    Ok(())
}

pub(crate) fn apply_event(
    tx: &Transaction<'_>,
    data_dir: &Path,
    event_kind: EventKind,
    source: &str,
    destination: Option<&str>,
) -> rusqlite::Result<()> {
    match event_kind {
        EventKind::Deleted => remove_subtree(tx, source)?,
        EventKind::Renamed | EventKind::Moved => {
            remove_subtree(tx, source)?;
            if let Some(path) = destination {
                remove_subtree(tx, path)?;
            }
        }
        EventKind::Copied => {
            if let Some(path) = destination {
                remove_subtree(tx, path)?;
            }
        }
        EventKind::Created | EventKind::Edited | EventKind::DirCreated => {}
    }

    for path in [Some(source), destination].into_iter().flatten() {
        let resource = tx
            .query_row(
                "SELECT resource_kind, checksum, updated_at FROM resources WHERE resource_path = ?1",
                [path],
                |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, String>(2)?)),
            )
            .optional()?;
        if let Some((kind, checksum, updated_at)) = resource {
            let size = if kind == "folder" {
                Some(0)
            } else {
                crate::db::file_size(data_dir, path).ok()
            };
            if let Some(size) = size {
                tx.execute(
                    "INSERT OR REPLACE INTO api_resources VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![
                        path,
                        kind,
                        checksum,
                        i64::try_from(size).map_err(|err| {
                            rusqlite::Error::ToSqlConversionFailure(Box::new(err))
                        })?,
                        updated_at
                    ],
                )?;
            } else {
                tx.execute("DELETE FROM api_resources WHERE resource_path = ?1", [path])?;
            }
        } else if crate::db::file_size(data_dir, path).is_err() {
            tx.execute("DELETE FROM api_resources WHERE resource_path = ?1", [path])?;
        }
        tx.execute(
            "DELETE FROM api_tombstones WHERE resource_path = ?1",
            [path],
        )?;
        tx.execute(
            "INSERT INTO api_tombstones SELECT resource_path, MAX(archived_at)
             FROM resource_archive WHERE resource_path = ?1 AND archived_reason = 'delete'
             AND NOT EXISTS (SELECT 1 FROM resources WHERE resource_path = ?1)
             GROUP BY resource_path",
            [path],
        )?;
    }
    Ok(())
}

/// Removes all indexed descendants of `path` from the API view and refreshes
/// their tombstones. A WebDAV DELETE or MOVE of a collection only reports the
/// collection itself, so its children have to be handled explicitly instead of
/// lingering until the next reconciliation.
fn remove_subtree(tx: &Transaction<'_>, path: &str) -> rusqlite::Result<()> {
    let descendant_filter = "substr(resource_path, 1, length(?1) + 1) = ?1 || '/'";
    tx.execute(
        &format!("DELETE FROM api_resources WHERE {descendant_filter}"),
        [path],
    )?;
    tx.execute(
        &format!(
            "INSERT INTO api_tombstones SELECT resource_path, MAX(archived_at)
             FROM resource_archive
             WHERE {descendant_filter} AND archived_reason = 'delete'
               AND NOT EXISTS (SELECT 1 FROM resources WHERE resources.resource_path = resource_archive.resource_path)
             GROUP BY resource_path
             ON CONFLICT(resource_path) DO UPDATE SET deleted_at = excluded.deleted_at
             WHERE api_tombstones.deleted_at IS NOT excluded.deleted_at"
        ),
        [path],
    )?;
    Ok(())
}

fn prefix_end(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        let mut next = last as u32 + 1;
        while next <= char::MAX as u32 {
            if let Some(next_char) = char::from_u32(next) {
                chars.push(next_char);
                return Some(chars.into_iter().collect());
            }
            next += 1;
        }
    }
    None
}

fn query_page(
    db_path: &Path,
    limit: usize,
    offset: usize,
    kind: &str,
    prefix: &str,
) -> rusqlite::Result<FilePage> {
    let mut conn = open_connection(db_path)?;
    let tx = conn.transaction()?;
    let end = prefix_end(prefix);
    let tombstone_filter = if end.is_some() {
        "resource_path >= ?1 AND resource_path < ?2"
    } else {
        "resource_path >= ?1 AND ?2 IS NULL"
    };
    let kind_filter = if kind == "all" {
        "?3 = 'all'"
    } else {
        "resource_kind = ?3"
    };
    let resource_filter = format!("{tombstone_filter} AND {kind_filter}");
    let resources_total: i64 = tx.query_row(
        &format!("SELECT COUNT(*) FROM api_resources WHERE {resource_filter}"),
        params![prefix, end, kind],
        |row| row.get(0),
    )?;
    let tombstones_total: i64 = tx.query_row(
        &format!("SELECT COUNT(*) FROM api_tombstones WHERE {tombstone_filter}"),
        params![prefix, end],
        |row| row.get(0),
    )?;
    let resources_total = usize::try_from(resources_total)
        .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, resources_total))?;
    let tombstones_total = usize::try_from(tombstones_total)
        .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, tombstones_total))?;
    let sql_offset = i64::try_from(offset).unwrap_or(i64::MAX);
    let mut stmt = tx.prepare(&format!(
        "SELECT resource_path, resource_kind, checksum, size, updated_at FROM api_resources
         WHERE {resource_filter} ORDER BY resource_path LIMIT ?4 OFFSET ?5"
    ))?;
    let resources: Vec<ManifestEntry> = stmt
        .query_map(
            params![prefix, end, kind, limit as i64, sql_offset],
            |row| {
                Ok(ManifestEntry {
                    resource_path: row.get(0)?,
                    resource_kind: row.get(1)?,
                    checksum: row.get(2)?,
                    size: {
                        let size: i64 = row.get(3)?;
                        u64::try_from(size)
                            .map_err(|_| rusqlite::Error::IntegralValueOutOfRange(3, size))?
                    },
                    updated_at: row.get(4)?,
                })
            },
        )?
        .collect::<rusqlite::Result<_>>()?;
    drop(stmt);
    let tombstone_offset =
        i64::try_from(offset.saturating_sub(resources_total)).unwrap_or(i64::MAX);
    let mut stmt = tx.prepare(&format!(
        "SELECT resource_path, deleted_at FROM api_tombstones
         WHERE {tombstone_filter} ORDER BY resource_path LIMIT ?3 OFFSET ?4"
    ))?;
    let tombstones = stmt
        .query_map(
            params![
                prefix,
                end,
                (limit - resources.len()) as i64,
                tombstone_offset
            ],
            |row| {
                Ok(TombstoneEntry {
                    resource_path: row.get(0)?,
                    deleted_at: row.get(1)?,
                })
            },
        )?
        .collect::<rusqlite::Result<_>>()?;
    Ok(FilePage {
        resources,
        tombstones,
        total: resources_total + tombstones_total,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[tokio::test]
    async fn refresh_reconciles_external_changes_and_preserves_index_on_scan_error() {
        let dir = std::env::temp_dir().join(format!(
            "nacs-index-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let data = dir.join("data");
        let sqlite = dir.join("sqlite");
        fs::create_dir_all(&data).unwrap();
        fs::write(data.join("a"), b"one").unwrap();
        let database = crate::db::Database::open(&sqlite, &data).await.unwrap();
        let db_path = sqlite.join("webdav.db");
        let mut cache = HashMap::new();
        refresh(&db_path, &data, &mut cache).unwrap();
        let first = query_page(&db_path, 10, 0, "file", "/a").unwrap();
        assert_eq!(first.resources[0].size, 3);

        fs::write(data.join("a"), b"changed").unwrap();
        fs::write(data.join("b"), b"new").unwrap();
        refresh(&db_path, &data, &mut cache).unwrap();
        let page = query_page(&db_path, 10, 0, "file", "/").unwrap();
        assert_eq!(page.total, 2);
        assert_eq!(page.resources[0].size, 7);
        assert_ne!(page.resources[0].checksum, first.resources[0].checksum);

        let mut conn = open_connection(&db_path).unwrap();
        let snapshot = build_index_manifest(&conn, &data, &cache).unwrap();
        fs::write(data.join("c"), b"concurrent").unwrap();
        database.record(crate::db::EventEnvelope {
            event_kind: crate::db::EventKind::Created,
            source_path: "/c".to_string(),
            destination_path: None,
            checksum: None,
            method: "PUT".to_string(),
            status_code: 201,
            username: "test".to_string(),
        });
        database.manifest().await.unwrap();
        publish(&mut conn, &data, 0, &snapshot).unwrap();
        assert_eq!(
            query_page(&db_path, 10, 0, "file", "/c").unwrap().resources[0].size,
            10
        );

        fs::remove_dir_all(&data).unwrap();
        fs::write(&data, b"not a directory").unwrap();
        assert!(refresh(&db_path, &data, &mut cache).is_err());
        assert_eq!(query_page(&db_path, 10, 0, "file", "/").unwrap().total, 3);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn deleted_folder_removes_descendants_from_index() {
        let dir = std::env::temp_dir().join(format!(
            "nacs-index-delete-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let data = dir.join("data");
        let sqlite = dir.join("sqlite");
        fs::create_dir_all(data.join("docs/sub")).unwrap();
        fs::write(data.join("docs/sub/report.txt"), b"report").unwrap();
        let database = crate::db::Database::open(&sqlite, &data).await.unwrap();
        let db_path = sqlite.join("webdav.db");
        let mut cache = HashMap::new();
        refresh(&db_path, &data, &mut cache).unwrap();
        // data root plus /docs, /docs/sub and /docs/sub/report.txt
        assert_eq!(query_page(&db_path, 10, 0, "all", "/").unwrap().total, 4);

        for (event_kind, path, method) in [
            (crate::db::EventKind::DirCreated, "/docs", "MKCOL"),
            (crate::db::EventKind::DirCreated, "/docs/sub", "MKCOL"),
            (crate::db::EventKind::Created, "/docs/sub/report.txt", "PUT"),
        ] {
            database.record(crate::db::EventEnvelope {
                event_kind,
                source_path: path.to_string(),
                destination_path: None,
                checksum: None,
                method: method.to_string(),
                status_code: 201,
                username: "test".to_string(),
            });
        }
        database.manifest().await.unwrap();

        fs::remove_dir_all(data.join("docs")).unwrap();
        database.record(crate::db::EventEnvelope {
            event_kind: crate::db::EventKind::Deleted,
            source_path: "/docs".to_string(),
            destination_path: None,
            checksum: None,
            method: "DELETE".to_string(),
            status_code: 204,
            username: "test".to_string(),
        });
        database.manifest().await.unwrap();

        let page = query_page(&db_path, 10, 0, "all", "/").unwrap();
        assert_eq!(
            page.resources
                .iter()
                .map(|entry| entry.resource_path.as_str())
                .collect::<Vec<_>>(),
            ["/"],
            "deleted folder descendants must disappear immediately"
        );
        let mut tombstone_paths: Vec<_> = page
            .tombstones
            .iter()
            .map(|entry| entry.resource_path.as_str())
            .collect();
        tombstone_paths.sort_unstable();
        assert_eq!(
            tombstone_paths,
            ["/docs", "/docs/sub", "/docs/sub/report.txt"]
        );

        refresh(&db_path, &data, &mut cache).unwrap();
        let page = query_page(&db_path, 10, 0, "all", "/").unwrap();
        assert_eq!(
            page.resources
                .iter()
                .map(|entry| entry.resource_path.as_str())
                .collect::<Vec<_>>(),
            ["/"]
        );
        assert_eq!(page.tombstones.len(), 3);
        fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn refresh_drops_indexed_folders_missing_on_disk() {
        let dir = std::env::temp_dir().join(format!(
            "nacs-index-stale-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let data = dir.join("data");
        let sqlite = dir.join("sqlite");
        fs::create_dir_all(&data).unwrap();
        let database = crate::db::Database::open(&sqlite, &data).await.unwrap();
        let db_path = sqlite.join("webdav.db");
        open_connection(&db_path)
            .unwrap()
            .execute(
                "INSERT INTO resources (
                    resource_path, current_folder, resource_kind, last_event_type,
                    last_method, last_status_code
                 ) VALUES ('/stale', '/', 'folder', 'dir_created', 'MKCOL', 201)",
                [],
            )
            .unwrap();

        let mut cache = HashMap::new();
        refresh(&db_path, &data, &mut cache).unwrap();

        let page = query_page(&db_path, 10, 0, "all", "/").unwrap();
        assert!(
            page.resources
                .iter()
                .all(|entry| entry.resource_path != "/stale"),
            "stale folder row must not be published"
        );
        assert!(page.tombstones.is_empty());
        assert!(
            database
                .manifest()
                .await
                .unwrap()
                .resources
                .iter()
                .all(|entry| entry.resource_path != "/stale")
        );
        fs::remove_dir_all(dir).unwrap();
    }
}
