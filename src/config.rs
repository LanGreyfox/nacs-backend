use std::{io, path::PathBuf, sync::Arc, time::Duration};

use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier, password_hash::SaltString};
use hyper::{Method, header::HeaderMap};
use rand_core::OsRng;
use serde::{Deserialize, Serialize};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, watch};

use crate::{auth::parse_basic_credentials, sync::SyncConfig};

#[derive(Clone)]
pub(crate) struct Snapshot {
    revision: u64,
    username: String,
    password_hash: String,
    web_dir: PathBuf,
    web_enabled: bool,
    pub(crate) sync: SyncConfig,
    webdav_host: String,
    webdav_port: u16,
    api_host: String,
    api_port: u16,
    p2p_port: u16,
}

#[derive(Clone)]
pub struct RuntimeConfig {
    state: watch::Sender<Snapshot>,
    hash_slots: Arc<Semaphore>,
    hash_queue: Arc<Semaphore>,
}

#[derive(Serialize)]
pub struct ConfigView {
    pub revision: u64,
    #[serde(rename = "WEBDAV_USER")]
    username: String,
    #[serde(rename = "WEB_DIR")]
    web_dir: PathBuf,
    pub web_enabled: bool,
    #[serde(rename = "P2P_SYNC_PIPELINE_DEPTH")]
    pipeline_depth: usize,
    #[serde(rename = "P2P_SYNC_MAX_INBOUND_CHUNKS")]
    max_inbound_chunks: usize,
    pub read_only: ListenerConfig,
}

#[derive(Serialize)]
pub struct ListenerConfig {
    #[serde(rename = "WEBDAV_HOST")]
    webdav_host: String,
    #[serde(rename = "WEBDAV_PORT")]
    webdav_port: u16,
    #[serde(rename = "API_HOST")]
    api_host: String,
    #[serde(rename = "API_PORT")]
    api_port: u16,
    #[serde(rename = "P2P_PORT")]
    p2p_port: u16,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigUpdate {
    pub revision: u64,
    pub changes: ConfigChanges,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConfigChanges {
    #[serde(rename = "WEBDAV_USER")]
    username: Option<String>,
    #[serde(rename = "WEBDAV_PASS")]
    password: Option<String>,
    #[serde(rename = "WEB_DIR")]
    web_dir: Option<PathBuf>,
    #[serde(rename = "P2P_SYNC_PIPELINE_DEPTH")]
    pipeline_depth: Option<usize>,
    #[serde(rename = "P2P_SYNC_MAX_INBOUND_CHUNKS")]
    max_inbound_chunks: Option<usize>,
}

impl ConfigUpdate {
    pub fn changes_sync(&self) -> bool {
        self.changes.pipeline_depth.is_some() || self.changes.max_inbound_chunks.is_some()
    }
}

#[derive(Debug)]
pub enum ConfigError {
    Invalid(&'static str),
    Conflict,
    Unavailable,
}

fn hash_password(password: &str) -> Result<String, ConfigError> {
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|hash| hash.to_string())
        .map_err(|_| ConfigError::Unavailable)
}

impl RuntimeConfig {
    async fn hash_permits(
        &self,
    ) -> Result<(OwnedSemaphorePermit, OwnedSemaphorePermit), ConfigError> {
        let queue = self
            .hash_queue
            .clone()
            .try_acquire_owned()
            .map_err(|_| ConfigError::Unavailable)?;
        let worker = tokio::time::timeout(
            Duration::from_secs(30),
            self.hash_slots.clone().acquire_owned(),
        )
        .await
        .map_err(|_| ConfigError::Unavailable)?
        .map_err(|_| ConfigError::Unavailable)?;
        Ok((queue, worker))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        username: String,
        password: String,
        web_dir: PathBuf,
        sync: SyncConfig,
        webdav_host: String,
        webdav_port: u16,
        api_host: String,
        api_port: u16,
        p2p_port: u16,
    ) -> io::Result<Self> {
        let password_hash = tokio::task::spawn_blocking(move || hash_password(&password))
            .await
            .map_err(io::Error::other)?
            .map_err(|_| io::Error::other("password hashing failed"))?;
        let web_enabled = web_dir.join("index.html").is_file();
        let (state, _) = watch::channel(Snapshot {
            revision: 1,
            username,
            password_hash,
            web_dir,
            web_enabled,
            sync,
            webdav_host,
            webdav_port,
            api_host,
            api_port,
            p2p_port,
        });
        Ok(Self {
            state,
            hash_slots: Arc::new(Semaphore::new(2)),
            hash_queue: Arc::new(Semaphore::new(32)),
        })
    }

    pub fn view(&self) -> ConfigView {
        let state = self.state.borrow();
        Self::view_from(&state)
    }

    fn view_from(state: &Snapshot) -> ConfigView {
        ConfigView {
            revision: state.revision,
            username: state.username.clone(),
            web_dir: state.web_dir.clone(),
            web_enabled: state.web_enabled,
            pipeline_depth: state.sync.pipeline_depth,
            max_inbound_chunks: state.sync.max_inbound_chunks,
            read_only: ListenerConfig {
                webdav_host: state.webdav_host.clone(),
                webdav_port: state.webdav_port,
                api_host: state.api_host.clone(),
                api_port: state.api_port,
                p2p_port: state.p2p_port,
            },
        }
    }

    pub fn web_dir(&self) -> Option<PathBuf> {
        let state = self.state.borrow();
        state.web_enabled.then(|| state.web_dir.clone())
    }

    pub fn sync_config(&self) -> SyncConfig {
        self.state.borrow().sync
    }

    pub fn p2p_port(&self) -> u16 {
        self.state.borrow().p2p_port
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Snapshot> {
        self.state.subscribe()
    }

    pub async fn authorize(
        &self,
        headers: &HeaderMap,
        method: &Method,
    ) -> Result<Option<String>, ConfigError> {
        if *method == Method::OPTIONS {
            return Ok(Some(String::new()));
        }
        let Some((username, password)) = headers
            .get(hyper::header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(parse_basic_credentials)
        else {
            return Ok(None);
        };
        let state = self.state.borrow().clone();
        if username != state.username {
            return Ok(None);
        }
        let (queue_permit, permit) = self.hash_permits().await?;
        let valid = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let _queue_permit = queue_permit;
            let hash =
                PasswordHash::new(&state.password_hash).map_err(|_| ConfigError::Unavailable)?;
            match Argon2::default().verify_password(password.as_bytes(), &hash) {
                Ok(()) => Ok(true),
                Err(argon2::password_hash::Error::Password) => Ok(false),
                Err(_) => Err(ConfigError::Unavailable),
            }
        })
        .await
        .map_err(|_| ConfigError::Unavailable)??;
        Ok(valid.then_some(username))
    }

    pub async fn update(&self, update: ConfigUpdate) -> Result<ConfigView, ConfigError> {
        if self.state.borrow().revision != update.revision {
            return Err(ConfigError::Conflict);
        }
        let changes = update.changes;
        if changes
            .username
            .as_ref()
            .is_some_and(|name| name.is_empty() || name.contains(':'))
            || changes
                .password
                .as_ref()
                .is_some_and(|password| password.is_empty())
        {
            return Err(ConfigError::Invalid("invalid credentials"));
        }
        if changes
            .pipeline_depth
            .is_some_and(|value| !(1..=4).contains(&value))
            || changes
                .max_inbound_chunks
                .is_some_and(|value| !(1..=4).contains(&value))
        {
            return Err(ConfigError::Invalid("sync limits must be between 1 and 4"));
        }
        if let Some(dir) = &changes.web_dir
            && (tokio::fs::File::open(dir.join("index.html")).await.is_err()
                || !tokio::fs::metadata(dir.join("index.html"))
                    .await
                    .is_ok_and(|m| m.is_file()))
        {
            return Err(ConfigError::Invalid(
                "WEB_DIR must contain a readable index.html",
            ));
        }
        let password_hash = if let Some(password) = changes.password {
            let (queue_permit, permit) = self.hash_permits().await?;
            Some(
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let _queue_permit = queue_permit;
                    hash_password(&password)
                })
                .await
                .map_err(|_| ConfigError::Unavailable)??,
            )
        } else {
            None
        };
        let mut result = None;
        self.state.send_if_modified(|state| {
            if state.revision != update.revision {
                return false;
            }
            if let Some(username) = changes.username {
                state.username = username;
            }
            if let Some(hash) = password_hash {
                state.password_hash = hash;
            }
            if let Some(dir) = changes.web_dir {
                state.web_dir = dir;
                state.web_enabled = true;
            }
            if let Some(depth) = changes.pipeline_depth {
                state.sync.pipeline_depth = depth;
            }
            if let Some(limit) = changes.max_inbound_chunks {
                state.sync.max_inbound_chunks = limit;
            }
            state.revision += 1;
            result = Some(state.clone());
            true
        });
        let state = result.ok_or(ConfigError::Conflict)?;
        Ok(Self::view_from(&state))
    }
}
