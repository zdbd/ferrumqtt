use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tracing::{info, warn};

pub const WAL_MAGIC: [u8; 2] = *b"FM";
pub const SNAPSHOT_MAGIC: [u8; 4] = *b"FMSN";
pub const SNAPSHOT_VERSION: u16 = 1;

#[derive(Debug, Error)]
pub enum StorageError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("serialization error: {0}")]
    Codec(#[from] bincode::Error),
    #[error("corrupted snapshot: {0}")]
    CorruptedSnapshot(String),
}

pub fn now_unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredRetainedMessage {
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub payload_format_indicator: Option<u8>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Vec<u8>>,
    pub user_properties: Vec<(String, String)>,
    pub stored_at_unix_ms: u64,
    pub expiry_interval_secs: Option<u32>,
}

impl StoredRetainedMessage {
    /// Returns remaining expiry seconds at `now_ms`, or `None` if no expiry is set.
    /// Returns `Some(0)` if already expired.
    pub fn remaining_expiry(&self, now_ms: u64) -> Option<u32> {
        let interval = self.expiry_interval_secs?;
        let elapsed_secs = now_ms.saturating_sub(self.stored_at_unix_ms) / 1000;
        Some(interval.saturating_sub(elapsed_secs.min(u32::MAX as u64) as u32))
    }

    pub fn is_expired(&self, now_ms: u64) -> bool {
        self.remaining_expiry(now_ms) == Some(0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredSubscription {
    pub filter: String,
    pub max_qos: u8,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub retain_handling: u8,
    pub subscription_id: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredSession {
    pub client_id: String,
    pub protocol_version: u8,
    pub session_expiry_interval: u32,
    pub subscriptions: HashMap<String, StoredSubscription>,
    pub disconnected_at_unix_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredQueuedMessage {
    pub seq_id: u64,
    pub topic: String,
    pub payload: Vec<u8>,
    pub qos: u8,
    pub retain: bool,
    pub stored_at_unix_ms: u64,
    pub expiry_interval_secs: Option<u32>,
    pub user_properties: Vec<(String, String)>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Vec<u8>>,
    pub payload_format_indicator: Option<u8>,
    pub subscription_identifiers: Vec<u32>,
}

impl StoredQueuedMessage {
    pub fn remaining_expiry(&self, now_ms: u64) -> Option<u32> {
        let interval = self.expiry_interval_secs?;
        let elapsed_secs = now_ms.saturating_sub(self.stored_at_unix_ms) / 1000;
        Some(interval.saturating_sub(elapsed_secs.min(u32::MAX as u64) as u32))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StorageSnapshot {
    pub retained: HashMap<String, StoredRetainedMessage>,
    pub sessions: HashMap<String, StoredSession>,
    pub offline_queues: HashMap<String, Vec<StoredQueuedMessage>>,
}

impl StorageSnapshot {
    fn apply(&mut self, record: WalRecord) {
        match record {
            WalRecord::PutRetained(msg) => {
                self.retained.insert(msg.topic.clone(), msg);
            }
            WalRecord::RemoveRetained(topic) => {
                self.retained.remove(&topic);
            }
            WalRecord::UpsertSession(session) => {
                self.sessions.insert(session.client_id.clone(), session);
            }
            WalRecord::RemoveSession(client_id) => {
                self.sessions.remove(&client_id);
                self.offline_queues.remove(&client_id);
            }
            WalRecord::EnqueueOffline { client_id, message } => {
                self.offline_queues
                    .entry(client_id)
                    .or_default()
                    .push(message);
            }
            WalRecord::ClearOffline(client_id) => {
                self.offline_queues.remove(&client_id);
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
enum WalRecord {
    PutRetained(StoredRetainedMessage),
    RemoveRetained(String),
    UpsertSession(StoredSession),
    RemoveSession(String),
    EnqueueOffline {
        client_id: String,
        message: StoredQueuedMessage,
    },
    ClearOffline(String),
}

/// Abstract persistence backend for retained messages, persistent sessions, and offline queues.
pub trait StorageBackend: Send + Sync + 'static {
    fn load_snapshot(&self) -> Result<StorageSnapshot, StorageError>;
    fn put_retained(&self, msg: StoredRetainedMessage) -> Result<(), StorageError>;
    fn remove_retained(&self, topic: &str) -> Result<(), StorageError>;
    fn upsert_session(&self, session: StoredSession) -> Result<(), StorageError>;
    fn remove_session(&self, client_id: &str) -> Result<(), StorageError>;
    fn enqueue_offline_message(
        &self,
        client_id: &str,
        msg: StoredQueuedMessage,
    ) -> Result<(), StorageError>;
    fn clear_offline_messages(&self, client_id: &str) -> Result<(), StorageError>;
    fn flush(&self) -> Result<(), StorageError>;
    fn compact(&self) -> Result<(), StorageError>;
    fn engine_name(&self) -> &'static str;
}

/// Ephemeral in-memory storage engine (useful for tests or stateless deployments).
#[derive(Default)]
pub struct MemoryStorage {
    state: Mutex<StorageSnapshot>,
}

impl MemoryStorage {
    pub fn new() -> Self {
        Self::default()
    }
}

impl StorageBackend for MemoryStorage {
    fn load_snapshot(&self) -> Result<StorageSnapshot, StorageError> {
        Ok(self.state.lock().clone())
    }

    fn put_retained(&self, msg: StoredRetainedMessage) -> Result<(), StorageError> {
        self.state.lock().apply(WalRecord::PutRetained(msg));
        Ok(())
    }

    fn remove_retained(&self, topic: &str) -> Result<(), StorageError> {
        self.state
            .lock()
            .apply(WalRecord::RemoveRetained(topic.to_owned()));
        Ok(())
    }

    fn upsert_session(&self, session: StoredSession) -> Result<(), StorageError> {
        self.state.lock().apply(WalRecord::UpsertSession(session));
        Ok(())
    }

    fn remove_session(&self, client_id: &str) -> Result<(), StorageError> {
        self.state
            .lock()
            .apply(WalRecord::RemoveSession(client_id.to_owned()));
        Ok(())
    }

    fn enqueue_offline_message(
        &self,
        client_id: &str,
        msg: StoredQueuedMessage,
    ) -> Result<(), StorageError> {
        self.state.lock().apply(WalRecord::EnqueueOffline {
            client_id: client_id.to_owned(),
            message: msg,
        });
        Ok(())
    }

    fn clear_offline_messages(&self, client_id: &str) -> Result<(), StorageError> {
        self.state
            .lock()
            .apply(WalRecord::ClearOffline(client_id.to_owned()));
        Ok(())
    }

    fn flush(&self) -> Result<(), StorageError> {
        Ok(())
    }

    fn compact(&self) -> Result<(), StorageError> {
        Ok(())
    }

    fn engine_name(&self) -> &'static str {
        "memory"
    }
}

struct WalInner {
    snapshot: StorageSnapshot,
    wal_file: File,
    ops_since_compact: usize,
}

/// Crash-safe Linux storage engine using CRC32-framed append-only WAL + atomic snapshot rename.
pub struct WalStorage {
    data_dir: PathBuf,
    compact_threshold_ops: usize,
    sync_on_write: bool,
    inner: Mutex<WalInner>,
}

impl WalStorage {
    pub fn open(
        data_dir: impl AsRef<Path>,
        compact_threshold_ops: usize,
        sync_on_write: bool,
    ) -> Result<Self, StorageError> {
        let data_dir = data_dir.as_ref().to_path_buf();
        fs::create_dir_all(&data_dir)?;

        let snap_path = data_dir.join("snapshot.dat");
        let wal_path = data_dir.join("wal.log");

        let mut snapshot = if snap_path.exists() {
            load_snapshot_file(&snap_path)?
        } else {
            StorageSnapshot::default()
        };

        let (wal_file, replayed_ops) = replay_and_open_wal(&wal_path, &mut snapshot)?;
        info!(
            dir = %data_dir.display(),
            retained = snapshot.retained.len(),
            sessions = snapshot.sessions.len(),
            replayed_ops,
            "WAL storage initialized"
        );

        Ok(Self {
            data_dir,
            compact_threshold_ops: compact_threshold_ops.max(1),
            sync_on_write,
            inner: Mutex::new(WalInner {
                snapshot,
                wal_file,
                ops_since_compact: replayed_ops,
            }),
        })
    }

    fn append(&self, record: WalRecord) -> Result<(), StorageError> {
        let payload = bincode::serialize(&record)?;
        let crc = crc32fast::hash(&payload);
        let len = payload.len() as u32;

        let mut inner = self.inner.lock();
        inner.wal_file.write_all(&WAL_MAGIC)?;
        inner.wal_file.write_all(&len.to_le_bytes())?;
        inner.wal_file.write_all(&crc.to_le_bytes())?;
        inner.wal_file.write_all(&payload)?;
        if self.sync_on_write {
            inner.wal_file.sync_data()?;
        }
        inner.snapshot.apply(record);
        inner.ops_since_compact += 1;

        if inner.ops_since_compact >= self.compact_threshold_ops {
            self.compact_locked(&mut inner)?;
        }
        Ok(())
    }

    fn compact_locked(&self, inner: &mut WalInner) -> Result<(), StorageError> {
        let tmp_path = self.data_dir.join("snapshot.dat.tmp");
        let snap_path = self.data_dir.join("snapshot.dat");
        let wal_path = self.data_dir.join("wal.log");

        let payload = bincode::serialize(&inner.snapshot)?;
        let crc = crc32fast::hash(&payload);
        let len = payload.len() as u32;

        {
            let mut tmp = File::create(&tmp_path)?;
            tmp.write_all(&SNAPSHOT_MAGIC)?;
            tmp.write_all(&SNAPSHOT_VERSION.to_le_bytes())?;
            tmp.write_all(&len.to_le_bytes())?;
            tmp.write_all(&crc.to_le_bytes())?;
            tmp.write_all(&payload)?;
            tmp.sync_all()?;
        }
        fs::rename(&tmp_path, &snap_path)?;

        // Sync parent directory to make rename durable on POSIX filesystems.
        if let Ok(dir_fd) = File::open(&self.data_dir) {
            let _ = dir_fd.sync_all();
        }

        // Truncate and reopen WAL cleanly.
        inner.wal_file.sync_all()?;
        let new_wal = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(true)
            .open(&wal_path)?;
        inner.wal_file = new_wal;
        inner.ops_since_compact = 0;
        Ok(())
    }
}

fn load_snapshot_file(path: &Path) -> Result<StorageSnapshot, StorageError> {
    let mut file = File::open(path)?;
    let mut header = [0u8; 14]; // 4 magic + 2 version + 4 len + 4 crc
    file.read_exact(&mut header).map_err(|e| {
        StorageError::CorruptedSnapshot(format!("failed to read snapshot header: {e}"))
    })?;
    if header[0..4] != SNAPSHOT_MAGIC {
        return Err(StorageError::CorruptedSnapshot("invalid magic".into()));
    }
    let version = u16::from_le_bytes([header[4], header[5]]);
    if version != SNAPSHOT_VERSION {
        return Err(StorageError::CorruptedSnapshot(format!(
            "unsupported snapshot version {version}"
        )));
    }
    let len = u32::from_le_bytes([header[6], header[7], header[8], header[9]]) as usize;
    let expected_crc = u32::from_le_bytes([header[10], header[11], header[12], header[13]]);

    let mut payload = vec![0u8; len];
    file.read_exact(&mut payload)
        .map_err(|e| StorageError::CorruptedSnapshot(format!("truncated snapshot payload: {e}")))?;
    let actual_crc = crc32fast::hash(&payload);
    if actual_crc != expected_crc {
        return Err(StorageError::CorruptedSnapshot(format!(
            "CRC mismatch (expected 0x{expected_crc:08X}, got 0x{actual_crc:08X})"
        )));
    }
    Ok(bincode::deserialize(&payload)?)
}

fn replay_and_open_wal(
    wal_path: &Path,
    snapshot: &mut StorageSnapshot,
) -> Result<(File, usize), StorageError> {
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(wal_path)?;

    let file_len = file.metadata()?.len();
    let mut offset = 0u64;
    let mut replayed = 0usize;
    let mut header = [0u8; 10]; // 2 magic + 4 len + 4 crc

    file.seek(SeekFrom::Start(0))?;
    while offset < file_len {
        if file_len - offset < header.len() as u64 {
            warn!(
                offset,
                file_len, "truncating incomplete trailing WAL header"
            );
            break;
        }
        if let Err(e) = file.read_exact(&mut header) {
            warn!(offset, error = %e, "truncating unreadable trailing WAL header");
            break;
        }
        if header[0..2] != WAL_MAGIC {
            warn!(offset, "invalid WAL magic byte, truncating corrupted tail");
            break;
        }
        let len = u32::from_le_bytes([header[2], header[3], header[4], header[5]]) as usize;
        let expected_crc = u32::from_le_bytes([header[6], header[7], header[8], header[9]]);
        if file_len - offset - (header.len() as u64) < len as u64 {
            warn!(offset, len, "truncating incomplete trailing WAL record");
            break;
        }
        let mut payload = vec![0u8; len];
        if let Err(e) = file.read_exact(&mut payload) {
            warn!(offset, error = %e, "truncating unreadable WAL payload");
            break;
        }
        let actual_crc = crc32fast::hash(&payload);
        if actual_crc != expected_crc {
            warn!(
                offset,
                expected = expected_crc,
                actual = actual_crc,
                "WAL CRC mismatch, truncating corrupted tail"
            );
            break;
        }
        match bincode::deserialize::<WalRecord>(&payload) {
            Ok(rec) => {
                snapshot.apply(rec);
                offset += header.len() as u64 + len as u64;
                replayed += 1;
            }
            Err(e) => {
                warn!(offset, error = %e, "WAL deserialize error, truncating tail");
                break;
            }
        }
    }

    if offset < file_len {
        file.set_len(offset)?;
        file.sync_all()?;
    }
    file.seek(SeekFrom::End(0))?;
    Ok((file, replayed))
}

impl StorageBackend for WalStorage {
    fn load_snapshot(&self) -> Result<StorageSnapshot, StorageError> {
        Ok(self.inner.lock().snapshot.clone())
    }

    fn put_retained(&self, msg: StoredRetainedMessage) -> Result<(), StorageError> {
        self.append(WalRecord::PutRetained(msg))
    }

    fn remove_retained(&self, topic: &str) -> Result<(), StorageError> {
        self.append(WalRecord::RemoveRetained(topic.to_owned()))
    }

    fn upsert_session(&self, session: StoredSession) -> Result<(), StorageError> {
        self.append(WalRecord::UpsertSession(session))
    }

    fn remove_session(&self, client_id: &str) -> Result<(), StorageError> {
        self.append(WalRecord::RemoveSession(client_id.to_owned()))
    }

    fn enqueue_offline_message(
        &self,
        client_id: &str,
        msg: StoredQueuedMessage,
    ) -> Result<(), StorageError> {
        self.append(WalRecord::EnqueueOffline {
            client_id: client_id.to_owned(),
            message: msg,
        })
    }

    fn clear_offline_messages(&self, client_id: &str) -> Result<(), StorageError> {
        self.append(WalRecord::ClearOffline(client_id.to_owned()))
    }

    fn flush(&self) -> Result<(), StorageError> {
        self.inner.lock().wal_file.sync_all()?;
        Ok(())
    }

    fn compact(&self) -> Result<(), StorageError> {
        let mut inner = self.inner.lock();
        self.compact_locked(&mut inner)
    }

    fn engine_name(&self) -> &'static str {
        "wal"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;

    fn sample_retained(topic: &str, payload: &[u8]) -> StoredRetainedMessage {
        StoredRetainedMessage {
            topic: topic.into(),
            payload: payload.to_vec(),
            qos: 1,
            payload_format_indicator: Some(1),
            content_type: Some("text/plain".into()),
            response_topic: None,
            correlation_data: None,
            user_properties: vec![("k".into(), "v".into())],
            stored_at_unix_ms: now_unix_ms(),
            expiry_interval_secs: Some(60),
        }
    }

    #[test]
    fn wal_persistence_compaction_and_corrupted_tail_recovery() {
        let dir = tempdir().unwrap();

        {
            let store = WalStorage::open(dir.path(), 100, false).unwrap();
            store
                .put_retained(sample_retained("sensors/t1", b"22.5"))
                .unwrap();
            let mut subs = HashMap::new();
            subs.insert(
                "sensors/#".into(),
                StoredSubscription {
                    filter: "sensors/#".into(),
                    max_qos: 2,
                    no_local: false,
                    retain_as_published: true,
                    retain_handling: 0,
                    subscription_id: Some(7),
                },
            );
            store
                .upsert_session(StoredSession {
                    client_id: "c1".into(),
                    protocol_version: 5,
                    session_expiry_interval: 3600,
                    subscriptions: subs,
                    disconnected_at_unix_ms: None,
                })
                .unwrap();
            store
                .enqueue_offline_message(
                    "c1",
                    StoredQueuedMessage {
                        seq_id: 1,
                        topic: "sensors/t1".into(),
                        payload: b"offline-1".to_vec(),
                        qos: 1,
                        retain: false,
                        stored_at_unix_ms: now_unix_ms(),
                        expiry_interval_secs: None,
                        user_properties: vec![],
                        content_type: None,
                        response_topic: None,
                        correlation_data: None,
                        payload_format_indicator: None,
                        subscription_identifiers: vec![7],
                    },
                )
                .unwrap();
            store.flush().unwrap();
        }

        // Simulate a partial/corrupted trailing WAL write.
        {
            let mut wal = OpenOptions::new()
                .append(true)
                .open(dir.path().join("wal.log"))
                .unwrap();
            wal.write_all(&[b'F', b'M', 10, 0, 0, 0, 0xDE, 0xAD, 0xBE, 0xEF, 1, 2, 3])
                .unwrap();
            wal.sync_all().unwrap();
        }

        // Reopen and verify clean recovery + compaction.
        {
            let store = WalStorage::open(dir.path(), 100, false).unwrap();
            let snap = store.load_snapshot().unwrap();
            assert_eq!(snap.retained.len(), 1);
            assert_eq!(snap.retained["sensors/t1"].payload, b"22.5");
            assert!(snap.sessions.contains_key("c1"));
            assert_eq!(snap.offline_queues["c1"].len(), 1);
            store.compact().unwrap();
            assert_eq!(fs::metadata(dir.path().join("wal.log")).unwrap().len(), 0);
            assert!(dir.path().join("snapshot.dat").exists());
        }

        // Reopen purely from compacted snapshot.
        {
            let store = WalStorage::open(dir.path(), 100, false).unwrap();
            store
                .put_retained(sample_retained("sensors/t2", b"30.0"))
                .unwrap();
            store.remove_retained("sensors/t1").unwrap();
            let snap = store.load_snapshot().unwrap();
            assert!(!snap.retained.contains_key("sensors/t1"));
            assert_eq!(snap.retained["sensors/t2"].payload, b"30.0");
            assert!(snap.sessions.contains_key("c1"));
        }
    }
}
