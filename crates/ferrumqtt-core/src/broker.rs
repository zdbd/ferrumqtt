use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use dashmap::DashMap;
use ferrumqtt_auth::{AclAction, SecurityManager};
use ferrumqtt_codec::{
    reason, topic_matches, validate_topic_filter, AckProperties, ConnAckPacket, ConnAckProperties,
    DisconnectPacket, DisconnectProperties, MqttCodec, Packet, ParsedFilter, ProtocolVersion,
    PubAckPacket, PubCompPacket, PubRecPacket, PubRelPacket, PublishPacket, PublishProperties, QoS,
    SubAckPacket, SubscribePacket, UnsubAckPacket, UnsubscribePacket,
};
use ferrumqtt_storage::{
    now_unix_ms, StorageBackend, StoredQueuedMessage, StoredRetainedMessage, StoredSession,
    StoredSubscription,
};
use futures_util::{SinkExt, StreamExt};
use parking_lot::RwLock;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{mpsc, Notify};
use tokio_util::codec::Framed;
use tracing::{debug, info, trace, warn};
use uuid::Uuid;

use crate::metrics::BrokerMetrics;
use crate::router::{SubscriptionEntry, TopicTrie};
use crate::types::{
    BrokerOptions, BrokerStatsSnapshot, ClientInfo, OutboundEvent, RetainedInfo, RoutedPublish,
    SubscriptionInfo, WillData,
};

#[derive(Debug, Clone)]
enum InflightQos2 {
    WaitPubRec(Box<RoutedPublish>),
    WaitPubComp,
}

#[derive(Debug, Clone)]
struct SessionState {
    client_id: String,
    protocol_version: ProtocolVersion,
    session_expiry_interval: u32,
    subscriptions: HashMap<String, SubscriptionEntry>,
    offline_queue: VecDeque<RoutedPublish>,
    inflight_out_qos1: BTreeMap<u16, RoutedPublish>,
    inflight_out_qos2: BTreeMap<u16, InflightQos2>,
    inbound_qos2_ids: HashSet<u16>,
    next_packet_id: u16,
    disconnected_at_unix_ms: Option<u64>,
    will_generation: u64,
}

impl SessionState {
    fn new(client_id: String, protocol_version: ProtocolVersion, expiry: u32) -> Self {
        Self {
            client_id,
            protocol_version,
            session_expiry_interval: expiry,
            subscriptions: HashMap::new(),
            offline_queue: VecDeque::new(),
            inflight_out_qos1: BTreeMap::new(),
            inflight_out_qos2: BTreeMap::new(),
            inbound_qos2_ids: HashSet::new(),
            next_packet_id: 1,
            disconnected_at_unix_ms: None,
            will_generation: 0,
        }
    }

    fn alloc_packet_id(&mut self) -> u16 {
        for _ in 0..65535 {
            let id = self.next_packet_id;
            self.next_packet_id = if self.next_packet_id == u16::MAX {
                1
            } else {
                self.next_packet_id + 1
            };
            if id != 0
                && !self.inflight_out_qos1.contains_key(&id)
                && !self.inflight_out_qos2.contains_key(&id)
            {
                return id;
            }
        }
        1
    }

    fn to_stored(&self) -> StoredSession {
        let mut subs = HashMap::with_capacity(self.subscriptions.len());
        for (k, v) in &self.subscriptions {
            subs.insert(
                k.clone(),
                StoredSubscription {
                    filter: v.original_filter.clone(),
                    max_qos: v.max_qos.as_u8(),
                    no_local: v.no_local,
                    retain_as_published: v.retain_as_published,
                    retain_handling: v.retain_handling,
                    subscription_id: v.subscription_id,
                },
            );
        }
        StoredSession {
            client_id: self.client_id.clone(),
            protocol_version: self.protocol_version.as_u8(),
            session_expiry_interval: self.session_expiry_interval,
            subscriptions: subs,
            disconnected_at_unix_ms: self.disconnected_at_unix_ms,
        }
    }
}

struct ActiveConnection {
    conn_id: u64,
    tx: mpsc::Sender<OutboundEvent>,
    username: Option<String>,
    peer_addr: SocketAddr,
    transport: &'static str,
    protocol_version: ProtocolVersion,
    connected_at_unix_ms: u64,
}

/// Core shared broker state. Thread-safe and designed to avoid lock inversions and deadlocks.
pub struct BrokerState {
    pub options: BrokerOptions,
    pub metrics: Arc<BrokerMetrics>,
    pub security: Arc<SecurityManager>,
    pub storage: Arc<dyn StorageBackend>,
    router: RwLock<TopicTrie>,
    retained: DashMap<String, StoredRetainedMessage>,
    sessions: DashMap<String, SessionState>,
    active_connections: DashMap<String, ActiveConnection>,
    next_conn_id: AtomicU64,
    next_seq_id: AtomicU64,
    draining: AtomicBool,
    shutdown_notify: Notify,
}

impl BrokerState {
    /// Initializes broker state and restores retained messages, persistent sessions,
    /// subscriptions, and offline queues from `storage`.
    pub fn from_storage(
        options: BrokerOptions,
        security: Arc<SecurityManager>,
        storage: Arc<dyn StorageBackend>,
    ) -> anyhow::Result<Arc<Self>> {
        let snapshot = storage.load_snapshot()?;
        let metrics = Arc::new(BrokerMetrics::new());
        let retained = DashMap::new();
        let sessions = DashMap::new();
        let mut trie = TopicTrie::new();

        let now = now_unix_ms();
        for (topic, msg) in snapshot.retained {
            if !msg.is_expired(now) {
                retained.insert(topic, msg);
            } else {
                let _ = storage.remove_retained(&topic);
            }
        }

        let mut max_seq = 1u64;
        for (client_id, stored) in snapshot.sessions {
            let ver =
                ProtocolVersion::from_level(stored.protocol_version).unwrap_or(ProtocolVersion::V5);
            let mut session =
                SessionState::new(client_id.clone(), ver, stored.session_expiry_interval);
            session.disconnected_at_unix_ms = stored.disconnected_at_unix_ms.or(Some(now));
            for (filter, s) in stored.subscriptions {
                let entry = SubscriptionEntry {
                    client_id: client_id.clone(),
                    original_filter: s.filter.clone(),
                    max_qos: QoS::from_u8(s.max_qos).unwrap_or(QoS::AtMostOnce),
                    no_local: s.no_local,
                    retain_as_published: s.retain_as_published,
                    retain_handling: s.retain_handling,
                    subscription_id: s.subscription_id,
                };
                if trie.insert(entry.clone()).is_ok() {
                    session.subscriptions.insert(filter, entry);
                }
            }
            if let Some(queued) = snapshot.offline_queues.get(&client_id) {
                for q in queued {
                    max_seq = max_seq.max(q.seq_id + 1);
                    if let Some(exp) = q.expiry_interval_secs {
                        let elapsed = now.saturating_sub(q.stored_at_unix_ms) / 1000;
                        if elapsed >= exp as u64 {
                            continue;
                        }
                    }
                    session.offline_queue.push_back(RoutedPublish {
                        topic: q.topic.clone(),
                        payload: Bytes::from(q.payload.clone()),
                        qos: QoS::from_u8(q.qos).unwrap_or(QoS::AtMostOnce),
                        retain: q.retain,
                        stored_at_unix_ms: q.stored_at_unix_ms,
                        message_expiry_interval: q.expiry_interval_secs,
                        payload_format_indicator: q.payload_format_indicator,
                        content_type: q.content_type.clone(),
                        response_topic: q.response_topic.clone(),
                        correlation_data: q.correlation_data.clone().map(Bytes::from),
                        user_properties: q.user_properties.clone(),
                        subscription_identifiers: q.subscription_identifiers.clone(),
                    });
                }
            }
            sessions.insert(client_id, session);
        }

        metrics
            .retained_messages_count
            .store(retained.len() as i64, Ordering::Relaxed);
        metrics
            .subscriptions_count
            .store(trie.len() as i64, Ordering::Relaxed);
        metrics
            .sessions_persistent
            .store(sessions.len() as i64, Ordering::Relaxed);

        Ok(Arc::new(Self {
            options,
            metrics,
            security,
            storage,
            router: RwLock::new(trie),
            retained,
            sessions,
            active_connections: DashMap::new(),
            next_conn_id: AtomicU64::new(1),
            next_seq_id: AtomicU64::new(max_seq),
            draining: AtomicBool::new(false),
            shutdown_notify: Notify::new(),
        }))
    }

    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Relaxed)
    }

    /// Starts periodic `$SYS/broker/...` publishing and session/retained expiry sweeping.
    pub fn start_background_tasks(self: &Arc<Self>) -> Vec<tokio::task::JoinHandle<()>> {
        let mut handles = Vec::new();

        // Expiry sweeper task (every 1s)
        let state_exp = Arc::clone(self);
        handles.push(tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        state_exp.sweep_expired();
                    }
                    _ = state_exp.shutdown_notify.notified() => break,
                }
            }
        }));

        // $SYS publisher task
        if self.options.sys_interval_secs > 0 {
            let state_sys = Arc::clone(self);
            let secs = self.options.sys_interval_secs;
            handles.push(tokio::spawn(async move {
                let mut interval = tokio::time::interval(Duration::from_secs(secs));
                loop {
                    tokio::select! {
                        _ = interval.tick() => {
                            state_sys.publish_sys_metrics();
                        }
                        _ = state_sys.shutdown_notify.notified() => break,
                    }
                }
            }));
        }

        handles
    }

    fn sweep_expired(&self) {
        let now = now_unix_ms();

        // Remove expired retained messages.
        let expired_topics: Vec<String> = self
            .retained
            .iter()
            .filter(|e| e.value().is_expired(now))
            .map(|e| e.key().clone())
            .collect();
        for topic in expired_topics {
            if self.retained.remove(&topic).is_some() {
                let _ = self.storage.remove_retained(&topic);
            }
        }
        self.metrics
            .retained_messages_count
            .store(self.retained.len() as i64, Ordering::Relaxed);

        // Remove expired offline persistent sessions.
        let expired_clients: Vec<String> = self
            .sessions
            .iter()
            .filter_map(|e| {
                let s = e.value();
                let disc_at = s.disconnected_at_unix_ms?;
                if s.session_expiry_interval == u32::MAX {
                    return None;
                }
                if self.active_connections.contains_key(e.key()) {
                    return None;
                }
                let elapsed_secs = now.saturating_sub(disc_at) / 1000;
                if elapsed_secs >= s.session_expiry_interval as u64 {
                    Some(e.key().clone())
                } else {
                    None
                }
            })
            .collect();

        for client_id in expired_clients {
            debug!(client_id = %client_id, "expiring disconnected persistent session");
            self.remove_session_and_subs(&client_id);
        }
    }

    fn publish_sys_metrics(&self) {
        let snap = self.metrics.snapshot();
        let pairs = [
            (
                "$SYS/broker/version",
                format!("ferrumqtt/{}", env!("CARGO_PKG_VERSION")),
            ),
            (
                "$SYS/broker/uptime",
                format!("{} seconds", snap.uptime_secs),
            ),
            (
                "$SYS/broker/clients/connected",
                snap.connections_active.to_string(),
            ),
            (
                "$SYS/broker/clients/persistent",
                snap.sessions_persistent.to_string(),
            ),
            (
                "$SYS/broker/messages/received",
                snap.messages_published_total.to_string(),
            ),
            (
                "$SYS/broker/messages/sent",
                snap.messages_delivered_total.to_string(),
            ),
            (
                "$SYS/broker/messages/dropped",
                snap.messages_dropped_total.to_string(),
            ),
            (
                "$SYS/broker/bytes/received",
                snap.bytes_received_total.to_string(),
            ),
            ("$SYS/broker/bytes/sent", snap.bytes_sent_total.to_string()),
            (
                "$SYS/broker/subscriptions/count",
                snap.subscriptions_count.to_string(),
            ),
            (
                "$SYS/broker/retained/count",
                snap.retained_messages_count.to_string(),
            ),
        ];

        let now = now_unix_ms();
        for (topic, val) in pairs {
            self.publish_message(
                None,
                topic.to_owned(),
                Bytes::from(val),
                QoS::AtMostOnce,
                true,
                PublishProperties::default(),
                now,
            );
        }
    }

    /// Publishes a message into the broker (handles retained storage + direct & shared routing).
    #[allow(clippy::too_many_arguments)]
    pub fn publish_message(
        &self,
        publisher_client_id: Option<&str>,
        topic: String,
        payload: Bytes,
        qos: QoS,
        retain: bool,
        properties: PublishProperties,
        now_ms: u64,
    ) {
        let is_sys = topic.starts_with("$SYS/");
        if !is_sys {
            self.metrics
                .messages_published_total
                .fetch_add(1, Ordering::Relaxed);
            self.metrics
                .bytes_received_total
                .fetch_add(payload.len() as u64, Ordering::Relaxed);
        }

        // Retained message handling (empty payload clears retained entry).
        if retain {
            if payload.is_empty() {
                if self.retained.remove(&topic).is_some() && !is_sys {
                    let _ = self.storage.remove_retained(&topic);
                }
            } else {
                let stored = StoredRetainedMessage {
                    topic: topic.clone(),
                    payload: payload.to_vec(),
                    qos: qos.as_u8(),
                    payload_format_indicator: properties.payload_format_indicator,
                    content_type: properties.content_type.clone(),
                    response_topic: properties.response_topic.clone(),
                    correlation_data: properties.correlation_data.clone().map(|b| b.to_vec()),
                    user_properties: properties.user_properties.clone(),
                    stored_at_unix_ms: now_ms,
                    expiry_interval_secs: properties.message_expiry_interval,
                };
                self.retained.insert(topic.clone(), stored.clone());
                if !is_sys {
                    let _ = self.storage.put_retained(stored);
                }
            }
            self.metrics
                .retained_messages_count
                .store(self.retained.len() as i64, Ordering::Relaxed);
        }

        let targets = {
            let trie = self.router.read();
            trie.match_topic(&topic, publisher_client_id, &|cid| {
                self.active_connections.contains_key(cid)
            })
        };

        for target in targets {
            let eff_qos = qos.min(target.max_qos);
            let out_retain = if target.retain_as_published {
                retain
            } else {
                false
            };
            let routed = RoutedPublish {
                topic: topic.clone(),
                payload: payload.clone(),
                qos: eff_qos,
                retain: out_retain,
                stored_at_unix_ms: now_ms,
                message_expiry_interval: properties.message_expiry_interval,
                payload_format_indicator: properties.payload_format_indicator,
                content_type: properties.content_type.clone(),
                response_topic: properties.response_topic.clone(),
                correlation_data: properties.correlation_data.clone(),
                user_properties: properties.user_properties.clone(),
                subscription_identifiers: target.subscription_identifiers,
            };

            self.deliver_to_client(&target.client_id, routed, is_sys);
        }
    }

    fn deliver_to_client(&self, client_id: &str, routed: RoutedPublish, is_sys: bool) {
        // Clone Sender first and drop DashMap guard before sending.
        let tx_opt = self
            .active_connections
            .get(client_id)
            .map(|entry| entry.tx.clone());

        if let Some(tx) = tx_opt {
            match tx.try_send(OutboundEvent::Deliver(routed)) {
                Ok(()) => {}
                Err(_) => {
                    if !is_sys {
                        self.metrics
                            .messages_dropped_total
                            .fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            return;
        }

        // Client offline: queue QoS > 0 messages for persistent sessions.
        if routed.qos == QoS::AtMostOnce {
            return;
        }

        let mut should_persist = None;
        if let Some(mut session) = self.sessions.get_mut(client_id) {
            if session.session_expiry_interval > 0 {
                if session.offline_queue.len() >= self.options.max_inflight_queue {
                    session.offline_queue.pop_front();
                    self.metrics
                        .messages_dropped_total
                        .fetch_add(1, Ordering::Relaxed);
                }
                should_persist = Some(StoredQueuedMessage {
                    seq_id: self.next_seq_id.fetch_add(1, Ordering::Relaxed),
                    topic: routed.topic.clone(),
                    payload: routed.payload.to_vec(),
                    qos: routed.qos.as_u8(),
                    retain: routed.retain,
                    stored_at_unix_ms: routed.stored_at_unix_ms,
                    expiry_interval_secs: routed.message_expiry_interval,
                    user_properties: routed.user_properties.clone(),
                    content_type: routed.content_type.clone(),
                    response_topic: routed.response_topic.clone(),
                    correlation_data: routed.correlation_data.clone().map(|b| b.to_vec()),
                    payload_format_indicator: routed.payload_format_indicator,
                    subscription_identifiers: routed.subscription_identifiers.clone(),
                });
                session.offline_queue.push_back(routed);
            }
        }
        if let Some(msg) = should_persist {
            let _ = self.storage.enqueue_offline_message(client_id, msg);
        }
    }

    fn remove_session_and_subs(&self, client_id: &str) {
        let removed_filters: Vec<String> = self
            .sessions
            .remove(client_id)
            .map(|(_, s)| s.subscriptions.into_keys().collect())
            .unwrap_or_default();

        if !removed_filters.is_empty() {
            let mut trie = self.router.write();
            for filter in removed_filters {
                trie.remove(client_id, &filter);
            }
            self.metrics
                .subscriptions_count
                .store(trie.len() as i64, Ordering::Relaxed);
        }
        self.metrics
            .sessions_persistent
            .store(self.sessions.len() as i64, Ordering::Relaxed);
        let _ = self.storage.remove_session(client_id);
    }

    /// Forcefully disconnects a client (v5 `0x98 Administrative action`) and optionally cleans session.
    pub fn kick_client(&self, client_id: &str, clean: bool) -> bool {
        let tx_opt = self.active_connections.get(client_id).map(|e| e.tx.clone());
        let found = tx_opt.is_some() || self.sessions.contains_key(client_id);
        if let Some(tx) = tx_opt {
            let _ = tx.try_send(OutboundEvent::ForceDisconnect {
                reason_code: reason::ADMINISTRATIVE_ACTION,
                reason_string: Some("Disconnected by administrator".into()),
            });
        }
        if clean {
            self.active_connections.remove(client_id);
            self.remove_session_and_subs(client_id);
        }
        found
    }

    pub fn delete_retained(&self, topic: &str) -> bool {
        let removed = self.retained.remove(topic).is_some();
        if removed {
            let _ = self.storage.remove_retained(topic);
            self.metrics
                .retained_messages_count
                .store(self.retained.len() as i64, Ordering::Relaxed);
        }
        removed
    }

    pub fn list_clients(&self) -> Vec<ClientInfo> {
        let mut seen = HashSet::new();
        let mut out = Vec::new();

        for conn in self.active_connections.iter() {
            let cid = conn.key().clone();
            seen.insert(cid.clone());
            let (expiry, subs_count, queued) = self
                .sessions
                .get(&cid)
                .map(|s| {
                    (
                        s.session_expiry_interval,
                        s.subscriptions.len(),
                        s.offline_queue.len(),
                    )
                })
                .unwrap_or((0, 0, 0));
            out.push(ClientInfo {
                client_id: cid,
                connected: true,
                username: conn.username.clone(),
                peer_addr: Some(conn.peer_addr.to_string()),
                transport: Some(conn.transport.to_owned()),
                protocol_version: conn.protocol_version.as_u8(),
                session_expiry_interval: expiry,
                subscriptions_count: subs_count,
                queued_messages: queued,
                connected_at_unix_ms: Some(conn.connected_at_unix_ms),
                disconnected_at_unix_ms: None,
            });
        }

        for sess in self.sessions.iter() {
            if seen.contains(sess.key()) {
                continue;
            }
            let s = sess.value();
            out.push(ClientInfo {
                client_id: s.client_id.clone(),
                connected: false,
                username: None,
                peer_addr: None,
                transport: None,
                protocol_version: s.protocol_version.as_u8(),
                session_expiry_interval: s.session_expiry_interval,
                subscriptions_count: s.subscriptions.len(),
                queued_messages: s.offline_queue.len(),
                connected_at_unix_ms: None,
                disconnected_at_unix_ms: s.disconnected_at_unix_ms,
            });
        }

        out.sort_by(|a, b| a.client_id.cmp(&b.client_id));
        out
    }

    pub fn list_subscriptions(&self) -> Vec<SubscriptionInfo> {
        self.router.read().list_all()
    }

    pub fn list_retained(&self) -> Vec<RetainedInfo> {
        let now = now_unix_ms();
        let mut out: Vec<RetainedInfo> = self
            .retained
            .iter()
            .filter(|e| !e.value().is_expired(now))
            .map(|e| {
                let m = e.value();
                let (is_utf8, payload_preview) = match std::str::from_utf8(&m.payload) {
                    Ok(s) => {
                        let mut preview: String = s.chars().take(512).collect();
                        if s.chars().count() > 512 {
                            preview.push('…');
                        }
                        (true, preview)
                    }
                    Err(_) => {
                        let limit = m.payload.len().min(64);
                        let mut hex = String::with_capacity(2 + limit * 2 + 3);
                        hex.push_str("0x");
                        for b in &m.payload[..limit] {
                            use std::fmt::Write;
                            let _ = write!(hex, "{b:02x}");
                        }
                        if m.payload.len() > 64 {
                            hex.push('…');
                        }
                        (false, hex)
                    }
                };
                RetainedInfo {
                    topic: m.topic.clone(),
                    payload_len: m.payload.len(),
                    qos: m.qos,
                    stored_at_unix_ms: m.stored_at_unix_ms,
                    remaining_expiry_secs: m.remaining_expiry(now),
                    payload_preview,
                    is_utf8,
                    content_type: m.content_type.clone(),
                }
            })
            .collect();
        out.sort_by(|a, b| a.topic.cmp(&b.topic));
        out
    }

    pub fn stats_snapshot(&self) -> BrokerStatsSnapshot {
        let (allow_anonymous, users_count, acl_rules_count) = self.security.summary();
        BrokerStatsSnapshot {
            node_name: self.options.node_name.clone(),
            version: env!("CARGO_PKG_VERSION"),
            storage_engine: self.storage.engine_name(),
            draining: self.is_draining(),
            allow_anonymous,
            users_count,
            acl_rules_count,
            metrics: self.metrics.snapshot(),
        }
    }

    /// Initiates graceful broker shutdown: notifies clients with v5 `0x8B`, waits for drain,
    /// and compacts/flushes persistent storage.
    pub async fn graceful_shutdown(&self, timeout: Duration) {
        self.draining.store(true, Ordering::SeqCst);
        self.shutdown_notify.notify_waiters();

        let senders: Vec<mpsc::Sender<OutboundEvent>> = self
            .active_connections
            .iter()
            .map(|e| e.tx.clone())
            .collect();
        for tx in senders {
            let _ = tx.try_send(OutboundEvent::ForceDisconnect {
                reason_code: reason::SERVER_SHUTTING_DOWN,
                reason_string: Some("Server shutting down".into()),
            });
        }

        let deadline = tokio::time::Instant::now() + timeout;
        while !self.active_connections.is_empty() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }

        if let Err(e) = self.storage.compact() {
            warn!(error = %e, "storage compaction failed during shutdown");
        }
        info!("broker state flushed and shut down cleanly");
    }

    /// Main async task driving a single client connection across TCP, TLS, or WebSocket.
    pub async fn handle_connection<S>(
        self: Arc<Self>,
        stream: S,
        peer_addr: SocketAddr,
        cert_cn: Option<String>,
        transport: &'static str,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        if self.is_draining() {
            return;
        }
        if self.metrics.connections_active.load(Ordering::Relaxed)
            >= self.options.max_connections as i64
        {
            warn!(%peer_addr, "max_connections reached, rejecting connection");
            return;
        }

        let codec = MqttCodec::new(None, self.options.max_packet_size);
        let mut framed = Framed::new(stream, codec);

        // 1. Wait for CONNECT packet (15s handshake timeout).
        let connect = match tokio::time::timeout(Duration::from_secs(15), framed.next()).await {
            Ok(Some(Ok(Packet::Connect(c)))) => {
                self.metrics.record_rx(&Packet::Connect(c.clone()));
                c
            }
            Ok(Some(Ok(other))) => {
                debug!(%peer_addr, pkt = other.packet_type_name(), "expected CONNECT first");
                return;
            }
            Ok(Some(Err(e))) => {
                debug!(%peer_addr, error = %e, "handshake decode error");
                return;
            }
            _ => return,
        };

        let version = connect.protocol_version;
        framed.codec_mut().set_version(version);

        // 2. Authenticate client.
        let auth = match self.security.authenticate(
            connect.username.as_deref(),
            connect.password.as_deref(),
            cert_cn.as_deref(),
        ) {
            Ok(id) => id,
            Err(code_v5) => {
                self.metrics
                    .auth_failures_total
                    .fetch_add(1, Ordering::Relaxed);
                let reason_code = if version == ProtocolVersion::V311 {
                    match code_v5 {
                        0x86 => 0x04, // Bad user name or password
                        _ => 0x05,    // Not authorized
                    }
                } else {
                    code_v5
                };
                let ack = Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code,
                    properties: ConnAckProperties::default(),
                });
                self.metrics.record_tx(&ack);
                let _ = framed.send(ack).await;
                return;
            }
        };

        // 3. Assign client identifier if empty.
        let mut assigned_client_id = None;
        let client_id = if connect.client_id.is_empty() {
            if version == ProtocolVersion::V311 && !connect.clean_start {
                let ack = Packet::ConnAck(ConnAckPacket {
                    session_present: false,
                    reason_code: 0x02, // Identifier rejected
                    properties: ConnAckProperties::default(),
                });
                let _ = framed.send(ack).await;
                return;
            }
            let gen = format!("ferrumqtt-{}", Uuid::new_v4().simple());
            assigned_client_id = Some(gen.clone());
            gen
        } else {
            connect.client_id.clone()
        };

        // 4. Determine session expiry interval.
        let mut session_expiry = if version == ProtocolVersion::V311 {
            if connect.clean_start {
                0
            } else {
                u32::MAX
            }
        } else {
            connect.properties.session_expiry_interval.unwrap_or(0)
        };

        // 5. Session Takeover (monotonic conn_id prevents races).
        let conn_id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        let (out_tx, mut out_rx) =
            mpsc::channel::<OutboundEvent>(self.options.max_inflight_queue.max(256));

        let old_tx = self
            .active_connections
            .insert(
                client_id.clone(),
                ActiveConnection {
                    conn_id,
                    tx: out_tx,
                    username: auth.username.clone(),
                    peer_addr,
                    transport,
                    protocol_version: version,
                    connected_at_unix_ms: now_unix_ms(),
                },
            )
            .map(|prev| prev.tx);
        if let Some(tx) = old_tx {
            debug!(client_id = %client_id, "taking over existing session");
            let _ = tx.try_send(OutboundEvent::ForceDisconnect {
                reason_code: reason::SESSION_TAKEN_OVER,
                reason_string: Some("Session taken over".into()),
            });
        }

        // 6. Initialize or resume session state.
        let (session_present, mut active_session) = if connect.clean_start {
            self.remove_session_and_subs(&client_id);
            let s = SessionState::new(client_id.clone(), version, session_expiry);
            (false, s)
        } else if let Some((_, mut existing)) = self.sessions.remove(&client_id) {
            existing.protocol_version = version;
            existing.session_expiry_interval = session_expiry;
            existing.disconnected_at_unix_ms = None;
            existing.will_generation = existing.will_generation.wrapping_add(1);
            let _ = self.storage.clear_offline_messages(&client_id);
            (true, existing)
        } else {
            let s = SessionState::new(client_id.clone(), version, session_expiry);
            (false, s)
        };

        // Keep session record visible while connected (for Admin API & expiry bookkeeping).
        self.sessions
            .insert(client_id.clone(), active_session.clone());
        self.metrics
            .sessions_persistent
            .store(self.sessions.len() as i64, Ordering::Relaxed);
        if session_expiry > 0 {
            let _ = self.storage.upsert_session(active_session.to_stored());
        }

        // 7. Negotiate capabilities & send CONNACK.
        let client_receive_max = connect.properties.receive_maximum.unwrap_or(65_535).max(1);
        let client_max_pkt = connect
            .properties
            .maximum_packet_size
            .unwrap_or(self.options.max_packet_size);
        let effective_keep_alive = if connect.keep_alive == 0 {
            0
        } else {
            connect.keep_alive
        };

        let connack_props = if version == ProtocolVersion::V5 {
            ConnAckProperties {
                session_expiry_interval: Some(session_expiry),
                receive_maximum: Some(self.options.receive_maximum),
                // CRITICAL: Maximum QoS (0x24) MUST only be 0 or 1; omit when QoS 2 is supported!
                maximum_qos: if self.options.max_qos < 2 {
                    Some(self.options.max_qos)
                } else {
                    None
                },
                retain_available: Some(1),
                maximum_packet_size: Some(self.options.max_packet_size),
                assigned_client_identifier: assigned_client_id,
                topic_alias_maximum: Some(self.options.topic_alias_max),
                wildcard_subscription_available: Some(1),
                subscription_identifier_available: Some(1),
                shared_subscription_available: Some(1),
                ..Default::default()
            }
        } else {
            ConnAckProperties::default()
        };

        let connack = Packet::ConnAck(ConnAckPacket {
            session_present,
            reason_code: reason::SUCCESS,
            properties: connack_props,
        });
        self.metrics.record_tx(&connack);
        if framed.send(connack).await.is_err() {
            self.finish_connection(conn_id, &client_id, active_session, None, true);
            return;
        }

        self.metrics
            .connections_active
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .connections_total
            .fetch_add(1, Ordering::Relaxed);
        info!(client_id = %client_id, %peer_addr, transport, ?version, session_present, "client connected");

        // Prepare Will data
        let mut will = connect.will.map(|w| WillData {
            topic: w.topic,
            payload: w.payload,
            qos: w.qos,
            retain: w.retain,
            delay_secs: w.properties.will_delay_interval.unwrap_or(0),
            message_expiry_interval: w.properties.message_expiry_interval,
            payload_format_indicator: w.properties.payload_format_indicator,
            content_type: w.properties.content_type,
            response_topic: w.properties.response_topic,
            correlation_data: w.properties.correlation_data,
            user_properties: w.properties.user_properties,
        });

        let mut topic_aliases: HashMap<u16, String> = HashMap::new();
        let mut pending_out: VecDeque<RoutedPublish> =
            std::mem::take(&mut active_session.offline_queue);

        // 8. Resend unacknowledged inflight QoS 1/2 packets from persistent session.
        let mut write_failed = false;
        let qos1_resends: Vec<(u16, RoutedPublish)> = active_session
            .inflight_out_qos1
            .iter()
            .map(|(k, v)| (*k, v.clone()))
            .collect();
        for (pid, msg) in qos1_resends {
            if self
                .send_publish_packet(&mut framed, version, pid, true, &msg, client_max_pkt)
                .await
                .is_err()
            {
                write_failed = true;
                break;
            }
        }
        if !write_failed {
            let qos2_resends: Vec<(u16, InflightQos2)> = active_session
                .inflight_out_qos2
                .iter()
                .map(|(k, v)| (*k, v.clone()))
                .collect();
            for (pid, st) in qos2_resends {
                let res = match st {
                    InflightQos2::WaitPubRec(msg) => {
                        self.send_publish_packet(
                            &mut framed,
                            version,
                            pid,
                            true,
                            &msg,
                            client_max_pkt,
                        )
                        .await
                    }
                    InflightQos2::WaitPubComp => {
                        let rel = Packet::PubRel(PubRelPacket {
                            packet_id: pid,
                            reason_code: reason::SUCCESS,
                            properties: AckProperties::default(),
                        });
                        self.metrics.record_tx(&rel);
                        framed.send(rel).await
                    }
                };
                if res.is_err() {
                    write_failed = true;
                    break;
                }
            }
        }

        // Flush queued offline messages up to Receive Maximum window.
        if !write_failed
            && self
                .flush_pending_out(
                    &mut framed,
                    version,
                    &mut active_session,
                    &mut pending_out,
                    client_receive_max,
                    client_max_pkt,
                )
                .await
                .is_err()
        {
            write_failed = true;
        }

        // 9. Main event loop.
        let keep_alive_dur = if effective_keep_alive > 0 {
            Some(Duration::from_millis((effective_keep_alive as u64) * 1500))
        } else {
            None
        };
        let mut clean_disconnect = false;
        let deadline =
            tokio::time::sleep(keep_alive_dur.unwrap_or(Duration::from_secs(86_400 * 365)));
        tokio::pin!(deadline);

        if !write_failed {
            loop {
                tokio::select! {
                    _ = &mut deadline, if keep_alive_dur.is_some() => {
                        debug!(client_id = %client_id, "keep-alive timeout");
                        if version == ProtocolVersion::V5 {
                            let d = Packet::Disconnect(DisconnectPacket {
                                reason_code: reason::KEEP_ALIVE_TIMEOUT,
                                properties: DisconnectProperties::default(),
                            });
                            self.metrics.record_tx(&d);
                            let _ = framed.send(d).await;
                        }
                        break;
                    }

                    ev = out_rx.recv() => {
                        match ev {
                            Some(OutboundEvent::Deliver(msg)) => {
                                pending_out.push_back(msg);
                                if self.flush_pending_out(
                                    &mut framed,
                                    version,
                                    &mut active_session,
                                    &mut pending_out,
                                    client_receive_max,
                                    client_max_pkt,
                                ).await.is_err() {
                                    break;
                                }
                            }
                            Some(OutboundEvent::ForceDisconnect { reason_code, reason_string }) => {
                                if version == ProtocolVersion::V5 {
                                    let d = Packet::Disconnect(DisconnectPacket {
                                        reason_code,
                                        properties: DisconnectProperties {
                                            reason_string,
                                            ..Default::default()
                                        },
                                    });
                                    self.metrics.record_tx(&d);
                                    let _ = framed.send(d).await;
                                }
                                clean_disconnect = reason_code == reason::SERVER_SHUTTING_DOWN;
                                break;
                            }
                            None => break,
                        }
                    }

                    inbound = framed.next() => {
                        let pkt = match inbound {
                            Some(Ok(p)) => p,
                            Some(Err(e)) => {
                                debug!(client_id = %client_id, error = %e, "packet decode error");
                                if version == ProtocolVersion::V5 {
                                    let d = Packet::Disconnect(DisconnectPacket {
                                        reason_code: e.to_v5_reason_code(),
                                        properties: DisconnectProperties {
                                            reason_string: Some(e.to_string()),
                                            ..Default::default()
                                        },
                                    });
                                    self.metrics.record_tx(&d);
                                    let _ = framed.send(d).await;
                                }
                                break;
                            }
                            None => break,
                        };

                        if let Some(ka) = keep_alive_dur {
                            deadline.as_mut().reset(tokio::time::Instant::now() + ka);
                        }
                        self.metrics.record_rx(&pkt);

                        match pkt {
                            Packet::Publish(mut p) => {
                                // Resolve MQTT v5 Topic Alias
                                if version == ProtocolVersion::V5 {
                                    if let Some(alias) = p.properties.topic_alias {
                                        if alias == 0 || alias > self.options.topic_alias_max {
                                            let _ = self.send_v5_disconnect(&mut framed, reason::TOPIC_ALIAS_INVALID, "invalid topic alias").await;
                                            break;
                                        }
                                        if !p.topic.is_empty() {
                                            topic_aliases.insert(alias, p.topic.clone());
                                        } else if let Some(resolved) = topic_aliases.get(&alias) {
                                            p.topic = resolved.clone();
                                        } else {
                                            let _ = self.send_v5_disconnect(&mut framed, reason::TOPIC_ALIAS_INVALID, "unknown topic alias").await;
                                            break;
                                        }
                                    }
                                }

                                if p.qos.as_u8() > self.options.max_qos {
                                    if version == ProtocolVersion::V5 {
                                        let _ = self.send_v5_disconnect(&mut framed, reason::QOS_NOT_SUPPORTED, "QoS exceeds server maximum").await;
                                    }
                                    break;
                                }

                                // ACL check
                                let allowed = self.security.authorize(
                                    auth.username.as_deref(),
                                    &client_id,
                                    AclAction::Publish,
                                    &p.topic,
                                );
                                if !allowed {
                                    self.metrics.acl_denials_total.fetch_add(1, Ordering::Relaxed);
                                    match p.qos {
                                        QoS::AtMostOnce => {}
                                        QoS::AtLeastOnce => {
                                            if let Some(pid) = p.packet_id {
                                                let ack = Packet::PubAck(PubAckPacket {
                                                    packet_id: pid,
                                                    reason_code: if version == ProtocolVersion::V5 { reason::NOT_AUTHORIZED } else { 0x00 },
                                                    properties: AckProperties::default(),
                                                });
                                                self.metrics.record_tx(&ack);
                                                if framed.send(ack).await.is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                        QoS::ExactlyOnce => {
                                            if let Some(pid) = p.packet_id {
                                                let rec = Packet::PubRec(PubRecPacket {
                                                    packet_id: pid,
                                                    reason_code: if version == ProtocolVersion::V5 { reason::NOT_AUTHORIZED } else { 0x00 },
                                                    properties: AckProperties::default(),
                                                });
                                                self.metrics.record_tx(&rec);
                                                if framed.send(rec).await.is_err() {
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                    continue;
                                }

                                let now = now_unix_ms();
                                match p.qos {
                                    QoS::AtMostOnce => {
                                        self.publish_message(
                                            Some(&client_id),
                                            p.topic,
                                            p.payload,
                                            QoS::AtMostOnce,
                                            p.retain,
                                            p.properties,
                                            now,
                                        );
                                    }
                                    QoS::AtLeastOnce => {
                                        self.publish_message(
                                            Some(&client_id),
                                            p.topic,
                                            p.payload,
                                            QoS::AtLeastOnce,
                                            p.retain,
                                            p.properties,
                                            now,
                                        );
                                        if let Some(pid) = p.packet_id {
                                            let ack = Packet::PubAck(PubAckPacket {
                                                packet_id: pid,
                                                reason_code: reason::SUCCESS,
                                                properties: AckProperties::default(),
                                            });
                                            self.metrics.record_tx(&ack);
                                            if framed.send(ack).await.is_err() {
                                                break;
                                            }
                                        }
                                    }
                                    QoS::ExactlyOnce => {
                                        if let Some(pid) = p.packet_id {
                                            if active_session.inbound_qos2_ids.insert(pid) {
                                                self.publish_message(
                                                    Some(&client_id),
                                                    p.topic,
                                                    p.payload,
                                                    QoS::ExactlyOnce,
                                                    p.retain,
                                                    p.properties,
                                                    now,
                                                );
                                            }
                                            let rec = Packet::PubRec(PubRecPacket {
                                                packet_id: pid,
                                                reason_code: reason::SUCCESS,
                                                properties: AckProperties::default(),
                                            });
                                            self.metrics.record_tx(&rec);
                                            if framed.send(rec).await.is_err() {
                                                break;
                                            }
                                        }
                                    }
                                }
                            }

                            Packet::PubAck(ack) => {
                                active_session.inflight_out_qos1.remove(&ack.packet_id);
                                if self.flush_pending_out(
                                    &mut framed,
                                    version,
                                    &mut active_session,
                                    &mut pending_out,
                                    client_receive_max,
                                    client_max_pkt,
                                ).await.is_err() {
                                    break;
                                }
                            }

                            Packet::PubRec(rec) => {
                                if rec.reason_code >= 0x80 {
                                    active_session.inflight_out_qos2.remove(&rec.packet_id);
                                } else if let std::collections::btree_map::Entry::Occupied(mut e) =
                                    active_session.inflight_out_qos2.entry(rec.packet_id)
                                {
                                    e.insert(InflightQos2::WaitPubComp);
                                    let rel = Packet::PubRel(PubRelPacket {
                                        packet_id: rec.packet_id,
                                        reason_code: reason::SUCCESS,
                                        properties: AckProperties::default(),
                                    });
                                    self.metrics.record_tx(&rel);
                                    if framed.send(rel).await.is_err() {
                                        break;
                                    }
                                }
                            }

                            Packet::PubRel(rel) => {
                                let existed = active_session.inbound_qos2_ids.remove(&rel.packet_id);
                                let rc = if version == ProtocolVersion::V5 && !existed {
                                    reason::PACKET_IDENTIFIER_NOT_FOUND
                                } else {
                                    reason::SUCCESS
                                };
                                let comp = Packet::PubComp(PubCompPacket {
                                    packet_id: rel.packet_id,
                                    reason_code: rc,
                                    properties: AckProperties::default(),
                                });
                                self.metrics.record_tx(&comp);
                                if framed.send(comp).await.is_err() {
                                    break;
                                }
                            }

                            Packet::PubComp(comp) => {
                                active_session.inflight_out_qos2.remove(&comp.packet_id);
                                if self.flush_pending_out(
                                    &mut framed,
                                    version,
                                    &mut active_session,
                                    &mut pending_out,
                                    client_receive_max,
                                    client_max_pkt,
                                ).await.is_err() {
                                    break;
                                }
                            }

                            Packet::Subscribe(sub) => {
                                let ret = self
                                    .handle_subscribe(
                                        &client_id,
                                        auth.username.as_deref(),
                                        version,
                                        sub,
                                        &mut active_session,
                                        &mut pending_out,
                                    )
                                    .await;
                                self.metrics.record_tx(&ret);
                                if framed.send(ret).await.is_err() {
                                    break;
                                }
                                if self.flush_pending_out(
                                    &mut framed,
                                    version,
                                    &mut active_session,
                                    &mut pending_out,
                                    client_receive_max,
                                    client_max_pkt,
                                ).await.is_err() {
                                    break;
                                }
                            }

                            Packet::Unsubscribe(unsub) => {
                                let ack = self.handle_unsubscribe(
                                    &client_id,
                                    version,
                                    unsub,
                                    &mut active_session,
                                );
                                self.metrics.record_tx(&ack);
                                if framed.send(ack).await.is_err() {
                                    break;
                                }
                            }

                            Packet::PingReq => {
                                let pong = Packet::PingResp;
                                self.metrics.record_tx(&pong);
                                if framed.send(pong).await.is_err() {
                                    break;
                                }
                            }

                            Packet::Disconnect(d) => {
                                if version == ProtocolVersion::V5 {
                                    if let Some(new_sei) = d.properties.session_expiry_interval {
                                        if session_expiry == 0 && new_sei > 0 {
                                            let _ = self
                                                .send_v5_disconnect(
                                                    &mut framed,
                                                    reason::PROTOCOL_ERROR,
                                                    "cannot increase Session Expiry from 0",
                                                )
                                                .await;
                                            break;
                                        }
                                        session_expiry = new_sei;
                                        active_session.session_expiry_interval = new_sei;
                                    }
                                }
                                if d.reason_code == reason::DISCONNECT_WITH_WILL {
                                    // Keep Will to publish after closing
                                    clean_disconnect = false;
                                } else {
                                    will = None;
                                    clean_disconnect = true;
                                }
                                break;
                            }

                            Packet::Connect(_) => {
                                if version == ProtocolVersion::V5 {
                                    let _ = self
                                        .send_v5_disconnect(
                                            &mut framed,
                                            reason::PROTOCOL_ERROR,
                                            "duplicate CONNECT",
                                        )
                                        .await;
                                }
                                break;
                            }

                            _ => {
                                trace!(client_id = %client_id, pkt = pkt.packet_type_name(), "ignored packet");
                            }
                        }
                    }
                }
            }
        }

        // Save pending messages back onto session state before finishing.
        active_session.offline_queue = pending_out;
        active_session.session_expiry_interval = session_expiry;
        self.finish_connection(conn_id, &client_id, active_session, will, clean_disconnect);
        self.metrics
            .connections_active
            .fetch_sub(1, Ordering::Relaxed);
        info!(client_id = %client_id, clean_disconnect, "client disconnected");
    }

    async fn send_v5_disconnect<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        framed: &mut Framed<S, MqttCodec>,
        code: u8,
        msg: &str,
    ) -> Result<(), ferrumqtt_codec::CodecError> {
        let d = Packet::Disconnect(DisconnectPacket {
            reason_code: code,
            properties: DisconnectProperties {
                reason_string: Some(msg.to_owned()),
                ..Default::default()
            },
        });
        self.metrics.record_tx(&d);
        framed.send(d).await
    }

    async fn flush_pending_out<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        framed: &mut Framed<S, MqttCodec>,
        version: ProtocolVersion,
        session: &mut SessionState,
        pending_out: &mut VecDeque<RoutedPublish>,
        client_receive_max: u16,
        client_max_pkt: u32,
    ) -> Result<(), ferrumqtt_codec::CodecError> {
        let now = now_unix_ms();
        while let Some(msg) = pending_out.front() {
            if msg.qos != QoS::AtMostOnce {
                let inflight = session.inflight_out_qos1.len() + session.inflight_out_qos2.len();
                if inflight >= client_receive_max as usize {
                    break;
                }
            }
            let mut msg = pending_out.pop_front().unwrap();

            // Check & decrement MQTT v5 Message Expiry Interval.
            if let Some(interval) = msg.message_expiry_interval {
                let elapsed = now.saturating_sub(msg.stored_at_unix_ms) / 1000;
                if elapsed >= interval as u64 {
                    continue;
                }
                msg.message_expiry_interval = Some(interval - elapsed as u32);
            }

            let pid = match msg.qos {
                QoS::AtMostOnce => 0,
                QoS::AtLeastOnce => {
                    let id = session.alloc_packet_id();
                    session.inflight_out_qos1.insert(id, msg.clone());
                    id
                }
                QoS::ExactlyOnce => {
                    let id = session.alloc_packet_id();
                    session
                        .inflight_out_qos2
                        .insert(id, InflightQos2::WaitPubRec(Box::new(msg.clone())));
                    id
                }
            };

            self.send_publish_packet(framed, version, pid, false, &msg, client_max_pkt)
                .await?;
        }
        Ok(())
    }

    async fn send_publish_packet<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        framed: &mut Framed<S, MqttCodec>,
        version: ProtocolVersion,
        packet_id: u16,
        dup: bool,
        msg: &RoutedPublish,
        client_max_pkt: u32,
    ) -> Result<(), ferrumqtt_codec::CodecError> {
        let approx_size = 16 + msg.topic.len() + msg.payload.len();
        if approx_size > client_max_pkt as usize {
            self.metrics
                .messages_dropped_total
                .fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }

        let props = if version == ProtocolVersion::V5 {
            PublishProperties {
                payload_format_indicator: msg.payload_format_indicator,
                message_expiry_interval: msg.message_expiry_interval,
                topic_alias: None,
                response_topic: msg.response_topic.clone(),
                correlation_data: msg.correlation_data.clone(),
                user_properties: msg.user_properties.clone(),
                subscription_identifiers: msg.subscription_identifiers.clone(),
                content_type: msg.content_type.clone(),
            }
        } else {
            PublishProperties::default()
        };

        let pkt = Packet::Publish(PublishPacket {
            dup: if msg.qos == QoS::AtMostOnce {
                false
            } else {
                dup
            },
            qos: msg.qos,
            retain: msg.retain,
            topic: msg.topic.clone(),
            packet_id: if msg.qos == QoS::AtMostOnce {
                None
            } else {
                Some(packet_id)
            },
            properties: props,
            payload: msg.payload.clone(),
        });
        self.metrics.record_tx(&pkt);
        self.metrics
            .messages_delivered_total
            .fetch_add(1, Ordering::Relaxed);
        self.metrics
            .bytes_sent_total
            .fetch_add(msg.payload.len() as u64, Ordering::Relaxed);
        framed.send(pkt).await
    }

    async fn handle_subscribe(
        &self,
        client_id: &str,
        username: Option<&str>,
        version: ProtocolVersion,
        sub: SubscribePacket,
        session: &mut SessionState,
        pending_out: &mut VecDeque<RoutedPublish>,
    ) -> Packet {
        let mut reason_codes = Vec::with_capacity(sub.filters.len());
        let now = now_unix_ms();

        for f in sub.filters {
            let parsed = match validate_topic_filter(&f.filter) {
                Ok(p) => p,
                Err(_) => {
                    reason_codes.push(if version == ProtocolVersion::V5 {
                        reason::TOPIC_FILTER_INVALID
                    } else {
                        0x80
                    });
                    continue;
                }
            };

            // [MQTT-3.8.3-4] No Local MUST NOT be 1 on shared subscriptions.
            if parsed.is_shared() && f.no_local {
                reason_codes.push(if version == ProtocolVersion::V5 {
                    reason::PROTOCOL_ERROR
                } else {
                    0x80
                });
                continue;
            }

            if !self
                .security
                .authorize(username, client_id, AclAction::Subscribe, &f.filter)
            {
                self.metrics
                    .acl_denials_total
                    .fetch_add(1, Ordering::Relaxed);
                reason_codes.push(if version == ProtocolVersion::V5 {
                    reason::NOT_AUTHORIZED
                } else {
                    0x80
                });
                continue;
            }

            let granted_qos_u8 = f.qos.as_u8().min(self.options.max_qos);
            let granted_qos = QoS::from_u8(granted_qos_u8).unwrap_or(QoS::AtMostOnce);
            let existed = session.subscriptions.contains_key(&f.filter);

            let entry = SubscriptionEntry {
                client_id: client_id.to_owned(),
                original_filter: f.filter.clone(),
                max_qos: granted_qos,
                no_local: f.no_local,
                retain_as_published: f.retain_as_published,
                retain_handling: f.retain_handling,
                subscription_id: sub.properties.subscription_identifier,
            };

            {
                let mut trie = self.router.write();
                let _ = trie.insert(entry.clone());
                self.metrics
                    .subscriptions_count
                    .store(trie.len() as i64, Ordering::Relaxed);
            }
            session.subscriptions.insert(f.filter.clone(), entry);
            reason_codes.push(granted_qos_u8);

            // Send matching retained messages per Retain Handling (NOT for shared subscriptions).
            let send_retained = match (&parsed, f.retain_handling) {
                (ParsedFilter::Shared { .. }, _) => false,
                (ParsedFilter::Direct { .. }, 0) => true,
                (ParsedFilter::Direct { .. }, 1) => !existed,
                _ => false,
            };
            if send_retained {
                let routing_filter = parsed.routing_filter();
                let matches: Vec<StoredRetainedMessage> = self
                    .retained
                    .iter()
                    .filter(|e| {
                        !e.value().is_expired(now) && topic_matches(routing_filter, e.key())
                    })
                    .map(|e| e.value().clone())
                    .collect();
                for r in matches {
                    let r_qos = QoS::from_u8(r.qos)
                        .unwrap_or(QoS::AtMostOnce)
                        .min(granted_qos);
                    pending_out.push_back(RoutedPublish {
                        topic: r.topic,
                        payload: Bytes::from(r.payload),
                        qos: r_qos,
                        retain: true,
                        stored_at_unix_ms: r.stored_at_unix_ms,
                        message_expiry_interval: r.expiry_interval_secs,
                        payload_format_indicator: r.payload_format_indicator,
                        content_type: r.content_type,
                        response_topic: r.response_topic,
                        correlation_data: r.correlation_data.map(Bytes::from),
                        user_properties: r.user_properties,
                        subscription_identifiers: sub
                            .properties
                            .subscription_identifier
                            .into_iter()
                            .collect(),
                    });
                }
            }
        }

        // Sync session snapshot for Admin API and persistence.
        self.sessions.insert(client_id.to_owned(), session.clone());
        if session.session_expiry_interval > 0 {
            let _ = self.storage.upsert_session(session.to_stored());
        }

        Packet::SubAck(SubAckPacket {
            packet_id: sub.packet_id,
            properties: AckProperties::default(),
            reason_codes,
        })
    }

    fn handle_unsubscribe(
        &self,
        client_id: &str,
        version: ProtocolVersion,
        unsub: UnsubscribePacket,
        session: &mut SessionState,
    ) -> Packet {
        let mut reason_codes = Vec::with_capacity(unsub.filters.len());
        {
            let mut trie = self.router.write();
            for filter in unsub.filters {
                let removed = trie.remove(client_id, &filter);
                session.subscriptions.remove(&filter);
                if version == ProtocolVersion::V5 {
                    reason_codes.push(if removed {
                        reason::SUCCESS
                    } else {
                        reason::NO_SUBSCRIPTION_EXISTED
                    });
                }
            }
            self.metrics
                .subscriptions_count
                .store(trie.len() as i64, Ordering::Relaxed);
        }
        self.sessions.insert(client_id.to_owned(), session.clone());
        if session.session_expiry_interval > 0 {
            let _ = self.storage.upsert_session(session.to_stored());
        }

        Packet::UnsubAck(UnsubAckPacket {
            packet_id: unsub.packet_id,
            properties: AckProperties::default(),
            reason_codes,
        })
    }

    fn finish_connection(
        self: &Arc<Self>,
        conn_id: u64,
        client_id: &str,
        mut session: SessionState,
        will: Option<WillData>,
        clean_disconnect: bool,
    ) {
        // Race-free check: only clean up if this connection is STILL the owner of `client_id`.
        let is_owner = self
            .active_connections
            .remove_if(client_id, |_, c| c.conn_id == conn_id)
            .is_some();

        if !is_owner {
            debug!(client_id = %client_id, conn_id, "connection was taken over; skipping cleanup and will");
            return;
        }

        let now = now_unix_ms();
        let persist = session.session_expiry_interval > 0;

        if persist {
            session.disconnected_at_unix_ms = Some(now);
            let stored = session.to_stored();
            let queued_to_persist: Vec<StoredQueuedMessage> = session
                .offline_queue
                .iter()
                .filter(|m| m.qos != QoS::AtMostOnce)
                .map(|m| StoredQueuedMessage {
                    seq_id: self.next_seq_id.fetch_add(1, Ordering::Relaxed),
                    topic: m.topic.clone(),
                    payload: m.payload.to_vec(),
                    qos: m.qos.as_u8(),
                    retain: m.retain,
                    stored_at_unix_ms: m.stored_at_unix_ms,
                    expiry_interval_secs: m.message_expiry_interval,
                    user_properties: m.user_properties.clone(),
                    content_type: m.content_type.clone(),
                    response_topic: m.response_topic.clone(),
                    correlation_data: m.correlation_data.clone().map(|b| b.to_vec()),
                    payload_format_indicator: m.payload_format_indicator,
                    subscription_identifiers: m.subscription_identifiers.clone(),
                })
                .collect();
            self.sessions.insert(client_id.to_owned(), session.clone());
            let _ = self.storage.upsert_session(stored);
            let _ = self.storage.clear_offline_messages(client_id);
            for q in queued_to_persist {
                let _ = self.storage.enqueue_offline_message(client_id, q);
            }
        } else {
            self.remove_session_and_subs(client_id);
        }

        self.metrics
            .sessions_persistent
            .store(self.sessions.len() as i64, Ordering::Relaxed);

        // Publish Will (immediately or delayed) on abnormal disconnect or DISCONNECT(0x04).
        if !clean_disconnect {
            if let Some(w) = will {
                if w.delay_secs == 0 {
                    self.publish_will(w);
                } else {
                    let expected_gen = session.will_generation;
                    let cid = client_id.to_owned();
                    let state = Arc::clone(self);
                    let delay = Duration::from_secs(w.delay_secs as u64);
                    tokio::spawn(async move {
                        tokio::time::sleep(delay).await;
                        // Cancel if client reconnected (either active now or generation bumped).
                        if state.active_connections.contains_key(&cid) {
                            return;
                        }
                        if let Some(s) = state.sessions.get(&cid) {
                            if s.will_generation != expected_gen {
                                return;
                            }
                        }
                        state.publish_will(w);
                    });
                }
            }
        }
    }

    fn publish_will(&self, w: WillData) {
        let props = PublishProperties {
            payload_format_indicator: w.payload_format_indicator,
            message_expiry_interval: w.message_expiry_interval,
            content_type: w.content_type,
            response_topic: w.response_topic,
            correlation_data: w.correlation_data,
            user_properties: w.user_properties,
            ..Default::default()
        };
        self.publish_message(
            None,
            w.topic,
            w.payload,
            w.qos,
            w.retain,
            props,
            now_unix_ms(),
        );
    }
}
