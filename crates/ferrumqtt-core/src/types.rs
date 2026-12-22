use bytes::Bytes;
use ferrumqtt_codec::QoS;
use serde::Serialize;

/// Broker engine tuning options.
#[derive(Debug, Clone)]
pub struct BrokerOptions {
    pub node_name: String,
    pub max_connections: usize,
    pub max_packet_size: u32,
    pub receive_maximum: u16,
    pub topic_alias_max: u16,
    pub max_qos: u8,
    pub default_keep_alive: u16,
    pub max_inflight_queue: usize,
    pub sys_interval_secs: u64,
}

impl Default for BrokerOptions {
    fn default() -> Self {
        Self {
            node_name: "ferrumqtt@localhost".into(),
            max_connections: 100_000,
            max_packet_size: 4 * 1024 * 1024,
            receive_maximum: 65_535,
            topic_alias_max: 64,
            max_qos: 2,
            default_keep_alive: 60,
            max_inflight_queue: 16_384,
            sys_interval_secs: 10,
        }
    }
}

/// Internal message routed from publisher (or retained store / will) to a subscriber.
#[derive(Debug, Clone)]
pub struct RoutedPublish {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
    pub stored_at_unix_ms: u64,
    pub message_expiry_interval: Option<u32>,
    pub payload_format_indicator: Option<u8>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Bytes>,
    pub user_properties: Vec<(String, String)>,
    pub subscription_identifiers: Vec<u32>,
}

/// Events sent over the per-connection outbound channel.
#[derive(Debug, Clone)]
pub enum OutboundEvent {
    Deliver(RoutedPublish),
    ForceDisconnect {
        reason_code: u8,
        reason_string: Option<String>,
    },
}

/// Active Last Will & Testament attached to a connected session.
#[derive(Debug, Clone)]
pub struct WillData {
    pub topic: String,
    pub payload: Bytes,
    pub qos: QoS,
    pub retain: bool,
    pub delay_secs: u32,
    pub message_expiry_interval: Option<u32>,
    pub payload_format_indicator: Option<u8>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Bytes>,
    pub user_properties: Vec<(String, String)>,
}

/// Client info snapshot returned by HTTP Admin API.
#[derive(Debug, Clone, Serialize)]
pub struct ClientInfo {
    pub client_id: String,
    pub connected: bool,
    pub username: Option<String>,
    pub peer_addr: Option<String>,
    pub transport: Option<String>,
    pub protocol_version: u8,
    pub session_expiry_interval: u32,
    pub subscriptions_count: usize,
    pub queued_messages: usize,
    pub connected_at_unix_ms: Option<u64>,
    pub disconnected_at_unix_ms: Option<u64>,
}

/// Subscription entry returned by HTTP Admin API.
#[derive(Debug, Clone, Serialize)]
pub struct SubscriptionInfo {
    pub client_id: String,
    pub filter: String,
    pub shared_group: Option<String>,
    pub max_qos: u8,
    pub no_local: bool,
    pub retain_as_published: bool,
    pub retain_handling: u8,
    pub subscription_id: Option<u32>,
}

/// Retained message summary returned by HTTP Admin API.
#[derive(Debug, Clone, Serialize)]
pub struct RetainedInfo {
    pub topic: String,
    pub payload_len: usize,
    pub qos: u8,
    pub stored_at_unix_ms: u64,
    pub remaining_expiry_secs: Option<u32>,
    pub payload_preview: String,
    pub is_utf8: bool,
    pub content_type: Option<String>,
}

/// Aggregated broker stats returned by `/api/v1/stats`.
#[derive(Debug, Clone, Serialize)]
pub struct BrokerStatsSnapshot {
    pub node_name: String,
    pub version: &'static str,
    pub storage_engine: &'static str,
    pub draining: bool,
    pub allow_anonymous: bool,
    pub users_count: usize,
    pub acl_rules_count: usize,
    pub metrics: crate::metrics::MetricsSnapshot,
}
