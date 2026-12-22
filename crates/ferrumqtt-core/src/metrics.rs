use std::fmt::Write;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::time::Instant;

use ferrumqtt_codec::Packet;
use serde::Serialize;

/// Lock-free atomic broker metrics with Prometheus exposition support.
pub struct BrokerMetrics {
    started_at: Instant,
    pub connections_active: AtomicI64,
    pub connections_total: AtomicU64,
    pub sessions_persistent: AtomicI64,
    pub retained_messages_count: AtomicI64,
    pub subscriptions_count: AtomicI64,

    pub messages_published_total: AtomicU64,
    pub messages_delivered_total: AtomicU64,
    pub messages_dropped_total: AtomicU64,
    pub bytes_received_total: AtomicU64,
    pub bytes_sent_total: AtomicU64,
    pub auth_failures_total: AtomicU64,
    pub acl_denials_total: AtomicU64,

    // Packet counters (received / sent) for key packet types
    rx_connect: AtomicU64,
    rx_publish: AtomicU64,
    rx_puback: AtomicU64,
    rx_pubrec: AtomicU64,
    rx_pubrel: AtomicU64,
    rx_pubcomp: AtomicU64,
    rx_subscribe: AtomicU64,
    rx_unsubscribe: AtomicU64,
    rx_pingreq: AtomicU64,
    rx_disconnect: AtomicU64,
    rx_other: AtomicU64,

    tx_connack: AtomicU64,
    tx_publish: AtomicU64,
    tx_puback: AtomicU64,
    tx_pubrec: AtomicU64,
    tx_pubrel: AtomicU64,
    tx_pubcomp: AtomicU64,
    tx_suback: AtomicU64,
    tx_unsuback: AtomicU64,
    tx_pingresp: AtomicU64,
    tx_disconnect: AtomicU64,
    tx_other: AtomicU64,
}

impl Default for BrokerMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl BrokerMetrics {
    pub fn new() -> Self {
        Self {
            started_at: Instant::now(),
            connections_active: AtomicI64::new(0),
            connections_total: AtomicU64::new(0),
            sessions_persistent: AtomicI64::new(0),
            retained_messages_count: AtomicI64::new(0),
            subscriptions_count: AtomicI64::new(0),
            messages_published_total: AtomicU64::new(0),
            messages_delivered_total: AtomicU64::new(0),
            messages_dropped_total: AtomicU64::new(0),
            bytes_received_total: AtomicU64::new(0),
            bytes_sent_total: AtomicU64::new(0),
            auth_failures_total: AtomicU64::new(0),
            acl_denials_total: AtomicU64::new(0),
            rx_connect: AtomicU64::new(0),
            rx_publish: AtomicU64::new(0),
            rx_puback: AtomicU64::new(0),
            rx_pubrec: AtomicU64::new(0),
            rx_pubrel: AtomicU64::new(0),
            rx_pubcomp: AtomicU64::new(0),
            rx_subscribe: AtomicU64::new(0),
            rx_unsubscribe: AtomicU64::new(0),
            rx_pingreq: AtomicU64::new(0),
            rx_disconnect: AtomicU64::new(0),
            rx_other: AtomicU64::new(0),
            tx_connack: AtomicU64::new(0),
            tx_publish: AtomicU64::new(0),
            tx_puback: AtomicU64::new(0),
            tx_pubrec: AtomicU64::new(0),
            tx_pubrel: AtomicU64::new(0),
            tx_pubcomp: AtomicU64::new(0),
            tx_suback: AtomicU64::new(0),
            tx_unsuback: AtomicU64::new(0),
            tx_pingresp: AtomicU64::new(0),
            tx_disconnect: AtomicU64::new(0),
            tx_other: AtomicU64::new(0),
        }
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    pub fn record_rx(&self, pkt: &Packet) {
        let counter = match pkt {
            Packet::Connect(_) => &self.rx_connect,
            Packet::Publish(_) => &self.rx_publish,
            Packet::PubAck(_) => &self.rx_puback,
            Packet::PubRec(_) => &self.rx_pubrec,
            Packet::PubRel(_) => &self.rx_pubrel,
            Packet::PubComp(_) => &self.rx_pubcomp,
            Packet::Subscribe(_) => &self.rx_subscribe,
            Packet::Unsubscribe(_) => &self.rx_unsubscribe,
            Packet::PingReq => &self.rx_pingreq,
            Packet::Disconnect(_) => &self.rx_disconnect,
            _ => &self.rx_other,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_tx(&self, pkt: &Packet) {
        let counter = match pkt {
            Packet::ConnAck(_) => &self.tx_connack,
            Packet::Publish(_) => &self.tx_publish,
            Packet::PubAck(_) => &self.tx_puback,
            Packet::PubRec(_) => &self.tx_pubrec,
            Packet::PubRel(_) => &self.tx_pubrel,
            Packet::PubComp(_) => &self.tx_pubcomp,
            Packet::SubAck(_) => &self.tx_suback,
            Packet::UnsubAck(_) => &self.tx_unsuback,
            Packet::PingResp => &self.tx_pingresp,
            Packet::Disconnect(_) => &self.tx_disconnect,
            _ => &self.tx_other,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> MetricsSnapshot {
        MetricsSnapshot {
            uptime_secs: self.uptime_secs(),
            connections_active: self.connections_active.load(Ordering::Relaxed),
            connections_total: self.connections_total.load(Ordering::Relaxed),
            sessions_persistent: self.sessions_persistent.load(Ordering::Relaxed),
            retained_messages_count: self.retained_messages_count.load(Ordering::Relaxed),
            subscriptions_count: self.subscriptions_count.load(Ordering::Relaxed),
            messages_published_total: self.messages_published_total.load(Ordering::Relaxed),
            messages_delivered_total: self.messages_delivered_total.load(Ordering::Relaxed),
            messages_dropped_total: self.messages_dropped_total.load(Ordering::Relaxed),
            bytes_received_total: self.bytes_received_total.load(Ordering::Relaxed),
            bytes_sent_total: self.bytes_sent_total.load(Ordering::Relaxed),
            auth_failures_total: self.auth_failures_total.load(Ordering::Relaxed),
            acl_denials_total: self.acl_denials_total.load(Ordering::Relaxed),
        }
    }

    pub fn render_prometheus(&self) -> String {
        let s = self.snapshot();
        let mut out = String::with_capacity(2048);

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_uptime_seconds Broker uptime in seconds."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_uptime_seconds gauge");
        let _ = writeln!(out, "ferrumqtt_uptime_seconds {}", s.uptime_secs);

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_connections_active Currently connected MQTT clients."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_connections_active gauge");
        let _ = writeln!(out, "ferrumqtt_connections_active {}", s.connections_active);

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_connections_total Total accepted MQTT connections."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_connections_total counter");
        let _ = writeln!(out, "ferrumqtt_connections_total {}", s.connections_total);

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_sessions_persistent Stored persistent MQTT sessions."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_sessions_persistent gauge");
        let _ = writeln!(
            out,
            "ferrumqtt_sessions_persistent {}",
            s.sessions_persistent
        );

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_retained_messages_count Active retained messages."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_retained_messages_count gauge");
        let _ = writeln!(
            out,
            "ferrumqtt_retained_messages_count {}",
            s.retained_messages_count
        );

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_subscriptions_count Active subscription filters."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_subscriptions_count gauge");
        let _ = writeln!(
            out,
            "ferrumqtt_subscriptions_count {}",
            s.subscriptions_count
        );

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_messages_published_total Total inbound PUBLISH messages."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_messages_published_total counter");
        let _ = writeln!(
            out,
            "ferrumqtt_messages_published_total {}",
            s.messages_published_total
        );

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_messages_delivered_total Total outbound PUBLISH deliveries."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_messages_delivered_total counter");
        let _ = writeln!(
            out,
            "ferrumqtt_messages_delivered_total {}",
            s.messages_delivered_total
        );

        let _ = writeln!(out, "# HELP ferrumqtt_messages_dropped_total Messages dropped due to full queues or limits.");
        let _ = writeln!(out, "# TYPE ferrumqtt_messages_dropped_total counter");
        let _ = writeln!(
            out,
            "ferrumqtt_messages_dropped_total {}",
            s.messages_dropped_total
        );

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_bytes_received_total Approximate payload bytes received."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_bytes_received_total counter");
        let _ = writeln!(
            out,
            "ferrumqtt_bytes_received_total {}",
            s.bytes_received_total
        );

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_bytes_sent_total Approximate payload bytes sent."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_bytes_sent_total counter");
        let _ = writeln!(out, "ferrumqtt_bytes_sent_total {}", s.bytes_sent_total);

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_auth_failures_total Failed authentication attempts."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_auth_failures_total counter");
        let _ = writeln!(
            out,
            "ferrumqtt_auth_failures_total {}",
            s.auth_failures_total
        );

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_acl_denials_total ACL denied operations."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_acl_denials_total counter");
        let _ = writeln!(out, "ferrumqtt_acl_denials_total {}", s.acl_denials_total);

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_packets_received_total Inbound MQTT packets by type."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_packets_received_total counter");
        for (name, c) in [
            ("CONNECT", &self.rx_connect),
            ("PUBLISH", &self.rx_publish),
            ("PUBACK", &self.rx_puback),
            ("PUBREC", &self.rx_pubrec),
            ("PUBREL", &self.rx_pubrel),
            ("PUBCOMP", &self.rx_pubcomp),
            ("SUBSCRIBE", &self.rx_subscribe),
            ("UNSUBSCRIBE", &self.rx_unsubscribe),
            ("PINGREQ", &self.rx_pingreq),
            ("DISCONNECT", &self.rx_disconnect),
            ("OTHER", &self.rx_other),
        ] {
            let _ = writeln!(
                out,
                "ferrumqtt_packets_received_total{{type=\"{name}\"}} {}",
                c.load(Ordering::Relaxed)
            );
        }

        let _ = writeln!(
            out,
            "# HELP ferrumqtt_packets_sent_total Outbound MQTT packets by type."
        );
        let _ = writeln!(out, "# TYPE ferrumqtt_packets_sent_total counter");
        for (name, c) in [
            ("CONNACK", &self.tx_connack),
            ("PUBLISH", &self.tx_publish),
            ("PUBACK", &self.tx_puback),
            ("PUBREC", &self.tx_pubrec),
            ("PUBREL", &self.tx_pubrel),
            ("PUBCOMP", &self.tx_pubcomp),
            ("SUBACK", &self.tx_suback),
            ("UNSUBACK", &self.tx_unsuback),
            ("PINGRESP", &self.tx_pingresp),
            ("DISCONNECT", &self.tx_disconnect),
            ("OTHER", &self.tx_other),
        ] {
            let _ = writeln!(
                out,
                "ferrumqtt_packets_sent_total{{type=\"{name}\"}} {}",
                c.load(Ordering::Relaxed)
            );
        }

        out
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct MetricsSnapshot {
    pub uptime_secs: u64,
    pub connections_active: i64,
    pub connections_total: u64,
    pub sessions_persistent: i64,
    pub retained_messages_count: i64,
    pub subscriptions_count: i64,
    pub messages_published_total: u64,
    pub messages_delivered_total: u64,
    pub messages_dropped_total: u64,
    pub bytes_received_total: u64,
    pub bytes_sent_total: u64,
    pub auth_failures_total: u64,
    pub acl_denials_total: u64,
}
