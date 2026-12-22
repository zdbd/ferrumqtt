use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use bytes::Bytes;
use clap::Parser;
use ferrumqtt_codec::{
    AckProperties, ConnectPacket, ConnectProperties, DisconnectPacket, MqttCodec, Packet,
    ProtocolVersion, PubAckPacket, PubCompPacket, PubRecPacket, PubRelPacket, PublishPacket,
    PublishProperties, QoS, SubscribePacket, SubscribeProperties, SubscriptionFilter,
    DEFAULT_MAX_PACKET_SIZE,
};
use futures_util::{SinkExt, StreamExt};
use serde::Serialize;
use tokio::net::TcpStream;
use tokio::sync::{Barrier, Mutex};
use tokio_util::codec::Framed;

#[derive(Debug, Parser)]
#[command(
    name = "ferrumqtt-bench",
    version,
    about = "Async MQTT v5 throughput & latency benchmark"
)]
struct Args {
    /// Broker TCP address
    #[arg(long, default_value = "127.0.0.1:1883")]
    host: String,
    /// Number of subscriber clients
    #[arg(short, long, default_value_t = 4)]
    subs: usize,
    /// Number of publisher clients
    #[arg(short, long, default_value_t = 4)]
    pubs: usize,
    /// Messages sent per publisher
    #[arg(short, long, default_value_t = 2500)]
    count: usize,
    /// Payload size in bytes (minimum 8 to embed timestamp)
    #[arg(long, default_value_t = 128)]
    size: usize,
    /// QoS level (0, 1, or 2)
    #[arg(short, long, default_value_t = 0)]
    qos: u8,
    /// Topic prefix
    #[arg(long, default_value = "bench/topic")]
    topic: String,
    /// Use shared subscription across subscribers ($share/bench/...)
    #[arg(long)]
    shared: bool,
    /// Output JSON summary
    #[arg(long)]
    json: bool,
}

#[derive(Debug, Serialize)]
struct BenchSummary {
    qos: u8,
    publishers: usize,
    subscribers: usize,
    payload_bytes: usize,
    shared: bool,
    published_total: usize,
    delivered_total: usize,
    elapsed_secs: f64,
    publish_msgs_per_sec: f64,
    delivery_msgs_per_sec: f64,
    delivery_mb_per_sec: f64,
    latency_min_us: u64,
    latency_p50_us: u64,
    latency_p95_us: u64,
    latency_p99_us: u64,
    latency_max_us: u64,
}

fn now_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

async fn connect_v5(host: &str, client_id: String) -> Result<Framed<TcpStream, MqttCodec>> {
    let stream = TcpStream::connect(host)
        .await
        .with_context(|| format!("connect {host}"))?;
    let _ = stream.set_nodelay(true);
    let mut framed = Framed::new(
        stream,
        MqttCodec::new(Some(ProtocolVersion::V5), DEFAULT_MAX_PACKET_SIZE),
    );
    framed
        .send(Packet::Connect(ConnectPacket {
            protocol_version: ProtocolVersion::V5,
            clean_start: true,
            keep_alive: 120,
            properties: ConnectProperties {
                receive_maximum: Some(4096),
                ..Default::default()
            },
            client_id,
            will: None,
            username: None,
            password: None,
        }))
        .await?;
    match framed.next().await {
        Some(Ok(Packet::ConnAck(ack))) if ack.reason_code == 0x00 => Ok(framed),
        other => anyhow::bail!("CONNECT failed: {other:?}"),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let qos = QoS::from_u8(args.qos)?;
    let payload_size = args.size.max(8);
    let total_published = args.pubs * args.count;
    let expected_delivered = if args.shared {
        total_published
    } else {
        total_published * args.subs
    };
    let sub_filter = if args.shared {
        format!("$share/bench/{}/#", args.topic)
    } else {
        format!("{}/#", args.topic)
    };

    let ready_barrier = Arc::new(Barrier::new(args.subs + 1));
    let latencies = Arc::new(Mutex::new(Vec::<u64>::with_capacity(expected_delivered)));
    let delivered_counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let (done_tx, done_rx) = tokio::sync::watch::channel(false);

    let mut sub_handles = Vec::with_capacity(args.subs);
    for i in 0..args.subs {
        let host = args.host.clone();
        let filter = sub_filter.clone();
        let barrier = Arc::clone(&ready_barrier);
        let lats = Arc::clone(&latencies);
        let del_ctr = Arc::clone(&delivered_counter);
        let sub_done_tx = done_tx.clone();
        let mut sub_done_rx = done_rx.clone();
        let target = if args.shared { 0 } else { total_published };
        let is_shared = args.shared;

        sub_handles.push(tokio::spawn(async move {
            let mut framed = connect_v5(&host, format!("bench-sub-{i}")).await?;
            framed
                .send(Packet::Subscribe(SubscribePacket {
                    packet_id: 1,
                    properties: SubscribeProperties::default(),
                    filters: vec![SubscriptionFilter {
                        filter,
                        qos,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: 0,
                    }],
                }))
                .await?;
            match framed.next().await {
                Some(Ok(Packet::SubAck(_))) => {}
                other => anyhow::bail!("SUBACK failed: {other:?}"),
            }
            barrier.wait().await;

            let mut local_lats = Vec::with_capacity(if is_shared {
                expected_delivered / 2
            } else {
                target
            });
            let mut local_count = 0usize;

            loop {
                if !is_shared && local_count >= target {
                    break;
                }
                if is_shared
                    && del_ctr.load(std::sync::atomic::Ordering::Relaxed) >= expected_delivered
                {
                    break;
                }
                let pkt = if is_shared {
                    tokio::select! {
                        changed = sub_done_rx.changed() => {
                            if changed.is_ok() && *sub_done_rx.borrow() {
                                break;
                            }
                            continue;
                        }
                        next = tokio::time::timeout(Duration::from_secs(2), framed.next()) => {
                            match next {
                                Ok(Some(Ok(p))) => p,
                                _ => break,
                            }
                        }
                    }
                } else {
                    match tokio::time::timeout(Duration::from_secs(2), framed.next()).await {
                        Ok(Some(Ok(p))) => p,
                        _ => break,
                    }
                };
                match pkt {
                    Packet::Publish(p) => {
                        if p.payload.len() >= 8 {
                            let sent = u64::from_le_bytes(p.payload[..8].try_into().unwrap());
                            let lat_us = now_nanos().saturating_sub(sent) / 1000;
                            local_lats.push(lat_us);
                        }
                        match p.qos {
                            QoS::AtMostOnce => {}
                            QoS::AtLeastOnce => {
                                if let Some(pid) = p.packet_id {
                                    framed
                                        .send(Packet::PubAck(PubAckPacket {
                                            packet_id: pid,
                                            reason_code: 0x00,
                                            properties: AckProperties::default(),
                                        }))
                                        .await?;
                                }
                            }
                            QoS::ExactlyOnce => {
                                if let Some(pid) = p.packet_id {
                                    framed
                                        .send(Packet::PubRec(PubRecPacket {
                                            packet_id: pid,
                                            reason_code: 0x00,
                                            properties: AckProperties::default(),
                                        }))
                                        .await?;
                                }
                            }
                        }
                        local_count += 1;
                        let prev = del_ctr.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if prev + 1 >= expected_delivered {
                            let _ = sub_done_tx.send(true);
                        }
                    }
                    Packet::PubRel(rel) => {
                        framed
                            .send(Packet::PubComp(PubCompPacket {
                                packet_id: rel.packet_id,
                                reason_code: 0x00,
                                properties: AckProperties::default(),
                            }))
                            .await?;
                    }
                    _ => {}
                }
            }
            let _ = framed
                .send(Packet::Disconnect(DisconnectPacket::default()))
                .await;
            lats.lock().await.extend(local_lats);
            Ok::<usize, anyhow::Error>(local_count)
        }));
    }

    ready_barrier.wait().await;
    let start = Instant::now();

    let mut pub_handles = Vec::with_capacity(args.pubs);
    for i in 0..args.pubs {
        let host = args.host.clone();
        let topic = format!("{}/{i}", args.topic);
        let count = args.count;
        pub_handles.push(tokio::spawn(async move {
            let mut framed = connect_v5(&host, format!("bench-pub-{i}")).await?;
            let mut payload = vec![0x42u8; payload_size];
            let mut pid = 1u16;
            for _ in 0..count {
                let ts = now_nanos().to_le_bytes();
                payload[..8].copy_from_slice(&ts);
                let packet_id = if qos == QoS::AtMostOnce {
                    None
                } else {
                    let cur = pid;
                    pid = if pid == u16::MAX { 1 } else { pid + 1 };
                    Some(cur)
                };
                framed
                    .send(Packet::Publish(PublishPacket {
                        dup: false,
                        qos,
                        retain: false,
                        topic: topic.clone(),
                        packet_id,
                        properties: PublishProperties::default(),
                        payload: Bytes::copy_from_slice(&payload),
                    }))
                    .await?;
                match qos {
                    QoS::AtMostOnce => {}
                    QoS::AtLeastOnce => match framed.next().await {
                        Some(Ok(Packet::PubAck(_))) => {}
                        other => anyhow::bail!("expected PUBACK, got {other:?}"),
                    },
                    QoS::ExactlyOnce => {
                        match framed.next().await {
                            Some(Ok(Packet::PubRec(rec))) => {
                                framed
                                    .send(Packet::PubRel(PubRelPacket {
                                        packet_id: rec.packet_id,
                                        reason_code: 0x00,
                                        properties: AckProperties::default(),
                                    }))
                                    .await?;
                            }
                            other => anyhow::bail!("expected PUBREC, got {other:?}"),
                        }
                        match framed.next().await {
                            Some(Ok(Packet::PubComp(_))) => {}
                            other => anyhow::bail!("expected PUBCOMP, got {other:?}"),
                        }
                    }
                }
            }
            let _ = framed
                .send(Packet::Disconnect(DisconnectPacket::default()))
                .await;
            Ok::<(), anyhow::Error>(())
        }));
    }

    for h in pub_handles {
        h.await??;
    }
    let pub_elapsed = start.elapsed().as_secs_f64().max(0.0001);

    let mut delivered_total = 0usize;
    for h in sub_handles {
        delivered_total += h.await??;
    }
    let total_elapsed = start.elapsed().as_secs_f64().max(0.0001);

    let mut lats = latencies.lock().await;
    lats.sort_unstable();
    let pct = |p: f64| -> u64 {
        if lats.is_empty() {
            return 0;
        }
        let idx = ((lats.len() - 1) as f64 * p).round() as usize;
        lats[idx.min(lats.len() - 1)]
    };

    let summary = BenchSummary {
        qos: args.qos,
        publishers: args.pubs,
        subscribers: args.subs,
        payload_bytes: payload_size,
        shared: args.shared,
        published_total: total_published,
        delivered_total,
        elapsed_secs: total_elapsed,
        publish_msgs_per_sec: total_published as f64 / pub_elapsed,
        delivery_msgs_per_sec: delivered_total as f64 / total_elapsed,
        delivery_mb_per_sec: (delivered_total as f64 * payload_size as f64)
            / (1024.0 * 1024.0)
            / total_elapsed,
        latency_min_us: lats.first().copied().unwrap_or(0),
        latency_p50_us: pct(0.50),
        latency_p95_us: pct(0.95),
        latency_p99_us: pct(0.99),
        latency_max_us: lats.last().copied().unwrap_or(0),
    };

    if args.json {
        println!("{}", serde_json::to_string_pretty(&summary)?);
    } else {
        println!("=== ferrumqtt-bench Summary ===");
        println!(
            "QoS: {} | Pubs: {} | Subs: {} | Payload: {} B | Shared: {}",
            summary.qos,
            summary.publishers,
            summary.subscribers,
            summary.payload_bytes,
            summary.shared
        );
        println!(
            "Published: {} | Delivered: {} | Elapsed: {:.3}s",
            summary.published_total, summary.delivered_total, summary.elapsed_secs
        );
        println!("Publish rate:  {:.0} msg/s", summary.publish_msgs_per_sec);
        println!(
            "Delivery rate: {:.0} msg/s ({:.2} MB/s)",
            summary.delivery_msgs_per_sec, summary.delivery_mb_per_sec
        );
        println!(
            "Latency (us):  min={}  p50={}  p95={}  p99={}  max={}",
            summary.latency_min_us,
            summary.latency_p50_us,
            summary.latency_p95_us,
            summary.latency_p99_us,
            summary.latency_max_us
        );
    }
    Ok(())
}
