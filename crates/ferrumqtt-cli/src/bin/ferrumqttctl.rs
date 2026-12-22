use std::path::PathBuf;

use anyhow::{Context, Result};
use bytes::Bytes;
use clap::{Parser, Subcommand};
use ferrumqtt_auth::{hash_password_argon2, hash_password_sha256, AclRule, UserEntry};
use ferrumqtt_codec::{
    AckProperties, ConnectPacket, ConnectProperties, DisconnectPacket, MqttCodec, Packet,
    ProtocolVersion, PubAckPacket, PubCompPacket, PubRecPacket, PubRelPacket, PublishPacket,
    PublishProperties, QoS, SubscribePacket, SubscribeProperties, SubscriptionFilter,
    DEFAULT_MAX_PACKET_SIZE,
};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio_util::codec::Framed;
use uuid::Uuid;

#[derive(Debug, Parser)]
#[command(
    name = "ferrumqttctl",
    version,
    about = "Admin and diagnostic CLI for ferrumqtt"
)]
struct Cli {
    /// Base URL of ferrumqttd HTTP Admin API
    #[arg(long, default_value = "http://127.0.0.1:9090")]
    api: String,

    #[command(subcommand)]
    cmd: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Show broker status summary
    Status,
    /// Manage connected clients and persistent sessions
    Clients {
        #[command(subcommand)]
        action: ClientAction,
    },
    /// List active subscriptions
    Subscriptions,
    /// Inspect or delete retained messages
    Retained {
        #[command(subcommand)]
        action: RetainedAction,
    },
    /// Trigger live configuration, user, and ACL reload
    Reload,
    /// Generate a password hash for users_acl.toml
    HashPassword {
        /// Plaintext password to hash
        #[arg(short, long)]
        password: String,
        /// Hashing algorithm: argon2 or sha256
        #[arg(short, long, default_value = "argon2")]
        algorithm: String,
    },
    /// Validate a ferrumqtt.toml or users_acl.toml configuration file
    CheckConfig { path: PathBuf },
    /// Publish a single MQTT v5.0 message via TCP
    Pub {
        #[arg(long, default_value = "127.0.0.1:1883")]
        host: String,
        #[arg(short, long)]
        topic: String,
        #[arg(short, long)]
        message: String,
        #[arg(short, long, default_value_t = 0)]
        qos: u8,
        #[arg(short, long)]
        retain: bool,
        #[arg(short, long)]
        username: Option<String>,
        #[arg(short = 'P', long)]
        password: Option<String>,
        #[arg(long)]
        client_id: Option<String>,
    },
    /// Subscribe to an MQTT v5.0 topic filter via TCP
    Sub {
        #[arg(long, default_value = "127.0.0.1:1883")]
        host: String,
        #[arg(short, long)]
        topic: String,
        #[arg(short, long, default_value_t = 0)]
        qos: u8,
        #[arg(short, long)]
        count: Option<usize>,
        #[arg(short, long)]
        username: Option<String>,
        #[arg(short = 'P', long)]
        password: Option<String>,
        #[arg(long)]
        client_id: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
enum ClientAction {
    List,
    Kick {
        client_id: String,
        #[arg(long)]
        clean: bool,
    },
}

#[derive(Debug, Subcommand)]
enum RetainedAction {
    List,
    Delete { topic: String },
}

#[derive(Debug, Deserialize)]
struct MinimalBrokerConfig {
    #[serde(default)]
    server: MinimalServer,
    #[serde(default)]
    storage: MinimalStorage,
    #[serde(default)]
    security: MinimalSecurity,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct MinimalServer {
    max_qos: Option<u8>,
    receive_maximum: Option<u16>,
    max_packet_size: Option<u32>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct MinimalStorage {
    engine: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default)]
struct MinimalSecurity {
    external_acl_file: Option<PathBuf>,
    users: Vec<UserEntry>,
    acl: Vec<AclRule>,
}

#[derive(Debug, Deserialize)]
struct ExternalAcl {
    #[serde(default)]
    users: Vec<UserEntry>,
    #[serde(default)]
    acl: Vec<AclRule>,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let api = cli.api.trim_end_matches('/');

    match cli.cmd {
        Command::Status => {
            let client = reqwest::Client::new();
            let val: serde_json::Value = client
                .get(format!("{api}/api/v1/stats"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            println!("{}", serde_json::to_string_pretty(&val)?);
        }
        Command::Clients { action } => {
            let client = reqwest::Client::new();
            match action {
                ClientAction::List => {
                    let val: serde_json::Value = client
                        .get(format!("{api}/api/v1/clients"))
                        .send()
                        .await?
                        .error_for_status()?
                        .json()
                        .await?;
                    println!("{}", serde_json::to_string_pretty(&val)?);
                }
                ClientAction::Kick { client_id, clean } => {
                    let url = format!("{api}/api/v1/clients/{client_id}?clean={clean}");
                    let resp = client.delete(url).send().await?;
                    let status = resp.status();
                    let body = resp.text().await?;
                    println!("{body}");
                    if !status.is_success() {
                        anyhow::bail!("kick failed with HTTP {status}");
                    }
                }
            }
        }
        Command::Subscriptions => {
            let client = reqwest::Client::new();
            let val: serde_json::Value = client
                .get(format!("{api}/api/v1/subscriptions"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            println!("{}", serde_json::to_string_pretty(&val)?);
        }
        Command::Retained { action } => {
            let client = reqwest::Client::new();
            match action {
                RetainedAction::List => {
                    let val: serde_json::Value = client
                        .get(format!("{api}/api/v1/retained"))
                        .send()
                        .await?
                        .error_for_status()?
                        .json()
                        .await?;
                    println!("{}", serde_json::to_string_pretty(&val)?);
                }
                RetainedAction::Delete { topic } => {
                    let t = topic.trim_start_matches('/');
                    let resp = client
                        .delete(format!("{api}/api/v1/retained/{t}"))
                        .send()
                        .await?;
                    let status = resp.status();
                    let body = resp.text().await?;
                    println!("{body}");
                    if !status.is_success() {
                        anyhow::bail!("delete retained failed with HTTP {status}");
                    }
                }
            }
        }
        Command::Reload => {
            let client = reqwest::Client::new();
            let val: serde_json::Value = client
                .post(format!("{api}/api/v1/reload"))
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            println!("{}", serde_json::to_string_pretty(&val)?);
        }
        Command::HashPassword {
            password,
            algorithm,
        } => match algorithm.to_lowercase().as_str() {
            "argon2" | "argon2id" => println!("{}", hash_password_argon2(&password)?),
            "sha256" => println!("{}", hash_password_sha256(&password)),
            other => anyhow::bail!("unsupported algorithm '{other}' (use argon2 or sha256)"),
        },
        Command::CheckConfig { path } => {
            let raw = std::fs::read_to_string(&path)
                .with_context(|| format!("failed to read {}", path.display()))?;
            let cfg: MinimalBrokerConfig = toml::from_str(&raw)
                .with_context(|| format!("invalid TOML syntax in {}", path.display()))?;
            if let Some(q) = cfg.server.max_qos {
                if q > 2 {
                    anyhow::bail!("server.max_qos must be 0..=2");
                }
            }
            if let Some(rm) = cfg.server.receive_maximum {
                if rm == 0 {
                    anyhow::bail!("server.receive_maximum must be >= 1");
                }
            }
            if let Some(mps) = cfg.server.max_packet_size {
                if mps < 16 {
                    anyhow::bail!("server.max_packet_size must be >= 16");
                }
            }
            if let Some(eng) = cfg.storage.engine.as_deref() {
                if eng != "wal" && eng != "memory" {
                    anyhow::bail!("storage.engine must be 'wal' or 'memory'");
                }
            }
            let mut total_users = cfg.security.users.len();
            let mut total_acl = cfg.security.acl.len();
            if let Some(ext) = cfg.security.external_acl_file {
                let resolved = if ext.is_absolute() {
                    ext
                } else if let Some(parent) = path.parent() {
                    parent.join(ext)
                } else {
                    ext
                };
                let ext_raw = std::fs::read_to_string(&resolved).with_context(|| {
                    format!("failed to read external ACL {}", resolved.display())
                })?;
                let ext_cfg: ExternalAcl = toml::from_str(&ext_raw).with_context(|| {
                    format!("invalid TOML in external ACL {}", resolved.display())
                })?;
                total_users += ext_cfg.users.len();
                total_acl += ext_cfg.acl.len();
            }
            println!(
                "OK: {} (users={total_users}, acl_rules={total_acl})",
                path.display()
            );
        }
        Command::Pub {
            host,
            topic,
            message,
            qos,
            retain,
            username,
            password,
            client_id,
        } => {
            let qos = QoS::from_u8(qos)?;
            let mut framed = mqtt_connect(&host, client_id, username, password).await?;
            let packet_id = if qos == QoS::AtMostOnce {
                None
            } else {
                Some(1)
            };
            framed
                .send(Packet::Publish(PublishPacket {
                    dup: false,
                    qos,
                    retain,
                    topic,
                    packet_id,
                    properties: PublishProperties::default(),
                    payload: Bytes::from(message),
                }))
                .await?;
            match qos {
                QoS::AtMostOnce => {}
                QoS::AtLeastOnce => match framed.next().await {
                    Some(Ok(Packet::PubAck(ack))) if ack.reason_code < 0x80 => {}
                    other => anyhow::bail!("unexpected PUBACK: {other:?}"),
                },
                QoS::ExactlyOnce => {
                    match framed.next().await {
                        Some(Ok(Packet::PubRec(rec))) if rec.reason_code < 0x80 => {
                            framed
                                .send(Packet::PubRel(PubRelPacket {
                                    packet_id: rec.packet_id,
                                    reason_code: 0x00,
                                    properties: AckProperties::default(),
                                }))
                                .await?;
                        }
                        other => anyhow::bail!("unexpected PUBREC: {other:?}"),
                    }
                    match framed.next().await {
                        Some(Ok(Packet::PubComp(_))) => {}
                        other => anyhow::bail!("unexpected PUBCOMP: {other:?}"),
                    }
                }
            }
            let _ = framed
                .send(Packet::Disconnect(DisconnectPacket::default()))
                .await;
        }
        Command::Sub {
            host,
            topic,
            qos,
            count,
            username,
            password,
            client_id,
        } => {
            let qos = QoS::from_u8(qos)?;
            let mut framed = mqtt_connect(&host, client_id, username, password).await?;
            framed
                .send(Packet::Subscribe(SubscribePacket {
                    packet_id: 1,
                    properties: SubscribeProperties::default(),
                    filters: vec![SubscriptionFilter {
                        filter: topic,
                        qos,
                        no_local: false,
                        retain_as_published: false,
                        retain_handling: 0,
                    }],
                }))
                .await?;
            match framed.next().await {
                Some(Ok(Packet::SubAck(sa))) => {
                    if sa.reason_codes.iter().any(|&c| c >= 0x80) {
                        anyhow::bail!("subscribe rejected: {:?}", sa.reason_codes);
                    }
                }
                other => anyhow::bail!("unexpected SUBACK: {other:?}"),
            }

            let mut received = 0usize;
            while let Some(res) = framed.next().await {
                match res? {
                    Packet::Publish(p) => {
                        let text = String::from_utf8_lossy(&p.payload);
                        println!("{} {}", p.topic, text);
                        if p.qos == QoS::AtLeastOnce {
                            if let Some(pid) = p.packet_id {
                                framed
                                    .send(Packet::PubAck(PubAckPacket {
                                        packet_id: pid,
                                        reason_code: 0x00,
                                        properties: AckProperties::default(),
                                    }))
                                    .await?;
                            }
                        } else if p.qos == QoS::ExactlyOnce {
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
                        received += 1;
                        if count.is_some_and(|max| received >= max) {
                            break;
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
                    Packet::Disconnect(d) => {
                        anyhow::bail!("disconnected by broker: reason 0x{:02X}", d.reason_code);
                    }
                    _ => {}
                }
            }
            let _ = framed
                .send(Packet::Disconnect(DisconnectPacket::default()))
                .await;
        }
    }

    Ok(())
}

async fn mqtt_connect(
    host: &str,
    client_id: Option<String>,
    username: Option<String>,
    password: Option<String>,
) -> Result<Framed<TcpStream, MqttCodec>> {
    let stream = TcpStream::connect(host)
        .await
        .with_context(|| format!("failed to connect to {host}"))?;
    let _ = stream.set_nodelay(true);
    let mut framed = Framed::new(
        stream,
        MqttCodec::new(Some(ProtocolVersion::V5), DEFAULT_MAX_PACKET_SIZE),
    );
    framed
        .send(Packet::Connect(ConnectPacket {
            protocol_version: ProtocolVersion::V5,
            clean_start: true,
            keep_alive: 60,
            properties: ConnectProperties::default(),
            client_id: client_id
                .unwrap_or_else(|| format!("ferrumqttctl-{}", Uuid::new_v4().simple())),
            will: None,
            username,
            password: password.map(Bytes::from),
        }))
        .await?;
    match framed.next().await {
        Some(Ok(Packet::ConnAck(ack))) if ack.reason_code == 0x00 => Ok(framed),
        Some(Ok(Packet::ConnAck(ack))) => {
            anyhow::bail!(
                "CONNECT rejected with reason code 0x{:02X}",
                ack.reason_code
            )
        }
        other => anyhow::bail!("unexpected CONNACK response: {other:?}"),
    }
}
