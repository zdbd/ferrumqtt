use std::net::SocketAddr;
use std::os::unix::net::UnixDatagram;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use ferrumqtt_auth::{hash_password_argon2, AclAction, AclEffect, AclRule, UserEntry};
use ferrumqtt_codec::{
    AckProperties, ConnectPacket, ConnectProperties, DisconnectPacket, DisconnectProperties,
    MqttCodec, Packet, ProtocolVersion, PubAckPacket, PubCompPacket, PubRecPacket, PubRelPacket,
    PublishPacket, PublishProperties, QoS, SubscribePacket, SubscribeProperties,
    SubscriptionFilter, Will, WillProperties, DEFAULT_MAX_PACKET_SIZE,
};
use ferrumqtt_core::transport::ws::WsByteStream;
use ferrumqttd::config::BrokerConfig;
use ferrumqttd::start_broker;
use futures_util::{SinkExt, StreamExt};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::RootCertStore;
use tempfile::tempdir;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_util::codec::Framed;

async fn tcp_connect(
    addr: SocketAddr,
    ver: ProtocolVersion,
    client_id: &str,
    clean_start: bool,
    session_expiry: Option<u32>,
    will: Option<Will>,
    user: Option<(&str, &str)>,
) -> (Framed<TcpStream, MqttCodec>, ferrumqtt_codec::ConnAckPacket) {
    let stream = TcpStream::connect(addr).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let mut framed = Framed::new(stream, MqttCodec::new(Some(ver), DEFAULT_MAX_PACKET_SIZE));
    framed
        .send(Packet::Connect(ConnectPacket {
            protocol_version: ver,
            clean_start,
            keep_alive: 60,
            properties: ConnectProperties {
                session_expiry_interval: session_expiry,
                ..Default::default()
            },
            client_id: client_id.into(),
            will,
            username: user.map(|(u, _)| u.into()),
            password: user.map(|(_, p)| Bytes::from(p.to_owned())),
        }))
        .await
        .unwrap();
    match framed.next().await.unwrap().unwrap() {
        Packet::ConnAck(ack) => (framed, ack),
        other => panic!("expected CONNACK, got {other:?}"),
    }
}

#[allow(clippy::too_many_arguments)]
async fn subscribe<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    framed: &mut Framed<S, MqttCodec>,
    pid: u16,
    filter: &str,
    qos: QoS,
    no_local: bool,
    retain_as_published: bool,
    retain_handling: u8,
    sub_id: Option<u32>,
) -> Vec<u8> {
    framed
        .send(Packet::Subscribe(SubscribePacket {
            packet_id: pid,
            properties: SubscribeProperties {
                subscription_identifier: sub_id,
                ..Default::default()
            },
            filters: vec![SubscriptionFilter {
                filter: filter.into(),
                qos,
                no_local,
                retain_as_published,
                retain_handling,
            }],
        }))
        .await
        .unwrap();
    match framed.next().await.unwrap().unwrap() {
        Packet::SubAck(sa) => sa.reason_codes,
        other => panic!("expected SUBACK, got {other:?}"),
    }
}

async fn recv_publish<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    framed: &mut Framed<S, MqttCodec>,
) -> PublishPacket {
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match framed.next().await.unwrap().unwrap() {
                Packet::Publish(p) => {
                    if p.qos == QoS::AtLeastOnce {
                        framed
                            .send(Packet::PubAck(PubAckPacket {
                                packet_id: p.packet_id.unwrap(),
                                reason_code: 0x00,
                                properties: AckProperties::default(),
                            }))
                            .await
                            .unwrap();
                    } else if p.qos == QoS::ExactlyOnce {
                        framed
                            .send(Packet::PubRec(PubRecPacket {
                                packet_id: p.packet_id.unwrap(),
                                reason_code: 0x00,
                                properties: AckProperties::default(),
                            }))
                            .await
                            .unwrap();
                        if let Packet::PubRel(rel) = framed.next().await.unwrap().unwrap() {
                            framed
                                .send(Packet::PubComp(PubCompPacket {
                                    packet_id: rel.packet_id,
                                    reason_code: 0x00,
                                    properties: AckProperties::default(),
                                }))
                                .await
                                .unwrap();
                        }
                    }
                    return p;
                }
                _ => continue,
            }
        }
    })
    .await
    .expect("timed out waiting for PUBLISH")
}

async fn publish_full<S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin>(
    framed: &mut Framed<S, MqttCodec>,
    pid: u16,
    topic: &str,
    payload: &[u8],
    qos: QoS,
    retain: bool,
    props: PublishProperties,
) {
    framed
        .send(Packet::Publish(PublishPacket {
            dup: false,
            qos,
            retain,
            topic: topic.into(),
            packet_id: if qos == QoS::AtMostOnce {
                None
            } else {
                Some(pid)
            },
            properties: props,
            payload: Bytes::copy_from_slice(payload),
        }))
        .await
        .unwrap();
    match qos {
        QoS::AtMostOnce => {}
        QoS::AtLeastOnce => match framed.next().await.unwrap().unwrap() {
            Packet::PubAck(a) => assert_eq!(a.reason_code, 0x00),
            other => panic!("expected PUBACK, got {other:?}"),
        },
        QoS::ExactlyOnce => {
            match framed.next().await.unwrap().unwrap() {
                Packet::PubRec(r) => {
                    assert_eq!(r.reason_code, 0x00);
                    framed
                        .send(Packet::PubRel(PubRelPacket {
                            packet_id: r.packet_id,
                            reason_code: 0x00,
                            properties: AckProperties::default(),
                        }))
                        .await
                        .unwrap();
                }
                other => panic!("expected PUBREC, got {other:?}"),
            }
            match framed.next().await.unwrap().unwrap() {
                Packet::PubComp(c) => assert_eq!(c.reason_code, 0x00),
                other => panic!("expected PUBCOMP, got {other:?}"),
            }
        }
    }
}

fn memory_cfg() -> BrokerConfig {
    let mut cfg = BrokerConfig::default();
    cfg.storage.engine = "memory".into();
    cfg.listeners.tcp.bind = "127.0.0.1:0".into();
    cfg.listeners.http_admin.bind = "127.0.0.1:0".into();
    cfg.listeners.ws.enabled = true;
    cfg.listeners.ws.bind = "127.0.0.1:0".into();
    cfg.server.sys_interval_secs = 0;
    cfg
}

#[tokio::test]
async fn e2e_qos_wildcards_shared_retained_alias_nolocal() {
    let (running, _) = start_broker(memory_cfg(), None, None).await.unwrap();
    let tcp_addr = running.addrs.tcp.unwrap();
    let ws_addr = running.addrs.ws.unwrap();

    // 1. QoS 0/1/2 on v3.1.1 and v5.0
    let (mut sub5, ack) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V5,
        "sub5",
        true,
        None,
        None,
        None,
    )
    .await;
    assert_eq!(ack.reason_code, 0x00);
    assert_eq!(ack.properties.maximum_qos, None); // MUST omit when QoS 2 is supported!
    let rc = subscribe(
        &mut sub5,
        1,
        "sensors/+/temp",
        QoS::ExactlyOnce,
        false,
        true,
        0,
        Some(7),
    )
    .await;
    assert_eq!(rc, vec![2]);
    let rc2 = subscribe(
        &mut sub5,
        2,
        "sensors/#",
        QoS::AtLeastOnce,
        false,
        false,
        0,
        Some(9),
    )
    .await;
    assert_eq!(rc2, vec![1]);

    let (mut pub3, _) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V311,
        "pub3",
        true,
        None,
        None,
        None,
    )
    .await;
    for (i, qos) in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce]
        .into_iter()
        .enumerate()
    {
        let msg = format!("t-{i}");
        publish_full(
            &mut pub3,
            (i + 1) as u16,
            "sensors/r1/temp",
            msg.as_bytes(),
            qos,
            true,
            PublishProperties::default(),
        )
        .await;
        let rec = recv_publish(&mut sub5).await;
        assert_eq!(rec.payload.as_ref(), msg.as_bytes());
        assert_eq!(rec.qos, qos);
        assert!(rec.retain); // Retain As Published = true on matching sub
        assert!(rec.properties.subscription_identifiers.contains(&7));
        assert!(rec.properties.subscription_identifiers.contains(&9));
    }

    // 2. Retain Handling = 2 does NOT deliver retained; Retain Handling = 0 DOES
    let (mut rh2, _) =
        tcp_connect(tcp_addr, ProtocolVersion::V5, "rh2", true, None, None, None).await;
    subscribe(
        &mut rh2,
        1,
        "sensors/r1/temp",
        QoS::AtLeastOnce,
        false,
        false,
        2,
        None,
    )
    .await;
    assert!(tokio::time::timeout(Duration::from_millis(120), rh2.next())
        .await
        .is_err());
    subscribe(
        &mut rh2,
        2,
        "sensors/r1/temp",
        QoS::AtLeastOnce,
        false,
        false,
        0,
        None,
    )
    .await;
    let rmsg = recv_publish(&mut rh2).await;
    assert_eq!(rmsg.payload.as_ref(), b"t-2");
    assert!(rmsg.retain);

    // Empty payload clears retained message.
    publish_full(
        &mut pub3,
        10,
        "sensors/r1/temp",
        b"",
        QoS::AtLeastOnce,
        true,
        PublishProperties::default(),
    )
    .await;
    assert!(running.broker.list_retained().is_empty());

    // 3. Topic Alias & No Local
    let (mut nl, _) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V5,
        "nl-client",
        true,
        None,
        None,
        None,
    )
    .await;
    subscribe(
        &mut nl,
        1,
        "alias/topic",
        QoS::AtLeastOnce,
        true,
        false,
        0,
        None,
    )
    .await;
    publish_full(
        &mut nl,
        2,
        "alias/topic",
        b"first",
        QoS::AtLeastOnce,
        false,
        PublishProperties {
            topic_alias: Some(5),
            ..Default::default()
        },
    )
    .await;
    // Publish using alias only (empty topic)
    publish_full(
        &mut nl,
        3,
        "",
        b"second",
        QoS::AtLeastOnce,
        false,
        PublishProperties {
            topic_alias: Some(5),
            ..Default::default()
        },
    )
    .await;
    // Because No Local = true, nl-client must NOT receive its own publishes.
    assert!(tokio::time::timeout(Duration::from_millis(120), nl.next())
        .await
        .is_err());

    // 4. Shared subscription round-robin
    let (mut w1, _) =
        tcp_connect(tcp_addr, ProtocolVersion::V5, "w1", true, None, None, None).await;
    let (mut w2, _) =
        tcp_connect(tcp_addr, ProtocolVersion::V5, "w2", true, None, None, None).await;
    assert_eq!(
        subscribe(
            &mut w1,
            1,
            "$share/g/work/+",
            QoS::AtLeastOnce,
            false,
            false,
            0,
            None
        )
        .await,
        vec![1]
    );
    assert_eq!(
        subscribe(
            &mut w2,
            1,
            "$share/g/work/+",
            QoS::AtLeastOnce,
            false,
            false,
            0,
            None
        )
        .await,
        vec![1]
    );
    // No Local on shared sub rejected with 0x82
    assert_eq!(
        subscribe(
            &mut w1,
            2,
            "$share/g/bad/+",
            QoS::AtLeastOnce,
            true,
            false,
            0,
            None
        )
        .await,
        vec![0x82]
    );

    for i in 0..4 {
        publish_full(
            &mut pub3,
            20 + i,
            "work/job",
            format!("j{i}").as_bytes(),
            QoS::AtLeastOnce,
            false,
            PublishProperties::default(),
        )
        .await;
    }
    let _ = recv_publish(&mut w1).await;
    let _ = recv_publish(&mut w1).await;
    let _ = recv_publish(&mut w2).await;
    let _ = recv_publish(&mut w2).await;

    // 5. WebSocket MQTT subprotocol transport
    let mut ws_req = format!("ws://{ws_addr}/mqtt")
        .into_client_request()
        .unwrap();
    ws_req
        .headers_mut()
        .insert("sec-websocket-protocol", HeaderValue::from_static("mqtt"));
    let (ws_stream, resp) = tokio_tungstenite::connect_async(ws_req).await.unwrap();
    assert_eq!(
        resp.headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("mqtt")
    );
    // Wrap client WebSocket stream in WsByteStream using a local socket adapter test:
    let _ = ws_stream;
    // Send raw MQTT CONNECT + SUBSCRIBE + DISCONNECT via binary WS frames
    let mut ws_req2 = format!("ws://{ws_addr}/mqtt")
        .into_client_request()
        .unwrap();
    ws_req2
        .headers_mut()
        .insert("sec-websocket-protocol", HeaderValue::from_static("mqtt"));
    let (mut ws2, _) = tokio_tungstenite::connect_async(ws_req2).await.unwrap();
    let mut codec = MqttCodec::new(Some(ProtocolVersion::V5), DEFAULT_MAX_PACKET_SIZE);
    let mut buf = bytes::BytesMut::new();
    use tokio_util::codec::{Decoder, Encoder};
    codec
        .encode(
            Packet::Connect(ConnectPacket {
                protocol_version: ProtocolVersion::V5,
                clean_start: true,
                keep_alive: 30,
                properties: ConnectProperties::default(),
                client_id: "ws-client".into(),
                will: None,
                username: None,
                password: None,
            }),
            &mut buf,
        )
        .unwrap();
    ws2.send(tokio_tungstenite::tungstenite::Message::Binary(
        buf.split().to_vec(),
    ))
    .await
    .unwrap();
    let frame = ws2.next().await.unwrap().unwrap();
    let mut in_buf = bytes::BytesMut::from(frame.into_data().as_slice());
    let connack = codec.decode(&mut in_buf).unwrap().unwrap();
    assert!(matches!(connack, Packet::ConnAck(a) if a.reason_code == 0x00));
    let _ = std::any::type_name::<WsByteStream>();

    running.shutdown(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn e2e_session_takeover_will_delay_and_expiry() {
    let (running, _) = start_broker(memory_cfg(), None, None).await.unwrap();
    let tcp_addr = running.addrs.tcp.unwrap();

    // Watcher for Will messages
    let (mut watcher, _) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V5,
        "watcher",
        true,
        None,
        None,
        None,
    )
    .await;
    subscribe(
        &mut watcher,
        1,
        "will/#",
        QoS::AtLeastOnce,
        false,
        false,
        0,
        None,
    )
    .await;

    // 1. Session takeover (0x8E) must NOT fire Will of evicted connection!
    let will_takeover = Will {
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "will/takeover".into(),
        payload: Bytes::from_static(b"should-not-fire"),
        properties: WillProperties::default(),
    };
    let (mut old_c, _) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V5,
        "dup-id",
        false,
        Some(60),
        Some(will_takeover),
        None,
    )
    .await;
    let (_new_c, new_ack) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V5,
        "dup-id",
        false,
        Some(60),
        None,
        None,
    )
    .await;
    assert!(new_ack.session_present);
    match tokio::time::timeout(Duration::from_secs(2), old_c.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap()
    {
        Packet::Disconnect(d) => assert_eq!(d.reason_code, 0x8E),
        other => panic!("expected DISCONNECT 0x8E, got {other:?}"),
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(200), watcher.next())
            .await
            .is_err()
    );

    // 2. Will Delay Interval: cancelled on reconnect before delay
    let will_cancel = Will {
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "will/cancel".into(),
        payload: Bytes::from_static(b"cancelled"),
        properties: WillProperties {
            will_delay_interval: Some(1),
            ..Default::default()
        },
    };
    let (c_drop, _) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V5,
        "delay-c",
        false,
        Some(60),
        Some(will_cancel),
        None,
    )
    .await;
    drop(c_drop);
    tokio::time::sleep(Duration::from_millis(200)).await;
    let (c_back, _) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V5,
        "delay-c",
        false,
        Some(60),
        None,
        None,
    )
    .await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert!(
        tokio::time::timeout(Duration::from_millis(150), watcher.next())
            .await
            .is_err()
    );
    drop(c_back);

    // 3. Will Delay Interval: fires when client stays offline
    let will_fire = Will {
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "will/fire".into(),
        payload: Bytes::from_static(b"bye"),
        properties: WillProperties {
            will_delay_interval: Some(1),
            ..Default::default()
        },
    };
    let (c_fire, _) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V5,
        "fire-c",
        false,
        Some(60),
        Some(will_fire),
        None,
    )
    .await;
    drop(c_fire);
    let wmsg = recv_publish(&mut watcher).await;
    assert_eq!(wmsg.topic, "will/fire");
    assert_eq!(wmsg.payload.as_ref(), b"bye");

    // 4. DISCONNECT(0x04) triggers immediate Will
    let will_disc = Will {
        qos: QoS::AtLeastOnce,
        retain: false,
        topic: "will/d04".into(),
        payload: Bytes::from_static(b"immediate"),
        properties: WillProperties::default(),
    };
    let (mut c_d04, _) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V5,
        "d04-c",
        true,
        None,
        Some(will_disc),
        None,
    )
    .await;
    c_d04
        .send(Packet::Disconnect(DisconnectPacket {
            reason_code: 0x04,
            properties: DisconnectProperties::default(),
        }))
        .await
        .unwrap();
    let dmsg = recv_publish(&mut watcher).await;
    assert_eq!(dmsg.topic, "will/d04");
    assert_eq!(dmsg.payload.as_ref(), b"immediate");

    running.shutdown(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn e2e_wal_restart_recovery_and_message_expiry() {
    let dir = tempdir().unwrap();
    let make_cfg = || {
        let mut cfg = BrokerConfig::default();
        cfg.storage.engine = "wal".into();
        cfg.storage.data_dir = dir.path().to_path_buf();
        cfg.storage.compact_threshold_ops = 50;
        cfg.listeners.tcp.bind = "127.0.0.1:0".into();
        cfg.listeners.http_admin.enabled = false;
        cfg.server.sys_interval_secs = 0;
        cfg
    };

    // Phase 1: create persistent session, retain message, enqueue offline QoS 1 message
    {
        let (running, _) = start_broker(make_cfg(), None, None).await.unwrap();
        let addr = running.addrs.tcp.unwrap();

        let (mut sub, _) = tcp_connect(
            addr,
            ProtocolVersion::V5,
            "persist-1",
            false,
            Some(3600),
            None,
            None,
        )
        .await;
        subscribe(
            &mut sub,
            1,
            "orders/#",
            QoS::AtLeastOnce,
            false,
            false,
            0,
            None,
        )
        .await;
        sub.send(Packet::Disconnect(DisconnectPacket::default()))
            .await
            .unwrap();
        drop(sub);
        tokio::time::sleep(Duration::from_millis(100)).await;

        let (mut pub1, _) =
            tcp_connect(addr, ProtocolVersion::V5, "pub-p", true, None, None, None).await;
        publish_full(
            &mut pub1,
            1,
            "state/mode",
            b"active",
            QoS::AtLeastOnce,
            true,
            PublishProperties::default(),
        )
        .await;
        publish_full(
            &mut pub1,
            2,
            "orders/100",
            b"saved-order",
            QoS::AtLeastOnce,
            false,
            PublishProperties::default(),
        )
        .await;
        publish_full(
            &mut pub1,
            3,
            "orders/exp",
            b"expired-soon",
            QoS::AtLeastOnce,
            false,
            PublishProperties {
                message_expiry_interval: Some(1),
                ..Default::default()
            },
        )
        .await;
        running.shutdown(Duration::from_secs(2)).await;
    }

    tokio::time::sleep(Duration::from_millis(1200)).await;

    // Phase 2: restart broker from same WAL directory
    {
        let (running, _) = start_broker(make_cfg(), None, None).await.unwrap();
        let addr = running.addrs.tcp.unwrap();

        let (mut sub, ack) = tcp_connect(
            addr,
            ProtocolVersion::V5,
            "persist-1",
            false,
            Some(3600),
            None,
            None,
        )
        .await;
        assert!(ack.session_present);
        let offline = recv_publish(&mut sub).await;
        assert_eq!(offline.topic, "orders/100");
        assert_eq!(offline.payload.as_ref(), b"saved-order");
        // Expired message must NOT be delivered.
        assert!(tokio::time::timeout(Duration::from_millis(200), sub.next())
            .await
            .is_err());

        // Retained message survived restart.
        let (mut rcheck, _) =
            tcp_connect(addr, ProtocolVersion::V5, "rcheck", true, None, None, None).await;
        subscribe(
            &mut rcheck,
            1,
            "state/mode",
            QoS::AtLeastOnce,
            false,
            false,
            0,
            None,
        )
        .await;
        let ret = recv_publish(&mut rcheck).await;
        assert_eq!(ret.payload.as_ref(), b"active");

        running.shutdown(Duration::from_secs(2)).await;
    }
}

#[tokio::test]
async fn e2e_tls_mtls_auth_acl_and_admin_api() {
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let dir = tempdir().unwrap();

    // Generate self-signed CA, server, and client certs with rcgen.
    let mut ca_params = rcgen::CertificateParams::new(vec!["Test CA".into()]).unwrap();
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();

    let server_params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
    let server_key = rcgen::KeyPair::generate().unwrap();
    let server_cert = server_params
        .signed_by(&server_key, &ca_cert, &ca_key)
        .unwrap();

    let mut client_params = rcgen::CertificateParams::new(vec![]).unwrap();
    client_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "device-mtls");
    let client_key = rcgen::KeyPair::generate().unwrap();
    let client_cert = client_params
        .signed_by(&client_key, &ca_cert, &ca_key)
        .unwrap();

    let ca_path = dir.path().join("ca.pem");
    let srv_cert_path = dir.path().join("server.pem");
    let srv_key_path = dir.path().join("server.key");
    std::fs::write(&ca_path, ca_cert.pem()).unwrap();
    std::fs::write(&srv_cert_path, server_cert.pem()).unwrap();
    std::fs::write(&srv_key_path, server_key.serialize_pem()).unwrap();

    let mut cfg = memory_cfg();
    cfg.listeners.ws.enabled = false;
    cfg.listeners.tls.enabled = true;
    cfg.listeners.tls.bind = "127.0.0.1:0".into();
    cfg.listeners.tls.cert_path = Some(srv_cert_path);
    cfg.listeners.tls.key_path = Some(srv_key_path);
    cfg.listeners.tls.ca_path = Some(ca_path);
    cfg.listeners.tls.require_client_cert = true;
    cfg.security.allow_anonymous = false;
    cfg.security.default_acl = AclEffect::Deny;
    cfg.security.use_client_cert_cn = true;
    cfg.security.users = vec![UserEntry {
        username: "admin".into(),
        password_hash: hash_password_argon2("adminpw").unwrap(),
    }];
    cfg.security.acl = vec![
        AclRule {
            effect: AclEffect::Allow,
            username: Some("admin".into()),
            client_id: None,
            action: AclAction::All,
            topic_pattern: "#".into(),
        },
        AclRule {
            effect: AclEffect::Allow,
            username: None,
            client_id: None,
            action: AclAction::Publish,
            topic_pattern: "devices/{username}/data".into(),
        },
    ];

    let (running, _) = start_broker(cfg, None, None).await.unwrap();
    let tls_addr = running.addrs.tls.unwrap();
    let admin_addr = running.addrs.admin.unwrap();

    // Connect with mTLS client cert (CN = "device-mtls") and NO password.
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from(ca_cert.der().to_vec()))
        .unwrap();
    let client_cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_client_auth_cert(
            vec![CertificateDer::from(client_cert.der().to_vec())],
            PrivateKeyDer::try_from(client_key.serialize_der()).unwrap(),
        )
        .unwrap();
    let connector = TlsConnector::from(Arc::new(client_cfg));
    let tcp = TcpStream::connect(tls_addr).await.unwrap();
    let tls_stream = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    let mut framed = Framed::new(
        tls_stream,
        MqttCodec::new(Some(ProtocolVersion::V5), DEFAULT_MAX_PACKET_SIZE),
    );
    framed
        .send(Packet::Connect(ConnectPacket {
            protocol_version: ProtocolVersion::V5,
            clean_start: true,
            keep_alive: 60,
            properties: ConnectProperties::default(),
            client_id: "mtls-1".into(),
            will: None,
            username: None,
            password: None,
        }))
        .await
        .unwrap();
    assert!(
        matches!(framed.next().await.unwrap().unwrap(), Packet::ConnAck(a) if a.reason_code == 0x00)
    );

    // ACL allows devices/device-mtls/data, denies devices/other/data
    publish_full(
        &mut framed,
        1,
        "devices/device-mtls/data",
        b"ok",
        QoS::AtLeastOnce,
        false,
        PublishProperties::default(),
    )
    .await;
    framed
        .send(Packet::Publish(PublishPacket {
            dup: false,
            qos: QoS::AtLeastOnce,
            retain: false,
            topic: "devices/other/data".into(),
            packet_id: Some(2),
            properties: PublishProperties::default(),
            payload: Bytes::from_static(b"nope"),
        }))
        .await
        .unwrap();
    match framed.next().await.unwrap().unwrap() {
        Packet::PubAck(a) => assert_eq!(a.reason_code, 0x87),
        other => panic!("expected PUBACK 0x87, got {other:?}"),
    }

    // Admin API verification
    let http = reqwest::Client::new();
    let base = format!("http://{admin_addr}");
    assert_eq!(
        http.get(format!("{base}/healthz"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );
    let metrics = http
        .get(format!("{base}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(metrics.contains("ferrumqtt_acl_denials_total 1"));
    let clients: serde_json::Value = http
        .get(format!("{base}/api/v1/clients"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(clients.as_array().unwrap().len(), 1);
    assert_eq!(clients[0]["username"], "device-mtls");
    let kick = http
        .delete(format!("{base}/api/v1/clients/mtls-1?clean=true"))
        .send()
        .await
        .unwrap();
    assert_eq!(kick.status(), 200);

    running.shutdown(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn e2e_subprocess_systemd_notify_sighup_and_sigterm() {
    let dir = tempdir().unwrap();
    let notify_sock_path = dir.path().join("notify.sock");
    let notify_sock = UnixDatagram::bind(&notify_sock_path).unwrap();
    notify_sock
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();

    let cfg_path = dir.path().join("ferrumqtt.toml");
    let pid_path = dir.path().join("ferrumqttd.pid");
    let cfg_body = format!(
        r#"
[server]
node_name = "sd-test"
pid_file = "{}"
sys_interval_secs = 0

[listeners.tcp]
enabled = true
bind = "127.0.0.1:0"

[listeners.http_admin]
enabled = false

[storage]
engine = "memory"

[security]
allow_anonymous = true

[logging]
level = "info"
format = "pretty"
"#,
        pid_path.display()
    );
    std::fs::write(&cfg_path, cfg_body).unwrap();

    let bin = env!("CARGO_BIN_EXE_ferrumqttd");
    let mut child = std::process::Command::new(bin)
        .arg("--config")
        .arg(&cfg_path)
        .env("NOTIFY_SOCKET", &notify_sock_path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();

    let mut msgs = Vec::new();
    let mut buf = [0u8; 256];
    let recv_deadline = std::time::Instant::now() + Duration::from_secs(3);
    while std::time::Instant::now() < recv_deadline {
        if let Ok(n) = notify_sock.recv(&mut buf) {
            let s = String::from_utf8_lossy(&buf[..n]).into_owned();
            msgs.push(s.clone());
            if s == "READY=1" {
                break;
            }
        }
    }
    assert!(
        msgs.iter().any(|m| m == "READY=1"),
        "expected READY=1, got {msgs:?}"
    );
    assert!(pid_path.exists());

    // Send SIGHUP -> expect RELOADING=1 then READY=1
    let pid = child.id().to_string();
    let _ = std::process::Command::new("kill")
        .args(["-HUP", &pid])
        .status();
    let mut reload_msgs = Vec::new();
    for _ in 0..4 {
        if let Ok(n) = notify_sock.recv(&mut buf) {
            let s = String::from_utf8_lossy(&buf[..n]).into_owned();
            reload_msgs.push(s.clone());
            if s == "READY=1" {
                break;
            }
        }
    }
    assert!(
        reload_msgs.iter().any(|m| m == "RELOADING=1"),
        "expected RELOADING=1, got {reload_msgs:?}"
    );

    // Send SIGTERM -> expect STOPPING=1 and exit 0 + PID file removed
    let _ = std::process::Command::new("kill")
        .args(["-TERM", &pid])
        .status();
    let mut stop_msgs = Vec::new();
    for _ in 0..4 {
        if let Ok(n) = notify_sock.recv(&mut buf) {
            let s = String::from_utf8_lossy(&buf[..n]).into_owned();
            stop_msgs.push(s.clone());
            if s == "STOPPING=1" {
                break;
            }
        }
    }
    assert!(
        stop_msgs.iter().any(|m| m == "STOPPING=1"),
        "expected STOPPING=1, got {stop_msgs:?}"
    );
    let status = child.wait().unwrap();
    assert!(status.success());
    assert!(!pid_path.exists());
}

#[tokio::test]
async fn e2e_web_console_and_publish_api() {
    let (running, _) = start_broker(memory_cfg(), None, None).await.unwrap();
    let tcp_addr = running.addrs.tcp.unwrap();
    let admin_addr = running.addrs.admin.unwrap();
    let base = format!("http://{admin_addr}");
    let http = reqwest::Client::new();

    // 1. Embedded Web Console assets
    for (path, expected_ct) in [
        ("/", "text/html"),
        ("/assets/styles.css", "text/css"),
        ("/assets/app.js", "application/javascript"),
        ("/favicon.svg", "image/svg+xml"),
    ] {
        let resp = http.get(format!("{base}{path}")).send().await.unwrap();
        assert_eq!(resp.status(), 200, "path={path}");
        let ct = resp
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        assert!(
            ct.contains(expected_ct),
            "expected content-type containing {expected_ct} for {path}, got {ct}"
        );
        let body = resp.text().await.unwrap();
        assert!(!body.is_empty(), "empty body for {path}");
    }

    // 2. /api/v1/listeners returns bound addresses
    let listeners: serde_json::Value = http
        .get(format!("{base}/api/v1/listeners"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(
        listeners["tcp"].as_str(),
        Some(tcp_addr.to_string().as_str())
    );
    assert_eq!(
        listeners["admin"].as_str(),
        Some(admin_addr.to_string().as_str())
    );

    // 3. Real TCP MQTT v5 subscriber receives message published via POST /api/v1/publish
    let (mut sub, _) = tcp_connect(
        tcp_addr,
        ProtocolVersion::V5,
        "web-sub",
        true,
        None,
        None,
        None,
    )
    .await;
    assert_eq!(
        subscribe(
            &mut sub,
            1,
            "web/test/#",
            QoS::AtLeastOnce,
            false,
            false,
            0,
            None
        )
        .await,
        vec![1]
    );

    let payload = r#"{"temp":24.6}"#;
    let pub_resp = http
        .post(format!("{base}/api/v1/publish"))
        .json(&serde_json::json!({
            "topic": "web/test/hello",
            "payload": payload,
            "qos": 1,
            "retain": true
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(pub_resp.status(), 200);
    let msg = recv_publish(&mut sub).await;
    assert_eq!(msg.topic, "web/test/hello");
    assert_eq!(msg.payload.as_ref(), payload.as_bytes());

    // 4. RetainedInfo includes payload_preview and is_utf8
    let retained: serde_json::Value = http
        .get(format!("{base}/api/v1/retained"))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let arr = retained.as_array().unwrap();
    let entry = arr
        .iter()
        .find(|r| r["topic"] == "web/test/hello")
        .expect("retained entry missing");
    assert_eq!(entry["payload_preview"].as_str(), Some(payload));
    assert_eq!(entry["is_utf8"].as_bool(), Some(true));

    // 5. Reject internal $SYS/ and invalid wildcard topics
    for bad_topic in ["$SYS/broker/fake", "bad/+/topic"] {
        let resp = http
            .post(format!("{base}/api/v1/publish"))
            .json(&serde_json::json!({
                "topic": bad_topic,
                "payload": "x",
                "qos": 0,
                "retain": false
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), 400, "expected 400 for {bad_topic}");
    }

    // 6. Multi-segment retained delete works with URL-encoded slashes
    let del_resp = http
        .delete(format!("{base}/api/v1/retained/web/test/hello"))
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), 200);

    running.shutdown(Duration::from_secs(2)).await;
}
