pub mod codec;
pub mod error;
pub mod packet;
pub mod properties;
pub mod types;

pub use codec::{MqttCodec, DEFAULT_MAX_PACKET_SIZE};
pub use error::CodecError;
pub use packet::*;
pub use properties::*;
pub use types::{
    filter_covers_filter, topic_matches, validate_topic_filter, validate_topic_name, ParsedFilter,
    ProtocolVersion, QoS,
};

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, Bytes, BytesMut};
    use tokio_util::codec::{Decoder, Encoder};

    fn roundtrip(codec_ver: ProtocolVersion, pkt: Packet) -> Packet {
        let mut enc = MqttCodec::new(Some(codec_ver), DEFAULT_MAX_PACKET_SIZE);
        let mut dec = MqttCodec::new(Some(codec_ver), DEFAULT_MAX_PACKET_SIZE);
        let mut buf = BytesMut::new();
        enc.encode(pkt.clone(), &mut buf).expect("encode failed");
        let out = dec
            .decode(&mut buf)
            .expect("decode failed")
            .expect("incomplete");
        assert!(buf.is_empty(), "leftover bytes");
        out
    }

    #[test]
    fn varint_boundaries_and_errors() {
        for val in [
            0usize,
            127,
            128,
            16_383,
            16_384,
            2_097_151,
            2_097_152,
            268_435_455,
        ] {
            let mut b = BytesMut::new();
            types::encode_var_int(&mut b, val).unwrap();
            assert_eq!(b.len(), types::var_int_len(val).unwrap());
            let (decoded, consumed) = types::try_decode_var_int(&b).unwrap().unwrap();
            assert_eq!(decoded, val);
            assert_eq!(consumed, b.len());
        }
        let mut b = BytesMut::new();
        assert!(types::encode_var_int(&mut b, 268_435_456).is_err());
        assert!(types::try_decode_var_int(&[0xFF, 0xFF, 0xFF, 0xFF]).is_err());
        // Overlong encoding for 0
        assert!(types::try_decode_var_int(&[0x80, 0x00]).is_err());
        // Incomplete
        assert_eq!(types::try_decode_var_int(&[0x80]).unwrap(), None);
    }

    #[test]
    fn utf8_and_topic_validation() {
        let mut buf = BytesMut::new();
        assert!(types::encode_string(&mut buf, "abc\0def").is_err());
        assert!(validate_topic_name("").is_err());
        assert!(validate_topic_name("a/+/b").is_err());
        assert!(validate_topic_name("a/#").is_err());
        assert!(validate_topic_name("sensors/temp/1").is_ok());

        assert_eq!(
            validate_topic_filter("$share/workers/sensors/+/temp").unwrap(),
            ParsedFilter::Shared {
                group: "workers".into(),
                filter: "sensors/+/temp".into(),
            }
        );
        assert!(validate_topic_filter("$share//sensors/#").is_err());
        assert!(validate_topic_filter("$share/a+b/sensors/#").is_err());
        assert!(validate_topic_filter("$share/workers").is_err());
        assert!(validate_topic_filter("a/#/b").is_err());
        assert!(validate_topic_filter("a/+b/c").is_err());
        assert!(validate_topic_filter("a/+/c/#").is_ok());

        assert!(!topic_matches("#", "$SYS/broker/uptime"));
        assert!(!topic_matches("+/broker/uptime", "$SYS/broker/uptime"));
        assert!(topic_matches("$SYS/#", "$SYS/broker/uptime"));
        assert!(topic_matches("sensors/+/temp", "sensors/room1/temp"));
        assert!(topic_matches("sensors/#", "sensors"));
        assert!(filter_covers_filter("sensors/#", "sensors/+/temp"));
        assert!(filter_covers_filter(
            "sensors/#",
            "$share/g1/sensors/+/temp"
        ));
        assert!(!filter_covers_filter("#", "$SYS/broker/version"));
    }

    #[test]
    fn connect_and_will_v311_and_v5_roundtrip() {
        let pkt_v311 = Packet::Connect(ConnectPacket {
            protocol_version: ProtocolVersion::V311,
            clean_start: true,
            keep_alive: 60,
            properties: ConnectProperties::default(),
            client_id: "client-311".into(),
            will: Some(Will {
                qos: QoS::AtLeastOnce,
                retain: true,
                topic: "status/client-311".into(),
                payload: Bytes::from_static(b"offline"),
                properties: WillProperties::default(),
            }),
            username: Some("alice".into()),
            password: Some(Bytes::from_static(b"secret")),
        });
        assert_eq!(roundtrip(ProtocolVersion::V311, pkt_v311.clone()), pkt_v311);

        let pkt_v5 = Packet::Connect(ConnectPacket {
            protocol_version: ProtocolVersion::V5,
            clean_start: false,
            keep_alive: 30,
            properties: ConnectProperties {
                session_expiry_interval: Some(3600),
                receive_maximum: Some(128),
                maximum_packet_size: Some(65536),
                topic_alias_maximum: Some(16),
                request_response_information: Some(1),
                request_problem_information: Some(1),
                user_properties: vec![("env".into(), "linux".into())],
                authentication_method: Some("SCRAM-SHA-256".into()),
                authentication_data: Some(Bytes::from_static(b"\x01\x02")),
            },
            client_id: "client-v5".into(),
            will: Some(Will {
                qos: QoS::ExactlyOnce,
                retain: false,
                topic: "will/client-v5".into(),
                payload: Bytes::from_static(b"gone"),
                properties: WillProperties {
                    will_delay_interval: Some(15),
                    payload_format_indicator: Some(1),
                    message_expiry_interval: Some(120),
                    content_type: Some("text/plain".into()),
                    response_topic: Some("resp/1".into()),
                    correlation_data: Some(Bytes::from_static(b"abc")),
                    user_properties: vec![("reason".into(), "drop".into())],
                },
            }),
            username: Some("bob".into()),
            password: Some(Bytes::from_static(b"pw")),
        });
        // Also test auto-detecting version from first CONNECT when codec starts with None
        let mut enc = MqttCodec::new(None, DEFAULT_MAX_PACKET_SIZE);
        let mut dec = MqttCodec::new(None, DEFAULT_MAX_PACKET_SIZE);
        let mut buf = BytesMut::new();
        enc.encode(pkt_v5.clone(), &mut buf).unwrap();
        let out = dec.decode(&mut buf).unwrap().unwrap();
        assert_eq!(out, pkt_v5);
        assert_eq!(dec.protocol_version(), Some(ProtocolVersion::V5));
    }

    #[test]
    fn connack_never_encodes_max_qos_2() {
        let pkt = Packet::ConnAck(ConnAckPacket {
            session_present: false,
            reason_code: 0x00,
            properties: ConnAckProperties {
                maximum_qos: Some(2), // MUST be omitted on the wire!
                retain_available: Some(1),
                topic_alias_maximum: Some(32),
                shared_subscription_available: Some(1),
                ..Default::default()
            },
        });
        let mut codec = MqttCodec::new(Some(ProtocolVersion::V5), DEFAULT_MAX_PACKET_SIZE);
        let mut buf = BytesMut::new();
        codec.encode(pkt, &mut buf).unwrap();
        // Verify property 0x24 is not emitted.
        let decoded = codec.decode(&mut buf).unwrap().unwrap();
        if let Packet::ConnAck(ack) = decoded {
            assert_eq!(ack.properties.maximum_qos, None);
            assert_eq!(ack.properties.retain_available, Some(1));
        } else {
            panic!("expected CONNACK");
        }
    }

    #[test]
    fn compact_v5_acks_and_disconnect() {
        let mut dec = MqttCodec::new(Some(ProtocolVersion::V5), DEFAULT_MAX_PACKET_SIZE);
        // PUBACK with remaining_len=2 (packet_id=42 only)
        let mut raw = BytesMut::from(&[0x40, 0x02, 0x00, 42][..]);
        let pkt = dec.decode(&mut raw).unwrap().unwrap();
        assert_eq!(
            pkt,
            Packet::PubAck(PubAckPacket {
                packet_id: 42,
                reason_code: 0x00,
                properties: AckProperties::default(),
            })
        );

        // PUBREC with remaining_len=3 (packet_id=7, reason=0x10)
        let mut raw = BytesMut::from(&[0x50, 0x03, 0x00, 7, 0x10][..]);
        let pkt = dec.decode(&mut raw).unwrap().unwrap();
        assert_eq!(
            pkt,
            Packet::PubRec(PubRecPacket {
                packet_id: 7,
                reason_code: 0x10,
                properties: AckProperties::default(),
            })
        );

        // DISCONNECT with remaining_len=0
        let mut raw = BytesMut::from(&[0xE0, 0x00][..]);
        let pkt = dec.decode(&mut raw).unwrap().unwrap();
        assert_eq!(pkt, Packet::Disconnect(DisconnectPacket::default()));

        // DISCONNECT with remaining_len=1 (0x04 Disconnect with Will Message)
        let mut raw = BytesMut::from(&[0xE0, 0x01, 0x04][..]);
        let pkt = dec.decode(&mut raw).unwrap().unwrap();
        assert_eq!(
            pkt,
            Packet::Disconnect(DisconnectPacket {
                reason_code: 0x04,
                properties: DisconnectProperties::default(),
            })
        );
    }

    #[test]
    fn all_remaining_packets_roundtrip() {
        let packets = vec![
            Packet::Publish(PublishPacket {
                dup: true,
                qos: QoS::ExactlyOnce,
                retain: true,
                topic: "".into(),
                packet_id: Some(99),
                properties: PublishProperties {
                    payload_format_indicator: Some(1),
                    message_expiry_interval: Some(60),
                    topic_alias: Some(3),
                    response_topic: Some("r/t".into()),
                    correlation_data: Some(Bytes::from_static(b"corr")),
                    user_properties: vec![("k".into(), "v".into())],
                    subscription_identifiers: vec![1, 200],
                    content_type: Some("application/json".into()),
                },
                payload: Bytes::from_static(b"{\"ok\":true}"),
            }),
            Packet::PubRel(PubRelPacket {
                packet_id: 5,
                reason_code: 0x00,
                properties: AckProperties {
                    reason_string: Some("ok".into()),
                    user_properties: vec![],
                },
            }),
            Packet::PubComp(PubCompPacket {
                packet_id: 5,
                reason_code: 0x92,
                properties: AckProperties::default(),
            }),
            Packet::Subscribe(SubscribePacket {
                packet_id: 11,
                properties: SubscribeProperties {
                    subscription_identifier: Some(42),
                    user_properties: vec![("a".into(), "b".into())],
                },
                filters: vec![SubscriptionFilter {
                    filter: "$share/g1/devices/+/telemetry".into(),
                    qos: QoS::AtLeastOnce,
                    no_local: false,
                    retain_as_published: true,
                    retain_handling: 1,
                }],
            }),
            Packet::SubAck(SubAckPacket {
                packet_id: 11,
                properties: AckProperties::default(),
                reason_codes: vec![0x01],
            }),
            Packet::Unsubscribe(UnsubscribePacket {
                packet_id: 12,
                properties: AckProperties::default(),
                filters: vec!["devices/+/telemetry".into()],
            }),
            Packet::UnsubAck(UnsubAckPacket {
                packet_id: 12,
                properties: AckProperties::default(),
                reason_codes: vec![0x00],
            }),
            Packet::PingReq,
            Packet::PingResp,
            Packet::Auth(AuthPacket {
                reason_code: reason::CONTINUE_AUTHENTICATION,
                properties: AuthProperties {
                    authentication_method: Some("OAUTH".into()),
                    authentication_data: Some(Bytes::from_static(b"tok")),
                    reason_string: None,
                    user_properties: vec![],
                },
            }),
        ];

        for pkt in packets {
            assert_eq!(roundtrip(ProtocolVersion::V5, pkt.clone()), pkt);
        }
    }

    #[test]
    fn reject_invalid_fixed_header_flags_and_qos3() {
        let mut dec = MqttCodec::new(Some(ProtocolVersion::V5), DEFAULT_MAX_PACKET_SIZE);
        // PUBREL with flags 0x00 instead of 0x02
        let mut bad = BytesMut::from(&[0x60, 0x02, 0x00, 0x01][..]);
        assert!(dec.decode(&mut bad).is_err());

        // SUBSCRIBE with flags 0x00 instead of 0x02
        let mut bad = BytesMut::from(&[0x80, 0x02, 0x00, 0x01][..]);
        assert!(dec.decode(&mut bad).is_err());

        // PUBLISH with QoS=3
        let mut bad = BytesMut::new();
        bad.put_u8(0x36); // QoS 3
        bad.put_u8(0x04);
        bad.put_slice(&[0x00, 0x01, b'a', 0x00]);
        assert!(dec.decode(&mut bad).is_err());
    }
}
