use bytes::{Buf, BufMut, BytesMut};
use tokio_util::codec::{Decoder, Encoder};

use crate::error::CodecError;
use crate::packet::{
    AuthPacket, ConnAckPacket, ConnectPacket, DisconnectPacket, Packet, PubAckPacket,
    PubCompPacket, PubRecPacket, PubRelPacket, PublishPacket, SubAckPacket, SubscribePacket,
    SubscriptionFilter, UnsubAckPacket, UnsubscribePacket, Will,
};
use crate::properties::{
    AckProperties, AuthProperties, ConnAckProperties, ConnectProperties, DisconnectProperties,
    PublishProperties, SubscribeProperties, WillProperties,
};
use crate::types::{
    decode_binary, decode_string, encode_binary, encode_string, encode_var_int, encoded_bin_len,
    encoded_str_len, try_decode_var_int, validate_topic_name, var_int_len, ProtocolVersion, QoS,
};

pub const DEFAULT_MAX_PACKET_SIZE: u32 = 4 * 1024 * 1024; // 4 MiB

/// Stateful Tokio `Decoder` + `Encoder` supporting both MQTT v3.1.1 and v5.0.
#[derive(Debug, Clone)]
pub struct MqttCodec {
    protocol_version: Option<ProtocolVersion>,
    max_packet_size: u32,
}

impl Default for MqttCodec {
    fn default() -> Self {
        Self::new(None, DEFAULT_MAX_PACKET_SIZE)
    }
}

impl MqttCodec {
    pub fn new(protocol_version: Option<ProtocolVersion>, max_packet_size: u32) -> Self {
        Self {
            protocol_version,
            max_packet_size: max_packet_size.max(16),
        }
    }

    pub fn protocol_version(&self) -> Option<ProtocolVersion> {
        self.protocol_version
    }

    pub fn set_version(&mut self, version: ProtocolVersion) {
        self.protocol_version = Some(version);
    }

    pub fn max_packet_size(&self) -> u32 {
        self.max_packet_size
    }

    pub fn set_max_packet_size(&mut self, max: u32) {
        self.max_packet_size = max.max(16);
    }

    fn effective_version(&self) -> ProtocolVersion {
        self.protocol_version.unwrap_or(ProtocolVersion::V5)
    }
}

impl Decoder for MqttCodec {
    type Item = Packet;
    type Error = CodecError;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < 2 {
            return Ok(None);
        }

        let header = src[0];
        let packet_type = header >> 4;
        let flags = header & 0x0F;

        let Some((remaining_len, var_int_bytes)) = try_decode_var_int(&src[1..])? else {
            return Ok(None);
        };

        let total_len = 1 + var_int_bytes + remaining_len;
        if total_len > self.max_packet_size as usize {
            return Err(CodecError::PacketTooLarge {
                size: total_len,
                max: self.max_packet_size,
            });
        }

        if src.len() < total_len {
            src.reserve(total_len - src.len());
            return Ok(None);
        }

        src.advance(1 + var_int_bytes);
        let mut body = src.split_to(remaining_len).freeze();

        let version = self.effective_version();
        let pkt = match packet_type {
            1 => {
                require_flags(flags, 0x00, "CONNECT")?;
                let c = decode_connect(&mut body)?;
                if self.protocol_version.is_none() {
                    self.protocol_version = Some(c.protocol_version);
                }
                Packet::Connect(c)
            }
            2 => {
                require_flags(flags, 0x00, "CONNACK")?;
                Packet::ConnAck(decode_connack(&mut body, version)?)
            }
            3 => Packet::Publish(decode_publish(flags, &mut body, version)?),
            4 => {
                require_flags(flags, 0x00, "PUBACK")?;
                let (packet_id, reason_code, properties) =
                    decode_pub_ack_family(&mut body, version, "PUBACK")?;
                Packet::PubAck(PubAckPacket {
                    packet_id,
                    reason_code,
                    properties,
                })
            }
            5 => {
                require_flags(flags, 0x00, "PUBREC")?;
                let (packet_id, reason_code, properties) =
                    decode_pub_ack_family(&mut body, version, "PUBREC")?;
                Packet::PubRec(PubRecPacket {
                    packet_id,
                    reason_code,
                    properties,
                })
            }
            6 => {
                require_flags(flags, 0x02, "PUBREL")?;
                let (packet_id, reason_code, properties) =
                    decode_pub_ack_family(&mut body, version, "PUBREL")?;
                Packet::PubRel(PubRelPacket {
                    packet_id,
                    reason_code,
                    properties,
                })
            }
            7 => {
                require_flags(flags, 0x00, "PUBCOMP")?;
                let (packet_id, reason_code, properties) =
                    decode_pub_ack_family(&mut body, version, "PUBCOMP")?;
                Packet::PubComp(PubCompPacket {
                    packet_id,
                    reason_code,
                    properties,
                })
            }
            8 => {
                require_flags(flags, 0x02, "SUBSCRIBE")?;
                Packet::Subscribe(decode_subscribe(&mut body, version)?)
            }
            9 => {
                require_flags(flags, 0x00, "SUBACK")?;
                Packet::SubAck(decode_suback(&mut body, version)?)
            }
            10 => {
                require_flags(flags, 0x02, "UNSUBSCRIBE")?;
                Packet::Unsubscribe(decode_unsubscribe(&mut body, version)?)
            }
            11 => {
                require_flags(flags, 0x00, "UNSUBACK")?;
                Packet::UnsubAck(decode_unsuback(&mut body, version)?)
            }
            12 => {
                require_flags(flags, 0x00, "PINGREQ")?;
                if body.has_remaining() {
                    return Err(CodecError::MalformedPacket(
                        "PINGREQ must have empty body".into(),
                    ));
                }
                Packet::PingReq
            }
            13 => {
                require_flags(flags, 0x00, "PINGRESP")?;
                if body.has_remaining() {
                    return Err(CodecError::MalformedPacket(
                        "PINGRESP must have empty body".into(),
                    ));
                }
                Packet::PingResp
            }
            14 => {
                require_flags(flags, 0x00, "DISCONNECT")?;
                Packet::Disconnect(decode_disconnect(&mut body, version)?)
            }
            15 => {
                if version != ProtocolVersion::V5 {
                    return Err(CodecError::ProtocolError(
                        "AUTH packet is only valid in MQTT v5.0",
                    ));
                }
                require_flags(flags, 0x00, "AUTH")?;
                Packet::Auth(decode_auth(&mut body)?)
            }
            other => {
                return Err(CodecError::MalformedPacket(format!(
                    "reserved/unknown MQTT packet type: {other}"
                )));
            }
        };

        if body.has_remaining() {
            return Err(CodecError::MalformedPacket(format!(
                "trailing {} unread bytes in {}",
                body.remaining(),
                pkt.packet_type_name()
            )));
        }

        Ok(Some(pkt))
    }
}

impl Encoder<Packet> for MqttCodec {
    type Error = CodecError;

    fn encode(&mut self, item: Packet, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let version = match &item {
            Packet::Connect(c) => {
                self.protocol_version = Some(c.protocol_version);
                c.protocol_version
            }
            _ => self.effective_version(),
        };

        let mut body = BytesMut::new();
        let header: u8 = match item {
            Packet::Connect(c) => {
                encode_connect(&mut body, &c)?;
                0x10
            }
            Packet::ConnAck(c) => {
                encode_connack(&mut body, &c, version)?;
                0x20
            }
            Packet::Publish(p) => {
                let dup = if p.dup { 0x08 } else { 0x00 };
                let qos = (p.qos.as_u8() & 0x03) << 1;
                let retain = if p.retain { 0x01 } else { 0x00 };
                encode_publish(&mut body, &p, version)?;
                0x30 | dup | qos | retain
            }
            Packet::PubAck(p) => {
                encode_pub_ack_family(
                    &mut body,
                    p.packet_id,
                    p.reason_code,
                    &p.properties,
                    version,
                )?;
                0x40
            }
            Packet::PubRec(p) => {
                encode_pub_ack_family(
                    &mut body,
                    p.packet_id,
                    p.reason_code,
                    &p.properties,
                    version,
                )?;
                0x50
            }
            Packet::PubRel(p) => {
                encode_pub_ack_family(
                    &mut body,
                    p.packet_id,
                    p.reason_code,
                    &p.properties,
                    version,
                )?;
                0x62
            }
            Packet::PubComp(p) => {
                encode_pub_ack_family(
                    &mut body,
                    p.packet_id,
                    p.reason_code,
                    &p.properties,
                    version,
                )?;
                0x70
            }
            Packet::Subscribe(s) => {
                encode_subscribe(&mut body, &s, version)?;
                0x82
            }
            Packet::SubAck(s) => {
                encode_suback(&mut body, &s, version)?;
                0x90
            }
            Packet::Unsubscribe(u) => {
                encode_unsubscribe(&mut body, &u, version)?;
                0xA2
            }
            Packet::UnsubAck(u) => {
                encode_unsuback(&mut body, &u, version)?;
                0xB0
            }
            Packet::PingReq => 0xC0,
            Packet::PingResp => 0xD0,
            Packet::Disconnect(d) => {
                encode_disconnect(&mut body, &d, version)?;
                0xE0
            }
            Packet::Auth(a) => {
                if version != ProtocolVersion::V5 {
                    return Err(CodecError::ProtocolError(
                        "AUTH packet is only valid in MQTT v5.0",
                    ));
                }
                encode_auth(&mut body, &a)?;
                0xF0
            }
        };

        let total_len = 1 + var_int_len(body.len())? + body.len();
        dst.reserve(total_len);
        dst.put_u8(header);
        encode_var_int(dst, body.len())?;
        dst.put_slice(&body);
        Ok(())
    }
}

fn require_flags(flags: u8, expected: u8, packet: &str) -> Result<(), CodecError> {
    if flags != expected {
        return Err(CodecError::MalformedPacket(format!(
            "invalid fixed header flags 0x{flags:X} for {packet} (expected 0x{expected:X})"
        )));
    }
    Ok(())
}

fn require_u8(buf: &mut impl Buf, what: &str) -> Result<u8, CodecError> {
    if !buf.has_remaining() {
        return Err(CodecError::MalformedPacket(format!(
            "unexpected EOF reading {what}"
        )));
    }
    Ok(buf.get_u8())
}

fn require_u16(buf: &mut impl Buf, what: &str) -> Result<u16, CodecError> {
    if buf.remaining() < 2 {
        return Err(CodecError::MalformedPacket(format!(
            "unexpected EOF reading {what}"
        )));
    }
    Ok(buf.get_u16())
}

// --- CONNECT ---

fn decode_connect(buf: &mut impl Buf) -> Result<ConnectPacket, CodecError> {
    let proto_name = decode_string(buf)?;
    if proto_name != "MQTT" {
        return Err(CodecError::MalformedPacket(format!(
            "invalid protocol name: '{proto_name}'"
        )));
    }
    let level = require_u8(buf, "protocol level")?;
    let protocol_version = ProtocolVersion::from_level(level)?;
    let connect_flags = require_u8(buf, "connect flags")?;
    if connect_flags & 0x01 != 0 {
        return Err(CodecError::MalformedPacket(
            "CONNECT reserved flag bit 0 must be 0".into(),
        ));
    }
    let clean_start = connect_flags & 0x02 != 0;
    let will_flag = connect_flags & 0x04 != 0;
    let will_qos_raw = (connect_flags >> 3) & 0x03;
    let will_retain = connect_flags & 0x20 != 0;
    let password_flag = connect_flags & 0x40 != 0;
    let username_flag = connect_flags & 0x80 != 0;

    if !will_flag && (will_qos_raw != 0 || will_retain) {
        return Err(CodecError::MalformedPacket(
            "Will QoS and Will Retain must be 0 when Will Flag is 0".into(),
        ));
    }
    let will_qos = QoS::from_u8(will_qos_raw)?;

    // In MQTT v3.1.1, Password Flag MUST be 0 if User Name Flag is 0.
    // (In v5.0 this restriction is relaxed.)
    if protocol_version == ProtocolVersion::V311 && !username_flag && password_flag {
        return Err(CodecError::MalformedPacket(
            "MQTT v3.1.1 Password Flag cannot be set without User Name Flag".into(),
        ));
    }

    let keep_alive = require_u16(buf, "keep alive")?;
    let properties = if protocol_version == ProtocolVersion::V5 {
        ConnectProperties::decode(buf)?
    } else {
        ConnectProperties::default()
    };

    let client_id = decode_string(buf)?;
    let will = if will_flag {
        // CRITICAL: In MQTT v5.0, Will Properties appear immediately BEFORE Will Topic.
        let will_properties = if protocol_version == ProtocolVersion::V5 {
            WillProperties::decode(buf)?
        } else {
            WillProperties::default()
        };
        let topic = decode_string(buf)?;
        validate_topic_name(&topic)?;
        let payload = decode_binary(buf)?;
        Some(Will {
            qos: will_qos,
            retain: will_retain,
            topic,
            payload,
            properties: will_properties,
        })
    } else {
        None
    };

    let username = if username_flag {
        Some(decode_string(buf)?)
    } else {
        None
    };
    let password = if password_flag {
        Some(decode_binary(buf)?)
    } else {
        None
    };

    Ok(ConnectPacket {
        protocol_version,
        clean_start,
        keep_alive,
        properties,
        client_id,
        will,
        username,
        password,
    })
}

fn encode_connect(buf: &mut BytesMut, c: &ConnectPacket) -> Result<(), CodecError> {
    encode_string(buf, "MQTT")?;
    buf.put_u8(c.protocol_version.as_u8());

    let mut flags = 0u8;
    if c.clean_start {
        flags |= 0x02;
    }
    if let Some(w) = &c.will {
        flags |= 0x04;
        flags |= (w.qos.as_u8() & 0x03) << 3;
        if w.retain {
            flags |= 0x20;
        }
    }
    if c.password.is_some() {
        flags |= 0x40;
    }
    if c.username.is_some() {
        flags |= 0x80;
    }
    buf.put_u8(flags);
    buf.put_u16(c.keep_alive);

    if c.protocol_version == ProtocolVersion::V5 {
        c.properties.encode(buf)?;
    }

    encode_string(buf, &c.client_id)?;
    if let Some(w) = &c.will {
        if c.protocol_version == ProtocolVersion::V5 {
            w.properties.encode(buf)?;
        }
        encode_string(buf, &w.topic)?;
        encode_binary(buf, &w.payload)?;
    }
    if let Some(u) = &c.username {
        encode_string(buf, u)?;
    }
    if let Some(p) = &c.password {
        encode_binary(buf, p)?;
    }
    Ok(())
}

// --- CONNACK ---

fn decode_connack(
    buf: &mut impl Buf,
    version: ProtocolVersion,
) -> Result<ConnAckPacket, CodecError> {
    let ack_flags = require_u8(buf, "CONNACK flags")?;
    if ack_flags & 0xFE != 0 {
        return Err(CodecError::MalformedPacket(
            "CONNACK reserved flags must be 0".into(),
        ));
    }
    let session_present = ack_flags & 0x01 != 0;
    let reason_code = require_u8(buf, "CONNACK reason code")?;
    let properties = if version == ProtocolVersion::V5 {
        ConnAckProperties::decode(buf)?
    } else {
        ConnAckProperties::default()
    };
    Ok(ConnAckPacket {
        session_present,
        reason_code,
        properties,
    })
}

fn encode_connack(
    buf: &mut BytesMut,
    c: &ConnAckPacket,
    version: ProtocolVersion,
) -> Result<(), CodecError> {
    buf.put_u8(if c.session_present { 0x01 } else { 0x00 });
    buf.put_u8(c.reason_code);
    if version == ProtocolVersion::V5 {
        c.properties.encode(buf)?;
    }
    Ok(())
}

// --- PUBLISH ---

fn decode_publish(
    flags: u8,
    buf: &mut bytes::Bytes,
    version: ProtocolVersion,
) -> Result<PublishPacket, CodecError> {
    let dup = flags & 0x08 != 0;
    let qos = QoS::from_u8((flags >> 1) & 0x03)?;
    let retain = flags & 0x01 != 0;
    if qos == QoS::AtMostOnce && dup {
        return Err(CodecError::ProtocolError("QoS 0 PUBLISH must have DUP=0"));
    }

    let topic = decode_string(buf)?;
    let packet_id = if qos != QoS::AtMostOnce {
        let id = require_u16(buf, "PUBLISH packet identifier")?;
        if id == 0 {
            return Err(CodecError::ProtocolError(
                "PUBLISH packet identifier cannot be 0",
            ));
        }
        Some(id)
    } else {
        None
    };

    let properties = if version == ProtocolVersion::V5 {
        PublishProperties::decode(buf)?
    } else {
        PublishProperties::default()
    };

    if topic.is_empty() {
        if version != ProtocolVersion::V5 || properties.topic_alias.is_none() {
            return Err(CodecError::InvalidTopic(
                "PUBLISH topic cannot be empty without MQTT v5 Topic Alias".into(),
            ));
        }
    } else {
        validate_topic_name(&topic)?;
    }

    let payload = buf.split_off(0);
    Ok(PublishPacket {
        dup,
        qos,
        retain,
        topic,
        packet_id,
        properties,
        payload,
    })
}

fn encode_publish(
    buf: &mut BytesMut,
    p: &PublishPacket,
    version: ProtocolVersion,
) -> Result<(), CodecError> {
    encode_string(buf, &p.topic)?;
    if p.qos != QoS::AtMostOnce {
        let id = p.packet_id.ok_or_else(|| {
            CodecError::MalformedPacket("QoS > 0 PUBLISH requires packet_id".into())
        })?;
        if id == 0 {
            return Err(CodecError::ProtocolError(
                "PUBLISH packet identifier cannot be 0",
            ));
        }
        buf.put_u16(id);
    }
    if version == ProtocolVersion::V5 {
        p.properties.encode(buf)?;
    }
    buf.put_slice(&p.payload);
    Ok(())
}

// --- PUBACK / PUBREC / PUBREL / PUBCOMP ---

fn decode_pub_ack_family(
    buf: &mut impl Buf,
    version: ProtocolVersion,
    name: &str,
) -> Result<(u16, u8, AckProperties), CodecError> {
    let packet_id = require_u16(buf, name)?;
    if packet_id == 0 {
        return Err(CodecError::ProtocolError("packet identifier cannot be 0"));
    }
    if version == ProtocolVersion::V311 {
        return Ok((packet_id, 0x00, AckProperties::default()));
    }
    // MQTT v5 compact forms: remaining_len == 2 (no reason/props), 3 (reason only), >=4 (reason + props).
    if !buf.has_remaining() {
        return Ok((packet_id, 0x00, AckProperties::default()));
    }
    let reason_code = buf.get_u8();
    let properties = if buf.has_remaining() {
        AckProperties::decode(buf)?
    } else {
        AckProperties::default()
    };
    Ok((packet_id, reason_code, properties))
}

fn encode_pub_ack_family(
    buf: &mut BytesMut,
    packet_id: u16,
    reason_code: u8,
    properties: &AckProperties,
    version: ProtocolVersion,
) -> Result<(), CodecError> {
    buf.put_u16(packet_id);
    if version == ProtocolVersion::V5 && (reason_code != 0x00 || !properties.is_empty()) {
        buf.put_u8(reason_code);
        if !properties.is_empty() {
            properties.encode(buf)?;
        }
    }
    Ok(())
}

// --- SUBSCRIBE / SUBACK ---

fn decode_subscribe(
    buf: &mut impl Buf,
    version: ProtocolVersion,
) -> Result<SubscribePacket, CodecError> {
    let packet_id = require_u16(buf, "SUBSCRIBE packet id")?;
    if packet_id == 0 {
        return Err(CodecError::ProtocolError(
            "SUBSCRIBE packet identifier cannot be 0",
        ));
    }
    let properties = if version == ProtocolVersion::V5 {
        SubscribeProperties::decode(buf)?
    } else {
        SubscribeProperties::default()
    };
    let mut filters = Vec::new();
    while buf.has_remaining() {
        let filter = decode_string(buf)?;
        let opts = require_u8(buf, "SUBSCRIBE options")?;
        if version == ProtocolVersion::V311 {
            if opts & 0xFC != 0 {
                return Err(CodecError::MalformedPacket(
                    "SUBSCRIBE reserved option bits must be 0 in v3.1.1".into(),
                ));
            }
            let qos = QoS::from_u8(opts & 0x03)?;
            filters.push(SubscriptionFilter {
                filter,
                qos,
                no_local: false,
                retain_as_published: false,
                retain_handling: 0,
            });
        } else {
            if opts & 0xC0 != 0 {
                return Err(CodecError::MalformedPacket(
                    "SUBSCRIBE reserved option bits 6-7 must be 0 in v5.0".into(),
                ));
            }
            let qos = QoS::from_u8(opts & 0x03)?;
            let no_local = opts & 0x04 != 0;
            let retain_as_published = opts & 0x08 != 0;
            let retain_handling = (opts >> 4) & 0x03;
            if retain_handling > 2 {
                return Err(CodecError::ProtocolError("invalid Retain Handling value 3"));
            }
            filters.push(SubscriptionFilter {
                filter,
                qos,
                no_local,
                retain_as_published,
                retain_handling,
            });
        }
    }
    if filters.is_empty() {
        return Err(CodecError::ProtocolError(
            "SUBSCRIBE must contain at least one topic filter",
        ));
    }
    Ok(SubscribePacket {
        packet_id,
        properties,
        filters,
    })
}

fn encode_subscribe(
    buf: &mut BytesMut,
    s: &SubscribePacket,
    version: ProtocolVersion,
) -> Result<(), CodecError> {
    buf.put_u16(s.packet_id);
    if version == ProtocolVersion::V5 {
        s.properties.encode(buf)?;
    }
    for f in &s.filters {
        encode_string(buf, &f.filter)?;
        let mut opts = f.qos.as_u8() & 0x03;
        if version == ProtocolVersion::V5 {
            if f.no_local {
                opts |= 0x04;
            }
            if f.retain_as_published {
                opts |= 0x08;
            }
            opts |= (f.retain_handling & 0x03) << 4;
        }
        buf.put_u8(opts);
    }
    Ok(())
}

fn decode_suback(buf: &mut impl Buf, version: ProtocolVersion) -> Result<SubAckPacket, CodecError> {
    let packet_id = require_u16(buf, "SUBACK packet id")?;
    let properties = if version == ProtocolVersion::V5 {
        AckProperties::decode(buf)?
    } else {
        AckProperties::default()
    };
    let mut reason_codes = Vec::with_capacity(buf.remaining());
    while buf.has_remaining() {
        reason_codes.push(buf.get_u8());
    }
    if reason_codes.is_empty() {
        return Err(CodecError::MalformedPacket(
            "SUBACK must contain at least one reason code".into(),
        ));
    }
    Ok(SubAckPacket {
        packet_id,
        properties,
        reason_codes,
    })
}

fn encode_suback(
    buf: &mut BytesMut,
    s: &SubAckPacket,
    version: ProtocolVersion,
) -> Result<(), CodecError> {
    buf.put_u16(s.packet_id);
    if version == ProtocolVersion::V5 {
        s.properties.encode(buf)?;
    }
    for &rc in &s.reason_codes {
        buf.put_u8(rc);
    }
    Ok(())
}

// --- UNSUBSCRIBE / UNSUBACK ---

fn decode_unsubscribe(
    buf: &mut impl Buf,
    version: ProtocolVersion,
) -> Result<UnsubscribePacket, CodecError> {
    let packet_id = require_u16(buf, "UNSUBSCRIBE packet id")?;
    if packet_id == 0 {
        return Err(CodecError::ProtocolError(
            "UNSUBSCRIBE packet identifier cannot be 0",
        ));
    }
    let properties = if version == ProtocolVersion::V5 {
        AckProperties::decode(buf)?
    } else {
        AckProperties::default()
    };
    let mut filters = Vec::new();
    while buf.has_remaining() {
        filters.push(decode_string(buf)?);
    }
    if filters.is_empty() {
        return Err(CodecError::ProtocolError(
            "UNSUBSCRIBE must contain at least one topic filter",
        ));
    }
    Ok(UnsubscribePacket {
        packet_id,
        properties,
        filters,
    })
}

fn encode_unsubscribe(
    buf: &mut BytesMut,
    u: &UnsubscribePacket,
    version: ProtocolVersion,
) -> Result<(), CodecError> {
    buf.put_u16(u.packet_id);
    if version == ProtocolVersion::V5 {
        u.properties.encode(buf)?;
    }
    for f in &u.filters {
        encode_string(buf, f)?;
    }
    Ok(())
}

fn decode_unsuback(
    buf: &mut impl Buf,
    version: ProtocolVersion,
) -> Result<UnsubAckPacket, CodecError> {
    let packet_id = require_u16(buf, "UNSUBACK packet id")?;
    if version == ProtocolVersion::V311 {
        return Ok(UnsubAckPacket {
            packet_id,
            properties: AckProperties::default(),
            reason_codes: Vec::new(),
        });
    }
    let properties = AckProperties::decode(buf)?;
    let mut reason_codes = Vec::with_capacity(buf.remaining());
    while buf.has_remaining() {
        reason_codes.push(buf.get_u8());
    }
    if reason_codes.is_empty() {
        return Err(CodecError::MalformedPacket(
            "MQTT v5 UNSUBACK must contain at least one reason code".into(),
        ));
    }
    Ok(UnsubAckPacket {
        packet_id,
        properties,
        reason_codes,
    })
}

fn encode_unsuback(
    buf: &mut BytesMut,
    u: &UnsubAckPacket,
    version: ProtocolVersion,
) -> Result<(), CodecError> {
    buf.put_u16(u.packet_id);
    if version == ProtocolVersion::V5 {
        u.properties.encode(buf)?;
        for &rc in &u.reason_codes {
            buf.put_u8(rc);
        }
    }
    Ok(())
}

// --- DISCONNECT ---

fn decode_disconnect(
    buf: &mut impl Buf,
    version: ProtocolVersion,
) -> Result<DisconnectPacket, CodecError> {
    if version == ProtocolVersion::V311 {
        if buf.has_remaining() {
            return Err(CodecError::MalformedPacket(
                "MQTT v3.1.1 DISCONNECT must have empty body".into(),
            ));
        }
        return Ok(DisconnectPacket::default());
    }
    // MQTT v5 compact forms: remaining_len == 0, 1, or >= 2.
    if !buf.has_remaining() {
        return Ok(DisconnectPacket::default());
    }
    let reason_code = buf.get_u8();
    let properties = if buf.has_remaining() {
        DisconnectProperties::decode(buf)?
    } else {
        DisconnectProperties::default()
    };
    Ok(DisconnectPacket {
        reason_code,
        properties,
    })
}

fn encode_disconnect(
    buf: &mut BytesMut,
    d: &DisconnectPacket,
    version: ProtocolVersion,
) -> Result<(), CodecError> {
    if version == ProtocolVersion::V5 && (d.reason_code != 0x00 || !d.properties.is_empty()) {
        buf.put_u8(d.reason_code);
        if !d.properties.is_empty() {
            d.properties.encode(buf)?;
        }
    }
    Ok(())
}

// --- AUTH ---

fn decode_auth(buf: &mut impl Buf) -> Result<AuthPacket, CodecError> {
    if !buf.has_remaining() {
        return Ok(AuthPacket::default());
    }
    let reason_code = buf.get_u8();
    let properties = if buf.has_remaining() {
        AuthProperties::decode(buf)?
    } else {
        AuthProperties::default()
    };
    Ok(AuthPacket {
        reason_code,
        properties,
    })
}

fn encode_auth(buf: &mut BytesMut, a: &AuthPacket) -> Result<(), CodecError> {
    if a.reason_code != 0x00 || !a.properties.is_empty() {
        buf.put_u8(a.reason_code);
        if !a.properties.is_empty() {
            a.properties.encode(buf)?;
        }
    }
    Ok(())
}

/// Computes an approximate serialized wire size hint for metrics accounting.
pub fn estimate_publish_wire_size(topic: &str, payload_len: usize) -> usize {
    4 + encoded_str_len(topic) + payload_len
}

#[allow(dead_code)]
fn _unused_helpers_check() {
    let _ = encoded_bin_len(&[]);
}
