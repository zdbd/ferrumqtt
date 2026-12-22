use bytes::{Buf, BufMut, Bytes};

use crate::error::CodecError;
use crate::types::{
    decode_binary, decode_string, decode_var_int, encode_binary, encode_string, encode_var_int,
    encoded_bin_len, encoded_str_len, var_int_len,
};

/// MQTT v5.0 Property Identifiers.
pub mod prop_id {
    pub const PAYLOAD_FORMAT_INDICATOR: u8 = 0x01;
    pub const MESSAGE_EXPIRY_INTERVAL: u8 = 0x02;
    pub const CONTENT_TYPE: u8 = 0x03;
    pub const RESPONSE_TOPIC: u8 = 0x08;
    pub const CORRELATION_DATA: u8 = 0x09;
    pub const SUBSCRIPTION_IDENTIFIER: u8 = 0x0B;
    pub const SESSION_EXPIRY_INTERVAL: u8 = 0x11;
    pub const ASSIGNED_CLIENT_IDENTIFIER: u8 = 0x12;
    pub const SERVER_KEEP_ALIVE: u8 = 0x13;
    pub const AUTHENTICATION_METHOD: u8 = 0x15;
    pub const AUTHENTICATION_DATA: u8 = 0x16;
    pub const REQUEST_PROBLEM_INFORMATION: u8 = 0x17;
    pub const WILL_DELAY_INTERVAL: u8 = 0x18;
    pub const REQUEST_RESPONSE_INFORMATION: u8 = 0x19;
    pub const RESPONSE_INFORMATION: u8 = 0x1A;
    pub const SERVER_REFERENCE: u8 = 0x1C;
    pub const REASON_STRING: u8 = 0x1F;
    pub const RECEIVE_MAXIMUM: u8 = 0x21;
    pub const TOPIC_ALIAS_MAXIMUM: u8 = 0x22;
    pub const TOPIC_ALIAS: u8 = 0x23;
    pub const MAXIMUM_QOS: u8 = 0x24;
    pub const RETAIN_AVAILABLE: u8 = 0x25;
    pub const USER_PROPERTY: u8 = 0x26;
    pub const MAXIMUM_PACKET_SIZE: u8 = 0x27;
    pub const WILDCARD_SUB_AVAILABLE: u8 = 0x28;
    pub const SUB_ID_AVAILABLE: u8 = 0x29;
    pub const SHARED_SUB_AVAILABLE: u8 = 0x2A;
}

fn read_u8(buf: &mut impl Buf) -> Result<u8, CodecError> {
    if !buf.has_remaining() {
        return Err(CodecError::MalformedPacket(
            "unexpected EOF reading property byte".into(),
        ));
    }
    Ok(buf.get_u8())
}

fn read_u16(buf: &mut impl Buf) -> Result<u16, CodecError> {
    if buf.remaining() < 2 {
        return Err(CodecError::MalformedPacket(
            "unexpected EOF reading property u16".into(),
        ));
    }
    Ok(buf.get_u16())
}

fn read_u32(buf: &mut impl Buf) -> Result<u32, CodecError> {
    if buf.remaining() < 4 {
        return Err(CodecError::MalformedPacket(
            "unexpected EOF reading property u32".into(),
        ));
    }
    Ok(buf.get_u32())
}

fn encode_with_len(
    buf: &mut impl BufMut,
    body_len: usize,
    write_body: impl FnOnce(&mut &mut bytes::BytesMut) -> Result<(), CodecError>,
) -> Result<(), CodecError> {
    encode_var_int(buf, body_len)?;
    let mut tmp = bytes::BytesMut::with_capacity(body_len);
    let mut r = &mut tmp;
    write_body(&mut r)?;
    buf.put_slice(&tmp);
    Ok(())
}

fn user_props_len(props: &[(String, String)]) -> usize {
    props
        .iter()
        .map(|(k, v)| 1 + encoded_str_len(k) + encoded_str_len(v))
        .sum()
}

fn write_user_props(buf: &mut impl BufMut, props: &[(String, String)]) -> Result<(), CodecError> {
    for (k, v) in props {
        buf.put_u8(prop_id::USER_PROPERTY);
        encode_string(buf, k)?;
        encode_string(buf, v)?;
    }
    Ok(())
}

fn unexpected_prop(packet: &str, id: u8) -> CodecError {
    CodecError::MalformedPacket(format!("unexpected property 0x{id:02X} in {packet}"))
}

fn set_once<T>(slot: &mut Option<T>, val: T, _name: &str) -> Result<(), CodecError> {
    if slot.is_some() {
        return Err(CodecError::ProtocolError("duplicate MQTT v5 property"));
    }
    *slot = Some(val);
    Ok(())
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnectProperties {
    pub session_expiry_interval: Option<u32>,
    pub receive_maximum: Option<u16>,
    pub maximum_packet_size: Option<u32>,
    pub topic_alias_maximum: Option<u16>,
    pub request_response_information: Option<u8>,
    pub request_problem_information: Option<u8>,
    pub user_properties: Vec<(String, String)>,
    pub authentication_method: Option<String>,
    pub authentication_data: Option<Bytes>,
}

impl ConnectProperties {
    pub fn encoded_len(&self) -> Result<usize, CodecError> {
        let mut n = 0;
        if self.session_expiry_interval.is_some() {
            n += 5;
        }
        if self.receive_maximum.is_some() {
            n += 3;
        }
        if self.maximum_packet_size.is_some() {
            n += 5;
        }
        if self.topic_alias_maximum.is_some() {
            n += 3;
        }
        if self.request_response_information.is_some() {
            n += 2;
        }
        if self.request_problem_information.is_some() {
            n += 2;
        }
        n += user_props_len(&self.user_properties);
        if let Some(m) = &self.authentication_method {
            n += 1 + encoded_str_len(m);
        }
        if let Some(d) = &self.authentication_data {
            n += 1 + encoded_bin_len(d);
        }
        Ok(var_int_len(n)? + n)
    }

    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), CodecError> {
        let mut body_len = 0;
        if self.session_expiry_interval.is_some() {
            body_len += 5;
        }
        if self.receive_maximum.is_some() {
            body_len += 3;
        }
        if self.maximum_packet_size.is_some() {
            body_len += 5;
        }
        if self.topic_alias_maximum.is_some() {
            body_len += 3;
        }
        if self.request_response_information.is_some() {
            body_len += 2;
        }
        if self.request_problem_information.is_some() {
            body_len += 2;
        }
        body_len += user_props_len(&self.user_properties);
        if let Some(m) = &self.authentication_method {
            body_len += 1 + encoded_str_len(m);
        }
        if let Some(d) = &self.authentication_data {
            body_len += 1 + encoded_bin_len(d);
        }
        encode_with_len(buf, body_len, |out| {
            if let Some(v) = self.session_expiry_interval {
                out.put_u8(prop_id::SESSION_EXPIRY_INTERVAL);
                out.put_u32(v);
            }
            if let Some(v) = self.receive_maximum {
                out.put_u8(prop_id::RECEIVE_MAXIMUM);
                out.put_u16(v);
            }
            if let Some(v) = self.maximum_packet_size {
                out.put_u8(prop_id::MAXIMUM_PACKET_SIZE);
                out.put_u32(v);
            }
            if let Some(v) = self.topic_alias_maximum {
                out.put_u8(prop_id::TOPIC_ALIAS_MAXIMUM);
                out.put_u16(v);
            }
            if let Some(v) = self.request_response_information {
                out.put_u8(prop_id::REQUEST_RESPONSE_INFORMATION);
                out.put_u8(v);
            }
            if let Some(v) = self.request_problem_information {
                out.put_u8(prop_id::REQUEST_PROBLEM_INFORMATION);
                out.put_u8(v);
            }
            write_user_props(*out, &self.user_properties)?;
            if let Some(m) = &self.authentication_method {
                out.put_u8(prop_id::AUTHENTICATION_METHOD);
                encode_string(*out, m)?;
            }
            if let Some(d) = &self.authentication_data {
                out.put_u8(prop_id::AUTHENTICATION_DATA);
                encode_binary(*out, d)?;
            }
            Ok(())
        })
    }

    pub fn decode(buf: &mut impl Buf) -> Result<Self, CodecError> {
        let len = decode_var_int(buf)?;
        if buf.remaining() < len {
            return Err(CodecError::MalformedPacket(
                "CONNECT properties truncated".into(),
            ));
        }
        let mut slice = buf.copy_to_bytes(len);
        let mut props = Self::default();
        while slice.has_remaining() {
            match slice.get_u8() {
                prop_id::SESSION_EXPIRY_INTERVAL => {
                    set_once(
                        &mut props.session_expiry_interval,
                        read_u32(&mut slice)?,
                        "sei",
                    )?;
                }
                prop_id::RECEIVE_MAXIMUM => {
                    let v = read_u16(&mut slice)?;
                    if v == 0 {
                        return Err(CodecError::ProtocolError("Receive Maximum cannot be 0"));
                    }
                    set_once(&mut props.receive_maximum, v, "rm")?;
                }
                prop_id::MAXIMUM_PACKET_SIZE => {
                    let v = read_u32(&mut slice)?;
                    if v == 0 {
                        return Err(CodecError::ProtocolError("Maximum Packet Size cannot be 0"));
                    }
                    set_once(&mut props.maximum_packet_size, v, "mps")?;
                }
                prop_id::TOPIC_ALIAS_MAXIMUM => {
                    set_once(&mut props.topic_alias_maximum, read_u16(&mut slice)?, "tam")?;
                }
                prop_id::REQUEST_RESPONSE_INFORMATION => {
                    let v = read_u8(&mut slice)?;
                    if v > 1 {
                        return Err(CodecError::ProtocolError("invalid Request Response Info"));
                    }
                    set_once(&mut props.request_response_information, v, "rri")?;
                }
                prop_id::REQUEST_PROBLEM_INFORMATION => {
                    let v = read_u8(&mut slice)?;
                    if v > 1 {
                        return Err(CodecError::ProtocolError("invalid Request Problem Info"));
                    }
                    set_once(&mut props.request_problem_information, v, "rpi")?;
                }
                prop_id::USER_PROPERTY => {
                    let k = decode_string(&mut slice)?;
                    let v = decode_string(&mut slice)?;
                    props.user_properties.push((k, v));
                }
                prop_id::AUTHENTICATION_METHOD => {
                    set_once(
                        &mut props.authentication_method,
                        decode_string(&mut slice)?,
                        "am",
                    )?;
                }
                prop_id::AUTHENTICATION_DATA => {
                    set_once(
                        &mut props.authentication_data,
                        decode_binary(&mut slice)?,
                        "ad",
                    )?;
                }
                id => return Err(unexpected_prop("CONNECT", id)),
            }
        }
        Ok(props)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ConnAckProperties {
    pub session_expiry_interval: Option<u32>,
    pub receive_maximum: Option<u16>,
    /// Per MQTT v5.0 §3.2.2.3.4, Maximum QoS MUST only be 0 or 1. Omit when QoS 2 is supported!
    pub maximum_qos: Option<u8>,
    pub retain_available: Option<u8>,
    pub maximum_packet_size: Option<u32>,
    pub assigned_client_identifier: Option<String>,
    pub topic_alias_maximum: Option<u16>,
    pub reason_string: Option<String>,
    pub user_properties: Vec<(String, String)>,
    pub wildcard_subscription_available: Option<u8>,
    pub subscription_identifier_available: Option<u8>,
    pub shared_subscription_available: Option<u8>,
    pub server_keep_alive: Option<u16>,
    pub response_information: Option<String>,
    pub server_reference: Option<String>,
    pub authentication_method: Option<String>,
    pub authentication_data: Option<Bytes>,
}

impl ConnAckProperties {
    fn body_len(&self) -> usize {
        let mut n = 0;
        if self.session_expiry_interval.is_some() {
            n += 5;
        }
        if self.receive_maximum.is_some() {
            n += 3;
        }
        if let Some(mq) = self.maximum_qos {
            // Only emit Maximum QoS when 0 or 1 per OASIS MQTT v5.0 §3.2.2.3.4.
            if mq <= 1 {
                n += 2;
            }
        }
        if self.retain_available.is_some() {
            n += 2;
        }
        if self.maximum_packet_size.is_some() {
            n += 5;
        }
        if let Some(s) = &self.assigned_client_identifier {
            n += 1 + encoded_str_len(s);
        }
        if self.topic_alias_maximum.is_some() {
            n += 3;
        }
        if let Some(s) = &self.reason_string {
            n += 1 + encoded_str_len(s);
        }
        n += user_props_len(&self.user_properties);
        if self.wildcard_subscription_available.is_some() {
            n += 2;
        }
        if self.subscription_identifier_available.is_some() {
            n += 2;
        }
        if self.shared_subscription_available.is_some() {
            n += 2;
        }
        if self.server_keep_alive.is_some() {
            n += 3;
        }
        if let Some(s) = &self.response_information {
            n += 1 + encoded_str_len(s);
        }
        if let Some(s) = &self.server_reference {
            n += 1 + encoded_str_len(s);
        }
        if let Some(s) = &self.authentication_method {
            n += 1 + encoded_str_len(s);
        }
        if let Some(d) = &self.authentication_data {
            n += 1 + encoded_bin_len(d);
        }
        n
    }

    pub fn encoded_len(&self) -> Result<usize, CodecError> {
        let b = self.body_len();
        Ok(var_int_len(b)? + b)
    }

    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), CodecError> {
        let body_len = self.body_len();
        encode_with_len(buf, body_len, |out| {
            if let Some(v) = self.session_expiry_interval {
                out.put_u8(prop_id::SESSION_EXPIRY_INTERVAL);
                out.put_u32(v);
            }
            if let Some(v) = self.receive_maximum {
                out.put_u8(prop_id::RECEIVE_MAXIMUM);
                out.put_u16(v);
            }
            // CRITICAL: Never encode Maximum QoS (0x24) = 2!
            if let Some(v) = self.maximum_qos {
                if v <= 1 {
                    out.put_u8(prop_id::MAXIMUM_QOS);
                    out.put_u8(v);
                }
            }
            if let Some(v) = self.retain_available {
                out.put_u8(prop_id::RETAIN_AVAILABLE);
                out.put_u8(v);
            }
            if let Some(v) = self.maximum_packet_size {
                out.put_u8(prop_id::MAXIMUM_PACKET_SIZE);
                out.put_u32(v);
            }
            if let Some(s) = &self.assigned_client_identifier {
                out.put_u8(prop_id::ASSIGNED_CLIENT_IDENTIFIER);
                encode_string(*out, s)?;
            }
            if let Some(v) = self.topic_alias_maximum {
                out.put_u8(prop_id::TOPIC_ALIAS_MAXIMUM);
                out.put_u16(v);
            }
            if let Some(s) = &self.reason_string {
                out.put_u8(prop_id::REASON_STRING);
                encode_string(*out, s)?;
            }
            write_user_props(*out, &self.user_properties)?;
            if let Some(v) = self.wildcard_subscription_available {
                out.put_u8(prop_id::WILDCARD_SUB_AVAILABLE);
                out.put_u8(v);
            }
            if let Some(v) = self.subscription_identifier_available {
                out.put_u8(prop_id::SUB_ID_AVAILABLE);
                out.put_u8(v);
            }
            if let Some(v) = self.shared_subscription_available {
                out.put_u8(prop_id::SHARED_SUB_AVAILABLE);
                out.put_u8(v);
            }
            if let Some(v) = self.server_keep_alive {
                out.put_u8(prop_id::SERVER_KEEP_ALIVE);
                out.put_u16(v);
            }
            if let Some(s) = &self.response_information {
                out.put_u8(prop_id::RESPONSE_INFORMATION);
                encode_string(*out, s)?;
            }
            if let Some(s) = &self.server_reference {
                out.put_u8(prop_id::SERVER_REFERENCE);
                encode_string(*out, s)?;
            }
            if let Some(s) = &self.authentication_method {
                out.put_u8(prop_id::AUTHENTICATION_METHOD);
                encode_string(*out, s)?;
            }
            if let Some(d) = &self.authentication_data {
                out.put_u8(prop_id::AUTHENTICATION_DATA);
                encode_binary(*out, d)?;
            }
            Ok(())
        })
    }

    pub fn decode(buf: &mut impl Buf) -> Result<Self, CodecError> {
        let len = decode_var_int(buf)?;
        if buf.remaining() < len {
            return Err(CodecError::MalformedPacket(
                "CONNACK properties truncated".into(),
            ));
        }
        let mut slice = buf.copy_to_bytes(len);
        let mut props = Self::default();
        while slice.has_remaining() {
            match slice.get_u8() {
                prop_id::SESSION_EXPIRY_INTERVAL => {
                    set_once(
                        &mut props.session_expiry_interval,
                        read_u32(&mut slice)?,
                        "sei",
                    )?;
                }
                prop_id::RECEIVE_MAXIMUM => {
                    let v = read_u16(&mut slice)?;
                    if v == 0 {
                        return Err(CodecError::ProtocolError("Receive Maximum cannot be 0"));
                    }
                    set_once(&mut props.receive_maximum, v, "rm")?;
                }
                prop_id::MAXIMUM_QOS => {
                    let v = read_u8(&mut slice)?;
                    if v > 1 {
                        return Err(CodecError::ProtocolError(
                            "CONNACK Maximum QoS must be 0 or 1",
                        ));
                    }
                    set_once(&mut props.maximum_qos, v, "mq")?;
                }
                prop_id::RETAIN_AVAILABLE => {
                    set_once(&mut props.retain_available, read_u8(&mut slice)?, "ra")?;
                }
                prop_id::MAXIMUM_PACKET_SIZE => {
                    set_once(&mut props.maximum_packet_size, read_u32(&mut slice)?, "mps")?;
                }
                prop_id::ASSIGNED_CLIENT_IDENTIFIER => {
                    set_once(
                        &mut props.assigned_client_identifier,
                        decode_string(&mut slice)?,
                        "aci",
                    )?;
                }
                prop_id::TOPIC_ALIAS_MAXIMUM => {
                    set_once(&mut props.topic_alias_maximum, read_u16(&mut slice)?, "tam")?;
                }
                prop_id::REASON_STRING => {
                    set_once(&mut props.reason_string, decode_string(&mut slice)?, "rs")?;
                }
                prop_id::USER_PROPERTY => {
                    let k = decode_string(&mut slice)?;
                    let v = decode_string(&mut slice)?;
                    props.user_properties.push((k, v));
                }
                prop_id::WILDCARD_SUB_AVAILABLE => {
                    set_once(
                        &mut props.wildcard_subscription_available,
                        read_u8(&mut slice)?,
                        "wsa",
                    )?;
                }
                prop_id::SUB_ID_AVAILABLE => {
                    set_once(
                        &mut props.subscription_identifier_available,
                        read_u8(&mut slice)?,
                        "sia",
                    )?;
                }
                prop_id::SHARED_SUB_AVAILABLE => {
                    set_once(
                        &mut props.shared_subscription_available,
                        read_u8(&mut slice)?,
                        "ssa",
                    )?;
                }
                prop_id::SERVER_KEEP_ALIVE => {
                    set_once(&mut props.server_keep_alive, read_u16(&mut slice)?, "ska")?;
                }
                prop_id::RESPONSE_INFORMATION => {
                    set_once(
                        &mut props.response_information,
                        decode_string(&mut slice)?,
                        "ri",
                    )?;
                }
                prop_id::SERVER_REFERENCE => {
                    set_once(
                        &mut props.server_reference,
                        decode_string(&mut slice)?,
                        "sr",
                    )?;
                }
                prop_id::AUTHENTICATION_METHOD => {
                    set_once(
                        &mut props.authentication_method,
                        decode_string(&mut slice)?,
                        "am",
                    )?;
                }
                prop_id::AUTHENTICATION_DATA => {
                    set_once(
                        &mut props.authentication_data,
                        decode_binary(&mut slice)?,
                        "ad",
                    )?;
                }
                id => return Err(unexpected_prop("CONNACK", id)),
            }
        }
        Ok(props)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WillProperties {
    pub will_delay_interval: Option<u32>,
    pub payload_format_indicator: Option<u8>,
    pub message_expiry_interval: Option<u32>,
    pub content_type: Option<String>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Bytes>,
    pub user_properties: Vec<(String, String)>,
}

impl WillProperties {
    fn body_len(&self) -> usize {
        let mut n = 0;
        if self.will_delay_interval.is_some() {
            n += 5;
        }
        if self.payload_format_indicator.is_some() {
            n += 2;
        }
        if self.message_expiry_interval.is_some() {
            n += 5;
        }
        if let Some(s) = &self.content_type {
            n += 1 + encoded_str_len(s);
        }
        if let Some(s) = &self.response_topic {
            n += 1 + encoded_str_len(s);
        }
        if let Some(d) = &self.correlation_data {
            n += 1 + encoded_bin_len(d);
        }
        n += user_props_len(&self.user_properties);
        n
    }

    pub fn encoded_len(&self) -> Result<usize, CodecError> {
        let b = self.body_len();
        Ok(var_int_len(b)? + b)
    }

    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), CodecError> {
        let body_len = self.body_len();
        encode_with_len(buf, body_len, |out| {
            if let Some(v) = self.will_delay_interval {
                out.put_u8(prop_id::WILL_DELAY_INTERVAL);
                out.put_u32(v);
            }
            if let Some(v) = self.payload_format_indicator {
                out.put_u8(prop_id::PAYLOAD_FORMAT_INDICATOR);
                out.put_u8(v);
            }
            if let Some(v) = self.message_expiry_interval {
                out.put_u8(prop_id::MESSAGE_EXPIRY_INTERVAL);
                out.put_u32(v);
            }
            if let Some(s) = &self.content_type {
                out.put_u8(prop_id::CONTENT_TYPE);
                encode_string(*out, s)?;
            }
            if let Some(s) = &self.response_topic {
                out.put_u8(prop_id::RESPONSE_TOPIC);
                encode_string(*out, s)?;
            }
            if let Some(d) = &self.correlation_data {
                out.put_u8(prop_id::CORRELATION_DATA);
                encode_binary(*out, d)?;
            }
            write_user_props(*out, &self.user_properties)?;
            Ok(())
        })
    }

    pub fn decode(buf: &mut impl Buf) -> Result<Self, CodecError> {
        let len = decode_var_int(buf)?;
        if buf.remaining() < len {
            return Err(CodecError::MalformedPacket(
                "Will properties truncated".into(),
            ));
        }
        let mut slice = buf.copy_to_bytes(len);
        let mut props = Self::default();
        while slice.has_remaining() {
            match slice.get_u8() {
                prop_id::WILL_DELAY_INTERVAL => {
                    set_once(&mut props.will_delay_interval, read_u32(&mut slice)?, "wdi")?;
                }
                prop_id::PAYLOAD_FORMAT_INDICATOR => {
                    set_once(
                        &mut props.payload_format_indicator,
                        read_u8(&mut slice)?,
                        "pfi",
                    )?;
                }
                prop_id::MESSAGE_EXPIRY_INTERVAL => {
                    set_once(
                        &mut props.message_expiry_interval,
                        read_u32(&mut slice)?,
                        "mei",
                    )?;
                }
                prop_id::CONTENT_TYPE => {
                    set_once(&mut props.content_type, decode_string(&mut slice)?, "ct")?;
                }
                prop_id::RESPONSE_TOPIC => {
                    set_once(&mut props.response_topic, decode_string(&mut slice)?, "rt")?;
                }
                prop_id::CORRELATION_DATA => {
                    set_once(
                        &mut props.correlation_data,
                        decode_binary(&mut slice)?,
                        "cd",
                    )?;
                }
                prop_id::USER_PROPERTY => {
                    let k = decode_string(&mut slice)?;
                    let v = decode_string(&mut slice)?;
                    props.user_properties.push((k, v));
                }
                id => return Err(unexpected_prop("WILL", id)),
            }
        }
        Ok(props)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PublishProperties {
    pub payload_format_indicator: Option<u8>,
    pub message_expiry_interval: Option<u32>,
    pub topic_alias: Option<u16>,
    pub response_topic: Option<String>,
    pub correlation_data: Option<Bytes>,
    pub user_properties: Vec<(String, String)>,
    pub subscription_identifiers: Vec<u32>,
    pub content_type: Option<String>,
}

impl PublishProperties {
    fn body_len(&self) -> Result<usize, CodecError> {
        let mut n = 0;
        if self.payload_format_indicator.is_some() {
            n += 2;
        }
        if self.message_expiry_interval.is_some() {
            n += 5;
        }
        if self.topic_alias.is_some() {
            n += 3;
        }
        if let Some(s) = &self.response_topic {
            n += 1 + encoded_str_len(s);
        }
        if let Some(d) = &self.correlation_data {
            n += 1 + encoded_bin_len(d);
        }
        n += user_props_len(&self.user_properties);
        for &sid in &self.subscription_identifiers {
            n += 1 + var_int_len(sid as usize)?;
        }
        if let Some(s) = &self.content_type {
            n += 1 + encoded_str_len(s);
        }
        Ok(n)
    }

    pub fn encoded_len(&self) -> Result<usize, CodecError> {
        let b = self.body_len()?;
        Ok(var_int_len(b)? + b)
    }

    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), CodecError> {
        let body_len = self.body_len()?;
        encode_with_len(buf, body_len, |out| {
            if let Some(v) = self.payload_format_indicator {
                out.put_u8(prop_id::PAYLOAD_FORMAT_INDICATOR);
                out.put_u8(v);
            }
            if let Some(v) = self.message_expiry_interval {
                out.put_u8(prop_id::MESSAGE_EXPIRY_INTERVAL);
                out.put_u32(v);
            }
            if let Some(v) = self.topic_alias {
                out.put_u8(prop_id::TOPIC_ALIAS);
                out.put_u16(v);
            }
            if let Some(s) = &self.response_topic {
                out.put_u8(prop_id::RESPONSE_TOPIC);
                encode_string(*out, s)?;
            }
            if let Some(d) = &self.correlation_data {
                out.put_u8(prop_id::CORRELATION_DATA);
                encode_binary(*out, d)?;
            }
            write_user_props(*out, &self.user_properties)?;
            for &sid in &self.subscription_identifiers {
                out.put_u8(prop_id::SUBSCRIPTION_IDENTIFIER);
                encode_var_int(*out, sid as usize)?;
            }
            if let Some(s) = &self.content_type {
                out.put_u8(prop_id::CONTENT_TYPE);
                encode_string(*out, s)?;
            }
            Ok(())
        })
    }

    pub fn decode(buf: &mut impl Buf) -> Result<Self, CodecError> {
        let len = decode_var_int(buf)?;
        if buf.remaining() < len {
            return Err(CodecError::MalformedPacket(
                "PUBLISH properties truncated".into(),
            ));
        }
        let mut slice = buf.copy_to_bytes(len);
        let mut props = Self::default();
        while slice.has_remaining() {
            match slice.get_u8() {
                prop_id::PAYLOAD_FORMAT_INDICATOR => {
                    let v = read_u8(&mut slice)?;
                    if v > 1 {
                        return Err(CodecError::ProtocolError(
                            "invalid Payload Format Indicator",
                        ));
                    }
                    set_once(&mut props.payload_format_indicator, v, "pfi")?;
                }
                prop_id::MESSAGE_EXPIRY_INTERVAL => {
                    set_once(
                        &mut props.message_expiry_interval,
                        read_u32(&mut slice)?,
                        "mei",
                    )?;
                }
                prop_id::TOPIC_ALIAS => {
                    let v = read_u16(&mut slice)?;
                    if v == 0 {
                        return Err(CodecError::ProtocolError("Topic Alias cannot be 0"));
                    }
                    set_once(&mut props.topic_alias, v, "ta")?;
                }
                prop_id::RESPONSE_TOPIC => {
                    set_once(&mut props.response_topic, decode_string(&mut slice)?, "rt")?;
                }
                prop_id::CORRELATION_DATA => {
                    set_once(
                        &mut props.correlation_data,
                        decode_binary(&mut slice)?,
                        "cd",
                    )?;
                }
                prop_id::USER_PROPERTY => {
                    let k = decode_string(&mut slice)?;
                    let v = decode_string(&mut slice)?;
                    props.user_properties.push((k, v));
                }
                prop_id::SUBSCRIPTION_IDENTIFIER => {
                    let sid = decode_var_int(&mut slice)?;
                    if sid == 0 {
                        return Err(CodecError::ProtocolError(
                            "Subscription Identifier cannot be 0",
                        ));
                    }
                    props.subscription_identifiers.push(sid as u32);
                }
                prop_id::CONTENT_TYPE => {
                    set_once(&mut props.content_type, decode_string(&mut slice)?, "ct")?;
                }
                id => return Err(unexpected_prop("PUBLISH", id)),
            }
        }
        Ok(props)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SubscribeProperties {
    pub subscription_identifier: Option<u32>,
    pub user_properties: Vec<(String, String)>,
}

impl SubscribeProperties {
    fn body_len(&self) -> Result<usize, CodecError> {
        let mut n = 0;
        if let Some(sid) = self.subscription_identifier {
            n += 1 + var_int_len(sid as usize)?;
        }
        n += user_props_len(&self.user_properties);
        Ok(n)
    }

    pub fn encoded_len(&self) -> Result<usize, CodecError> {
        let b = self.body_len()?;
        Ok(var_int_len(b)? + b)
    }

    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), CodecError> {
        let body_len = self.body_len()?;
        encode_with_len(buf, body_len, |out| {
            if let Some(sid) = self.subscription_identifier {
                out.put_u8(prop_id::SUBSCRIPTION_IDENTIFIER);
                encode_var_int(*out, sid as usize)?;
            }
            write_user_props(*out, &self.user_properties)?;
            Ok(())
        })
    }

    pub fn decode(buf: &mut impl Buf) -> Result<Self, CodecError> {
        let len = decode_var_int(buf)?;
        if buf.remaining() < len {
            return Err(CodecError::MalformedPacket(
                "SUBSCRIBE properties truncated".into(),
            ));
        }
        let mut slice = buf.copy_to_bytes(len);
        let mut props = Self::default();
        while slice.has_remaining() {
            match slice.get_u8() {
                prop_id::SUBSCRIPTION_IDENTIFIER => {
                    let sid = decode_var_int(&mut slice)?;
                    if sid == 0 {
                        return Err(CodecError::ProtocolError(
                            "Subscription Identifier cannot be 0",
                        ));
                    }
                    set_once(&mut props.subscription_identifier, sid as u32, "sid")?;
                }
                prop_id::USER_PROPERTY => {
                    let k = decode_string(&mut slice)?;
                    let v = decode_string(&mut slice)?;
                    props.user_properties.push((k, v));
                }
                id => return Err(unexpected_prop("SUBSCRIBE", id)),
            }
        }
        Ok(props)
    }
}

/// Shared property container for PUBACK, PUBREC, PUBREL, PUBCOMP, SUBACK, UNSUBSCRIBE, UNSUBACK.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AckProperties {
    pub reason_string: Option<String>,
    pub user_properties: Vec<(String, String)>,
}

impl AckProperties {
    pub fn is_empty(&self) -> bool {
        self.reason_string.is_none() && self.user_properties.is_empty()
    }

    fn body_len(&self) -> usize {
        let mut n = 0;
        if let Some(s) = &self.reason_string {
            n += 1 + encoded_str_len(s);
        }
        n += user_props_len(&self.user_properties);
        n
    }

    pub fn encoded_len(&self) -> Result<usize, CodecError> {
        let b = self.body_len();
        Ok(var_int_len(b)? + b)
    }

    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), CodecError> {
        let body_len = self.body_len();
        encode_with_len(buf, body_len, |out| {
            if let Some(s) = &self.reason_string {
                out.put_u8(prop_id::REASON_STRING);
                encode_string(*out, s)?;
            }
            write_user_props(*out, &self.user_properties)?;
            Ok(())
        })
    }

    pub fn decode(buf: &mut impl Buf) -> Result<Self, CodecError> {
        let len = decode_var_int(buf)?;
        if buf.remaining() < len {
            return Err(CodecError::MalformedPacket(
                "ACK properties truncated".into(),
            ));
        }
        let mut slice = buf.copy_to_bytes(len);
        let mut props = Self::default();
        while slice.has_remaining() {
            match slice.get_u8() {
                prop_id::REASON_STRING => {
                    set_once(&mut props.reason_string, decode_string(&mut slice)?, "rs")?;
                }
                prop_id::USER_PROPERTY => {
                    let k = decode_string(&mut slice)?;
                    let v = decode_string(&mut slice)?;
                    props.user_properties.push((k, v));
                }
                id => return Err(unexpected_prop("ACK", id)),
            }
        }
        Ok(props)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DisconnectProperties {
    pub session_expiry_interval: Option<u32>,
    pub reason_string: Option<String>,
    pub user_properties: Vec<(String, String)>,
    pub server_reference: Option<String>,
}

impl DisconnectProperties {
    pub fn is_empty(&self) -> bool {
        self.session_expiry_interval.is_none()
            && self.reason_string.is_none()
            && self.user_properties.is_empty()
            && self.server_reference.is_none()
    }

    fn body_len(&self) -> usize {
        let mut n = 0;
        if self.session_expiry_interval.is_some() {
            n += 5;
        }
        if let Some(s) = &self.reason_string {
            n += 1 + encoded_str_len(s);
        }
        n += user_props_len(&self.user_properties);
        if let Some(s) = &self.server_reference {
            n += 1 + encoded_str_len(s);
        }
        n
    }

    pub fn encoded_len(&self) -> Result<usize, CodecError> {
        let b = self.body_len();
        Ok(var_int_len(b)? + b)
    }

    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), CodecError> {
        let body_len = self.body_len();
        encode_with_len(buf, body_len, |out| {
            if let Some(v) = self.session_expiry_interval {
                out.put_u8(prop_id::SESSION_EXPIRY_INTERVAL);
                out.put_u32(v);
            }
            if let Some(s) = &self.reason_string {
                out.put_u8(prop_id::REASON_STRING);
                encode_string(*out, s)?;
            }
            write_user_props(*out, &self.user_properties)?;
            if let Some(s) = &self.server_reference {
                out.put_u8(prop_id::SERVER_REFERENCE);
                encode_string(*out, s)?;
            }
            Ok(())
        })
    }

    pub fn decode(buf: &mut impl Buf) -> Result<Self, CodecError> {
        let len = decode_var_int(buf)?;
        if buf.remaining() < len {
            return Err(CodecError::MalformedPacket(
                "DISCONNECT properties truncated".into(),
            ));
        }
        let mut slice = buf.copy_to_bytes(len);
        let mut props = Self::default();
        while slice.has_remaining() {
            match slice.get_u8() {
                prop_id::SESSION_EXPIRY_INTERVAL => {
                    set_once(
                        &mut props.session_expiry_interval,
                        read_u32(&mut slice)?,
                        "sei",
                    )?;
                }
                prop_id::REASON_STRING => {
                    set_once(&mut props.reason_string, decode_string(&mut slice)?, "rs")?;
                }
                prop_id::USER_PROPERTY => {
                    let k = decode_string(&mut slice)?;
                    let v = decode_string(&mut slice)?;
                    props.user_properties.push((k, v));
                }
                prop_id::SERVER_REFERENCE => {
                    set_once(
                        &mut props.server_reference,
                        decode_string(&mut slice)?,
                        "sr",
                    )?;
                }
                id => return Err(unexpected_prop("DISCONNECT", id)),
            }
        }
        Ok(props)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuthProperties {
    pub authentication_method: Option<String>,
    pub authentication_data: Option<Bytes>,
    pub reason_string: Option<String>,
    pub user_properties: Vec<(String, String)>,
}

impl AuthProperties {
    pub fn is_empty(&self) -> bool {
        self.authentication_method.is_none()
            && self.authentication_data.is_none()
            && self.reason_string.is_none()
            && self.user_properties.is_empty()
    }

    fn body_len(&self) -> usize {
        let mut n = 0;
        if let Some(s) = &self.authentication_method {
            n += 1 + encoded_str_len(s);
        }
        if let Some(d) = &self.authentication_data {
            n += 1 + encoded_bin_len(d);
        }
        if let Some(s) = &self.reason_string {
            n += 1 + encoded_str_len(s);
        }
        n += user_props_len(&self.user_properties);
        n
    }

    pub fn encoded_len(&self) -> Result<usize, CodecError> {
        let b = self.body_len();
        Ok(var_int_len(b)? + b)
    }

    pub fn encode(&self, buf: &mut impl BufMut) -> Result<(), CodecError> {
        let body_len = self.body_len();
        encode_with_len(buf, body_len, |out| {
            if let Some(s) = &self.authentication_method {
                out.put_u8(prop_id::AUTHENTICATION_METHOD);
                encode_string(*out, s)?;
            }
            if let Some(d) = &self.authentication_data {
                out.put_u8(prop_id::AUTHENTICATION_DATA);
                encode_binary(*out, d)?;
            }
            if let Some(s) = &self.reason_string {
                out.put_u8(prop_id::REASON_STRING);
                encode_string(*out, s)?;
            }
            write_user_props(*out, &self.user_properties)?;
            Ok(())
        })
    }

    pub fn decode(buf: &mut impl Buf) -> Result<Self, CodecError> {
        let len = decode_var_int(buf)?;
        if buf.remaining() < len {
            return Err(CodecError::MalformedPacket(
                "AUTH properties truncated".into(),
            ));
        }
        let mut slice = buf.copy_to_bytes(len);
        let mut props = Self::default();
        while slice.has_remaining() {
            match slice.get_u8() {
                prop_id::AUTHENTICATION_METHOD => {
                    set_once(
                        &mut props.authentication_method,
                        decode_string(&mut slice)?,
                        "am",
                    )?;
                }
                prop_id::AUTHENTICATION_DATA => {
                    set_once(
                        &mut props.authentication_data,
                        decode_binary(&mut slice)?,
                        "ad",
                    )?;
                }
                prop_id::REASON_STRING => {
                    set_once(&mut props.reason_string, decode_string(&mut slice)?, "rs")?;
                }
                prop_id::USER_PROPERTY => {
                    let k = decode_string(&mut slice)?;
                    let v = decode_string(&mut slice)?;
                    props.user_properties.push((k, v));
                }
                id => return Err(unexpected_prop("AUTH", id)),
            }
        }
        Ok(props)
    }
}
