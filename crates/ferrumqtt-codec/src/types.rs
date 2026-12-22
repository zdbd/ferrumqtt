use bytes::{Buf, BufMut};
use serde::{Deserialize, Serialize};

use crate::error::CodecError;

/// Supported MQTT protocol levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum ProtocolVersion {
    V311 = 4,
    V5 = 5,
}

impl ProtocolVersion {
    pub fn from_level(level: u8) -> Result<Self, CodecError> {
        match level {
            4 => Ok(Self::V311),
            5 => Ok(Self::V5),
            other => Err(CodecError::UnsupportedProtocolVersion(other)),
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

/// MQTT Quality of Service levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum QoS {
    AtMostOnce = 0,
    AtLeastOnce = 1,
    ExactlyOnce = 2,
}

impl QoS {
    pub fn from_u8(value: u8) -> Result<Self, CodecError> {
        match value {
            0 => Ok(Self::AtMostOnce),
            1 => Ok(Self::AtLeastOnce),
            2 => Ok(Self::ExactlyOnce),
            _ => Err(CodecError::MalformedPacket(format!(
                "invalid QoS value: {value}"
            ))),
        }
    }

    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Result of parsing and validating an MQTT topic filter.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ParsedFilter {
    /// Standard direct subscription filter (may contain `+` or `#`).
    Direct { filter: String },
    /// MQTT v5 shared subscription `$share/{group}/{filter}`.
    Shared { group: String, filter: String },
}

impl ParsedFilter {
    /// Returns the underlying routing filter (without `$share/{group}/` prefix).
    pub fn routing_filter(&self) -> &str {
        match self {
            ParsedFilter::Direct { filter } => filter,
            ParsedFilter::Shared { filter, .. } => filter,
        }
    }

    pub fn is_shared(&self) -> bool {
        matches!(self, ParsedFilter::Shared { .. })
    }
}

/// Returns the encoded length of an MQTT Variable Byte Integer (1..=4 bytes).
pub fn var_int_len(value: usize) -> Result<usize, CodecError> {
    if value <= 127 {
        Ok(1)
    } else if value <= 16_383 {
        Ok(2)
    } else if value <= 2_097_151 {
        Ok(3)
    } else if value <= 268_435_455 {
        Ok(4)
    } else {
        Err(CodecError::MalformedPacket(format!(
            "variable byte integer overflow: {value}"
        )))
    }
}

/// Encodes an MQTT Variable Byte Integer into `buf`.
pub fn encode_var_int(buf: &mut impl BufMut, mut value: usize) -> Result<(), CodecError> {
    if value > 268_435_455 {
        return Err(CodecError::MalformedPacket(format!(
            "variable byte integer overflow: {value}"
        )));
    }
    loop {
        let mut encoded = (value % 128) as u8;
        value /= 128;
        if value > 0 {
            encoded |= 0x80;
        }
        buf.put_u8(encoded);
        if value == 0 {
            break;
        }
    }
    Ok(())
}

/// Decodes an MQTT Variable Byte Integer from a byte slice, returning `(value, bytes_consumed)`.
/// Returns `Ok(None)` if more bytes are needed to finish decoding.
pub fn try_decode_var_int(src: &[u8]) -> Result<Option<(usize, usize)>, CodecError> {
    let mut multiplier = 1usize;
    let mut value = 0usize;
    for (idx, &byte) in src.iter().enumerate() {
        if idx >= 4 {
            return Err(CodecError::MalformedPacket(
                "variable byte integer exceeds 4 bytes".into(),
            ));
        }
        value += ((byte & 0x7F) as usize) * multiplier;
        if byte & 0x80 == 0 {
            // Check minimal encoding per MQTT v5 §1.5.5
            if idx > 0 && byte == 0 {
                return Err(CodecError::MalformedPacket(
                    "overlong variable byte integer encoding".into(),
                ));
            }
            return Ok(Some((value, idx + 1)));
        }
        if idx == 3 {
            return Err(CodecError::MalformedPacket(
                "variable byte integer exceeds 4 bytes".into(),
            ));
        }
        multiplier *= 128;
    }
    Ok(None)
}

/// Decodes a Variable Byte Integer strictly from a bounded buffer.
pub fn decode_var_int(buf: &mut impl Buf) -> Result<usize, CodecError> {
    let mut multiplier = 1usize;
    let mut value = 0usize;
    for idx in 0..4 {
        if !buf.has_remaining() {
            return Err(CodecError::MalformedPacket(
                "unexpected EOF reading variable byte integer".into(),
            ));
        }
        let byte = buf.get_u8();
        value += ((byte & 0x7F) as usize) * multiplier;
        if byte & 0x80 == 0 {
            if idx > 0 && byte == 0 {
                return Err(CodecError::MalformedPacket(
                    "overlong variable byte integer encoding".into(),
                ));
            }
            return Ok(value);
        }
        multiplier *= 128;
    }
    Err(CodecError::MalformedPacket(
        "variable byte integer exceeds 4 bytes".into(),
    ))
}

/// Encodes an MQTT UTF-8 prefixed string (2-byte big-endian length + bytes).
pub fn encode_string(buf: &mut impl BufMut, s: &str) -> Result<(), CodecError> {
    if s.len() > u16::MAX as usize {
        return Err(CodecError::MalformedPacket(format!(
            "string length {} exceeds 65535",
            s.len()
        )));
    }
    if s.contains('\0') {
        return Err(CodecError::InvalidUtf8(
            "MQTT string must not contain U+0000".into(),
        ));
    }
    buf.put_u16(s.len() as u16);
    buf.put_slice(s.as_bytes());
    Ok(())
}

/// Decodes an MQTT UTF-8 prefixed string validating UTF-8 and rejecting U+0000 `[MQTT-1.5.3-2]`.
pub fn decode_string(buf: &mut impl Buf) -> Result<String, CodecError> {
    if buf.remaining() < 2 {
        return Err(CodecError::MalformedPacket(
            "unexpected EOF reading string length".into(),
        ));
    }
    let len = buf.get_u16() as usize;
    if buf.remaining() < len {
        return Err(CodecError::MalformedPacket(format!(
            "unexpected EOF reading string body (need {len}, have {})",
            buf.remaining()
        )));
    }
    let bytes = buf.copy_to_bytes(len);
    let s = std::str::from_utf8(&bytes)
        .map_err(|e| CodecError::InvalidUtf8(e.to_string()))?
        .to_owned();
    if s.contains('\0') {
        return Err(CodecError::InvalidUtf8(
            "MQTT string must not contain U+0000".into(),
        ));
    }
    Ok(s)
}

/// Encodes MQTT Binary Data (2-byte big-endian length + raw bytes).
pub fn encode_binary(buf: &mut impl BufMut, data: &[u8]) -> Result<(), CodecError> {
    if data.len() > u16::MAX as usize {
        return Err(CodecError::MalformedPacket(format!(
            "binary data length {} exceeds 65535",
            data.len()
        )));
    }
    buf.put_u16(data.len() as u16);
    buf.put_slice(data);
    Ok(())
}

/// Decodes MQTT Binary Data (2-byte big-endian length + raw bytes).
pub fn decode_binary(buf: &mut impl Buf) -> Result<bytes::Bytes, CodecError> {
    if buf.remaining() < 2 {
        return Err(CodecError::MalformedPacket(
            "unexpected EOF reading binary length".into(),
        ));
    }
    let len = buf.get_u16() as usize;
    if buf.remaining() < len {
        return Err(CodecError::MalformedPacket(format!(
            "unexpected EOF reading binary body (need {len}, have {})",
            buf.remaining()
        )));
    }
    Ok(buf.copy_to_bytes(len))
}

pub fn encoded_str_len(s: &str) -> usize {
    2 + s.len()
}

pub fn encoded_bin_len(data: &[u8]) -> usize {
    2 + data.len()
}

/// Validates an MQTT Publish Topic Name (must be non-empty, no wildcards, no null char).
pub fn validate_topic_name(topic: &str) -> Result<(), CodecError> {
    if topic.is_empty() {
        return Err(CodecError::InvalidTopic(
            "topic name cannot be empty".into(),
        ));
    }
    if topic.contains('\0') {
        return Err(CodecError::InvalidTopic(
            "topic name cannot contain U+0000".into(),
        ));
    }
    if topic.contains('+') || topic.contains('#') {
        return Err(CodecError::InvalidTopic(format!(
            "topic name '{topic}' cannot contain wildcards"
        )));
    }
    if topic.len() > u16::MAX as usize {
        return Err(CodecError::InvalidTopic(
            "topic name exceeds 65535 bytes".into(),
        ));
    }
    Ok(())
}

/// Validates a non-shared MQTT topic filter.
fn validate_raw_filter(filter: &str) -> Result<(), CodecError> {
    if filter.is_empty() {
        return Err(CodecError::InvalidTopic(
            "topic filter cannot be empty".into(),
        ));
    }
    if filter.contains('\0') {
        return Err(CodecError::InvalidTopic(
            "topic filter cannot contain U+0000".into(),
        ));
    }
    if filter.len() > u16::MAX as usize {
        return Err(CodecError::InvalidTopic(
            "topic filter exceeds 65535 bytes".into(),
        ));
    }
    let levels: Vec<&str> = filter.split('/').collect();
    let last_idx = levels.len() - 1;
    for (idx, level) in levels.iter().enumerate() {
        if level.contains('#') && (*level != "#" || idx != last_idx) {
            return Err(CodecError::InvalidTopic(format!(
                "invalid '#' wildcard in filter '{filter}'"
            )));
        }
        if level.contains('+') && *level != "+" {
            return Err(CodecError::InvalidTopic(format!(
                "invalid '+' wildcard in filter '{filter}'"
            )));
        }
    }
    Ok(())
}

/// Validates an MQTT topic filter, parsing `$share/{group}/{filter}` when present.
pub fn validate_topic_filter(filter: &str) -> Result<ParsedFilter, CodecError> {
    if let Some(rest) = filter.strip_prefix("$share/") {
        let Some((group, inner)) = rest.split_once('/') else {
            return Err(CodecError::InvalidTopic(format!(
                "invalid shared subscription '{filter}': missing inner filter"
            )));
        };
        if group.is_empty() || group.contains('+') || group.contains('#') || group.contains('\0') {
            return Err(CodecError::InvalidTopic(format!(
                "invalid share name '{group}' in '{filter}'"
            )));
        }
        validate_raw_filter(inner)?;
        Ok(ParsedFilter::Shared {
            group: group.to_owned(),
            filter: inner.to_owned(),
        })
    } else {
        validate_raw_filter(filter)?;
        Ok(ParsedFilter::Direct {
            filter: filter.to_owned(),
        })
    }
}

/// Returns true if MQTT topic filter `filter` matches concrete topic `topic`.
/// Enforces `$`-prefix isolation: root-level `+` and `#` never match topics starting with `$`.
pub fn topic_matches(filter: &str, topic: &str) -> bool {
    let filter_levels: Vec<&str> = filter.split('/').collect();
    let topic_levels: Vec<&str> = topic.split('/').collect();

    if topic.starts_with('$') {
        if let Some(first_f) = filter_levels.first() {
            if *first_f == "#" || *first_f == "+" {
                return false;
            }
        }
    }

    let mut fi = 0;
    let mut ti = 0;
    while fi < filter_levels.len() {
        match filter_levels[fi] {
            "#" => return true,
            "+" => {
                if ti >= topic_levels.len() {
                    return false;
                }
                fi += 1;
                ti += 1;
            }
            seg => {
                if ti >= topic_levels.len() || topic_levels[ti] != seg {
                    return false;
                }
                fi += 1;
                ti += 1;
            }
        }
    }
    ti == topic_levels.len()
}

/// Returns true if a broader ACL filter `rule_filter` covers a requested subscription filter `sub_filter`.
/// Used for MQTT `Subscribe` authorization checks.
pub fn filter_covers_filter(rule_filter: &str, sub_filter: &str) -> bool {
    // Strip $share/{group}/ when evaluating ACL on the underlying topic filter.
    let effective_sub = match sub_filter.strip_prefix("$share/") {
        Some(rest) => rest.split_once('/').map(|(_, f)| f).unwrap_or(sub_filter),
        None => sub_filter,
    };
    let rule_levels: Vec<&str> = rule_filter.split('/').collect();
    let sub_levels: Vec<&str> = effective_sub.split('/').collect();

    if effective_sub.starts_with('$') {
        if let Some(first_r) = rule_levels.first() {
            if *first_r == "#" || *first_r == "+" {
                return false;
            }
        }
    }

    let mut ri = 0;
    let mut si = 0;
    while ri < rule_levels.len() {
        match rule_levels[ri] {
            "#" => return true,
            "+" => {
                if si >= sub_levels.len() || sub_levels[si] == "#" {
                    return false;
                }
                ri += 1;
                si += 1;
            }
            seg => {
                if si >= sub_levels.len() || sub_levels[si] != seg {
                    return false;
                }
                ri += 1;
                si += 1;
            }
        }
    }
    si == sub_levels.len()
}
