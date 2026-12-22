use thiserror::Error;

/// Errors produced while encoding or decoding MQTT v3.1.1 / v5.0 wire packets.
#[derive(Debug, Error)]
pub enum CodecError {
    #[error("malformed packet: {0}")]
    MalformedPacket(String),

    #[error("protocol error: {0}")]
    ProtocolError(&'static str),

    #[error("packet size {size} exceeds maximum allowed {max}")]
    PacketTooLarge { size: usize, max: u32 },

    #[error("unsupported protocol version: {0}")]
    UnsupportedProtocolVersion(u8),

    #[error("invalid topic: {0}")]
    InvalidTopic(String),

    #[error("invalid UTF-8 string: {0}")]
    InvalidUtf8(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

impl CodecError {
    /// Map codec error to the appropriate MQTT v5.0 Reason Code.
    pub fn to_v5_reason_code(&self) -> u8 {
        match self {
            CodecError::MalformedPacket(_) | CodecError::InvalidUtf8(_) => 0x81,
            CodecError::ProtocolError(_) => 0x82,
            CodecError::UnsupportedProtocolVersion(_) => 0x84,
            CodecError::InvalidTopic(_) => 0x90,
            CodecError::PacketTooLarge { .. } => 0x95,
            CodecError::Io(_) => 0x80,
        }
    }
}
