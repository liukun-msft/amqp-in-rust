use bytes::{BufMut, BytesMut};

use crate::error::CodecError;

/// AMQP 1.0 8-byte protocol header.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProtocolHeader {
    /// Bare AMQP 1.0 transport header: `AMQP\0\1\0\0` (protocol id = 0).
    Amqp10,
    /// AMQP 1.0 SASL security layer header: `AMQP\3\1\0\0` (protocol id = 3).
    Sasl10,
}

impl ProtocolHeader {
    pub const LEN: usize = 8;
    pub const AMQP_1_0_BYTES: [u8; 8] = [b'A', b'M', b'Q', b'P', 0, 1, 0, 0];
    pub const SASL_1_0_BYTES: [u8; 8] = [b'A', b'M', b'Q', b'P', 3, 1, 0, 0];

    /// Decode an 8-byte protocol header from the start of `src`.
    /// Returns `Ok(None)` if fewer than 8 bytes are available.
    pub fn decode(src: &[u8]) -> Result<Option<Self>, CodecError> {
        if src.len() < Self::LEN {
            return Ok(None);
        }
        let mut raw = [0u8; 8];
        raw.copy_from_slice(&src[..8]);
        match raw {
            Self::AMQP_1_0_BYTES => Ok(Some(Self::Amqp10)),
            Self::SASL_1_0_BYTES => Ok(Some(Self::Sasl10)),
            _ => Err(CodecError::InvalidProtocolHeader(raw)),
        }
    }

    pub const fn to_bytes(self) -> [u8; 8] {
        match self {
            Self::Amqp10 => Self::AMQP_1_0_BYTES,
            Self::Sasl10 => Self::SASL_1_0_BYTES,
        }
    }

    pub fn encode(self, dst: &mut BytesMut) {
        dst.put_slice(&self.to_bytes());
    }
}
