use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::error::CodecError;
use crate::performative::Performative;
use crate::sasl::SaslFrame;
use crate::types::Value;

/// AMQP 1.0 minimum allowed `max-frame-size` per specification (512 bytes).
pub const MIN_MAX_FRAME_SIZE: u32 = 512;

/// Default `max-frame-size` advertised by the broker (64 KiB).
pub const DEFAULT_MAX_FRAME_SIZE: u32 = 65_536;

/// Wire frame type byte (AMQP 1.0 Part 2, Section 2.3.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FrameType {
    Amqp = 0x00,
    Sasl = 0x01,
}

impl TryFrom<u8> for FrameType {
    type Error = CodecError;

    fn try_from(v: u8) -> Result<Self, Self::Error> {
        match v {
            0x00 => Ok(Self::Amqp),
            0x01 => Ok(Self::Sasl),
            other => Err(CodecError::InvalidFrameType(other)),
        }
    }
}

/// Low-level decoded AMQP/SASL wire frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawFrame {
    pub frame_type: FrameType,
    pub channel: u16,
    pub body: Bytes,
}

impl RawFrame {
    /// Attempt to decode one complete frame from `src`, respecting `max_frame_size`.
    /// Returns `Ok(None)` when more bytes are needed without consuming `src`.
    pub fn decode(src: &mut BytesMut, max_frame_size: u32) -> Result<Option<Self>, CodecError> {
        if src.len() < 8 {
            return Ok(None);
        }
        let size = u32::from_be_bytes([src[0], src[1], src[2], src[3]]);
        let effective_max = max_frame_size.max(MIN_MAX_FRAME_SIZE);
        if size < 8 || size > effective_max {
            return Err(CodecError::InvalidFrameSize {
                size,
                max: effective_max,
            });
        }
        let doff = src[4];
        let header_bytes = u32::from(doff) * 4;
        if doff < 2 || header_bytes > size {
            return Err(CodecError::InvalidDataOffset {
                doff,
                frame_size: size,
            });
        }
        let frame_type = FrameType::try_from(src[5])?;
        let channel = u16::from_be_bytes([src[6], src[7]]);

        let size_usize = size as usize;
        if src.len() < size_usize {
            return Ok(None);
        }

        let mut frame_bytes = src.split_to(size_usize);
        frame_bytes.advance(header_bytes as usize);
        Ok(Some(RawFrame {
            frame_type,
            channel,
            body: frame_bytes.freeze(),
        }))
    }

    /// Encode this raw frame into `dst`, enforcing `max_frame_size`.
    pub fn encode(&self, dst: &mut BytesMut, max_frame_size: u32) -> Result<(), CodecError> {
        let total_size = 8usize.saturating_add(self.body.len());
        let effective_max = max_frame_size.max(MIN_MAX_FRAME_SIZE);
        if total_size > effective_max as usize {
            return Err(CodecError::FrameTooLarge {
                size: total_size,
                max: effective_max,
            });
        }
        dst.reserve(total_size);
        dst.put_u32(total_size as u32);
        dst.put_u8(2); // DOFF = 2 (8-byte header, no extended header)
        dst.put_u8(self.frame_type as u8);
        dst.put_u16(self.channel);
        dst.put_slice(&self.body);
        Ok(())
    }
}

/// Body of an AMQP frame (`frame_type == 0x00`).
#[derive(Debug, Clone, PartialEq)]
pub enum AmqpFrameBody {
    /// Empty frame used for AMQP 1.0 heartbeats.
    Empty,
    /// A performative plus optional trailing payload (non-empty only for `Transfer`).
    Performative {
        performative: Box<Performative>,
        payload: Bytes,
    },
}

/// High-level decoded wire frame (either AMQP or SASL).
#[derive(Debug, Clone, PartialEq)]
pub enum Frame {
    Amqp { channel: u16, body: AmqpFrameBody },
    Sasl(SaslFrame),
}

impl Frame {
    pub fn heartbeat() -> Self {
        Frame::Amqp {
            channel: 0,
            body: AmqpFrameBody::Empty,
        }
    }

    pub fn amqp(channel: u16, performative: Performative) -> Self {
        Frame::Amqp {
            channel,
            body: AmqpFrameBody::Performative {
                performative: Box::new(performative),
                payload: Bytes::new(),
            },
        }
    }

    pub fn transfer(channel: u16, transfer: crate::performative::Transfer, payload: Bytes) -> Self {
        Frame::Amqp {
            channel,
            body: AmqpFrameBody::Performative {
                performative: Box::new(Performative::Transfer(transfer)),
                payload,
            },
        }
    }

    pub fn sasl(frame: SaslFrame) -> Self {
        Frame::Sasl(frame)
    }

    /// Decode one high-level frame from `src`. Returns `Ok(None)` if incomplete.
    pub fn decode(src: &mut BytesMut, max_frame_size: u32) -> Result<Option<Self>, CodecError> {
        Ok(Self::decode_with_size(src, max_frame_size)?.map(|(frame, _)| frame))
    }

    /// Decode one high-level frame from `src` along with its exact wire byte size.
    pub fn decode_with_size(
        src: &mut BytesMut,
        max_frame_size: u32,
    ) -> Result<Option<(Self, usize)>, CodecError> {
        let before = src.len();
        let Some(raw) = RawFrame::decode(src, max_frame_size)? else {
            return Ok(None);
        };
        let wire_size = before.saturating_sub(src.len());
        let frame = Self::from_raw(raw)?;
        Ok(Some((frame, wire_size)))
    }

    pub fn from_raw(raw: RawFrame) -> Result<Self, CodecError> {
        match raw.frame_type {
            FrameType::Amqp => {
                if raw.body.is_empty() {
                    return Ok(Frame::Amqp {
                        channel: raw.channel,
                        body: AmqpFrameBody::Empty,
                    });
                }
                let (val, consumed) = Value::decode(&raw.body)?;
                let performative = Performative::from_value(&val)?;
                let payload = raw.body.slice(consumed..);
                if !payload.is_empty() && !matches!(performative, Performative::Transfer(_)) {
                    return Err(CodecError::TrailingBytes(payload.len()));
                }
                Ok(Frame::Amqp {
                    channel: raw.channel,
                    body: AmqpFrameBody::Performative {
                        performative: Box::new(performative),
                        payload,
                    },
                })
            }
            FrameType::Sasl => {
                let (val, consumed) = Value::decode(&raw.body)?;
                if consumed != raw.body.len() {
                    return Err(CodecError::TrailingBytes(raw.body.len() - consumed));
                }
                let sasl = SaslFrame::from_value(&val)?;
                Ok(Frame::Sasl(sasl))
            }
        }
    }

    /// Encode this frame into `dst`, enforcing `max_frame_size`.
    pub fn encode(&self, dst: &mut BytesMut, max_frame_size: u32) -> Result<(), CodecError> {
        let raw = match self {
            Frame::Amqp { channel, body } => {
                let mut buf = BytesMut::new();
                match body {
                    AmqpFrameBody::Empty => {}
                    AmqpFrameBody::Performative {
                        performative,
                        payload,
                    } => {
                        performative.encode(&mut buf)?;
                        if !payload.is_empty() {
                            buf.put_slice(payload);
                        }
                    }
                }
                RawFrame {
                    frame_type: FrameType::Amqp,
                    channel: *channel,
                    body: buf.freeze(),
                }
            }
            Frame::Sasl(sasl) => {
                let mut buf = BytesMut::new();
                sasl.encode(&mut buf)?;
                RawFrame {
                    frame_type: FrameType::Sasl,
                    channel: 0,
                    body: buf.freeze(),
                }
            }
        };
        raw.encode(dst, max_frame_size)
    }

    /// Return the encoded byte size of a performative header (excluding payload)
    /// plus the 8-byte AMQP frame header. Useful for computing multi-frame Transfer splits.
    pub fn transfer_overhead(
        transfer: &crate::performative::Transfer,
    ) -> Result<usize, CodecError> {
        let mut buf = BytesMut::new();
        Performative::Transfer(transfer.clone()).encode(&mut buf)?;
        Ok(8 + buf.len())
    }
}
