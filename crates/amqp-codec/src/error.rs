use thiserror::Error;

/// Errors produced while decoding or encoding AMQP 1.0 wire data.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum CodecError {
    #[error("incomplete data: need more bytes (hint: {needed:?})")]
    Incomplete { needed: Option<usize> },

    #[error("invalid protocol header: {0:02x?}")]
    InvalidProtocolHeader([u8; 8]),

    #[error("invalid frame size {size} (must be between 8 and {max})")]
    InvalidFrameSize { size: u32, max: u32 },

    #[error("invalid data offset {doff} for frame size {frame_size}")]
    InvalidDataOffset { doff: u8, frame_size: u32 },

    #[error("invalid frame type: 0x{0:02x}")]
    InvalidFrameType(u8),

    #[error("invalid format code: 0x{0:02x}")]
    InvalidFormatCode(u8),

    #[error("invalid boolean byte: 0x{0:02x}")]
    InvalidBoolean(u8),

    #[error("invalid UTF-8 sequence: {0}")]
    InvalidUtf8(#[from] std::str::Utf8Error),

    #[error("invalid Unicode scalar value: 0x{0:08x}")]
    InvalidChar(u32),

    #[error("odd map element count: {0}")]
    OddMapCount(usize),

    #[error("maximum nesting depth ({0}) exceeded")]
    MaxDepthExceeded(usize),

    #[error("collection element count ({0}) exceeds safety limit")]
    CollectionTooLarge(usize),

    #[error("declared length {declared} exceeds remaining bytes {remaining}")]
    LengthOverflow { declared: usize, remaining: usize },

    #[error("unexpected type: expected {expected}, got {actual}")]
    UnexpectedType {
        expected: &'static str,
        actual: String,
    },

    #[error("missing mandatory field '{field}' in {container}")]
    MissingField {
        container: &'static str,
        field: &'static str,
    },

    #[error("unknown descriptor: {0}")]
    UnknownDescriptor(String),

    #[error("trailing {0} unread bytes in compound container")]
    TrailingBytes(usize),

    #[error("encoded frame size {size} exceeds max_frame_size {max}")]
    FrameTooLarge { size: usize, max: u32 },

    #[error("invalid SASL outcome code: {0}")]
    InvalidSaslCode(u8),

    #[error("invalid settle mode: {0}")]
    InvalidSettleMode(u8),

    #[error("heterogeneous array elements cannot be encoded in AMQP 1.0 array")]
    HeterogeneousArray,
}
