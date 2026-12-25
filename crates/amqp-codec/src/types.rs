use bytes::{BufMut, Bytes, BytesMut};

use crate::error::CodecError;

/// Maximum recursion depth allowed when decoding nested AMQP values.
pub const MAX_DECODE_DEPTH: usize = 64;

/// Maximum elements allowed in a single decoded list/map/array to guard against
/// zero-width-element OOM bombs (e.g., an array32 of 2^32 Nulls).
pub const MAX_COLLECTION_ELEMENTS: usize = 65_536;

/// Format codes defined by OASIS AMQP 1.0 Part 1, Section 1.6.
pub mod format_code {
    pub const DESCRIBED: u8 = 0x00;

    pub const NULL: u8 = 0x40;
    pub const BOOLEAN_TRUE: u8 = 0x41;
    pub const BOOLEAN_FALSE: u8 = 0x42;
    pub const UINT0: u8 = 0x43;
    pub const ULONG0: u8 = 0x44;
    pub const LIST0: u8 = 0x45;

    pub const UBYTE: u8 = 0x50;
    pub const BYTE: u8 = 0x51;
    pub const SMALLUINT: u8 = 0x52;
    pub const SMALLULONG: u8 = 0x53;
    pub const SMALLINT: u8 = 0x54;
    pub const SMALLLONG: u8 = 0x55;
    pub const BOOLEAN: u8 = 0x56;

    pub const USHORT: u8 = 0x60;
    pub const SHORT: u8 = 0x61;

    pub const UINT: u8 = 0x70;
    pub const INT: u8 = 0x71;
    pub const FLOAT: u8 = 0x72;
    pub const CHAR: u8 = 0x73;
    pub const DECIMAL32: u8 = 0x74;

    pub const ULONG: u8 = 0x80;
    pub const LONG: u8 = 0x81;
    pub const DOUBLE: u8 = 0x82;
    pub const TIMESTAMP: u8 = 0x83;
    pub const DECIMAL64: u8 = 0x84;

    pub const DECIMAL128: u8 = 0x94;
    pub const UUID: u8 = 0x98;

    pub const VBIN8: u8 = 0xa0;
    pub const STR8_UTF8: u8 = 0xa1;
    pub const SYM8: u8 = 0xa3;

    pub const VBIN32: u8 = 0xb0;
    pub const STR32_UTF8: u8 = 0xb1;
    pub const SYM32: u8 = 0xb3;

    pub const LIST8: u8 = 0xc0;
    pub const MAP8: u8 = 0xc1;

    pub const LIST32: u8 = 0xd0;
    pub const MAP32: u8 = 0xd1;

    pub const ARRAY8: u8 = 0xe0;
    pub const ARRAY32: u8 = 0xf0;
}

/// AMQP 1.0 type descriptor (either numeric ulong code or symbolic name).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Descriptor {
    Code(u64),
    Name(String),
}

impl Descriptor {
    pub fn matches(&self, code: u64, name: &str) -> bool {
        match self {
            Descriptor::Code(c) => *c == code,
            Descriptor::Name(n) => n == name,
        }
    }

    pub fn encode(&self, dst: &mut BytesMut) {
        match self {
            Descriptor::Code(c) => encode_ulong(*c, dst),
            Descriptor::Name(n) => encode_symbol(n, dst),
        }
    }
}

/// Complete AMQP 1.0 dynamic value representation.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Boolean(bool),
    Ubyte(u8),
    Ushort(u16),
    Uint(u32),
    Ulong(u64),
    Byte(i8),
    Short(i16),
    Int(i32),
    Long(i64),
    Float(f32),
    Double(f64),
    Decimal32([u8; 4]),
    Decimal64([u8; 8]),
    Decimal128([u8; 16]),
    Char(char),
    Timestamp(i64),
    Uuid([u8; 16]),
    Binary(Bytes),
    String(String),
    Symbol(String),
    List(Vec<Value>),
    Map(Vec<(Value, Value)>),
    Array(Vec<Value>),
    Described(Box<Descriptor>, Box<Value>),
}

impl Value {
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Null => "null",
            Value::Boolean(_) => "boolean",
            Value::Ubyte(_) => "ubyte",
            Value::Ushort(_) => "ushort",
            Value::Uint(_) => "uint",
            Value::Ulong(_) => "ulong",
            Value::Byte(_) => "byte",
            Value::Short(_) => "short",
            Value::Int(_) => "int",
            Value::Long(_) => "long",
            Value::Float(_) => "float",
            Value::Double(_) => "double",
            Value::Decimal32(_) => "decimal32",
            Value::Decimal64(_) => "decimal64",
            Value::Decimal128(_) => "decimal128",
            Value::Char(_) => "char",
            Value::Timestamp(_) => "timestamp",
            Value::Uuid(_) => "uuid",
            Value::Binary(_) => "binary",
            Value::String(_) => "string",
            Value::Symbol(_) => "symbol",
            Value::List(_) => "list",
            Value::Map(_) => "map",
            Value::Array(_) => "array",
            Value::Described(_, _) => "described",
        }
    }

    /// Encode this value into `dst` using AMQP 1.0 compact format codes.
    pub fn encode(&self, dst: &mut BytesMut) -> Result<(), CodecError> {
        encode_value(self, dst)
    }

    /// Decode one AMQP 1.0 value from `src`, returning the value and bytes consumed.
    pub fn decode(src: &[u8]) -> Result<(Self, usize), CodecError> {
        let mut cursor = Cursor::new(src);
        let value = decode_value(&mut cursor, 0)?;
        Ok((value, cursor.position()))
    }
}

/// Safe bounded slice cursor for zero-panic decoding.
pub(crate) struct Cursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    pub(crate) fn position(&self) -> usize {
        self.pos
    }

    pub(crate) fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    pub(crate) fn read_u8(&mut self) -> Result<u8, CodecError> {
        if self.remaining() < 1 {
            return Err(CodecError::Incomplete { needed: Some(1) });
        }
        let b = self.buf[self.pos];
        self.pos += 1;
        Ok(b)
    }

    pub(crate) fn read_u16(&mut self) -> Result<u16, CodecError> {
        let bytes = self.read_exact(2)?;
        Ok(u16::from_be_bytes([bytes[0], bytes[1]]))
    }

    pub(crate) fn read_u32(&mut self) -> Result<u32, CodecError> {
        let bytes = self.read_exact(4)?;
        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub(crate) fn read_u64(&mut self) -> Result<u64, CodecError> {
        let bytes = self.read_exact(8)?;
        Ok(u64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]))
    }

    pub(crate) fn read_exact(&mut self, len: usize) -> Result<&'a [u8], CodecError> {
        if len > self.remaining() {
            return Err(CodecError::LengthOverflow {
                declared: len,
                remaining: self.remaining(),
            });
        }
        let slice = &self.buf[self.pos..self.pos + len];
        self.pos += len;
        Ok(slice)
    }

    pub(crate) fn sub_cursor(&mut self, len: usize) -> Result<Cursor<'a>, CodecError> {
        let slice = self.read_exact(len)?;
        Ok(Cursor::new(slice))
    }
}

pub(crate) fn encode_uint(v: u32, dst: &mut BytesMut) {
    if v == 0 {
        dst.put_u8(format_code::UINT0);
    } else if v <= u8::MAX as u32 {
        dst.put_u8(format_code::SMALLUINT);
        dst.put_u8(v as u8);
    } else {
        dst.put_u8(format_code::UINT);
        dst.put_u32(v);
    }
}

pub(crate) fn encode_ulong(v: u64, dst: &mut BytesMut) {
    if v == 0 {
        dst.put_u8(format_code::ULONG0);
    } else if v <= u8::MAX as u64 {
        dst.put_u8(format_code::SMALLULONG);
        dst.put_u8(v as u8);
    } else {
        dst.put_u8(format_code::ULONG);
        dst.put_u64(v);
    }
}

pub(crate) fn encode_int(v: i32, dst: &mut BytesMut) {
    if let Ok(small) = i8::try_from(v) {
        dst.put_u8(format_code::SMALLINT);
        dst.put_i8(small);
    } else {
        dst.put_u8(format_code::INT);
        dst.put_i32(v);
    }
}

pub(crate) fn encode_long(v: i64, dst: &mut BytesMut) {
    if let Ok(small) = i8::try_from(v) {
        dst.put_u8(format_code::SMALLLONG);
        dst.put_i8(small);
    } else {
        dst.put_u8(format_code::LONG);
        dst.put_i64(v);
    }
}

pub(crate) fn encode_binary(data: &[u8], dst: &mut BytesMut) {
    if data.len() <= u8::MAX as usize {
        dst.put_u8(format_code::VBIN8);
        dst.put_u8(data.len() as u8);
    } else {
        dst.put_u8(format_code::VBIN32);
        dst.put_u32(data.len() as u32);
    }
    dst.put_slice(data);
}

pub(crate) fn encode_string(s: &str, dst: &mut BytesMut) {
    let bytes = s.as_bytes();
    if bytes.len() <= u8::MAX as usize {
        dst.put_u8(format_code::STR8_UTF8);
        dst.put_u8(bytes.len() as u8);
    } else {
        dst.put_u8(format_code::STR32_UTF8);
        dst.put_u32(bytes.len() as u32);
    }
    dst.put_slice(bytes);
}

pub(crate) fn encode_symbol(s: &str, dst: &mut BytesMut) {
    let bytes = s.as_bytes();
    if bytes.len() <= u8::MAX as usize {
        dst.put_u8(format_code::SYM8);
        dst.put_u8(bytes.len() as u8);
    } else {
        dst.put_u8(format_code::SYM32);
        dst.put_u32(bytes.len() as u32);
    }
    dst.put_slice(bytes);
}

pub(crate) fn encode_list(items: &[Value], dst: &mut BytesMut) -> Result<(), CodecError> {
    if items.is_empty() {
        dst.put_u8(format_code::LIST0);
        return Ok(());
    }
    let mut body = BytesMut::new();
    for item in items {
        encode_value(item, &mut body)?;
    }
    let count = items.len();
    if count <= u8::MAX as usize && body.len() < u8::MAX as usize {
        dst.put_u8(format_code::LIST8);
        dst.put_u8((body.len() + 1) as u8);
        dst.put_u8(count as u8);
    } else {
        dst.put_u8(format_code::LIST32);
        dst.put_u32((body.len() + 4) as u32);
        dst.put_u32(count as u32);
    }
    dst.put_slice(&body);
    Ok(())
}

pub(crate) fn encode_map(entries: &[(Value, Value)], dst: &mut BytesMut) -> Result<(), CodecError> {
    let mut body = BytesMut::new();
    for (k, v) in entries {
        encode_value(k, &mut body)?;
        encode_value(v, &mut body)?;
    }
    let count = entries.len() * 2;
    if count <= u8::MAX as usize && body.len() < u8::MAX as usize {
        dst.put_u8(format_code::MAP8);
        dst.put_u8((body.len() + 1) as u8);
        dst.put_u8(count as u8);
    } else {
        dst.put_u8(format_code::MAP32);
        dst.put_u32((body.len() + 4) as u32);
        dst.put_u32(count as u32);
    }
    dst.put_slice(&body);
    Ok(())
}

/// Encode a typed AMQP 1.0 array of symbols (used by capabilities and SASL mechanisms).
pub fn encode_symbol_array(symbols: &[String], dst: &mut BytesMut) {
    let all_short = symbols.iter().all(|s| s.len() <= u8::MAX as usize);
    let elem_code = if all_short {
        format_code::SYM8
    } else {
        format_code::SYM32
    };
    let mut body = BytesMut::new();
    for sym in symbols {
        let bytes = sym.as_bytes();
        if all_short {
            body.put_u8(bytes.len() as u8);
        } else {
            body.put_u32(bytes.len() as u32);
        }
        body.put_slice(bytes);
    }
    let count = symbols.len();
    // size = count_width + constructor(1) + body.len()
    if count <= u8::MAX as usize && body.len() + 2 <= u8::MAX as usize {
        dst.put_u8(format_code::ARRAY8);
        dst.put_u8((body.len() + 2) as u8);
        dst.put_u8(count as u8);
    } else {
        dst.put_u8(format_code::ARRAY32);
        dst.put_u32((body.len() + 5) as u32);
        dst.put_u32(count as u32);
    }
    dst.put_u8(elem_code);
    dst.put_slice(&body);
}

#[derive(Clone)]
enum ArrayConstructor {
    Primitive(u8),
    Described(Descriptor, u8),
}

impl ArrayConstructor {
    fn encode(&self, dst: &mut BytesMut) {
        match self {
            ArrayConstructor::Primitive(code) => dst.put_u8(*code),
            ArrayConstructor::Described(desc, code) => {
                dst.put_u8(format_code::DESCRIBED);
                desc.encode(dst);
                dst.put_u8(*code);
            }
        }
    }
}

fn infer_primitive_code(items: &[&Value]) -> Result<u8, CodecError> {
    let first = items[0];
    match first {
        Value::Null => {
            if items.iter().all(|v| matches!(v, Value::Null)) {
                Ok(format_code::NULL)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Boolean(_) => {
            if items.iter().all(|v| matches!(v, Value::Boolean(_))) {
                Ok(format_code::BOOLEAN)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Ubyte(_) => {
            if items.iter().all(|v| matches!(v, Value::Ubyte(_))) {
                Ok(format_code::UBYTE)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Ushort(_) => {
            if items.iter().all(|v| matches!(v, Value::Ushort(_))) {
                Ok(format_code::USHORT)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Uint(_) => {
            if items.iter().all(|v| matches!(v, Value::Uint(_))) {
                Ok(format_code::UINT)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Ulong(_) => {
            if items.iter().all(|v| matches!(v, Value::Ulong(_))) {
                Ok(format_code::ULONG)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Byte(_) => {
            if items.iter().all(|v| matches!(v, Value::Byte(_))) {
                Ok(format_code::BYTE)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Short(_) => {
            if items.iter().all(|v| matches!(v, Value::Short(_))) {
                Ok(format_code::SHORT)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Int(_) => {
            if items.iter().all(|v| matches!(v, Value::Int(_))) {
                Ok(format_code::INT)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Long(_) => {
            if items.iter().all(|v| matches!(v, Value::Long(_))) {
                Ok(format_code::LONG)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Float(_) => {
            if items.iter().all(|v| matches!(v, Value::Float(_))) {
                Ok(format_code::FLOAT)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Double(_) => {
            if items.iter().all(|v| matches!(v, Value::Double(_))) {
                Ok(format_code::DOUBLE)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Decimal32(_) => {
            if items.iter().all(|v| matches!(v, Value::Decimal32(_))) {
                Ok(format_code::DECIMAL32)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Decimal64(_) => {
            if items.iter().all(|v| matches!(v, Value::Decimal64(_))) {
                Ok(format_code::DECIMAL64)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Decimal128(_) => {
            if items.iter().all(|v| matches!(v, Value::Decimal128(_))) {
                Ok(format_code::DECIMAL128)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Char(_) => {
            if items.iter().all(|v| matches!(v, Value::Char(_))) {
                Ok(format_code::CHAR)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Timestamp(_) => {
            if items.iter().all(|v| matches!(v, Value::Timestamp(_))) {
                Ok(format_code::TIMESTAMP)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Uuid(_) => {
            if items.iter().all(|v| matches!(v, Value::Uuid(_))) {
                Ok(format_code::UUID)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Binary(_) => {
            let mut all_short = true;
            for v in items {
                match v {
                    Value::Binary(b) => {
                        if b.len() > u8::MAX as usize {
                            all_short = false;
                        }
                    }
                    _ => return Err(CodecError::HeterogeneousArray),
                }
            }
            Ok(if all_short {
                format_code::VBIN8
            } else {
                format_code::VBIN32
            })
        }
        Value::String(_) => {
            let mut all_short = true;
            for v in items {
                match v {
                    Value::String(s) => {
                        if s.len() > u8::MAX as usize {
                            all_short = false;
                        }
                    }
                    _ => return Err(CodecError::HeterogeneousArray),
                }
            }
            Ok(if all_short {
                format_code::STR8_UTF8
            } else {
                format_code::STR32_UTF8
            })
        }
        Value::Symbol(_) => {
            let mut all_short = true;
            for v in items {
                match v {
                    Value::Symbol(s) => {
                        if s.len() > u8::MAX as usize {
                            all_short = false;
                        }
                    }
                    _ => return Err(CodecError::HeterogeneousArray),
                }
            }
            Ok(if all_short {
                format_code::SYM8
            } else {
                format_code::SYM32
            })
        }
        Value::List(_) => {
            if items.iter().all(|v| matches!(v, Value::List(_))) {
                Ok(format_code::LIST32)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Map(_) => {
            if items.iter().all(|v| matches!(v, Value::Map(_))) {
                Ok(format_code::MAP32)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Array(_) => {
            if items.iter().all(|v| matches!(v, Value::Array(_))) {
                Ok(format_code::ARRAY32)
            } else {
                Err(CodecError::HeterogeneousArray)
            }
        }
        Value::Described(_, _) => Err(CodecError::HeterogeneousArray),
    }
}

fn encode_array_element_body(
    code: u8,
    value: &Value,
    dst: &mut BytesMut,
) -> Result<(), CodecError> {
    match (code, value) {
        (format_code::NULL, Value::Null) => {}
        (format_code::BOOLEAN, Value::Boolean(b)) => dst.put_u8(u8::from(*b)),
        (format_code::UBYTE, Value::Ubyte(v)) => dst.put_u8(*v),
        (format_code::BYTE, Value::Byte(v)) => dst.put_i8(*v),
        (format_code::USHORT, Value::Ushort(v)) => dst.put_u16(*v),
        (format_code::SHORT, Value::Short(v)) => dst.put_i16(*v),
        (format_code::UINT, Value::Uint(v)) => dst.put_u32(*v),
        (format_code::INT, Value::Int(v)) => dst.put_i32(*v),
        (format_code::FLOAT, Value::Float(v)) => dst.put_f32(*v),
        (format_code::CHAR, Value::Char(c)) => dst.put_u32(*c as u32),
        (format_code::ULONG, Value::Ulong(v)) => dst.put_u64(*v),
        (format_code::LONG, Value::Long(v)) => dst.put_i64(*v),
        (format_code::DOUBLE, Value::Double(v)) => dst.put_f64(*v),
        (format_code::DECIMAL32, Value::Decimal32(b)) => dst.put_slice(b),
        (format_code::DECIMAL64, Value::Decimal64(b)) => dst.put_slice(b),
        (format_code::DECIMAL128, Value::Decimal128(b)) => dst.put_slice(b),
        (format_code::TIMESTAMP, Value::Timestamp(v)) => dst.put_i64(*v),
        (format_code::UUID, Value::Uuid(u)) => dst.put_slice(u),
        (format_code::VBIN8, Value::Binary(b)) => {
            dst.put_u8(b.len() as u8);
            dst.put_slice(b);
        }
        (format_code::VBIN32, Value::Binary(b)) => {
            dst.put_u32(b.len() as u32);
            dst.put_slice(b);
        }
        (format_code::STR8_UTF8, Value::String(s)) => {
            dst.put_u8(s.len() as u8);
            dst.put_slice(s.as_bytes());
        }
        (format_code::STR32_UTF8, Value::String(s)) => {
            dst.put_u32(s.len() as u32);
            dst.put_slice(s.as_bytes());
        }
        (format_code::SYM8, Value::Symbol(s)) => {
            dst.put_u8(s.len() as u8);
            dst.put_slice(s.as_bytes());
        }
        (format_code::SYM32, Value::Symbol(s)) => {
            dst.put_u32(s.len() as u32);
            dst.put_slice(s.as_bytes());
        }
        (format_code::LIST32, Value::List(items)) => {
            let mut inner = BytesMut::new();
            for item in items {
                encode_value(item, &mut inner)?;
            }
            dst.put_u32((inner.len() + 4) as u32);
            dst.put_u32(items.len() as u32);
            dst.put_slice(&inner);
        }
        (format_code::MAP32, Value::Map(entries)) => {
            let mut inner = BytesMut::new();
            for (k, v) in entries {
                encode_value(k, &mut inner)?;
                encode_value(v, &mut inner)?;
            }
            dst.put_u32((inner.len() + 4) as u32);
            dst.put_u32((entries.len() * 2) as u32);
            dst.put_slice(&inner);
        }
        (format_code::ARRAY32, Value::Array(items)) => {
            let mut full = BytesMut::new();
            encode_array(items, &mut full)?;
            // Strip the outer ARRAY8/ARRAY32 format code and re-emit as ARRAY32 body.
            let mut cur = Cursor::new(&full);
            let outer_code = cur.read_u8()?;
            let (body_slice, count) = match outer_code {
                format_code::ARRAY8 => {
                    let size = cur.read_u8()? as usize;
                    let count = cur.read_u8()? as u32;
                    let rest = cur.read_exact(size - 1)?;
                    (rest, count)
                }
                format_code::ARRAY32 => {
                    let size = cur.read_u32()? as usize;
                    let count = cur.read_u32()?;
                    let rest = cur.read_exact(size - 4)?;
                    (rest, count)
                }
                _ => unreachable!(),
            };
            dst.put_u32((body_slice.len() + 4) as u32);
            dst.put_u32(count);
            dst.put_slice(body_slice);
        }
        _ => return Err(CodecError::HeterogeneousArray),
    }
    Ok(())
}

pub(crate) fn encode_array(items: &[Value], dst: &mut BytesMut) -> Result<(), CodecError> {
    if items.is_empty() {
        // Empty array8 with Null element constructor.
        dst.put_u8(format_code::ARRAY8);
        dst.put_u8(2); // count (1) + constructor (1)
        dst.put_u8(0);
        dst.put_u8(format_code::NULL);
        return Ok(());
    }

    let (ctor, inner_refs): (ArrayConstructor, Vec<&Value>) =
        if let Value::Described(first_desc, _) = &items[0] {
            let mut inners = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    Value::Described(d, inner) if d == first_desc => inners.push(inner.as_ref()),
                    _ => return Err(CodecError::HeterogeneousArray),
                }
            }
            let code = infer_primitive_code(&inners)?;
            (
                ArrayConstructor::Described((**first_desc).clone(), code),
                inners,
            )
        } else {
            let refs: Vec<&Value> = items.iter().collect();
            let code = infer_primitive_code(&refs)?;
            (ArrayConstructor::Primitive(code), refs)
        };

    let elem_code = match &ctor {
        ArrayConstructor::Primitive(c) | ArrayConstructor::Described(_, c) => *c,
    };

    let mut ctor_and_body = BytesMut::new();
    ctor.encode(&mut ctor_and_body);
    for v in &inner_refs {
        encode_array_element_body(elem_code, v, &mut ctor_and_body)?;
    }

    let count = items.len();
    if count <= u8::MAX as usize && ctor_and_body.len() < u8::MAX as usize {
        dst.put_u8(format_code::ARRAY8);
        dst.put_u8((ctor_and_body.len() + 1) as u8);
        dst.put_u8(count as u8);
    } else {
        dst.put_u8(format_code::ARRAY32);
        dst.put_u32((ctor_and_body.len() + 4) as u32);
        dst.put_u32(count as u32);
    }
    dst.put_slice(&ctor_and_body);
    Ok(())
}

pub(crate) fn encode_value(value: &Value, dst: &mut BytesMut) -> Result<(), CodecError> {
    match value {
        Value::Null => dst.put_u8(format_code::NULL),
        Value::Boolean(true) => dst.put_u8(format_code::BOOLEAN_TRUE),
        Value::Boolean(false) => dst.put_u8(format_code::BOOLEAN_FALSE),
        Value::Ubyte(v) => {
            dst.put_u8(format_code::UBYTE);
            dst.put_u8(*v);
        }
        Value::Ushort(v) => {
            dst.put_u8(format_code::USHORT);
            dst.put_u16(*v);
        }
        Value::Uint(v) => encode_uint(*v, dst),
        Value::Ulong(v) => encode_ulong(*v, dst),
        Value::Byte(v) => {
            dst.put_u8(format_code::BYTE);
            dst.put_i8(*v);
        }
        Value::Short(v) => {
            dst.put_u8(format_code::SHORT);
            dst.put_i16(*v);
        }
        Value::Int(v) => encode_int(*v, dst),
        Value::Long(v) => encode_long(*v, dst),
        Value::Float(v) => {
            dst.put_u8(format_code::FLOAT);
            dst.put_f32(*v);
        }
        Value::Double(v) => {
            dst.put_u8(format_code::DOUBLE);
            dst.put_f64(*v);
        }
        Value::Decimal32(b) => {
            dst.put_u8(format_code::DECIMAL32);
            dst.put_slice(b);
        }
        Value::Decimal64(b) => {
            dst.put_u8(format_code::DECIMAL64);
            dst.put_slice(b);
        }
        Value::Decimal128(b) => {
            dst.put_u8(format_code::DECIMAL128);
            dst.put_slice(b);
        }
        Value::Char(c) => {
            dst.put_u8(format_code::CHAR);
            dst.put_u32(*c as u32);
        }
        Value::Timestamp(ts) => {
            dst.put_u8(format_code::TIMESTAMP);
            dst.put_i64(*ts);
        }
        Value::Uuid(u) => {
            dst.put_u8(format_code::UUID);
            dst.put_slice(u);
        }
        Value::Binary(b) => encode_binary(b, dst),
        Value::String(s) => encode_string(s, dst),
        Value::Symbol(s) => encode_symbol(s, dst),
        Value::List(items) => encode_list(items, dst)?,
        Value::Map(entries) => encode_map(entries, dst)?,
        Value::Array(items) => encode_array(items, dst)?,
        Value::Described(desc, inner) => {
            dst.put_u8(format_code::DESCRIBED);
            desc.encode(dst);
            encode_value(inner, dst)?;
        }
    }
    Ok(())
}

pub(crate) fn decode_value(cursor: &mut Cursor<'_>, depth: usize) -> Result<Value, CodecError> {
    if depth >= MAX_DECODE_DEPTH {
        return Err(CodecError::MaxDepthExceeded(MAX_DECODE_DEPTH));
    }
    let code = cursor.read_u8()?;
    decode_with_code(code, cursor, depth)
}

fn decode_descriptor(cursor: &mut Cursor<'_>, depth: usize) -> Result<Descriptor, CodecError> {
    let v = decode_value(cursor, depth + 1)?;
    match v {
        Value::Ulong(c) => Ok(Descriptor::Code(c)),
        Value::Symbol(s) => Ok(Descriptor::Name(s)),
        other => Err(CodecError::UnexpectedType {
            expected: "ulong or symbol descriptor",
            actual: other.type_name().to_string(),
        }),
    }
}

fn decode_with_code(code: u8, cursor: &mut Cursor<'_>, depth: usize) -> Result<Value, CodecError> {
    if depth >= MAX_DECODE_DEPTH {
        return Err(CodecError::MaxDepthExceeded(MAX_DECODE_DEPTH));
    }
    match code {
        format_code::DESCRIBED => {
            let desc = decode_descriptor(cursor, depth)?;
            let inner = decode_value(cursor, depth + 1)?;
            Ok(Value::Described(Box::new(desc), Box::new(inner)))
        }
        format_code::NULL => Ok(Value::Null),
        format_code::BOOLEAN_TRUE => Ok(Value::Boolean(true)),
        format_code::BOOLEAN_FALSE => Ok(Value::Boolean(false)),
        format_code::UINT0 => Ok(Value::Uint(0)),
        format_code::ULONG0 => Ok(Value::Ulong(0)),
        format_code::LIST0 => Ok(Value::List(Vec::new())),

        format_code::UBYTE => Ok(Value::Ubyte(cursor.read_u8()?)),
        format_code::BYTE => Ok(Value::Byte(cursor.read_u8()? as i8)),
        format_code::SMALLUINT => Ok(Value::Uint(u32::from(cursor.read_u8()?))),
        format_code::SMALLULONG => Ok(Value::Ulong(u64::from(cursor.read_u8()?))),
        format_code::SMALLINT => Ok(Value::Int(i32::from(cursor.read_u8()? as i8))),
        format_code::SMALLLONG => Ok(Value::Long(i64::from(cursor.read_u8()? as i8))),
        format_code::BOOLEAN => match cursor.read_u8()? {
            0x00 => Ok(Value::Boolean(false)),
            0x01 => Ok(Value::Boolean(true)),
            other => Err(CodecError::InvalidBoolean(other)),
        },

        format_code::USHORT => Ok(Value::Ushort(cursor.read_u16()?)),
        format_code::SHORT => Ok(Value::Short(cursor.read_u16()? as i16)),

        format_code::UINT => Ok(Value::Uint(cursor.read_u32()?)),
        format_code::INT => Ok(Value::Int(cursor.read_u32()? as i32)),
        format_code::FLOAT => Ok(Value::Float(f32::from_bits(cursor.read_u32()?))),
        format_code::CHAR => {
            let raw = cursor.read_u32()?;
            let c = char::from_u32(raw).ok_or(CodecError::InvalidChar(raw))?;
            Ok(Value::Char(c))
        }
        format_code::DECIMAL32 => {
            let bytes = cursor.read_exact(4)?;
            let mut arr = [0u8; 4];
            arr.copy_from_slice(bytes);
            Ok(Value::Decimal32(arr))
        }

        format_code::ULONG => Ok(Value::Ulong(cursor.read_u64()?)),
        format_code::LONG => Ok(Value::Long(cursor.read_u64()? as i64)),
        format_code::DOUBLE => Ok(Value::Double(f64::from_bits(cursor.read_u64()?))),
        format_code::TIMESTAMP => Ok(Value::Timestamp(cursor.read_u64()? as i64)),
        format_code::DECIMAL64 => {
            let bytes = cursor.read_exact(8)?;
            let mut arr = [0u8; 8];
            arr.copy_from_slice(bytes);
            Ok(Value::Decimal64(arr))
        }

        format_code::DECIMAL128 => {
            let bytes = cursor.read_exact(16)?;
            let mut arr = [0u8; 16];
            arr.copy_from_slice(bytes);
            Ok(Value::Decimal128(arr))
        }
        format_code::UUID => {
            let bytes = cursor.read_exact(16)?;
            let mut arr = [0u8; 16];
            arr.copy_from_slice(bytes);
            Ok(Value::Uuid(arr))
        }

        format_code::VBIN8 => {
            let len = cursor.read_u8()? as usize;
            let bytes = cursor.read_exact(len)?;
            Ok(Value::Binary(Bytes::copy_from_slice(bytes)))
        }
        format_code::VBIN32 => {
            let len = cursor.read_u32()? as usize;
            let bytes = cursor.read_exact(len)?;
            Ok(Value::Binary(Bytes::copy_from_slice(bytes)))
        }
        format_code::STR8_UTF8 => {
            let len = cursor.read_u8()? as usize;
            let bytes = cursor.read_exact(len)?;
            let s = std::str::from_utf8(bytes)?;
            Ok(Value::String(s.to_string()))
        }
        format_code::STR32_UTF8 => {
            let len = cursor.read_u32()? as usize;
            let bytes = cursor.read_exact(len)?;
            let s = std::str::from_utf8(bytes)?;
            Ok(Value::String(s.to_string()))
        }
        format_code::SYM8 => {
            let len = cursor.read_u8()? as usize;
            let bytes = cursor.read_exact(len)?;
            let s = std::str::from_utf8(bytes)?;
            Ok(Value::Symbol(s.to_string()))
        }
        format_code::SYM32 => {
            let len = cursor.read_u32()? as usize;
            let bytes = cursor.read_exact(len)?;
            let s = std::str::from_utf8(bytes)?;
            Ok(Value::Symbol(s.to_string()))
        }

        format_code::LIST8 => decode_list(cursor, false, depth),
        format_code::LIST32 => decode_list(cursor, true, depth),
        format_code::MAP8 => decode_map(cursor, false, depth),
        format_code::MAP32 => decode_map(cursor, true, depth),
        format_code::ARRAY8 => decode_array(cursor, false, depth),
        format_code::ARRAY32 => decode_array(cursor, true, depth),

        other => Err(CodecError::InvalidFormatCode(other)),
    }
}

fn decode_compound_header<'a>(
    cursor: &mut Cursor<'a>,
    wide: bool,
) -> Result<(usize, Cursor<'a>), CodecError> {
    let (size, count_width) = if wide {
        (cursor.read_u32()? as usize, 4usize)
    } else {
        (cursor.read_u8()? as usize, 1usize)
    };
    if size < count_width {
        return Err(CodecError::LengthOverflow {
            declared: count_width,
            remaining: size,
        });
    }
    let mut sub = cursor.sub_cursor(size)?;
    let count = if wide {
        sub.read_u32()? as usize
    } else {
        sub.read_u8()? as usize
    };
    if count > MAX_COLLECTION_ELEMENTS {
        return Err(CodecError::CollectionTooLarge(count));
    }
    Ok((count, sub))
}

fn decode_list(cursor: &mut Cursor<'_>, wide: bool, depth: usize) -> Result<Value, CodecError> {
    let (count, mut sub) = decode_compound_header(cursor, wide)?;
    // Each list element needs at least 1 byte for its format code.
    if count > sub.remaining() {
        return Err(CodecError::LengthOverflow {
            declared: count,
            remaining: sub.remaining(),
        });
    }
    let mut items = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        items.push(decode_value(&mut sub, depth + 1)?);
    }
    if sub.remaining() > 0 {
        return Err(CodecError::TrailingBytes(sub.remaining()));
    }
    Ok(Value::List(items))
}

fn decode_map(cursor: &mut Cursor<'_>, wide: bool, depth: usize) -> Result<Value, CodecError> {
    let (count, mut sub) = decode_compound_header(cursor, wide)?;
    if count % 2 != 0 {
        return Err(CodecError::OddMapCount(count));
    }
    if count > sub.remaining() {
        return Err(CodecError::LengthOverflow {
            declared: count,
            remaining: sub.remaining(),
        });
    }
    let pair_count = count / 2;
    let mut entries = Vec::with_capacity(pair_count.min(1024));
    for _ in 0..pair_count {
        let k = decode_value(&mut sub, depth + 1)?;
        let v = decode_value(&mut sub, depth + 1)?;
        entries.push((k, v));
    }
    if sub.remaining() > 0 {
        return Err(CodecError::TrailingBytes(sub.remaining()));
    }
    Ok(Value::Map(entries))
}

fn decode_array(cursor: &mut Cursor<'_>, wide: bool, depth: usize) -> Result<Value, CodecError> {
    let (count, mut sub) = decode_compound_header(cursor, wide)?;
    let ctor_code = sub.read_u8()?;
    let (desc, elem_code) = if ctor_code == format_code::DESCRIBED {
        let d = decode_descriptor(&mut sub, depth)?;
        let ec = sub.read_u8()?;
        (Some(d), ec)
    } else {
        (None, ctor_code)
    };

    let mut items = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        let val = decode_with_code(elem_code, &mut sub, depth + 1)?;
        if let Some(ref d) = desc {
            items.push(Value::Described(Box::new(d.clone()), Box::new(val)));
        } else {
            items.push(val);
        }
    }
    if sub.remaining() > 0 {
        return Err(CodecError::TrailingBytes(sub.remaining()));
    }
    Ok(Value::Array(items))
}

/// Extract a list of symbols from a `multiple = true` AMQP field, accepting
/// `Null`, a single `Symbol`, or an `Array` of `Symbol`s (per AMQP 1.0 spec).
pub(crate) fn value_to_symbol_vec(
    v: &Value,
    field: &'static str,
) -> Result<Vec<String>, CodecError> {
    match v {
        Value::Null => Ok(Vec::new()),
        Value::Symbol(s) => Ok(vec![s.clone()]),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                match item {
                    Value::Symbol(s) => out.push(s.clone()),
                    other => {
                        return Err(CodecError::UnexpectedType {
                            expected: field,
                            actual: other.type_name().to_string(),
                        })
                    }
                }
            }
            Ok(out)
        }
        other => Err(CodecError::UnexpectedType {
            expected: field,
            actual: other.type_name().to_string(),
        }),
    }
}

/// Encode a `multiple = true` symbol field: empty -> Null, non-empty -> Symbol Array.
pub(crate) fn symbol_vec_to_value(symbols: &[String]) -> Value {
    if symbols.is_empty() {
        Value::Null
    } else {
        Value::Array(symbols.iter().cloned().map(Value::Symbol).collect())
    }
}

/// Helper to trim trailing `Value::Null` fields from an AMQP described list so
/// wire frames stay compact (per AMQP 1.0 Part 1 Section 1.4).
pub(crate) fn trim_trailing_nulls(fields: &mut Vec<Value>) {
    while matches!(fields.last(), Some(Value::Null)) {
        fields.pop();
    }
}
