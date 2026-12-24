use bytes::{Bytes, BytesMut};

use crate::error::CodecError;
use crate::performative::{
    opt_binary, opt_bool, opt_bool_to_val, opt_string, opt_string_to_val, opt_symbol,
    opt_symbol_to_val, opt_timestamp, opt_timestamp_to_val, opt_ubyte, opt_ubyte_to_val, opt_uint,
    opt_uint_to_val,
};
use crate::types::{trim_trailing_nulls, Descriptor, Value};

pub mod descriptor {
    pub const HEADER_CODE: u64 = 0x0000_0000_0000_0070;
    pub const HEADER_NAME: &str = "amqp:header:list";

    pub const DELIVERY_ANNOTATIONS_CODE: u64 = 0x0000_0000_0000_0071;
    pub const DELIVERY_ANNOTATIONS_NAME: &str = "amqp:delivery-annotations:map";

    pub const MESSAGE_ANNOTATIONS_CODE: u64 = 0x0000_0000_0000_0072;
    pub const MESSAGE_ANNOTATIONS_NAME: &str = "amqp:message-annotations:map";

    pub const PROPERTIES_CODE: u64 = 0x0000_0000_0000_0073;
    pub const PROPERTIES_NAME: &str = "amqp:properties:list";

    pub const APPLICATION_PROPERTIES_CODE: u64 = 0x0000_0000_0000_0074;
    pub const APPLICATION_PROPERTIES_NAME: &str = "amqp:application-properties:map";

    pub const DATA_CODE: u64 = 0x0000_0000_0000_0075;
    pub const DATA_NAME: &str = "amqp:data:binary";

    pub const AMQP_SEQUENCE_CODE: u64 = 0x0000_0000_0000_0076;
    pub const AMQP_SEQUENCE_NAME: &str = "amqp:amqp-sequence:list";

    pub const AMQP_VALUE_CODE: u64 = 0x0000_0000_0000_0077;
    pub const AMQP_VALUE_NAME: &str = "amqp:amqp-value:*";

    pub const FOOTER_CODE: u64 = 0x0000_0000_0000_0078;
    pub const FOOTER_NAME: &str = "amqp:footer:map";
}

/// AMQP 1.0 Message Header section (`amqp:header:list`, 0x70).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MessageHeader {
    pub durable: Option<bool>,
    pub priority: Option<u8>,
    pub ttl: Option<u32>,
    pub first_acquirer: Option<bool>,
    pub delivery_count: Option<u32>,
}

impl MessageHeader {
    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            opt_bool_to_val(self.durable),
            opt_ubyte_to_val(self.priority),
            opt_uint_to_val(self.ttl),
            opt_bool_to_val(self.first_acquirer),
            opt_uint_to_val(self.delivery_count),
        ];
        trim_trailing_nulls(&mut fields);
        Value::Described(
            Box::new(Descriptor::Code(descriptor::HEADER_CODE)),
            Box::new(Value::List(fields)),
        )
    }

    pub fn from_list(fields: &[Value]) -> Result<Self, CodecError> {
        Ok(Self {
            durable: opt_bool(fields, 0)?,
            priority: opt_ubyte(fields, 1)?,
            ttl: opt_uint(fields, 2)?,
            first_acquirer: opt_bool(fields, 3)?,
            delivery_count: opt_uint(fields, 4)?,
        })
    }
}

/// AMQP 1.0 Message Properties section (`amqp:properties:list`, 0x73).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MessageProperties {
    pub message_id: Option<Value>,
    pub user_id: Option<Bytes>,
    pub to: Option<String>,
    pub subject: Option<String>,
    pub reply_to: Option<String>,
    pub correlation_id: Option<Value>,
    pub content_type: Option<String>,
    pub content_encoding: Option<String>,
    pub absolute_expiry_time: Option<i64>,
    pub creation_time: Option<i64>,
    pub group_id: Option<String>,
    pub group_sequence: Option<u32>,
    pub reply_to_group_id: Option<String>,
}

impl MessageProperties {
    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            self.message_id.clone().unwrap_or(Value::Null),
            self.user_id.clone().map_or(Value::Null, Value::Binary),
            opt_string_to_val(&self.to),
            opt_string_to_val(&self.subject),
            opt_string_to_val(&self.reply_to),
            self.correlation_id.clone().unwrap_or(Value::Null),
            opt_symbol_to_val(&self.content_type),
            opt_symbol_to_val(&self.content_encoding),
            opt_timestamp_to_val(self.absolute_expiry_time),
            opt_timestamp_to_val(self.creation_time),
            opt_string_to_val(&self.group_id),
            opt_uint_to_val(self.group_sequence),
            opt_string_to_val(&self.reply_to_group_id),
        ];
        trim_trailing_nulls(&mut fields);
        Value::Described(
            Box::new(Descriptor::Code(descriptor::PROPERTIES_CODE)),
            Box::new(Value::List(fields)),
        )
    }

    pub fn from_list(fields: &[Value]) -> Result<Self, CodecError> {
        let opt_any = |idx: usize| -> Option<Value> {
            match fields.get(idx) {
                None | Some(Value::Null) => None,
                Some(v) => Some(v.clone()),
            }
        };
        Ok(Self {
            message_id: opt_any(0),
            user_id: opt_binary(fields, 1)?,
            to: opt_string(fields, 2)?,
            subject: opt_string(fields, 3)?,
            reply_to: opt_string(fields, 4)?,
            correlation_id: opt_any(5),
            content_type: opt_symbol(fields, 6)?,
            content_encoding: opt_symbol(fields, 7)?,
            absolute_expiry_time: opt_timestamp(fields, 8)?,
            creation_time: opt_timestamp(fields, 9)?,
            group_id: opt_string(fields, 10)?,
            group_sequence: opt_uint(fields, 11)?,
            reply_to_group_id: opt_string(fields, 12)?,
        })
    }
}

/// Application-data body of an AMQP 1.0 message.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum MessageBody {
    /// One or more `Data` (`0x75`) binary sections.
    Data(Vec<Bytes>),
    /// One or more `AmqpSequence` (`0x76`) list sections.
    AmqpSequence(Vec<Vec<Value>>),
    /// A single `AmqpValue` (`0x77`) section.
    AmqpValue(Value),
    /// Empty body (no application-data section present).
    #[default]
    Empty,
}

/// Full AMQP 1.0 bare + annotated message covering all 9 standard sections.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Message {
    pub header: Option<MessageHeader>,
    pub delivery_annotations: Vec<(Value, Value)>,
    pub message_annotations: Vec<(Value, Value)>,
    pub properties: Option<MessageProperties>,
    pub application_properties: Vec<(String, Value)>,
    pub body: MessageBody,
    pub footer: Vec<(Value, Value)>,
}

impl Message {
    pub fn from_text(text: impl Into<String>) -> Self {
        Self {
            body: MessageBody::AmqpValue(Value::String(text.into())),
            ..Default::default()
        }
    }

    pub fn from_bytes(data: impl Into<Bytes>) -> Self {
        Self {
            body: MessageBody::Data(vec![data.into()]),
            ..Default::default()
        }
    }

    /// Extract a human-readable UTF-8 preview of the body payload when possible.
    pub fn body_as_utf8(&self) -> Option<String> {
        match &self.body {
            MessageBody::AmqpValue(Value::String(s)) => Some(s.clone()),
            MessageBody::AmqpValue(Value::Binary(b)) => {
                std::str::from_utf8(b).ok().map(str::to_string)
            }
            MessageBody::Data(chunks) => {
                if chunks.len() == 1 {
                    std::str::from_utf8(&chunks[0]).ok().map(str::to_string)
                } else {
                    let mut combined = Vec::new();
                    for c in chunks {
                        combined.extend_from_slice(c);
                    }
                    String::from_utf8(combined).ok()
                }
            }
            _ => None,
        }
    }

    /// Encode all present message sections into `dst`.
    pub fn encode(&self, dst: &mut BytesMut) -> Result<(), CodecError> {
        if let Some(ref h) = self.header {
            h.to_value().encode(dst)?;
        }
        if !self.delivery_annotations.is_empty() {
            Value::Described(
                Box::new(Descriptor::Code(descriptor::DELIVERY_ANNOTATIONS_CODE)),
                Box::new(Value::Map(self.delivery_annotations.clone())),
            )
            .encode(dst)?;
        }
        if !self.message_annotations.is_empty() {
            Value::Described(
                Box::new(Descriptor::Code(descriptor::MESSAGE_ANNOTATIONS_CODE)),
                Box::new(Value::Map(self.message_annotations.clone())),
            )
            .encode(dst)?;
        }
        if let Some(ref p) = self.properties {
            p.to_value().encode(dst)?;
        }
        if !self.application_properties.is_empty() {
            let map_entries = self
                .application_properties
                .iter()
                .map(|(k, v)| (Value::String(k.clone()), v.clone()))
                .collect();
            Value::Described(
                Box::new(Descriptor::Code(descriptor::APPLICATION_PROPERTIES_CODE)),
                Box::new(Value::Map(map_entries)),
            )
            .encode(dst)?;
        }
        match &self.body {
            MessageBody::Data(chunks) => {
                for chunk in chunks {
                    Value::Described(
                        Box::new(Descriptor::Code(descriptor::DATA_CODE)),
                        Box::new(Value::Binary(chunk.clone())),
                    )
                    .encode(dst)?;
                }
            }
            MessageBody::AmqpSequence(seqs) => {
                for seq in seqs {
                    Value::Described(
                        Box::new(Descriptor::Code(descriptor::AMQP_SEQUENCE_CODE)),
                        Box::new(Value::List(seq.clone())),
                    )
                    .encode(dst)?;
                }
            }
            MessageBody::AmqpValue(v) => {
                Value::Described(
                    Box::new(Descriptor::Code(descriptor::AMQP_VALUE_CODE)),
                    Box::new(v.clone()),
                )
                .encode(dst)?;
            }
            MessageBody::Empty => {}
        }
        if !self.footer.is_empty() {
            Value::Described(
                Box::new(Descriptor::Code(descriptor::FOOTER_CODE)),
                Box::new(Value::Map(self.footer.clone())),
            )
            .encode(dst)?;
        }
        Ok(())
    }

    pub fn to_bytes(&self) -> Result<Bytes, CodecError> {
        let mut buf = BytesMut::new();
        self.encode(&mut buf)?;
        Ok(buf.freeze())
    }

    /// Decode a complete AMQP 1.0 message payload into its sections.
    pub fn decode(mut src: &[u8]) -> Result<Self, CodecError> {
        let mut msg = Message::default();
        while !src.is_empty() {
            let (val, consumed) = Value::decode(src)?;
            src = &src[consumed..];

            let (desc, inner) = match val {
                Value::Described(d, i) => (*d, *i),
                other => {
                    return Err(CodecError::UnexpectedType {
                        expected: "described message section",
                        actual: other.type_name().to_string(),
                    })
                }
            };

            if desc.matches(descriptor::HEADER_CODE, descriptor::HEADER_NAME) {
                match inner {
                    Value::List(fields) => msg.header = Some(MessageHeader::from_list(&fields)?),
                    other => {
                        return Err(CodecError::UnexpectedType {
                            expected: "header list",
                            actual: other.type_name().to_string(),
                        })
                    }
                }
            } else if desc.matches(
                descriptor::DELIVERY_ANNOTATIONS_CODE,
                descriptor::DELIVERY_ANNOTATIONS_NAME,
            ) {
                msg.delivery_annotations = expect_map(inner, "delivery-annotations")?;
            } else if desc.matches(
                descriptor::MESSAGE_ANNOTATIONS_CODE,
                descriptor::MESSAGE_ANNOTATIONS_NAME,
            ) {
                msg.message_annotations = expect_map(inner, "message-annotations")?;
            } else if desc.matches(descriptor::PROPERTIES_CODE, descriptor::PROPERTIES_NAME) {
                match inner {
                    Value::List(fields) => {
                        msg.properties = Some(MessageProperties::from_list(&fields)?);
                    }
                    other => {
                        return Err(CodecError::UnexpectedType {
                            expected: "properties list",
                            actual: other.type_name().to_string(),
                        })
                    }
                }
            } else if desc.matches(
                descriptor::APPLICATION_PROPERTIES_CODE,
                descriptor::APPLICATION_PROPERTIES_NAME,
            ) {
                let entries = expect_map(inner, "application-properties")?;
                let mut props = Vec::with_capacity(entries.len());
                for (k, v) in entries {
                    match k {
                        Value::String(s) => props.push((s, v)),
                        other => {
                            return Err(CodecError::UnexpectedType {
                                expected: "string application-property key",
                                actual: other.type_name().to_string(),
                            })
                        }
                    }
                }
                msg.application_properties = props;
            } else if desc.matches(descriptor::DATA_CODE, descriptor::DATA_NAME) {
                let data = match inner {
                    Value::Binary(b) => b,
                    other => {
                        return Err(CodecError::UnexpectedType {
                            expected: "data binary",
                            actual: other.type_name().to_string(),
                        })
                    }
                };
                match &mut msg.body {
                    MessageBody::Empty => msg.body = MessageBody::Data(vec![data]),
                    MessageBody::Data(chunks) => chunks.push(data),
                    _ => {
                        return Err(CodecError::UnexpectedType {
                            expected: "consistent body section type",
                            actual: "data".to_string(),
                        })
                    }
                }
            } else if desc.matches(
                descriptor::AMQP_SEQUENCE_CODE,
                descriptor::AMQP_SEQUENCE_NAME,
            ) {
                let seq = match inner {
                    Value::List(items) => items,
                    other => {
                        return Err(CodecError::UnexpectedType {
                            expected: "amqp-sequence list",
                            actual: other.type_name().to_string(),
                        })
                    }
                };
                match &mut msg.body {
                    MessageBody::Empty => msg.body = MessageBody::AmqpSequence(vec![seq]),
                    MessageBody::AmqpSequence(seqs) => seqs.push(seq),
                    _ => {
                        return Err(CodecError::UnexpectedType {
                            expected: "consistent body section type",
                            actual: "amqp-sequence".to_string(),
                        })
                    }
                }
            } else if desc.matches(descriptor::AMQP_VALUE_CODE, descriptor::AMQP_VALUE_NAME) {
                msg.body = MessageBody::AmqpValue(inner);
            } else if desc.matches(descriptor::FOOTER_CODE, descriptor::FOOTER_NAME) {
                msg.footer = expect_map(inner, "footer")?;
            } else {
                return Err(CodecError::UnknownDescriptor(format!("{desc:?}")));
            }
        }
        Ok(msg)
    }
}

fn expect_map(value: Value, expected: &'static str) -> Result<Vec<(Value, Value)>, CodecError> {
    match value {
        Value::Map(m) => Ok(m),
        Value::Null => Ok(Vec::new()),
        other => Err(CodecError::UnexpectedType {
            expected,
            actual: other.type_name().to_string(),
        }),
    }
}
