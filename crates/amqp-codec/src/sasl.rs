use bytes::{Bytes, BytesMut};

use crate::error::CodecError;
use crate::types::{
    symbol_vec_to_value, trim_trailing_nulls, value_to_symbol_vec, Descriptor, Value,
};

pub mod descriptor {
    pub const SASL_MECHANISMS_CODE: u64 = 0x0000_0000_0000_0040;
    pub const SASL_MECHANISMS_NAME: &str = "amqp:sasl-mechanisms:list";

    pub const SASL_INIT_CODE: u64 = 0x0000_0000_0000_0041;
    pub const SASL_INIT_NAME: &str = "amqp:sasl-init:list";

    pub const SASL_CHALLENGE_CODE: u64 = 0x0000_0000_0000_0042;
    pub const SASL_CHALLENGE_NAME: &str = "amqp:sasl-challenge:list";

    pub const SASL_RESPONSE_CODE: u64 = 0x0000_0000_0000_0043;
    pub const SASL_RESPONSE_NAME: &str = "amqp:sasl-response:list";

    pub const SASL_OUTCOME_CODE: u64 = 0x0000_0000_0000_0044;
    pub const SASL_OUTCOME_NAME: &str = "amqp:sasl-outcome:list";
}

/// SASL outcome status codes (AMQP 1.0 Part 5, Section 5.3.3.6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SaslCode {
    Ok = 0,
    Auth = 1,
    Sys = 2,
    SysPerm = 3,
    SysTemp = 4,
}

impl TryFrom<u8> for SaslCode {
    type Error = CodecError;

    fn try_from(v: u8) -> Result<Self, Self::Error> {
        match v {
            0 => Ok(Self::Ok),
            1 => Ok(Self::Auth),
            2 => Ok(Self::Sys),
            3 => Ok(Self::SysPerm),
            4 => Ok(Self::SysTemp),
            other => Err(CodecError::InvalidSaslCode(other)),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslMechanisms {
    pub sasl_server_mechanisms: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslInit {
    pub mechanism: String,
    pub initial_response: Option<Bytes>,
    pub hostname: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslChallenge {
    pub challenge: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslResponse {
    pub response: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaslOutcome {
    pub code: SaslCode,
    pub additional_data: Option<Bytes>,
}

/// AMQP 1.0 SASL security layer frame body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SaslFrame {
    Mechanisms(SaslMechanisms),
    Init(SaslInit),
    Challenge(SaslChallenge),
    Response(SaslResponse),
    Outcome(SaslOutcome),
}

impl SaslFrame {
    pub fn name(&self) -> &'static str {
        match self {
            SaslFrame::Mechanisms(_) => "SASL-MECHANISMS",
            SaslFrame::Init(_) => "SASL-INIT",
            SaslFrame::Challenge(_) => "SASL-CHALLENGE",
            SaslFrame::Response(_) => "SASL-RESPONSE",
            SaslFrame::Outcome(_) => "SASL-OUTCOME",
        }
    }

    pub fn to_value(&self) -> Value {
        match self {
            SaslFrame::Mechanisms(m) => {
                let fields = vec![symbol_vec_to_value(&m.sasl_server_mechanisms)];
                Value::Described(
                    Box::new(Descriptor::Code(descriptor::SASL_MECHANISMS_CODE)),
                    Box::new(Value::List(fields)),
                )
            }
            SaslFrame::Init(init) => {
                let mut fields = vec![
                    Value::Symbol(init.mechanism.clone()),
                    init.initial_response
                        .clone()
                        .map_or(Value::Null, Value::Binary),
                    init.hostname.clone().map_or(Value::Null, Value::String),
                ];
                trim_trailing_nulls(&mut fields);
                Value::Described(
                    Box::new(Descriptor::Code(descriptor::SASL_INIT_CODE)),
                    Box::new(Value::List(fields)),
                )
            }
            SaslFrame::Challenge(c) => Value::Described(
                Box::new(Descriptor::Code(descriptor::SASL_CHALLENGE_CODE)),
                Box::new(Value::List(vec![Value::Binary(c.challenge.clone())])),
            ),
            SaslFrame::Response(r) => Value::Described(
                Box::new(Descriptor::Code(descriptor::SASL_RESPONSE_CODE)),
                Box::new(Value::List(vec![Value::Binary(r.response.clone())])),
            ),
            SaslFrame::Outcome(o) => {
                let mut fields = vec![
                    Value::Ubyte(o.code as u8),
                    o.additional_data.clone().map_or(Value::Null, Value::Binary),
                ];
                trim_trailing_nulls(&mut fields);
                Value::Described(
                    Box::new(Descriptor::Code(descriptor::SASL_OUTCOME_CODE)),
                    Box::new(Value::List(fields)),
                )
            }
        }
    }

    pub fn encode(&self, dst: &mut BytesMut) -> Result<(), CodecError> {
        self.to_value().encode(dst)
    }

    pub fn from_value(value: &Value) -> Result<Self, CodecError> {
        let (desc, inner) = match value {
            Value::Described(d, i) => (d.as_ref(), i.as_ref()),
            other => {
                return Err(CodecError::UnexpectedType {
                    expected: "described SASL frame",
                    actual: other.type_name().to_string(),
                })
            }
        };
        let fields = match inner {
            Value::List(f) => f,
            other => {
                return Err(CodecError::UnexpectedType {
                    expected: "SASL frame field list",
                    actual: other.type_name().to_string(),
                })
            }
        };

        if desc.matches(
            descriptor::SASL_MECHANISMS_CODE,
            descriptor::SASL_MECHANISMS_NAME,
        ) {
            let v = fields.first().ok_or(CodecError::MissingField {
                container: "SaslMechanisms",
                field: "sasl-server-mechanisms",
            })?;
            let mechs = value_to_symbol_vec(v, "sasl-server-mechanisms")?;
            if mechs.is_empty() {
                return Err(CodecError::MissingField {
                    container: "SaslMechanisms",
                    field: "sasl-server-mechanisms",
                });
            }
            Ok(SaslFrame::Mechanisms(SaslMechanisms {
                sasl_server_mechanisms: mechs,
            }))
        } else if desc.matches(descriptor::SASL_INIT_CODE, descriptor::SASL_INIT_NAME) {
            let mechanism = match fields.first() {
                Some(Value::Symbol(s)) => s.clone(),
                Some(Value::Null) | None => {
                    return Err(CodecError::MissingField {
                        container: "SaslInit",
                        field: "mechanism",
                    })
                }
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "symbol",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            let initial_response = match fields.get(1) {
                None | Some(Value::Null) => None,
                Some(Value::Binary(b)) => Some(b.clone()),
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "binary",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            let hostname = match fields.get(2) {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s.clone()),
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "string",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            Ok(SaslFrame::Init(SaslInit {
                mechanism,
                initial_response,
                hostname,
            }))
        } else if desc.matches(
            descriptor::SASL_CHALLENGE_CODE,
            descriptor::SASL_CHALLENGE_NAME,
        ) {
            let challenge = match fields.first() {
                Some(Value::Binary(b)) => b.clone(),
                Some(Value::Null) | None => {
                    return Err(CodecError::MissingField {
                        container: "SaslChallenge",
                        field: "challenge",
                    })
                }
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "binary",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            Ok(SaslFrame::Challenge(SaslChallenge { challenge }))
        } else if desc.matches(
            descriptor::SASL_RESPONSE_CODE,
            descriptor::SASL_RESPONSE_NAME,
        ) {
            let response = match fields.first() {
                Some(Value::Binary(b)) => b.clone(),
                Some(Value::Null) | None => {
                    return Err(CodecError::MissingField {
                        container: "SaslResponse",
                        field: "response",
                    })
                }
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "binary",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            Ok(SaslFrame::Response(SaslResponse { response }))
        } else if desc.matches(descriptor::SASL_OUTCOME_CODE, descriptor::SASL_OUTCOME_NAME) {
            let code = match fields.first() {
                Some(Value::Ubyte(c)) => SaslCode::try_from(*c)?,
                Some(Value::Null) | None => {
                    return Err(CodecError::MissingField {
                        container: "SaslOutcome",
                        field: "code",
                    })
                }
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "ubyte",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            let additional_data = match fields.get(1) {
                None | Some(Value::Null) => None,
                Some(Value::Binary(b)) => Some(b.clone()),
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "binary",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            Ok(SaslFrame::Outcome(SaslOutcome {
                code,
                additional_data,
            }))
        } else {
            Err(CodecError::UnknownDescriptor(format!("{desc:?}")))
        }
    }
}

/// Parse SASL PLAIN initial-response (`[authzid]\0authcid\0passwd`).
pub fn parse_sasl_plain(initial_response: &[u8]) -> Option<(String, String)> {
    let mut parts = initial_response.splitn(3, |&b| b == 0);
    let _authzid = parts.next()?;
    let user = std::str::from_utf8(parts.next()?).ok()?;
    let pass = std::str::from_utf8(parts.next()?).ok()?;
    Some((user.to_string(), pass.to_string()))
}

/// Encode SASL PLAIN initial-response (`\0user\0pass`).
pub fn encode_sasl_plain(user: &str, password: &str) -> Bytes {
    let mut buf = Vec::with_capacity(2 + user.len() + password.len());
    buf.push(0);
    buf.extend_from_slice(user.as_bytes());
    buf.push(0);
    buf.extend_from_slice(password.as_bytes());
    Bytes::from(buf)
}
