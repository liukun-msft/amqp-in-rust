use bytes::{Bytes, BytesMut};

use crate::error::CodecError;
use crate::types::{
    symbol_vec_to_value, trim_trailing_nulls, value_to_symbol_vec, Descriptor, Value,
};

pub mod descriptor {
    pub const OPEN_CODE: u64 = 0x0000_0000_0000_0010;
    pub const OPEN_NAME: &str = "amqp:open:list";

    pub const BEGIN_CODE: u64 = 0x0000_0000_0000_0011;
    pub const BEGIN_NAME: &str = "amqp:begin:list";

    pub const ATTACH_CODE: u64 = 0x0000_0000_0000_0012;
    pub const ATTACH_NAME: &str = "amqp:attach:list";

    pub const FLOW_CODE: u64 = 0x0000_0000_0000_0013;
    pub const FLOW_NAME: &str = "amqp:flow:list";

    pub const TRANSFER_CODE: u64 = 0x0000_0000_0000_0014;
    pub const TRANSFER_NAME: &str = "amqp:transfer:list";

    pub const DISPOSITION_CODE: u64 = 0x0000_0000_0000_0015;
    pub const DISPOSITION_NAME: &str = "amqp:disposition:list";

    pub const DETACH_CODE: u64 = 0x0000_0000_0000_0016;
    pub const DETACH_NAME: &str = "amqp:detach:list";

    pub const END_CODE: u64 = 0x0000_0000_0000_0017;
    pub const END_NAME: &str = "amqp:end:list";

    pub const CLOSE_CODE: u64 = 0x0000_0000_0000_0018;
    pub const CLOSE_NAME: &str = "amqp:close:list";

    pub const ERROR_CODE: u64 = 0x0000_0000_0000_001d;
    pub const ERROR_NAME: &str = "amqp:error:list";

    pub const RECEIVED_CODE: u64 = 0x0000_0000_0000_0023;
    pub const RECEIVED_NAME: &str = "amqp:received:list";

    pub const ACCEPTED_CODE: u64 = 0x0000_0000_0000_0024;
    pub const ACCEPTED_NAME: &str = "amqp:accepted:list";

    pub const REJECTED_CODE: u64 = 0x0000_0000_0000_0025;
    pub const REJECTED_NAME: &str = "amqp:rejected:list";

    pub const RELEASED_CODE: u64 = 0x0000_0000_0000_0026;
    pub const RELEASED_NAME: &str = "amqp:released:list";

    pub const MODIFIED_CODE: u64 = 0x0000_0000_0000_0027;
    pub const MODIFIED_NAME: &str = "amqp:modified:list";

    pub const SOURCE_CODE: u64 = 0x0000_0000_0000_0028;
    pub const SOURCE_NAME: &str = "amqp:source:list";

    pub const TARGET_CODE: u64 = 0x0000_0000_0000_0029;
    pub const TARGET_NAME: &str = "amqp:target:list";

    pub const COORDINATOR_CODE: u64 = 0x0000_0000_0000_0030;
    pub const COORDINATOR_NAME: &str = "amqp:coordinator:list";

    pub const DECLARE_CODE: u64 = 0x0000_0000_0000_0031;
    pub const DECLARE_NAME: &str = "amqp:declare:list";

    pub const DISCHARGE_CODE: u64 = 0x0000_0000_0000_0032;
    pub const DISCHARGE_NAME: &str = "amqp:discharge:list";

    pub const DECLARED_CODE: u64 = 0x0000_0000_0000_0033;
    pub const DECLARED_NAME: &str = "amqp:declared:list";

    pub const TRANSACTIONAL_STATE_CODE: u64 = 0x0000_0000_0000_0034;
    pub const TRANSACTIONAL_STATE_NAME: &str = "amqp:transactional-state:list";
}

/// Link endpoint role (AMQP 1.0 Part 2, Section 2.8.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Role {
    Sender,
    Receiver,
}

impl Role {
    pub const fn to_bool(self) -> bool {
        match self {
            Role::Sender => false,
            Role::Receiver => true,
        }
    }

    pub const fn from_bool(b: bool) -> Self {
        if b {
            Role::Receiver
        } else {
            Role::Sender
        }
    }

    pub const fn opposite(self) -> Self {
        match self {
            Role::Sender => Role::Receiver,
            Role::Receiver => Role::Sender,
        }
    }
}

/// Sender settlement policy (AMQP 1.0 Part 2, Section 2.8.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum SenderSettleMode {
    Unsettled = 0,
    Settled = 1,
    Mixed = 2,
}

impl TryFrom<u8> for SenderSettleMode {
    type Error = CodecError;
    fn try_from(v: u8) -> Result<Self, Self::Error> {
        match v {
            0 => Ok(Self::Unsettled),
            1 => Ok(Self::Settled),
            2 => Ok(Self::Mixed),
            other => Err(CodecError::InvalidSettleMode(other)),
        }
    }
}

/// Receiver settlement policy (AMQP 1.0 Part 2, Section 2.8.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ReceiverSettleMode {
    First = 0,
    Second = 1,
}

impl TryFrom<u8> for ReceiverSettleMode {
    type Error = CodecError;
    fn try_from(v: u8) -> Result<Self, Self::Error> {
        match v {
            0 => Ok(Self::First),
            1 => Ok(Self::Second),
            other => Err(CodecError::InvalidSettleMode(other)),
        }
    }
}

/// AMQP 1.0 error condition (`amqp:error:list`, 0x1d).
#[derive(Debug, Clone, PartialEq)]
pub struct AmqpError {
    pub condition: String,
    pub description: Option<String>,
    pub info: Vec<(String, Value)>,
}

impl AmqpError {
    pub fn new(condition: impl Into<String>, description: impl Into<String>) -> Self {
        Self {
            condition: condition.into(),
            description: Some(description.into()),
            info: Vec::new(),
        }
    }

    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            Value::Symbol(self.condition.clone()),
            opt_string_to_val(&self.description),
            sym_map_to_val(&self.info),
        ];
        trim_trailing_nulls(&mut fields);
        Value::Described(
            Box::new(Descriptor::Code(descriptor::ERROR_CODE)),
            Box::new(Value::List(fields)),
        )
    }

    pub fn from_value(value: &Value) -> Result<Self, CodecError> {
        let fields = expect_described_list(
            value,
            descriptor::ERROR_CODE,
            descriptor::ERROR_NAME,
            "AmqpError",
        )?;
        Ok(Self {
            condition: req_symbol(fields, 0, "AmqpError", "condition")?,
            description: opt_string(fields, 1)?,
            info: opt_sym_map(fields, 2)?,
        })
    }
}

/// Delivery state / outcome (AMQP 1.0 Part 3 Section 3.4 & Part 4 Section 4.5).
#[derive(Debug, Clone, PartialEq)]
pub enum DeliveryState {
    Received {
        section_number: u32,
        section_offset: u64,
    },
    Accepted,
    Rejected {
        error: Option<AmqpError>,
    },
    Released,
    Modified {
        delivery_failed: Option<bool>,
        undeliverable_here: Option<bool>,
        message_annotations: Vec<(Value, Value)>,
    },
    Declared {
        txn_id: Bytes,
    },
    Transactional {
        txn_id: Bytes,
        outcome: Option<Box<DeliveryState>>,
    },
}

impl DeliveryState {
    pub fn name(&self) -> &'static str {
        match self {
            DeliveryState::Received { .. } => "Received",
            DeliveryState::Accepted => "Accepted",
            DeliveryState::Rejected { .. } => "Rejected",
            DeliveryState::Released => "Released",
            DeliveryState::Modified { .. } => "Modified",
            DeliveryState::Declared { .. } => "Declared",
            DeliveryState::Transactional { .. } => "Transactional",
        }
    }

    pub fn to_value(&self) -> Value {
        match self {
            DeliveryState::Received {
                section_number,
                section_offset,
            } => Value::Described(
                Box::new(Descriptor::Code(descriptor::RECEIVED_CODE)),
                Box::new(Value::List(vec![
                    Value::Uint(*section_number),
                    Value::Ulong(*section_offset),
                ])),
            ),
            DeliveryState::Accepted => Value::Described(
                Box::new(Descriptor::Code(descriptor::ACCEPTED_CODE)),
                Box::new(Value::List(Vec::new())),
            ),
            DeliveryState::Rejected { error } => {
                let mut fields = vec![error.as_ref().map_or(Value::Null, AmqpError::to_value)];
                trim_trailing_nulls(&mut fields);
                Value::Described(
                    Box::new(Descriptor::Code(descriptor::REJECTED_CODE)),
                    Box::new(Value::List(fields)),
                )
            }
            DeliveryState::Released => Value::Described(
                Box::new(Descriptor::Code(descriptor::RELEASED_CODE)),
                Box::new(Value::List(Vec::new())),
            ),
            DeliveryState::Modified {
                delivery_failed,
                undeliverable_here,
                message_annotations,
            } => {
                let mut fields = vec![
                    opt_bool_to_val(*delivery_failed),
                    opt_bool_to_val(*undeliverable_here),
                    if message_annotations.is_empty() {
                        Value::Null
                    } else {
                        Value::Map(message_annotations.clone())
                    },
                ];
                trim_trailing_nulls(&mut fields);
                Value::Described(
                    Box::new(Descriptor::Code(descriptor::MODIFIED_CODE)),
                    Box::new(Value::List(fields)),
                )
            }
            DeliveryState::Declared { txn_id } => Value::Described(
                Box::new(Descriptor::Code(descriptor::DECLARED_CODE)),
                Box::new(Value::List(vec![Value::Binary(txn_id.clone())])),
            ),
            DeliveryState::Transactional { txn_id, outcome } => {
                let mut fields = vec![
                    Value::Binary(txn_id.clone()),
                    outcome.as_ref().map_or(Value::Null, |o| o.to_value()),
                ];
                trim_trailing_nulls(&mut fields);
                Value::Described(
                    Box::new(Descriptor::Code(descriptor::TRANSACTIONAL_STATE_CODE)),
                    Box::new(Value::List(fields)),
                )
            }
        }
    }

    pub fn from_value(value: &Value) -> Result<Self, CodecError> {
        let (desc, fields) = unpack_described_list(value, "DeliveryState")?;
        if desc.matches(descriptor::RECEIVED_CODE, descriptor::RECEIVED_NAME) {
            Ok(DeliveryState::Received {
                section_number: req_uint(fields, 0, "Received", "section-number")?,
                section_offset: req_ulong(fields, 1, "Received", "section-offset")?,
            })
        } else if desc.matches(descriptor::ACCEPTED_CODE, descriptor::ACCEPTED_NAME) {
            Ok(DeliveryState::Accepted)
        } else if desc.matches(descriptor::REJECTED_CODE, descriptor::REJECTED_NAME) {
            let error = match fields.first() {
                None | Some(Value::Null) => None,
                Some(v) => Some(AmqpError::from_value(v)?),
            };
            Ok(DeliveryState::Rejected { error })
        } else if desc.matches(descriptor::RELEASED_CODE, descriptor::RELEASED_NAME) {
            Ok(DeliveryState::Released)
        } else if desc.matches(descriptor::MODIFIED_CODE, descriptor::MODIFIED_NAME) {
            let message_annotations = match fields.get(2) {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Map(m)) => m.clone(),
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "map",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            Ok(DeliveryState::Modified {
                delivery_failed: opt_bool(fields, 0)?,
                undeliverable_here: opt_bool(fields, 1)?,
                message_annotations,
            })
        } else if desc.matches(descriptor::DECLARED_CODE, descriptor::DECLARED_NAME) {
            let txn_id = match fields.first() {
                Some(Value::Binary(b)) => b.clone(),
                Some(Value::Null) | None => {
                    return Err(CodecError::MissingField {
                        container: "Declared",
                        field: "txn-id",
                    })
                }
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "binary",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            Ok(DeliveryState::Declared { txn_id })
        } else if desc.matches(
            descriptor::TRANSACTIONAL_STATE_CODE,
            descriptor::TRANSACTIONAL_STATE_NAME,
        ) {
            let txn_id = match fields.first() {
                Some(Value::Binary(b)) => b.clone(),
                Some(Value::Null) | None => {
                    return Err(CodecError::MissingField {
                        container: "TransactionalState",
                        field: "txn-id",
                    })
                }
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "binary",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            let outcome = match fields.get(1) {
                None | Some(Value::Null) => None,
                Some(v) => Some(Box::new(DeliveryState::from_value(v)?)),
            };
            Ok(DeliveryState::Transactional { txn_id, outcome })
        } else {
            Err(CodecError::UnknownDescriptor(format!("{desc:?}")))
        }
    }
}

/// Source terminus (`amqp:source:list`, 0x28).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Source {
    pub address: Option<String>,
    pub durable: Option<u32>,
    pub expiry_policy: Option<String>,
    pub timeout: Option<u32>,
    pub dynamic: Option<bool>,
    pub dynamic_node_properties: Vec<(String, Value)>,
    pub distribution_mode: Option<String>,
    pub filter: Vec<(String, Value)>,
    pub default_outcome: Option<DeliveryState>,
    pub outcomes: Vec<String>,
    pub capabilities: Vec<String>,
}

impl Source {
    pub fn with_address(address: impl Into<String>) -> Self {
        Self {
            address: Some(address.into()),
            ..Default::default()
        }
    }

    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            opt_string_to_val(&self.address),
            opt_uint_to_val(self.durable),
            opt_symbol_to_val(&self.expiry_policy),
            opt_uint_to_val(self.timeout),
            opt_bool_to_val(self.dynamic),
            sym_map_to_val(&self.dynamic_node_properties),
            opt_symbol_to_val(&self.distribution_mode),
            sym_map_to_val(&self.filter),
            self.default_outcome
                .as_ref()
                .map_or(Value::Null, DeliveryState::to_value),
            symbol_vec_to_value(&self.outcomes),
            symbol_vec_to_value(&self.capabilities),
        ];
        trim_trailing_nulls(&mut fields);
        Value::Described(
            Box::new(Descriptor::Code(descriptor::SOURCE_CODE)),
            Box::new(Value::List(fields)),
        )
    }

    pub fn from_value(value: &Value) -> Result<Self, CodecError> {
        let fields = expect_described_list(
            value,
            descriptor::SOURCE_CODE,
            descriptor::SOURCE_NAME,
            "Source",
        )?;
        let default_outcome = match fields.get(8) {
            None | Some(Value::Null) => None,
            Some(v) => Some(DeliveryState::from_value(v)?),
        };
        Ok(Self {
            address: opt_string(fields, 0)?,
            durable: opt_uint(fields, 1)?,
            expiry_policy: opt_symbol(fields, 2)?,
            timeout: opt_uint(fields, 3)?,
            dynamic: opt_bool(fields, 4)?,
            dynamic_node_properties: opt_sym_map(fields, 5)?,
            distribution_mode: opt_symbol(fields, 6)?,
            filter: opt_sym_map(fields, 7)?,
            default_outcome,
            outcomes: opt_sym_vec(fields, 9, "outcomes")?,
            capabilities: opt_sym_vec(fields, 10, "capabilities")?,
        })
    }
}

/// Target terminus (`amqp:target:list`, 0x29).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Target {
    pub address: Option<String>,
    pub durable: Option<u32>,
    pub expiry_policy: Option<String>,
    pub timeout: Option<u32>,
    pub dynamic: Option<bool>,
    pub dynamic_node_properties: Vec<(String, Value)>,
    pub capabilities: Vec<String>,
}

impl Target {
    pub fn with_address(address: impl Into<String>) -> Self {
        Self {
            address: Some(address.into()),
            ..Default::default()
        }
    }

    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            opt_string_to_val(&self.address),
            opt_uint_to_val(self.durable),
            opt_symbol_to_val(&self.expiry_policy),
            opt_uint_to_val(self.timeout),
            opt_bool_to_val(self.dynamic),
            sym_map_to_val(&self.dynamic_node_properties),
            symbol_vec_to_value(&self.capabilities),
        ];
        trim_trailing_nulls(&mut fields);
        Value::Described(
            Box::new(Descriptor::Code(descriptor::TARGET_CODE)),
            Box::new(Value::List(fields)),
        )
    }

    pub fn from_value(value: &Value) -> Result<Self, CodecError> {
        let fields = expect_described_list(
            value,
            descriptor::TARGET_CODE,
            descriptor::TARGET_NAME,
            "Target",
        )?;
        Ok(Self {
            address: opt_string(fields, 0)?,
            durable: opt_uint(fields, 1)?,
            expiry_policy: opt_symbol(fields, 2)?,
            timeout: opt_uint(fields, 3)?,
            dynamic: opt_bool(fields, 4)?,
            dynamic_node_properties: opt_sym_map(fields, 5)?,
            capabilities: opt_sym_vec(fields, 6, "capabilities")?,
        })
    }
}

/// Transaction coordinator target (`amqp:coordinator:list`, 0x30).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Coordinator {
    pub capabilities: Vec<String>,
}

impl Coordinator {
    pub fn to_value(&self) -> Value {
        let mut fields = vec![symbol_vec_to_value(&self.capabilities)];
        trim_trailing_nulls(&mut fields);
        Value::Described(
            Box::new(Descriptor::Code(descriptor::COORDINATOR_CODE)),
            Box::new(Value::List(fields)),
        )
    }

    pub fn from_value(value: &Value) -> Result<Self, CodecError> {
        let fields = expect_described_list(
            value,
            descriptor::COORDINATOR_CODE,
            descriptor::COORDINATOR_NAME,
            "Coordinator",
        )?;
        Ok(Self {
            capabilities: opt_sym_vec(fields, 0, "capabilities")?,
        })
    }
}

/// AMQP 1.0 Part 4 transaction `Declare` command (`amqp:declare:list`, 0x31).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Declare {
    pub global_id: Option<Bytes>,
}

impl Declare {
    pub fn to_value(&self) -> Value {
        let mut fields = vec![self.global_id.clone().map_or(Value::Null, Value::Binary)];
        trim_trailing_nulls(&mut fields);
        Value::Described(
            Box::new(Descriptor::Code(descriptor::DECLARE_CODE)),
            Box::new(Value::List(fields)),
        )
    }

    pub fn from_value(value: &Value) -> Result<Self, CodecError> {
        let fields = expect_described_list(
            value,
            descriptor::DECLARE_CODE,
            descriptor::DECLARE_NAME,
            "Declare",
        )?;
        Ok(Self {
            global_id: opt_binary(fields, 0)?,
        })
    }
}

/// AMQP 1.0 Part 4 transaction `Discharge` command (`amqp:discharge:list`, 0x32).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Discharge {
    pub txn_id: Bytes,
    pub fail: Option<bool>,
}

impl Discharge {
    pub fn to_value(&self) -> Value {
        let mut fields = vec![
            Value::Binary(self.txn_id.clone()),
            opt_bool_to_val(self.fail),
        ];
        trim_trailing_nulls(&mut fields);
        Value::Described(
            Box::new(Descriptor::Code(descriptor::DISCHARGE_CODE)),
            Box::new(Value::List(fields)),
        )
    }

    pub fn from_value(value: &Value) -> Result<Self, CodecError> {
        let fields = expect_described_list(
            value,
            descriptor::DISCHARGE_CODE,
            descriptor::DISCHARGE_NAME,
            "Discharge",
        )?;
        let txn_id = match fields.first() {
            Some(Value::Binary(b)) => b.clone(),
            Some(Value::Null) | None => {
                return Err(CodecError::MissingField {
                    container: "Discharge",
                    field: "txn-id",
                })
            }
            Some(other) => {
                return Err(CodecError::UnexpectedType {
                    expected: "binary",
                    actual: other.type_name().to_string(),
                })
            }
        };
        Ok(Self {
            txn_id,
            fail: opt_bool(fields, 1)?,
        })
    }
}

/// Decoded command sent on an AMQP 1.0 transaction coordinator link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxnCommand {
    Declare(Declare),
    Discharge(Discharge),
}

impl TxnCommand {
    pub fn from_value(value: &Value) -> Result<Self, CodecError> {
        let (desc, _) = unpack_described_list(value, "TxnCommand")?;
        if desc.matches(descriptor::DECLARE_CODE, descriptor::DECLARE_NAME) {
            Ok(TxnCommand::Declare(Declare::from_value(value)?))
        } else if desc.matches(descriptor::DISCHARGE_CODE, descriptor::DISCHARGE_NAME) {
            Ok(TxnCommand::Discharge(Discharge::from_value(value)?))
        } else {
            Err(CodecError::UnknownDescriptor(format!("{desc:?}")))
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Open {
    pub container_id: String,
    pub hostname: Option<String>,
    pub max_frame_size: Option<u32>,
    pub channel_max: Option<u16>,
    pub idle_time_out: Option<u32>,
    pub outgoing_locales: Vec<String>,
    pub incoming_locales: Vec<String>,
    pub offered_capabilities: Vec<String>,
    pub desired_capabilities: Vec<String>,
    pub properties: Vec<(String, Value)>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Begin {
    pub remote_channel: Option<u16>,
    pub next_outgoing_id: u32,
    pub incoming_window: u32,
    pub outgoing_window: u32,
    pub handle_max: Option<u32>,
    pub offered_capabilities: Vec<String>,
    pub desired_capabilities: Vec<String>,
    pub properties: Vec<(String, Value)>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Attach {
    pub name: String,
    pub handle: u32,
    pub role: Role,
    pub snd_settle_mode: Option<SenderSettleMode>,
    pub rcv_settle_mode: Option<ReceiverSettleMode>,
    pub source: Option<Source>,
    pub target: Option<Target>,
    pub coordinator: Option<Coordinator>,
    pub unsettled: Vec<(Bytes, DeliveryState)>,
    pub incomplete_unsettled: Option<bool>,
    pub initial_delivery_count: Option<u32>,
    pub max_message_size: Option<u64>,
    pub offered_capabilities: Vec<String>,
    pub desired_capabilities: Vec<String>,
    pub properties: Vec<(String, Value)>,
}

impl Attach {
    pub fn new(name: impl Into<String>, handle: u32, role: Role) -> Self {
        Self {
            name: name.into(),
            handle,
            role,
            snd_settle_mode: None,
            rcv_settle_mode: None,
            source: None,
            target: None,
            coordinator: None,
            unsettled: Vec::new(),
            incomplete_unsettled: None,
            initial_delivery_count: if role == Role::Sender { Some(0) } else { None },
            max_message_size: None,
            offered_capabilities: Vec::new(),
            desired_capabilities: Vec::new(),
            properties: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Flow {
    pub next_incoming_id: Option<u32>,
    pub incoming_window: u32,
    pub next_outgoing_id: u32,
    pub outgoing_window: u32,
    pub handle: Option<u32>,
    pub delivery_count: Option<u32>,
    pub link_credit: Option<u32>,
    pub available: Option<u32>,
    pub drain: Option<bool>,
    pub echo: Option<bool>,
    pub properties: Vec<(String, Value)>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Transfer {
    pub handle: u32,
    pub delivery_id: Option<u32>,
    pub delivery_tag: Option<Bytes>,
    pub message_format: Option<u32>,
    pub settled: Option<bool>,
    pub more: Option<bool>,
    pub rcv_settle_mode: Option<ReceiverSettleMode>,
    pub state: Option<DeliveryState>,
    pub resume: Option<bool>,
    pub aborted: Option<bool>,
    pub batchable: Option<bool>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Disposition {
    pub role: Role,
    pub first: u32,
    pub last: Option<u32>,
    pub settled: Option<bool>,
    pub state: Option<DeliveryState>,
    pub batchable: Option<bool>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Detach {
    pub handle: u32,
    pub closed: Option<bool>,
    pub error: Option<AmqpError>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct End {
    pub error: Option<AmqpError>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Close {
    pub error: Option<AmqpError>,
}

/// All 9 OASIS AMQP 1.0 transport performatives.
#[derive(Debug, Clone, PartialEq)]
pub enum Performative {
    Open(Box<Open>),
    Begin(Begin),
    Attach(Box<Attach>),
    Flow(Flow),
    Transfer(Transfer),
    Disposition(Disposition),
    Detach(Detach),
    End(End),
    Close(Close),
}

impl Performative {
    pub fn name(&self) -> &'static str {
        match self {
            Performative::Open(_) => "OPEN",
            Performative::Begin(_) => "BEGIN",
            Performative::Attach(_) => "ATTACH",
            Performative::Flow(_) => "FLOW",
            Performative::Transfer(_) => "TRANSFER",
            Performative::Disposition(_) => "DISPOSITION",
            Performative::Detach(_) => "DETACH",
            Performative::End(_) => "END",
            Performative::Close(_) => "CLOSE",
        }
    }

    pub fn to_value(&self) -> Value {
        match self {
            Performative::Open(o) => {
                let mut fields = vec![
                    Value::String(o.container_id.clone()),
                    opt_string_to_val(&o.hostname),
                    opt_uint_to_val(o.max_frame_size),
                    opt_ushort_to_val(o.channel_max),
                    opt_uint_to_val(o.idle_time_out),
                    symbol_vec_to_value(&o.outgoing_locales),
                    symbol_vec_to_value(&o.incoming_locales),
                    symbol_vec_to_value(&o.offered_capabilities),
                    symbol_vec_to_value(&o.desired_capabilities),
                    sym_map_to_val(&o.properties),
                ];
                trim_trailing_nulls(&mut fields);
                described_list(descriptor::OPEN_CODE, fields)
            }
            Performative::Begin(b) => {
                let mut fields = vec![
                    opt_ushort_to_val(b.remote_channel),
                    Value::Uint(b.next_outgoing_id),
                    Value::Uint(b.incoming_window),
                    Value::Uint(b.outgoing_window),
                    opt_uint_to_val(b.handle_max),
                    symbol_vec_to_value(&b.offered_capabilities),
                    symbol_vec_to_value(&b.desired_capabilities),
                    sym_map_to_val(&b.properties),
                ];
                trim_trailing_nulls(&mut fields);
                described_list(descriptor::BEGIN_CODE, fields)
            }
            Performative::Attach(a) => {
                let unsettled = if a.unsettled.is_empty() {
                    Value::Null
                } else {
                    Value::Map(
                        a.unsettled
                            .iter()
                            .map(|(k, v)| (Value::Binary(k.clone()), v.to_value()))
                            .collect(),
                    )
                };
                let target_field = if let Some(ref coord) = a.coordinator {
                    coord.to_value()
                } else {
                    a.target.as_ref().map_or(Value::Null, Target::to_value)
                };
                let mut fields = vec![
                    Value::String(a.name.clone()),
                    Value::Uint(a.handle),
                    Value::Boolean(a.role.to_bool()),
                    a.snd_settle_mode
                        .map_or(Value::Null, |m| Value::Ubyte(m as u8)),
                    a.rcv_settle_mode
                        .map_or(Value::Null, |m| Value::Ubyte(m as u8)),
                    a.source.as_ref().map_or(Value::Null, Source::to_value),
                    target_field,
                    unsettled,
                    opt_bool_to_val(a.incomplete_unsettled),
                    opt_uint_to_val(a.initial_delivery_count),
                    opt_ulong_to_val(a.max_message_size),
                    symbol_vec_to_value(&a.offered_capabilities),
                    symbol_vec_to_value(&a.desired_capabilities),
                    sym_map_to_val(&a.properties),
                ];
                trim_trailing_nulls(&mut fields);
                described_list(descriptor::ATTACH_CODE, fields)
            }
            Performative::Flow(f) => {
                let mut fields = vec![
                    opt_uint_to_val(f.next_incoming_id),
                    Value::Uint(f.incoming_window),
                    Value::Uint(f.next_outgoing_id),
                    Value::Uint(f.outgoing_window),
                    opt_uint_to_val(f.handle),
                    opt_uint_to_val(f.delivery_count),
                    opt_uint_to_val(f.link_credit),
                    opt_uint_to_val(f.available),
                    opt_bool_to_val(f.drain),
                    opt_bool_to_val(f.echo),
                    sym_map_to_val(&f.properties),
                ];
                trim_trailing_nulls(&mut fields);
                described_list(descriptor::FLOW_CODE, fields)
            }
            Performative::Transfer(t) => {
                let mut fields = vec![
                    Value::Uint(t.handle),
                    opt_uint_to_val(t.delivery_id),
                    t.delivery_tag.clone().map_or(Value::Null, Value::Binary),
                    opt_uint_to_val(t.message_format),
                    opt_bool_to_val(t.settled),
                    opt_bool_to_val(t.more),
                    t.rcv_settle_mode
                        .map_or(Value::Null, |m| Value::Ubyte(m as u8)),
                    t.state
                        .as_ref()
                        .map_or(Value::Null, DeliveryState::to_value),
                    opt_bool_to_val(t.resume),
                    opt_bool_to_val(t.aborted),
                    opt_bool_to_val(t.batchable),
                ];
                trim_trailing_nulls(&mut fields);
                described_list(descriptor::TRANSFER_CODE, fields)
            }
            Performative::Disposition(d) => {
                let mut fields = vec![
                    Value::Boolean(d.role.to_bool()),
                    Value::Uint(d.first),
                    opt_uint_to_val(d.last),
                    opt_bool_to_val(d.settled),
                    d.state
                        .as_ref()
                        .map_or(Value::Null, DeliveryState::to_value),
                    opt_bool_to_val(d.batchable),
                ];
                trim_trailing_nulls(&mut fields);
                described_list(descriptor::DISPOSITION_CODE, fields)
            }
            Performative::Detach(d) => {
                let mut fields = vec![
                    Value::Uint(d.handle),
                    opt_bool_to_val(d.closed),
                    d.error.as_ref().map_or(Value::Null, AmqpError::to_value),
                ];
                trim_trailing_nulls(&mut fields);
                described_list(descriptor::DETACH_CODE, fields)
            }
            Performative::End(e) => {
                let mut fields = vec![e.error.as_ref().map_or(Value::Null, AmqpError::to_value)];
                trim_trailing_nulls(&mut fields);
                described_list(descriptor::END_CODE, fields)
            }
            Performative::Close(c) => {
                let mut fields = vec![c.error.as_ref().map_or(Value::Null, AmqpError::to_value)];
                trim_trailing_nulls(&mut fields);
                described_list(descriptor::CLOSE_CODE, fields)
            }
        }
    }

    pub fn encode(&self, dst: &mut BytesMut) -> Result<(), CodecError> {
        self.to_value().encode(dst)
    }

    pub fn from_value(value: &Value) -> Result<Self, CodecError> {
        let (desc, fields) = unpack_described_list(value, "Performative")?;
        if desc.matches(descriptor::OPEN_CODE, descriptor::OPEN_NAME) {
            Ok(Performative::Open(Box::new(Open {
                container_id: req_string(fields, 0, "Open", "container-id")?,
                hostname: opt_string(fields, 1)?,
                max_frame_size: opt_uint(fields, 2)?,
                channel_max: opt_ushort(fields, 3)?,
                idle_time_out: opt_uint(fields, 4)?,
                outgoing_locales: opt_sym_vec(fields, 5, "outgoing-locales")?,
                incoming_locales: opt_sym_vec(fields, 6, "incoming-locales")?,
                offered_capabilities: opt_sym_vec(fields, 7, "offered-capabilities")?,
                desired_capabilities: opt_sym_vec(fields, 8, "desired-capabilities")?,
                properties: opt_sym_map(fields, 9)?,
            })))
        } else if desc.matches(descriptor::BEGIN_CODE, descriptor::BEGIN_NAME) {
            Ok(Performative::Begin(Begin {
                remote_channel: opt_ushort(fields, 0)?,
                next_outgoing_id: req_uint(fields, 1, "Begin", "next-outgoing-id")?,
                incoming_window: req_uint(fields, 2, "Begin", "incoming-window")?,
                outgoing_window: req_uint(fields, 3, "Begin", "outgoing-window")?,
                handle_max: opt_uint(fields, 4)?,
                offered_capabilities: opt_sym_vec(fields, 5, "offered-capabilities")?,
                desired_capabilities: opt_sym_vec(fields, 6, "desired-capabilities")?,
                properties: opt_sym_map(fields, 7)?,
            }))
        } else if desc.matches(descriptor::ATTACH_CODE, descriptor::ATTACH_NAME) {
            let snd_settle_mode = match opt_ubyte(fields, 3)? {
                Some(b) => Some(SenderSettleMode::try_from(b)?),
                None => None,
            };
            let rcv_settle_mode = match opt_ubyte(fields, 4)? {
                Some(b) => Some(ReceiverSettleMode::try_from(b)?),
                None => None,
            };
            let source = match fields.get(5) {
                None | Some(Value::Null) => None,
                Some(v) => Some(Source::from_value(v)?),
            };
            let (target, coordinator) = match fields.get(6) {
                None | Some(Value::Null) => (None, None),
                Some(v) => {
                    let (d, _) = unpack_described_list(v, "Target or Coordinator")?;
                    if d.matches(descriptor::COORDINATOR_CODE, descriptor::COORDINATOR_NAME) {
                        (None, Some(Coordinator::from_value(v)?))
                    } else {
                        (Some(Target::from_value(v)?), None)
                    }
                }
            };
            let unsettled = match fields.get(7) {
                None | Some(Value::Null) => Vec::new(),
                Some(Value::Map(entries)) => {
                    let mut out = Vec::with_capacity(entries.len());
                    for (k, v) in entries {
                        let key = match k {
                            Value::Binary(b) => b.clone(),
                            other => {
                                return Err(CodecError::UnexpectedType {
                                    expected: "binary delivery-tag",
                                    actual: other.type_name().to_string(),
                                })
                            }
                        };
                        let state = DeliveryState::from_value(v)?;
                        out.push((key, state));
                    }
                    out
                }
                Some(other) => {
                    return Err(CodecError::UnexpectedType {
                        expected: "map",
                        actual: other.type_name().to_string(),
                    })
                }
            };
            Ok(Performative::Attach(Box::new(Attach {
                name: req_string(fields, 0, "Attach", "name")?,
                handle: req_uint(fields, 1, "Attach", "handle")?,
                role: Role::from_bool(req_bool(fields, 2, "Attach", "role")?),
                snd_settle_mode,
                rcv_settle_mode,
                source,
                target,
                coordinator,
                unsettled,
                incomplete_unsettled: opt_bool(fields, 8)?,
                initial_delivery_count: opt_uint(fields, 9)?,
                max_message_size: opt_ulong(fields, 10)?,
                offered_capabilities: opt_sym_vec(fields, 11, "offered-capabilities")?,
                desired_capabilities: opt_sym_vec(fields, 12, "desired-capabilities")?,
                properties: opt_sym_map(fields, 13)?,
            })))
        } else if desc.matches(descriptor::FLOW_CODE, descriptor::FLOW_NAME) {
            Ok(Performative::Flow(Flow {
                next_incoming_id: opt_uint(fields, 0)?,
                incoming_window: req_uint(fields, 1, "Flow", "incoming-window")?,
                next_outgoing_id: req_uint(fields, 2, "Flow", "next-outgoing-id")?,
                outgoing_window: req_uint(fields, 3, "Flow", "outgoing-window")?,
                handle: opt_uint(fields, 4)?,
                delivery_count: opt_uint(fields, 5)?,
                link_credit: opt_uint(fields, 6)?,
                available: opt_uint(fields, 7)?,
                drain: opt_bool(fields, 8)?,
                echo: opt_bool(fields, 9)?,
                properties: opt_sym_map(fields, 10)?,
            }))
        } else if desc.matches(descriptor::TRANSFER_CODE, descriptor::TRANSFER_NAME) {
            let rcv_settle_mode = match opt_ubyte(fields, 6)? {
                Some(b) => Some(ReceiverSettleMode::try_from(b)?),
                None => None,
            };
            let state = match fields.get(7) {
                None | Some(Value::Null) => None,
                Some(v) => Some(DeliveryState::from_value(v)?),
            };
            Ok(Performative::Transfer(Transfer {
                handle: req_uint(fields, 0, "Transfer", "handle")?,
                delivery_id: opt_uint(fields, 1)?,
                delivery_tag: opt_binary(fields, 2)?,
                message_format: opt_uint(fields, 3)?,
                settled: opt_bool(fields, 4)?,
                more: opt_bool(fields, 5)?,
                rcv_settle_mode,
                state,
                resume: opt_bool(fields, 8)?,
                aborted: opt_bool(fields, 9)?,
                batchable: opt_bool(fields, 10)?,
            }))
        } else if desc.matches(descriptor::DISPOSITION_CODE, descriptor::DISPOSITION_NAME) {
            let state = match fields.get(4) {
                None | Some(Value::Null) => None,
                Some(v) => Some(DeliveryState::from_value(v)?),
            };
            Ok(Performative::Disposition(Disposition {
                role: Role::from_bool(req_bool(fields, 0, "Disposition", "role")?),
                first: req_uint(fields, 1, "Disposition", "first")?,
                last: opt_uint(fields, 2)?,
                settled: opt_bool(fields, 3)?,
                state,
                batchable: opt_bool(fields, 5)?,
            }))
        } else if desc.matches(descriptor::DETACH_CODE, descriptor::DETACH_NAME) {
            let error = match fields.get(2) {
                None | Some(Value::Null) => None,
                Some(v) => Some(AmqpError::from_value(v)?),
            };
            Ok(Performative::Detach(Detach {
                handle: req_uint(fields, 0, "Detach", "handle")?,
                closed: opt_bool(fields, 1)?,
                error,
            }))
        } else if desc.matches(descriptor::END_CODE, descriptor::END_NAME) {
            let error = match fields.first() {
                None | Some(Value::Null) => None,
                Some(v) => Some(AmqpError::from_value(v)?),
            };
            Ok(Performative::End(End { error }))
        } else if desc.matches(descriptor::CLOSE_CODE, descriptor::CLOSE_NAME) {
            let error = match fields.first() {
                None | Some(Value::Null) => None,
                Some(v) => Some(AmqpError::from_value(v)?),
            };
            Ok(Performative::Close(Close { error }))
        } else {
            Err(CodecError::UnknownDescriptor(format!("{desc:?}")))
        }
    }
}

fn described_list(code: u64, fields: Vec<Value>) -> Value {
    Value::Described(
        Box::new(Descriptor::Code(code)),
        Box::new(Value::List(fields)),
    )
}

fn unpack_described_list<'a>(
    value: &'a Value,
    expected: &'static str,
) -> Result<(&'a Descriptor, &'a [Value]), CodecError> {
    let (desc, inner) = match value {
        Value::Described(d, i) => (d.as_ref(), i.as_ref()),
        other => {
            return Err(CodecError::UnexpectedType {
                expected,
                actual: other.type_name().to_string(),
            })
        }
    };
    let fields = match inner {
        Value::List(f) => f.as_slice(),
        other => {
            return Err(CodecError::UnexpectedType {
                expected: "list",
                actual: other.type_name().to_string(),
            })
        }
    };
    Ok((desc, fields))
}

fn expect_described_list<'a>(
    value: &'a Value,
    code: u64,
    name: &str,
    expected: &'static str,
) -> Result<&'a [Value], CodecError> {
    let (desc, fields) = unpack_described_list(value, expected)?;
    if !desc.matches(code, name) {
        return Err(CodecError::UnknownDescriptor(format!("{desc:?}")));
    }
    Ok(fields)
}

fn req_string(
    fields: &[Value],
    idx: usize,
    container: &'static str,
    field: &'static str,
) -> Result<String, CodecError> {
    match fields.get(idx) {
        Some(Value::String(s)) => Ok(s.clone()),
        Some(Value::Null) | None => Err(CodecError::MissingField { container, field }),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "string",
            actual: other.type_name().to_string(),
        }),
    }
}

fn req_symbol(
    fields: &[Value],
    idx: usize,
    container: &'static str,
    field: &'static str,
) -> Result<String, CodecError> {
    match fields.get(idx) {
        Some(Value::Symbol(s)) => Ok(s.clone()),
        Some(Value::Null) | None => Err(CodecError::MissingField { container, field }),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "symbol",
            actual: other.type_name().to_string(),
        }),
    }
}

fn req_uint(
    fields: &[Value],
    idx: usize,
    container: &'static str,
    field: &'static str,
) -> Result<u32, CodecError> {
    match fields.get(idx) {
        Some(Value::Uint(v)) => Ok(*v),
        Some(Value::Null) | None => Err(CodecError::MissingField { container, field }),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "uint",
            actual: other.type_name().to_string(),
        }),
    }
}

fn req_ulong(
    fields: &[Value],
    idx: usize,
    container: &'static str,
    field: &'static str,
) -> Result<u64, CodecError> {
    match fields.get(idx) {
        Some(Value::Ulong(v)) => Ok(*v),
        Some(Value::Null) | None => Err(CodecError::MissingField { container, field }),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "ulong",
            actual: other.type_name().to_string(),
        }),
    }
}

fn req_bool(
    fields: &[Value],
    idx: usize,
    container: &'static str,
    field: &'static str,
) -> Result<bool, CodecError> {
    match fields.get(idx) {
        Some(Value::Boolean(b)) => Ok(*b),
        Some(Value::Null) | None => Err(CodecError::MissingField { container, field }),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "boolean",
            actual: other.type_name().to_string(),
        }),
    }
}

pub(crate) fn opt_string(fields: &[Value], idx: usize) -> Result<Option<String>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s.clone())),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "string",
            actual: other.type_name().to_string(),
        }),
    }
}

pub(crate) fn opt_symbol(fields: &[Value], idx: usize) -> Result<Option<String>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Symbol(s)) => Ok(Some(s.clone())),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "symbol",
            actual: other.type_name().to_string(),
        }),
    }
}

pub(crate) fn opt_binary(fields: &[Value], idx: usize) -> Result<Option<Bytes>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Binary(b)) => Ok(Some(b.clone())),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "binary",
            actual: other.type_name().to_string(),
        }),
    }
}

pub(crate) fn opt_bool(fields: &[Value], idx: usize) -> Result<Option<bool>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Boolean(b)) => Ok(Some(*b)),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "boolean",
            actual: other.type_name().to_string(),
        }),
    }
}

pub(crate) fn opt_ubyte(fields: &[Value], idx: usize) -> Result<Option<u8>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Ubyte(v)) => Ok(Some(*v)),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "ubyte",
            actual: other.type_name().to_string(),
        }),
    }
}

pub(crate) fn opt_ushort(fields: &[Value], idx: usize) -> Result<Option<u16>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Ushort(v)) => Ok(Some(*v)),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "ushort",
            actual: other.type_name().to_string(),
        }),
    }
}

pub(crate) fn opt_uint(fields: &[Value], idx: usize) -> Result<Option<u32>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Uint(v)) => Ok(Some(*v)),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "uint",
            actual: other.type_name().to_string(),
        }),
    }
}

pub(crate) fn opt_ulong(fields: &[Value], idx: usize) -> Result<Option<u64>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Ulong(v)) => Ok(Some(*v)),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "ulong",
            actual: other.type_name().to_string(),
        }),
    }
}

pub(crate) fn opt_timestamp(fields: &[Value], idx: usize) -> Result<Option<i64>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Timestamp(v)) => Ok(Some(*v)),
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "timestamp",
            actual: other.type_name().to_string(),
        }),
    }
}

fn opt_sym_vec(
    fields: &[Value],
    idx: usize,
    field: &'static str,
) -> Result<Vec<String>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(v) => value_to_symbol_vec(v, field),
    }
}

fn opt_sym_map(fields: &[Value], idx: usize) -> Result<Vec<(String, Value)>, CodecError> {
    match fields.get(idx) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Map(entries)) => {
            let mut out = Vec::with_capacity(entries.len());
            for (k, v) in entries {
                match k {
                    Value::Symbol(s) | Value::String(s) => out.push((s.clone(), v.clone())),
                    other => {
                        return Err(CodecError::UnexpectedType {
                            expected: "symbol map key",
                            actual: other.type_name().to_string(),
                        })
                    }
                }
            }
            Ok(out)
        }
        Some(other) => Err(CodecError::UnexpectedType {
            expected: "map",
            actual: other.type_name().to_string(),
        }),
    }
}

pub(crate) fn opt_string_to_val(v: &Option<String>) -> Value {
    v.as_ref().map_or(Value::Null, |s| Value::String(s.clone()))
}

pub(crate) fn opt_symbol_to_val(v: &Option<String>) -> Value {
    v.as_ref().map_or(Value::Null, |s| Value::Symbol(s.clone()))
}

pub(crate) fn opt_bool_to_val(v: Option<bool>) -> Value {
    v.map_or(Value::Null, Value::Boolean)
}

pub(crate) fn opt_ubyte_to_val(v: Option<u8>) -> Value {
    v.map_or(Value::Null, Value::Ubyte)
}

pub(crate) fn opt_ushort_to_val(v: Option<u16>) -> Value {
    v.map_or(Value::Null, Value::Ushort)
}

pub(crate) fn opt_uint_to_val(v: Option<u32>) -> Value {
    v.map_or(Value::Null, Value::Uint)
}

pub(crate) fn opt_ulong_to_val(v: Option<u64>) -> Value {
    v.map_or(Value::Null, Value::Ulong)
}

pub(crate) fn opt_timestamp_to_val(v: Option<i64>) -> Value {
    v.map_or(Value::Null, Value::Timestamp)
}

fn sym_map_to_val(entries: &[(String, Value)]) -> Value {
    if entries.is_empty() {
        Value::Null
    } else {
        Value::Map(
            entries
                .iter()
                .map(|(k, v)| (Value::Symbol(k.clone()), v.clone()))
                .collect(),
        )
    }
}
