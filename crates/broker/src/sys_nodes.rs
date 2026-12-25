use amqp_codec::{Message, MessageBody, MessageProperties, Value};
use bytes::Bytes;

use crate::router::BrokerSnapshot;

/// Virtual address for Claims-Based Security (`$cbs`), used by Azure Service Bus / Event Hubs SDKs.
pub const CBS_ADDRESS: &str = "$cbs";

/// Virtual address for OASIS AMQP Management (`$management`).
pub const MANAGEMENT_ADDRESS: &str = "$management";

pub fn is_system_node(address: &str) -> bool {
    address == CBS_ADDRESS || address == MANAGEMENT_ADDRESS
}

/// Handle a request published to `$cbs` or `$management` and return `(reply_to, response_payload)`.
pub fn handle_system_request(
    address: &str,
    payload: &[u8],
    snapshot: &BrokerSnapshot,
) -> Option<(String, Bytes)> {
    let req = Message::decode(payload).ok()?;
    let reply_to = req.properties.as_ref()?.reply_to.clone()?;
    if reply_to.is_empty() {
        return None;
    }
    let correlation_id = req
        .properties
        .as_ref()
        .and_then(|p| p.message_id.clone().or_else(|| p.correlation_id.clone()));

    let resp = match address {
        CBS_ADDRESS => handle_cbs(&req, correlation_id),
        MANAGEMENT_ADDRESS => handle_management(&req, correlation_id, snapshot),
        _ => return None,
    };

    resp.to_bytes().ok().map(|b| (reply_to, b))
}

fn get_app_prop_str<'a>(msg: &'a Message, key: &str) -> Option<&'a str> {
    msg.application_properties.iter().find_map(|(k, v)| {
        if k.eq_ignore_ascii_case(key) {
            match v {
                Value::String(s) | Value::Symbol(s) => Some(s.as_str()),
                _ => None,
            }
        } else {
            None
        }
    })
}

fn handle_cbs(req: &Message, correlation_id: Option<Value>) -> Message {
    let operation = get_app_prop_str(req, "operation").unwrap_or("put-token");
    let (status_code, status_desc) = match operation {
        "put-token" | "delete-token" => (200i32, "OK"),
        _ => (400i32, "Unsupported CBS operation"),
    };

    Message {
        properties: Some(MessageProperties {
            correlation_id,
            ..Default::default()
        }),
        application_properties: vec![
            ("status-code".to_string(), Value::Int(status_code)),
            (
                "status-description".to_string(),
                Value::String(status_desc.to_string()),
            ),
        ],
        body: MessageBody::Empty,
        ..Default::default()
    }
}

fn handle_management(
    req: &Message,
    correlation_id: Option<Value>,
    snapshot: &BrokerSnapshot,
) -> Message {
    let operation = get_app_prop_str(req, "operation").unwrap_or("QUERY");
    let target_name = get_app_prop_str(req, "name");

    let (status_code, status_desc, body) = match operation.to_ascii_uppercase().as_str() {
        "GET-OPERATIONS" => {
            let ops = Value::Map(vec![(
                Value::String("org.amqp.management".to_string()),
                Value::List(vec![
                    Value::String("GET-OPERATIONS".to_string()),
                    Value::String("GET-MGMT-NODES".to_string()),
                    Value::String("QUERY".to_string()),
                    Value::String("READ".to_string()),
                ]),
            )]);
            (200i32, "OK", MessageBody::AmqpValue(ops))
        }
        "GET-MGMT-NODES" => (
            200i32,
            "OK",
            MessageBody::AmqpValue(Value::List(vec![Value::String(
                MANAGEMENT_ADDRESS.to_string(),
            )])),
        ),
        "READ" => {
            if let Some(name) = target_name {
                if let Some(ent) = snapshot.entities.iter().find(|e| e.address == name) {
                    let map = Value::Map(vec![
                        (
                            Value::String("name".to_string()),
                            Value::String(ent.address.clone()),
                        ),
                        (
                            Value::String("type".to_string()),
                            Value::String(ent.kind.label().to_ascii_lowercase()),
                        ),
                        (
                            Value::String("depth".to_string()),
                            Value::Ulong(ent.depth as u64),
                        ),
                        (
                            Value::String("consumers".to_string()),
                            Value::Ulong(ent.consumers as u64),
                        ),
                        (
                            Value::String("enqueued".to_string()),
                            Value::Ulong(ent.enqueued),
                        ),
                        (
                            Value::String("dequeued".to_string()),
                            Value::Ulong(ent.dequeued),
                        ),
                        (
                            Value::String("deadLettered".to_string()),
                            Value::Ulong(ent.dead_lettered),
                        ),
                    ]);
                    (200i32, "OK", MessageBody::AmqpValue(map))
                } else {
                    (404i32, "Entity not found", MessageBody::Empty)
                }
            } else {
                let summary = Value::Map(vec![
                    (
                        Value::String("product".to_string()),
                        Value::String("amqp-in-rust".to_string()),
                    ),
                    (
                        Value::String("version".to_string()),
                        Value::String(env!("CARGO_PKG_VERSION").to_string()),
                    ),
                    (
                        Value::String("connections".to_string()),
                        Value::Ulong(snapshot.connections.len() as u64),
                    ),
                    (
                        Value::String("links".to_string()),
                        Value::Ulong(snapshot.links.len() as u64),
                    ),
                    (
                        Value::String("entities".to_string()),
                        Value::Ulong(snapshot.entities.len() as u64),
                    ),
                ]);
                (200i32, "OK", MessageBody::AmqpValue(summary))
            }
        }
        "QUERY" => {
            let attr_names = Value::List(vec![
                Value::String("name".to_string()),
                Value::String("type".to_string()),
                Value::String("depth".to_string()),
                Value::String("consumers".to_string()),
                Value::String("enqueued".to_string()),
                Value::String("dequeued".to_string()),
            ]);
            let results = Value::List(
                snapshot
                    .entities
                    .iter()
                    .map(|e| {
                        Value::List(vec![
                            Value::String(e.address.clone()),
                            Value::String(e.kind.label().to_ascii_lowercase()),
                            Value::Ulong(e.depth as u64),
                            Value::Ulong(e.consumers as u64),
                            Value::Ulong(e.enqueued),
                            Value::Ulong(e.dequeued),
                        ])
                    })
                    .collect(),
            );
            let map = Value::Map(vec![
                (Value::String("attributeNames".to_string()), attr_names),
                (Value::String("results".to_string()), results),
            ]);
            (200i32, "OK", MessageBody::AmqpValue(map))
        }
        _ => (
            400i32,
            "Unsupported management operation",
            MessageBody::Empty,
        ),
    };

    Message {
        properties: Some(MessageProperties {
            correlation_id,
            ..Default::default()
        }),
        application_properties: vec![
            ("statusCode".to_string(), Value::Int(status_code)),
            ("status-code".to_string(), Value::Int(status_code)),
            (
                "statusDescription".to_string(),
                Value::String(status_desc.to_string()),
            ),
            (
                "status-description".to_string(),
                Value::String(status_desc.to_string()),
            ),
        ],
        body,
        ..Default::default()
    }
}
