use std::net::SocketAddr;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::Serialize;
use tokio::sync::broadcast;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Direction {
    In,
    Out,
}

impl Direction {
    pub fn arrow(self) -> &'static str {
        match self {
            Direction::In => "->",
            Direction::Out => "<-",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum EntityKind {
    Queue,
    Topic,
}

impl EntityKind {
    pub fn label(self) -> &'static str {
        match self {
            EntityKind::Queue => "Queue",
            EntityKind::Topic => "Topic",
        }
    }
}

#[derive(Debug, Clone)]
pub struct BrokerEvent {
    pub timestamp: DateTime<Utc>,
    pub kind: EventKind,
}

#[derive(Debug, Clone)]
pub enum EventKind {
    ConnectionOpened {
        conn_id: u64,
        peer_addr: SocketAddr,
        container_id: String,
        sasl_mechanism: Option<String>,
        user: Option<String>,
    },
    ConnectionClosed {
        conn_id: u64,
        peer_addr: SocketAddr,
        reason: String,
    },
    FrameObserved {
        conn_id: u64,
        direction: Direction,
        channel: u16,
        frame_name: String,
        summary: String,
        size_bytes: usize,
        address: Option<String>,
        payload: Option<Bytes>,
    },
    MessagePublished {
        conn_id: u64,
        address: String,
        entity_kind: EntityKind,
        payload: Bytes,
        settled: bool,
        size_bytes: usize,
    },
    MessageDelivered {
        conn_id: u64,
        address: String,
        delivery_id: u64,
        size_bytes: usize,
    },
    MessageSettled {
        conn_id: u64,
        address: String,
        delivery_id: u64,
        outcome: String,
    },
    MessageDeadLettered {
        original_address: String,
        dlq_address: String,
        reason: String,
    },
}

/// Decoupled broadcast event bus feeding structured logging, TUI, and traffic recording.
#[derive(Debug, Clone)]
pub struct EventBus {
    tx: broadcast::Sender<BrokerEvent>,
}

impl EventBus {
    pub fn new(capacity: usize) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        Self { tx }
    }

    pub fn emit(&self, kind: EventKind) {
        let _ = self.tx.send(BrokerEvent {
            timestamp: Utc::now(),
            kind,
        });
    }

    pub fn subscribe(&self) -> broadcast::Receiver<BrokerEvent> {
        self.tx.subscribe()
    }
}

impl Default for EventBus {
    fn default() -> Self {
        Self::new(4096)
    }
}
