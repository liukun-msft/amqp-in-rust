use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use amqp_codec::{DeliveryState, Message, MessageHeader, SenderSettleMode, Value};
use bytes::Bytes;
use chrono::Utc;
use serde::Serialize;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot};

use crate::events::{EntityKind, EventBus, EventKind};
use crate::store::{group_recovered_by_address, MessageStore, RecoveredMessage};
use crate::sys_nodes::{handle_system_request, is_system_node};

const MAX_TOPIC_SUBSCRIBER_BUFFER: usize = 4096;

/// Identifies a broker Sender link subscribed to a Queue or Topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubscriberKey {
    pub conn_id: u64,
    pub channel: u16,
    pub local_handle: u32,
}

/// Commands sent from the Router Actor back to a specific connection task.
#[derive(Debug)]
pub enum ConnCommand {
    Deliver {
        channel: u16,
        local_handle: u32,
        internal_id: u64,
        payload: Bytes,
        settled: bool,
    },
    DrainComplete {
        channel: u16,
        local_handle: u32,
        delivery_count: u32,
    },
}

/// Commands processed sequentially by the single Router Actor.
#[derive(Debug)]
pub enum RouterCommand {
    RegisterConnection {
        conn_id: u64,
        peer_addr: String,
        container_id: String,
        user: Option<String>,
    },
    RegisterSenderLink {
        conn_id: u64,
        channel: u16,
        local_handle: u32,
        link_name: String,
        address: String,
        capabilities: Vec<String>,
        link_credit: u32,
        delivery_count: u32,
    },
    UpdateInboundLinkFlow {
        conn_id: u64,
        channel: u16,
        local_handle: u32,
        link_credit: u32,
        delivery_count: u32,
    },
    UnregisterSenderLink {
        conn_id: u64,
        channel: u16,
        local_handle: u32,
    },
    Subscribe {
        key: SubscriberKey,
        link_name: String,
        address: String,
        capabilities: Vec<String>,
        source_filter: Vec<(String, Value)>,
        snd_settle_mode: SenderSettleMode,
        conn_tx: mpsc::Sender<ConnCommand>,
    },
    Unsubscribe {
        key: SubscriberKey,
    },
    UpdateCredit {
        key: SubscriberKey,
        credit: u32,
        drain: bool,
    },
    UpdateSessionWindow {
        conn_id: u64,
        channel: u16,
        incoming_window: u32,
        outgoing_window: u32,
        remote_incoming_window: u32,
    },
    Publish {
        conn_id: u64,
        address: String,
        capabilities: Vec<String>,
        payload: Bytes,
        settled: bool,
    },
    Settle {
        key: SubscriberKey,
        internal_id: u64,
        state: DeliveryState,
    },
    ConnectionDisconnected {
        conn_id: u64,
    },
    GetSnapshot {
        reply: oneshot::Sender<BrokerSnapshot>,
    },
    PurgeEntity {
        address: String,
        reply: oneshot::Sender<usize>,
    },
    DeleteEntity {
        address: String,
        reply: oneshot::Sender<bool>,
    },
}

/// Point-in-time snapshot of router state for inspection / TUI / HTTP API.
#[derive(Debug, Clone, Default, Serialize)]
pub struct BrokerSnapshot {
    pub connections: Vec<ConnectionSnapshot>,
    pub links: Vec<LinkSnapshot>,
    pub entities: Vec<EntitySnapshot>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ConnectionSnapshot {
    pub conn_id: u64,
    pub peer_addr: String,
    pub container_id: String,
    pub user: Option<String>,
    pub session_count: usize,
    pub link_count: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct LinkSnapshot {
    pub conn_id: u64,
    pub channel: u16,
    pub local_handle: u32,
    pub link_name: String,
    pub role: &'static str,
    pub address: String,
    pub link_credit: u32,
    pub delivery_count: u32,
    pub unsettled_count: usize,
    pub incoming_window: u32,
    pub outgoing_window: u32,
}

#[derive(Debug, Clone, Serialize)]
pub struct EntitySnapshot {
    pub address: String,
    pub kind: EntityKind,
    pub depth: usize,
    pub consumers: usize,
    pub enqueued: u64,
    pub dequeued: u64,
    pub dead_lettered: u64,
}

#[derive(Debug, Clone)]
struct QueuedMessage {
    wal_id: Option<u64>,
    payload: Bytes,
    enqueued_at: Instant,
    available_at_ms: Option<i64>,
    priority: u8,
    ttl_ms: Option<u32>,
    absolute_expiry_ms: Option<i64>,
    redelivery_count: u32,
    excluded_subscribers: Vec<SubscriberKey>,
    app_properties: Vec<(String, Value)>,
    subject: Option<String>,
}

impl QueuedMessage {
    fn new(payload: Bytes) -> Self {
        let now_ms = Utc::now().timestamp_millis();
        let (priority, ttl_ms, absolute_expiry_ms, available_at_ms, app_properties, subject) =
            match Message::decode(&payload) {
                Ok(m) => {
                    let priority = m.header.as_ref().and_then(|h| h.priority).unwrap_or(4);
                    let ttl_ms = m.header.as_ref().and_then(|h| h.ttl);
                    let abs_exp = m.properties.as_ref().and_then(|p| p.absolute_expiry_time);
                    let subj = m.properties.as_ref().and_then(|p| p.subject.clone());

                    // Scheduled delivery via Azure Service Bus annotation or x-delay app property.
                    let mut avail_ms: Option<i64> =
                        m.message_annotations.iter().find_map(|(k, v)| {
                            let key_matches = match k {
                                Value::Symbol(s) | Value::String(s) => {
                                    s == "x-opt-scheduled-enqueue-time"
                                }
                                _ => false,
                            };
                            if key_matches {
                                match v {
                                    Value::Timestamp(ts) | Value::Long(ts) => Some(*ts),
                                    Value::Ulong(ts) => i64::try_from(*ts).ok(),
                                    _ => None,
                                }
                            } else {
                                None
                            }
                        });
                    if avail_ms.is_none() {
                        if let Some(delay_ms) =
                            m.application_properties.iter().find_map(|(k, v)| {
                                if k == "x-delay" {
                                    match v {
                                        Value::Uint(d) => Some(i64::from(*d)),
                                        Value::Int(d) if *d > 0 => Some(i64::from(*d)),
                                        Value::Ulong(d) => i64::try_from(*d).ok(),
                                        Value::Long(d) if *d > 0 => Some(*d),
                                        _ => None,
                                    }
                                } else {
                                    None
                                }
                            })
                        {
                            if delay_ms > 0 {
                                avail_ms = Some(now_ms.saturating_add(delay_ms));
                            }
                        }
                    }

                    (
                        priority,
                        ttl_ms,
                        abs_exp,
                        avail_ms,
                        m.application_properties,
                        subj,
                    )
                }
                Err(_) => (4, None, None, None, Vec::new(), None),
            };
        Self {
            wal_id: None,
            payload,
            enqueued_at: Instant::now(),
            available_at_ms,
            priority,
            ttl_ms,
            absolute_expiry_ms,
            redelivery_count: 0,
            excluded_subscribers: Vec::new(),
            app_properties,
            subject,
        }
    }

    fn is_ready(&self) -> bool {
        match self.available_at_ms {
            Some(ts) => Utc::now().timestamp_millis() >= ts,
            None => true,
        }
    }

    fn matches_filter(&self, filter: &[(String, Value)]) -> bool {
        if filter.is_empty() {
            return true;
        }
        for (filter_key, filter_val) in filter {
            if !self.matches_single_filter(filter_key, filter_val) {
                return false;
            }
        }
        true
    }

    fn matches_single_filter(&self, key: &str, expected: &Value) -> bool {
        match expected {
            // Described filter (e.g. apache.org:selector-filter:string or amqp:application-properties-filter:map)
            Value::Described(desc, inner) => {
                let is_selector = desc
                    .matches(0x0000_468c_0000_0004, "apache.org:selector-filter:string")
                    || key.contains("selector");
                if is_selector {
                    if let Value::String(expr) = inner.as_ref() {
                        return self.eval_selector_expr(expr);
                    }
                }
                match inner.as_ref() {
                    Value::Map(entries) => entries.iter().all(|(mk, mv)| {
                        let prop_name = match mk {
                            Value::String(s) | Value::Symbol(s) => s.as_str(),
                            _ => return false,
                        };
                        self.match_property(prop_name, mv)
                    }),
                    other => self.match_property(key, other),
                }
            }
            Value::Map(entries) => entries.iter().all(|(mk, mv)| {
                let prop_name = match mk {
                    Value::String(s) | Value::Symbol(s) => s.as_str(),
                    _ => return false,
                };
                self.match_property(prop_name, mv)
            }),
            Value::String(expr) if key.eq_ignore_ascii_case("selector") => {
                self.eval_selector_expr(expr)
            }
            other => self.match_property(key, other),
        }
    }

    fn match_property(&self, prop_name: &str, expected: &Value) -> bool {
        if prop_name == "amqp.subject" || prop_name == "subject" {
            if let Some(ref subj) = self.subject {
                if let Value::String(pat) | Value::Symbol(pat) = expected {
                    return wildcard_match(pat, subj);
                }
            }
        }
        let Some((_, actual)) = self.app_properties.iter().find(|(k, _)| k == prop_name) else {
            return matches!(expected, Value::Null);
        };
        match (expected, actual) {
            (Value::String(pat), Value::String(val)) if pat.ends_with('*') => {
                wildcard_match(pat, val)
            }
            _ => values_equal_loose(actual, expected),
        }
    }

    /// Evaluate lightweight SQL-92 / JMS-style selector expressions such as
    /// `"env = 'prod' AND tier = 1"` or `"region != 'cn'"`.
    fn eval_selector_expr(&self, expr: &str) -> bool {
        let trimmed = expr.trim();
        if trimmed.is_empty() {
            return true;
        }
        for clause in trimmed.split(" AND ") {
            let c = clause.trim();
            if let Some((lhs, rhs)) = c.split_once("!=") {
                if self.eval_eq_clause(lhs.trim(), rhs.trim()) {
                    return false;
                }
            } else if let Some((lhs, rhs)) = c.split_once('=') {
                if !self.eval_eq_clause(lhs.trim(), rhs.trim()) {
                    return false;
                }
            } else {
                return false;
            }
        }
        true
    }

    fn eval_eq_clause(&self, key: &str, raw_rhs: &str) -> bool {
        let rhs_val = if let Some(s) = raw_rhs
            .strip_prefix('\'')
            .and_then(|x| x.strip_suffix('\''))
        {
            Value::String(s.to_string())
        } else if let Some(s) = raw_rhs.strip_prefix('"').and_then(|x| x.strip_suffix('"')) {
            Value::String(s.to_string())
        } else if raw_rhs.eq_ignore_ascii_case("true") {
            Value::Boolean(true)
        } else if raw_rhs.eq_ignore_ascii_case("false") {
            Value::Boolean(false)
        } else if let Ok(n) = raw_rhs.parse::<i64>() {
            Value::Long(n)
        } else {
            Value::String(raw_rhs.to_string())
        };
        self.match_property(key, &rhs_val)
    }

    fn is_excluded(&self, key: SubscriberKey) -> bool {
        self.excluded_subscribers.contains(&key)
    }

    fn exclude(&mut self, key: SubscriberKey) {
        if !self.excluded_subscribers.contains(&key) {
            self.excluded_subscribers.push(key);
        }
    }

    fn is_expired(&self) -> bool {
        if let Some(ttl) = self.ttl_ms {
            if ttl > 0 && self.enqueued_at.elapsed().as_millis() >= u128::from(ttl) {
                return true;
            }
        }
        if let Some(abs_exp) = self.absolute_expiry_ms {
            if abs_exp > 0 && Utc::now().timestamp_millis() >= abs_exp {
                return true;
            }
        }
        false
    }

    /// Return payload bytes updated with `Header.delivery_count = redelivery_count`
    /// when the message has been redelivered at least once.
    fn encoded_payload(&self) -> Bytes {
        if self.redelivery_count == 0 {
            return self.payload.clone();
        }
        match Message::decode(&self.payload) {
            Ok(mut msg) => {
                let header = msg.header.get_or_insert_with(MessageHeader::default);
                header.delivery_count = Some(self.redelivery_count);
                msg.to_bytes().unwrap_or_else(|_| self.payload.clone())
            }
            Err(_) => self.payload.clone(),
        }
    }
}

enum DeliverResult {
    Sent,
    Backpressured(QueuedMessage),
    Closed(QueuedMessage),
}

struct InFlightDelivery {
    address: String,
    entity_kind: EntityKind,
    message: QueuedMessage,
}

struct SubscriberState {
    key: SubscriberKey,
    link_name: String,
    address: String,
    entity_kind: EntityKind,
    source_filter: Vec<(String, Value)>,
    credit: u32,
    delivery_count: u32,
    drain: bool,
    snd_settle_mode: SenderSettleMode,
    unsettled: HashMap<u64, InFlightDelivery>,
    topic_buffer: VecDeque<QueuedMessage>,
    conn_tx: mpsc::Sender<ConnCommand>,
}

struct InboundLinkInfo {
    conn_id: u64,
    channel: u16,
    local_handle: u32,
    link_name: String,
    address: String,
    link_credit: u32,
    delivery_count: u32,
}

struct ConnMeta {
    peer_addr: String,
    container_id: String,
    user: Option<String>,
    sessions: HashMap<u16, (u32, u32, u32)>,
}

struct EntityState {
    kind: EntityKind,
    messages: VecDeque<QueuedMessage>,
    subscribers: Vec<SubscriberKey>,
    next_rr: usize,
    enqueued: u64,
    dequeued: u64,
    dead_lettered: u64,
}

impl EntityState {
    fn new(kind: EntityKind) -> Self {
        Self {
            kind,
            messages: VecDeque::new(),
            subscribers: Vec::new(),
            next_rr: 0,
            enqueued: 0,
            dequeued: 0,
            dead_lettered: 0,
        }
    }
}

/// Handle to send commands to the Router Actor.
#[derive(Clone)]
pub struct RouterHandle {
    tx: mpsc::Sender<RouterCommand>,
}

impl RouterHandle {
    pub fn spawn(event_bus: EventBus, max_delivery_count: u32) -> Self {
        Self::spawn_with_store(event_bus, max_delivery_count, None, Vec::new())
    }

    pub fn spawn_with_store(
        event_bus: EventBus,
        max_delivery_count: u32,
        store: Option<MessageStore>,
        recovered: Vec<RecoveredMessage>,
    ) -> Self {
        let (tx, rx) = mpsc::channel(4096);
        let actor = RouterActor::new(rx, event_bus, max_delivery_count, store, recovered);
        tokio::spawn(actor.run());
        Self { tx }
    }

    pub async fn send(&self, cmd: RouterCommand) {
        let _ = self.tx.send(cmd).await;
    }

    pub async fn snapshot(&self) -> BrokerSnapshot {
        let (tx, rx) = oneshot::channel();
        let _ = self.tx.send(RouterCommand::GetSnapshot { reply: tx }).await;
        rx.await.unwrap_or_default()
    }

    pub async fn purge_entity(&self, address: String) -> usize {
        let (tx, rx) = oneshot::channel();
        let _ = self
            .tx
            .send(RouterCommand::PurgeEntity { address, reply: tx })
            .await;
        rx.await.unwrap_or(0)
    }

    pub async fn delete_entity(&self, address: String) -> bool {
        let (tx, rx) = oneshot::channel();
        let _ = self
            .tx
            .send(RouterCommand::DeleteEntity { address, reply: tx })
            .await;
        rx.await.unwrap_or(false)
    }
}

struct RouterActor {
    rx: mpsc::Receiver<RouterCommand>,
    event_bus: EventBus,
    max_delivery_count: u32,
    next_internal_id: u64,
    store: Option<MessageStore>,
    entities: HashMap<String, EntityState>,
    subscribers: HashMap<SubscriberKey, SubscriberState>,
    inbound_links: HashMap<(u64, u16, u32), InboundLinkInfo>,
    connections: HashMap<u64, ConnMeta>,
}

impl RouterActor {
    fn new(
        rx: mpsc::Receiver<RouterCommand>,
        event_bus: EventBus,
        max_delivery_count: u32,
        store: Option<MessageStore>,
        recovered: Vec<RecoveredMessage>,
    ) -> Self {
        let mut entities = HashMap::new();
        for (addr, msgs) in group_recovered_by_address(recovered) {
            let mut state = EntityState::new(EntityKind::Queue);
            for rec in msgs {
                let mut qm = QueuedMessage::new(rec.payload);
                qm.wal_id = Some(rec.id);
                state.enqueued += 1;
                state.messages.push_back(qm);
            }
            entities.insert(addr, state);
        }
        Self {
            rx,
            event_bus,
            max_delivery_count: max_delivery_count.max(1),
            next_internal_id: 1,
            store,
            entities,
            subscribers: HashMap::new(),
            inbound_links: HashMap::new(),
            connections: HashMap::new(),
        }
    }

    async fn run(mut self) {
        let mut maintenance_tick = tokio::time::interval(Duration::from_millis(50));
        maintenance_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                cmd = self.rx.recv() => {
                    match cmd {
                        Some(c) => self.handle(c).await,
                        None => break,
                    }
                }
                _ = maintenance_tick.tick() => {
                    self.sweep_expired();
                    self.retry_backpressured_deliveries();
                }
            }
        }
    }

    fn sweep_expired(&mut self) {
        let mut expired_wal_ids = Vec::new();
        for entity in self.entities.values_mut() {
            entity.messages.retain(|m| {
                if m.is_expired() {
                    if let Some(wid) = m.wal_id {
                        expired_wal_ids.push(wid);
                    }
                    false
                } else {
                    true
                }
            });
        }
        if let Some(ref mut store) = self.store {
            for wid in expired_wal_ids {
                store.append_ack(wid);
            }
        }
        for sub in self.subscribers.values_mut() {
            sub.topic_buffer.retain(|m| !m.is_expired());
        }
    }

    /// Retry dispatching queues/topics or deferred drains that previously hit
    /// non-blocking per-connection backpressure (`TrySendError::Full`).
    fn retry_backpressured_deliveries(&mut self) {
        let addrs: Vec<String> = self
            .entities
            .iter()
            .filter(|(_, e)| {
                !e.subscribers.is_empty()
                    && (!e.messages.is_empty()
                        || e.subscribers.iter().any(|sk| {
                            self.subscribers
                                .get(sk)
                                .is_some_and(|s| !s.topic_buffer.is_empty() || s.drain)
                        }))
            })
            .map(|(addr, _)| addr.clone())
            .collect();
        if !addrs.is_empty() {
            self.dispatch_all_sync(addrs);
        }
        let draining: Vec<SubscriberKey> = self
            .subscribers
            .iter()
            .filter(|(_, s)| s.drain)
            .map(|(&k, _)| k)
            .collect();
        for key in draining {
            self.complete_drain_if_needed_sync(key);
        }
    }

    fn classify_kind(&self, address: &str, capabilities: &[String]) -> EntityKind {
        if let Some(existing) = self.entities.get(address) {
            return existing.kind;
        }
        if address.starts_with("topic://")
            || capabilities.iter().any(|c| c.eq_ignore_ascii_case("topic"))
        {
            EntityKind::Topic
        } else {
            EntityKind::Queue
        }
    }

    fn ensure_entity(&mut self, address: &str, capabilities: &[String]) -> EntityKind {
        let kind = self.classify_kind(address, capabilities);
        self.entities
            .entry(address.to_string())
            .or_insert_with(|| EntityState::new(kind));
        kind
    }

    async fn handle(&mut self, cmd: RouterCommand) {
        match cmd {
            RouterCommand::RegisterConnection {
                conn_id,
                peer_addr,
                container_id,
                user,
            } => {
                self.connections.insert(
                    conn_id,
                    ConnMeta {
                        peer_addr,
                        container_id,
                        user,
                        sessions: HashMap::new(),
                    },
                );
            }
            RouterCommand::RegisterSenderLink {
                conn_id,
                channel,
                local_handle,
                link_name,
                address,
                capabilities,
                link_credit,
                delivery_count,
            } => {
                if !address.is_empty() {
                    self.ensure_entity(&address, &capabilities);
                }
                self.inbound_links.insert(
                    (conn_id, channel, local_handle),
                    InboundLinkInfo {
                        conn_id,
                        channel,
                        local_handle,
                        link_name,
                        address,
                        link_credit,
                        delivery_count,
                    },
                );
            }
            RouterCommand::UpdateInboundLinkFlow {
                conn_id,
                channel,
                local_handle,
                link_credit,
                delivery_count,
            } => {
                if let Some(info) = self
                    .inbound_links
                    .get_mut(&(conn_id, channel, local_handle))
                {
                    info.link_credit = link_credit;
                    info.delivery_count = delivery_count;
                }
            }
            RouterCommand::UnregisterSenderLink {
                conn_id,
                channel,
                local_handle,
            } => {
                self.inbound_links.remove(&(conn_id, channel, local_handle));
            }
            RouterCommand::UpdateSessionWindow {
                conn_id,
                channel,
                incoming_window,
                outgoing_window,
                remote_incoming_window,
            } => {
                if let Some(meta) = self.connections.get_mut(&conn_id) {
                    meta.sessions.insert(
                        channel,
                        (incoming_window, outgoing_window, remote_incoming_window),
                    );
                }
            }
            RouterCommand::Subscribe {
                key,
                link_name,
                address,
                capabilities,
                source_filter,
                snd_settle_mode,
                conn_tx,
            } => {
                let kind = self.ensure_entity(&address, &capabilities);
                if let Some(entity) = self.entities.get_mut(&address) {
                    if !entity.subscribers.contains(&key) {
                        entity.subscribers.push(key);
                    }
                }
                self.subscribers.insert(
                    key,
                    SubscriberState {
                        key,
                        link_name,
                        address: address.clone(),
                        entity_kind: kind,
                        source_filter,
                        credit: 0,
                        delivery_count: 0,
                        drain: false,
                        snd_settle_mode,
                        unsettled: HashMap::new(),
                        topic_buffer: VecDeque::new(),
                        conn_tx,
                    },
                );
            }
            RouterCommand::Unsubscribe { key } => {
                let dirty = self.remove_subscriber_sync(key, true);
                self.dispatch_all_sync(dirty);
            }
            RouterCommand::UpdateCredit { key, credit, drain } => {
                let address = if let Some(sub) = self.subscribers.get_mut(&key) {
                    sub.credit = credit;
                    sub.drain = drain;
                    Some(sub.address.clone())
                } else {
                    None
                };
                if let Some(addr) = address {
                    self.dispatch_all_sync(vec![addr]);
                    self.complete_drain_if_needed_sync(key);
                }
            }
            RouterCommand::Publish {
                conn_id,
                address,
                capabilities,
                payload,
                settled,
            } => {
                if is_system_node(&address) {
                    let snapshot = self.build_snapshot();
                    if let Some((reply_to, resp_payload)) =
                        handle_system_request(&address, &payload, &snapshot)
                    {
                        self.ensure_entity(&reply_to, &[]);
                        let reply_msg = QueuedMessage::new(resp_payload);
                        if let Some(entity) = self.entities.get_mut(&reply_to) {
                            entity.enqueued += 1;
                            entity.messages.push_back(reply_msg);
                        }
                        self.dispatch_all_sync(vec![reply_to]);
                    }
                    return;
                }

                let kind = self.ensure_entity(&address, &capabilities);
                let size_bytes = payload.len();
                let mut msg = QueuedMessage::new(payload.clone());

                match kind {
                    EntityKind::Queue => {
                        if let Some(ref mut store) = self.store {
                            msg.wal_id = Some(store.append_enqueue(&address, &payload));
                        }
                        if let Some(entity) = self.entities.get_mut(&address) {
                            entity.enqueued += 1;
                            entity.messages.push_back(msg);
                        }
                    }
                    EntityKind::Topic => {
                        let sub_keys = if let Some(entity) = self.entities.get_mut(&address) {
                            entity.enqueued += 1;
                            entity.subscribers.clone()
                        } else {
                            Vec::new()
                        };
                        for sk in sub_keys {
                            if let Some(sub) = self.subscribers.get_mut(&sk) {
                                if !msg.matches_filter(&sub.source_filter) {
                                    continue;
                                }
                                if sub.topic_buffer.len() >= MAX_TOPIC_SUBSCRIBER_BUFFER {
                                    sub.topic_buffer.pop_front();
                                }
                                sub.topic_buffer.push_back(msg.clone());
                            }
                        }
                    }
                }

                self.event_bus.emit(EventKind::MessagePublished {
                    conn_id,
                    address: address.clone(),
                    entity_kind: kind,
                    payload,
                    settled,
                    size_bytes,
                });

                self.dispatch_all_sync(vec![address]);
            }
            RouterCommand::Settle {
                key,
                internal_id,
                state,
            } => {
                let delivery = self
                    .subscribers
                    .get_mut(&key)
                    .and_then(|s| s.unsettled.remove(&internal_id));
                let Some(delivery) = delivery else {
                    return;
                };
                let outcome = state.name().to_string();
                self.event_bus.emit(EventKind::MessageSettled {
                    conn_id: key.conn_id,
                    address: delivery.address.clone(),
                    delivery_id: internal_id,
                    outcome,
                });

                let dirty = match state {
                    DeliveryState::Accepted
                    | DeliveryState::Received { .. }
                    | DeliveryState::Declared { .. }
                    | DeliveryState::Transactional { .. } => {
                        if let (Some(ref mut store), Some(wid)) =
                            (self.store.as_mut(), delivery.message.wal_id)
                        {
                            store.append_ack(wid);
                        }
                        Vec::new()
                    }
                    DeliveryState::Released => {
                        self.requeue_message_sync(key, delivery, false, false)
                    }
                    DeliveryState::Modified {
                        delivery_failed,
                        undeliverable_here,
                        ..
                    } => {
                        let failed = delivery_failed.unwrap_or(false);
                        let undeliverable = undeliverable_here.unwrap_or(false);
                        self.requeue_message_sync(key, delivery, failed, undeliverable)
                    }
                    DeliveryState::Rejected { error } => {
                        let reason = error
                            .and_then(|e| e.description.or(Some(e.condition)))
                            .unwrap_or_else(|| "rejected by consumer".to_string());
                        vec![self.dead_letter_sync(&delivery.address, delivery.message, reason)]
                    }
                };
                self.dispatch_all_sync(dirty);
            }
            RouterCommand::ConnectionDisconnected { conn_id } => {
                self.connections.remove(&conn_id);
                self.inbound_links.retain(|&(cid, _, _), _| cid != conn_id);
                let keys: Vec<SubscriberKey> = self
                    .subscribers
                    .keys()
                    .copied()
                    .filter(|k| k.conn_id == conn_id)
                    .collect();
                let mut dirty = Vec::new();
                for k in keys {
                    dirty.extend(self.remove_subscriber_sync(k, true));
                }
                self.dispatch_all_sync(dirty);
            }
            RouterCommand::GetSnapshot { reply } => {
                let snapshot = self.build_snapshot();
                let _ = reply.send(snapshot);
            }
            RouterCommand::PurgeEntity { address, reply } => {
                let purged = if let Some(entity) = self.entities.get_mut(&address) {
                    let count = entity.messages.len();
                    entity.messages.clear();
                    count
                } else {
                    0
                };
                if purged > 0 {
                    if let Some(ref mut store) = self.store {
                        store.append_purge(&address);
                    }
                }
                let _ = reply.send(purged);
            }
            RouterCommand::DeleteEntity { address, reply } => {
                let deleted = self.entities.remove(&address).is_some();
                if deleted {
                    if let Some(ref mut store) = self.store {
                        store.append_delete_entity(&address);
                    }
                }
                let _ = reply.send(deleted);
            }
        }
    }

    fn requeue_message_sync(
        &mut self,
        key: SubscriberKey,
        mut delivery: InFlightDelivery,
        increment_count: bool,
        undeliverable_here: bool,
    ) -> Vec<String> {
        if increment_count {
            delivery.message.redelivery_count += 1;
            if delivery.message.redelivery_count >= self.max_delivery_count {
                let dlq = self.dead_letter_sync(
                    &delivery.address,
                    delivery.message,
                    format!("max delivery count ({}) exceeded", self.max_delivery_count),
                );
                return vec![dlq];
            }
        }
        if undeliverable_here {
            delivery.message.exclude(key);
        }
        match delivery.entity_kind {
            EntityKind::Queue => {
                if let Some(entity) = self.entities.get_mut(&delivery.address) {
                    entity.messages.push_front(delivery.message);
                }
                vec![delivery.address]
            }
            EntityKind::Topic => {
                if !undeliverable_here {
                    if let Some(sub) = self.subscribers.get_mut(&key) {
                        sub.topic_buffer.push_front(delivery.message);
                    }
                }
                vec![delivery.address]
            }
        }
    }

    fn dead_letter_sync(
        &mut self,
        original_address: &str,
        mut msg: QueuedMessage,
        reason: String,
    ) -> String {
        if let Some(entity) = self.entities.get_mut(original_address) {
            entity.dead_lettered += 1;
        }
        let dlq_address = if original_address.starts_with("dlq/") {
            original_address.to_string()
        } else {
            format!("dlq/{original_address}")
        };
        // Clear TTL and subscriber exclusions so dead-lettered messages stay inspectable in DLQ.
        msg.ttl_ms = None;
        msg.absolute_expiry_ms = None;
        msg.excluded_subscribers.clear();
        if let Some(ref mut store) = self.store {
            if let Some(old_id) = msg.wal_id.take() {
                store.append_ack(old_id);
            }
            msg.wal_id = Some(store.append_enqueue(&dlq_address, &msg.payload));
        }
        let dlq = self
            .entities
            .entry(dlq_address.clone())
            .or_insert_with(|| EntityState::new(EntityKind::Queue));
        dlq.enqueued += 1;
        dlq.messages.push_back(msg);

        self.event_bus.emit(EventKind::MessageDeadLettered {
            original_address: original_address.to_string(),
            dlq_address: dlq_address.clone(),
            reason,
        });
        dlq_address
    }

    fn remove_subscriber_sync(
        &mut self,
        key: SubscriberKey,
        redeliver_unsettled: bool,
    ) -> Vec<String> {
        let mut dirty = Vec::new();
        let Some(sub) = self.subscribers.remove(&key) else {
            return dirty;
        };
        if let Some(entity) = self.entities.get_mut(&sub.address) {
            entity.subscribers.retain(|&k| k != key);
            if entity.next_rr >= entity.subscribers.len() {
                entity.next_rr = 0;
            }
        }
        if redeliver_unsettled && sub.entity_kind == EntityKind::Queue && !sub.unsettled.is_empty()
        {
            let mut entries: Vec<(u64, InFlightDelivery)> = sub.unsettled.into_iter().collect();
            entries.sort_by_key(|(id, _)| *id);
            for (_, mut delivery) in entries.into_iter().rev() {
                delivery.message.redelivery_count += 1;
                if delivery.message.redelivery_count >= self.max_delivery_count {
                    let dlq = self.dead_letter_sync(
                        &delivery.address,
                        delivery.message,
                        format!(
                            "max delivery count ({}) exceeded on disconnect",
                            self.max_delivery_count
                        ),
                    );
                    dirty.push(dlq);
                } else if let Some(entity) = self.entities.get_mut(&delivery.address) {
                    entity.messages.push_front(delivery.message);
                }
            }
            dirty.push(sub.address);
        }
        dirty
    }

    fn dispatch_all_sync(&mut self, initial: Vec<String>) {
        let mut queue: VecDeque<String> = initial.into();
        while let Some(address) = queue.pop_front() {
            let Some(kind) = self.entities.get(&address).map(|e| e.kind) else {
                continue;
            };
            let more = match kind {
                EntityKind::Queue => self.dispatch_queue_sync(&address),
                EntityKind::Topic => self.dispatch_topic_sync(&address),
            };
            queue.extend(more);
        }
    }

    fn dispatch_queue_sync(&mut self, address: &str) -> Vec<String> {
        let mut dirty = Vec::new();
        let mut backpressured: HashSet<SubscriberKey> = HashSet::new();

        loop {
            let next_delivery = {
                let Some(entity) = self.entities.get_mut(address) else {
                    return dirty;
                };
                entity.messages.retain(|m| !m.is_expired());
                if entity.messages.is_empty() || entity.subscribers.is_empty() {
                    return dirty;
                }
                let sub_count = entity.subscribers.len();
                // Pick the highest-priority ready message (FIFO within equal priority)
                // that has an eligible, non-backpressured subscriber whose filter matches.
                let mut chosen: Option<(u8, usize, usize, SubscriberKey)> = None;
                for msg_idx in 0..entity.messages.len() {
                    let msg_ref = &entity.messages[msg_idx];
                    if !msg_ref.is_ready() {
                        continue;
                    }
                    if let Some((best_prio, _, _, _)) = chosen {
                        if msg_ref.priority <= best_prio {
                            continue;
                        }
                    }
                    for offset in 0..sub_count {
                        let sub_idx = (entity.next_rr + offset) % sub_count;
                        let sk = entity.subscribers[sub_idx];
                        if backpressured.contains(&sk) || msg_ref.is_excluded(sk) {
                            continue;
                        }
                        if self.subscribers.get(&sk).is_some_and(|s| {
                            s.credit > 0 && msg_ref.matches_filter(&s.source_filter)
                        }) {
                            chosen = Some((msg_ref.priority, msg_idx, sub_idx, sk));
                            break;
                        }
                    }
                }
                let Some((_, msg_idx, sub_idx, sk)) = chosen else {
                    return dirty;
                };
                entity.next_rr = (sub_idx + 1) % sub_count;
                entity.dequeued += 1;
                let msg = entity.messages.remove(msg_idx).expect("valid index");
                (msg_idx, sk, msg)
            };

            let (msg_idx, sk, msg) = next_delivery;
            match self.try_deliver_to_subscriber(sk, msg) {
                DeliverResult::Sent => {}
                DeliverResult::Backpressured(returned_msg) => {
                    if let Some(entity) = self.entities.get_mut(address) {
                        entity.dequeued = entity.dequeued.saturating_sub(1);
                        let insert_at = msg_idx.min(entity.messages.len());
                        entity.messages.insert(insert_at, returned_msg);
                    }
                    backpressured.insert(sk);
                }
                DeliverResult::Closed(returned_msg) => {
                    if let Some(entity) = self.entities.get_mut(address) {
                        entity.dequeued = entity.dequeued.saturating_sub(1);
                        let insert_at = msg_idx.min(entity.messages.len());
                        entity.messages.insert(insert_at, returned_msg);
                    }
                    dirty.extend(self.remove_subscriber_sync(sk, true));
                }
            }
        }
    }

    fn dispatch_topic_sync(&mut self, address: &str) -> Vec<String> {
        let mut dirty = Vec::new();
        let sub_keys = match self.entities.get(address) {
            Some(e) => e.subscribers.clone(),
            None => return dirty,
        };
        for sk in sub_keys {
            loop {
                let msg_opt = {
                    let Some(sub) = self.subscribers.get_mut(&sk) else {
                        break;
                    };
                    if sub.credit == 0 {
                        break;
                    }
                    sub.topic_buffer.retain(|m| !m.is_expired());
                    let ready_idx = sub
                        .topic_buffer
                        .iter()
                        .enumerate()
                        .filter(|(_, m)| m.is_ready())
                        .max_by(|(i1, m1), (i2, m2)| {
                            m1.priority.cmp(&m2.priority).then_with(|| i2.cmp(i1))
                        })
                        .map(|(i, _)| i);
                    ready_idx.and_then(|i| sub.topic_buffer.remove(i))
                };
                let Some(msg) = msg_opt else {
                    break;
                };
                if let Some(entity) = self.entities.get_mut(address) {
                    entity.dequeued += 1;
                }
                match self.try_deliver_to_subscriber(sk, msg) {
                    DeliverResult::Sent => {}
                    DeliverResult::Backpressured(returned_msg) => {
                        if let Some(entity) = self.entities.get_mut(address) {
                            entity.dequeued = entity.dequeued.saturating_sub(1);
                        }
                        if let Some(sub) = self.subscribers.get_mut(&sk) {
                            sub.topic_buffer.push_front(returned_msg);
                        }
                        break;
                    }
                    DeliverResult::Closed(_) => {
                        if let Some(entity) = self.entities.get_mut(address) {
                            entity.dequeued = entity.dequeued.saturating_sub(1);
                        }
                        dirty.extend(self.remove_subscriber_sync(sk, false));
                        break;
                    }
                }
            }
        }
        dirty
    }

    fn try_deliver_to_subscriber(
        &mut self,
        key: SubscriberKey,
        msg: QueuedMessage,
    ) -> DeliverResult {
        let internal_id = self.next_internal_id;
        let encoded = msg.encoded_payload();
        let size_bytes = encoded.len();

        let (conn_tx, address, settled) = {
            let Some(sub) = self.subscribers.get(&key) else {
                return DeliverResult::Closed(msg);
            };
            let settled = sub.snd_settle_mode == SenderSettleMode::Settled;
            (sub.conn_tx.clone(), sub.address.clone(), settled)
        };

        match conn_tx.try_send(ConnCommand::Deliver {
            channel: key.channel,
            local_handle: key.local_handle,
            internal_id,
            payload: encoded,
            settled,
        }) {
            Ok(()) => {
                self.next_internal_id += 1;
                if settled {
                    if let (Some(ref mut store), Some(wid)) = (self.store.as_mut(), msg.wal_id) {
                        store.append_ack(wid);
                    }
                }
                if let Some(sub) = self.subscribers.get_mut(&key) {
                    sub.credit = sub.credit.saturating_sub(1);
                    sub.delivery_count = sub.delivery_count.wrapping_add(1);
                    if !settled {
                        sub.unsettled.insert(
                            internal_id,
                            InFlightDelivery {
                                address: sub.address.clone(),
                                entity_kind: sub.entity_kind,
                                message: msg,
                            },
                        );
                    }
                }
                self.event_bus.emit(EventKind::MessageDelivered {
                    conn_id: key.conn_id,
                    address,
                    delivery_id: internal_id,
                    size_bytes,
                });
                DeliverResult::Sent
            }
            Err(TrySendError::Full(_)) => DeliverResult::Backpressured(msg),
            Err(TrySendError::Closed(_)) => DeliverResult::Closed(msg),
        }
    }

    fn complete_drain_if_needed_sync(&mut self, key: SubscriberKey) {
        let action = {
            let Some(sub) = self.subscribers.get(&key) else {
                return;
            };
            if sub.drain {
                let target_dc = sub.delivery_count.wrapping_add(sub.credit);
                Some((sub.conn_tx.clone(), target_dc))
            } else {
                None
            }
        };
        if let Some((conn_tx, delivery_count)) = action {
            match conn_tx.try_send(ConnCommand::DrainComplete {
                channel: key.channel,
                local_handle: key.local_handle,
                delivery_count,
            }) {
                Ok(()) => {
                    if let Some(sub) = self.subscribers.get_mut(&key) {
                        sub.delivery_count = delivery_count;
                        sub.credit = 0;
                        sub.drain = false;
                    }
                }
                Err(TrySendError::Full(_)) => {
                    // Keep `sub.drain = true`; maintenance_tick will retry non-blockingly.
                }
                Err(TrySendError::Closed(_)) => {
                    let dirty = self.remove_subscriber_sync(key, true);
                    self.dispatch_all_sync(dirty);
                }
            }
        }
    }

    fn build_snapshot(&self) -> BrokerSnapshot {
        let mut connections: Vec<ConnectionSnapshot> = self
            .connections
            .iter()
            .map(|(&conn_id, meta)| {
                let out_links = self
                    .subscribers
                    .keys()
                    .filter(|k| k.conn_id == conn_id)
                    .count();
                let in_links = self
                    .inbound_links
                    .keys()
                    .filter(|&&(cid, _, _)| cid == conn_id)
                    .count();
                ConnectionSnapshot {
                    conn_id,
                    peer_addr: meta.peer_addr.clone(),
                    container_id: meta.container_id.clone(),
                    user: meta.user.clone(),
                    session_count: meta.sessions.len(),
                    link_count: out_links + in_links,
                }
            })
            .collect();
        connections.sort_by_key(|c| c.conn_id);

        let mut links = Vec::new();
        for sub in self.subscribers.values() {
            let (in_win, out_win) = self
                .connections
                .get(&sub.key.conn_id)
                .and_then(|c| c.sessions.get(&sub.key.channel))
                .map(|&(iw, ow, _)| (iw, ow))
                .unwrap_or((0, 0));
            links.push(LinkSnapshot {
                conn_id: sub.key.conn_id,
                channel: sub.key.channel,
                local_handle: sub.key.local_handle,
                link_name: sub.link_name.clone(),
                role: "Broker->Client (Sender)",
                address: sub.address.clone(),
                link_credit: sub.credit,
                delivery_count: sub.delivery_count,
                unsettled_count: sub.unsettled.len(),
                incoming_window: in_win,
                outgoing_window: out_win,
            });
        }
        for info in self.inbound_links.values() {
            let (in_win, out_win) = self
                .connections
                .get(&info.conn_id)
                .and_then(|c| c.sessions.get(&info.channel))
                .map(|&(iw, ow, _)| (iw, ow))
                .unwrap_or((0, 0));
            links.push(LinkSnapshot {
                conn_id: info.conn_id,
                channel: info.channel,
                local_handle: info.local_handle,
                link_name: info.link_name.clone(),
                role: "Client->Broker (Receiver)",
                address: info.address.clone(),
                link_credit: info.link_credit,
                delivery_count: info.delivery_count,
                unsettled_count: 0,
                incoming_window: in_win,
                outgoing_window: out_win,
            });
        }
        links.sort_by_key(|l| (l.conn_id, l.channel, l.local_handle));

        let mut entities: Vec<EntitySnapshot> = self
            .entities
            .iter()
            .map(|(addr, e)| {
                let depth = match e.kind {
                    EntityKind::Queue => e.messages.len(),
                    EntityKind::Topic => e
                        .subscribers
                        .iter()
                        .filter_map(|sk| self.subscribers.get(sk))
                        .map(|s| s.topic_buffer.len())
                        .sum(),
                };
                EntitySnapshot {
                    address: addr.clone(),
                    kind: e.kind,
                    depth,
                    consumers: e.subscribers.len(),
                    enqueued: e.enqueued,
                    dequeued: e.dequeued,
                    dead_lettered: e.dead_lettered,
                }
            })
            .collect();
        entities.sort_by(|a, b| a.address.cmp(&b.address));

        BrokerSnapshot {
            connections,
            links,
            entities,
        }
    }
}

fn wildcard_match(pattern: &str, value: &str) -> bool {
    if let Some(prefix) = pattern.strip_suffix('*') {
        value.starts_with(prefix)
    } else {
        pattern == value
    }
}

fn value_as_i64(v: &Value) -> Option<i64> {
    match v {
        Value::Ubyte(n) => Some(i64::from(*n)),
        Value::Ushort(n) => Some(i64::from(*n)),
        Value::Uint(n) => Some(i64::from(*n)),
        Value::Ulong(n) => i64::try_from(*n).ok(),
        Value::Byte(n) => Some(i64::from(*n)),
        Value::Short(n) => Some(i64::from(*n)),
        Value::Int(n) => Some(i64::from(*n)),
        Value::Long(n) => Some(*n),
        _ => None,
    }
}

fn values_equal_loose(actual: &Value, expected: &Value) -> bool {
    if actual == expected {
        return true;
    }
    if let (Some(a), Some(b)) = (value_as_i64(actual), value_as_i64(expected)) {
        return a == b;
    }
    match (actual, expected) {
        (Value::String(a), Value::Symbol(b)) | (Value::Symbol(a), Value::String(b)) => a == b,
        _ => false,
    }
}
