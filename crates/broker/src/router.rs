use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use amqp_codec::{DeliveryState, Message, MessageHeader, SenderSettleMode};
use bytes::Bytes;
use chrono::Utc;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot};

use crate::events::{EntityKind, EventBus, EventKind};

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
}

/// Point-in-time snapshot of router state for inspection / TUI.
#[derive(Debug, Clone, Default)]
pub struct BrokerSnapshot {
    pub connections: Vec<ConnectionSnapshot>,
    pub links: Vec<LinkSnapshot>,
    pub entities: Vec<EntitySnapshot>,
}

#[derive(Debug, Clone)]
pub struct ConnectionSnapshot {
    pub conn_id: u64,
    pub peer_addr: String,
    pub container_id: String,
    pub user: Option<String>,
    pub session_count: usize,
    pub link_count: usize,
}

#[derive(Debug, Clone)]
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

#[derive(Debug, Clone)]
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
    payload: Bytes,
    enqueued_at: Instant,
    ttl_ms: Option<u32>,
    absolute_expiry_ms: Option<i64>,
    redelivery_count: u32,
    excluded_subscribers: Vec<SubscriberKey>,
}

impl QueuedMessage {
    fn new(payload: Bytes) -> Self {
        let (ttl_ms, absolute_expiry_ms) = match Message::decode(&payload) {
            Ok(m) => (
                m.header.and_then(|h| h.ttl),
                m.properties.and_then(|p| p.absolute_expiry_time),
            ),
            Err(_) => (None, None),
        };
        Self {
            payload,
            enqueued_at: Instant::now(),
            ttl_ms,
            absolute_expiry_ms,
            redelivery_count: 0,
            excluded_subscribers: Vec::new(),
        }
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
        let (tx, rx) = mpsc::channel(4096);
        let actor = RouterActor::new(rx, event_bus, max_delivery_count);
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
}

struct RouterActor {
    rx: mpsc::Receiver<RouterCommand>,
    event_bus: EventBus,
    max_delivery_count: u32,
    next_internal_id: u64,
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
    ) -> Self {
        Self {
            rx,
            event_bus,
            max_delivery_count: max_delivery_count.max(1),
            next_internal_id: 1,
            entities: HashMap::new(),
            subscribers: HashMap::new(),
            inbound_links: HashMap::new(),
            connections: HashMap::new(),
        }
    }

    async fn run(mut self) {
        let mut maintenance_tick = tokio::time::interval(Duration::from_millis(250));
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
        for entity in self.entities.values_mut() {
            entity.messages.retain(|m| !m.is_expired());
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
                let kind = self.ensure_entity(&address, &capabilities);
                let size_bytes = payload.len();
                let msg = QueuedMessage::new(payload.clone());

                match kind {
                    EntityKind::Queue => {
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
                    DeliveryState::Accepted | DeliveryState::Received { .. } => Vec::new(),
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
                let mut chosen: Option<(usize, usize, SubscriberKey)> = None;
                'search: for msg_idx in 0..entity.messages.len() {
                    let msg_ref = &entity.messages[msg_idx];
                    for offset in 0..sub_count {
                        let sub_idx = (entity.next_rr + offset) % sub_count;
                        let sk = entity.subscribers[sub_idx];
                        if backpressured.contains(&sk) || msg_ref.is_excluded(sk) {
                            continue;
                        }
                        if self.subscribers.get(&sk).is_some_and(|s| s.credit > 0) {
                            chosen = Some((msg_idx, sub_idx, sk));
                            break 'search;
                        }
                    }
                }
                let Some((msg_idx, sub_idx, sk)) = chosen else {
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
                    loop {
                        match sub.topic_buffer.front() {
                            Some(m) if m.is_expired() => {
                                sub.topic_buffer.pop_front();
                            }
                            Some(_) => break sub.topic_buffer.pop_front(),
                            None => break None,
                        }
                    }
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
