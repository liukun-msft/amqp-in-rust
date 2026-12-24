use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use amqp_codec::{DeliveryState, Message, MessageHeader, SenderSettleMode};
use bytes::Bytes;
use chrono::Utc;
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

#[derive(Debug, Clone)]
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
        let mut ttl_sweep = tokio::time::interval(Duration::from_millis(250));
        ttl_sweep.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                cmd = self.rx.recv() => {
                    match cmd {
                        Some(c) => self.handle(c).await,
                        None => break,
                    }
                }
                _ = ttl_sweep.tick() => {
                    self.sweep_expired();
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
                self.dispatch_all(dirty).await;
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
                    self.dispatch_all(vec![addr]).await;
                    self.complete_drain_if_needed(key).await;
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

                self.dispatch_all(vec![address]).await;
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
                    DeliveryState::Released => self.requeue_message_sync(key, delivery, false),
                    DeliveryState::Modified {
                        delivery_failed, ..
                    } => {
                        let failed = delivery_failed.unwrap_or(false);
                        self.requeue_message_sync(key, delivery, failed)
                    }
                    DeliveryState::Rejected { error } => {
                        let reason = error
                            .and_then(|e| e.description.or(Some(e.condition)))
                            .unwrap_or_else(|| "rejected by consumer".to_string());
                        vec![self.dead_letter_sync(&delivery.address, delivery.message, reason)]
                    }
                };
                self.dispatch_all(dirty).await;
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
                self.dispatch_all(dirty).await;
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
        match delivery.entity_kind {
            EntityKind::Queue => {
                if let Some(entity) = self.entities.get_mut(&delivery.address) {
                    entity.messages.push_front(delivery.message);
                }
                vec![delivery.address]
            }
            EntityKind::Topic => {
                if let Some(sub) = self.subscribers.get_mut(&key) {
                    sub.topic_buffer.push_front(delivery.message);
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
        // Clear TTL so dead-lettered messages stay inspectable in the DLQ.
        msg.ttl_ms = None;
        msg.absolute_expiry_ms = None;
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

    async fn dispatch_all(&mut self, initial: Vec<String>) {
        let mut queue: VecDeque<String> = initial.into();
        while let Some(address) = queue.pop_front() {
            let Some(kind) = self.entities.get(&address).map(|e| e.kind) else {
                continue;
            };
            let more = match kind {
                EntityKind::Queue => self.dispatch_queue(&address).await,
                EntityKind::Topic => self.dispatch_topic(&address).await,
            };
            queue.extend(more);
        }
    }

    async fn dispatch_queue(&mut self, address: &str) -> Vec<String> {
        let mut dirty = Vec::new();
        loop {
            let next_msg = {
                let Some(entity) = self.entities.get_mut(address) else {
                    return dirty;
                };
                loop {
                    match entity.messages.front() {
                        Some(m) if m.is_expired() => {
                            entity.messages.pop_front();
                        }
                        Some(_) => break,
                        None => return dirty,
                    }
                }
                if entity.subscribers.is_empty() {
                    return dirty;
                }
                let sub_count = entity.subscribers.len();
                let mut chosen = None;
                for offset in 0..sub_count {
                    let idx = (entity.next_rr + offset) % sub_count;
                    let sk = entity.subscribers[idx];
                    if self.subscribers.get(&sk).is_some_and(|s| s.credit > 0) {
                        chosen = Some((idx, sk));
                        break;
                    }
                }
                let Some((idx, sk)) = chosen else {
                    return dirty;
                };
                entity.next_rr = (idx + 1) % sub_count;
                entity.dequeued += 1;
                let msg = entity.messages.pop_front().expect("checked non-empty");
                (sk, msg)
            };

            let (sk, msg) = next_msg;
            if !self.deliver_to_subscriber(sk, msg.clone()).await {
                if let Some(entity) = self.entities.get_mut(address) {
                    entity.messages.push_front(msg);
                }
                dirty.extend(self.remove_subscriber_sync(sk, true));
            }
        }
    }

    async fn dispatch_topic(&mut self, address: &str) -> Vec<String> {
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
                if !self.deliver_to_subscriber(sk, msg).await {
                    dirty.extend(self.remove_subscriber_sync(sk, false));
                    break;
                }
            }
        }
        dirty
    }

    async fn deliver_to_subscriber(&mut self, key: SubscriberKey, msg: QueuedMessage) -> bool {
        let internal_id = self.next_internal_id;
        self.next_internal_id += 1;

        let encoded = msg.encoded_payload();
        let size_bytes = encoded.len();

        let (conn_tx, address, settled) = {
            let Some(sub) = self.subscribers.get_mut(&key) else {
                return false;
            };
            sub.credit = sub.credit.saturating_sub(1);
            sub.delivery_count = sub.delivery_count.wrapping_add(1);
            let settled = sub.snd_settle_mode == SenderSettleMode::Settled;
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
            (sub.conn_tx.clone(), sub.address.clone(), settled)
        };

        let send_res = conn_tx
            .send(ConnCommand::Deliver {
                channel: key.channel,
                local_handle: key.local_handle,
                internal_id,
                payload: encoded,
                settled,
            })
            .await;

        if send_res.is_err() {
            if let Some(sub) = self.subscribers.get_mut(&key) {
                sub.unsettled.remove(&internal_id);
            }
            return false;
        }

        self.event_bus.emit(EventKind::MessageDelivered {
            conn_id: key.conn_id,
            address,
            delivery_id: internal_id,
            size_bytes,
        });
        true
    }

    async fn complete_drain_if_needed(&mut self, key: SubscriberKey) {
        let action = {
            let Some(sub) = self.subscribers.get_mut(&key) else {
                return;
            };
            if sub.drain {
                let remaining = sub.credit;
                sub.delivery_count = sub.delivery_count.wrapping_add(remaining);
                sub.credit = 0;
                sub.drain = false;
                Some((sub.conn_tx.clone(), sub.delivery_count))
            } else {
                None
            }
        };
        if let Some((conn_tx, delivery_count)) = action {
            let _ = conn_tx
                .send(ConnCommand::DrainComplete {
                    channel: key.channel,
                    local_handle: key.local_handle,
                    delivery_count,
                })
                .await;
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
