use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use amqp_codec::{
    parse_sasl_plain, AmqpError, AmqpFrameBody, Attach, Begin, Close, DeliveryState, Detach,
    Disposition, End, Flow, Frame, Message, MessageBody, Open, Performative, ProtocolHeader,
    ReceiverSettleMode, Role, SaslCode, SaslFrame, SaslMechanisms, SaslOutcome, SenderSettleMode,
    Source, Transfer, TxnCommand, MIN_MAX_FRAME_SIZE,
};
use bytes::{Bytes, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tracing::debug;

use crate::config::BrokerConfig;
use crate::events::{Direction, EventBus, EventKind};
use crate::router::{ConnCommand, RouterCommand, RouterHandle, SubscriberKey};

struct InProgressTransfer {
    delivery_id: u32,
    delivery_tag: Option<Bytes>,
    settled: bool,
    state: Option<DeliveryState>,
    buf: BytesMut,
}

struct StagedPublish {
    address: String,
    capabilities: Vec<String>,
    payload: Bytes,
    settled: bool,
}

struct StagedSettlement {
    key: SubscriberKey,
    internal_id: u64,
    outcome: DeliveryState,
    local_channel: u16,
    delivery_id: u32,
    needs_second_settle: bool,
}

#[derive(Default)]
struct ActiveTransaction {
    publishes: Vec<StagedPublish>,
    settlements: Vec<StagedSettlement>,
}

struct LinkState {
    local_handle: u32,
    name: String,
    broker_role: Role,
    is_coordinator: bool,
    rcv_settle_mode: ReceiverSettleMode,
    address: String,
    capabilities: Vec<String>,
    delivery_count: u32,
    link_credit: u32,
    in_progress: Option<InProgressTransfer>,
}

struct SessionState {
    local_channel: u16,
    next_incoming_id: u32,
    incoming_window: u32,
    next_outgoing_id: u32,
    outgoing_window: u32,
    remote_incoming_window: u32,
    next_delivery_id: u32,
    next_handle: u32,
    links_by_remote: HashMap<u32, LinkState>,
    local_to_remote: HashMap<u32, u32>,
    pending_transfers: VecDeque<Frame>,
    pending_drains: VecDeque<(u32, u32)>,
    delivery_id_map: HashMap<u32, (u32, u64, Bytes)>,
    /// Unsettled delivery-tags saved across non-closing `Detach(closed = false)` for `resume`.
    detached_unsettled: HashMap<String, Vec<(Bytes, DeliveryState)>>,
}

impl SessionState {
    fn new(
        local_channel: u16,
        client_next_outgoing_id: u32,
        client_incoming_window: u32,
        initial_in_win: u32,
        initial_out_win: u32,
    ) -> Self {
        Self {
            local_channel,
            next_incoming_id: client_next_outgoing_id,
            incoming_window: initial_in_win,
            next_outgoing_id: 0,
            outgoing_window: initial_out_win,
            remote_incoming_window: client_incoming_window,
            next_delivery_id: 0,
            next_handle: 0,
            links_by_remote: HashMap::new(),
            local_to_remote: HashMap::new(),
            pending_transfers: VecDeque::new(),
            pending_drains: VecDeque::new(),
            delivery_id_map: HashMap::new(),
            detached_unsettled: HashMap::new(),
        }
    }

    fn alloc_handle(&mut self) -> u32 {
        let h = self.next_handle;
        self.next_handle = self.next_handle.wrapping_add(1);
        h
    }
}

/// Drive a single AMQP 1.0 client connection with dedicated read and write tasks.
pub async fn run_connection<S>(
    conn_id: u64,
    peer_addr: SocketAddr,
    stream: S,
    config: Arc<BrokerConfig>,
    router: RouterHandle,
    event_bus: EventBus,
) where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);
    let (out_tx, mut out_rx) = mpsc::channel::<Bytes>(config.outbound_queue_capacity);

    let write_task = tokio::spawn(async move {
        while let Some(chunk) = out_rx.recv().await {
            if writer.write_all(&chunk).await.is_err() {
                break;
            }
            // Drain any already-queued chunks before flushing for efficiency.
            while let Ok(more) = out_rx.try_recv() {
                if writer.write_all(&more).await.is_err() {
                    return;
                }
            }
            if writer.flush().await.is_err() {
                break;
            }
        }
        let _ = writer.shutdown().await;
    });

    let mut conn = ConnectionHandler {
        conn_id,
        peer_addr,
        config,
        router: router.clone(),
        event_bus: event_bus.clone(),
        out_tx,
        read_buf: BytesMut::with_capacity(8192),
        negotiated_max_frame_size: amqp_codec::DEFAULT_MAX_FRAME_SIZE,
        negotiated_channel_max: 255,
        remote_idle_timeout_ms: None,
        client_container_id: String::new(),
        sasl_mechanism: None,
        auth_user: None,
        sessions: HashMap::new(),
        active_txns: HashMap::new(),
        next_txn_seq: 1,
        inbound_transfer_count: 0,
        last_sent: Instant::now(),
        last_received: Instant::now(),
        opened: false,
        closed: false,
    };

    let reason = match conn.run(&mut reader).await {
        Ok(r) => r,
        Err(e) => {
            debug!(conn_id, %peer_addr, error = %e, "connection ended with error");
            e
        }
    };

    router
        .send(RouterCommand::ConnectionDisconnected { conn_id })
        .await;
    event_bus.emit(EventKind::ConnectionClosed {
        conn_id,
        peer_addr,
        reason,
    });

    drop(conn.out_tx);
    let _ = write_task.await;
}

struct ConnectionHandler {
    conn_id: u64,
    peer_addr: SocketAddr,
    config: Arc<BrokerConfig>,
    router: RouterHandle,
    event_bus: EventBus,
    out_tx: mpsc::Sender<Bytes>,
    read_buf: BytesMut,
    negotiated_max_frame_size: u32,
    negotiated_channel_max: u16,
    remote_idle_timeout_ms: Option<u32>,
    client_container_id: String,
    sasl_mechanism: Option<String>,
    auth_user: Option<String>,
    sessions: HashMap<u16, SessionState>,
    active_txns: HashMap<Bytes, ActiveTransaction>,
    next_txn_seq: u64,
    inbound_transfer_count: u64,
    last_sent: Instant,
    last_received: Instant,
    opened: bool,
    closed: bool,
}

impl ConnectionHandler {
    async fn run<R: AsyncRead + Unpin>(&mut self, reader: &mut R) -> Result<String, String> {
        // Phase A: Protocol header + optional SASL handshake.
        let header = self.read_protocol_header(reader).await?;
        match header {
            ProtocolHeader::Sasl10 => {
                self.send_protocol_header(ProtocolHeader::Sasl10).await?;
                self.perform_sasl(reader).await?;
                let amqp_hdr = self.read_protocol_header(reader).await?;
                if amqp_hdr != ProtocolHeader::Amqp10 {
                    self.send_protocol_header(ProtocolHeader::Amqp10).await.ok();
                    return Err("expected AMQP 1.0 header after SASL".to_string());
                }
                self.send_protocol_header(ProtocolHeader::Amqp10).await?;
            }
            ProtocolHeader::Amqp10 => {
                if self.config.auth_required() {
                    // Per AMQP 1.0 Part 2 Section 2.2, respond with SASL header to require auth.
                    let _ = self.send_protocol_header(ProtocolHeader::Sasl10).await;
                    return Err("SASL authentication required".to_string());
                }
                self.send_protocol_header(ProtocolHeader::Amqp10).await?;
            }
        }

        // Phase B: AMQP frame loop + Router delivery commands + Heartbeat timer.
        let (cmd_tx, mut cmd_rx) =
            mpsc::channel::<ConnCommand>(self.config.outbound_queue_capacity);
        let mut heartbeat_tick = tokio::time::interval(Duration::from_millis(250));
        heartbeat_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            if self.closed {
                return Ok("closed cleanly".to_string());
            }

            // Decode all complete frames already buffered before awaiting more I/O.
            while let Some((frame, wire_size)) = self.try_decode_frame()? {
                self.last_received = Instant::now();
                self.handle_frame(frame, wire_size, &cmd_tx).await?;
                if self.closed {
                    return Ok("closed cleanly".to_string());
                }
            }

            tokio::select! {
                read_res = reader.read_buf(&mut self.read_buf) => {
                    match read_res {
                        Ok(0) => return Ok("peer disconnected".to_string()),
                        Ok(_) => {
                            self.last_received = Instant::now();
                        }
                        Err(e) => return Err(format!("read error: {e}")),
                    }
                }
                Some(cmd) = cmd_rx.recv() => {
                    self.handle_conn_command(cmd).await?;
                }
                _ = heartbeat_tick.tick() => {
                    self.check_heartbeats().await?;
                }
            }
        }
    }

    async fn read_protocol_header<R: AsyncRead + Unpin>(
        &mut self,
        reader: &mut R,
    ) -> Result<ProtocolHeader, String> {
        while self.read_buf.len() < ProtocolHeader::LEN {
            let n = reader
                .read_buf(&mut self.read_buf)
                .await
                .map_err(|e| format!("header read error: {e}"))?;
            if n == 0 {
                return Err("EOF before protocol header".to_string());
            }
        }
        let hdr = ProtocolHeader::decode(&self.read_buf)
            .map_err(|e| format!("invalid protocol header: {e}"))?
            .expect("at least 8 bytes available");
        let _ = self.read_buf.split_to(ProtocolHeader::LEN);
        Ok(hdr)
    }

    async fn send_protocol_header(&mut self, hdr: ProtocolHeader) -> Result<(), String> {
        self.last_sent = Instant::now();
        self.out_tx
            .send(Bytes::copy_from_slice(&hdr.to_bytes()))
            .await
            .map_err(|_| "outbound channel closed".to_string())
    }

    async fn perform_sasl<R: AsyncRead + Unpin>(&mut self, reader: &mut R) -> Result<(), String> {
        let mechanisms = if self.config.auth_required() {
            vec!["PLAIN".to_string()]
        } else {
            vec!["ANONYMOUS".to_string(), "PLAIN".to_string()]
        };
        self.send_frame(&Frame::sasl(SaslFrame::Mechanisms(SaslMechanisms {
            sasl_server_mechanisms: mechanisms,
        })))
        .await?;

        // Read SaslInit frame.
        let init = loop {
            if let Some((frame, wire_size)) = self.try_decode_frame()? {
                match frame {
                    Frame::Sasl(SaslFrame::Init(init)) => {
                        self.observe_frame(
                            Direction::In,
                            &Frame::Sasl(SaslFrame::Init(init.clone())),
                            wire_size,
                            None,
                            None,
                        );
                        break init;
                    }
                    other => {
                        return Err(format!("expected SASL-INIT, got {other:?}"));
                    }
                }
            }
            let n = reader
                .read_buf(&mut self.read_buf)
                .await
                .map_err(|e| format!("SASL read error: {e}"))?;
            if n == 0 {
                return Err("EOF during SASL handshake".to_string());
            }
        };

        let auth_result = match init.mechanism.as_str() {
            "ANONYMOUS" => {
                if self.config.auth_required() {
                    Err("ANONYMOUS not allowed when authentication is enabled")
                } else {
                    self.sasl_mechanism = Some("ANONYMOUS".to_string());
                    Ok(())
                }
            }
            "PLAIN" => {
                let raw = init.initial_response.as_deref().unwrap_or(&[]);
                match parse_sasl_plain(raw) {
                    Some((user, pass)) => {
                        if self.config.auth_required() {
                            if self.config.users.get(&user).is_some_and(|p| p == &pass) {
                                self.sasl_mechanism = Some("PLAIN".to_string());
                                self.auth_user = Some(user);
                                Ok(())
                            } else {
                                Err("invalid username or password")
                            }
                        } else {
                            self.sasl_mechanism = Some("PLAIN".to_string());
                            self.auth_user = Some(user);
                            Ok(())
                        }
                    }
                    None => Err("malformed SASL PLAIN response"),
                }
            }
            _ => Err("unsupported SASL mechanism"),
        };

        match auth_result {
            Ok(()) => {
                self.send_frame(&Frame::sasl(SaslFrame::Outcome(SaslOutcome {
                    code: SaslCode::Ok,
                    additional_data: None,
                })))
                .await?;
                Ok(())
            }
            Err(msg) => {
                let _ = self
                    .send_frame(&Frame::sasl(SaslFrame::Outcome(SaslOutcome {
                        code: SaslCode::Auth,
                        additional_data: Some(Bytes::from(msg)),
                    })))
                    .await;
                Err(format!("SASL auth failed: {msg}"))
            }
        }
    }

    fn try_decode_frame(&mut self) -> Result<Option<(Frame, usize)>, String> {
        Frame::decode_with_size(&mut self.read_buf, self.negotiated_max_frame_size)
            .map_err(|e| format!("frame decode error: {e}"))
    }

    async fn close_with_error(&mut self, condition: &str, description: &str) -> Result<(), String> {
        let mut to_detach = Vec::new();
        let mut local_channels = Vec::new();
        for s in self.sessions.values() {
            local_channels.push(s.local_channel);
            for link in s.links_by_remote.values() {
                to_detach.push((s.local_channel, link.local_handle));
            }
        }
        for (ch, lh) in to_detach {
            let _ = self
                .send_frame(&Frame::amqp(
                    ch,
                    Performative::Detach(Detach {
                        handle: lh,
                        closed: Some(true),
                        error: Some(AmqpError::new(condition, description)),
                    }),
                ))
                .await;
        }
        for ch in local_channels {
            let _ = self
                .send_frame(&Frame::amqp(
                    ch,
                    Performative::End(End {
                        error: Some(AmqpError::new(condition, description)),
                    }),
                ))
                .await;
        }
        let _ = self
            .send_frame(&Frame::amqp(
                0,
                Performative::Close(Close {
                    error: Some(AmqpError::new(condition, description)),
                }),
            ))
            .await;
        self.closed = true;
        Err(format!("{condition}: {description}"))
    }

    async fn send_frame(&mut self, frame: &Frame) -> Result<(), String> {
        let mut buf = BytesMut::new();
        frame
            .encode(&mut buf, self.negotiated_max_frame_size)
            .map_err(|e| format!("frame encode error: {e}"))?;
        let size = buf.len();
        self.observe_frame(Direction::Out, frame, size, None, None);
        self.last_sent = Instant::now();
        self.out_tx
            .send(buf.freeze())
            .await
            .map_err(|_| "outbound channel closed".to_string())
    }

    async fn check_heartbeats(&mut self) -> Result<(), String> {
        if let Some(remote_idle) = self.remote_idle_timeout_ms {
            let interval_ms = (u64::from(remote_idle) / 2).max(100);
            if self.last_sent.elapsed() >= Duration::from_millis(interval_ms) {
                self.send_frame(&Frame::heartbeat()).await?;
            }
        }
        let local_idle = u64::from(self.config.idle_time_out_ms);
        if local_idle > 0 && self.last_received.elapsed() >= Duration::from_millis(local_idle * 2) {
            let _ = self
                .send_frame(&Frame::amqp(
                    0,
                    Performative::Close(Close {
                        error: Some(AmqpError::new(
                            "amqp:resource-limit-exceeded",
                            "local-idle-timeout expired",
                        )),
                    }),
                ))
                .await;
            return Err("local idle timeout expired".to_string());
        }
        Ok(())
    }

    async fn handle_frame(
        &mut self,
        frame: Frame,
        wire_size: usize,
        cmd_tx: &mpsc::Sender<ConnCommand>,
    ) -> Result<(), String> {
        let Frame::Amqp { channel, body } = frame else {
            return Err("unexpected SASL frame on AMQP connection".to_string());
        };

        match body {
            AmqpFrameBody::Empty => {
                self.observe_frame(Direction::In, &Frame::heartbeat(), wire_size, None, None);
                Ok(())
            }
            AmqpFrameBody::Performative {
                performative,
                payload,
            } => {
                let perf = *performative;
                let addr_hint = self.resolve_frame_address(channel, &perf);
                let payload_for_event = if payload.is_empty() {
                    None
                } else {
                    Some(payload.clone())
                };
                self.observe_frame(
                    Direction::In,
                    &Frame::Amqp {
                        channel,
                        body: AmqpFrameBody::Performative {
                            performative: Box::new(perf.clone()),
                            payload: payload.clone(),
                        },
                    },
                    wire_size,
                    addr_hint,
                    payload_for_event,
                );

                if !self.opened && !matches!(perf, Performative::Open(_) | Performative::Close(_)) {
                    return self
                        .close_with_error(
                            "amqp:illegal-state",
                            &format!("received {} before OPEN", perf.name()),
                        )
                        .await;
                }

                match perf {
                    Performative::Open(open) => self.on_open(*open).await,
                    Performative::Begin(begin) => self.on_begin(channel, begin).await,
                    Performative::Attach(attach) => self.on_attach(channel, *attach, cmd_tx).await,
                    Performative::Flow(flow) => self.on_flow(channel, flow).await,
                    Performative::Transfer(transfer) => {
                        self.on_transfer(channel, transfer, payload).await
                    }
                    Performative::Disposition(disp) => self.on_disposition(channel, disp).await,
                    Performative::Detach(detach) => self.on_detach(channel, detach).await,
                    Performative::End(_end) => self.on_end(channel).await,
                    Performative::Close(_close) => self.on_close().await,
                }
            }
        }
    }

    async fn on_open(&mut self, open: Open) -> Result<(), String> {
        if self.opened {
            return self
                .close_with_error("amqp:illegal-state", "duplicate OPEN on connection")
                .await;
        }
        self.opened = true;
        self.client_container_id = open.container_id.clone();
        self.negotiated_max_frame_size = open
            .max_frame_size
            .unwrap_or(u32::MAX)
            .min(self.config.max_frame_size)
            .max(MIN_MAX_FRAME_SIZE);
        self.negotiated_channel_max = open
            .channel_max
            .unwrap_or(u16::MAX)
            .min(self.config.channel_max);
        self.remote_idle_timeout_ms = open.idle_time_out.filter(|&ms| ms > 0);

        let reply = Open {
            container_id: self.config.container_id.clone(),
            hostname: None,
            max_frame_size: Some(self.config.max_frame_size),
            channel_max: Some(self.negotiated_channel_max),
            idle_time_out: Some(self.config.idle_time_out_ms),
            offered_capabilities: vec!["ANONYMOUS-RELAY".to_string()],
            properties: vec![
                (
                    "product".to_string(),
                    amqp_codec::Value::String("amqp-in-rust".to_string()),
                ),
                (
                    "version".to_string(),
                    amqp_codec::Value::String(env!("CARGO_PKG_VERSION").to_string()),
                ),
            ],
            ..Default::default()
        };
        self.send_frame(&Frame::amqp(0, Performative::Open(Box::new(reply))))
            .await?;

        self.router
            .send(RouterCommand::RegisterConnection {
                conn_id: self.conn_id,
                peer_addr: self.peer_addr.to_string(),
                container_id: self.client_container_id.clone(),
                user: self.auth_user.clone(),
            })
            .await;

        self.event_bus.emit(EventKind::ConnectionOpened {
            conn_id: self.conn_id,
            peer_addr: self.peer_addr,
            container_id: self.client_container_id.clone(),
            sasl_mechanism: self.sasl_mechanism.clone(),
            user: self.auth_user.clone(),
        });
        Ok(())
    }

    async fn on_begin(&mut self, remote_channel: u16, begin: Begin) -> Result<(), String> {
        if remote_channel > self.negotiated_channel_max {
            return self
                .close_with_error(
                    "amqp:connection:framing-error",
                    &format!(
                        "channel {remote_channel} exceeds channel_max {}",
                        self.negotiated_channel_max
                    ),
                )
                .await;
        }
        if self.sessions.contains_key(&remote_channel) {
            return self
                .close_with_error(
                    "amqp:connection:framing-error",
                    &format!("channel {remote_channel} is already begun"),
                )
                .await;
        }
        let local_channel = remote_channel;
        let session = SessionState::new(
            local_channel,
            begin.next_outgoing_id,
            begin.incoming_window,
            self.config.initial_incoming_window,
            self.config.initial_outgoing_window,
        );
        let reply = Begin {
            remote_channel: Some(remote_channel),
            next_outgoing_id: session.next_outgoing_id,
            incoming_window: session.incoming_window,
            outgoing_window: session.outgoing_window,
            handle_max: Some(1024),
            ..Default::default()
        };
        self.sessions.insert(remote_channel, session);
        self.sync_session_window(remote_channel).await;
        self.send_frame(&Frame::amqp(local_channel, Performative::Begin(reply)))
            .await
    }

    async fn on_attach(
        &mut self,
        channel: u16,
        attach: Attach,
        cmd_tx: &mpsc::Sender<ConnCommand>,
    ) -> Result<(), String> {
        let Some(session) = self.sessions.get_mut(&channel) else {
            return self
                .close_with_error(
                    "amqp:session:unattached-handle",
                    &format!("ATTACH on unknown channel {channel}"),
                )
                .await;
        };
        if session.links_by_remote.contains_key(&attach.handle) {
            let local_ch = session.local_channel;
            let ended_session = self.sessions.remove(&channel);
            if let Some(s) = ended_session {
                for link in s.links_by_remote.values() {
                    match link.broker_role {
                        Role::Sender => {
                            self.router
                                .send(RouterCommand::Unsubscribe {
                                    key: SubscriberKey {
                                        conn_id: self.conn_id,
                                        channel,
                                        local_handle: link.local_handle,
                                    },
                                })
                                .await;
                        }
                        Role::Receiver => {
                            self.router
                                .send(RouterCommand::UnregisterSenderLink {
                                    conn_id: self.conn_id,
                                    channel,
                                    local_handle: link.local_handle,
                                })
                                .await;
                        }
                    }
                }
            }
            self.send_frame(&Frame::amqp(
                local_ch,
                Performative::End(End {
                    error: Some(AmqpError::new(
                        "amqp:session:handle-in-use",
                        format!("remote handle {} is already attached", attach.handle),
                    )),
                }),
            ))
            .await?;
            return Ok(());
        }
        let local_handle = session.alloc_handle();
        let local_channel = session.local_channel;
        let broker_role = attach.role.opposite();
        let is_coordinator = attach.coordinator.is_some();

        let mut reply_source = attach.source.clone();
        let reply_target = attach.target.clone();
        let reply_coordinator = attach.coordinator.as_ref().map(|c| {
            let mut caps = c.capabilities.clone();
            if caps.is_empty() {
                caps.push("amqp:local-transactions".to_string());
            }
            amqp_codec::Coordinator { capabilities: caps }
        });

        let (address, capabilities) = if is_coordinator {
            (
                "$txn-coordinator".to_string(),
                vec!["amqp:local-transactions".to_string()],
            )
        } else {
            match broker_role {
                Role::Receiver => {
                    // Client is Sender -> broker receives and publishes into target address.
                    let addr = attach
                        .target
                        .as_ref()
                        .and_then(|t| t.address.clone())
                        .or_else(|| attach.source.as_ref().and_then(|s| s.address.clone()))
                        .unwrap_or_default();
                    let mut caps = attach
                        .target
                        .as_ref()
                        .map(|t| t.capabilities.clone())
                        .unwrap_or_default();
                    caps.extend(attach.desired_capabilities.clone());
                    (addr, caps)
                }
                Role::Sender => {
                    // Client is Receiver -> broker subscribes and sends from source address.
                    let is_dynamic = attach
                        .source
                        .as_ref()
                        .and_then(|s| s.dynamic)
                        .unwrap_or(false);
                    let addr = match attach.source.as_ref().and_then(|s| s.address.clone()) {
                        Some(a) if !a.is_empty() => a,
                        _ if is_dynamic => {
                            let dyn_addr = format!("dynamic/{}/{}", self.conn_id, local_handle);
                            let src = reply_source.get_or_insert_with(Source::default);
                            src.address = Some(dyn_addr.clone());
                            dyn_addr
                        }
                        _ => attach
                            .target
                            .as_ref()
                            .and_then(|t| t.address.clone())
                            .unwrap_or_else(|| "default".to_string()),
                    };
                    let mut caps = attach
                        .source
                        .as_ref()
                        .map(|s| s.capabilities.clone())
                        .unwrap_or_default();
                    caps.extend(attach.desired_capabilities.clone());
                    (addr, caps)
                }
            }
        };

        let initial_dc = match broker_role {
            Role::Receiver => attach.initial_delivery_count.unwrap_or(0),
            Role::Sender => 0,
        };
        let initial_credit = match broker_role {
            Role::Receiver => self.config.initial_sender_credit,
            Role::Sender => 0,
        };
        let rcv_settle_mode = attach.rcv_settle_mode.unwrap_or(ReceiverSettleMode::First);

        // Reconcile unsettled delivery tags when resuming a previously detached link.
        let mut reply_unsettled = session
            .detached_unsettled
            .remove(&attach.name)
            .unwrap_or_default();
        if !attach.unsettled.is_empty() {
            for (tag, st) in &attach.unsettled {
                if !reply_unsettled.iter().any(|(t, _)| t == tag) {
                    reply_unsettled.push((tag.clone(), st.clone()));
                }
            }
        }

        let link = LinkState {
            local_handle,
            name: attach.name.clone(),
            broker_role,
            is_coordinator,
            rcv_settle_mode,
            address: address.clone(),
            capabilities: capabilities.clone(),
            delivery_count: initial_dc,
            link_credit: initial_credit,
            in_progress: None,
        };
        session.local_to_remote.insert(local_handle, attach.handle);
        session.links_by_remote.insert(attach.handle, link);

        let snd_settle_mode = attach.snd_settle_mode.unwrap_or(SenderSettleMode::Mixed);
        let reply = Attach {
            name: attach.name.clone(),
            handle: local_handle,
            role: broker_role,
            snd_settle_mode: Some(snd_settle_mode),
            rcv_settle_mode: Some(rcv_settle_mode),
            source: reply_source,
            target: reply_target,
            coordinator: reply_coordinator,
            unsettled: reply_unsettled,
            incomplete_unsettled: None,
            initial_delivery_count: if broker_role == Role::Sender {
                Some(0)
            } else {
                None
            },
            max_message_size: if broker_role == Role::Receiver && self.config.max_message_size > 0 {
                Some(self.config.max_message_size)
            } else {
                None
            },
            offered_capabilities: Vec::new(),
            desired_capabilities: Vec::new(),
            properties: Vec::new(),
        };
        self.send_frame(&Frame::amqp(
            local_channel,
            Performative::Attach(Box::new(reply)),
        ))
        .await?;

        match broker_role {
            Role::Receiver => {
                if !is_coordinator {
                    self.router
                        .send(RouterCommand::RegisterSenderLink {
                            conn_id: self.conn_id,
                            channel,
                            local_handle,
                            link_name: attach.name,
                            address,
                            capabilities,
                            link_credit: initial_credit,
                            delivery_count: initial_dc,
                        })
                        .await;
                }
                // Immediately grant link credit so the client sender / txn controller can transmit.
                self.send_link_flow(channel, local_handle, false).await?;
            }
            Role::Sender => {
                let source_filter = attach
                    .source
                    .as_ref()
                    .map(|s| s.filter.clone())
                    .unwrap_or_default();
                self.router
                    .send(RouterCommand::Subscribe {
                        key: SubscriberKey {
                            conn_id: self.conn_id,
                            channel,
                            local_handle,
                        },
                        link_name: attach.name,
                        address,
                        capabilities,
                        source_filter,
                        snd_settle_mode,
                        conn_tx: cmd_tx.clone(),
                    })
                    .await;
            }
        }
        Ok(())
    }

    async fn on_flow(&mut self, channel: u16, flow: Flow) -> Result<(), String> {
        let (credit_update, echo_handle) = {
            let Some(session) = self.sessions.get_mut(&channel) else {
                return Err(format!("FLOW on unknown channel {channel}"));
            };
            let remote_next_in = flow.next_incoming_id.unwrap_or(0);
            let remote_limit = remote_next_in.wrapping_add(flow.incoming_window);
            let avail = remote_limit.wrapping_sub(session.next_outgoing_id) as i32;
            session.remote_incoming_window = avail.max(0) as u32;

            let mut credit_update = None;
            let mut echo_handle = None;
            if let Some(remote_handle) = flow.handle {
                if let Some(link) = session.links_by_remote.get_mut(&remote_handle) {
                    echo_handle = Some(link.local_handle);
                    if link.broker_role == Role::Sender {
                        let drain = flow.drain.unwrap_or(false);
                        if let Some(lc) = flow.link_credit {
                            let peer_dc = flow.delivery_count.unwrap_or(0);
                            let link_limit = peer_dc.wrapping_add(lc);
                            let diff = link_limit.wrapping_sub(link.delivery_count) as i32;
                            let new_credit = diff.max(0) as u32;
                            link.link_credit = new_credit;
                            credit_update = Some((
                                SubscriberKey {
                                    conn_id: self.conn_id,
                                    channel,
                                    local_handle: link.local_handle,
                                },
                                new_credit,
                                drain,
                            ));
                        } else if drain {
                            credit_update = Some((
                                SubscriberKey {
                                    conn_id: self.conn_id,
                                    channel,
                                    local_handle: link.local_handle,
                                },
                                link.link_credit,
                                true,
                            ));
                        }
                    }
                }
            }
            (credit_update, echo_handle)
        };

        self.sync_session_window(channel).await;
        self.flush_pending_transfers(channel).await?;

        if let Some((key, credit, drain)) = credit_update {
            self.router
                .send(RouterCommand::UpdateCredit { key, credit, drain })
                .await;
        }

        if flow.echo == Some(true) {
            if let Some(lh) = echo_handle {
                self.send_link_flow(channel, lh, false).await?;
            } else {
                self.send_session_flow(channel).await?;
            }
        }
        Ok(())
    }

    async fn on_transfer(
        &mut self,
        channel: u16,
        transfer: Transfer,
        payload: Bytes,
    ) -> Result<(), String> {
        let (completed, oversized_detach, replenish_link, replenish_session) = {
            let Some(session) = self.sessions.get_mut(&channel) else {
                return Err(format!("TRANSFER on unknown channel {channel}"));
            };
            session.next_incoming_id = session.next_incoming_id.wrapping_add(1);
            session.incoming_window = session.incoming_window.saturating_sub(1);

            let replenish_session =
                if session.incoming_window < self.config.initial_incoming_window / 2 {
                    session.incoming_window = self.config.initial_incoming_window;
                    true
                } else {
                    false
                };

            let Some(link) = session.links_by_remote.get_mut(&transfer.handle) else {
                return Err(format!("TRANSFER on unknown handle {}", transfer.handle));
            };

            if transfer.aborted == Some(true) {
                link.in_progress = None;
                (None, None, None, replenish_session)
            } else {
                let max_msg = self.config.max_message_size as usize;
                let current_len = link.in_progress.as_ref().map_or(0, |p| p.buf.len());
                if max_msg > 0 && current_len.saturating_add(payload.len()) > max_msg {
                    let local_channel = session.local_channel;
                    let removed = session.links_by_remote.remove(&transfer.handle);
                    if let Some(rm) = removed {
                        session.local_to_remote.remove(&rm.local_handle);
                        (
                            None,
                            Some((local_channel, rm.local_handle)),
                            None,
                            replenish_session,
                        )
                    } else {
                        (None, None, None, replenish_session)
                    }
                } else {
                    match link.in_progress.as_mut() {
                        Some(existing) => {
                            existing.buf.extend_from_slice(&payload);
                        }
                        None => {
                            let did = transfer.delivery_id.ok_or_else(|| {
                                "missing delivery-id on first transfer frame".to_string()
                            })?;
                            let mut buf = BytesMut::with_capacity(payload.len());
                            buf.extend_from_slice(&payload);
                            link.in_progress = Some(InProgressTransfer {
                                delivery_id: did,
                                delivery_tag: transfer.delivery_tag.clone(),
                                settled: transfer.settled.unwrap_or(false),
                                state: transfer.state.clone(),
                                buf,
                            });
                        }
                    }

                    if transfer.more == Some(true) {
                        (None, None, None, replenish_session)
                    } else {
                        let finished = link.in_progress.take().expect("in progress");
                        link.delivery_count = link.delivery_count.wrapping_add(1);
                        link.link_credit = link.link_credit.saturating_sub(1);

                        let replenish_link =
                            if link.link_credit < self.config.initial_sender_credit / 2 {
                                link.link_credit = self.config.initial_sender_credit;
                                Some(link.local_handle)
                            } else {
                                None
                            };

                        let mut target_addr = link.address.clone();
                        let full_payload = finished.buf.freeze();
                        if !link.is_coordinator && target_addr.is_empty() {
                            // Anonymous relay: route using Message.properties.to.
                            if let Ok(msg) = Message::decode(&full_payload) {
                                if let Some(to) = msg.properties.and_then(|p| p.to) {
                                    target_addr = to;
                                }
                            }
                        }

                        let link_flow_sync =
                            (link.local_handle, link.link_credit, link.delivery_count);
                        (
                            Some((
                                finished.delivery_id,
                                finished.delivery_tag,
                                finished.settled,
                                finished.state,
                                link.is_coordinator,
                                target_addr,
                                link.capabilities.clone(),
                                full_payload,
                                session.local_channel,
                                link_flow_sync,
                            )),
                            None,
                            replenish_link,
                            replenish_session,
                        )
                    }
                }
            }
        };

        if let Some((local_channel, local_handle)) = oversized_detach {
            self.router
                .send(RouterCommand::UnregisterSenderLink {
                    conn_id: self.conn_id,
                    channel,
                    local_handle,
                })
                .await;
            let detach = Detach {
                handle: local_handle,
                closed: Some(true),
                error: Some(AmqpError::new(
                    "amqp:link:message-size-exceeded",
                    format!(
                        "message exceeds max_message_size ({} bytes)",
                        self.config.max_message_size
                    ),
                )),
            };
            self.send_frame(&Frame::amqp(local_channel, Performative::Detach(detach)))
                .await?;
            return Ok(());
        }

        if let Some((
            delivery_id,
            _delivery_tag,
            settled,
            transfer_state,
            is_coordinator,
            address,
            capabilities,
            full_payload,
            local_channel,
            (lh, lc, dc),
        )) = completed
        {
            if is_coordinator {
                self.handle_txn_coordinator_transfer(local_channel, delivery_id, &full_payload)
                    .await?;
            } else {
                self.inbound_transfer_count += 1;
                if let Some(limit) = self.config.inject_disconnect_after {
                    if limit > 0 && self.inbound_transfer_count >= limit {
                        return self
                            .close_with_error(
                                "amqp:connection:forced",
                                &format!(
                                    "fault-injected disconnect after {limit} inbound transfer(s)"
                                ),
                            )
                            .await;
                    }
                }

                self.router
                    .send(RouterCommand::UpdateInboundLinkFlow {
                        conn_id: self.conn_id,
                        channel,
                        local_handle: lh,
                        link_credit: lc,
                        delivery_count: dc,
                    })
                    .await;

                // Optional fault-injection: drop/reject inbound deliveries at configured rate.
                if self.should_inject_drop() {
                    if !settled {
                        let disp = Disposition {
                            role: Role::Receiver,
                            first: delivery_id,
                            last: Some(delivery_id),
                            settled: Some(true),
                            state: Some(DeliveryState::Rejected {
                                error: Some(AmqpError::new(
                                    "amqp:internal-error",
                                    "fault-injected message drop",
                                )),
                            }),
                            batchable: None,
                        };
                        self.send_frame(&Frame::amqp(
                            local_channel,
                            Performative::Disposition(disp),
                        ))
                        .await?;
                    }
                } else if let Some(DeliveryState::Transactional { txn_id, .. }) = transfer_state {
                    let reply_state = if let Some(txn) = self.active_txns.get_mut(&txn_id) {
                        if !address.is_empty() {
                            txn.publishes.push(StagedPublish {
                                address,
                                capabilities,
                                payload: full_payload,
                                settled,
                            });
                        }
                        DeliveryState::Transactional {
                            txn_id,
                            outcome: Some(Box::new(DeliveryState::Accepted)),
                        }
                    } else {
                        DeliveryState::Rejected {
                            error: Some(AmqpError::new(
                                "amqp:transaction:unknown-id",
                                "unknown transaction id",
                            )),
                        }
                    };
                    if !settled {
                        let disp = Disposition {
                            role: Role::Receiver,
                            first: delivery_id,
                            last: Some(delivery_id),
                            settled: Some(true),
                            state: Some(reply_state),
                            batchable: None,
                        };
                        self.send_frame(&Frame::amqp(
                            local_channel,
                            Performative::Disposition(disp),
                        ))
                        .await?;
                    }
                } else {
                    if !address.is_empty() {
                        self.router
                            .send(RouterCommand::Publish {
                                conn_id: self.conn_id,
                                address,
                                capabilities,
                                payload: full_payload,
                                settled,
                            })
                            .await;
                    }
                    if !settled {
                        if self.config.inject_delay_ms > 0 {
                            tokio::time::sleep(Duration::from_millis(self.config.inject_delay_ms))
                                .await;
                        }
                        let disp = Disposition {
                            role: Role::Receiver,
                            first: delivery_id,
                            last: Some(delivery_id),
                            settled: Some(true),
                            state: Some(DeliveryState::Accepted),
                            batchable: None,
                        };
                        self.send_frame(&Frame::amqp(
                            local_channel,
                            Performative::Disposition(disp),
                        ))
                        .await?;
                    }
                }
            }
        }

        if let Some(lh) = replenish_link {
            self.send_link_flow(channel, lh, false).await?;
        } else if replenish_session {
            self.send_session_flow(channel).await?;
        }
        Ok(())
    }

    fn should_inject_drop(&self) -> bool {
        let rate = self.config.inject_drop_rate;
        if rate <= 0.0 {
            return false;
        }
        if rate >= 1.0 {
            return true;
        }
        // Deterministic, dependency-free hash in [0.0, 1.0) per (conn_id, transfer_count).
        let x = self
            .conn_id
            .wrapping_mul(0x9e37_79b9_7f4a_7c15)
            .wrapping_add(
                self.inbound_transfer_count
                    .wrapping_mul(0xbf58_476d_1ce4_e5b9),
            );
        let mixed = (x ^ (x >> 30)).wrapping_mul(0x94d0_49bb_1331_11eb);
        let frac = ((mixed ^ (mixed >> 31)) % 10_000) as f64 / 10_000.0;
        frac < rate
    }

    async fn handle_txn_coordinator_transfer(
        &mut self,
        local_channel: u16,
        delivery_id: u32,
        payload: &[u8],
    ) -> Result<(), String> {
        let outcome = match Message::decode(payload) {
            Ok(Message {
                body: MessageBody::AmqpValue(val),
                ..
            }) => match TxnCommand::from_value(&val) {
                Ok(TxnCommand::Declare(_decl)) => {
                    let seq = self.next_txn_seq;
                    self.next_txn_seq += 1;
                    let mut id = Vec::with_capacity(12);
                    id.extend_from_slice(&(self.conn_id as u32).to_be_bytes());
                    id.extend_from_slice(&seq.to_be_bytes());
                    let txn_id = Bytes::from(id);
                    self.active_txns
                        .insert(txn_id.clone(), ActiveTransaction::default());
                    DeliveryState::Declared { txn_id }
                }
                Ok(TxnCommand::Discharge(disch)) => {
                    if let Some(txn) = self.active_txns.remove(&disch.txn_id) {
                        if disch.fail == Some(true) {
                            // Rollback: drop staged publishes and release staged settlements.
                            for st in txn.settlements {
                                self.router
                                    .send(RouterCommand::Settle {
                                        key: st.key,
                                        internal_id: st.internal_id,
                                        state: DeliveryState::Released,
                                    })
                                    .await;
                                if st.needs_second_settle {
                                    let confirm = Disposition {
                                        role: Role::Sender,
                                        first: st.delivery_id,
                                        last: Some(st.delivery_id),
                                        settled: Some(true),
                                        state: Some(DeliveryState::Released),
                                        batchable: None,
                                    };
                                    self.send_frame(&Frame::amqp(
                                        st.local_channel,
                                        Performative::Disposition(confirm),
                                    ))
                                    .await?;
                                }
                            }
                        } else {
                            // Commit: atomically publish staged messages and settle staged deliveries.
                            for p in txn.publishes {
                                self.router
                                    .send(RouterCommand::Publish {
                                        conn_id: self.conn_id,
                                        address: p.address,
                                        capabilities: p.capabilities,
                                        payload: p.payload,
                                        settled: p.settled,
                                    })
                                    .await;
                            }
                            for st in txn.settlements {
                                let final_state = st.outcome.clone();
                                self.router
                                    .send(RouterCommand::Settle {
                                        key: st.key,
                                        internal_id: st.internal_id,
                                        state: final_state.clone(),
                                    })
                                    .await;
                                if st.needs_second_settle {
                                    let confirm = Disposition {
                                        role: Role::Sender,
                                        first: st.delivery_id,
                                        last: Some(st.delivery_id),
                                        settled: Some(true),
                                        state: Some(final_state),
                                        batchable: None,
                                    };
                                    self.send_frame(&Frame::amqp(
                                        st.local_channel,
                                        Performative::Disposition(confirm),
                                    ))
                                    .await?;
                                }
                            }
                        }
                        DeliveryState::Accepted
                    } else {
                        DeliveryState::Rejected {
                            error: Some(AmqpError::new(
                                "amqp:transaction:unknown-id",
                                "unknown transaction id",
                            )),
                        }
                    }
                }
                Err(e) => DeliveryState::Rejected {
                    error: Some(AmqpError::new("amqp:decode-error", e.to_string())),
                },
            },
            _ => DeliveryState::Rejected {
                error: Some(AmqpError::new(
                    "amqp:decode-error",
                    "expected Declare or Discharge AmqpValue on coordinator link",
                )),
            },
        };

        let disp = Disposition {
            role: Role::Receiver,
            first: delivery_id,
            last: Some(delivery_id),
            settled: Some(true),
            state: Some(outcome),
            batchable: None,
        };
        self.send_frame(&Frame::amqp(local_channel, Performative::Disposition(disp)))
            .await
    }

    async fn on_disposition(&mut self, channel: u16, disp: Disposition) -> Result<(), String> {
        if disp.role != Role::Receiver {
            return Ok(());
        }
        let Some(state) = disp.state else {
            return Ok(());
        };
        let last = disp.last.unwrap_or(disp.first);
        if last < disp.first {
            return Ok(());
        }
        let peer_settled = disp.settled.unwrap_or(false);

        let (local_channel, matched): (u16, Vec<(u32, u32, u64, bool)>) = {
            let Some(session) = self.sessions.get_mut(&channel) else {
                return Ok(());
            };
            let local_ch = session.local_channel;
            let ids: Vec<u32> = if last - disp.first <= 1024 {
                (disp.first..=last)
                    .filter(|id| session.delivery_id_map.contains_key(id))
                    .collect()
            } else {
                session
                    .delivery_id_map
                    .keys()
                    .copied()
                    .filter(|&id| id >= disp.first && id <= last)
                    .collect()
            };
            let remove = peer_settled || !matches!(state, DeliveryState::Received { .. });
            let mut out = Vec::with_capacity(ids.len());
            for did in ids {
                let entry = if remove {
                    session.delivery_id_map.remove(&did)
                } else {
                    session.delivery_id_map.get(&did).cloned()
                };
                if let Some((local_handle, internal_id, _tag)) = entry {
                    let is_second = session
                        .local_to_remote
                        .get(&local_handle)
                        .and_then(|rh| session.links_by_remote.get(rh))
                        .is_some_and(|l| l.rcv_settle_mode == ReceiverSettleMode::Second);
                    let needs_second_settle = !peer_settled && is_second;
                    out.push((did, local_handle, internal_id, needs_second_settle));
                }
            }
            (local_ch, out)
        };

        if let DeliveryState::Transactional { txn_id, outcome } = state {
            let inner = outcome.map(|b| *b).unwrap_or(DeliveryState::Accepted);
            if let Some(txn) = self.active_txns.get_mut(&txn_id) {
                for (did, local_handle, internal_id, needs_second_settle) in matched {
                    txn.settlements.push(StagedSettlement {
                        key: SubscriberKey {
                            conn_id: self.conn_id,
                            channel,
                            local_handle,
                        },
                        internal_id,
                        outcome: inner.clone(),
                        local_channel,
                        delivery_id: did,
                        needs_second_settle,
                    });
                }
            }
            return Ok(());
        }

        for (did, local_handle, internal_id, needs_second_settle) in matched {
            self.router
                .send(RouterCommand::Settle {
                    key: SubscriberKey {
                        conn_id: self.conn_id,
                        channel,
                        local_handle,
                    },
                    internal_id,
                    state: state.clone(),
                })
                .await;
            if needs_second_settle {
                let confirm = Disposition {
                    role: Role::Sender,
                    first: did,
                    last: Some(did),
                    settled: Some(true),
                    state: Some(state.clone()),
                    batchable: None,
                };
                self.send_frame(&Frame::amqp(
                    local_channel,
                    Performative::Disposition(confirm),
                ))
                .await?;
            }
        }
        Ok(())
    }

    async fn on_detach(&mut self, channel: u16, detach: Detach) -> Result<(), String> {
        let removed = {
            let Some(session) = self.sessions.get_mut(&channel) else {
                return Ok(());
            };
            let local_channel = session.local_channel;
            if let Some(link) = session.links_by_remote.remove(&detach.handle) {
                session.local_to_remote.remove(&link.local_handle);
                // If non-closing Detach (closed != Some(true)), save unsettled tags for resume.
                if detach.closed != Some(true) {
                    let saved: Vec<(Bytes, DeliveryState)> = session
                        .delivery_id_map
                        .values()
                        .filter(|(lh, _, _)| *lh == link.local_handle)
                        .map(|(_, _, tag)| {
                            (
                                tag.clone(),
                                DeliveryState::Received {
                                    section_number: 0,
                                    section_offset: 0,
                                },
                            )
                        })
                        .collect();
                    if !saved.is_empty() {
                        session.detached_unsettled.insert(link.name.clone(), saved);
                    }
                } else {
                    session.detached_unsettled.remove(&link.name);
                }
                session
                    .delivery_id_map
                    .retain(|_, (lh, _, _)| *lh != link.local_handle);
                Some((local_channel, link))
            } else {
                None
            }
        };

        if let Some((local_channel, link)) = removed {
            match link.broker_role {
                Role::Sender => {
                    self.router
                        .send(RouterCommand::Unsubscribe {
                            key: SubscriberKey {
                                conn_id: self.conn_id,
                                channel,
                                local_handle: link.local_handle,
                            },
                        })
                        .await;
                }
                Role::Receiver => {
                    self.router
                        .send(RouterCommand::UnregisterSenderLink {
                            conn_id: self.conn_id,
                            channel,
                            local_handle: link.local_handle,
                        })
                        .await;
                }
            }
            let reply = Detach {
                handle: link.local_handle,
                closed: detach.closed,
                error: None,
            };
            self.send_frame(&Frame::amqp(local_channel, Performative::Detach(reply)))
                .await?;
        }
        Ok(())
    }

    async fn on_end(&mut self, channel: u16) -> Result<(), String> {
        if let Some(session) = self.sessions.remove(&channel) {
            for link in session.links_by_remote.values() {
                match link.broker_role {
                    Role::Sender => {
                        self.router
                            .send(RouterCommand::Unsubscribe {
                                key: SubscriberKey {
                                    conn_id: self.conn_id,
                                    channel,
                                    local_handle: link.local_handle,
                                },
                            })
                            .await;
                    }
                    Role::Receiver => {
                        self.router
                            .send(RouterCommand::UnregisterSenderLink {
                                conn_id: self.conn_id,
                                channel,
                                local_handle: link.local_handle,
                            })
                            .await;
                    }
                }
            }
            self.send_frame(&Frame::amqp(
                session.local_channel,
                Performative::End(End { error: None }),
            ))
            .await?;
        }
        Ok(())
    }

    async fn on_close(&mut self) -> Result<(), String> {
        self.send_frame(&Frame::amqp(0, Performative::Close(Close { error: None })))
            .await?;
        self.closed = true;
        Ok(())
    }

    async fn handle_conn_command(&mut self, cmd: ConnCommand) -> Result<(), String> {
        match cmd {
            ConnCommand::Deliver {
                channel,
                local_handle,
                internal_id,
                payload,
                settled,
            } => {
                self.enqueue_delivery(channel, local_handle, internal_id, payload, settled)
                    .await
            }
            ConnCommand::DrainComplete {
                channel,
                local_handle,
                delivery_count,
            } => {
                let defer = if let Some(session) = self.sessions.get_mut(&channel) {
                    if !session.pending_transfers.is_empty() {
                        session
                            .pending_drains
                            .push_back((local_handle, delivery_count));
                        true
                    } else {
                        if let Some(&remote_h) = session.local_to_remote.get(&local_handle) {
                            if let Some(link) = session.links_by_remote.get_mut(&remote_h) {
                                link.delivery_count = delivery_count;
                                link.link_credit = 0;
                            }
                        }
                        false
                    }
                } else {
                    return Ok(());
                };
                if !defer {
                    self.send_link_flow(channel, local_handle, true).await?;
                }
                Ok(())
            }
        }
    }

    async fn enqueue_delivery(
        &mut self,
        channel: u16,
        local_handle: u32,
        internal_id: u64,
        payload: Bytes,
        settled: bool,
    ) -> Result<(), String> {
        let max_frame = self.negotiated_max_frame_size as usize;
        {
            let Some(session) = self.sessions.get_mut(&channel) else {
                return Ok(());
            };
            let Some(&remote_h) = session.local_to_remote.get(&local_handle) else {
                return Ok(());
            };
            let Some(link) = session.links_by_remote.get_mut(&remote_h) else {
                return Ok(());
            };
            link.delivery_count = link.delivery_count.wrapping_add(1);
            link.link_credit = link.link_credit.saturating_sub(1);

            let delivery_id = session.next_delivery_id;
            session.next_delivery_id = session.next_delivery_id.wrapping_add(1);
            let delivery_tag = Bytes::copy_from_slice(&delivery_id.to_be_bytes());
            if !settled {
                session.delivery_id_map.insert(
                    delivery_id,
                    (local_handle, internal_id, delivery_tag.clone()),
                );
            }

            let first_header = Transfer {
                handle: local_handle,
                delivery_id: Some(delivery_id),
                delivery_tag: Some(delivery_tag.clone()),
                message_format: Some(0),
                settled: Some(settled),
                more: Some(true),
                ..Default::default()
            };
            let first_overhead = Frame::transfer_overhead(&first_header)
                .map_err(|e| format!("transfer overhead error: {e}"))?;
            let first_cap = max_frame.saturating_sub(first_overhead).max(1);

            if payload.len() <= first_cap {
                let transfer = Transfer {
                    more: Some(false),
                    ..first_header
                };
                session.pending_transfers.push_back(Frame::transfer(
                    session.local_channel,
                    transfer,
                    payload,
                ));
            } else {
                let cont_header = Transfer {
                    handle: local_handle,
                    more: Some(true),
                    ..Default::default()
                };
                let cont_overhead = Frame::transfer_overhead(&cont_header)
                    .map_err(|e| format!("transfer overhead error: {e}"))?;
                let cont_cap = max_frame.saturating_sub(cont_overhead).max(1);

                let first_chunk = payload.slice(..first_cap);
                session.pending_transfers.push_back(Frame::transfer(
                    session.local_channel,
                    first_header,
                    first_chunk,
                ));

                let mut offset = first_cap;
                while offset < payload.len() {
                    let end = (offset + cont_cap).min(payload.len());
                    let is_last = end == payload.len();
                    let chunk = payload.slice(offset..end);
                    let transfer = Transfer {
                        handle: local_handle,
                        more: Some(!is_last),
                        ..Default::default()
                    };
                    session.pending_transfers.push_back(Frame::transfer(
                        session.local_channel,
                        transfer,
                        chunk,
                    ));
                    offset = end;
                }
            }
        }

        self.flush_pending_transfers(channel).await
    }

    async fn flush_pending_transfers(&mut self, channel: u16) -> Result<(), String> {
        let mut to_send = Vec::new();
        let mut ready_drains = Vec::new();
        if let Some(session) = self.sessions.get_mut(&channel) {
            while session.remote_incoming_window > 0 {
                let Some(frame) = session.pending_transfers.pop_front() else {
                    break;
                };
                session.next_outgoing_id = session.next_outgoing_id.wrapping_add(1);
                session.remote_incoming_window -= 1;
                to_send.push(frame);
            }
            if session.pending_transfers.is_empty() {
                while let Some((lh, dc)) = session.pending_drains.pop_front() {
                    if let Some(&remote_h) = session.local_to_remote.get(&lh) {
                        if let Some(link) = session.links_by_remote.get_mut(&remote_h) {
                            link.delivery_count = dc;
                            link.link_credit = 0;
                        }
                    }
                    ready_drains.push(lh);
                }
            }
        }
        for frame in to_send {
            if self.config.inject_delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(self.config.inject_delay_ms)).await;
            }
            self.send_frame(&frame).await?;
        }
        for lh in ready_drains {
            self.send_link_flow(channel, lh, true).await?;
        }
        if !self.sessions.is_empty() {
            self.sync_session_window(channel).await;
        }
        Ok(())
    }

    async fn send_session_flow(&mut self, channel: u16) -> Result<(), String> {
        let frame = {
            let Some(session) = self.sessions.get(&channel) else {
                return Ok(());
            };
            Frame::amqp(
                session.local_channel,
                Performative::Flow(Flow {
                    next_incoming_id: Some(session.next_incoming_id),
                    incoming_window: session.incoming_window,
                    next_outgoing_id: session.next_outgoing_id,
                    outgoing_window: session.outgoing_window,
                    ..Default::default()
                }),
            )
        };
        self.send_frame(&frame).await
    }

    async fn send_link_flow(
        &mut self,
        channel: u16,
        local_handle: u32,
        drain: bool,
    ) -> Result<(), String> {
        let frame = {
            let Some(session) = self.sessions.get(&channel) else {
                return Ok(());
            };
            let Some(&remote_h) = session.local_to_remote.get(&local_handle) else {
                return Ok(());
            };
            let Some(link) = session.links_by_remote.get(&remote_h) else {
                return Ok(());
            };
            Frame::amqp(
                session.local_channel,
                Performative::Flow(Flow {
                    next_incoming_id: Some(session.next_incoming_id),
                    incoming_window: session.incoming_window,
                    next_outgoing_id: session.next_outgoing_id,
                    outgoing_window: session.outgoing_window,
                    handle: Some(local_handle),
                    delivery_count: Some(link.delivery_count),
                    link_credit: Some(link.link_credit),
                    available: if drain { Some(0) } else { None },
                    drain: if drain { Some(true) } else { None },
                    echo: Some(false),
                    properties: Vec::new(),
                }),
            )
        };
        self.send_frame(&frame).await
    }

    async fn sync_session_window(&self, channel: u16) {
        if let Some(session) = self.sessions.get(&channel) {
            self.router
                .send(RouterCommand::UpdateSessionWindow {
                    conn_id: self.conn_id,
                    channel,
                    incoming_window: session.incoming_window,
                    outgoing_window: session.outgoing_window,
                    remote_incoming_window: session.remote_incoming_window,
                })
                .await;
        }
    }

    fn resolve_frame_address(&self, channel: u16, perf: &Performative) -> Option<String> {
        match perf {
            Performative::Attach(a) => a
                .target
                .as_ref()
                .and_then(|t| t.address.clone())
                .or_else(|| a.source.as_ref().and_then(|s| s.address.clone())),
            Performative::Transfer(t) => self
                .sessions
                .get(&channel)
                .and_then(|s| s.links_by_remote.get(&t.handle))
                .map(|l| l.address.clone())
                .filter(|s| !s.is_empty()),
            Performative::Flow(f) => f.handle.and_then(|h| {
                self.sessions
                    .get(&channel)
                    .and_then(|s| s.links_by_remote.get(&h))
                    .map(|l| l.address.clone())
                    .filter(|s| !s.is_empty())
            }),
            Performative::Detach(d) => self
                .sessions
                .get(&channel)
                .and_then(|s| s.links_by_remote.get(&d.handle))
                .map(|l| l.address.clone())
                .filter(|s| !s.is_empty()),
            _ => None,
        }
    }

    fn observe_frame(
        &self,
        direction: Direction,
        frame: &Frame,
        size_bytes: usize,
        address: Option<String>,
        payload: Option<Bytes>,
    ) {
        let (channel, frame_name, summary, inferred_addr, inferred_payload) = match frame {
            Frame::Sasl(sf) => (
                0u16,
                sf.name().to_string(),
                summarize_sasl_frame(sf),
                None,
                None,
            ),
            Frame::Amqp { channel, body } => match body {
                AmqpFrameBody::Empty => (
                    *channel,
                    "HEARTBEAT".to_string(),
                    "empty frame".to_string(),
                    None,
                    None,
                ),
                AmqpFrameBody::Performative {
                    performative,
                    payload: p,
                } => {
                    let sum = summarize_performative(performative, p.len());
                    let addr = address.or_else(|| {
                        if direction == Direction::Out {
                            match performative.as_ref() {
                                Performative::Transfer(t) => self
                                    .sessions
                                    .get(channel)
                                    .and_then(|s| {
                                        s.local_to_remote
                                            .get(&t.handle)
                                            .and_then(|rh| s.links_by_remote.get(rh))
                                    })
                                    .map(|l| l.address.clone()),
                                _ => None,
                            }
                        } else {
                            None
                        }
                    });
                    let pl = payload.or_else(|| if p.is_empty() { None } else { Some(p.clone()) });
                    (*channel, performative.name().to_string(), sum, addr, pl)
                }
            },
        };

        self.event_bus.emit(EventKind::FrameObserved {
            conn_id: self.conn_id,
            direction,
            channel,
            frame_name,
            summary,
            size_bytes,
            address: inferred_addr,
            payload: inferred_payload,
        });
    }
}

fn summarize_performative(perf: &Performative, payload_len: usize) -> String {
    match perf {
        Performative::Open(o) => format!(
            "container='{}' max_frame={:?} idle={:?}ms",
            o.container_id, o.max_frame_size, o.idle_time_out
        ),
        Performative::Begin(b) => format!(
            "remote_ch={:?} next_out={} in_win={} out_win={}",
            b.remote_channel, b.next_outgoing_id, b.incoming_window, b.outgoing_window
        ),
        Performative::Attach(a) => {
            let addr = a
                .target
                .as_ref()
                .and_then(|t| t.address.as_deref())
                .or_else(|| a.source.as_ref().and_then(|s| s.address.as_deref()))
                .unwrap_or("<anon>");
            format!(
                "name='{}' handle={} role={:?} addr='{}'",
                a.name, a.handle, a.role, addr
            )
        }
        Performative::Flow(f) => format!(
            "handle={:?} credit={:?} dc={:?} in_win={} drain={:?}",
            f.handle, f.link_credit, f.delivery_count, f.incoming_window, f.drain
        ),
        Performative::Transfer(t) => format!(
            "handle={} did={:?} settled={:?} more={:?} payload={}B",
            t.handle, t.delivery_id, t.settled, t.more, payload_len
        ),
        Performative::Disposition(d) => format!(
            "role={:?} range={}..={:?} settled={:?} state={}",
            d.role,
            d.first,
            d.last.unwrap_or(d.first),
            d.settled,
            d.state.as_ref().map_or("None", DeliveryState::name)
        ),
        Performative::Detach(d) => format!("handle={} closed={:?}", d.handle, d.closed),
        Performative::End(e) => format!("error={:?}", e.error.as_ref().map(|x| &x.condition)),
        Performative::Close(c) => format!("error={:?}", c.error.as_ref().map(|x| &x.condition)),
    }
}

/// Produce a safe, credential-redacted summary of any SASL frame for logs and TUI.
pub(crate) fn summarize_sasl_frame(sf: &SaslFrame) -> String {
    match sf {
        SaslFrame::Mechanisms(m) => format!("mechanisms={:?}", m.sasl_server_mechanisms),
        SaslFrame::Init(init) => {
            let resp_desc = match &init.initial_response {
                Some(b) => format!("<{}B redacted>", b.len()),
                None => "None".to_string(),
            };
            format!(
                "mechanism='{}' hostname={:?} response={resp_desc}",
                init.mechanism, init.hostname
            )
        }
        SaslFrame::Challenge(c) => format!("challenge=<{}B redacted>", c.challenge.len()),
        SaslFrame::Response(r) => format!("response=<{}B redacted>", r.response.len()),
        SaslFrame::Outcome(o) => format!("code={:?}", o.code),
    }
}
