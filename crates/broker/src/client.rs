use std::collections::HashMap;

use amqp_codec::{
    encode_sasl_plain, AmqpFrameBody, Attach, Begin, Close, DeliveryState, Detach, Disposition,
    End, Flow, Frame, Message, Open, Performative, ProtocolHeader, Role, SaslCode, SaslFrame,
    SaslInit, SenderSettleMode, Source, Target, Transfer, DEFAULT_MAX_FRAME_SIZE,
};
use anyhow::{bail, Context, Result};
use bytes::{Bytes, BytesMut};
use rustls::pki_types::ServerName;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::tls::{build_tls_connector, ClientTlsConfig};

enum ClientStream {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl ClientStream {
    async fn write_all(&mut self, data: &[u8]) -> std::io::Result<()> {
        match self {
            ClientStream::Plain(s) => s.write_all(data).await,
            ClientStream::Tls(s) => s.write_all(data).await,
        }
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        match self {
            ClientStream::Plain(s) => s.flush().await,
            ClientStream::Tls(s) => s.flush().await,
        }
    }

    async fn read_buf(&mut self, buf: &mut BytesMut) -> std::io::Result<usize> {
        match self {
            ClientStream::Plain(s) => s.read_buf(buf).await,
            ClientStream::Tls(s) => s.read_buf(buf).await,
        }
    }
}

fn extract_host_for_sni(addr: &str) -> &str {
    if let Some(rest) = addr.strip_prefix('[') {
        if let Some((host, _)) = rest.split_once(']') {
            return host;
        }
    }
    addr.rsplit_once(':').map_or(addr, |(h, _)| h)
}

/// Lightweight built-in AMQP 1.0 client powering `amqp-in-rust send`, `recv`, and `replay`.
pub struct SimpleClient {
    stream: ClientStream,
    buf: BytesMut,
    max_frame_size: u32,
    next_outgoing_id: u32,
    next_delivery_id: u32,
    next_incoming_id: u32,
    incoming_window: u32,
    next_handle: u32,
    sender_handles: HashMap<(String, bool), u32>,
}

impl SimpleClient {
    pub async fn connect(
        addr: &str,
        container_id: &str,
        auth: Option<(&str, &str)>,
    ) -> Result<Self> {
        Self::connect_with_tls(addr, container_id, auth, None).await
    }

    pub async fn connect_with_tls(
        addr: &str,
        container_id: &str,
        auth: Option<(&str, &str)>,
        tls: Option<&ClientTlsConfig>,
    ) -> Result<Self> {
        let tcp = TcpStream::connect(addr)
            .await
            .with_context(|| format!("failed to connect to {addr}"))?;
        let _ = tcp.set_nodelay(true);

        let stream = match tls {
            Some(tls_cfg) => {
                let connector = build_tls_connector(tls_cfg)?;
                let host = tls_cfg
                    .server_name
                    .as_deref()
                    .unwrap_or_else(|| extract_host_for_sni(addr));
                let server_name = ServerName::try_from(host.to_string())
                    .map_err(|_| anyhow::anyhow!("invalid TLS server name '{host}'"))?;
                let tls_stream = connector
                    .connect(server_name, tcp)
                    .await
                    .with_context(|| format!("TLS handshake failed with {addr}"))?;
                ClientStream::Tls(Box::new(tls_stream))
            }
            None => ClientStream::Plain(tcp),
        };

        let mut client = Self {
            stream,
            buf: BytesMut::with_capacity(8192),
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            next_outgoing_id: 0,
            next_delivery_id: 0,
            next_incoming_id: 0,
            incoming_window: 2048,
            next_handle: 0,
            sender_handles: HashMap::new(),
        };

        if let Some((user, pass)) = auth {
            client.write_header(ProtocolHeader::Sasl10).await?;
            let srv = client.read_header().await?;
            if srv != ProtocolHeader::Sasl10 {
                bail!("server rejected SASL header");
            }
            let _mechs = client.read_frame().await?;
            client
                .write_frame(&Frame::sasl(SaslFrame::Init(SaslInit {
                    mechanism: "PLAIN".to_string(),
                    initial_response: Some(encode_sasl_plain(user, pass)),
                    hostname: None,
                })))
                .await?;
            match client.read_frame().await? {
                Frame::Sasl(SaslFrame::Outcome(o)) if o.code == SaslCode::Ok => {}
                Frame::Sasl(SaslFrame::Outcome(o)) => {
                    bail!("SASL authentication failed: {:?}", o.code);
                }
                other => bail!("unexpected frame during SASL: {other:?}"),
            }
        }

        client.write_header(ProtocolHeader::Amqp10).await?;
        let srv = client.read_header().await?;
        if srv != ProtocolHeader::Amqp10 {
            bail!("server rejected AMQP 1.0 header (authentication may be required)");
        }

        client
            .write_frame(&Frame::amqp(
                0,
                Performative::Open(Box::new(Open {
                    container_id: container_id.to_string(),
                    max_frame_size: Some(DEFAULT_MAX_FRAME_SIZE),
                    channel_max: Some(64),
                    idle_time_out: Some(30_000),
                    ..Default::default()
                })),
            ))
            .await?;

        match client.read_frame().await? {
            Frame::Amqp {
                body: AmqpFrameBody::Performative { performative, .. },
                ..
            } => match *performative {
                Performative::Open(o) => {
                    if let Some(mfs) = o.max_frame_size {
                        client.max_frame_size = client.max_frame_size.min(mfs);
                    }
                }
                other => bail!("expected OPEN from server, got {other:?}"),
            },
            other => bail!("expected OPEN from server, got {other:?}"),
        }

        client
            .write_frame(&Frame::amqp(
                0,
                Performative::Begin(Begin {
                    remote_channel: None,
                    next_outgoing_id: 0,
                    incoming_window: client.incoming_window,
                    outgoing_window: 2048,
                    handle_max: Some(64),
                    ..Default::default()
                }),
            ))
            .await?;

        match client.read_frame().await? {
            Frame::Amqp {
                body: AmqpFrameBody::Performative { performative, .. },
                ..
            } => match *performative {
                Performative::Begin(b) => {
                    client.next_incoming_id = b.next_outgoing_id;
                }
                other => bail!("expected BEGIN from server, got {other:?}"),
            },
            other => bail!("expected BEGIN from server, got {other:?}"),
        }

        Ok(client)
    }

    pub async fn send_message(
        &mut self,
        address: &str,
        is_topic: bool,
        message: &Message,
    ) -> Result<()> {
        self.send_messages(address, is_topic, std::slice::from_ref(message))
            .await
    }

    pub async fn send_messages(
        &mut self,
        address: &str,
        is_topic: bool,
        messages: &[Message],
    ) -> Result<()> {
        let capabilities = if is_topic {
            vec!["topic".to_string()]
        } else {
            vec!["queue".to_string()]
        };
        let mut attach = Attach::new("cli-sender", 0, Role::Sender);
        attach.snd_settle_mode = Some(SenderSettleMode::Unsettled);
        attach.target = Some(Target {
            address: Some(address.to_string()),
            capabilities,
            ..Default::default()
        });
        self.write_frame(&Frame::amqp(0, Performative::Attach(Box::new(attach))))
            .await?;

        // Wait for remote Attach and initial Flow credit.
        let mut got_attach = false;
        let mut got_credit = false;
        while !(got_attach && got_credit) {
            match self.read_frame().await? {
                Frame::Amqp {
                    body: AmqpFrameBody::Performative { performative, .. },
                    ..
                } => match *performative {
                    Performative::Attach(_) => got_attach = true,
                    Performative::Flow(f) if f.link_credit.unwrap_or(0) > 0 => got_credit = true,
                    Performative::Flow(_) => {}
                    other => bail!("unexpected frame waiting for sender credit: {other:?}"),
                },
                Frame::Amqp {
                    body: AmqpFrameBody::Empty,
                    ..
                } => {}
                other => bail!("unexpected frame waiting for sender credit: {other:?}"),
            }
        }

        for message in messages {
            let payload = message.to_bytes()?;
            self.write_transfer_and_await_ack(0, payload).await?;
        }

        self.detach_and_close().await
    }

    pub async fn receive_messages<F>(
        &mut self,
        address: &str,
        is_topic: bool,
        count: Option<u32>,
        mut on_message: F,
    ) -> Result<()>
    where
        F: FnMut(u32, Message),
    {
        let capabilities = if is_topic {
            vec!["topic".to_string()]
        } else {
            vec!["queue".to_string()]
        };
        let mut attach = Attach::new("cli-receiver", 0, Role::Receiver);
        attach.source = Some(Source {
            address: Some(address.to_string()),
            capabilities,
            ..Default::default()
        });
        self.write_frame(&Frame::amqp(0, Performative::Attach(Box::new(attach))))
            .await?;

        // Wait for broker Attach.
        loop {
            match self.read_frame().await? {
                Frame::Amqp {
                    body: AmqpFrameBody::Performative { performative, .. },
                    ..
                } => match *performative {
                    Performative::Attach(_) => break,
                    other => bail!("expected ATTACH reply, got {other:?}"),
                },
                Frame::Amqp {
                    body: AmqpFrameBody::Empty,
                    ..
                } => {}
                other => bail!("expected ATTACH reply, got {other:?}"),
            }
        }

        let initial_credit = count.unwrap_or(100);
        let mut delivery_count = 0u32;
        let mut remaining_credit = initial_credit;
        let mut frames_since_flow = 0u32;
        let window_refresh_threshold = (self.incoming_window / 2).max(1);
        self.send_credit(delivery_count, remaining_credit).await?;

        let mut received = 0u32;
        let mut in_progress: Option<(u32, bool, BytesMut)> = None;

        loop {
            if let Some(target) = count {
                if received >= target {
                    break;
                }
            }
            match self.read_frame().await? {
                Frame::Amqp {
                    body:
                        AmqpFrameBody::Performative {
                            performative,
                            payload,
                        },
                    ..
                } => match *performative {
                    Performative::Transfer(t) => {
                        self.next_incoming_id = self.next_incoming_id.wrapping_add(1);
                        frames_since_flow = frames_since_flow.saturating_add(1);
                        match in_progress.as_mut() {
                            Some(e) => {
                                e.2.extend_from_slice(&payload);
                            }
                            None => {
                                let did = t.delivery_id.unwrap_or(0);
                                let settled = t.settled.unwrap_or(false);
                                let b = BytesMut::from(payload.as_ref());
                                in_progress = Some((did, settled, b));
                            }
                        }
                        if t.more != Some(true) {
                            let (did, settled, data) = in_progress.take().expect("present");
                            delivery_count = delivery_count.wrapping_add(1);
                            remaining_credit = remaining_credit.saturating_sub(1);
                            received += 1;

                            let msg = Message::decode(&data)
                                .unwrap_or_else(|_| Message::from_bytes(data.freeze()));
                            on_message(did, msg);

                            if !settled {
                                self.write_frame(&Frame::amqp(
                                    0,
                                    Performative::Disposition(Disposition {
                                        role: Role::Receiver,
                                        first: did,
                                        last: Some(did),
                                        settled: Some(true),
                                        state: Some(DeliveryState::Accepted),
                                        batchable: None,
                                    }),
                                ))
                                .await?;
                            }

                            if count.is_none() && remaining_credit < 25 {
                                remaining_credit = 100;
                                frames_since_flow = 0;
                                self.send_credit(delivery_count, remaining_credit).await?;
                            } else if frames_since_flow >= window_refresh_threshold {
                                frames_since_flow = 0;
                                self.send_credit(delivery_count, remaining_credit).await?;
                            }
                        } else if frames_since_flow >= window_refresh_threshold {
                            frames_since_flow = 0;
                            self.send_credit(delivery_count, remaining_credit).await?;
                        }
                    }
                    Performative::Close(_) => break,
                    _ => {}
                },
                Frame::Amqp {
                    body: AmqpFrameBody::Empty,
                    ..
                } => {
                    self.write_frame(&Frame::heartbeat()).await?;
                }
                _ => {}
            }
        }

        self.detach_and_close().await
    }

    async fn send_credit(&mut self, delivery_count: u32, credit: u32) -> Result<()> {
        self.write_frame(&Frame::amqp(
            0,
            Performative::Flow(Flow {
                next_incoming_id: Some(self.next_incoming_id),
                incoming_window: self.incoming_window,
                next_outgoing_id: self.next_outgoing_id,
                outgoing_window: 2048,
                handle: Some(0),
                delivery_count: Some(delivery_count),
                link_credit: Some(credit),
                ..Default::default()
            }),
        ))
        .await
    }

    /// Send a raw pre-encoded AMQP 1.0 message payload on a persistent session,
    /// reusing or lazily attaching a sender link per `(address, is_topic)`.
    pub async fn send_raw_on_session(
        &mut self,
        address: &str,
        is_topic: bool,
        payload: Bytes,
    ) -> Result<()> {
        let key = (address.to_string(), is_topic);
        let handle = if let Some(&h) = self.sender_handles.get(&key) {
            h
        } else {
            let h = self.next_handle;
            self.next_handle = self.next_handle.wrapping_add(1);
            let capabilities = if is_topic {
                vec!["topic".to_string()]
            } else {
                vec!["queue".to_string()]
            };
            let mut attach = Attach::new(format!("cli-replay-{h}"), h, Role::Sender);
            attach.snd_settle_mode = Some(SenderSettleMode::Unsettled);
            attach.target = Some(Target {
                address: Some(address.to_string()),
                capabilities,
                ..Default::default()
            });
            self.write_frame(&Frame::amqp(0, Performative::Attach(Box::new(attach))))
                .await?;

            let mut got_attach = false;
            let mut got_credit = false;
            while !(got_attach && got_credit) {
                match self.read_frame().await? {
                    Frame::Amqp {
                        body: AmqpFrameBody::Performative { performative, .. },
                        ..
                    } => match *performative {
                        Performative::Attach(_) => got_attach = true,
                        Performative::Flow(f) if f.link_credit.unwrap_or(0) > 0 => {
                            got_credit = true
                        }
                        Performative::Flow(_) => {}
                        other => bail!("unexpected frame attaching replay sender: {other:?}"),
                    },
                    Frame::Amqp {
                        body: AmqpFrameBody::Empty,
                        ..
                    } => {}
                    other => bail!("unexpected frame attaching replay sender: {other:?}"),
                }
            }
            self.sender_handles.insert(key, h);
            h
        };

        self.write_transfer_and_await_ack(handle, payload).await
    }

    async fn write_transfer_and_await_ack(&mut self, handle: u32, payload: Bytes) -> Result<()> {
        let did = self.next_delivery_id;
        self.next_delivery_id = self.next_delivery_id.wrapping_add(1);
        let delivery_tag = Bytes::copy_from_slice(&did.to_be_bytes());
        let max_frame = self.max_frame_size as usize;

        let first_header = Transfer {
            handle,
            delivery_id: Some(did),
            delivery_tag: Some(delivery_tag),
            message_format: Some(0),
            settled: Some(false),
            more: Some(true),
            ..Default::default()
        };
        let first_overhead = Frame::transfer_overhead(&first_header)?;
        let first_cap = max_frame.saturating_sub(first_overhead).max(1);

        if payload.len() <= first_cap {
            self.next_outgoing_id = self.next_outgoing_id.wrapping_add(1);
            let transfer = Transfer {
                more: Some(false),
                ..first_header
            };
            self.write_frame(&Frame::transfer(0, transfer, payload))
                .await?;
        } else {
            let cont_header = Transfer {
                handle,
                more: Some(true),
                ..Default::default()
            };
            let cont_overhead = Frame::transfer_overhead(&cont_header)?;
            let cont_cap = max_frame.saturating_sub(cont_overhead).max(1);

            self.next_outgoing_id = self.next_outgoing_id.wrapping_add(1);
            self.write_frame(&Frame::transfer(
                0,
                first_header,
                payload.slice(..first_cap),
            ))
            .await?;

            let mut offset = first_cap;
            while offset < payload.len() {
                let end = (offset + cont_cap).min(payload.len());
                let is_last = end == payload.len();
                self.next_outgoing_id = self.next_outgoing_id.wrapping_add(1);
                let transfer = Transfer {
                    handle,
                    more: Some(!is_last),
                    ..Default::default()
                };
                self.write_frame(&Frame::transfer(0, transfer, payload.slice(offset..end)))
                    .await?;
                offset = end;
            }
        }

        loop {
            match self.read_frame().await? {
                Frame::Amqp {
                    body: AmqpFrameBody::Performative { performative, .. },
                    ..
                } => match *performative {
                    Performative::Disposition(d)
                        if d.first <= did && did <= d.last.unwrap_or(d.first) =>
                    {
                        break;
                    }
                    Performative::Flow(_) => {}
                    other => bail!("unexpected frame waiting for disposition: {other:?}"),
                },
                Frame::Amqp {
                    body: AmqpFrameBody::Empty,
                    ..
                } => {}
                other => bail!("unexpected frame waiting for disposition: {other:?}"),
            }
        }
        Ok(())
    }

    /// Gracefully detach all open sender links and close the session & connection.
    pub async fn close(&mut self) -> Result<()> {
        let handles: Vec<u32> = self.sender_handles.values().copied().collect();
        self.sender_handles.clear();
        for h in handles {
            let _ = self
                .write_frame(&Frame::amqp(
                    0,
                    Performative::Detach(Detach {
                        handle: h,
                        closed: Some(true),
                        error: None,
                    }),
                ))
                .await;
        }
        let _ = self
            .write_frame(&Frame::amqp(0, Performative::End(End { error: None })))
            .await;
        let _ = self
            .write_frame(&Frame::amqp(0, Performative::Close(Close { error: None })))
            .await;
        Ok(())
    }

    async fn detach_and_close(&mut self) -> Result<()> {
        let _ = self
            .write_frame(&Frame::amqp(
                0,
                Performative::Detach(Detach {
                    handle: 0,
                    closed: Some(true),
                    error: None,
                }),
            ))
            .await;
        let _ = self
            .write_frame(&Frame::amqp(0, Performative::End(End { error: None })))
            .await;
        let _ = self
            .write_frame(&Frame::amqp(0, Performative::Close(Close { error: None })))
            .await;
        Ok(())
    }

    async fn write_header(&mut self, hdr: ProtocolHeader) -> Result<()> {
        self.stream.write_all(&hdr.to_bytes()).await?;
        self.stream.flush().await?;
        Ok(())
    }

    async fn read_header(&mut self) -> Result<ProtocolHeader> {
        while self.buf.len() < ProtocolHeader::LEN {
            let n = self.stream.read_buf(&mut self.buf).await?;
            if n == 0 {
                bail!("EOF while reading protocol header");
            }
        }
        let hdr = ProtocolHeader::decode(&self.buf)?.expect("8 bytes available");
        let _ = self.buf.split_to(ProtocolHeader::LEN);
        Ok(hdr)
    }

    async fn write_frame(&mut self, frame: &Frame) -> Result<()> {
        let mut out = BytesMut::new();
        frame.encode(&mut out, self.max_frame_size)?;
        self.stream.write_all(&out).await?;
        self.stream.flush().await?;
        Ok(())
    }

    async fn read_frame(&mut self) -> Result<Frame> {
        loop {
            if let Some(frame) = Frame::decode(&mut self.buf, self.max_frame_size)? {
                return Ok(frame);
            }
            let n = self.stream.read_buf(&mut self.buf).await?;
            if n == 0 {
                bail!("unexpected EOF while reading AMQP frame");
            }
        }
    }
}
