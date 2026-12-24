use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::Result;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tracing::{info, warn};

use crate::config::BrokerConfig;
use crate::connection::run_connection;
use crate::events::EventBus;
use crate::router::RouterHandle;
use crate::tls::build_tls_acceptor;

/// Running broker handle returned by [`BrokerServer::start`], ideal for tests and CLI.
pub struct RunningBroker {
    pub local_addr: SocketAddr,
    pub tls_enabled: bool,
    pub router: RouterHandle,
    pub event_bus: EventBus,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handle: tokio::task::JoinHandle<()>,
}

impl RunningBroker {
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        let _ = self.join_handle.await;
    }
}

pub struct BrokerServer;

impl BrokerServer {
    /// Bind the TCP (or TLS) listener and start accepting AMQP 1.0 connections in a background task.
    pub async fn start(config: BrokerConfig) -> Result<RunningBroker> {
        let tls_acceptor = match &config.tls {
            Some(tls_cfg) => Some(build_tls_acceptor(tls_cfg)?),
            None => None,
        };
        let tls_enabled = tls_acceptor.is_some();

        let listener = TcpListener::bind(config.listen).await?;
        let local_addr = listener.local_addr()?;
        let event_bus = EventBus::default();
        let router = RouterHandle::spawn(event_bus.clone(), config.max_delivery_count);
        let config = Arc::new(config);
        let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();

        let router_clone = router.clone();
        let event_bus_clone = event_bus.clone();
        let next_conn_id = Arc::new(AtomicU64::new(1));

        let join_handle = tokio::spawn(async move {
            info!(%local_addr, tls = tls_enabled, "AMQP 1.0 broker listening");
            loop {
                tokio::select! {
                    _ = &mut shutdown_rx => {
                        info!("broker shutting down");
                        break;
                    }
                    accept_res = listener.accept() => {
                        match accept_res {
                            Ok((stream, peer_addr)) => {
                                let _ = stream.set_nodelay(true);
                                let conn_id = next_conn_id.fetch_add(1, Ordering::Relaxed);
                                let cfg = config.clone();
                                let rtr = router_clone.clone();
                                let bus = event_bus_clone.clone();
                                let acceptor = tls_acceptor.clone();
                                tokio::spawn(async move {
                                    match acceptor {
                                        Some(acc) => {
                                            match accept_tls_with_autodetect(stream, acc).await {
                                                Ok(tls_stream) => {
                                                    run_connection(conn_id, peer_addr, tls_stream, cfg, rtr, bus).await;
                                                }
                                                Err(e) => {
                                                    warn!(conn_id, %peer_addr, error = %e, "TLS handshake failed");
                                                }
                                            }
                                        }
                                        None => {
                                            run_connection(conn_id, peer_addr, stream, cfg, rtr, bus).await;
                                        }
                                    }
                                });
                            }
                            Err(e) => {
                                warn!(error = %e, "failed to accept TCP connection");
                            }
                        }
                    }
                }
            }
        });

        Ok(RunningBroker {
            local_addr,
            tls_enabled,
            router,
            event_bus,
            shutdown_tx: Some(shutdown_tx),
            join_handle,
        })
    }
}

const AMQP_TLS_HEADER: [u8; 8] = [b'A', b'M', b'Q', b'P', 2, 1, 0, 0];

/// Support both direct AMQPS (TLS ClientHello immediately on connect, e.g. RabbitMQ /
/// Azure Service Bus) and AMQP 1.0 Section 5.2.1 protocol-header TLS (`AMQP\2\1\0\0`).
async fn accept_tls_with_autodetect(
    mut stream: TcpStream,
    acceptor: tokio_rustls::TlsAcceptor,
) -> Result<tokio_rustls::server::TlsStream<TcpStream>> {
    let mut peek = [0u8; 8];
    let n = stream.peek(&mut peek).await?;
    if n >= 1 && peek[0] == b'A' {
        let mut hdr = [0u8; 8];
        stream.read_exact(&mut hdr).await?;
        if hdr != AMQP_TLS_HEADER {
            anyhow::bail!("unexpected pre-TLS protocol header: {hdr:02x?}");
        }
        stream.write_all(&AMQP_TLS_HEADER).await?;
        stream.flush().await?;
    }
    let tls_stream = acceptor.accept(stream).await?;
    Ok(tls_stream)
}
