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
use crate::http_api::bind_http_api;
use crate::router::RouterHandle;
use crate::store::MessageStore;
use crate::tls::build_tls_acceptor;
use crate::ws::accept_amqp_websocket;

/// Running broker handle returned by [`BrokerServer::start`], ideal for tests and CLI.
pub struct RunningBroker {
    pub local_addr: SocketAddr,
    pub ws_local_addr: Option<SocketAddr>,
    pub http_local_addr: Option<SocketAddr>,
    pub tls_enabled: bool,
    pub recovered_messages: usize,
    pub router: RouterHandle,
    pub event_bus: EventBus,
    shutdown_tx: Option<oneshot::Sender<()>>,
    join_handles: Vec<tokio::task::JoinHandle<()>>,
}

impl RunningBroker {
    pub async fn shutdown(mut self) {
        if let Some(tx) = self.shutdown_tx.take() {
            let _ = tx.send(());
        }
        for h in self.join_handles {
            let _ = h.await;
        }
    }
}

pub struct BrokerServer;

impl BrokerServer {
    /// Bind TCP (or TLS), optional WebSockets, and optional HTTP management listeners.
    pub async fn start(config: BrokerConfig) -> Result<RunningBroker> {
        let tls_acceptor = match &config.tls {
            Some(tls_cfg) => Some(build_tls_acceptor(tls_cfg)?),
            None => None,
        };
        let tls_enabled = tls_acceptor.is_some();

        let (store, recovered) = match &config.data_dir {
            Some(dir) => {
                let (s, rec) = MessageStore::open(dir)?;
                (Some(s), rec)
            }
            None => (None, Vec::new()),
        };
        let recovered_messages = recovered.len();

        let listener = TcpListener::bind(config.listen).await?;
        let local_addr = listener.local_addr()?;

        let ws_listener = match config.ws_listen {
            Some(addr) => Some(TcpListener::bind(addr).await?),
            None => None,
        };
        let ws_local_addr = ws_listener.as_ref().map(|l| l.local_addr()).transpose()?;

        let event_bus = EventBus::default();
        let router = RouterHandle::spawn_with_store(
            event_bus.clone(),
            config.max_delivery_count,
            store,
            recovered,
        );
        let http_listen = config.http_listen;
        let config = Arc::new(config);
        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let (shutdown_bcast, _) = tokio::sync::broadcast::channel::<()>(1);
        let shutdown_bcast_fwd = shutdown_bcast.clone();
        tokio::spawn(async move {
            let _ = shutdown_rx.await;
            let _ = shutdown_bcast_fwd.send(());
        });

        let next_conn_id = Arc::new(AtomicU64::new(1));
        let mut join_handles = Vec::new();

        let http_local_addr = match http_listen {
            Some(addr) => {
                let (bound, handle) =
                    bind_http_api(addr, router.clone(), shutdown_bcast.subscribe()).await?;
                join_handles.push(handle);
                Some(bound)
            }
            None => None,
        };

        // Main AMQP/AMQPS TCP accept loop.
        {
            let mut sd = shutdown_bcast.subscribe();
            let cfg_all = config.clone();
            let rtr_all = router.clone();
            let bus_all = event_bus.clone();
            let id_gen = next_conn_id.clone();
            let tls_all = tls_acceptor.clone();
            join_handles.push(tokio::spawn(async move {
                info!(%local_addr, tls = tls_enabled, "AMQP 1.0 broker listening");
                loop {
                    tokio::select! {
                        _ = sd.recv() => {
                            info!("broker TCP listener shutting down");
                            break;
                        }
                        accept_res = listener.accept() => {
                            match accept_res {
                                Ok((stream, peer_addr)) => {
                                    let _ = stream.set_nodelay(true);
                                    let conn_id = id_gen.fetch_add(1, Ordering::Relaxed);
                                    let cfg = cfg_all.clone();
                                    let rtr = rtr_all.clone();
                                    let bus = bus_all.clone();
                                    let acceptor = tls_all.clone();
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
            }));
        }

        // Optional AMQP-over-WebSockets (WS / WSS) accept loop.
        if let Some(ws_listener) = ws_listener {
            let mut sd = shutdown_bcast.subscribe();
            let cfg_all = config.clone();
            let rtr_all = router.clone();
            let bus_all = event_bus.clone();
            let id_gen = next_conn_id.clone();
            let tls_all = tls_acceptor.clone();
            let ws_addr = ws_local_addr.expect("ws_local_addr present");
            join_handles.push(tokio::spawn(async move {
                info!(%ws_addr, tls = tls_enabled, "AMQP-over-WebSockets listener active");
                loop {
                    tokio::select! {
                        _ = sd.recv() => {
                            info!("broker WebSockets listener shutting down");
                            break;
                        }
                        accept_res = ws_listener.accept() => {
                            match accept_res {
                                Ok((stream, peer_addr)) => {
                                    let _ = stream.set_nodelay(true);
                                    let conn_id = id_gen.fetch_add(1, Ordering::Relaxed);
                                    let cfg = cfg_all.clone();
                                    let rtr = rtr_all.clone();
                                    let bus = bus_all.clone();
                                    let acceptor = tls_all.clone();
                                    tokio::spawn(async move {
                                        let ws_res = match acceptor {
                                            Some(acc) => match acc.accept(stream).await {
                                                Ok(tls_stream) => accept_amqp_websocket(tls_stream).await,
                                                Err(e) => Err(e.into()),
                                            },
                                            None => accept_amqp_websocket(stream).await,
                                        };
                                        match ws_res {
                                            Ok(duplex) => {
                                                run_connection(conn_id, peer_addr, duplex, cfg, rtr, bus).await;
                                            }
                                            Err(e) => {
                                                warn!(conn_id, %peer_addr, error = %e, "WebSocket AMQP handshake failed");
                                            }
                                        }
                                    });
                                }
                                Err(e) => {
                                    warn!(error = %e, "failed to accept WebSocket TCP connection");
                                }
                            }
                        }
                    }
                }
            }));
        }

        Ok(RunningBroker {
            local_addr,
            ws_local_addr,
            http_local_addr,
            tls_enabled,
            recovered_messages,
            router,
            event_bus,
            shutdown_tx: Some(shutdown_tx),
            join_handles,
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
