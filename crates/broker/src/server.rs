use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use anyhow::Result;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tracing::{info, warn};

use crate::config::BrokerConfig;
use crate::connection::run_connection;
use crate::events::EventBus;
use crate::router::RouterHandle;

/// Running broker handle returned by [`BrokerServer::start`], ideal for tests and CLI.
pub struct RunningBroker {
    pub local_addr: SocketAddr,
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
    /// Bind the TCP listener and start accepting AMQP 1.0 connections in a background task.
    pub async fn start(config: BrokerConfig) -> Result<RunningBroker> {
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
            info!(%local_addr, "AMQP 1.0 broker listening");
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
                                tokio::spawn(async move {
                                    run_connection(conn_id, peer_addr, stream, cfg, rtr, bus).await;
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
            router,
            event_bus,
            shutdown_tx: Some(shutdown_tx),
            join_handle,
        })
    }
}
