use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use amqp_codec::DEFAULT_MAX_FRAME_SIZE;
use anyhow::{bail, Result};

use crate::tls::TlsConfig;

/// Default maximum reassembled AMQP message size (16 MiB).
pub const DEFAULT_MAX_MESSAGE_SIZE: u64 = 16 * 1024 * 1024;

/// Runtime configuration for the AMQP 1.0 dev broker.
#[derive(Debug, Clone)]
pub struct BrokerConfig {
    pub listen: SocketAddr,
    pub ws_listen: Option<SocketAddr>,
    pub http_listen: Option<SocketAddr>,
    pub data_dir: Option<PathBuf>,
    pub container_id: String,
    pub max_frame_size: u32,
    pub max_message_size: u64,
    pub channel_max: u16,
    pub idle_time_out_ms: u32,
    pub initial_incoming_window: u32,
    pub initial_outgoing_window: u32,
    pub initial_sender_credit: u32,
    pub outbound_queue_capacity: usize,
    pub max_delivery_count: u32,
    pub users: HashMap<String, String>,
    pub tls: Option<TlsConfig>,
    pub inject_delay_ms: u64,
    pub inject_drop_rate: f64,
    pub inject_disconnect_after: Option<u64>,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:5672".parse().expect("valid default socket addr"),
            ws_listen: None,
            http_listen: None,
            data_dir: None,
            container_id: "amqp-in-rust".to_string(),
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            channel_max: 255,
            idle_time_out_ms: 60_000,
            initial_incoming_window: 2048,
            initial_outgoing_window: 2048,
            initial_sender_credit: 256,
            outbound_queue_capacity: 1024,
            max_delivery_count: 5,
            users: HashMap::new(),
            tls: None,
            inject_delay_ms: 0,
            inject_drop_rate: 0.0,
            inject_disconnect_after: None,
        }
    }
}

impl BrokerConfig {
    pub fn auth_required(&self) -> bool {
        !self.users.is_empty()
    }
}

/// Parse a `user:pass` CLI credential specification.
pub fn parse_user_spec(spec: &str) -> Result<(String, String)> {
    let Some((user, pass)) = spec.split_once(':') else {
        bail!("invalid --user format '{spec}', expected USER:PASS");
    };
    if user.is_empty() {
        bail!("invalid --user '{spec}': username cannot be empty");
    }
    Ok((user.to_string(), pass.to_string()))
}
