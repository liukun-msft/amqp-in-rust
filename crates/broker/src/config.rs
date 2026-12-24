use std::collections::HashMap;
use std::net::SocketAddr;

use amqp_codec::DEFAULT_MAX_FRAME_SIZE;

/// Runtime configuration for the AMQP 1.0 dev broker.
#[derive(Debug, Clone)]
pub struct BrokerConfig {
    pub listen: SocketAddr,
    pub container_id: String,
    pub max_frame_size: u32,
    pub channel_max: u16,
    pub idle_time_out_ms: u32,
    pub initial_incoming_window: u32,
    pub initial_outgoing_window: u32,
    pub initial_sender_credit: u32,
    pub outbound_queue_capacity: usize,
    pub max_delivery_count: u32,
    pub users: HashMap<String, String>,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            listen: "127.0.0.1:5672".parse().expect("valid default socket addr"),
            container_id: "amqp-in-rust".to_string(),
            max_frame_size: DEFAULT_MAX_FRAME_SIZE,
            channel_max: 255,
            idle_time_out_ms: 60_000,
            initial_incoming_window: 2048,
            initial_outgoing_window: 2048,
            initial_sender_credit: 256,
            outbound_queue_capacity: 1024,
            max_delivery_count: 5,
            users: HashMap::new(),
        }
    }
}

impl BrokerConfig {
    pub fn auth_required(&self) -> bool {
        !self.users.is_empty()
    }
}
