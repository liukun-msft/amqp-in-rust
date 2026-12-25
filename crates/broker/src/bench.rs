use std::time::{Duration, Instant};

use amqp_codec::{Message, MessageProperties};
use anyhow::Result;

use crate::client::SimpleClient;
use crate::tls::ClientTlsConfig;

/// Results reported by `amqp-in-rust bench`.
#[derive(Debug, Clone)]
pub struct BenchReport {
    pub messages: u32,
    pub payload_bytes: usize,
    pub elapsed: Duration,
    pub throughput_msg_per_sec: f64,
    pub throughput_mib_per_sec: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
}

/// Run an end-to-end producer -> broker -> consumer benchmark measuring throughput and
/// per-message latency percentiles (p50 / p95 / p99).
pub async fn run_benchmark(
    addr: &str,
    queue: &str,
    messages: u32,
    payload_bytes: usize,
    auth: Option<(&str, &str)>,
    tls: Option<&ClientTlsConfig>,
) -> Result<BenchReport> {
    let count = messages.max(1);
    let body_text = "B".repeat(payload_bytes.max(1));

    let addr_recv = addr.to_string();
    let queue_recv = queue.to_string();
    let auth_recv = auth.map(|(u, p)| (u.to_string(), p.to_string()));
    let tls_recv = tls.cloned();

    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
    let recv_task = tokio::spawn(async move {
        let auth_ref = auth_recv.as_ref().map(|(u, p)| (u.as_str(), p.as_str()));
        let mut client = SimpleClient::connect_with_tls(
            &addr_recv,
            "amqp-in-rust-bench-recv",
            auth_ref,
            tls_recv.as_ref(),
        )
        .await?;
        let _ = ready_tx.send(());
        let mut latencies_us: Vec<u64> = Vec::with_capacity(count as usize);
        client
            .receive_messages(&queue_recv, false, Some(count), |_did, msg| {
                if let Some(ts_us) = msg.properties.as_ref().and_then(|p| p.creation_time) {
                    let now_us = chrono::Utc::now().timestamp_micros();
                    latencies_us.push(now_us.saturating_sub(ts_us).max(0) as u64);
                }
            })
            .await?;
        Ok::<Vec<u64>, anyhow::Error>(latencies_us)
    });

    let _ = ready_rx.await;
    tokio::time::sleep(Duration::from_millis(30)).await;

    let mut sender =
        SimpleClient::connect_with_tls(addr, "amqp-in-rust-bench-send", auth, tls).await?;
    let start = Instant::now();
    for _ in 0..count {
        let mut msg = Message::from_text(body_text.clone());
        msg.properties = Some(MessageProperties {
            creation_time: Some(chrono::Utc::now().timestamp_micros()),
            ..Default::default()
        });
        let raw = msg.to_bytes()?;
        sender.send_raw_on_session(queue, false, raw).await?;
    }
    sender.close().await?;

    let mut latencies_us = recv_task.await??;
    let elapsed = start.elapsed().max(Duration::from_micros(1));
    latencies_us.sort_unstable();

    let pct = |p: f64| -> f64 {
        if latencies_us.is_empty() {
            return 0.0;
        }
        let idx = (((latencies_us.len() - 1) as f64) * p).round() as usize;
        latencies_us[idx.min(latencies_us.len() - 1)] as f64 / 1000.0
    };

    let secs = elapsed.as_secs_f64();
    let total_bytes = (count as f64) * (payload_bytes.max(1) as f64);

    Ok(BenchReport {
        messages: count,
        payload_bytes: payload_bytes.max(1),
        elapsed,
        throughput_msg_per_sec: (count as f64) / secs,
        throughput_mib_per_sec: total_bytes / (1024.0 * 1024.0) / secs,
        p50_ms: pct(0.50),
        p95_ms: pct(0.95),
        p99_ms: pct(0.99),
    })
}
