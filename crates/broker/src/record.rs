use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use amqp_codec::Message;
use anyhow::{Context, Result};
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tracing::warn;

use crate::client::SimpleClient;
use crate::events::{EntityKind, EventBus, EventKind};
use crate::tls::ClientTlsConfig;

/// Stable JSONL traffic-capture schema version (frozen for v1.0).
pub const RECORD_SCHEMA_VERSION: u32 = 1;

fn default_schema_version() -> u32 {
    RECORD_SCHEMA_VERSION
}

/// Single recorded AMQP 1.0 message serialized as one line in a `.jsonl` traffic capture.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecordedMessage {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    pub ts_ms: i64,
    pub offset_ms: u64,
    pub address: String,
    pub entity_kind: String,
    pub settled: bool,
    pub payload_b64: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub body_preview: Option<String>,
}

/// Summary returned after replaying a JSONL capture.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplayStats {
    pub total_messages: usize,
    pub total_bytes: usize,
}

/// Spawn a background task subscribed to `event_bus` that writes every published
/// message to `path` in JSONL format. Fails eagerly if `path` cannot be opened.
pub fn spawn_recorder(path: PathBuf, event_bus: EventBus) -> Result<tokio::task::JoinHandle<()>> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .with_context(|| format!("failed to open record file {}", path.display()))?;
    let mut writer = BufWriter::new(file);
    let mut rx = event_bus.subscribe();
    let started = Instant::now();

    Ok(tokio::spawn(async move {
        loop {
            match rx.recv().await {
                Ok(ev) => {
                    if let EventKind::MessagePublished {
                        address,
                        entity_kind,
                        payload,
                        settled,
                        ..
                    } = ev.kind
                    {
                        let body_preview = Message::decode(&payload)
                            .ok()
                            .and_then(|m| m.body_as_utf8());
                        let rec = RecordedMessage {
                            schema_version: RECORD_SCHEMA_VERSION,
                            ts_ms: ev.timestamp.timestamp_millis(),
                            offset_ms: started.elapsed().as_millis() as u64,
                            address,
                            entity_kind: match entity_kind {
                                EntityKind::Queue => "queue".to_string(),
                                EntityKind::Topic => "topic".to_string(),
                            },
                            settled,
                            payload_b64: B64.encode(&payload),
                            body_preview,
                        };
                        match serde_json::to_string(&rec) {
                            Ok(line) => {
                                if writeln!(writer, "{line}").is_err() || writer.flush().is_err() {
                                    warn!("traffic recorder write failed; stopping recorder");
                                    break;
                                }
                            }
                            Err(e) => warn!(error = %e, "failed to serialize recorded message"),
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(skipped)) => {
                    warn!(skipped, "traffic recorder lagged behind event bus");
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    }))
}

/// Replay a JSONL recording to a target AMQP 1.0 broker, preserving relative timing
/// scaled by `speed` (e.g., `2.0` = 2x faster) unless `no_delay` is true.
pub async fn replay_file(
    path: &Path,
    addr: &str,
    speed: f64,
    no_delay: bool,
    auth: Option<(&str, &str)>,
) -> Result<ReplayStats> {
    replay_file_with_tls(path, addr, speed, no_delay, auth, None).await
}

/// Replay a JSONL recording to a plain or TLS-enabled AMQP 1.0 broker.
pub async fn replay_file_with_tls(
    path: &Path,
    addr: &str,
    speed: f64,
    no_delay: bool,
    auth: Option<(&str, &str)>,
    tls: Option<&ClientTlsConfig>,
) -> Result<ReplayStats> {
    let file =
        File::open(path).with_context(|| format!("failed to open recording {}", path.display()))?;
    let reader = BufReader::new(file);

    let mut records = Vec::new();
    for (idx, line_res) in reader.lines().enumerate() {
        let line = line_res.with_context(|| format!("read error at line {}", idx + 1))?;
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let rec: RecordedMessage = serde_json::from_str(trimmed)
            .with_context(|| format!("invalid JSONL entry at line {}", idx + 1))?;
        records.push(rec);
    }

    if records.is_empty() {
        return Ok(ReplayStats {
            total_messages: 0,
            total_bytes: 0,
        });
    }

    let mut client = SimpleClient::connect_with_tls(addr, "amqp-in-rust-replay", auth, tls).await?;
    let mut prev_offset_ms = records[0].offset_ms;
    let mut total_bytes = 0usize;

    for (i, rec) in records.iter().enumerate() {
        if i > 0 && !no_delay && speed > 0.0 {
            let delta_ms = rec.offset_ms.saturating_sub(prev_offset_ms);
            if delta_ms > 0 {
                let scaled_ms = ((delta_ms as f64) / speed).round() as u64;
                if scaled_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(scaled_ms)).await;
                }
            }
        }
        prev_offset_ms = rec.offset_ms;

        let raw = B64
            .decode(&rec.payload_b64)
            .with_context(|| format!("invalid base64 payload in entry #{i}"))?;
        total_bytes += raw.len();
        let is_topic = rec.entity_kind.eq_ignore_ascii_case("topic");
        client
            .send_raw_on_session(&rec.address, is_topic, Bytes::from(raw))
            .await?;
    }

    client.close().await?;

    Ok(ReplayStats {
        total_messages: records.len(),
        total_bytes,
    })
}
