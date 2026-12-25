use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tracing::warn;

/// Recovered durable queue message loaded from the WAL on broker startup.
#[derive(Debug, Clone)]
pub struct RecoveredMessage {
    pub id: u64,
    pub address: String,
    pub payload: Bytes,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
enum WalRecord {
    Enqueue {
        id: u64,
        address: String,
        payload_b64: String,
    },
    Ack {
        id: u64,
    },
    Purge {
        address: String,
    },
    DeleteEntity {
        address: String,
    },
}

/// Append-only JSONL write-ahead log (WAL) providing zero-dependency optional
/// queue durability across broker restarts.
pub struct MessageStore {
    path: PathBuf,
    writer: BufWriter<File>,
    next_id: u64,
}

impl MessageStore {
    /// Open or create `<dir>/wal.jsonl`, replay all unacknowledged queue messages,
    /// and compact the WAL file so startup stays fast and bounded.
    pub fn open(dir: &Path) -> Result<(Self, Vec<RecoveredMessage>)> {
        fs::create_dir_all(dir)
            .with_context(|| format!("failed to create data directory {}", dir.display()))?;
        let path = dir.join("wal.jsonl");

        let mut live: BTreeMap<u64, (String, Bytes)> = BTreeMap::new();
        let mut max_id = 0u64;

        if path.exists() {
            let file = File::open(&path)
                .with_context(|| format!("failed to open WAL {}", path.display()))?;
            let reader = BufReader::new(file);
            for (line_no, line_res) in reader.lines().enumerate() {
                let line = match line_res {
                    Ok(l) => l,
                    Err(e) => {
                        warn!(line = line_no + 1, error = %e, "ignoring unreadable WAL line");
                        continue;
                    }
                };
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                match serde_json::from_str::<WalRecord>(trimmed) {
                    Ok(WalRecord::Enqueue {
                        id,
                        address,
                        payload_b64,
                    }) => {
                        max_id = max_id.max(id);
                        if let Ok(raw) = B64.decode(&payload_b64) {
                            live.insert(id, (address, Bytes::from(raw)));
                        }
                    }
                    Ok(WalRecord::Ack { id }) => {
                        live.remove(&id);
                    }
                    Ok(WalRecord::Purge { address }) | Ok(WalRecord::DeleteEntity { address }) => {
                        live.retain(|_, (addr, _)| addr != &address);
                    }
                    Err(e) => {
                        warn!(line = line_no + 1, error = %e, "ignoring truncated/corrupt WAL entry");
                    }
                }
            }
        }

        // Compact WAL atomically via temp file + rename so old acked records don't grow forever.
        let tmp_path = dir.join("wal.jsonl.tmp");
        {
            let tmp_file = File::create(&tmp_path)
                .with_context(|| format!("failed to create temp WAL {}", tmp_path.display()))?;
            let mut w = BufWriter::new(tmp_file);
            for (&id, (address, payload)) in &live {
                let rec = WalRecord::Enqueue {
                    id,
                    address: address.clone(),
                    payload_b64: B64.encode(payload),
                };
                serde_json::to_writer(&mut w, &rec)?;
                writeln!(w)?;
            }
            w.flush()?;
        }
        fs::rename(&tmp_path, &path)
            .with_context(|| format!("failed to compact WAL to {}", path.display()))?;

        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .with_context(|| format!("failed to open WAL for append {}", path.display()))?;

        let recovered: Vec<RecoveredMessage> = live
            .into_iter()
            .map(|(id, (address, payload))| RecoveredMessage {
                id,
                address,
                payload,
            })
            .collect();

        Ok((
            Self {
                path,
                writer: BufWriter::new(file),
                next_id: max_id + 1,
            },
            recovered,
        ))
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn append_enqueue(&mut self, address: &str, payload: &[u8]) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        let rec = WalRecord::Enqueue {
            id,
            address: address.to_string(),
            payload_b64: B64.encode(payload),
        };
        self.write_record(&rec);
        id
    }

    pub fn append_ack(&mut self, id: u64) {
        self.write_record(&WalRecord::Ack { id });
    }

    pub fn append_purge(&mut self, address: &str) {
        self.write_record(&WalRecord::Purge {
            address: address.to_string(),
        });
    }

    pub fn append_delete_entity(&mut self, address: &str) {
        self.write_record(&WalRecord::DeleteEntity {
            address: address.to_string(),
        });
    }

    fn write_record(&mut self, rec: &WalRecord) {
        if let Err(e) = serde_json::to_writer(&mut self.writer, rec)
            .map_err(std::io::Error::other)
            .and_then(|()| writeln!(self.writer))
            .and_then(|()| self.writer.flush())
        {
            warn!(error = %e, path = %self.path.display(), "failed to write WAL record");
        }
    }
}

/// Group recovered messages by destination queue address preserving FIFO order.
pub fn group_recovered_by_address(
    recovered: Vec<RecoveredMessage>,
) -> HashMap<String, Vec<RecoveredMessage>> {
    let mut map: HashMap<String, Vec<RecoveredMessage>> = HashMap::new();
    for msg in recovered {
        map.entry(msg.address.clone()).or_default().push(msg);
    }
    map
}
