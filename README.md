# amqp-in-rust

[![CI](https://github.com/liukun-msft/amqp-in-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/liukun-msft/amqp-in-rust/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/liukun-msft/amqp-in-rust?display_name=tag)](https://github.com/liukun-msft/amqp-in-rust/releases)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A clean, lightweight, zero-config **AMQP 1.0 dev broker & real-time wire inspector** built from scratch in Rust — with interactive TUI, credit/window flow-control visibility, TLS/SASL, AMQP-over-WebSockets, `$cbs`/`$management`, Part 4 local transactions, optional WAL persistence, HTTP management API, fault injection, and JSONL traffic recording/replay.

> Sister project to [`liukun-msft/mqtt-in-rust`](https://github.com/liukun-msft/mqtt-in-rust) — designed for **RabbitMQ 4.x / ActiveMQ Artemis / Azure Service Bus / Event Hubs** developers who want instant local AMQP 1.0 debugging and zero-Docker integration testing from a single binary.

---

## Architecture

```mermaid
flowchart LR
    subgraph Clients["AMQP 1.0 Clients (fe2o3-amqp / Qpid / rhea / Azure SDK / CLI)"]
        C1["TCP / TLS Producer & Consumer"]
        C2["WebSockets (WS/WSS) Client"]
        C3["CI / Ops Scripts (HTTP JSON)"]
    end

    subgraph Broker["crates/broker (amqp-in-rust)"]
        SRV["TCP / TLS & WebSockets Acceptors\n(direct AMQPS, AMQP\\2\\1\\0\\0 & WS 'amqp')"]
        CONN["Per-Connection Read/Write Tasks\n+ Bounded mpsc Outbound Queue\nConnection → Session → Link FSM\nPart 4 Local Txn Engine"]
        ROUTER["Single Router Actor (Non-blocking)\nQueues (Priority / FIFO / Competing)\nTopics (Pub/Sub + Source.filter)\nScheduled Delivery • DLQ • TTL • $cbs/$management"]
        WAL["Optional WAL Store\n(--data-dir, auto-compacting JSONL)"]
        HTTP["Optional HTTP/JSON API\n(--http-listen)"]
        BUS["Decoupled EventBus\n(tokio::sync::broadcast)"]
        LOG["Structured Live Logger"]
        TUI["Real-Time ratatui TUI\nFrames • Flow X-Ray • Queues"]
        REC["JSONL Traffic Recorder\n& Speed-Scaled Replayer"]
    end

    CODEC["crates/amqp-codec\nPure Sans-IO AMQP 1.0 Codec\n(bytes + thiserror only)"]

    C1 --> SRV
    C2 --> SRV
    C3 --> HTTP
    SRV --> CONN
    CONN <--> CODEC
    CONN <--> ROUTER
    HTTP <--> ROUTER
    ROUTER <--> WAL
    CONN --> BUS
    ROUTER --> BUS
    BUS --> LOG
    BUS --> TUI
    BUS --> REC
```

### Cargo Workspace (2 focused crates)

| Crate | Purpose | Dependencies |
|---|---|---|
| `crates/amqp-codec` | Pure Sans-IO AMQP 1.0 protocol headers, complete type system (incl. `Decimal32/64/128`), SASL frames, all 9 performatives, Part 4 transaction types, all 9 message sections, strict malformed-input / OOM guards | `bytes`, `thiserror` (no `tokio`) |
| `crates/broker` (`amqp-in-rust`) | Async TCP/TLS/WebSockets broker, single non-blocking Router Actor, local transaction engine, `$cbs`/`$management`, optional WAL store, HTTP/JSON management API, `EventBus`, CLI (`serve`/`send`/`recv`/`replay`/`bench`), real-time `ratatui` TUI | `tokio`, `tokio-rustls`, `tokio-tungstenite`, `clap`, `ratatui`, `crossterm`, `serde_json` |

---

## Installation & Quick Start

### Install

- **Prebuilt binaries**: Download for Linux (`x86_64`), macOS (`arm64` / `x86_64`), or Windows (`x86_64`) from [GitHub Releases](https://github.com/liukun-msft/amqp-in-rust/releases).
- **From source**:
  ```bash
  cargo install --path crates/broker
  ```

### 1. Start the broker (zero-config)

```bash
# Headless with structured live frame logging (listens on 127.0.0.1:5672)
amqp-in-rust serve

# Launch with the real-time interactive TUI wire inspector
amqp-in-rust serve --tui
```

### 2. Send & receive messages with the built-in CLI

```bash
# Queue (FIFO / competing consumers / priority)
amqp-in-rust send --to orders --message '{"order_id": 101}' --subject order.created --prop env=dev
amqp-in-rust recv --from orders --count 1

# Topic (Pub/Sub fan-out via topic:// prefix or --topic capability)
amqp-in-rust recv --from topic://events --count 5
amqp-in-rust send --to topic://events --message "hello subscribers" --count 5
```

### 3. Cloud Dev Mode: TLS + SASL PLAIN + WebSockets + WAL + HTTP API + Fault Injection

```bash
amqp-in-rust serve --tui \
  --listen 127.0.0.1:5671 \
  --ws-listen 127.0.0.1:5673 \
  --http-listen 127.0.0.1:8080 \
  --data-dir ./amqp-data \
  --user alice:s3cr3t \
  --tls-cert ./server.pem \
  --tls-key ./server.key \
  --max-delivery-count 3 \
  --max-message-size 16777216 \
  --inject-delay-ms 50 \
  --inject-drop-rate 0.05

# Built-in CLI supports TLS (--tls / --tls-ca / --insecure) + SASL PLAIN
amqp-in-rust send \
  --addr localhost:5671 --tls --tls-ca ./server.pem \
  --user alice --password s3cr3t --to orders --message "hello over amqps"
```

### 4. HTTP/JSON Management API (`--http-listen`)

```bash
curl http://127.0.0.1:8080/health
curl http://127.0.0.1:8080/api/snapshot
curl http://127.0.0.1:8080/api/entities
curl -X POST http://127.0.0.1:8080/api/entities/orders/publish -d '{"body":"job-1","subject":"new"}'
curl -X POST http://127.0.0.1:8080/api/entities/orders/purge
curl -X DELETE http://127.0.0.1:8080/api/entities/orders
```

### 5. Traffic Recording, Replay & Built-in Benchmark

```bash
# Record every published message (lossless AMQP 1.0 payload, schema_version=1 JSONL)
amqp-in-rust serve --record ./capture.jsonl

# Replay captured traffic at 2x speed (or --no-delay for max burst)
amqp-in-rust replay ./capture.jsonl --addr 127.0.0.1:5672 --speed 2.0

# Run an end-to-end throughput & latency benchmark
amqp-in-rust bench --addr 127.0.0.1:5672 --messages 2000 --payload-bytes 256
```

Sample local release benchmark (Windows x64, synchronous unsettled per-message ack, 256 B payload):

```text
Benchmarked 2000 messages (256 B each) in 0.46s:
  Throughput : 4325 msg/s (1.06 MiB/s)
  Latency    : p50=0.27ms  p95=0.36ms  p99=0.42ms
```

---

## AMQP 1.0 Feature Support Matrix (v1.0.0)

| Area | Feature | Status |
|---|---|---|
| **Transport** | Bare AMQP 1.0 (`AMQP\0\1\0\0`), SASL (`AMQP\3\1\0\0`), & **AMQP-over-WebSockets** (`--ws-listen`, `amqp` subprotocol) | Supported |
| **Security** | SASL `ANONYMOUS` & `PLAIN` (`--user user:pass` strict auth, credential-redacted logs/TUI) | Supported |
| **Security** | TLS via `tokio-rustls` — auto-detects both direct AMQPS & `AMQP\2\1\0\0` header; CLI `--tls`/`--tls-ca`/`--insecure` | Supported |
| **Cloud Nodes** | Virtual **`$cbs`** (`put-token` / `delete-token`) & **`$management`** (`GET-OPERATIONS`, `GET-MGMT-NODES`, `QUERY`, `READ`) | Supported |
| **Type System** | All primitives incl. **`Decimal32/64/128`**, compact codes (`uint0`, `smalluint`, `list0`, `list8/32`, `map8/32`, `array8/32`), described types | Supported |
| **Performatives** | All 9: `Open`, `Begin`, `Attach`, `Flow`, `Transfer`, `Disposition`, `Detach`, `End`, `Close` + Heartbeat | Supported |
| **Transactions** | **AMQP 1.0 Part 4 Local Transactions** (`Coordinator`, `Declare`, `Discharge`, `Declared`, `TransactionalState` — atomic commit & rollback) | Supported |
| **Messages** | All 9 sections: `Header`, `DeliveryAnnotations`, `MessageAnnotations`, `Properties`, `ApplicationProperties`, `Data`, `AmqpSequence`, `AmqpValue`, `Footer` | Supported |
| **Routing** | Auto-created **Queues** (Priority 0–9 + FIFO, competing consumers), **Topics** (`topic://` or `topic` capability), **`Source.filter`** (SQL selector / property maps / prefix wildcards), Anonymous Relay | Supported |
| **Scheduling** | Delayed / scheduled delivery via `x-opt-scheduled-enqueue-time` annotation and `x-delay` property | Supported |
| **Flow Control** | Link Credit dispatch, `Flow` `drain` & `echo`, dynamic credit reclamation, Session `incoming_window`/`outgoing_window` tracking & refresh | Supported |
| **Reliability** | Pre-settled, `rcv-settle-mode=first` & **`second`** (two-phase settlement); `Accepted`, `Released`, `Modified` (incl. `undeliverable_here`), `Rejected` → `dlq/<queue>`, auto-DLQ, disconnect redelivery, Link `resume` unsettled reconciliation | Supported |
| **Persistence** | Optional zero-dependency append-only **WAL** (`--data-dir`) with startup recovery & automatic compaction | Supported |
| **Large Messages** | Multi-frame `Transfer` (`more = true`) reassembly & outgoing fragmentation respecting `max_frame_size` and `--max-message-size` | Supported |
| **Fault Injection** | `--inject-delay-ms`, `--inject-drop-rate`, and `--inject-disconnect-after` | Supported |
| **Safety** | Non-blocking Router backpressure, strict frame size, DOFF, UTF-8, recursion depth (`MAX_DECODE_DEPTH`), and collection-size OOM guards (zero panics) | Supported |

---

## Interactive TUI (`serve --tui`)

The TUI is fully decoupled from the broker core via `EventBus` and panic-safe terminal restoration.

### Views
1. **`[1] Live Frames & Messages`** — Color-coded scrolling wire stream (`OPEN`, `BEGIN`, `ATTACH`, `FLOW`, `TRANSFER`, `DISPOSITION`, `HEARTBEAT`, SASL) with live filtering and a split **Frame & Message Inspector** that decodes AMQP sections and auto-formats payloads as **pretty JSON**, **UTF-8 text**, or **Hex dump**.
2. **`[2] Connections & Links (Flow X-Ray)`** — Live visibility into every Connection, Session window (`In/Out`), Link role, **Link Credit balance** (color-coded when starved), `delivery_count`, and unsettled count.
3. **`[3] Queues & Topics`** — Live backlog depth, active consumers, total enqueued/dequeued counts, and highlighted Dead-Letter Queues (`dlq/*`).

### Keyboard Shortcuts

| Key | Action |
|---|---|
| `1` / `2` / `3` or `Tab` / `Shift+Tab` | Switch between the 3 views |
| `↑` / `↓` or `j` / `k` | Select frame in Live Frames view |
| `g` / `G` | Jump to oldest / follow newest frame |
| `/` | Enter live filter mode (matches address, `#conn_id`, frame name, summary; `Enter` apply, `Esc` clear) |
| `Space` or `p` | Pause / resume live frame capture |
| `c` | Clear captured frame buffer |
| `q` or `Ctrl+C` | Quit cleanly and restore terminal |

---

## Verification & Testing

Zero-Docker test suite covering Sans-IO codec unit tests, `proptest` fuzz/round-trip suites, malformed-packet OOM guards, TUI formatter tests, and **32 real-client E2E & concurrency stress tests** powered by [`fe2o3-amqp`](https://crates.io/crates/fe2o3-amqp) (45 tests total):

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release --workspace
```

---

## License

[MIT](LICENSE)


