# amqp-in-rust

A clean, lightweight, zero-config **AMQP 1.0 dev broker & real-time wire inspector** built from scratch in Rust — with interactive TUI, credit/window flow-control visibility, TLS/SASL, fault injection, and JSONL traffic recording/replay.

> Sister project to [`liukun-msft/mqtt-in-rust`](https://github.com/liukun-msft/mqtt-in-rust) — designed for **RabbitMQ 4.x / ActiveMQ Artemis / Azure Service Bus / Event Hubs** developers who want instant local AMQP 1.0 debugging and zero-Docker integration testing from a single binary.

---

## Architecture

```mermaid
flowchart LR
    subgraph Clients["AMQP 1.0 Clients (fe2o3-amqp / Qpid / rhea / Azure SDK / CLI)"]
        C1["Producer"]
        C2["Consumer (Queue / Topic)"]
    end

    subgraph Broker["crates/broker (amqp-in-rust)"]
        SRV["TCP / TLS Acceptor\n(direct AMQPS & AMQP\\2\\1\\0\\0)"]
        CONN["Per-Connection Read/Write Tasks\n+ Bounded mpsc Outbound Queue\nConnection → Session → Link FSM"]
        ROUTER["Single Router Actor\nQueues (FIFO / Competing)\nTopics (Pub/Sub Fan-out)\nDLQ + TTL Sweeper"]
        BUS["Decoupled EventBus\n(tokio::sync::broadcast)"]
        LOG["Structured Live Logger"]
        TUI["Real-Time ratatui TUI\nFrames • Flow X-Ray • Queues"]
        REC["JSONL Traffic Recorder\n& Speed-Scaled Replayer"]
    end

    CODEC["crates/amqp-codec\nPure Sans-IO AMQP 1.0 Codec\n(bytes + thiserror only)"]

    C1 --> SRV
    C2 --> SRV
    SRV --> CONN
    CONN <--> CODEC
    CONN <--> ROUTER
    CONN --> BUS
    ROUTER --> BUS
    BUS --> LOG
    BUS --> TUI
    BUS --> REC
```

### Cargo Workspace (2 focused crates)

| Crate | Purpose | Dependencies |
|---|---|---|
| `crates/amqp-codec` | Pure Sans-IO AMQP 1.0 protocol headers, complete type system, SASL frames, all 9 performatives, all 9 message sections, strict malformed-input / OOM guards | `bytes`, `thiserror` (no `tokio`) |
| `crates/broker` (`amqp-in-rust`) | Async TCP/TLS broker, single Router Actor, bounded per-connection I/O tasks, `EventBus`, CLI (`serve`/`send`/`recv`/`replay`), real-time `ratatui` TUI, JSONL recorder/replayer | `tokio`, `tokio-rustls`, `clap`, `ratatui`, `crossterm`, `serde_json` |

---

## Quick Start

### 1. Start the broker (zero-config)

```bash
# Headless with structured live frame logging (listens on 127.0.0.1:5672)
cargo run -p amqp-broker -- serve

# Launch with the real-time interactive TUI wire inspector
cargo run -p amqp-broker -- serve --tui
```

### 2. Send & receive messages with the built-in CLI

```bash
# Queue (FIFO / competing consumers)
cargo run -p amqp-broker -- send --to orders --message '{"order_id": 101}' --subject order.created --prop env=dev
cargo run -p amqp-broker -- recv --from orders --count 1

# Topic (Pub/Sub fan-out via topic:// prefix or --topic capability)
cargo run -p amqp-broker -- recv --from topic://events --count 5
cargo run -p amqp-broker -- send --to topic://events --message "hello subscribers" --count 5
```

### 3. TLS, SASL PLAIN Auth & Fault Injection

```bash
cargo run -p amqp-broker -- serve --tui \
  --listen 127.0.0.1:5671 \
  --user alice:s3cr3t \
  --user bob:hunter2 \
  --tls-cert ./server.pem \
  --tls-key ./server.key \
  --max-delivery-count 3 \
  --max-message-size 16777216 \
  --inject-delay-ms 50

# Built-in CLI also supports TLS (--tls / --tls-ca / --insecure) + SASL PLAIN
cargo run -p amqp-broker -- send \
  --addr localhost:5671 --tls --tls-ca ./server.pem \
  --user alice --password s3cr3t --to orders --message "hello over amqps"
```

### 4. Traffic Recording & Replay (JSONL)

```bash
# Record every published message (lossless AMQP 1.0 payload + timing offsets)
cargo run -p amqp-broker -- serve --record ./capture.jsonl

# Replay captured traffic at 2x speed (or --no-delay for max burst)
cargo run -p amqp-broker -- replay ./capture.jsonl --addr 127.0.0.1:5672 --speed 2.0
```

---

## AMQP 1.0 Feature Support Matrix

| Area | Feature | Status |
|---|---|---|
| **Transport** | Bare AMQP 1.0 (`AMQP\0\1\0\0`) & SASL (`AMQP\3\1\0\0`) two-stage handshake | Supported |
| **Security** | SASL `ANONYMOUS` & `PLAIN` (`--user user:pass` strict auth) | Supported |
| **Security** | TLS via `tokio-rustls` — auto-detects both direct AMQPS & `AMQP\2\1\0\0` header | Supported |
| **Type System** | All primitives, compact codes (`uint0`, `smalluint`, `list0`, `list8/32`, `map8/32`, `array8/32`), described types | Supported |
| **Performatives** | All 9: `Open`, `Begin`, `Attach`, `Flow`, `Transfer`, `Disposition`, `Detach`, `End`, `Close` + Heartbeat | Supported |
| **Messages** | All 9 sections: `Header`, `DeliveryAnnotations`, `MessageAnnotations`, `Properties`, `ApplicationProperties`, `Data`, `AmqpSequence`, `AmqpValue`, `Footer` | Supported |
| **Routing** | Auto-created **Queues** (FIFO, round-robin competing consumers) & **Topics** (`topic://` prefix or `topic` capability, fan-out) + Anonymous Relay (`properties.to`) | Supported |
| **Flow Control** | Link Credit dispatch, `Flow` `drain` & `echo`, dynamic credit reclamation, Session `incoming_window`/`outgoing_window` tracking & refresh | Supported |
| **Reliability** | Pre-settled & unsettled deliveries; `Accepted`, `Released`, `Modified` (incrementing `delivery_count`), `Rejected` → `dlq/<queue>`, auto-DLQ on `--max-delivery-count`, redelivery on abrupt disconnect | Supported |
| **Large Messages** | Multi-frame `Transfer` (`more = true`) reassembly & outgoing fragmentation respecting negotiated `max_frame_size` | Supported |
| **Expiration** | Proactive & lazy cleanup for `Header.ttl` and `Properties.absolute_expiry_time` | Supported |
| **Safety** | Strict frame size, DOFF, UTF-8, recursion depth (`MAX_DECODE_DEPTH`), and collection-size OOM guards (zero panics) | Supported |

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

Zero-Docker test suite covering Sans-IO codec unit tests, `proptest` fuzz/round-trip suites, malformed-packet OOM guards, TUI formatter tests, and **18 real-client E2E tests** powered by [`fe2o3-amqp`](https://crates.io/crates/fe2o3-amqp):

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --release --workspace
```

---

## License

[MIT](LICENSE)

