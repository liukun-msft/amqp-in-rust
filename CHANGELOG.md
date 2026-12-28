# Changelog

All notable changes to `amqp-in-rust` are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.1] - 2026-12-28

### Fixed
- Replenish AMQP session `incoming_window` via `Flow` frames in `SimpleClient::receive_messages` when receiving more than 2,048 frames (fixes `recv --count > 2048` and `bench --messages > 2048`).
- Replace retired `macos-13` runner in `.github/workflows/release.yml` with `macos-latest` cross-compiling `x86_64-apple-darwin` so all 4 release targets build cleanly.

### Added
- Explicit workspace `rust-version = "1.85"` and explicit internal dependency version on `amqp-codec` for `crates.io` readiness.
- Reproducible VHS terminal demo script (`docs/demo.tape`), README TUI preview, multi-workload benchmark & footprint table, and Sister Projects cross-links.

## [1.0.0] - 2026-12-25

### Added
- Frozen v1.0.0 public API for `amqp-codec`, CLI surface (`serve`, `send`, `recv`, `replay`, `bench`), and JSONL capture schema (`schema_version: 1`, backwards compatible with v0.3 captures).
- Multi-connection high-concurrency stress test suite verifying zero message loss and zero leaked connections/links under competing producers and consumers.
- Automated cross-platform GitHub Release workflow (`.github/workflows/release.yml`) producing Linux, macOS (x64 & arm64), and Windows prebuilt binaries with SHA-256 checksums.
- Crate metadata (`readme`, `keywords`, `categories`) ready for crates.io publication.

## [0.6.0] - 2026-12-25

### Added
- Optional zero-dependency append-only WAL queue persistence (`--data-dir`) with automatic startup recovery and compaction.
- Lightweight HTTP/JSON management API (`--http-listen`): `GET /health`, `GET /api/snapshot`, `GET /api/entities`, `POST /api/entities/{addr}/publish`, `POST /api/entities/{addr}/purge`, `DELETE /api/entities/{addr}`.
- Built-in end-to-end throughput & latency benchmark command (`amqp-in-rust bench`).

## [0.5.0] - 2026-12-25

### Added
- AMQP 1.0 Part 4 local transactions: `Coordinator`, `Declare`, `Discharge`, `Declared`, and `TransactionalState` in `amqp-codec` plus atomic staged publish/settlement commit & rollback in the broker.
- `Decimal32`, `Decimal64`, and `Decimal128` primitive type support in `amqp-codec`.
- Two-phase settlement (`ReceiverSettleMode::Second`) and Link `unsettled` delivery-tag preservation across non-closing `Detach` → `Attach` resume.
- Extended fault-injection CLI options: `--inject-drop-rate` and `--inject-disconnect-after`.

## [0.4.0] - 2026-12-25

### Added
- AMQP-over-WebSockets listener (`--ws-listen`) with OASIS `amqp` subprotocol negotiation (WS and WSS).
- Virtual `$cbs` (`put-token` / `delete-token`) and `$management` (`GET-OPERATIONS`, `GET-MGMT-NODES`, `QUERY`, `READ`) system nodes for Azure Service Bus / Event Hubs and OASIS management compatibility.
- `Source.filter` matching (SQL-style selector expressions, exact property maps, and prefix wildcards).
- Priority queue dispatch ordering (`Header.priority` 0–9 descending, FIFO within equal priority).
- Scheduled / delayed delivery via `x-opt-scheduled-enqueue-time` message annotation and `x-delay` application property.

## [0.3.1] - 2026-12-25

### Fixed & Hardened
- Redacted SASL credentials from `FrameObserved` logs and TUI summaries.
- Eliminated bidirectional bounded-channel deadlock in `RouterActor` via non-blocking `try_send` with periodic retry.
- Added configurable `--max-message-size` (default 16 MiB) OOM protection on multi-frame `Transfer` reassembly.
- Implemented `Modified(undeliverable_here = true)` subscriber exclusion.
- Enforced connection/session/link FSM preconditions and exact inbound wire frame byte-size tracking.
- Added TLS support (`--tls`, `--tls-ca`, `--insecure`) to built-in `send`/`recv`/`replay` CLI commands.

## [0.3.0] - 2026-12-24

### Added
- Decoupled interactive real-time `ratatui` + `crossterm` TUI (`serve --tui`) with sparkline, Live Frames & Messages inspector (JSON/UTF-8/Hex + AMQP sections), Connections & Links Flow X-Ray, and Queues & Topics/DLQ views.
- Lossless JSONL traffic recording (`serve --record`) and speed-scaled replay (`replay`).
- GitHub Actions CI workflow (`.github/workflows/ci.yml`) and comprehensive `README.md`.

## [0.2.0] - 2026-12-24

### Added
- Strict SASL `PLAIN` multi-user authentication (`--user user:pass`).
- `tokio-rustls` TLS (`--tls-cert` / `--tls-key`) auto-detecting both direct AMQPS and `AMQP\2\1\0\0` protocol-header TLS.
- `Flow` `drain`, dynamic credit reclamation, session window refresh, proactive TTL sweeper, max `delivery_count` auto-DLQ, and `--inject-delay-ms`.

## [0.1.0] - 2026-12-24

### Added
- Pure Sans-IO `amqp-codec` crate with full AMQP 1.0 type system, SASL, all 9 performatives, all 9 message sections, malformed-packet / OOM guards, unit tests, and `proptest` suite.
- Async Tokio AMQP 1.0 broker MVP with Queue & Topic routing, settlement/DLQ, multi-frame transfers, `EventBus`, `serve`/`send`/`recv` CLI, and `fe2o3-amqp` E2E tests.
