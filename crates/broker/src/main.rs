use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use amqp_broker::client::SimpleClient;
use amqp_broker::{
    parse_user_spec, replay_file_with_tls, run_benchmark, run_tui, spawn_recorder, BrokerConfig,
    BrokerServer, ClientTlsConfig, EventKind, TlsConfig, TuiInfo, DEFAULT_MAX_MESSAGE_SIZE,
};
use amqp_codec::{Message, MessageHeader, MessageProperties, Value};
use anyhow::{bail, Result};
use clap::{Parser, Subcommand};

#[derive(Parser, Debug)]
#[command(
    name = "amqp-in-rust",
    version,
    about = "Zero-config AMQP 1.0 dev broker & real-time wire inspector"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Start the AMQP 1.0 dev broker
    Serve {
        /// Listen address (host:port)
        #[arg(long, default_value = "127.0.0.1:5672")]
        listen: SocketAddr,

        /// Optional AMQP-over-WebSockets listen address (e.g. 127.0.0.1:5673)
        #[arg(long, value_name = "ADDR")]
        ws_listen: Option<SocketAddr>,

        /// Optional HTTP/JSON management API listen address (e.g. 127.0.0.1:8080)
        #[arg(long, value_name = "ADDR")]
        http_listen: Option<SocketAddr>,

        /// Optional directory for append-only WAL queue persistence across restarts
        #[arg(long, value_name = "DIR")]
        data_dir: Option<PathBuf>,

        /// Broker AMQP container-id
        #[arg(long, default_value = "amqp-in-rust")]
        container_id: String,

        /// Maximum AMQP frame size in bytes
        #[arg(long, default_value_t = 65536)]
        max_frame_size: u32,

        /// Maximum reassembled AMQP message size in bytes (0 = unlimited)
        #[arg(long, default_value_t = DEFAULT_MAX_MESSAGE_SIZE)]
        max_message_size: u64,

        /// Idle timeout advertised in OPEN (milliseconds)
        #[arg(long, default_value_t = 60000)]
        idle_timeout_ms: u32,

        /// Maximum redelivery attempts before moving a message to dlq/<queue>
        #[arg(long, default_value_t = 5)]
        max_delivery_count: u32,

        /// Enable strict SASL PLAIN authentication (repeatable: --user alice:secret)
        #[arg(long = "user", value_name = "USER:PASS")]
        users: Vec<String>,

        /// Path to PEM TLS certificate chain (requires --tls-key)
        #[arg(long, value_name = "PATH")]
        tls_cert: Option<PathBuf>,

        /// Path to PEM TLS private key (requires --tls-cert)
        #[arg(long, value_name = "PATH")]
        tls_key: Option<PathBuf>,

        /// Fault-injection: artificial delay (ms) added to message transfers & acks
        #[arg(long, default_value_t = 0)]
        inject_delay_ms: u64,

        /// Fault-injection: probability (0.0..=1.0) of rejecting inbound transfers
        #[arg(long, default_value_t = 0.0)]
        inject_drop_rate: f64,

        /// Fault-injection: forcibly close each connection after N inbound transfers
        #[arg(long)]
        inject_disconnect_after: Option<u64>,

        /// Launch interactive real-time TUI wire inspector
        #[arg(long)]
        tui: bool,

        /// Record all published messages to a JSONL capture file
        #[arg(long, value_name = "PATH.JSONL")]
        record: Option<PathBuf>,
    },
    /// Publish message(s) to a queue or topic
    Send {
        /// Target broker host:port
        #[arg(long, default_value = "127.0.0.1:5672")]
        addr: String,

        /// Destination address (queue or topic://name)
        #[arg(long, short = 't')]
        to: String,

        /// Message text payload
        #[arg(long, short = 'm')]
        message: String,

        /// Number of messages to send
        #[arg(long, short = 'n', default_value_t = 1)]
        count: u32,

        /// Optional AMQP subject property
        #[arg(long)]
        subject: Option<String>,

        /// Optional message TTL in milliseconds (Header.ttl)
        #[arg(long)]
        ttl_ms: Option<u32>,

        /// Custom application property (repeatable: --prop key=value)
        #[arg(long = "prop", value_name = "KEY=VALUE")]
        props: Vec<String>,

        /// Treat destination as a Topic
        #[arg(long)]
        topic: bool,

        /// SASL PLAIN username
        #[arg(long)]
        user: Option<String>,

        /// SASL PLAIN password
        #[arg(long)]
        password: Option<String>,

        /// Connect over TLS (amqps)
        #[arg(long)]
        tls: bool,

        /// Path to PEM CA certificate to trust when --tls is enabled
        #[arg(long, value_name = "PATH")]
        tls_ca: Option<PathBuf>,

        /// Skip TLS certificate verification (dev/self-signed only; implies --tls)
        #[arg(long)]
        insecure: bool,
    },
    /// Receive messages from a queue or topic
    Recv {
        /// Target broker host:port
        #[arg(long, default_value = "127.0.0.1:5672")]
        addr: String,

        /// Source address (queue or topic://name)
        #[arg(long, short = 'f')]
        from: String,

        /// Number of messages to receive before exiting (omit for continuous)
        #[arg(long, short = 'n')]
        count: Option<u32>,

        /// Treat source as a Topic
        #[arg(long)]
        topic: bool,

        /// SASL PLAIN username
        #[arg(long)]
        user: Option<String>,

        /// SASL PLAIN password
        #[arg(long)]
        password: Option<String>,

        /// Connect over TLS (amqps)
        #[arg(long)]
        tls: bool,

        /// Path to PEM CA certificate to trust when --tls is enabled
        #[arg(long, value_name = "PATH")]
        tls_ca: Option<PathBuf>,

        /// Skip TLS certificate verification (dev/self-signed only; implies --tls)
        #[arg(long)]
        insecure: bool,
    },
    /// Replay recorded JSONL traffic to a target AMQP 1.0 broker
    Replay {
        /// Path to the JSONL traffic capture created by `serve --record`
        path: PathBuf,

        /// Target broker host:port
        #[arg(long, default_value = "127.0.0.1:5672")]
        addr: String,

        /// Playback speed multiplier (e.g. 2.0 = 2x faster, 0.5 = half speed)
        #[arg(long, default_value_t = 1.0)]
        speed: f64,

        /// Replay all messages immediately without inter-message delays
        #[arg(long)]
        no_delay: bool,

        /// SASL PLAIN username
        #[arg(long)]
        user: Option<String>,

        /// SASL PLAIN password
        #[arg(long)]
        password: Option<String>,

        /// Connect over TLS (amqps)
        #[arg(long)]
        tls: bool,

        /// Path to PEM CA certificate to trust when --tls is enabled
        #[arg(long, value_name = "PATH")]
        tls_ca: Option<PathBuf>,

        /// Skip TLS certificate verification (dev/self-signed only; implies --tls)
        #[arg(long)]
        insecure: bool,
    },
    /// Run an end-to-end throughput & latency benchmark against an AMQP 1.0 broker
    Bench {
        /// Target broker host:port
        #[arg(long, default_value = "127.0.0.1:5672")]
        addr: String,

        /// Queue name used for benchmark traffic
        #[arg(long, default_value = "bench-q")]
        queue: String,

        /// Number of messages to send and receive
        #[arg(long, short = 'n', default_value_t = 1000)]
        messages: u32,

        /// Payload size per message in bytes
        #[arg(long, default_value_t = 256)]
        payload_bytes: usize,

        /// SASL PLAIN username
        #[arg(long)]
        user: Option<String>,

        /// SASL PLAIN password
        #[arg(long)]
        password: Option<String>,

        /// Connect over TLS (amqps)
        #[arg(long)]
        tls: bool,

        /// Path to PEM CA certificate to trust when --tls is enabled
        #[arg(long, value_name = "PATH")]
        tls_ca: Option<PathBuf>,

        /// Skip TLS certificate verification (dev/self-signed only; implies --tls)
        #[arg(long)]
        insecure: bool,
    },
}

fn build_client_tls(tls: bool, tls_ca: Option<PathBuf>, insecure: bool) -> Option<ClientTlsConfig> {
    if tls || insecure || tls_ca.is_some() {
        Some(ClientTlsConfig {
            ca_cert_path: tls_ca,
            ca_cert_pem: None,
            insecure,
            server_name: None,
        })
    } else {
        None
    }
}

fn parse_auth(user: Option<&str>, password: Option<&str>) -> Result<Option<(String, String)>> {
    match (user, password) {
        (Some(u), Some(p)) => Ok(Some((u.to_string(), p.to_string()))),
        (Some(u), None) => Ok(Some((u.to_string(), String::new()))),
        (None, Some(_)) => bail!("--password requires --user"),
        (None, None) => Ok(None),
    }
}

fn parse_prop(spec: &str) -> Result<(String, Value)> {
    let Some((k, v)) = spec.split_once('=') else {
        bail!("invalid --prop '{spec}', expected KEY=VALUE");
    };
    if k.is_empty() {
        bail!("invalid --prop '{spec}': key cannot be empty");
    }
    Ok((k.to_string(), Value::String(v.to_string())))
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let is_tui = matches!(cli.command, Commands::Serve { tui: true, .. });
    if !is_tui {
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_default_env()
                    .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
            )
            .init();
    }

    match cli.command {
        Commands::Serve {
            listen,
            ws_listen,
            http_listen,
            data_dir,
            container_id,
            max_frame_size,
            max_message_size,
            idle_timeout_ms,
            max_delivery_count,
            users,
            tls_cert,
            tls_key,
            inject_delay_ms,
            inject_drop_rate,
            inject_disconnect_after,
            tui,
            record,
        } => {
            if !(0.0..=1.0).contains(&inject_drop_rate) {
                bail!("--inject-drop-rate must be between 0.0 and 1.0");
            }
            let mut user_map = HashMap::new();
            for spec in &users {
                let (u, p) = parse_user_spec(spec)?;
                user_map.insert(u, p);
            }
            let tls = match (tls_cert, tls_key) {
                (Some(cert_path), Some(key_path)) => Some(TlsConfig::Files {
                    cert_path,
                    key_path,
                }),
                (None, None) => None,
                _ => bail!("both --tls-cert and --tls-key must be specified together"),
            };

            let auth_enabled = !user_map.is_empty();
            let cfg = BrokerConfig {
                listen,
                ws_listen,
                http_listen,
                data_dir,
                container_id,
                max_frame_size,
                max_message_size,
                idle_time_out_ms: idle_timeout_ms,
                max_delivery_count,
                users: user_map,
                tls,
                inject_delay_ms,
                inject_drop_rate,
                inject_disconnect_after,
                ..Default::default()
            };
            let auth_mode = if cfg.auth_required() {
                format!("SASL PLAIN ({} users)", cfg.users.len())
            } else {
                "open (ANONYMOUS/PLAIN/bare)".to_string()
            };
            let running = BrokerServer::start(cfg).await?;

            let recording_path_str = record.as_ref().map(|p| p.display().to_string());
            let recorder_task = match record {
                Some(path) => Some(spawn_recorder(path, running.event_bus.clone())?),
                None => None,
            };

            if tui {
                let info = TuiInfo {
                    listen_addr: running.local_addr,
                    tls_enabled: running.tls_enabled,
                    auth_enabled,
                    recording_path: recording_path_str,
                    inject_delay_ms,
                };
                let tui_res =
                    run_tui(info, running.router.clone(), running.event_bus.clone()).await;
                if let Some(t) = recorder_task {
                    t.abort();
                }
                running.shutdown().await;
                tui_res?;
            } else {
                let scheme = if running.tls_enabled { "amqps" } else { "amqp" };
                let ws_info = running
                    .ws_local_addr
                    .map(|a| {
                        let ws_scheme = if running.tls_enabled { "wss" } else { "ws" };
                        format!(" | ws={ws_scheme}://{a}")
                    })
                    .unwrap_or_default();
                let http_info = running
                    .http_local_addr
                    .map(|a| format!(" | http=http://{a}"))
                    .unwrap_or_default();
                let wal_info = if running.recovered_messages > 0 {
                    format!(" | recovered={} msgs", running.recovered_messages)
                } else {
                    String::new()
                };
                println!(
                    "amqp-in-rust v{} listening on {scheme}://{}{ws_info}{http_info}{wal_info} | auth={auth_mode}{}{}",
                    env!("CARGO_PKG_VERSION"),
                    running.local_addr,
                    if inject_delay_ms > 0 {
                        format!(" | inject_delay={inject_delay_ms}ms")
                    } else {
                        String::new()
                    },
                    recording_path_str
                        .as_deref()
                        .map(|p| format!(" | recording={p}"))
                        .unwrap_or_default()
                );

                let mut rx = running.event_bus.subscribe();
                let log_task = tokio::spawn(async move {
                    while let Ok(ev) = rx.recv().await {
                        let ts = ev.timestamp.format("%H:%M:%S%.3f");
                        match ev.kind {
                            EventKind::ConnectionOpened {
                                conn_id,
                                peer_addr,
                                container_id,
                                sasl_mechanism,
                                user,
                            } => {
                                println!(
                                    "[{ts}] [conn#{conn_id}] OPENED {peer_addr} container='{container_id}' sasl={sasl_mechanism:?} user={user:?}"
                                );
                            }
                            EventKind::ConnectionClosed {
                                conn_id,
                                peer_addr,
                                reason,
                            } => {
                                println!("[{ts}] [conn#{conn_id}] CLOSED {peer_addr} ({reason})");
                            }
                            EventKind::FrameObserved {
                                conn_id,
                                direction,
                                channel,
                                frame_name,
                                summary,
                                ..
                            } => {
                                println!(
                                    "[{ts}] [conn#{conn_id} ch:{channel}] {} {frame_name:<12} {summary}",
                                    direction.arrow()
                                );
                            }
                            EventKind::MessageDeadLettered {
                                original_address,
                                dlq_address,
                                reason,
                            } => {
                                println!(
                                    "[{ts}] [DLQ] {original_address} -> {dlq_address} ({reason})"
                                );
                            }
                            _ => {}
                        }
                    }
                });

                tokio::signal::ctrl_c().await?;
                println!("\nShutting down...");
                log_task.abort();
                if let Some(t) = recorder_task {
                    t.abort();
                }
                running.shutdown().await;
            }
        }
        Commands::Send {
            addr,
            to,
            message,
            count,
            subject,
            ttl_ms,
            props,
            topic,
            user,
            password,
            tls,
            tls_ca,
            insecure,
        } => {
            let auth_owned = parse_auth(user.as_deref(), password.as_deref())?;
            let auth = auth_owned.as_ref().map(|(u, p)| (u.as_str(), p.as_str()));
            let tls_cfg = build_client_tls(tls, tls_ca, insecure);
            let mut app_props = Vec::with_capacity(props.len());
            for p in &props {
                app_props.push(parse_prop(p)?);
            }

            let mut client = SimpleClient::connect_with_tls(
                &addr,
                "amqp-in-rust-cli-send",
                auth,
                tls_cfg.as_ref(),
            )
            .await?;
            let mut msgs = Vec::with_capacity(count as usize);
            for i in 0..count {
                let text = if count == 1 {
                    message.clone()
                } else {
                    format!("{message} #{i}")
                };
                let mut msg = Message::from_text(text);
                if let Some(ttl) = ttl_ms {
                    msg.header = Some(MessageHeader {
                        ttl: Some(ttl),
                        ..Default::default()
                    });
                }
                if let Some(ref subj) = subject {
                    msg.properties = Some(MessageProperties {
                        subject: Some(subj.clone()),
                        ..Default::default()
                    });
                }
                msg.application_properties = app_props.clone();
                msgs.push(msg);
            }
            client.send_messages(&to, topic, &msgs).await?;
            println!("Sent {count} message(s) to '{to}'");
        }
        Commands::Recv {
            addr,
            from,
            count,
            topic,
            user,
            password,
            tls,
            tls_ca,
            insecure,
        } => {
            let auth_owned = parse_auth(user.as_deref(), password.as_deref())?;
            let auth = auth_owned.as_ref().map(|(u, p)| (u.as_str(), p.as_str()));
            let tls_cfg = build_client_tls(tls, tls_ca, insecure);
            let mut client = SimpleClient::connect_with_tls(
                &addr,
                "amqp-in-rust-cli-recv",
                auth,
                tls_cfg.as_ref(),
            )
            .await?;
            client
                .receive_messages(&from, topic, count, |did, msg| {
                    let body = msg
                        .body_as_utf8()
                        .unwrap_or_else(|| format!("{:?}", msg.body));
                    let subj = msg
                        .properties
                        .as_ref()
                        .and_then(|p| p.subject.as_deref())
                        .map(|s| format!(" subject='{s}'"))
                        .unwrap_or_default();
                    let props = if msg.application_properties.is_empty() {
                        String::new()
                    } else {
                        format!(" props={:?}", msg.application_properties)
                    };
                    println!("[delivery #{did}{subj}{props}] {body}");
                })
                .await?;
        }
        Commands::Replay {
            path,
            addr,
            speed,
            no_delay,
            user,
            password,
            tls,
            tls_ca,
            insecure,
        } => {
            let auth_owned = parse_auth(user.as_deref(), password.as_deref())?;
            let auth = auth_owned.as_ref().map(|(u, p)| (u.as_str(), p.as_str()));
            let tls_cfg = build_client_tls(tls, tls_ca, insecure);
            let stats =
                replay_file_with_tls(&path, &addr, speed, no_delay, auth, tls_cfg.as_ref()).await?;
            println!(
                "Replayed {} message(s) ({} bytes) from '{}' to '{addr}'",
                stats.total_messages,
                stats.total_bytes,
                path.display()
            );
        }
        Commands::Bench {
            addr,
            queue,
            messages,
            payload_bytes,
            user,
            password,
            tls,
            tls_ca,
            insecure,
        } => {
            let auth_owned = parse_auth(user.as_deref(), password.as_deref())?;
            let auth = auth_owned.as_ref().map(|(u, p)| (u.as_str(), p.as_str()));
            let tls_cfg = build_client_tls(tls, tls_ca, insecure);
            let report = run_benchmark(
                &addr,
                &queue,
                messages,
                payload_bytes,
                auth,
                tls_cfg.as_ref(),
            )
            .await?;
            println!(
                "Benchmarked {} messages ({} B each) in {:.2}s:\n  Throughput : {:.0} msg/s ({:.2} MiB/s)\n  Latency    : p50={:.2}ms  p95={:.2}ms  p99={:.2}ms",
                report.messages,
                report.payload_bytes,
                report.elapsed.as_secs_f64(),
                report.throughput_msg_per_sec,
                report.throughput_mib_per_sec,
                report.p50_ms,
                report.p95_ms,
                report.p99_ms
            );
        }
    }
    Ok(())
}
