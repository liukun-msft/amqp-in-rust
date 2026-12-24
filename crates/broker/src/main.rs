use std::net::SocketAddr;

use amqp_broker::client::SimpleClient;
use amqp_broker::{BrokerConfig, BrokerServer, EventKind};
use amqp_codec::{Message, MessageProperties};
use anyhow::Result;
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

        /// Broker AMQP container-id
        #[arg(long, default_value = "amqp-in-rust")]
        container_id: String,

        /// Maximum AMQP frame size in bytes
        #[arg(long, default_value_t = 65536)]
        max_frame_size: u32,

        /// Idle timeout advertised in OPEN (milliseconds)
        #[arg(long, default_value_t = 60000)]
        idle_timeout_ms: u32,
    },
    /// Publish a message to a queue or topic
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

        /// Optional AMQP subject property
        #[arg(long)]
        subject: Option<String>,

        /// Treat destination as a Topic
        #[arg(long)]
        topic: bool,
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
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Serve {
            listen,
            container_id,
            max_frame_size,
            idle_timeout_ms,
        } => {
            let cfg = BrokerConfig {
                listen,
                container_id,
                max_frame_size,
                idle_time_out_ms: idle_timeout_ms,
                ..Default::default()
            };
            let running = BrokerServer::start(cfg).await?;
            println!(
                "amqp-in-rust v{} listening on amqp://{}",
                env!("CARGO_PKG_VERSION"),
                running.local_addr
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
                            println!("[{ts}] [DLQ] {original_address} -> {dlq_address} ({reason})");
                        }
                        _ => {}
                    }
                }
            });

            tokio::signal::ctrl_c().await?;
            println!("\nShutting down...");
            log_task.abort();
            running.shutdown().await;
        }
        Commands::Send {
            addr,
            to,
            message,
            subject,
            topic,
        } => {
            let mut client = SimpleClient::connect(&addr, "amqp-in-rust-cli-send", None).await?;
            let mut msg = Message::from_text(message);
            if let Some(subj) = subject {
                msg.properties = Some(MessageProperties {
                    subject: Some(subj),
                    ..Default::default()
                });
            }
            client.send_message(&to, topic, &msg).await?;
            println!("Sent 1 message to '{to}'");
        }
        Commands::Recv {
            addr,
            from,
            count,
            topic,
        } => {
            let mut client = SimpleClient::connect(&addr, "amqp-in-rust-cli-recv", None).await?;
            client
                .receive_messages(&from, topic, count, |did, msg| {
                    let body = msg
                        .body_as_utf8()
                        .unwrap_or_else(|| format!("{:?}", msg.body));
                    println!("[delivery #{did}] {body}");
                })
                .await?;
        }
    }
    Ok(())
}
