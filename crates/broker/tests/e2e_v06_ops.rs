use std::time::Duration;

use amqp_broker::{run_benchmark, BrokerConfig, BrokerServer, RunningBroker};
use fe2o3_amqp::{Connection, Delivery, Receiver, Sender, Session};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

async fn start_broker(mut cfg: BrokerConfig) -> RunningBroker {
    cfg.listen = "127.0.0.1:0".parse().unwrap();
    BrokerServer::start(cfg)
        .await
        .expect("broker should bind ephemeral port")
}

async fn http_call(
    addr: std::net::SocketAddr,
    method: &str,
    path: &str,
    body: Option<&str>,
) -> (u16, serde_json::Value) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let payload = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
        payload.len()
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    stream.flush().await.unwrap();
    let mut resp = Vec::new();
    stream.read_to_end(&mut resp).await.unwrap();
    let text = String::from_utf8_lossy(&resp);
    let (head, json_body) = text.split_once("\r\n\r\n").expect("valid HTTP response");
    let status: u16 = head
        .lines()
        .next()
        .unwrap()
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let val = serde_json::from_str(json_body).expect("JSON response body");
    (status, val)
}

#[tokio::test]
async fn e2e_wal_persistence_recovers_unacked_messages_across_restart() {
    let data_dir = std::env::temp_dir().join(format!(
        "amqp-in-rust-wal-test-{}-{}",
        std::process::id(),
        chrono::Utc::now().timestamp_nanos_opt().unwrap_or(0)
    ));
    let _ = std::fs::remove_dir_all(&data_dir);

    // 1. Start broker #1 with WAL enabled, enqueue 3 messages, consume & ack only 1st.
    {
        let broker1 = start_broker(BrokerConfig {
            data_dir: Some(data_dir.clone()),
            ..Default::default()
        })
        .await;
        assert_eq!(broker1.recovered_messages, 0);
        let url = format!("amqp://{}", broker1.local_addr);
        let mut conn = Connection::open("wal-pub", url.as_str()).await.unwrap();
        let mut sess = Session::begin(&mut conn).await.unwrap();
        let mut sender = Sender::attach(&mut sess, "wal-s", "durable-q")
            .await
            .unwrap();
        sender.send("m-1-acked".to_string()).await.unwrap();
        sender.send("m-2-survives".to_string()).await.unwrap();
        sender.send("m-3-survives".to_string()).await.unwrap();

        let mut recv = Receiver::attach(&mut sess, "wal-r", "durable-q")
            .await
            .unwrap();
        let d1: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d1.body(), "m-1-acked");
        recv.accept(&d1).await.unwrap();
        // Wait briefly for WAL ack to flush, then shut down broker #1 with m-2 & m-3 still live.
        tokio::time::sleep(Duration::from_millis(80)).await;
        conn.close().await.unwrap();
        broker1.shutdown().await;
    }

    // 2. Restart broker #2 pointing to the same data_dir -> m-2 & m-3 recovered in FIFO order!
    {
        let broker2 = start_broker(BrokerConfig {
            data_dir: Some(data_dir.clone()),
            ..Default::default()
        })
        .await;
        assert_eq!(broker2.recovered_messages, 2);
        let url = format!("amqp://{}", broker2.local_addr);
        let mut conn = Connection::open("wal-rec", url.as_str()).await.unwrap();
        let mut sess = Session::begin(&mut conn).await.unwrap();
        let mut recv = Receiver::attach(&mut sess, "wal-r2", "durable-q")
            .await
            .unwrap();

        let r1: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
            .await
            .unwrap()
            .unwrap();
        let r2: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(r1.body(), "m-2-survives");
        assert_eq!(r2.body(), "m-3-survives");
        recv.accept(&r1).await.unwrap();
        recv.accept(&r2).await.unwrap();
        tokio::time::sleep(Duration::from_millis(80)).await;
        conn.close().await.unwrap();
        broker2.shutdown().await;
    }

    // 3. Restart broker #3 -> WAL compacted, 0 messages left.
    {
        let broker3 = start_broker(BrokerConfig {
            data_dir: Some(data_dir.clone()),
            ..Default::default()
        })
        .await;
        assert_eq!(broker3.recovered_messages, 0);
        broker3.shutdown().await;
    }

    let _ = std::fs::remove_dir_all(&data_dir);
}

#[tokio::test]
async fn e2e_http_management_api_health_publish_snapshot_purge_delete() {
    let broker = start_broker(BrokerConfig {
        http_listen: Some("127.0.0.1:0".parse().unwrap()),
        ..Default::default()
    })
    .await;
    let http_addr = broker.http_local_addr.expect("http listener bound");

    // 1. GET /health
    let (status, health) = http_call(http_addr, "GET", "/health", None).await;
    assert_eq!(status, 200);
    assert_eq!(health["status"], "ok");

    // 2. POST /api/entities/ci-jobs/publish
    let (status, pub_res) = http_call(
        http_addr,
        "POST",
        "/api/entities/ci-jobs/publish",
        Some(r#"{"body":"build-42","subject":"ci"}"#),
    )
    .await;
    assert_eq!(status, 200);
    assert_eq!(pub_res["published"], true);

    // 3. GET /api/entities & GET /api/snapshot
    let (status, entities) = http_call(http_addr, "GET", "/api/entities", None).await;
    assert_eq!(status, 200);
    let arr = entities.as_array().expect("entities array");
    assert_eq!(arr.len(), 1);
    assert_eq!(arr[0]["address"], "ci-jobs");
    assert_eq!(arr[0]["depth"], 1);

    let (status, snap) = http_call(http_addr, "GET", "/api/snapshot", None).await;
    assert_eq!(status, 200);
    assert!(snap["entities"].is_array());

    // 4. Consume via AMQP client to verify HTTP-published message is valid AMQP 1.0!
    let url = format!("amqp://{}", broker.local_addr);
    let mut conn = Connection::open("http-verify", url.as_str()).await.unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut recv = Receiver::attach(&mut sess, "hv-r", "ci-jobs")
        .await
        .unwrap();
    let d: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.body(), "build-42");
    recv.accept(&d).await.unwrap();
    recv.close().await.unwrap();
    conn.close().await.unwrap();

    // 5. Publish 2 more via HTTP, then POST /purge, then DELETE entity.
    let _ = http_call(
        http_addr,
        "POST",
        "/api/entities/ci-jobs/publish",
        Some(r#"{"body":"j1"}"#),
    )
    .await;
    let _ = http_call(
        http_addr,
        "POST",
        "/api/entities/ci-jobs/publish",
        Some(r#"{"body":"j2"}"#),
    )
    .await;
    let (status, purge) = http_call(http_addr, "POST", "/api/entities/ci-jobs/purge", None).await;
    assert_eq!(status, 200);
    assert_eq!(purge["purged"], 2);

    let (status, del) = http_call(http_addr, "DELETE", "/api/entities/ci-jobs", None).await;
    assert_eq!(status, 200);
    assert_eq!(del["deleted"], true);

    let (status, _) = http_call(http_addr, "DELETE", "/api/entities/ci-jobs", None).await;
    assert_eq!(status, 404);

    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_builtin_bench_produces_throughput_and_latency_report() {
    let broker = start_broker(BrokerConfig::default()).await;
    let report = run_benchmark(
        &broker.local_addr.to_string(),
        "bench-q",
        2500,
        128,
        None,
        None,
    )
    .await
    .expect("benchmark beyond 2048 session window should succeed");

    assert_eq!(report.messages, 2500);
    assert_eq!(report.payload_bytes, 128);
    assert!(report.throughput_msg_per_sec > 0.0);
    assert!(report.p99_ms >= report.p50_ms);

    broker.shutdown().await;
}
