use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use amqp_broker::client::SimpleClient;
use amqp_broker::{
    replay_file, spawn_recorder, BrokerConfig, BrokerServer, ClientTlsConfig, Direction, EventKind,
    RunningBroker, TlsConfig,
};
use amqp_codec::{
    AmqpFrameBody, Begin, Frame, Message as CodecMessage, Performative, ProtocolHeader,
    Value as CodecValue, DEFAULT_MAX_FRAME_SIZE,
};
use bytes::BytesMut;
use fe2o3_amqp::link::receiver::CreditMode;
use fe2o3_amqp::sasl_profile::SaslProfile;
use fe2o3_amqp::types::definitions::SenderSettleMode;
use fe2o3_amqp::types::messaging::{Data, Header, Message as FeMessage, Modified, Source, Target};
use fe2o3_amqp::types::primitives::Symbol;
use fe2o3_amqp::{Connection, Delivery, Receiver, Sender, Session};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::timeout;

async fn start_test_broker(mut config: BrokerConfig) -> RunningBroker {
    config.listen = "127.0.0.1:0".parse().unwrap();
    BrokerServer::start(config)
        .await
        .expect("broker should bind ephemeral port")
}

#[tokio::test]
async fn e2e_bare_amqp_and_sasl_anonymous_queue_fifo_and_competing_consumers() {
    let broker = start_test_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    // 1. Connect with SASL ANONYMOUS and publish 6 messages into a queue.
    let mut pub_conn = Connection::builder()
        .container_id("fe2o3-publisher")
        .sasl_profile(SaslProfile::Anonymous)
        .open(url.as_str())
        .await
        .expect("SASL ANONYMOUS open");
    let mut pub_sess = Session::begin(&mut pub_conn).await.expect("begin");
    let mut sender = Sender::attach(&mut pub_sess, "pub-link", "orders")
        .await
        .expect("attach sender");

    for i in 0..6 {
        let outcome = sender.send(format!("order-{i}")).await.expect("send order");
        outcome.accepted_or_else(|s| s).expect("accepted");
    }

    // 2. Connect two competing consumers using bare AMQP 1.0 (no SASL) and consume all 6 messages.
    let mut c1 = Connection::open("consumer-1", url.as_str())
        .await
        .expect("bare AMQP open 1");
    let mut s1 = Session::begin(&mut c1).await.unwrap();
    let mut r1 = Receiver::builder()
        .name("recv-1")
        .source("orders")
        .credit_mode(CreditMode::Manual)
        .attach(&mut s1)
        .await
        .unwrap();

    let mut c2 = Connection::open("consumer-2", url.as_str())
        .await
        .expect("bare AMQP open 2");
    let mut s2 = Session::begin(&mut c2).await.unwrap();
    let mut r2 = Receiver::builder()
        .name("recv-2")
        .source("orders")
        .credit_mode(CreditMode::Manual)
        .attach(&mut s2)
        .await
        .unwrap();

    // Grant 3 credits each so each competing consumer gets 3 distinct messages.
    r1.set_credit_mode(CreditMode::Manual);
    r2.set_credit_mode(CreditMode::Manual);
    r1.set_credit(3).await.unwrap();
    r2.set_credit(3).await.unwrap();

    let mut seen = HashSet::new();
    let mut c1_count = 0usize;
    let mut c2_count = 0usize;

    for _ in 0..3 {
        let d: Delivery<String> = timeout(Duration::from_secs(3), r1.recv())
            .await
            .expect("r1 timeout")
            .expect("r1 recv");
        seen.insert(d.body().clone());
        r1.accept(&d).await.unwrap();
        c1_count += 1;
    }
    for _ in 0..3 {
        let d: Delivery<String> = timeout(Duration::from_secs(3), r2.recv())
            .await
            .expect("r2 timeout")
            .expect("r2 recv");
        seen.insert(d.body().clone());
        r2.accept(&d).await.unwrap();
        c2_count += 1;
    }

    assert_eq!(c1_count, 3);
    assert_eq!(c2_count, 3);
    assert_eq!(seen.len(), 6);

    sender.close().await.unwrap();
    pub_sess.end().await.unwrap();
    pub_conn.close().await.unwrap();
    r1.close().await.unwrap();
    s1.end().await.unwrap();
    c1.close().await.unwrap();
    r2.close().await.unwrap();
    s2.end().await.unwrap();
    c2.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_topic_fanout_prefix_and_capability() {
    let broker = start_test_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn1 = Connection::open("topic-sub-1", url.as_str()).await.unwrap();
    let mut sess1 = Session::begin(&mut conn1).await.unwrap();
    let mut sub1 = Receiver::attach(&mut sess1, "sub-1", "topic://events")
        .await
        .unwrap();

    let mut conn2 = Connection::open("topic-sub-2", url.as_str()).await.unwrap();
    let mut sess2 = Session::begin(&mut conn2).await.unwrap();
    let mut sub2 = Receiver::attach(&mut sess2, "sub-2", "topic://events")
        .await
        .unwrap();

    // Also test capability-based topic ("alerts" without topic:// prefix).
    let cap_source = Source::builder()
        .address("alerts")
        .capabilities(vec![Symbol::from("topic")])
        .build();
    let mut cap_sub1 = Receiver::builder()
        .name("cap-sub-1")
        .source(cap_source.clone())
        .attach(&mut sess1)
        .await
        .unwrap();
    let mut cap_sub2 = Receiver::builder()
        .name("cap-sub-2")
        .source(cap_source)
        .attach(&mut sess2)
        .await
        .unwrap();

    let mut pub_conn = Connection::open("topic-pub", url.as_str()).await.unwrap();
    let mut pub_sess = Session::begin(&mut pub_conn).await.unwrap();
    let mut pub_prefix = Sender::attach(&mut pub_sess, "pub-events", "topic://events")
        .await
        .unwrap();
    let mut pub_cap = Sender::builder()
        .name("pub-alerts")
        .target(
            Target::builder()
                .address("alerts")
                .capabilities(vec![Symbol::from("topic")])
                .build(),
        )
        .attach(&mut pub_sess)
        .await
        .unwrap();

    // Give router a moment to process subscriptions before publishing.
    tokio::time::sleep(Duration::from_millis(50)).await;

    pub_prefix.send("broadcast-1".to_string()).await.unwrap();
    pub_cap.send("alert-1".to_string()).await.unwrap();

    let d1: Delivery<String> = timeout(Duration::from_secs(3), sub1.recv())
        .await
        .unwrap()
        .unwrap();
    let d2: Delivery<String> = timeout(Duration::from_secs(3), sub2.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d1.body(), "broadcast-1");
    assert_eq!(d2.body(), "broadcast-1");
    sub1.accept(&d1).await.unwrap();
    sub2.accept(&d2).await.unwrap();

    let a1: Delivery<String> = timeout(Duration::from_secs(3), cap_sub1.recv())
        .await
        .unwrap()
        .unwrap();
    let a2: Delivery<String> = timeout(Duration::from_secs(3), cap_sub2.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(a1.body(), "alert-1");
    assert_eq!(a2.body(), "alert-1");
    cap_sub1.accept(&a1).await.unwrap();
    cap_sub2.accept(&a2).await.unwrap();

    pub_conn.close().await.unwrap();
    conn1.close().await.unwrap();
    conn2.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_credit_flow_control_blocks_until_credit_granted() {
    let broker = start_test_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::open("flow-client", url.as_str()).await.unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "flow-pub", "flow-q")
        .await
        .unwrap();
    for i in 0..3 {
        sender.send(format!("m-{i}")).await.unwrap();
    }

    let mut recv = Receiver::builder()
        .name("flow-recv")
        .source("flow-q")
        .credit_mode(CreditMode::Manual)
        .attach(&mut sess)
        .await
        .unwrap();

    // With 0 credit granted, recv must time out.
    assert!(timeout(Duration::from_millis(200), recv.recv::<String>())
        .await
        .is_err());

    // Grant exactly 1 credit -> receive exactly 1 message, then block again.
    recv.set_credit(1).await.unwrap();
    let d0: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d0.body(), "m-0");
    recv.accept(&d0).await.unwrap();

    assert!(timeout(Duration::from_millis(200), recv.recv::<String>())
        .await
        .is_err());

    // Grant remaining 2 credits -> receive m-1 and m-2 in FIFO order.
    recv.set_credit(2).await.unwrap();
    let d1: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    let d2: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d1.body(), "m-1");
    assert_eq!(d2.body(), "m-2");
    recv.accept(&d1).await.unwrap();
    recv.accept(&d2).await.unwrap();

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_settlement_released_modified_rejected_dlq_and_disconnect_redelivery() {
    let broker = start_test_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut pub_conn = Connection::open("settle-pub", url.as_str()).await.unwrap();
    let mut pub_sess = Session::begin(&mut pub_conn).await.unwrap();
    let mut sender = Sender::attach(&mut pub_sess, "settle-s", "work")
        .await
        .unwrap();
    sender
        .send("task-release-then-reject".to_string())
        .await
        .unwrap();

    // Consumer 1 releases, receives again, rejects -> goes to dlq/work.
    let mut c1 = Connection::open("settle-c1", url.as_str()).await.unwrap();
    let mut s1 = Session::begin(&mut c1).await.unwrap();
    let mut r1 = Receiver::attach(&mut s1, "settle-r1", "work")
        .await
        .unwrap();

    let first: Delivery<String> = timeout(Duration::from_secs(2), r1.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.body(), "task-release-then-reject");
    r1.release(&first).await.unwrap();

    let second: Delivery<String> = timeout(Duration::from_secs(2), r1.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.body(), "task-release-then-reject");
    r1.reject(&second, None).await.unwrap();

    // Verify rejected message arrived in dlq/work!
    let mut dlq_recv = Receiver::attach(&mut s1, "dlq-r", "dlq/work")
        .await
        .unwrap();
    let dead: Delivery<String> = timeout(Duration::from_secs(2), dlq_recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dead.body(), "task-release-then-reject");
    dlq_recv.accept(&dead).await.unwrap();

    // Abrupt disconnect redelivery: send a new message, c1 receives unsettled and drops without settling.
    sender.send("task-disconnect".to_string()).await.unwrap();
    let unsettled: Delivery<String> = timeout(Duration::from_secs(2), r1.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unsettled.body(), "task-disconnect");
    // Drop connection abruptly without accepting/closing!
    drop(r1);
    drop(dlq_recv);
    drop(s1);
    drop(c1);

    // Consumer 2 connects and receives the redelivered message with delivery_count >= 1.
    let mut c2 = Connection::open("settle-c2", url.as_str()).await.unwrap();
    let mut s2 = Session::begin(&mut c2).await.unwrap();
    let mut r2 = Receiver::attach(&mut s2, "settle-r2", "work")
        .await
        .unwrap();
    let redelivered: Delivery<String> = timeout(Duration::from_secs(3), r2.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(redelivered.body(), "task-disconnect");
    assert!(
        redelivered
            .message()
            .header
            .as_ref()
            .is_some_and(|h| h.delivery_count >= 1),
        "expected redelivered message to have delivery_count >= 1"
    );
    r2.accept(&redelivered).await.unwrap();

    // Also verify pre-settled delivery mode works cleanly.
    let mut ps_sender = Sender::builder()
        .name("ps-s")
        .target("presettled-q")
        .sender_settle_mode(SenderSettleMode::Settled)
        .attach(&mut pub_sess)
        .await
        .unwrap();
    ps_sender.send("fire-and-forget".to_string()).await.unwrap();
    let mut ps_recv = Receiver::builder()
        .name("ps-r")
        .source("presettled-q")
        .sender_settle_mode(SenderSettleMode::Settled)
        .attach(&mut s2)
        .await
        .unwrap();
    let ps_d: Delivery<String> = timeout(Duration::from_secs(2), ps_recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ps_d.body(), "fire-and-forget");

    c2.close().await.unwrap();
    pub_conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_multiframe_large_message_reassembly_and_fragmentation() {
    // Use small max_frame_size (1024) to force multi-frame transfers in BOTH directions.
    let cfg = BrokerConfig {
        max_frame_size: 1024,
        ..Default::default()
    };
    let broker = start_test_broker(cfg).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::builder()
        .container_id("big-msg-client")
        .max_frame_size(1024)
        .open(url.as_str())
        .await
        .unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "big-s", "big-q").await.unwrap();
    let mut recv = Receiver::attach(&mut sess, "big-r", "big-q").await.unwrap();

    let payload: Vec<u8> = (0..12_000).map(|i| (i % 251) as u8).collect();
    sender.send(Data::from(payload.clone())).await.unwrap();

    let delivery: Delivery<Data> = timeout(Duration::from_secs(5), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(delivery.body().0.as_ref(), payload.as_slice());
    recv.accept(&delivery).await.unwrap();

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_heartbeat_keeps_idle_connection_alive_and_builtin_cli_client_roundtrip() {
    let broker = start_test_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    // Client requests 600ms idle_time_out; broker sends heartbeats every ~300ms.
    let mut conn = Connection::builder()
        .container_id("hb-client")
        .idle_time_out(600u32)
        .open(url.as_str())
        .await
        .unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "hb-s", "hb-q").await.unwrap();

    // Sleep longer than 2x idle_time_out to prove heartbeats kept the connection alive.
    tokio::time::sleep(Duration::from_millis(1400)).await;

    sender.send("still-alive".to_string()).await.unwrap();
    sender.close().await.unwrap();
    sess.end().await.unwrap();
    conn.close().await.unwrap();

    // Read that message using our built-in SimpleClient (`recv`).
    let mut cli = SimpleClient::connect(&broker.local_addr.to_string(), "cli-test", None)
        .await
        .unwrap();
    let mut got = Vec::new();
    cli.receive_messages("hb-q", false, Some(1), |_did, msg| {
        got.push(msg.body_as_utf8().unwrap_or_default());
    })
    .await
    .unwrap();
    assert_eq!(got, vec!["still-alive".to_string()]);

    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_sasl_plain_auth_accepts_valid_and_rejects_invalid_or_unauthenticated() {
    let mut users = HashMap::new();
    users.insert("alice".to_string(), "s3cr3t".to_string());
    let broker = start_test_broker(BrokerConfig {
        users,
        ..Default::default()
    })
    .await;
    let url = format!("amqp://{}", broker.local_addr);

    // 1. Bare AMQP without SASL must fail.
    assert!(Connection::open("no-auth", url.as_str()).await.is_err());

    // 2. SASL ANONYMOUS must fail when users are configured.
    assert!(Connection::builder()
        .container_id("anon-client")
        .sasl_profile(SaslProfile::Anonymous)
        .open(url.as_str())
        .await
        .is_err());

    // 3. SASL PLAIN with wrong password must fail.
    assert!(Connection::builder()
        .container_id("bad-pass")
        .sasl_profile(SaslProfile::Plain {
            username: "alice".to_string(),
            password: "wrong".to_string(),
        })
        .open(url.as_str())
        .await
        .is_err());

    // 4. SASL PLAIN with valid credentials succeeds.
    let mut conn = Connection::builder()
        .container_id("alice-client")
        .sasl_profile(SaslProfile::Plain {
            username: "alice".to_string(),
            password: "s3cr3t".to_string(),
        })
        .open(url.as_str())
        .await
        .expect("valid SASL PLAIN should succeed");
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut recv = Receiver::attach(&mut sess, "auth-r", "secure-q")
        .await
        .unwrap();

    // Publish 2 messages with application properties using built-in SimpleClient + SASL PLAIN.
    let mut cli = SimpleClient::connect(
        &broker.local_addr.to_string(),
        "cli-auth",
        Some(("alice", "s3cr3t")),
    )
    .await
    .unwrap();
    let mut m1 = CodecMessage::from_text("secret-1");
    m1.application_properties = vec![("tenant".into(), CodecValue::String("acme".into()))];
    let m2 = CodecMessage::from_text("secret-2");
    cli.send_messages("secure-q", false, &[m1, m2])
        .await
        .unwrap();

    let d1: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    let d2: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d1.body(), "secret-1");
    assert_eq!(d2.body(), "secret-2");
    assert!(d1
        .message()
        .application_properties
        .as_ref()
        .is_some_and(|p| p.0.contains_key("tenant")));
    recv.accept(&d1).await.unwrap();
    recv.accept(&d2).await.unwrap();

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_ttl_expiration_and_proactive_cleanup() {
    let broker = start_test_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::open("ttl-client", url.as_str()).await.unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "ttl-s", "ttl-q").await.unwrap();

    let expiring = FeMessage::builder()
        .header(Header {
            ttl: Some(150),
            ..Default::default()
        })
        .value("ephemeral".to_string())
        .build();
    sender.send(expiring).await.unwrap();
    sender.send("persistent".to_string()).await.unwrap();

    // Wait for TTL (150ms) + proactive sweeper tick (250ms).
    tokio::time::sleep(Duration::from_millis(500)).await;

    let snap = broker.router.snapshot().await;
    let q = snap
        .entities
        .iter()
        .find(|e| e.address == "ttl-q")
        .expect("ttl-q exists");
    assert_eq!(q.depth, 1, "expired message should be proactively swept");

    let mut recv = Receiver::attach(&mut sess, "ttl-r", "ttl-q").await.unwrap();
    let d: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.body(), "persistent");
    recv.accept(&d).await.unwrap();

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_flow_drain_and_session_window_refresh() {
    // Small initial_incoming_window = 8 verifies session window refresh under burst traffic.
    let broker = start_test_broker(BrokerConfig {
        initial_incoming_window: 8,
        initial_sender_credit: 8,
        ..Default::default()
    })
    .await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::open("drain-client", url.as_str())
        .await
        .unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "drain-s", "drain-q")
        .await
        .unwrap();

    // Enqueue 2 messages, then attach manual receiver with credit=5 and call drain().
    sender.send("d-0".to_string()).await.unwrap();
    sender.send("d-1".to_string()).await.unwrap();

    let mut recv = Receiver::builder()
        .name("drain-r")
        .source("drain-q")
        .credit_mode(CreditMode::Manual)
        .attach(&mut sess)
        .await
        .unwrap();
    recv.set_credit(5).await.unwrap();

    let first: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    let second: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.body(), "d-0");
    assert_eq!(second.body(), "d-1");
    recv.accept(&first).await.unwrap();
    recv.accept(&second).await.unwrap();

    // Drain remaining 3 credits back to 0.
    timeout(Duration::from_secs(2), recv.drain())
        .await
        .expect("drain should complete promptly")
        .expect("drain ok");

    // Publish another message; since credit was drained to 0, it must NOT arrive yet.
    sender.send("d-2".to_string()).await.unwrap();
    assert!(timeout(Duration::from_millis(250), recv.recv::<String>())
        .await
        .is_err());

    // Verify broker router snapshot reflects drained credit=0 and advanced delivery_count=5.
    let snap = broker.router.snapshot().await;
    let drain_link = snap
        .links
        .iter()
        .find(|l| l.address == "drain-q" && l.role.starts_with("Broker->Client"))
        .expect("drain-q sender link");
    assert_eq!(drain_link.link_credit, 0);
    assert_eq!(drain_link.delivery_count, 5);

    // Granting 1 new credit after drain proves client synced delivery_count=5 from our drain Flow!
    recv.set_credit(1).await.unwrap();
    let third: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(third.body(), "d-2");
    recv.accept(&third).await.unwrap();

    // Burst 24 messages through the small (window=8, credit=8) session/link to test refresh.
    let mut burst_s = Sender::attach(&mut sess, "burst-s", "burst-q")
        .await
        .unwrap();
    for i in 0..24 {
        burst_s.send(format!("b-{i}")).await.unwrap();
    }
    let mut burst_r = Receiver::attach(&mut sess, "burst-r", "burst-q")
        .await
        .unwrap();
    for i in 0..24 {
        let d: Delivery<String> = timeout(Duration::from_secs(3), burst_r.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.body(), &format!("b-{i}"));
        burst_r.accept(&d).await.unwrap();
    }

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_max_delivery_count_auto_dead_letter() {
    let broker = start_test_broker(BrokerConfig {
        max_delivery_count: 3,
        ..Default::default()
    })
    .await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::open("dlq-client", url.as_str()).await.unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "dlq-s", "retry-q").await.unwrap();
    sender.send("poison-pill".to_string()).await.unwrap();

    let mut recv = Receiver::attach(&mut sess, "dlq-r", "retry-q")
        .await
        .unwrap();
    for expected_dc in 0u32..3 {
        let d: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(d.body(), "poison-pill");
        let actual_dc = d.message().header.as_ref().map_or(0, |h| h.delivery_count);
        assert_eq!(actual_dc, expected_dc);
        recv.modify(
            &d,
            Modified {
                delivery_failed: Some(true),
                undeliverable_here: None,
                message_annotations: None,
            },
        )
        .await
        .unwrap();
    }

    // After 3 failed deliveries, message must be auto-moved to dlq/retry-q.
    let mut dlq_recv = Receiver::attach(&mut sess, "dlq-out", "dlq/retry-q")
        .await
        .unwrap();
    let dead: Delivery<String> = timeout(Duration::from_secs(2), dlq_recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(dead.body(), "poison-pill");
    dlq_recv.accept(&dead).await.unwrap();

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_tls_amqps_with_sasl_plain_and_inject_delay() {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .expect("generate self-signed cert");
    let cert_pem = cert.cert.pem().into_bytes();
    let key_pem = cert.key_pair.serialize_pem().into_bytes();
    let cert_der = cert.cert.der().clone();

    let mut users = HashMap::new();
    users.insert("tlsuser".to_string(), "tlspass".to_string());

    let broker = start_test_broker(BrokerConfig {
        users,
        tls: Some(TlsConfig::Pem { cert_pem, key_pem }),
        inject_delay_ms: 40,
        ..Default::default()
    })
    .await;
    assert!(broker.tls_enabled);

    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(cert_der).unwrap();
    let client_cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::aws_lc_rs::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(root_store)
    .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(client_cfg.clone()));

    let url = format!("amqps://localhost:{}", broker.local_addr.port());
    // Test 1: Direct AMQPS (alt_tls_establishment = true, RabbitMQ / Azure Service Bus style).
    let mut conn = Connection::builder()
        .container_id("tls-direct-client")
        .alt_tls_establishment(true)
        .rustls_connector(connector)
        .sasl_profile(SaslProfile::Plain {
            username: "tlsuser".to_string(),
            password: "tlspass".to_string(),
        })
        .open(url.as_str())
        .await
        .expect("Direct TLS + SASL PLAIN open should succeed");

    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "tls-s", "tls-q").await.unwrap();
    let mut recv = Receiver::attach(&mut sess, "tls-r", "tls-q").await.unwrap();

    let start = Instant::now();
    sender.send("encrypted-hello".to_string()).await.unwrap();
    let d: Delivery<String> = timeout(Duration::from_secs(3), recv.recv())
        .await
        .unwrap()
        .unwrap();
    let elapsed = start.elapsed();

    assert_eq!(d.body(), "encrypted-hello");
    assert!(
        elapsed >= Duration::from_millis(70),
        "expected injected delay >= 70ms (2x40ms), got {elapsed:?}"
    );
    recv.accept(&d).await.unwrap();
    conn.close().await.unwrap();

    // Test 2: Standard AMQP 1.0 Section 5.2.1 protocol-header TLS (`AMQP\2\1\0\0`).
    let connector2 = tokio_rustls::TlsConnector::from(Arc::new(client_cfg));
    let mut conn2 = Connection::builder()
        .container_id("tls-header-client")
        .rustls_connector(connector2)
        .sasl_profile(SaslProfile::Plain {
            username: "tlsuser".to_string(),
            password: "tlspass".to_string(),
        })
        .open(url.as_str())
        .await
        .expect("AMQP-TLS header + SASL PLAIN open should succeed");
    conn2.close().await.unwrap();

    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_jsonl_record_and_replay_preserves_queue_and_topic_messages() {
    let rec_path =
        std::env::temp_dir().join(format!("amqp-in-rust-rec-{}.jsonl", std::process::id()));
    let _ = std::fs::remove_file(&rec_path);

    // 1. Start broker #1 with JSONL recorder attached.
    let broker1 = start_test_broker(BrokerConfig::default()).await;
    let rec_task =
        spawn_recorder(rec_path.clone(), broker1.event_bus.clone()).expect("spawn recorder");

    let url1 = format!("amqp://{}", broker1.local_addr);
    let mut c1 = Connection::open("rec-pub", url1.as_str()).await.unwrap();
    let mut s1 = Session::begin(&mut c1).await.unwrap();
    let mut q_sender = Sender::attach(&mut s1, "rec-qs", "orders-rec")
        .await
        .unwrap();
    let mut t_sender = Sender::attach(&mut s1, "rec-ts", "topic://ticks")
        .await
        .unwrap();

    q_sender.send(r#"{"id":1}"#.to_string()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(30)).await;
    // Include a large payload (> 1024B) to also verify multi-frame replay fragmentation.
    let large_body = "X".repeat(3_000);
    q_sender.send(large_body.clone()).await.unwrap();
    t_sender.send("tick-100".to_string()).await.unwrap();

    // Wait briefly for recorder task to flush lines to disk.
    tokio::time::sleep(Duration::from_millis(100)).await;
    rec_task.abort();
    c1.close().await.unwrap();
    broker1.shutdown().await;

    // 2. Start fresh broker #2 with small max_frame_size=1024, attach topic subscriber, and replay!
    let broker2 = start_test_broker(BrokerConfig {
        max_frame_size: 1024,
        ..Default::default()
    })
    .await;
    let url2 = format!("amqp://{}", broker2.local_addr);
    let mut c2 = Connection::open("replay-sub", url2.as_str()).await.unwrap();
    let mut s2 = Session::begin(&mut c2).await.unwrap();
    let mut t_recv = Receiver::attach(&mut s2, "replay-tr", "topic://ticks")
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(40)).await;

    let stats = replay_file(&rec_path, &broker2.local_addr.to_string(), 2.0, false, None)
        .await
        .expect("replay should succeed");
    assert_eq!(stats.total_messages, 3);
    assert!(stats.total_bytes > 3_000);

    // Verify topic subscriber received replayed topic message.
    let td: Delivery<String> = timeout(Duration::from_secs(2), t_recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(td.body(), "tick-100");
    t_recv.accept(&td).await.unwrap();

    // Verify queue received both replayed queue messages in order (including multi-frame large body).
    let mut q_recv = Receiver::attach(&mut s2, "replay-qr", "orders-rec")
        .await
        .unwrap();
    let qd1: Delivery<String> = timeout(Duration::from_secs(2), q_recv.recv())
        .await
        .unwrap()
        .unwrap();
    let qd2: Delivery<String> = timeout(Duration::from_secs(2), q_recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(qd1.body(), r#"{"id":1}"#);
    assert_eq!(qd2.body(), &large_body);
    q_recv.accept(&qd1).await.unwrap();
    q_recv.accept(&qd2).await.unwrap();

    c2.close().await.unwrap();
    broker2.shutdown().await;
    let _ = std::fs::remove_file(&rec_path);
}

#[tokio::test]
async fn e2e_sasl_password_redacted_and_inbound_frame_sizes_tracked() {
    let mut users = HashMap::new();
    let secret = "super-secret-password-999";
    users.insert("alice".to_string(), secret.to_string());
    let broker = start_test_broker(BrokerConfig {
        users,
        ..Default::default()
    })
    .await;

    let mut ev_rx = broker.event_bus.subscribe();
    let mut cli = SimpleClient::connect(
        &broker.local_addr.to_string(),
        "redact-check",
        Some(("alice", secret)),
    )
    .await
    .unwrap();
    cli.send_message("redact-q", false, &CodecMessage::from_text("ok"))
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut saw_sasl_init = false;
    let mut saw_inbound_open = false;
    while let Ok(ev) = ev_rx.try_recv() {
        if let EventKind::FrameObserved {
            direction,
            frame_name,
            summary,
            size_bytes,
            ..
        } = ev.kind
        {
            assert!(
                !summary.contains(secret),
                "SASL secret leaked in observed frame {frame_name}: {summary}"
            );
            if frame_name == "SASL-INIT" && direction == Direction::In {
                saw_sasl_init = true;
                assert!(summary.contains("redacted"));
                assert!(size_bytes > 0, "SASL-INIT wire size must be non-zero");
            }
            if frame_name == "OPEN" && direction == Direction::In {
                saw_inbound_open = true;
                assert!(size_bytes > 0, "inbound OPEN wire size must be non-zero");
            }
        }
    }
    assert!(saw_sasl_init, "expected to observe inbound SASL-INIT");
    assert!(saw_inbound_open, "expected to observe inbound OPEN");

    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_modified_undeliverable_here_routes_to_other_consumer() {
    let broker = start_test_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut pub_c = Connection::open("u-pub", url.as_str()).await.unwrap();
    let mut pub_s = Session::begin(&mut pub_c).await.unwrap();
    let mut sender = Sender::attach(&mut pub_s, "u-s", "u-q").await.unwrap();

    let mut c1 = Connection::open("u-c1", url.as_str()).await.unwrap();
    let mut s1 = Session::begin(&mut c1).await.unwrap();
    let mut r1 = Receiver::builder()
        .name("u-r1")
        .source("u-q")
        .credit_mode(CreditMode::Manual)
        .attach(&mut s1)
        .await
        .unwrap();

    let mut c2 = Connection::open("u-c2", url.as_str()).await.unwrap();
    let mut s2 = Session::begin(&mut c2).await.unwrap();
    let mut r2 = Receiver::builder()
        .name("u-r2")
        .source("u-q")
        .credit_mode(CreditMode::Manual)
        .attach(&mut s2)
        .await
        .unwrap();

    // Give only r1 credit first so it definitely receives the message first.
    r1.set_credit(2).await.unwrap();
    sender.send("picky-job".to_string()).await.unwrap();

    let d1: Delivery<String> = timeout(Duration::from_secs(2), r1.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d1.body(), "picky-job");

    // Mark undeliverable_here = true; r1 still has 1 credit, so it must NOT get it back.
    r1.modify(
        &d1,
        Modified {
            delivery_failed: Some(true),
            undeliverable_here: Some(true),
            message_annotations: None,
        },
    )
    .await
    .unwrap();
    assert!(
        timeout(Duration::from_millis(200), r1.recv::<String>())
            .await
            .is_err(),
        "r1 should not receive a message it marked undeliverable_here"
    );

    // Grant r2 credit -> r2 receives the message immediately!
    r2.set_credit(1).await.unwrap();
    let d2: Delivery<String> = timeout(Duration::from_secs(2), r2.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d2.body(), "picky-job");
    r2.accept(&d2).await.unwrap();

    c1.close().await.unwrap();
    c2.close().await.unwrap();
    pub_c.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_max_message_size_rejects_oversized_multiframe_transfer() {
    let broker = start_test_broker(BrokerConfig {
        max_frame_size: 1024,
        max_message_size: 2048,
        ..Default::default()
    })
    .await;

    // Built-in SimpleClient sends a 4000B payload split across 1024B frames -> broker must Detach.
    let mut cli = SimpleClient::connect(&broker.local_addr.to_string(), "oversized-cli", None)
        .await
        .unwrap();
    let big_msg = CodecMessage::from_text("Z".repeat(4000));
    let err = cli
        .send_message("limit-q", false, &big_msg)
        .await
        .expect_err("oversized message should be rejected with Detach");
    assert!(
        err.to_string().contains("Detach") || err.to_string().contains("message-size-exceeded"),
        "expected Detach error, got: {err}"
    );

    // Broker must remain healthy and accept messages within max_message_size.
    let mut ok_cli = SimpleClient::connect(&broker.local_addr.to_string(), "ok-cli", None)
        .await
        .unwrap();
    ok_cli
        .send_message("limit-q", false, &CodecMessage::from_text("small-ok"))
        .await
        .unwrap();

    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_illegal_frame_before_open_returns_close_error() {
    let broker = start_test_broker(BrokerConfig::default()).await;
    let mut stream = TcpStream::connect(broker.local_addr).await.unwrap();

    stream
        .write_all(&ProtocolHeader::Amqp10.to_bytes())
        .await
        .unwrap();
    let mut hdr = [0u8; 8];
    stream.read_exact(&mut hdr).await.unwrap();
    assert_eq!(hdr, ProtocolHeader::Amqp10.to_bytes());

    // Send BEGIN without sending OPEN first.
    let mut out = BytesMut::new();
    Frame::amqp(
        0,
        Performative::Begin(Begin {
            remote_channel: None,
            next_outgoing_id: 0,
            incoming_window: 100,
            outgoing_window: 100,
            ..Default::default()
        }),
    )
    .encode(&mut out, DEFAULT_MAX_FRAME_SIZE)
    .unwrap();
    stream.write_all(&out).await.unwrap();

    let mut in_buf = BytesMut::with_capacity(512);
    let reply = timeout(Duration::from_secs(2), async {
        loop {
            if let Some(f) = Frame::decode(&mut in_buf, DEFAULT_MAX_FRAME_SIZE).unwrap() {
                return f;
            }
            let n = stream.read_buf(&mut in_buf).await.unwrap();
            assert!(n > 0, "expected Close frame before EOF");
        }
    })
    .await
    .expect("broker should respond with Close");

    match reply {
        Frame::Amqp {
            body: AmqpFrameBody::Performative { performative, .. },
            ..
        } => match *performative {
            Performative::Close(c) => {
                let err = c.error.expect("Close should contain AmqpError");
                assert_eq!(err.condition, "amqp:illegal-state");
            }
            other => panic!("expected Close, got {other:?}"),
        },
        other => panic!("expected AMQP Close, got {other:?}"),
    }

    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_slow_consumer_does_not_block_router_for_other_clients() {
    let broker = start_test_broker(BrokerConfig {
        outbound_queue_capacity: 2,
        ..Default::default()
    })
    .await;
    let url = format!("amqp://{}", broker.local_addr);

    // Attach a consumer with large credit that stops polling recv(), saturating its buffers.
    let mut slow_c = Connection::open("slow-c", url.as_str()).await.unwrap();
    let mut slow_s = Session::begin(&mut slow_c).await.unwrap();
    let _slow_r = Receiver::attach(&mut slow_s, "slow-r", "slow-q")
        .await
        .unwrap();

    let mut pub_c = Connection::open("burst-pub", url.as_str()).await.unwrap();
    let mut pub_s = Session::begin(&mut pub_c).await.unwrap();
    let mut slow_sender = Sender::attach(&mut pub_s, "slow-s", "slow-q")
        .await
        .unwrap();
    for i in 0..40 {
        slow_sender.send(format!("flood-{i}")).await.unwrap();
    }

    // Another healthy queue must remain completely responsive with zero blocking!
    let mut fast_sender = Sender::attach(&mut pub_s, "fast-s", "fast-q")
        .await
        .unwrap();
    let mut fast_recv = Receiver::attach(&mut pub_s, "fast-r", "fast-q")
        .await
        .unwrap();
    fast_sender.send("fast-ok".to_string()).await.unwrap();

    let d: Delivery<String> = timeout(Duration::from_secs(2), fast_recv.recv())
        .await
        .expect("healthy client must not be blocked by slow consumer")
        .unwrap();
    assert_eq!(d.body(), "fast-ok");
    fast_recv.accept(&d).await.unwrap();

    // Router snapshot must also respond promptly.
    let snap = timeout(Duration::from_secs(1), broker.router.snapshot())
        .await
        .expect("router snapshot must not deadlock");
    assert!(snap.entities.iter().any(|e| e.address == "fast-q"));

    pub_c.close().await.unwrap();
    drop(_slow_r);
    drop(slow_s);
    drop(slow_c);
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_builtin_cli_client_supports_tls_ca_and_insecure() {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .expect("generate self-signed cert");
    let cert_pem = cert.cert.pem().into_bytes();
    let key_pem = cert.key_pair.serialize_pem().into_bytes();

    let mut users = HashMap::new();
    users.insert("cliuser".to_string(), "clipass".to_string());

    let broker = start_test_broker(BrokerConfig {
        users,
        tls: Some(TlsConfig::Pem {
            cert_pem: cert_pem.clone(),
            key_pem,
        }),
        ..Default::default()
    })
    .await;

    let addr = format!("localhost:{}", broker.local_addr.port());

    // 1. Send with verified custom CA PEM.
    let ca_tls = ClientTlsConfig {
        ca_cert_pem: Some(cert_pem),
        ..Default::default()
    };
    let mut sender_cli = SimpleClient::connect_with_tls(
        &addr,
        "cli-tls-send",
        Some(("cliuser", "clipass")),
        Some(&ca_tls),
    )
    .await
    .expect("SimpleClient TLS with custom CA should connect");
    sender_cli
        .send_message(
            "cli-tls-q",
            false,
            &CodecMessage::from_text("hello-over-tls"),
        )
        .await
        .unwrap();

    // 2. Receive with --insecure mode (for self-signed dev certs).
    let insecure_tls = ClientTlsConfig {
        insecure: true,
        ..Default::default()
    };
    let mut recv_cli = SimpleClient::connect_with_tls(
        &addr,
        "cli-tls-recv",
        Some(("cliuser", "clipass")),
        Some(&insecure_tls),
    )
    .await
    .expect("SimpleClient TLS --insecure should connect");
    let mut got = Vec::new();
    recv_cli
        .receive_messages("cli-tls-q", false, Some(1), |_did, msg| {
            got.push(msg.body_as_utf8().unwrap_or_default());
        })
        .await
        .unwrap();
    assert_eq!(got, vec!["hello-over-tls".to_string()]);

    broker.shutdown().await;
}
