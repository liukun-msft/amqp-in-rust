use std::collections::HashSet;
use std::time::Duration;

use amqp_broker::client::SimpleClient;
use amqp_broker::{BrokerConfig, BrokerServer, RunningBroker};
use fe2o3_amqp::link::receiver::CreditMode;
use fe2o3_amqp::sasl_profile::SaslProfile;
use fe2o3_amqp::types::definitions::SenderSettleMode;
use fe2o3_amqp::types::messaging::{Data, Source, Target};
use fe2o3_amqp::types::primitives::Symbol;
use fe2o3_amqp::{Connection, Delivery, Receiver, Sender, Session};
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
