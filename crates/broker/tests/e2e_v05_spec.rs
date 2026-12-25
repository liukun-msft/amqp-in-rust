use std::time::Duration;

use amqp_broker::{BrokerConfig, BrokerServer, RunningBroker};
use amqp_codec::{
    AmqpFrameBody, Attach, Begin, Detach, Flow, Frame, Open, Performative, ProtocolHeader, Role,
    Source, DEFAULT_MAX_FRAME_SIZE,
};
use bytes::BytesMut;
use fe2o3_amqp::transaction::{
    Controller, Transaction, TransactionDischarge, TransactionPosting, TransactionRetirement,
};
use fe2o3_amqp::types::definitions::ReceiverSettleMode;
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

#[tokio::test]
async fn e2e_part4_local_transaction_commit_and_rollback() {
    let broker = start_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::open("txn-client", url.as_str()).await.unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();

    let controller = Controller::attach(&mut sess, "txn-ctrl")
        .await
        .expect("attach transaction coordinator");
    let mut sender = Sender::attach(&mut sess, "txn-s", "txn-q").await.unwrap();
    let mut recv = Receiver::attach(&mut sess, "txn-r", "txn-q").await.unwrap();

    // 1. Transactional publish + ROLLBACK -> message must NOT appear on queue.
    let txn_rb = Transaction::declare(&controller, None)
        .await
        .expect("declare txn 1");
    txn_rb
        .post(&mut sender, "rolled-back-msg".to_string())
        .await
        .expect("post inside txn 1");
    // Before discharge, message must not be visible.
    assert!(timeout(Duration::from_millis(120), recv.recv::<String>())
        .await
        .is_err());
    txn_rb.rollback().await.expect("rollback txn 1");
    assert!(timeout(Duration::from_millis(120), recv.recv::<String>())
        .await
        .is_err());

    // 2. Transactional publish + COMMIT -> both messages become visible atomically.
    let txn_ok = Transaction::declare(&controller, None)
        .await
        .expect("declare txn 2");
    txn_ok
        .post(&mut sender, "committed-1".to_string())
        .await
        .unwrap();
    txn_ok
        .post(&mut sender, "committed-2".to_string())
        .await
        .unwrap();
    assert!(timeout(Duration::from_millis(100), recv.recv::<String>())
        .await
        .is_err());
    txn_ok.commit().await.expect("commit txn 2");

    let d1: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    let d2: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d1.body(), "committed-1");
    assert_eq!(d2.body(), "committed-2");

    // 3. Transactional retirement (accept inside txn) + ROLLBACK -> message redelivered!
    let txn_ret_rb = Transaction::declare(&controller, None).await.unwrap();
    txn_ret_rb.accept(&mut recv, &d1).await.unwrap();
    txn_ret_rb.rollback().await.unwrap();

    let redelivered: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(redelivered.body(), "committed-1");

    // 4. Transactional retirement + COMMIT -> settled cleanly and gone.
    let txn_ret_ok = Transaction::declare(&controller, None).await.unwrap();
    txn_ret_ok.accept(&mut recv, &redelivered).await.unwrap();
    txn_ret_ok.accept(&mut recv, &d2).await.unwrap();
    txn_ret_ok.commit().await.unwrap();

    assert!(timeout(Duration::from_millis(120), recv.recv::<String>())
        .await
        .is_err());

    controller.close().await.unwrap();
    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_rcv_settle_mode_second_two_phase_settlement() {
    let broker = start_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::open("rsm2-client", url.as_str()).await.unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "rsm2-s", "rsm2-q").await.unwrap();
    let mut recv = Receiver::builder()
        .name("rsm2-r")
        .source("rsm2-q")
        .receiver_settle_mode(ReceiverSettleMode::Second)
        .attach(&mut sess)
        .await
        .unwrap();

    sender.send("two-phase-msg".to_string()).await.unwrap();
    let d: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.body(), "two-phase-msg");

    // In ReceiverSettleMode::Second, accept sends unsettled Disposition and waits for broker's settled confirmation.
    timeout(Duration::from_secs(2), recv.accept(&d))
        .await
        .expect("two-phase accept should not time out")
        .expect("two-phase accept ok");

    // Give broker router a brief moment to process the async Disposition before snapshotting.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let snap = broker.router.snapshot().await;
    let link = snap
        .links
        .iter()
        .find(|l| l.address == "rsm2-q" && l.role.starts_with("Broker->Client"))
        .expect("rsm2-q sender link");
    assert_eq!(link.unsettled_count, 0);

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_link_detach_and_resume_preserves_unsettled_tags() {
    let broker = start_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    // Seed one message into resume-q.
    let mut pub_c = Connection::open("res-pub", url.as_str()).await.unwrap();
    let mut pub_s = Session::begin(&mut pub_c).await.unwrap();
    let mut sender = Sender::attach(&mut pub_s, "res-s", "resume-q")
        .await
        .unwrap();
    sender.send("unsettled-item".to_string()).await.unwrap();

    // Use raw AMQP frames to verify Attach.unsettled reconciliation across Detach(closed=false) -> Attach.
    let mut stream = TcpStream::connect(broker.local_addr).await.unwrap();
    stream
        .write_all(&ProtocolHeader::Amqp10.to_bytes())
        .await
        .unwrap();
    let mut hdr = [0u8; 8];
    stream.read_exact(&mut hdr).await.unwrap();

    let send_f = |buf: &mut BytesMut, f: &Frame| {
        buf.clear();
        f.encode(buf, DEFAULT_MAX_FRAME_SIZE).unwrap();
    };
    let mut out = BytesMut::new();
    let mut in_buf = BytesMut::with_capacity(4096);

    async fn read_next(stream: &mut TcpStream, in_buf: &mut BytesMut) -> Frame {
        timeout(Duration::from_secs(2), async {
            loop {
                if let Some(f) = Frame::decode(in_buf, DEFAULT_MAX_FRAME_SIZE).unwrap() {
                    return f;
                }
                let n = stream.read_buf(in_buf).await.unwrap();
                assert!(n > 0);
            }
        })
        .await
        .unwrap()
    }

    send_f(
        &mut out,
        &Frame::amqp(
            0,
            Performative::Open(Box::new(Open {
                container_id: "resume-raw".into(),
                ..Default::default()
            })),
        ),
    );
    stream.write_all(&out).await.unwrap();
    let _ = read_next(&mut stream, &mut in_buf).await;

    send_f(
        &mut out,
        &Frame::amqp(
            0,
            Performative::Begin(Begin {
                next_outgoing_id: 0,
                incoming_window: 100,
                outgoing_window: 100,
                ..Default::default()
            }),
        ),
    );
    stream.write_all(&out).await.unwrap();
    let _ = read_next(&mut stream, &mut in_buf).await;

    let mut attach = Attach::new("resumable-link", 0, Role::Receiver);
    attach.source = Some(Source::with_address("resume-q"));
    send_f(
        &mut out,
        &Frame::amqp(0, Performative::Attach(Box::new(attach.clone()))),
    );
    stream.write_all(&out).await.unwrap();
    let _ = read_next(&mut stream, &mut in_buf).await;

    // Grant 1 credit and receive the unsettled transfer.
    send_f(
        &mut out,
        &Frame::amqp(
            0,
            Performative::Flow(Flow {
                next_incoming_id: Some(0),
                incoming_window: 100,
                next_outgoing_id: 0,
                outgoing_window: 100,
                handle: Some(0),
                delivery_count: Some(0),
                link_credit: Some(1),
                ..Default::default()
            }),
        ),
    );
    stream.write_all(&out).await.unwrap();
    let tf = read_next(&mut stream, &mut in_buf).await;
    let delivery_tag = match tf {
        Frame::Amqp {
            body: AmqpFrameBody::Performative { performative, .. },
            ..
        } => match *performative {
            Performative::Transfer(t) => t.delivery_tag.expect("delivery tag"),
            other => panic!("expected Transfer, got {other:?}"),
        },
        other => panic!("expected AMQP Transfer, got {other:?}"),
    };

    // Detach with closed = false WITHOUT settling.
    send_f(
        &mut out,
        &Frame::amqp(
            0,
            Performative::Detach(Detach {
                handle: 0,
                closed: Some(false),
                error: None,
            }),
        ),
    );
    stream.write_all(&out).await.unwrap();
    let _ = read_next(&mut stream, &mut in_buf).await;

    // Re-attach same link name -> broker reply Attach.unsettled must report our delivery_tag!
    send_f(
        &mut out,
        &Frame::amqp(0, Performative::Attach(Box::new(attach))),
    );
    stream.write_all(&out).await.unwrap();
    let reattach_reply = read_next(&mut stream, &mut in_buf).await;
    match reattach_reply {
        Frame::Amqp {
            body: AmqpFrameBody::Performative { performative, .. },
            ..
        } => match *performative {
            Performative::Attach(a) => {
                assert!(
                    a.unsettled.iter().any(|(tag, _)| tag == &delivery_tag),
                    "expected resumed Attach to include unsettled tag {delivery_tag:?}, got {:?}",
                    a.unsettled
                );
            }
            other => panic!("expected Attach, got {other:?}"),
        },
        other => panic!("expected AMQP Attach, got {other:?}"),
    }

    pub_c.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_fault_injection_drop_rate_and_disconnect_after() {
    // 1. inject_drop_rate = 1.0 -> every inbound delivery is Rejected.
    let drop_broker = start_broker(BrokerConfig {
        inject_drop_rate: 1.0,
        ..Default::default()
    })
    .await;
    let url1 = format!("amqp://{}", drop_broker.local_addr);
    let mut c1 = Connection::open("drop-c", url1.as_str()).await.unwrap();
    let mut s1 = Session::begin(&mut c1).await.unwrap();
    let mut snd1 = Sender::attach(&mut s1, "drop-s", "drop-q").await.unwrap();
    let outcome = timeout(Duration::from_secs(2), snd1.send("will-drop".to_string()))
        .await
        .expect("send under drop_rate=1.0 should not time out")
        .unwrap();
    assert!(
        outcome.accepted_or_else(|o| o).is_err(),
        "expected Rejected outcome under drop_rate=1.0"
    );
    c1.close().await.unwrap();
    drop_broker.shutdown().await;

    // 2. inject_disconnect_after = 2 -> 1st message succeeds, 2nd forcibly drops TCP connection.
    let disc_broker = start_broker(BrokerConfig {
        inject_disconnect_after: Some(2),
        ..Default::default()
    })
    .await;
    let url2 = format!("amqp://{}", disc_broker.local_addr);
    let mut c2 = Connection::open("disc-c", url2.as_str()).await.unwrap();
    let mut s2 = Session::begin(&mut c2).await.unwrap();
    let mut snd2 = Sender::attach(&mut s2, "disc-s", "disc-q").await.unwrap();
    timeout(Duration::from_secs(2), snd2.send("msg-1-ok".to_string()))
        .await
        .expect("1st message timed out")
        .expect("1st message should succeed");
    let res2 = timeout(
        Duration::from_secs(3),
        snd2.send("msg-2-disconnect".to_string()),
    )
    .await
    .expect("2nd message should fail promptly on disconnect");
    assert!(
        res2.is_err(),
        "2nd message should fail due to fault-injected disconnect"
    );
    disc_broker.shutdown().await;
}
