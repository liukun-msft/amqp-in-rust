use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use amqp_broker::{BrokerConfig, BrokerServer, RecordedMessage, RunningBroker};
use fe2o3_amqp::{Connection, Receiver, Sender, Session};
use tokio::sync::Mutex;
use tokio::time::timeout;

async fn start_broker(mut cfg: BrokerConfig) -> RunningBroker {
    cfg.listen = "127.0.0.1:0".parse().unwrap();
    BrokerServer::start(cfg)
        .await
        .expect("broker should bind ephemeral port")
}

#[tokio::test]
async fn stress_concurrent_producers_and_competing_consumers_zero_loss() {
    let broker = start_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    const PRODUCERS: usize = 6;
    const MSGS_PER_PRODUCER: usize = 60;
    const TOTAL: usize = PRODUCERS * MSGS_PER_PRODUCER;
    const CONSUMERS: usize = 4;

    let received = Arc::new(Mutex::new(HashSet::<String>::with_capacity(TOTAL)));
    let mut consumer_handles = Vec::new();
    for c_idx in 0..CONSUMERS {
        let url_c = url.clone();
        let recv_set = received.clone();
        consumer_handles.push(tokio::spawn(async move {
            let mut conn = Connection::open(format!("stress-c-{c_idx}"), url_c.as_str())
                .await
                .unwrap();
            let mut sess = Session::begin(&mut conn).await.unwrap();
            let mut r = Receiver::attach(&mut sess, format!("sr-{c_idx}"), "stress-q")
                .await
                .unwrap();
            loop {
                if recv_set.lock().await.len() >= TOTAL {
                    break;
                }
                match timeout(Duration::from_millis(250), r.recv::<String>()).await {
                    Ok(Ok(d)) => {
                        let body = d.body().clone();
                        r.accept(&d).await.unwrap();
                        let mut guard = recv_set.lock().await;
                        guard.insert(body);
                        if guard.len() >= TOTAL {
                            break;
                        }
                    }
                    Ok(Err(_)) => break,
                    Err(_) => {
                        if recv_set.lock().await.len() >= TOTAL {
                            break;
                        }
                    }
                }
            }
            let _ = r.close().await;
            let _ = sess.end().await;
            let _ = conn.close().await;
        }));
    }

    tokio::time::sleep(Duration::from_millis(60)).await;

    let mut producer_handles = Vec::new();
    for p_idx in 0..PRODUCERS {
        let url_p = url.clone();
        producer_handles.push(tokio::spawn(async move {
            let mut conn = Connection::open(format!("stress-p-{p_idx}"), url_p.as_str())
                .await
                .unwrap();
            let mut sess = Session::begin(&mut conn).await.unwrap();
            let mut s = Sender::attach(&mut sess, format!("sp-{p_idx}"), "stress-q")
                .await
                .unwrap();
            for m in 0..MSGS_PER_PRODUCER {
                let outcome = s.send(format!("p{p_idx}-m{m}")).await.unwrap();
                outcome.accepted_or_else(|o| o).unwrap();
            }
            s.close().await.unwrap();
            sess.end().await.unwrap();
            conn.close().await.unwrap();
        }));
    }

    for ph in producer_handles {
        ph.await.unwrap();
    }
    for ch in consumer_handles {
        timeout(Duration::from_secs(10), ch)
            .await
            .expect("consumer should finish promptly")
            .unwrap();
    }

    let final_count = received.lock().await.len();
    assert_eq!(
        final_count, TOTAL,
        "every single message must be delivered exactly once"
    );

    // Wait briefly and verify zero leaked connections/links in broker snapshot.
    tokio::time::sleep(Duration::from_millis(80)).await;
    let snap = broker.router.snapshot().await;
    assert_eq!(snap.connections.len(), 0);
    assert_eq!(snap.links.len(), 0);
    let q = snap
        .entities
        .iter()
        .find(|e| e.address == "stress-q")
        .unwrap();
    assert_eq!(q.depth, 0);
    assert_eq!(q.enqueued, TOTAL as u64);

    broker.shutdown().await;
}

#[test]
fn v1_record_schema_backwards_compatible_with_missing_version() {
    let legacy_json = r#"{"ts_ms":1700000000000,"offset_ms":10,"address":"orders","entity_kind":"queue","settled":false,"payload_b64":"AA=="}"#;
    let rec: RecordedMessage = serde_json::from_str(legacy_json).expect("legacy JSONL parses");
    assert_eq!(rec.schema_version, 1);
    assert_eq!(rec.address, "orders");
}
