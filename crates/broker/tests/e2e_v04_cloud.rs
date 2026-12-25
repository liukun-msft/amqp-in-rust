use std::time::{Duration, Instant};

use amqp_broker::{BrokerConfig, BrokerServer, RunningBroker};
use chrono::Utc;
use fe2o3_amqp::types::messaging::{
    ApplicationProperties, Header, Message as FeMessage, MessageAnnotations, Priority, Properties,
    Source,
};
use fe2o3_amqp::types::primitives::{OrderedMap, SimpleValue, Symbol, Timestamp, Value as FeValue};
use fe2o3_amqp::{Connection, Delivery, Receiver, Sender, Session};
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message as WsMessage;

async fn start_broker(mut cfg: BrokerConfig) -> RunningBroker {
    cfg.listen = "127.0.0.1:0".parse().unwrap();
    BrokerServer::start(cfg)
        .await
        .expect("broker should bind ephemeral port")
}

#[tokio::test]
async fn e2e_amqp_over_websockets_roundtrip() {
    let broker = start_broker(BrokerConfig {
        ws_listen: Some("127.0.0.1:0".parse().unwrap()),
        ..Default::default()
    })
    .await;
    let ws_addr = broker.ws_local_addr.expect("ws listener bound");

    let mut req = format!("ws://{ws_addr}/$servicebus/websocket")
        .into_client_request()
        .unwrap();
    req.headers_mut()
        .insert("sec-websocket-protocol", HeaderValue::from_static("amqp"));

    let (ws_stream, resp) = tokio_tungstenite::connect_async(req)
        .await
        .expect("WS connect should succeed");
    assert_eq!(
        resp.headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok()),
        Some("amqp")
    );

    // Bridge client WebSocket to DuplexStream and hand directly to fe2o3-amqp!
    let (client_io, mut bridge_io) = tokio::io::duplex(64 * 1024);
    let (mut ws_sink, mut ws_rx) = ws_stream.split();
    tokio::spawn(async move {
        let mut buf = vec![0u8; 16 * 1024];
        loop {
            tokio::select! {
                item = ws_rx.next() => match item {
                    Some(Ok(WsMessage::Binary(b))) => {
                        if bridge_io.write_all(&b).await.is_err() { break; }
                    }
                    Some(Ok(WsMessage::Close(_))) | None => break,
                    _ => {}
                },
                res = bridge_io.read(&mut buf) => match res {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if ws_sink.send(WsMessage::Binary(buf[..n].to_vec().into())).await.is_err() {
                            break;
                        }
                    }
                }
            }
        }
    });

    let mut conn = Connection::builder()
        .container_id("ws-fe2o3-client")
        .open_with_stream(client_io)
        .await
        .expect("fe2o3-amqp over WebSockets open should succeed");
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "ws-s", "ws-q").await.unwrap();
    let mut recv = Receiver::attach(&mut sess, "ws-r", "ws-q").await.unwrap();

    sender
        .send("hello-websocket-amqp".to_string())
        .await
        .unwrap();
    let d: Delivery<String> = timeout(Duration::from_secs(3), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.body(), "hello-websocket-amqp");
    recv.accept(&d).await.unwrap();

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_cbs_put_token_and_management_query() {
    let broker = start_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::open("azure-sdk-sim", url.as_str())
        .await
        .unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();

    // Seed a queue so $management QUERY/READ can inspect it.
    let mut seed_s = Sender::attach(&mut sess, "seed-s", "invoices")
        .await
        .unwrap();
    seed_s.send("inv-1".to_string()).await.unwrap();

    // 1. $cbs put-token request/response using a dynamic reply-to link.
    let mut cbs_recv = Receiver::builder()
        .name("cbs-reply-r")
        .source(Source::builder().dynamic(true).build())
        .attach(&mut sess)
        .await
        .unwrap();
    let reply_addr = cbs_recv
        .source()
        .as_ref()
        .and_then(|s| s.address.clone())
        .expect("broker must assign dynamic address");

    let mut cbs_send = Sender::attach(&mut sess, "cbs-req-s", "$cbs")
        .await
        .unwrap();
    let cbs_msg = FeMessage::builder()
        .properties(
            Properties::builder()
                .message_id("cbs-req-1".to_string())
                .reply_to(reply_addr.clone())
                .build(),
        )
        .application_properties(
            ApplicationProperties::builder()
                .insert("operation", "put-token")
                .insert("type", "servicebus.windows.net:sastoken")
                .insert("name", "amqp://localhost/invoices")
                .build(),
        )
        .value("SharedAccessSignature sr=...".to_string())
        .build();
    cbs_send.send(cbs_msg).await.unwrap();

    let cbs_resp: Delivery<FeValue> = timeout(Duration::from_secs(2), cbs_recv.recv())
        .await
        .unwrap()
        .unwrap();
    let status = cbs_resp
        .message()
        .application_properties
        .as_ref()
        .and_then(|p| p.0.get("status-code"));
    assert_eq!(status, Some(&SimpleValue::Int(200)));
    cbs_recv.accept(&cbs_resp).await.unwrap();

    // 2. $management READ on "invoices" queue.
    let mut mgmt_send = Sender::attach(&mut sess, "mgmt-req-s", "$management")
        .await
        .unwrap();
    let mgmt_msg = FeMessage::builder()
        .properties(
            Properties::builder()
                .message_id("mgmt-1".to_string())
                .reply_to(reply_addr)
                .build(),
        )
        .application_properties(
            ApplicationProperties::builder()
                .insert("operation", "READ")
                .insert("name", "invoices")
                .build(),
        )
        .value(FeValue::Null)
        .build();
    mgmt_send.send(mgmt_msg).await.unwrap();

    let mgmt_resp: Delivery<OrderedMap<String, FeValue>> =
        timeout(Duration::from_secs(2), cbs_recv.recv())
            .await
            .unwrap()
            .unwrap();
    assert_eq!(
        mgmt_resp.body().get("name"),
        Some(&FeValue::String("invoices".to_string()))
    );
    assert_eq!(mgmt_resp.body().get("depth"), Some(&FeValue::Ulong(1)));
    cbs_recv.accept(&mgmt_resp).await.unwrap();

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_source_filter_selector_and_property_matching() {
    let broker = start_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::open("filter-client", url.as_str())
        .await
        .unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();

    // Subscriber 1 on topic://orders filters for env = 'prod' via selector expression.
    let mut f1 = OrderedMap::new();
    f1.insert(
        Symbol::from("selector"),
        FeValue::String("env = 'prod' AND tier != 'free'".to_string()),
    );
    let mut sub_prod = Receiver::builder()
        .name("sub-prod")
        .source(
            Source::builder()
                .address("topic://orders")
                .filter(f1)
                .build(),
        )
        .attach(&mut sess)
        .await
        .unwrap();

    // Subscriber 2 filters directly on region prefix "eu-*".
    let mut f2 = OrderedMap::new();
    f2.insert(Symbol::from("region"), FeValue::String("eu-*".to_string()));
    let mut sub_eu = Receiver::builder()
        .name("sub-eu")
        .source(
            Source::builder()
                .address("topic://orders")
                .filter(f2)
                .build(),
        )
        .attach(&mut sess)
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(40)).await;
    let mut pub_s = Sender::attach(&mut sess, "pub-orders", "topic://orders")
        .await
        .unwrap();

    let send_with_props = |body: &str, env: &str, tier: &str, region: &str| {
        FeMessage::builder()
            .application_properties(
                ApplicationProperties::builder()
                    .insert("env", env)
                    .insert("tier", tier)
                    .insert("region", region)
                    .build(),
            )
            .value(body.to_string())
            .build()
    };

    pub_s
        .send(send_with_props("dev-us", "dev", "pro", "us-east"))
        .await
        .unwrap();
    pub_s
        .send(send_with_props("prod-free", "prod", "free", "eu-west"))
        .await
        .unwrap();
    pub_s
        .send(send_with_props("prod-pro-eu", "prod", "pro", "eu-central"))
        .await
        .unwrap();

    // sub_prod must only see "prod-pro-eu".
    let p1: Delivery<String> = timeout(Duration::from_secs(2), sub_prod.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(p1.body(), "prod-pro-eu");
    sub_prod.accept(&p1).await.unwrap();
    assert!(
        timeout(Duration::from_millis(150), sub_prod.recv::<String>())
            .await
            .is_err()
    );

    // sub_eu must see "prod-free" and "prod-pro-eu" (both eu-*), never "dev-us".
    let e1: Delivery<String> = timeout(Duration::from_secs(2), sub_eu.recv())
        .await
        .unwrap()
        .unwrap();
    let e2: Delivery<String> = timeout(Duration::from_secs(2), sub_eu.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(e1.body(), "prod-free");
    assert_eq!(e2.body(), "prod-pro-eu");
    sub_eu.accept(&e1).await.unwrap();
    sub_eu.accept(&e2).await.unwrap();

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_priority_queue_ordering() {
    let broker = start_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::open("prio-client", url.as_str()).await.unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "prio-s", "prio-q").await.unwrap();

    let make_prio = |body: &str, prio: u8| {
        FeMessage::builder()
            .header(Header {
                priority: Priority(prio),
                ..Default::default()
            })
            .value(body.to_string())
            .build()
    };

    // Enqueue mixed priorities BEFORE consumer attaches.
    sender.send(make_prio("low-1", 1)).await.unwrap();
    sender.send(make_prio("urgent-a", 9)).await.unwrap();
    sender.send(make_prio("normal-4", 4)).await.unwrap();
    sender.send(make_prio("urgent-b", 9)).await.unwrap();

    let mut recv = Receiver::attach(&mut sess, "prio-r", "prio-q")
        .await
        .unwrap();
    let mut order = Vec::new();
    for _ in 0..4 {
        let d: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
            .await
            .unwrap()
            .unwrap();
        order.push(d.body().clone());
        recv.accept(&d).await.unwrap();
    }
    assert_eq!(order, vec!["urgent-a", "urgent-b", "normal-4", "low-1"]);

    conn.close().await.unwrap();
    broker.shutdown().await;
}

#[tokio::test]
async fn e2e_scheduled_delayed_delivery() {
    let broker = start_broker(BrokerConfig::default()).await;
    let url = format!("amqp://{}", broker.local_addr);

    let mut conn = Connection::open("sched-client", url.as_str())
        .await
        .unwrap();
    let mut sess = Session::begin(&mut conn).await.unwrap();
    let mut sender = Sender::attach(&mut sess, "sched-s", "sched-q")
        .await
        .unwrap();
    let mut recv = Receiver::attach(&mut sess, "sched-r", "sched-q")
        .await
        .unwrap();

    let start = Instant::now();
    // 1. Schedule via Azure Service Bus annotation (250ms in the future).
    let target_ts = Utc::now().timestamp_millis() + 250;
    let scheduled = FeMessage::builder()
        .message_annotations(
            MessageAnnotations::builder()
                .insert("x-opt-scheduled-enqueue-time", Timestamp::from(target_ts))
                .build(),
        )
        .value("future-job".to_string())
        .build();
    sender.send(scheduled).await.unwrap();

    // 2. Immediate message should overtake the delayed one right away.
    sender.send("now-job".to_string()).await.unwrap();

    let d1: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d1.body(), "now-job");
    recv.accept(&d1).await.unwrap();

    // 3. Delayed message arrives after ~250ms.
    let d2: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d2.body(), "future-job");
    assert!(
        start.elapsed() >= Duration::from_millis(200),
        "scheduled message delivered too early: {:?}",
        start.elapsed()
    );
    recv.accept(&d2).await.unwrap();

    // 4. Also verify relative `x-delay` application property (180ms).
    let t2 = Instant::now();
    let delayed = FeMessage::builder()
        .application_properties(
            ApplicationProperties::builder()
                .insert("x-delay", 180i32)
                .build(),
        )
        .value("x-delay-job".to_string())
        .build();
    sender.send(delayed).await.unwrap();
    let d3: Delivery<String> = timeout(Duration::from_secs(2), recv.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d3.body(), "x-delay-job");
    assert!(t2.elapsed() >= Duration::from_millis(140));
    recv.accept(&d3).await.unwrap();

    conn.close().await.unwrap();
    broker.shutdown().await;
}
