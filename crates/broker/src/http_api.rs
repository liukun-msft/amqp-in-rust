use std::net::SocketAddr;

use amqp_codec::{Message, MessageProperties};
use anyhow::Result;
use serde::Deserialize;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tracing::{info, warn};

use crate::router::{RouterCommand, RouterHandle};

const MAX_HTTP_REQ_BYTES: usize = 1024 * 1024;

#[derive(Debug, Deserialize)]
struct PublishRequest {
    body: String,
    #[serde(default)]
    subject: Option<String>,
    #[serde(default)]
    topic: bool,
}

/// Start the lightweight HTTP/JSON management API listener (`--http-listen`).
pub async fn bind_http_api(
    addr: SocketAddr,
    router: RouterHandle,
    mut shutdown: broadcast::Receiver<()>,
) -> Result<(SocketAddr, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;

    let handle = tokio::spawn(async move {
        info!(%local_addr, "HTTP management API listening");
        loop {
            tokio::select! {
                _ = shutdown.recv() => {
                    info!("HTTP management API shutting down");
                    break;
                }
                res = listener.accept() => {
                    match res {
                        Ok((stream, _peer)) => {
                            let rtr = router.clone();
                            tokio::spawn(async move {
                                if let Err(e) = handle_http_conn(stream, rtr).await {
                                    warn!(error = %e, "HTTP management request error");
                                }
                            });
                        }
                        Err(e) => {
                            warn!(error = %e, "HTTP management accept error");
                        }
                    }
                }
            }
        }
    });

    Ok((local_addr, handle))
}

async fn handle_http_conn(mut stream: TcpStream, router: RouterHandle) -> Result<()> {
    let mut buf = Vec::with_capacity(4096);
    let mut tmp = [0u8; 4096];

    // Read until end of HTTP headers (\r\n\r\n).
    let header_end = loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.len() > MAX_HTTP_REQ_BYTES {
            write_json_response(
                &mut stream,
                413,
                "Payload Too Large",
                &json!({"error": "request too large"}),
            )
            .await?;
            return Ok(());
        }
        if let Some(pos) = find_header_end(&buf) {
            break pos;
        }
    };

    let header_str = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_str.lines();
    let Some(req_line) = lines.next() else {
        return Ok(());
    };
    let mut parts = req_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_string();
    let raw_target = parts.next().unwrap_or("/");
    let path = raw_target.split('?').next().unwrap_or("/").to_string();

    let mut content_length = 0usize;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse::<usize>().unwrap_or(0);
            }
        }
    }
    drop(header_str);

    if content_length > MAX_HTTP_REQ_BYTES {
        write_json_response(
            &mut stream,
            413,
            "Payload Too Large",
            &json!({"error": "body too large"}),
        )
        .await?;
        return Ok(());
    }

    let body_start = header_end + 4;
    while buf.len().saturating_sub(body_start) < content_length {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    let body_end = (body_start + content_length).min(buf.len());
    let body = &buf[body_start..body_end];

    let (status, reason, payload) = route_request(&method, &path, body, &router).await;
    write_json_response(&mut stream, status, reason, &payload).await?;
    Ok(())
}

async fn route_request(
    method: &str,
    path: &str,
    body: &[u8],
    router: &RouterHandle,
) -> (u16, &'static str, serde_json::Value) {
    match (method, path) {
        ("GET", "/health") => (
            200,
            "OK",
            json!({
                "status": "ok",
                "product": "amqp-in-rust",
                "version": env!("CARGO_PKG_VERSION"),
            }),
        ),
        ("GET", "/api/snapshot") => {
            let snap = router.snapshot().await;
            (200, "OK", serde_json::to_value(&snap).unwrap_or_default())
        }
        ("GET", "/api/entities") => {
            let snap = router.snapshot().await;
            (
                200,
                "OK",
                serde_json::to_value(&snap.entities).unwrap_or_default(),
            )
        }
        _ if path.starts_with("/api/entities/") => {
            let rest = &path["/api/entities/".len()..];
            if method == "POST" && rest.ends_with("/publish") {
                let raw_addr = &rest[..rest.len() - "/publish".len()];
                let address = percent_decode(raw_addr);
                if address.is_empty() {
                    return (400, "Bad Request", json!({"error": "empty entity address"}));
                }
                let (text, subject, is_topic) = match serde_json::from_slice::<PublishRequest>(body)
                {
                    Ok(p) => (p.body, p.subject, p.topic),
                    Err(_) => (
                        String::from_utf8_lossy(body).to_string(),
                        None,
                        address.starts_with("topic://"),
                    ),
                };
                let mut msg = Message::from_text(text);
                if let Some(subj) = subject {
                    msg.properties = Some(MessageProperties {
                        subject: Some(subj),
                        ..Default::default()
                    });
                }
                match msg.to_bytes() {
                    Ok(encoded) => {
                        let caps = if is_topic {
                            vec!["topic".to_string()]
                        } else {
                            vec!["queue".to_string()]
                        };
                        router
                            .send(RouterCommand::Publish {
                                conn_id: 0,
                                address: address.clone(),
                                capabilities: caps,
                                payload: encoded,
                                settled: true,
                            })
                            .await;
                        (200, "OK", json!({"published": true, "address": address}))
                    }
                    Err(e) => (
                        500,
                        "Internal Server Error",
                        json!({"error": e.to_string()}),
                    ),
                }
            } else if method == "POST" && rest.ends_with("/purge") {
                let raw_addr = &rest[..rest.len() - "/purge".len()];
                let address = percent_decode(raw_addr);
                let purged = router.purge_entity(address.clone()).await;
                (200, "OK", json!({"address": address, "purged": purged}))
            } else if method == "DELETE" && !rest.is_empty() {
                let address = percent_decode(rest);
                let deleted = router.delete_entity(address.clone()).await;
                if deleted {
                    (200, "OK", json!({"address": address, "deleted": true}))
                } else {
                    (
                        404,
                        "Not Found",
                        json!({"error": "entity not found", "address": address}),
                    )
                }
            } else {
                (404, "Not Found", json!({"error": "unknown endpoint"}))
            }
        }
        _ => (404, "Not Found", json!({"error": "not found"})),
    }
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(v) = u8::from_str_radix(hex, 16) {
                    out.push(v);
                    i += 3;
                    continue;
                }
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).to_string()
}

async fn write_json_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    body: &serde_json::Value,
) -> Result<()> {
    let json_bytes = serde_json::to_vec(body)?;
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        json_bytes.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(&json_bytes).await?;
    stream.flush().await?;
    Ok(())
}
