use anyhow::Result;
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, DuplexStream};
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::Message as WsMessage;

/// Accept an AMQP-over-WebSockets connection (OASIS AMQP WebSockets binding),
/// negotiating the `amqp` subprotocol when requested, and bridge binary WebSocket
/// frames to a standard `DuplexStream` consumable by `run_connection`.
pub async fn accept_amqp_websocket<S>(stream: S) -> Result<DuplexStream>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let ws = tokio_tungstenite::accept_hdr_async(
        stream,
        |req: &Request, mut resp: Response| -> std::result::Result<Response, ErrorResponse> {
            if let Some(proto_hdr) = req.headers().get("sec-websocket-protocol") {
                if let Ok(s) = proto_hdr.to_str() {
                    let wants_amqp = s
                        .split(',')
                        .map(str::trim)
                        .any(|p| p.eq_ignore_ascii_case("amqp"));
                    if wants_amqp {
                        resp.headers_mut()
                            .insert("sec-websocket-protocol", HeaderValue::from_static("amqp"));
                    }
                }
            }
            Ok(resp)
        },
    )
    .await?;

    let (broker_side, mut bridge_side) = tokio::io::duplex(256 * 1024);
    let (mut ws_sink, mut ws_stream) = ws.split();

    tokio::spawn(async move {
        let mut out_buf = vec![0u8; 32 * 1024];
        loop {
            tokio::select! {
                ws_item = ws_stream.next() => {
                    match ws_item {
                        Some(Ok(WsMessage::Binary(data))) => {
                            if bridge_side.write_all(&data).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(WsMessage::Ping(p))) => {
                            if ws_sink.send(WsMessage::Pong(p)).await.is_err() {
                                break;
                            }
                        }
                        Some(Ok(WsMessage::Pong(_))) => {}
                        Some(Ok(WsMessage::Close(_))) | None => break,
                        Some(Ok(_)) => {}
                        Some(Err(_)) => break,
                    }
                }
                read_res = bridge_side.read(&mut out_buf) => {
                    match read_res {
                        Ok(0) | Err(_) => {
                            let _ = ws_sink.send(WsMessage::Close(None)).await;
                            break;
                        }
                        Ok(n) => {
                            let frame = WsMessage::Binary(out_buf[..n].to_vec().into());
                            if ws_sink.send(frame).await.is_err() {
                                break;
                            }
                        }
                    }
                }
            }
        }
        let _ = bridge_side.shutdown().await;
    });

    Ok(broker_side)
}
