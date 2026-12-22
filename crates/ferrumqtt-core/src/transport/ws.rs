use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::BytesMut;
use futures_util::{Sink, Stream};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{accept_hdr_async, WebSocketStream};
use tracing::{debug, info};

use crate::broker::BrokerState;

/// Adapts a `WebSocketStream<TcpStream>` carrying binary MQTT frames into `AsyncRead + AsyncWrite`.
pub struct WsByteStream {
    inner: WebSocketStream<TcpStream>,
    read_buf: BytesMut,
    pending_pong: Option<Vec<u8>>,
    eof: bool,
}

impl WsByteStream {
    pub fn new(inner: WebSocketStream<TcpStream>) -> Self {
        Self {
            inner,
            read_buf: BytesMut::new(),
            pending_pong: None,
            eof: false,
        }
    }
}

impl AsyncRead for WsByteStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.read_buf.is_empty() {
            let to_copy = self.read_buf.len().min(buf.remaining());
            let chunk = self.read_buf.split_to(to_copy);
            buf.put_slice(&chunk);
            return Poll::Ready(Ok(()));
        }
        if self.eof {
            return Poll::Ready(Ok(()));
        }

        loop {
            match Pin::new(&mut self.inner).poll_next(cx) {
                Poll::Ready(Some(Ok(Message::Binary(data)))) => {
                    if data.is_empty() {
                        continue;
                    }
                    let to_copy = data.len().min(buf.remaining());
                    buf.put_slice(&data[..to_copy]);
                    if to_copy < data.len() {
                        self.read_buf.extend_from_slice(&data[to_copy..]);
                    }
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Ok(Message::Ping(payload)))) => {
                    self.pending_pong = Some(payload);
                    if Pin::new(&mut self.inner).poll_ready(cx).is_ready() {
                        if let Some(p) = self.pending_pong.take() {
                            let _ = Pin::new(&mut self.inner).start_send(Message::Pong(p));
                            let _ = Pin::new(&mut self.inner).poll_flush(cx);
                        }
                    }
                }
                Poll::Ready(Some(Ok(Message::Pong(_)))) => continue,
                Poll::Ready(Some(Ok(Message::Close(_)))) | Poll::Ready(None) => {
                    self.eof = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Some(Ok(Message::Text(text)))) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("unexpected WebSocket text frame ({} bytes)", text.len()),
                    )));
                }
                Poll::Ready(Some(Ok(Message::Frame(_)))) => continue,
                Poll::Ready(Some(Err(e))) => {
                    return Poll::Ready(Err(io::Error::other(e)));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

impl AsyncWrite for WsByteStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if let Some(pong) = self.pending_pong.clone() {
            match Pin::new(&mut self.inner).poll_ready(cx) {
                Poll::Ready(Ok(())) => {
                    let _ = Pin::new(&mut self.inner).start_send(Message::Pong(pong));
                    self.pending_pong = None;
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(io::Error::other(e))),
                Poll::Pending => return Poll::Pending,
            }
        }

        match Pin::new(&mut self.inner).poll_ready(cx) {
            Poll::Ready(Ok(())) => {
                match Pin::new(&mut self.inner).start_send(Message::Binary(buf.to_vec())) {
                    Ok(()) => Poll::Ready(Ok(buf.len())),
                    Err(e) => Poll::Ready(Err(io::Error::other(e))),
                }
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(io::Error::other(e))),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some(pong) = self.pending_pong.clone() {
            match Pin::new(&mut self.inner).poll_ready(cx) {
                Poll::Ready(Ok(())) => {
                    let _ = Pin::new(&mut self.inner).start_send(Message::Pong(pong));
                    self.pending_pong = None;
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(io::Error::other(e))),
                Poll::Pending => return Poll::Pending,
            }
        }
        Pin::new(&mut self.inner)
            .poll_flush(cx)
            .map_err(io::Error::other)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner)
            .poll_close(cx)
            .map_err(io::Error::other)
    }
}

/// Runs the MQTT over WebSocket listener accept loop with `Sec-WebSocket-Protocol: mqtt`.
pub async fn serve_ws(
    listener: TcpListener,
    expected_path: String,
    broker: Arc<BrokerState>,
    mut shutdown: watch::Receiver<bool>,
) {
    let local_addr = listener.local_addr().ok();
    info!(addr = ?local_addr, path = %expected_path, "WebSocket MQTT listener started");

    loop {
        tokio::select! {
            res = listener.accept() => {
                match res {
                    Ok((tcp_stream, peer_addr)) => {
                        let _ = tcp_stream.set_nodelay(true);
                        let path = expected_path.clone();
                        let state = Arc::clone(&broker);
                        tokio::spawn(async move {
                            let callback = |req: &Request, mut resp: Response| -> Result<Response, ErrorResponse> {
                                if req.uri().path() != path {
                                    let mut err = ErrorResponse::new(Some(format!("Not Found: {}", req.uri().path())));
                                    *err.status_mut() = StatusCode::NOT_FOUND;
                                    return Err(err);
                                }
                                if let Some(proto_hdr) = req.headers().get("sec-websocket-protocol") {
                                    if let Ok(s) = proto_hdr.to_str() {
                                        let offers_mqtt = s
                                            .split(',')
                                            .map(|p| p.trim())
                                            .any(|p| p.eq_ignore_ascii_case("mqtt"));
                                        if offers_mqtt {
                                            resp.headers_mut().insert(
                                                "sec-websocket-protocol",
                                                HeaderValue::from_static("mqtt"),
                                            );
                                        }
                                    }
                                }
                                Ok(resp)
                            };

                            match accept_hdr_async(tcp_stream, callback).await {
                                Ok(ws_stream) => {
                                    let adapter = WsByteStream::new(ws_stream);
                                    state
                                        .handle_connection(adapter, peer_addr, None, "ws")
                                        .await;
                                }
                                Err(e) => {
                                    debug!(%peer_addr, error = %e, "WebSocket handshake failed");
                                }
                            }
                        });
                    }
                    Err(e) => {
                        debug!(error = %e, "WebSocket accept error");
                    }
                }
            }
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    info!(addr = ?local_addr, "WebSocket MQTT listener stopping");
                    break;
                }
            }
        }
    }
}
