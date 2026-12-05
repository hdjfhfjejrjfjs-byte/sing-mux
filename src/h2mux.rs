//! Pure-Rust Tokio async HTTP/2 stream multiplexer (`h2mux.go` parity).

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Context, Poll};

use async_trait::async_trait;
use bytes::Bytes;
use h2::{RecvStream, SendStream};
use http::{Method, Request, Response, StatusCode};
use parking_lot::Mutex;
use sing::buf::preferred_stream_buffer_size;
use sing::{AsyncStream, BoxStream, Socksaddr};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::mpsc;

use crate::session::MuxSession;

type ResponseFut = h2::client::ResponseFuture;

enum H2RecvState {
    PendingResponse(ResponseFut),
    Ready(RecvStream),
    Eof,
}

pub struct H2Stream {
    recv_state: H2RecvState,
    read_chunk: Bytes,
    send: SendStream<Bytes>,
    send_closed: bool,
    local_addr: Socksaddr,
    remote_addr: Socksaddr,
    active_count: Arc<AtomicUsize>,
    decremented: bool,
}

impl Drop for H2Stream {
    fn drop(&mut self) {
        if !self.decremented {
            self.decremented = true;
            self.active_count.fetch_sub(1, Ordering::Relaxed);
        }
        if !self.send_closed {
            self.send_closed = true;
            let _ = self.send.send_data(Bytes::new(), true);
        }
    }
}

impl AsyncRead for H2Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = &mut *self;
        loop {
            if !this.read_chunk.is_empty() {
                let n = buf.remaining().min(this.read_chunk.len());
                buf.put_slice(&this.read_chunk.split_to(n));
                return Poll::Ready(Ok(()));
            }
            match &mut this.recv_state {
                H2RecvState::PendingResponse(fut) => match Pin::new(fut).poll(cx) {
                    Poll::Ready(Ok(resp)) => {
                        if resp.status() != StatusCode::OK {
                            return Poll::Ready(Err(io::Error::other(format!(
                                "h2mux unexpected status: {}",
                                resp.status()
                            ))));
                        }
                        this.recv_state = H2RecvState::Ready(resp.into_body());
                    }
                    Poll::Ready(Err(e)) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::ConnectionReset,
                            format!("h2mux response error: {e}"),
                        )));
                    }
                    Poll::Pending => return Poll::Pending,
                },
                H2RecvState::Ready(body) => match body.poll_data(cx) {
                    Poll::Ready(Some(Ok(chunk))) => {
                        let _ = body.flow_control().release_capacity(chunk.len());
                        if chunk.is_empty() {
                            continue;
                        }
                        this.read_chunk = chunk;
                    }
                    Poll::Ready(Some(Err(e))) => {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::ConnectionReset,
                            format!("h2mux data error: {e}"),
                        )));
                    }
                    Poll::Ready(None) => {
                        this.recv_state = H2RecvState::Eof;
                        return Poll::Ready(Ok(()));
                    }
                    Poll::Pending => return Poll::Pending,
                },
                H2RecvState::Eof => return Poll::Ready(Ok(())),
            }
        }
    }
}

impl AsyncWrite for H2Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let this = &mut *self;
        if this.send_closed {
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "h2mux stream write closed",
            )));
        }
        this.send.reserve_capacity(data.len());
        match this.send.poll_capacity(cx) {
            Poll::Ready(Some(Ok(cap))) => {
                let n = data.len().min(cap).max(1).min(data.len());
                this.send
                    .send_data(Bytes::copy_from_slice(&data[..n]), false)
                    .map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e.to_string()))?;
                Poll::Ready(Ok(n))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                e.to_string(),
            ))),
            Poll::Ready(None) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "h2mux send stream closed",
            ))),
            Poll::Pending => Poll::Pending,
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !self.send_closed {
            self.send_closed = true;
            let _ = self.send.send_data(Bytes::new(), true);
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncStream for H2Stream {
    fn local_addr(&self) -> io::Result<Socksaddr> {
        Ok(self.local_addr.clone())
    }

    fn remote_addr(&self) -> io::Result<Socksaddr> {
        Ok(self.remote_addr.clone())
    }
}

pub struct H2ClientSession {
    sender: Mutex<h2::client::SendRequest<Bytes>>,
    local_addr: Socksaddr,
    remote_addr: Socksaddr,
    active_count: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
}

impl H2ClientSession {
    pub async fn connect(conn: BoxStream) -> io::Result<Self> {
        let local_addr = conn.local_addr().unwrap_or_default();
        let remote_addr = conn.remote_addr().unwrap_or_default();
        let frame_sz = preferred_stream_buffer_size().clamp(16384, 1 << 20) as u32;
        let (sender, connection) = h2::client::Builder::new()
            .initial_window_size(1 << 20)
            .initial_connection_window_size(4 << 20)
            .max_frame_size(frame_sz)
            .handshake(conn)
            .await
            .map_err(|e| io::Error::other(format!("h2mux client handshake: {e}")))?;

        let closed = Arc::new(AtomicBool::new(false));
        let closed_bg = closed.clone();
        tokio::spawn(async move {
            let _ = connection.await;
            closed_bg.store(true, Ordering::Release);
        });

        Ok(Self {
            sender: Mutex::new(sender),
            local_addr,
            remote_addr,
            active_count: Arc::new(AtomicUsize::new(0)),
            closed,
        })
    }
}

#[async_trait]
impl MuxSession for H2ClientSession {
    async fn open_stream(&self) -> io::Result<BoxStream> {
        if self.closed.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "h2mux client closed",
            ));
        }
        let cloned = { self.sender.lock().clone() };
        let mut ready_sender = cloned
            .ready()
            .await
            .map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e.to_string()))?;
        if self.closed.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "h2mux client closed",
            ));
        }

        let req = Request::builder()
            .method(Method::CONNECT)
            .uri("https://localhost")
            .body(())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;

        let (resp_fut, send_stream) = ready_sender
            .send_request(req, false)
            .map_err(|e| io::Error::new(io::ErrorKind::BrokenPipe, e.to_string()))?;

        self.active_count.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(H2Stream {
            recv_state: H2RecvState::PendingResponse(resp_fut),
            read_chunk: Bytes::new(),
            send: send_stream,
            send_closed: false,
            local_addr: self.local_addr.clone(),
            remote_addr: self.remote_addr.clone(),
            active_count: self.active_count.clone(),
            decremented: false,
        }))
    }

    async fn accept_stream(&self) -> io::Result<BoxStream> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "h2mux client does not accept inbound streams",
        ))
    }

    fn num_streams(&self) -> usize {
        self.active_count.load(Ordering::Relaxed)
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn can_take_new_request(&self) -> bool {
        !self.is_closed()
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}

pub struct H2ServerSession {
    accept_rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<BoxStream>>,
    active_count: Arc<AtomicUsize>,
    closed: Arc<AtomicBool>,
}

impl H2ServerSession {
    pub fn serve(conn: BoxStream) -> Self {
        let local_addr = conn.local_addr().unwrap_or_default();
        let remote_addr = conn.remote_addr().unwrap_or_default();
        let (accept_tx, accept_rx) = mpsc::unbounded_channel::<BoxStream>();
        let active_count = Arc::new(AtomicUsize::new(0));
        let closed = Arc::new(AtomicBool::new(false));

        let active_bg = active_count.clone();
        let closed_bg = closed.clone();
        tokio::spawn(async move {
            let frame_sz = preferred_stream_buffer_size().clamp(16384, 1 << 20) as u32;
            let Ok(mut h2_conn) = h2::server::Builder::new()
                .initial_window_size(1 << 20)
                .initial_connection_window_size(16 << 20)
                .max_concurrent_streams(1024)
                .max_frame_size(frame_sz)
                .handshake(conn)
                .await
            else {
                closed_bg.store(true, Ordering::Release);
                return;
            };

            while let Some(Ok((req, mut respond))) = h2_conn.accept().await {
                if closed_bg.load(Ordering::Acquire) {
                    break;
                }
                let resp = Response::builder()
                    .status(StatusCode::OK)
                    .body(())
                    .unwrap();
                let Ok(send_stream) = respond.send_response(resp, false) else {
                    continue;
                };
                active_bg.fetch_add(1, Ordering::Relaxed);
                let stream: BoxStream = Box::new(H2Stream {
                    recv_state: H2RecvState::Ready(req.into_body()),
                    read_chunk: Bytes::new(),
                    send: send_stream,
                    send_closed: false,
                    local_addr: local_addr.clone(),
                    remote_addr: remote_addr.clone(),
                    active_count: active_bg.clone(),
                    decremented: false,
                });
                if accept_tx.send(stream).is_err() {
                    break;
                }
            }
            closed_bg.store(true, Ordering::Release);
        });

        Self {
            accept_rx: tokio::sync::Mutex::new(accept_rx),
            active_count,
            closed,
        }
    }
}

#[async_trait]
impl MuxSession for H2ServerSession {
    async fn open_stream(&self) -> io::Result<BoxStream> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "h2mux server does not open outbound streams",
        ))
    }

    async fn accept_stream(&self) -> io::Result<BoxStream> {
        let mut rx = self.accept_rx.lock().await;
        rx.recv().await.ok_or_else(|| {
            io::Error::new(io::ErrorKind::UnexpectedEof, "h2mux server session closed")
        })
    }

    fn num_streams(&self) -> usize {
        self.active_count.load(Ordering::Relaxed)
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn can_take_new_request(&self) -> bool {
        false
    }

    fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }
}
