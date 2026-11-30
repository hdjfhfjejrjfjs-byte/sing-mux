use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use async_trait::async_trait;
use sing::metadata::{MAX_SOCKSADDR_LENGTH, SOCKSADDR_SERIALIZER};
use sing::{AsyncPacketConn, AsyncStream, BoxStream, PacketBuf, Socksaddr};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadHalf, ReadBuf, WriteHalf};
use tokio::sync::Mutex;

use crate::protocol::{STATUS_ERROR, STATUS_SUCCESS, StreamRequest, StreamResponse};

type DropHook = Box<dyn FnOnce() + Send + Sync>;

enum RespReadState {
    NeedStatus,
    ReadingVarint {
        var_bytes: Vec<u8>,
    },
    ReadingMsg {
        msg_buf: Vec<u8>,
        filled: usize,
    },
    Ready,
}

/// Client-side multiplexed stream (`clientConn` parity):
/// coalesces `StreamRequest` onto the first write (`need_handshake_for_write() == true` initially)
/// and lazily parses `StreamResponse` on the first read.
pub struct MuxClientStream {
    inner: BoxStream,
    destination: Socksaddr,
    request_pending: bool,
    tx_buf: Vec<u8>,
    tx_pos: usize,
    rx_state: RespReadState,
    on_drop: Option<DropHook>,
}

impl MuxClientStream {
    pub fn new(inner: BoxStream, destination: Socksaddr, on_drop: Option<DropHook>) -> Self {
        Self {
            inner,
            destination,
            request_pending: true,
            tx_buf: Vec::new(),
            tx_pos: 0,
            rx_state: RespReadState::NeedStatus,
            on_drop,
        }
    }
}

impl Drop for MuxClientStream {
    fn drop(&mut self) {
        if let Some(cb) = self.on_drop.take() {
            cb();
        }
    }
}

impl AsyncRead for MuxClientStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = &mut *self;
        loop {
            match &mut this.rx_state {
                RespReadState::NeedStatus => {
                    let mut b = [0u8; 1];
                    let mut rb = ReadBuf::new(&mut b);
                    match Pin::new(&mut this.inner).poll_read(cx, &mut rb) {
                        Poll::Ready(Ok(())) => {
                            if rb.filled().is_empty() {
                                return Poll::Ready(Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "mux stream closed before response",
                                )));
                            }
                            if b[0] == STATUS_ERROR {
                                this.rx_state = RespReadState::ReadingVarint {
                                    var_bytes: Vec::with_capacity(10),
                                };
                            } else {
                                this.rx_state = RespReadState::Ready;
                            }
                        }
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                RespReadState::ReadingVarint { var_bytes } => {
                    let mut b = [0u8; 1];
                    let mut rb = ReadBuf::new(&mut b);
                    match Pin::new(&mut this.inner).poll_read(cx, &mut rb) {
                        Poll::Ready(Ok(())) => {
                            if rb.filled().is_empty() {
                                return Poll::Ready(Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "mux stream EOF reading error length",
                                )));
                            }
                            var_bytes.push(b[0]);
                            if b[0] < 0x80 {
                                let len = sing::varbin::read_uvarint(&mut var_bytes.as_slice())?
                                    as usize;
                                if len > (1 << 20) {
                                    return Poll::Ready(Err(io::Error::new(
                                        io::ErrorKind::InvalidData,
                                        "mux error string too large",
                                    )));
                                }
                                if len == 0 {
                                    return Poll::Ready(Err(io::Error::other("remote error: ")));
                                }
                                this.rx_state = RespReadState::ReadingMsg {
                                    msg_buf: vec![0u8; len],
                                    filled: 0,
                                };
                            } else if var_bytes.len() >= 10 {
                                return Poll::Ready(Err(io::Error::new(
                                    io::ErrorKind::InvalidData,
                                    "mux error varint overflow",
                                )));
                            }
                        }
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                RespReadState::ReadingMsg { msg_buf, filled } => {
                    let mut rb = ReadBuf::new(&mut msg_buf[*filled..]);
                    match Pin::new(&mut this.inner).poll_read(cx, &mut rb) {
                        Poll::Ready(Ok(())) => {
                            let n = rb.filled().len();
                            if n == 0 {
                                return Poll::Ready(Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "mux stream EOF reading error message",
                                )));
                            }
                            *filled += n;
                            if *filled >= msg_buf.len() {
                                let msg = String::from_utf8_lossy(msg_buf).into_owned();
                                return Poll::Ready(Err(io::Error::other(format!(
                                    "remote error: {msg}"
                                ))));
                            }
                        }
                        Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                RespReadState::Ready => return Pin::new(&mut this.inner).poll_read(cx, buf),
            }
        }
    }
}

impl AsyncWrite for MuxClientStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        while this.tx_pos < this.tx_buf.len() {
            match Pin::new(&mut this.inner).poll_write(cx, &this.tx_buf[this.tx_pos..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux client stream write zero",
                    )));
                }
                Poll::Ready(Ok(n)) => this.tx_pos += n,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        this.tx_buf.clear();
        this.tx_pos = 0;

        if this.request_pending {
            let req = StreamRequest {
                is_udp: false,
                destination: this.destination.clone(),
                packet_addr: false,
            };
            let mut framed = req.encode()?;
            framed.extend_from_slice(data);
            match Pin::new(&mut this.inner).poll_write(cx, &framed) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux client handshake write zero",
                    )));
                }
                Poll::Ready(Ok(n)) if n >= framed.len() => {
                    this.request_pending = false;
                    return Poll::Ready(Ok(data.len()));
                }
                Poll::Ready(Ok(n)) => {
                    this.request_pending = false;
                    this.tx_buf = framed;
                    this.tx_pos = n;
                    return Poll::Ready(Ok(data.len()));
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }

        Pin::new(&mut this.inner).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if this.request_pending {
            let req = StreamRequest {
                is_udp: false,
                destination: this.destination.clone(),
                packet_addr: false,
            };
            this.tx_buf = req.encode()?;
            this.tx_pos = 0;
            this.request_pending = false;
        }
        while this.tx_pos < this.tx_buf.len() {
            match Pin::new(&mut this.inner).poll_write(cx, &this.tx_buf[this.tx_pos..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux client flush write zero",
                    )));
                }
                Poll::Ready(Ok(n)) => this.tx_pos += n,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        this.tx_buf.clear();
        this.tx_pos = 0;
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.as_mut().poll_flush(cx) {
            Poll::Ready(Ok(())) => Pin::new(&mut self.inner).poll_shutdown(cx),
            other => other,
        }
    }
}

impl AsyncStream for MuxClientStream {
    fn local_addr(&self) -> io::Result<Socksaddr> {
        self.inner.local_addr()
    }

    fn remote_addr(&self) -> io::Result<Socksaddr> {
        Ok(self.destination.clone())
    }

    fn need_handshake_for_write(&self) -> bool {
        self.request_pending
    }
}

/// Server-side multiplexed stream (`serverConn` parity):
/// lazily prepends `STATUS_SUCCESS` onto the first write, or sends `STATUS_ERROR` via `handshake_failure`.
pub struct MuxServerStream {
    inner: BoxStream,
    response_written: bool,
    tx_buf: Vec<u8>,
    tx_pos: usize,
}

impl MuxServerStream {
    pub fn new(inner: BoxStream) -> Self {
        Self {
            inner,
            response_written: false,
            tx_buf: Vec::new(),
            tx_pos: 0,
        }
    }

    pub async fn handshake_failure(&mut self, err: &io::Error) -> io::Result<()> {
        if self.response_written {
            return Ok(());
        }
        self.response_written = true;
        let wire = StreamResponse::encode_error(&err.to_string())?;
        self.inner.write_all(&wire).await?;
        self.inner.flush().await?;
        self.inner.shutdown().await
    }
}

impl AsyncRead for MuxServerStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for MuxServerStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = &mut *self;
        while this.tx_pos < this.tx_buf.len() {
            match Pin::new(&mut this.inner).poll_write(cx, &this.tx_buf[this.tx_pos..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux server write zero",
                    )));
                }
                Poll::Ready(Ok(n)) => this.tx_pos += n,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        this.tx_buf.clear();
        this.tx_pos = 0;

        if !this.response_written {
            let mut framed = Vec::with_capacity(1 + data.len());
            framed.push(STATUS_SUCCESS);
            framed.extend_from_slice(data);
            match Pin::new(&mut this.inner).poll_write(cx, &framed) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux server status write zero",
                    )));
                }
                Poll::Ready(Ok(n)) if n >= framed.len() => {
                    this.response_written = true;
                    return Poll::Ready(Ok(data.len()));
                }
                Poll::Ready(Ok(n)) => {
                    this.response_written = true;
                    this.tx_buf = framed;
                    this.tx_pos = n;
                    return Poll::Ready(Ok(data.len()));
                }
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }

        Pin::new(&mut this.inner).poll_write(cx, data)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        while this.tx_pos < this.tx_buf.len() {
            match Pin::new(&mut this.inner).poll_write(cx, &this.tx_buf[this.tx_pos..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux server flush zero",
                    )));
                }
                Poll::Ready(Ok(n)) => this.tx_pos += n,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        this.tx_buf.clear();
        this.tx_pos = 0;
        Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if !self.response_written {
            self.tx_buf.push(STATUS_SUCCESS);
            self.response_written = true;
        }
        match self.as_mut().poll_flush(cx) {
            Poll::Ready(Ok(())) => Pin::new(&mut self.inner).poll_shutdown(cx),
            other => other,
        }
    }
}

impl AsyncStream for MuxServerStream {
    fn local_addr(&self) -> io::Result<Socksaddr> {
        self.inner.local_addr()
    }

    fn remote_addr(&self) -> io::Result<Socksaddr> {
        self.inner.remote_addr()
    }

    fn need_handshake_for_write(&self) -> bool {
        !self.response_written
    }
}

/// Client-side multiplexed UDP `AsyncPacketConn` (`clientPacketConn` & `clientPacketAddrConn` parity).
pub struct MuxClientPacketConn {
    reader: Mutex<ReadHalf<BoxStream>>,
    writer: Mutex<WriteHalf<BoxStream>>,
    local_addr: Socksaddr,
    destination: Socksaddr,
    packet_addr: bool,
    request_written: AtomicBool,
    response_read: AtomicBool,
    on_drop: parking_lot::Mutex<Option<DropHook>>,
}

impl MuxClientPacketConn {
    pub fn new(
        stream: BoxStream,
        destination: Socksaddr,
        packet_addr: bool,
        on_drop: Option<DropHook>,
    ) -> Self {
        let local_addr = stream.local_addr().unwrap_or_default();
        let (r, w) = tokio::io::split(stream);
        Self {
            reader: Mutex::new(r),
            writer: Mutex::new(w),
            local_addr,
            destination,
            packet_addr,
            request_written: AtomicBool::new(false),
            response_read: AtomicBool::new(false),
            on_drop: parking_lot::Mutex::new(on_drop),
        }
    }
}

impl Drop for MuxClientPacketConn {
    fn drop(&mut self) {
        if let Some(cb) = self.on_drop.lock().take() {
            cb();
        }
    }
}

#[async_trait]
impl AsyncPacketConn for MuxClientPacketConn {
    async fn read_packet(&self, buf: &mut PacketBuf) -> io::Result<Socksaddr> {
        let mut r = self.reader.lock().await;
        if !self.response_read.load(Ordering::Acquire) {
            let resp = StreamResponse::read_from(&mut *r).await?;
            if resp.status == STATUS_ERROR {
                return Err(io::Error::other(format!("remote error: {}", resp.message)));
            }
            self.response_read.store(true, Ordering::Release);
        }
        let addr = if self.packet_addr {
            SOCKSADDR_SERIALIZER.read_addr_port_async(&mut *r).await?
        } else {
            self.destination.clone()
        };
        let len = r.read_u16().await? as usize;
        if buf.free_len() < len {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short buffer"));
        }
        r.read_exact(buf.extend(len)).await?;
        Ok(addr)
    }

    async fn write_packet(&self, packet: PacketBuf, destination: &Socksaddr) -> io::Result<()> {
        let payload = packet.bytes();
        if payload.len() > u16::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mux UDP packet exceeds 65535 bytes",
            ));
        }
        let mut w = self.writer.lock().await;
        let mut wire = Vec::new();
        if !self.request_written.load(Ordering::Acquire) {
            let req = StreamRequest {
                is_udp: true,
                destination: self.destination.clone(),
                packet_addr: self.packet_addr,
            };
            wire = req.encode()?;
        }
        if self.packet_addr {
            SOCKSADDR_SERIALIZER.write_addr_port(&mut wire, destination)?;
        }
        wire.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        wire.extend_from_slice(payload);
        w.write_all(&wire).await?;
        w.flush().await?;
        self.request_written.store(true, Ordering::Release);
        Ok(())
    }

    fn local_addr(&self) -> io::Result<Socksaddr> {
        Ok(self.local_addr.clone())
    }

    fn front_headroom(&self) -> usize {
        if self.packet_addr {
            2 + MAX_SOCKSADDR_LENGTH
        } else {
            2
        }
    }

    async fn close(&self) -> io::Result<()> {
        let mut w = self.writer.lock().await;
        w.shutdown().await
    }
}

/// Server-side multiplexed UDP `AsyncPacketConn` (`serverPacketConn` & `serverPacketAddrConn` parity).
pub struct MuxServerPacketConn {
    reader: Mutex<ReadHalf<BoxStream>>,
    writer: Mutex<WriteHalf<BoxStream>>,
    local_addr: Socksaddr,
    destination: Socksaddr,
    packet_addr: bool,
    response_written: Arc<AtomicBool>,
}

impl MuxServerPacketConn {
    pub fn new(stream: BoxStream, destination: Socksaddr, packet_addr: bool) -> Self {
        let local_addr = stream.local_addr().unwrap_or_default();
        let (r, w) = tokio::io::split(stream);
        Self {
            reader: Mutex::new(r),
            writer: Mutex::new(w),
            local_addr,
            destination,
            packet_addr,
            response_written: Arc::new(AtomicBool::new(false)),
        }
    }

    pub async fn handshake_failure(&self, err: &io::Error) -> io::Result<()> {
        let mut w = self.writer.lock().await;
        if self.response_written.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let wire = StreamResponse::encode_error(&err.to_string())?;
        w.write_all(&wire).await?;
        w.flush().await
    }
}

#[async_trait]
impl AsyncPacketConn for MuxServerPacketConn {
    async fn read_packet(&self, buf: &mut PacketBuf) -> io::Result<Socksaddr> {
        let mut r = self.reader.lock().await;
        let addr = if self.packet_addr {
            SOCKSADDR_SERIALIZER.read_addr_port_async(&mut *r).await?
        } else {
            self.destination.clone()
        };
        let len = r.read_u16().await? as usize;
        if buf.free_len() < len {
            return Err(io::Error::new(io::ErrorKind::WriteZero, "short buffer"));
        }
        r.read_exact(buf.extend(len)).await?;
        Ok(addr)
    }

    async fn write_packet(&self, packet: PacketBuf, destination: &Socksaddr) -> io::Result<()> {
        let payload = packet.bytes();
        if payload.len() > u16::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "mux UDP packet exceeds 65535 bytes",
            ));
        }
        let mut w = self.writer.lock().await;
        let mut wire = Vec::with_capacity(1 + MAX_SOCKSADDR_LENGTH + 2 + payload.len());
        if !self.response_written.swap(true, Ordering::AcqRel) {
            wire.push(STATUS_SUCCESS);
        }
        if self.packet_addr {
            SOCKSADDR_SERIALIZER.write_addr_port(&mut wire, destination)?;
        }
        wire.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        wire.extend_from_slice(payload);
        w.write_all(&wire).await?;
        w.flush().await
    }

    fn local_addr(&self) -> io::Result<Socksaddr> {
        Ok(self.local_addr.clone())
    }

    fn front_headroom(&self) -> usize {
        let base = if self.packet_addr {
            2 + MAX_SOCKSADDR_LENGTH
        } else {
            2
        };
        if self.response_written.load(Ordering::Relaxed) {
            base
        } else {
            base + 1
        }
    }

    async fn close(&self) -> io::Result<()> {
        let mut w = self.writer.lock().await;
        w.shutdown().await
    }
}
