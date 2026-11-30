use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use rand::Rng;
use sing::{AsyncStream, Socksaddr};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

pub const FIRST_PADDINGS: usize = 16;

/// Async stream wrapper implementing exact `sing-mux` `paddingConn` wire framing:
/// pads the first 16 frames in each direction with `[orig_len: u16_be, pad_len: u16_be, payload, pad]`,
/// then switches to zero-overhead pass-through.
pub struct PaddingStream<S> {
    inner: S,
    read_frames: usize,
    hdr_buf: [u8; 4],
    hdr_filled: usize,
    read_remaining: usize,
    pad_remaining: usize,
    write_frames: usize,
    tx_buf: Vec<u8>,
    tx_pos: usize,
    tx_orig_len: usize,
}

impl<S> PaddingStream<S> {
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            read_frames: 0,
            hdr_buf: [0u8; 4],
            hdr_filled: 0,
            read_remaining: 0,
            pad_remaining: 0,
            write_frames: 0,
            tx_buf: Vec::new(),
            tx_pos: 0,
            tx_orig_len: 0,
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for PaddingStream<S> {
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
            if this.read_remaining > 0 {
                let cap = buf.remaining().min(this.read_remaining);
                let dst = buf.initialize_unfilled_to(cap);
                let mut sub = ReadBuf::new(dst);
                match Pin::new(&mut this.inner).poll_read(cx, &mut sub) {
                    Poll::Ready(Ok(())) => {
                        let n = sub.filled().len();
                        if n == 0 {
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "mux padding EOF mid-payload",
                            )));
                        }
                        this.read_remaining -= n;
                        buf.advance(n);
                        return Poll::Ready(Ok(()));
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => return Poll::Pending,
                }
            }

            while this.pad_remaining > 0 {
                let mut discard = [0u8; 512];
                let want = this.pad_remaining.min(discard.len());
                let mut sub = ReadBuf::new(&mut discard[..want]);
                match Pin::new(&mut this.inner).poll_read(cx, &mut sub) {
                    Poll::Ready(Ok(())) => {
                        let n = sub.filled().len();
                        if n == 0 {
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "mux padding EOF mid-padding",
                            )));
                        }
                        this.pad_remaining -= n;
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => return Poll::Pending,
                }
            }

            if this.read_frames >= FIRST_PADDINGS {
                return Pin::new(&mut this.inner).poll_read(cx, buf);
            }

            while this.hdr_filled < 4 {
                let mut sub = ReadBuf::new(&mut this.hdr_buf[this.hdr_filled..4]);
                match Pin::new(&mut this.inner).poll_read(cx, &mut sub) {
                    Poll::Ready(Ok(())) => {
                        let n = sub.filled().len();
                        if n == 0 {
                            if this.hdr_filled == 0 {
                                return Poll::Ready(Ok(()));
                            }
                            return Poll::Ready(Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "mux padding EOF mid-header",
                            )));
                        }
                        this.hdr_filled += n;
                    }
                    Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                    Poll::Pending => return Poll::Pending,
                }
            }

            let orig_size = usize::from(u16::from_be_bytes([this.hdr_buf[0], this.hdr_buf[1]]));
            let pad_size = usize::from(u16::from_be_bytes([this.hdr_buf[2], this.hdr_buf[3]]));
            this.hdr_filled = 0;
            this.read_frames += 1;
            this.read_remaining = orig_size;
            this.pad_remaining = pad_size;
            if orig_size == 0 && pad_size == 0 {
                return Poll::Ready(Ok(()));
            }
        }
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for PaddingStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        let this = &mut *self;
        while this.tx_pos < this.tx_buf.len() {
            match Pin::new(&mut this.inner).poll_write(cx, &this.tx_buf[this.tx_pos..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux padding write zero",
                    )));
                }
                Poll::Ready(Ok(n)) => this.tx_pos += n,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        this.tx_buf.clear();
        this.tx_pos = 0;
        this.tx_orig_len = 0;

        if this.write_frames < FIRST_PADDINGS {
            let chunk_len = data.len().min(65535);
            let pad_len: usize = rand::thread_rng().gen_range(256..768);
            let mut framed = Vec::with_capacity(4 + chunk_len + pad_len);
            framed.extend_from_slice(&(chunk_len as u16).to_be_bytes());
            framed.extend_from_slice(&(pad_len as u16).to_be_bytes());
            framed.extend_from_slice(&data[..chunk_len]);
            framed.resize(4 + chunk_len + pad_len, 0);

            match Pin::new(&mut this.inner).poll_write(cx, &framed) {
                Poll::Ready(Ok(0)) => Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "mux padding write zero",
                ))),
                Poll::Ready(Ok(n)) if n >= framed.len() => {
                    this.write_frames += 1;
                    Poll::Ready(Ok(chunk_len))
                }
                Poll::Ready(Ok(n)) => {
                    this.write_frames += 1;
                    this.tx_buf = framed;
                    this.tx_pos = n;
                    this.tx_orig_len = chunk_len;
                    Poll::Ready(Ok(chunk_len))
                }
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Pending => Poll::Pending,
            }
        } else {
            Pin::new(&mut this.inner).poll_write(cx, data)
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        while this.tx_pos < this.tx_buf.len() {
            match Pin::new(&mut this.inner).poll_write(cx, &this.tx_buf[this.tx_pos..]) {
                Poll::Ready(Ok(0)) => {
                    return Poll::Ready(Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "mux padding flush zero",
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

impl<S: AsyncStream> AsyncStream for PaddingStream<S> {
    fn local_addr(&self) -> io::Result<Socksaddr> {
        self.inner.local_addr()
    }

    fn remote_addr(&self) -> io::Result<Socksaddr> {
        self.inner.remote_addr()
    }

    fn need_handshake_for_write(&self) -> bool {
        self.inner.need_handshake_for_write()
    }
}
